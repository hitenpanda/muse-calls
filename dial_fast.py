#!/usr/bin/env python3
"""Fast outbound dial: ask the warm 24/7 listener to call the owner.

Ring-gap fix (2026-12-28, live out-nx4vd9 / out-ppde76): a fresh
workflow dispatch took ~49s from dispatch to 180 Ringing
(runner provision ~10-15s, cache restore ~12s, apt ~10s,
pip install ~9s, INVITE->ringing ~2s). The 24/7 listener runner
is already registered + STT-warm, so this script instead sends
it an encrypted MQTT `dial_request` on its session's `down`
topic (relay.py RelayBus._on_dial_request) and the phone rings
in ~2-3s. If no ack lands within --ack-timeout (default 8s),
it falls back to the old workflow dispatch with the SAME
session id, so the turn-1 watcher the agent already started
works either way. The request carries expires_ts = ack deadline
+ slack: a listener that only reaches the request after the
fallback fired drops it instead of placing a second call.

Usage (agent, CALLME.md section 2):
  python3 dial_fast.py <session> [--greeting-url relay/<s>/greeting.wav]
                       [--max-seconds 900] [--wait-seconds 900]
                       [--ack-timeout 8] [--no-fallback]
Prints one JSON line: {"route": "warm"|"fallback"|"failed", ...}
Exit 0 = call is ringing via some route; 2 = no route took it.

Never dial while another call is active: the warm listener and
a fallback runner both INVITE the same phone (486 / stolen
registration). The agent's reply loop owns that rule.
"""
import argparse
import json
import secrets
import subprocess
import sys
import threading
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import mqtt_crypto  # noqa: E402
from mqtt_relay import MqttRelay, topic, unique_client_id  # noqa: E402
from watcher_contract import ensure_key_cache_perms  # noqa: E402

GITHUB_CALLS = (Path.home() / "workspace/custom-connectors/"
                "custom.github-actions-calls/bin/github_calls.py")
# Listener wait window is 1500s from announcement and the
# successor announces before it expires, so an announcement
# older than this means dead / in-call / chain broken: skip the
# warm attempt and dispatch immediately instead of burning 8s.
STALE_ANNOUNCE_SECONDS = 28 * 60


def gh_get(path):
    try:
        out = subprocess.run(
            [sys.executable, str(GITHUB_CALLS), "get-file", path],
            capture_output=True, text=True, timeout=30).stdout
        data = json.loads(out)
        if data.get("status") == 200:
            return data.get("text", "")
    except Exception:  # noqa: BLE001 - caller falls back
        pass
    return None


def current_listener(now=None):
    """(listener_session, announced_epoch) or (None, announced)
    when missing/stale. Same file watch_listener.py follows."""
    text = gh_get("relay/current-session.txt")
    if not text:
        return None, None
    lines = [ln.strip() for ln in text.strip().splitlines() if ln.strip()]
    if not lines:
        return None, None
    announced = None
    if len(lines) > 1:
        try:
            announced = float(lines[1])
        except ValueError:
            announced = None
    if announced is not None and \
            (now or time.time()) - announced > STALE_ANNOUNCE_SECONDS:
        return None, announced
    return lines[0], announced


def build_request(session, greeting_url, max_seconds, ack_timeout,
                  now=None, request_id=None):
    now = time.time() if now is None else now
    return {
        "type": "dial_request",
        "request_id": request_id or f"dial-{secrets.token_hex(6)}",
        "session": session,
        "greeting_url": greeting_url or "",
        "max_seconds": int(max_seconds),
        "sent_ts": now,
        # Listener must start dialling by the ack deadline;
        # after that dial_fast falls back and the request MUST
        # be dropped -- slack here = double-dial window (audit
        # 2026-12-28). Request is built before connect/lookup,
        # so expiry is conservative, never late.
        "expires_ts": now + ack_timeout,
    }


class AckWaiter:
    """Collects dial_ack (listener `up`) and calling status
    (outbound session `up`); either proves the warm route."""

    def __init__(self, request_id, session, key):
        self.request_id = request_id
        self.session = session
        self.key = key
        self.acked = threading.Event()
        self.ack = None

    def feed(self, payload_bytes, retained=False):
        try:
            raw = json.loads(payload_bytes.decode())
        except Exception:  # noqa: BLE001
            return
        payload = mqtt_crypto.unwrap(raw, key=self.key)
        if payload is None:
            return  # fake/plaintext: drop
        if payload.get("type") == "dial_ack" and \
                payload.get("request_id") == self.request_id:
            self.ack = payload
            self.acked.set()
        elif payload.get("type") == "status" and \
                payload.get("status") in ("calling", "in-call",
                                          "busy-retrying"):
            # Status on the outbound session can only come from
            # the runner serving it (warm listener or, after a
            # fallback race, the dispatched runner -- either way
            # the call is ringing and no second route may fire).
            self.ack = {"type": "status",
                        "status": payload.get("status")}
            self.acked.set()


def try_warm(session, greeting_url, max_seconds, ack_timeout,
             listener_session=None):
    """(ok, detail_dict). Publishes the dial request, republishes
    once at ~3s (same request_id; listener dedupes), waits ack."""
    started = time.time()
    ensure_key_cache_perms()
    key = mqtt_crypto.load_key_agent()
    if not key:
        # Listener with a key drops plaintext; a plaintext dial
        # request must never be sent on the public broker anyway.
        return False, {"reason": "no_mqtt_key"}
    # Overlap the current-session GitHub fetch (~0.9s) with the
    # MQTT connect (~0.7s): both are on the ring critical path.
    lookup = {}

    def _lookup():
        lookup["result"] = current_listener()

    lookup_thread = None
    if listener_session is None:
        lookup_thread = threading.Thread(target=_lookup, daemon=True)
        lookup_thread.start()
    request = build_request(session, greeting_url, max_seconds,
                            ack_timeout)
    waiter = AckWaiter(request["request_id"], session, key)
    wire = mqtt_crypto.wrap(request, key=key)
    mqtt = None
    try:
        mqtt = MqttRelay(
            client_id=unique_client_id("muse-dial", session),
            clean_session=True).connect()
        if lookup_thread is not None:
            lookup_thread.join(timeout=15)
            listener_session, announced = lookup.get(
                "result", (None, None))
            if listener_session is None:
                return False, {"reason": "no_fresh_listener",
                               "announced": announced}
        if listener_session == session:
            return False, {"reason": "listener_session_collision"}
        # Subscribe BEFORE publishing so the ack cannot race past.
        mqtt.subscribe(topic(listener_session, "up"), waiter.feed)
        mqtt.subscribe(topic(session, "up"), waiter.feed)
        mqtt.publish_json(topic(listener_session, "down"), wire,
                          retain=False, wait_ack=True)
        published_s = time.time() - started
        deadline = started + ack_timeout
        republished = False
        while time.time() < deadline:
            if waiter.acked.wait(timeout=0.25):
                return True, {
                    "listener_session": listener_session,
                    "request_id": request["request_id"],
                    "ack_status": (waiter.ack or {}).get("status"),
                    "ack_s": round(time.time() - started, 2),
                    "publish_s": round(published_s, 2)}
            if not republished and time.time() - started >= 3.0:
                republished = True
                try:
                    mqtt.publish_json(
                        topic(listener_session, "down"), wire,
                        retain=False, wait_ack=True)
                except Exception:  # noqa: BLE001 - first copy sent
                    pass
        return False, {"reason": "no_ack",
                       "listener_session": listener_session,
                       "request_id": request["request_id"],
                       "waited_s": round(time.time() - started, 2)}
    except Exception as exc:  # noqa: BLE001 - fallback dispatch
        return False, {"reason": f"mqtt_{type(exc).__name__}",
                       "listener_session": listener_session}
    finally:
        if mqtt is not None:
            mqtt.close()


def fallback_dispatch(session, greeting_url, max_seconds,
                      wait_seconds):
    """Old route: fresh runner via workflow dispatch (github_calls
    refuses a second concurrent call-relay run with 409)."""
    started = time.time()
    try:
        out = subprocess.run(
            [sys.executable, str(GITHUB_CALLS), "dispatch",
             "call-relay", greeting_url or "", str(max_seconds),
             str(wait_seconds), "", session],
            capture_output=True, text=True, timeout=60).stdout
        data = json.loads(out)
    except Exception as exc:  # noqa: BLE001
        return False, {"reason": f"dispatch_{type(exc).__name__}"}
    ok = data.get("status") == 204
    return ok, {"dispatch_status": data.get("status"),
                "dispatch_message": data.get("message"),
                "dispatch_s": round(time.time() - started, 2)}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("session", help="outbound session id, e.g. out-x7k2p9")
    parser.add_argument("--greeting-url", default="",
                        help="custom greeting: private-repo path "
                             "relay/<session>/greeting.wav or https URL")
    parser.add_argument("--max-seconds", type=int, default=900)
    parser.add_argument("--wait-seconds", type=int, default=900)
    parser.add_argument("--ack-timeout", type=float, default=8.0)
    parser.add_argument("--no-fallback", action="store_true",
                        help="warm route only (tests / deliberate)")
    parser.add_argument("--listener-session", default=None,
                        help="override current-session lookup (tests)")
    args = parser.parse_args()

    started = time.time()
    ok, detail = try_warm(args.session, args.greeting_url,
                          args.max_seconds, args.ack_timeout,
                          listener_session=args.listener_session)
    if ok:
        print(json.dumps({"route": "warm", "session": args.session,
                          "total_s": round(time.time() - started, 2),
                          **detail}))
        return 0
    print(f"warm dial unavailable ({detail.get('reason')}); "
          f"{'no fallback' if args.no_fallback else 'dispatching fallback'}",
          file=sys.stderr, flush=True)
    if args.no_fallback:
        print(json.dumps({"route": "failed", "session": args.session,
                          "total_s": round(time.time() - started, 2),
                          **detail}))
        return 2
    ok, fb = fallback_dispatch(args.session, args.greeting_url,
                               args.max_seconds, args.wait_seconds)
    print(json.dumps({"route": "fallback" if ok else "failed",
                      "session": args.session,
                      "warm_reason": detail.get("reason"),
                      "total_s": round(time.time() - started, 2),
                      **fb}))
    return 0 if ok else 2


if __name__ == "__main__":
    sys.exit(main())
