#!/usr/bin/env python3
"""24/7 inbound listener watcher (agent side).

The chain workflow on the PUBLIC muse-calls repo runs overlapping
listen-relay windows (see RELIABILITY.md), each with an unguessable
session id announced in relay/current-session.txt in the PRIVATE
private repo. This watcher follows that rotation and wakes the agent
the instant the owner calls and speaks.

Usage:
  watch_listener.py                 # fresh watch: turn 1 of current
                                    # session, follows rotation
  watch_listener.py <session> <turn>  # resume in-call: next turn of
                                    # a known session (after a reply)
  watch_listener.py --timeout 3300  # default 55 min, then TIMEOUT

Run as a background exec. Exit output is one line:
  {"session": ..., "turn": n, "text": ..., "language": ...}
  ENDED    (in-call session ended before the next turn)
  TIMEOUT  (nothing heard; the agent restarts the watcher)

Restart procedure (agent): on transcript -> post what they said to
chat, FIRST start watch_listener.py <session> <turn+1>, THEN reply
via watch_turn.py --send-reply-stream (see CALLME.md). Payload
"mode" is "owner" (normal relay) or "screening" (stranger: run the
screening.py state machine, summary to WhatsApp+chat at close).
On ENDED/TIMEOUT -> start a fresh watch_listener.py, or run with
--supervise and the watcher restarts itself on TIMEOUT/ENDED
(rotation between listener windows is followed internally either
way) until a transcript/greeting surfaces. MQTT payloads are
encrypted (mqtt_crypto.py); plaintext is rejected when the key is
loaded, GitHub-file fallback (private repo) covers the gap.

Watcher contract (watcher_contract.py): turn=1 type="greeting"
("[CALL_CONNECTED] ...") is NOT the owner speaking -- never post it as
"You said"; greet briefly as turn 1 (watcher_note says so). If he
spoke first (turn 2 exists) the greeting is superseded/skipped.
Partials surface early with a warm/pre-draft watcher_note; never
send audio from a partial. last_handled_turn is persisted per
session, so a naive restart never replays turn 1/the greeting
(--allow-replay overrides deliberately). AGENT_TIMING stderr lines
carry stage timestamps only, never transcript text.

Robustness (2026-12-27 reliability pass):
- A stale current-session announcement (>35 min old) is not
  subscribed: its retained MQTT transcript would false-wake the agent
  with an old call. The watcher waits for a fresh announcement.
- MQTT drops are reconnected (throttled); retained messages cover
  the gap, GitHub-file fallback covers broker outages.
- ENDED arrives over MQTT status as well as the GitHub status file.
- Rotation ignores callbacks from the previous session's socket.
"""
import argparse
import json
import os
import subprocess
import sys
import threading
import time
from pathlib import Path
from envutil import env_str

sys.path.insert(0, str(Path(__file__).resolve().parent))
from mqtt_relay import (MqttRelay, control_topic, query_control,
                        topic, unique_client_id)  # noqa: E402
from watcher_contract import (  # noqa: E402
    TurnCollector, agent_timing, ensure_key_cache_perms)

GITHUB_CALLS = Path(env_str(
    "GITHUB_CALLS_HELPER",
    str(Path.home() / "workspace/custom-connectors/"
        "custom.github-actions-calls/bin/github_calls.py")))
# Listener refreshes its announcement every <=60s while idle;
# older than 120s means stalled/dead (missed 2 heartbeats).
# In-call resume passes session explicitly and is exempt.
STALE_ANNOUNCE_SECONDS = 120


def gh_get(path):
    if not GITHUB_CALLS.exists():
        return None
    try:
        out = subprocess.run(
            [sys.executable, str(GITHUB_CALLS), "get-file", path],
            capture_output=True, text=True, timeout=30).stdout
        data = json.loads(out)
        if data.get("status") == 200:
            return data.get("text", "")
    except Exception:  # noqa: BLE001 - fallback polling must not die
        pass
    return None


def current_session_info():
    """(session, announced_epoch_or_None). Checks retained encrypted
    MQTT first (single-repo), then legacy private-repo file."""
    try:
        import mqtt_crypto
        key = mqtt_crypto.load_key_agent()
        if key:
            data = query_control("discover", "who_is_listening", key,
                                 timeout=2.0, retained_name="current")
            if isinstance(data, dict) and data.get("session"):
                ts = float(data["ts"]) if data.get("ts") else None
                return str(data["session"]), ts
    except Exception:  # noqa: BLE001 - fall back cleanly
        pass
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
    return lines[0], announced


def current_session():
    return current_session_info()[0]


def fresh_session(now=None):
    """Current session only if its announcement is not stale."""
    session, announced = current_session_info()
    if session is None:
        return None, announced
    if announced is not None:
        age = (now or time.time()) - announced
        if age > STALE_ANNOUNCE_SECONDS:
            return None, announced
    return session, announced


class Watcher:
    def __init__(self, session, turn, allow_replay=False):
        self.session = session
        self.turn = turn
        self.allow_replay = allow_replay
        self.collector = TurnCollector(session, min_turn=turn,
                                       allow_replay=allow_replay)
        self.found = threading.Event()
        self.ended = threading.Event()
        self.payload = None
        self.mqtt = None
        self.client_id = unique_client_id("muse-agent", session)
        self.last_connect_attempt = 0.0
        self._auto_greeted = False

    def feed(self, payload):
        """Offer a payload (MQTT or GitHub fallback) to the contract
        collector; sets found when something may surface now. A
        greeting may sit in its short supersede grace window --
        poll_ready() releases it."""
        if (not self._auto_greeted and self.turn == 1
                and payload.get("type") == "greeting"):
            # Instant live greeting at pickup, no agent wake wait
            # (out-ppde76: 6-7s). Detached subprocess, live TTS.
            self._auto_greeted = True
            try:
                from watch_turn import auto_greet
                if auto_greet(self.session, payload):
                    payload["auto_greeted"] = True
            except Exception:  # noqa: BLE001 - agent greets instead
                pass
        if self.collector.feed(payload):
            self.poll_ready()
            return True
        return False

    def poll_ready(self):
        if self.payload is None:
            payload = self.collector.ready()
            if payload is not None:
                self.payload = payload
                self.found.set()
        return self.payload

    def _on_up(self, payload_bytes, retained=False, session=None):
        # Ignore stragglers from the previous session's socket after
        # a rotation; they must not be relabelled as the new session.
        if session is not None and session != self.session:
            return
        try:
            raw = json.loads(payload_bytes.decode())
        except Exception:  # noqa: BLE001
            return
        import mqtt_crypto
        payload = mqtt_crypto.unwrap(
            raw, key=mqtt_crypto.load_key_agent())
        if payload is None:
            return  # undecryptable / fake plaintext: drop
        if payload.get("type") == "filler_needed":
            agent_timing("filler_needed_received", self.session,
                         payload.get("turn"),
                         elapsed_s=payload.get("elapsed_s", -1))
            return
        if payload.get("type") == "status":
            if payload.get("status") == "ended":
                self.ended.set()
            return
        # Require actual transcript text: a payload without it must
        # not wake the agent with an empty turn (audit B13). Greeting /
        # partial annotation, supersede and replay guards live in
        # watcher_contract.TurnCollector.
        if payload.get("turn", 0) >= self.turn and payload.get("text"):
            self.feed(payload)

    def subscribe(self):
        self.close_mqtt()
        self.last_connect_attempt = time.time()
        session = self.session
        try:
            # Persistent session + stable id: QoS1 transcripts queue
            # at the broker across drops (retained messages do NOT
            # reach late subscribers on this broker — SPEED.md §2).
            self.mqtt = MqttRelay(
                client_id=self.client_id,
                clean_session=False).connect()
            self.mqtt.subscribe(
                topic(session, "up"),
                lambda p, r=False: self._on_up(p, r, session=session))
            print(f"watching {session} turn {self.turn}",
                  file=sys.stderr, flush=True)
        except Exception as exc:  # noqa: BLE001
            print(f"MQTT subscribe failed: {exc}; GitHub fallback only",
                  file=sys.stderr, flush=True)
            self.mqtt = None

    def mqtt_alive(self):
        return self.mqtt is not None and self.mqtt.connected.is_set()

    def maybe_reconnect(self, min_interval=30):
        """Reconnect a dropped MQTT socket, throttled so a broker
        outage cannot starve the GitHub fallback polling."""
        if self.mqtt_alive():
            return
        if time.time() - self.last_connect_attempt < min_interval:
            return
        print("MQTT down; reconnecting", file=sys.stderr, flush=True)
        self.subscribe()

    def rotate(self, session):
        self.session = session
        self.turn = 1
        self.collector = TurnCollector(
            session, min_turn=1, allow_replay=self.allow_replay)
        self.ended.clear()
        agent_timing("watcher_rotation", session, 1)
        self.subscribe()

    def close_mqtt(self):
        if self.mqtt is not None:
            try:
                self.mqtt.close()
            except Exception:  # noqa: BLE001
                pass
            self.mqtt = None



def watch_once(session_arg, turn, timeout, allow_replay=False):
    """One watch cycle. Returns (kind, payload): kind is
    "transcript" (payload dict, greeting included), "ENDED" or
    "TIMEOUT". Rotation between listener windows is followed
    internally on a fresh watch."""
    ensure_key_cache_perms()
    deadline = time.time() + timeout
    in_call = session_arg is not None
    session = session_arg
    announced = None
    if session is None:
        session, announced = fresh_session()
    while session is None and time.time() < deadline:
        time.sleep(15)
        session, announced = fresh_session()
    if session is None:
        return "TIMEOUT", None
    watcher = Watcher(session, turn, allow_replay=allow_replay)
    try:
        from watch_turn import ensure_warm_sender
        ensure_warm_sender()
    except Exception:  # noqa: BLE001
        pass
    agent_timing("watcher_start", session, turn,
                 in_call=int(in_call))
    watcher.subscribe()
    last_rotation_check = 0.0
    last_fallback_check = 0.0
    last_status_check = 0.0
    try:
        while time.time() < deadline:
            # Short poll while a greeting sits in its supersede
            # grace window so it surfaces fast once cleared.
            wait_s = 0.1 if watcher.collector.has_pending() else 2
            if watcher.found.wait(timeout=wait_s):
                return "transcript", watcher.payload
            watcher.poll_ready()
            if watcher.found.is_set():
                return "transcript", watcher.payload
            now = time.time()
            # In-call ENDED over MQTT status (GitHub backs up).
            if in_call and watcher.ended.is_set():
                return "ENDED", None
            watcher.maybe_reconnect()
            # GitHub fallback: transcript files in private repo.
            # Check turn..turn+2 and feed ALL found, in turn order:
            # a greeting user-1.txt beside a real user-2.txt must
            # surface turn 2 only (greeting superseded), never the
            # greeting as if the owner had spoken.
            if now - last_fallback_check >= 10:
                last_fallback_check = now
                for fturn in range(watcher.turn, watcher.turn + 3):
                    text = gh_get(f"relay/{watcher.session}/"
                                  f"user-{fturn}.txt")
                    if not text:
                        continue
                    try:
                        payload = json.loads(text)
                    except Exception:  # noqa: BLE001
                        continue
                    if payload.get("turn", fturn) < watcher.turn \
                            or not payload.get("text"):
                        continue
                    payload.setdefault("turn", fturn)
                    watcher.feed(payload)
                watcher.poll_ready()
                if watcher.found.is_set():
                    return "transcript", watcher.payload
            # In-call: if the session ended, say so promptly.
            if in_call and now - last_status_check >= 15:
                last_status_check = now
                status = gh_get(
                    f"relay/{watcher.session}/status.txt")
                if status and status.strip() == "ended":
                    return "ENDED", None
            # Fresh watch: follow session rotation between windows.
            # Only rotate to a fresh announcement newer than the
            # one we have, so a stale file can never pull us back.
            if not in_call and now - last_rotation_check >= 20:
                last_rotation_check = now
                latest, latest_announced = fresh_session(now)
                if latest and latest != watcher.session and (
                        announced is None or latest_announced is None
                        or latest_announced > announced):
                    print(f"session rotated -> {latest}",
                          file=sys.stderr, flush=True)
                    announced = latest_announced
                    watcher.rotate(latest)
        return "TIMEOUT", None
    finally:
        watcher.close_mqtt()


def supervise(run_once, max_restarts=None, backoff_s=2.0,
              sleep=time.sleep):
    """Watcher supervision: restart a FRESH watch on TIMEOUT/ENDED
    (with capped backoff) until a transcript/greeting surfaces.
    Rotation is already followed inside watch_once; the replay
    guard makes restarts safe (never replays turn 1/greeting).
    run_once(fresh: bool) -> (kind, payload). Returns payload."""
    restarts = 0
    delay = backoff_s
    fresh = False
    while True:
        kind, payload = run_once(fresh)
        if kind == "transcript":
            return payload
        restarts += 1
        agent_timing("watcher_supervise_restart", None, None,
                     restarts=restarts)
        print(f"watcher {kind}; restarting fresh watch "
              f"(restart {restarts})", file=sys.stderr, flush=True)
        if max_restarts is not None and restarts > max_restarts:
            return None
        sleep(delay)
        delay = min(delay * 2, 30.0)
        fresh = True


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("session", nargs="?")
    parser.add_argument("turn", nargs="?", type=int, default=1)
    parser.add_argument("--timeout", type=int, default=3300)
    parser.add_argument("--allow-replay", action="store_true",
                        help="deliberately re-surface an already "
                             "handled turn (default: replay guard "
                             "never replays turn 1/greeting)")
    parser.add_argument("--supervise", action="store_true",
                        help="restart fresh watch on TIMEOUT/ENDED "
                             "until a transcript/greeting surfaces "
                             "(24/7 listener mode)")
    parser.add_argument("--supervise-max-restarts", type=int,
                        default=None)
    args = parser.parse_args()
    if args.supervise:
        def run_once(fresh):
            if fresh:
                return watch_once(None, 1, args.timeout,
                                  allow_replay=args.allow_replay)
            return watch_once(args.session, args.turn, args.timeout,
                              allow_replay=args.allow_replay)
        payload = supervise(
            run_once, max_restarts=args.supervise_max_restarts)
        if payload is None:
            print("TIMEOUT")
            return 1
        print(json.dumps(payload, ensure_ascii=False))
        return 0
    kind, payload = watch_once(args.session, args.turn, args.timeout,
                               allow_replay=args.allow_replay)
    if kind == "transcript":
        print(json.dumps(payload, ensure_ascii=False))
        return 0
    print(kind)
    return 0 if kind == "ENDED" else 1


if __name__ == "__main__":
    sys.exit(main())
