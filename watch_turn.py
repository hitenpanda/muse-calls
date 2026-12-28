#!/usr/bin/env python3
"""Agent-side relay watcher: wake the agent the instant the owner's transcript lands.

Usage:
  watch_turn.py <session> <turn> [--timeout 600]
      Subscribes to MQTT topic <namespace>/<session>/up (broker.emqx.io,
      see mqtt_relay.py); exits printing the transcript JSON
      {"turn": n, "text": ..., "language": ...} the moment that turn
      (or a later one, if the watcher fell behind) is pushed. Retained
      messages + GitHub file polling run as fallbacks. Run as a
      background exec so the completion handoff wakes the agent immediately.
      Start it BEFORE the turn happens (right after dispatching the
      call for turn 1, right after sending each reply for the next).
      Prints ENDED if the call ends, TIMEOUT on timeout.

  watch_turn.py --send-reply <reply.wav> <session> <turn>
      Send the reply over BOTH channels in parallel: MQTT push
      (retained QoS1, sent twice) AND GitHub commit of
      relay/<session>/reply-<turn>.wav. The runner plays whichever
      arrives first and ignores the duplicate. (MQTT-only sending is
      what lost replies live on 2026-12-27 — never again.)
      --no-github skips the commit (simulation only).

  watch_turn.py --ping-down <session> <turn>
      Ping only (no audio): tells the runner to fetch the reply WAV
      from GitHub immediately.

Session ids must be hard to guess and are never logged raw. MQTT payloads
are encrypted+HMACed (mqtt_crypto.py, key in the private repo);
plaintext payloads are rejected when the key is loaded.

  watch_turn.py --send-reply-stream --text "<reply>" --language hi|en
      <session> <turn> [--end-call]
      Fast path: streaming TTS chunks (first audio ~1s) + full-WAV
      fallback on both channels. Start the turn+1 watcher BEFORE
      sending so send duration never delays transcript capture.
      --end-call hangs up after the reply plays (goodbye+task ack,
      screening close). Name is phoneticised for TTS automatically
      (OWNER_TTS_NAME); write the normal spelling in the text as usual.

Watcher contract (watcher_contract.py, CALLME.md): turn=1
type="greeting" ("[CALL_CONNECTED] ...") is NOT the owner speaking --
never post it as "You said"; greet briefly (1 short sentence) as
turn 1. If turn 2 already exists the greeting is superseded and
skipped. Partials surface early (warm/pre-draft only, never send
audio from a partial; restart watcher for the SAME turn). Sends
are stale-guarded: if a newer turn arrived while drafting, the old
reply is aborted (exit 3, STALE_REPLY_ABORTED) and no audio goes
out; --allow-stale overrides deliberately. Replay guard persists
last_handled_turn per session (--allow-replay to re-read).
AGENT_TIMING stderr lines carry stage timestamps only.

  watch_turn.py --hold <session> <turn>
      Long-work signal ONLY: extends the runner reply deadline
      (300s cap, once). It does NOT start music: music starts
      ONLY after the agent's one live interim calm-wait line
      (--interim) finishes; no line = no music however slow the
      turn (out-k1cylc random-music fix). Reply/caller speech
      cuts music instantly.
"""
import argparse
import base64
import json
import os
import subprocess
import sys
import threading
import time
from pathlib import Path
from envutil import env_str

sys.path.insert(0, str(Path(__file__).resolve().parent))
from mqtt_relay import MqttRelay, topic, unique_client_id  # noqa: E402
from watcher_contract import (  # noqa: E402
    TurnCollector, agent_timing, ensure_key_cache_perms,
    stale_check)

GITHUB_CALLS = Path(env_str(
    "GITHUB_CALLS_HELPER",
    str(Path.home() / "workspace/custom-connectors/"
        "custom.github-actions-calls/bin/github_calls.py")))


def _github_put_end_marker(session, turn):
    """GitHub fallback for end_call: relay/<session>/reply-<turn>.end
    marker beside the WAV (runner checks MQTT flag primarily)."""
    if not GITHUB_CALLS.exists():
        return
    try:
        import tempfile
        with tempfile.NamedTemporaryFile("w", suffix=".end",
                                         delete=False) as f:
            f.write("end_call\n")
            marker = f.name
        subprocess.run(
            [sys.executable, str(GITHUB_CALLS), "put-file",
             f"relay/{session}/reply-{turn}.end", marker,
             f"relay end_call {turn}"],
            capture_output=True, text=True, timeout=60)
    except Exception:  # noqa: BLE001 - MQTT flag is primary
        pass


def _github_put_reply(session, turn, wav_path, results):
    if not GITHUB_CALLS.exists():
        results["github"] = "disabled"
        return
    started = time.time()
    try:
        out = subprocess.run(
            [sys.executable, str(GITHUB_CALLS), "put-file",
             f"relay/{session}/reply-{turn}.wav", str(wav_path),
             f"relay reply {turn}"],
            capture_output=True, text=True, timeout=60).stdout
        status = json.loads(out).get("status")
        results["github"] = f"status={status} in {time.time()-started:.1f}s"
    except Exception as exc:  # noqa: BLE001
        results["github"] = f"FAILED {exc}"


def send_reply(session, turn, wav_path=None, use_github=True,
               end_call=False, allow_stale=False):
    ensure_key_cache_perms()
    if not allow_stale:
        blocked, reason, newer = stale_check(session, turn)
        if blocked:
            agent_timing("stale_reply_aborted", session, turn,
                         newer_turn=newer or 0)
            print(f"STALE_REPLY_ABORTED turn={turn}: {reason}; "
                  "no audio sent, answer the newer turn")
            return 3
    agent_timing("reply_send_start", session, turn,
                 end_call=int(end_call))
    started = time.time()
    payload = {"turn": turn, "sent_ts": time.time()}
    if end_call:
        payload["end_call"] = True
    if wav_path:
        payload["wav_b64"] = base64.b64encode(
            Path(wav_path).read_bytes()).decode()
    results = {}
    github_thread = None
    if wav_path and use_github:
        github_thread = threading.Thread(
            target=_github_put_reply,
            args=(session, turn, wav_path, results), daemon=True)
        github_thread.start()
        if end_call:
            threading.Thread(target=_github_put_end_marker,
                             args=(session, turn), daemon=True).start()
    # MQTT: QoS1 encrypted, NOT retained (retained never reaches late
    # subscribers on this broker and only widens exposure), wait for
    # broker ack, then a second copy ~1s later in case the runner
    # was mid-reconnect for the first.
    import mqtt_crypto
    wire = mqtt_crypto.wrap(payload, key=mqtt_crypto.load_key_agent())
    mqtt_result = "FAILED"
    for attempt in range(3):
        try:
            mqtt = MqttRelay().connect()
            acked = mqtt.publish_json(topic(session, "down"), wire,
                                      retain=False, wait_ack=True)
            mqtt_result = f"acked={acked} in {time.time()-started:.1f}s"
            time.sleep(1.0)
            try:
                mqtt.publish_json(topic(session, "down"), wire,
                                  retain=False)
            except Exception:  # noqa: BLE001 - first copy already acked
                pass
            mqtt.close()
            break
        except Exception as exc:  # noqa: BLE001
            mqtt_result = f"FAILED attempt {attempt}: {exc}"
            time.sleep(1)
    if github_thread is not None:
        github_thread.join(timeout=65)
    agent_timing("reply_send_done", session, turn,
                 total_ms=round((time.time() - started) * 1000))
    print(f"sent reply turn {turn}: MQTT {mqtt_result}; "
          f"GitHub {results.get('github', 'skipped')}; "
          f"total {time.time()-started:.1f}s")
    if "FAILED" in mqtt_result and "FAILED" in results.get("github", ""):
        return 1
    return 0


def github_fallback(session, turn, collector, found, deadline):
    """Poll relay/<session>/user-<turn..turn+2>.txt (+ status) via
    connector, feeding the contract collector in turn order so a
    greeting file beside a real turn-2 file surfaces turn 2 only."""
    last_status_check = 0.0
    while not found.is_set() and time.time() < deadline:
        try:
            for fturn in range(turn, turn + 3):
                out = subprocess.run(
                    [sys.executable, str(GITHUB_CALLS), "get-file",
                     f"relay/{session}/user-{fturn}.txt"],
                    capture_output=True, text=True, timeout=30).stdout
                data = json.loads(out)
                if data.get("status") == 200:
                    payload = json.loads(data["text"])
                    payload.setdefault("turn", fturn)
                    collector.feed(payload)
            payload = collector.ready()
            if payload is not None and not found.is_set():
                found.payload = payload
                found.set()
                return
            if time.time() - last_status_check > 10:
                last_status_check = time.time()
                out = subprocess.run(
                    [sys.executable, str(GITHUB_CALLS), "get-file",
                     f"relay/{session}/status.txt"],
                    capture_output=True, text=True, timeout=30).stdout
                status_text = json.loads(out).get("text", "").strip()
                if status_text in ("ended", "busy", "declined",
                                   "failed", "no-answer"):
                    if not found.is_set():
                        found.payload = {"ended": True,
                                         "status": status_text}
                        found.set()
                    return
        except Exception:  # noqa: BLE001 - fallback only, keep polling
            pass
        found.wait(timeout=2)


def ensure_warm_sender():
    """Start warm-sender daemon if absent/dead (detached). Called
    at watcher start -- while the phone is still ringing -- and
    before every streaming send, so greeting/reply chunk 0 never
    pays a cold MQTT connect (live out-ppde76: 2123ms connect on
    greeting send, warm sender was not running). Probes the
    socket (a stale socket file no longer blocks respawn) and
    logs daemon timing to .warm-sender.log, not DEVNULL."""
    from stream_reply import ensure_warm_sender as _ensure
    return _ensure(idle_seconds=3600)


def auto_greet(session, payload, mqtt_holder=None):
    """Speak the live greeting the instant pickup is signalled,
    WITHOUT waiting for the agent to wake (live out-ppde76:
    greeting turn received -> agent send start = 4.3s wake
    latency, greeting heard 6-7s after pickup; plus 2123ms cold
    MQTT connect because the warm sender was not running).
    The line is the runner-rotated unique suggestion; audio is
    generated live by TTS in the agent's voice at pickup -- nothing
    pre-recorded. Sent by a DETACHED subprocess so it survives
    this watcher exiting (greeting surfaces after 0.4s grace and
    the watcher closes its MQTT socket); the subprocess uses the
    warm-sender daemon ensure_warm_sender() started while the
    phone was ringing, so chunk 0 pays no cold connect. The
    agent is told via auto_greeted=True and must NOT greet again,
    just start the turn-2 watcher."""
    line = (payload.get("suggested_line") or "").strip()
    if not line or payload.get("mode") == "screening":
        return None
    if (not payload.get("agent_composed")
            and os.environ.get("AUTO_GREET_ALLOW_SUGGESTED", "1") == "0"):
        return None
    lang = payload.get("suggested_language") or "hi"
    turn = payload.get("turn", 1)
    agent_timing("auto_greet_start", session, turn)
    ensure_warm_sender()
    try:
        log = open(Path(__file__).resolve().parent
                   / ".auto-greet.log", "ab")
        subprocess.Popen(
            [sys.executable,
             str(Path(__file__).resolve().parent
                 / "stream_reply.py"),
             "--session", session, "--turn", str(turn),
             "--text", line, "--language", lang,
             "--wav-out", f"reply-{session}-{turn}.wav",
             "--github"],
            stdout=log, stderr=log, start_new_session=True,
            cwd=str(Path(__file__).resolve().parent))
    except Exception as exc:  # noqa: BLE001 - agent greets instead
        agent_timing("auto_greet_failed", session, turn,
                     error=type(exc).__name__)
        return None
    return {"spawned": True, "turn": turn}


def watch(session, turn, timeout, use_github=True,
          allow_replay=False, auto_greet_enabled=True,
          on_filler_needed=None):
    ensure_key_cache_perms()
    deadline = time.time() + timeout
    found = threading.Event()
    found.payload = None
    collector = TurnCollector(session, min_turn=turn,
                              allow_replay=allow_replay)
    agent_timing("watcher_start", session, turn)
    ensure_warm_sender()
    mqtt_holder = {"mqtt": None}
    auto_greet_state = {"done": False, "stats": None}
    if use_github and GITHUB_CALLS.exists():
        threading.Thread(
            target=github_fallback,
            args=(session, turn, collector, found, deadline),
            daemon=True).start()

    def on_message(payload, retained=False):
        if not payload:
            return
        try:
            raw = json.loads(payload)
        except ValueError:
            return
        import mqtt_crypto
        data = mqtt_crypto.unwrap(
            raw, key=mqtt_crypto.load_key_agent())
        if data is None:
            return  # undecryptable / fake plaintext: drop
        if data.get("type") == "filler_needed":
            agent_timing("filler_needed_received", session,
                         data.get("turn"),
                         elapsed_s=data.get("elapsed_s", -1))
            if on_filler_needed is not None:
                try:
                    on_filler_needed(data)
                except Exception:  # noqa: BLE001 - never break watch
                    pass
            return
        if data.get("type") == "status":
            if data.get("status") in ("ended", "busy", "declined",
                                      "failed", "no-answer") \
                    and not found.is_set():
                # Any "ended" can race a transcript publishing
                # seconds later (slow STT join after BYE): give
                # the transcript a grace window to win, retained
                # or live (audit 2026-12-28).
                def _ended_later(status=data.get("status")):
                    if not found.wait(timeout=5):
                        found.payload = {"ended": True,
                                         "status": status}
                        found.set()
                threading.Thread(target=_ended_later,
                                 daemon=True).start()
            return
        # Accept the requested turn or a later one (watcher fell
        # behind / backlog): greeting supersede, partial annotation
        # and the replay guard live in the contract collector.
        if data.get("turn", 0) >= turn and data.get("text"):
            if (auto_greet_enabled and turn == 1
                    and data.get("type") == "greeting"
                    and not auto_greet_state["done"]):
                auto_greet_state["done"] = True
                # Live greeting NOW, in parallel with surfacing to
                # the agent; agent must not greet again.
                def _greet(d=dict(data)):
                    auto_greet_state["stats"] = auto_greet(
                        session, d, mqtt_holder)
                threading.Thread(target=_greet, daemon=True).start()
                data["auto_greeted"] = True
            collector.feed(data)
            payload_out = collector.ready()
            if payload_out is not None and not found.is_set():
                found.payload = payload_out
                found.set()

    # Unique per watcher PROCESS (stable across its reconnects):
    # parallel turn watchers must never share a client id or the
    # broker kicks them in a WS-close loop (out-xb47m7).
    watcher_client_id = unique_client_id("muse-agent", session)
    while not found.is_set() and time.time() < deadline:
        mqtt = None
        try:
            connect_started = time.time()
            mqtt = MqttRelay(
                client_id=watcher_client_id,
                clean_session=False).connect()
            agent_timing(
                "mqtt_connect", session, turn,
                connect_ms=round(
                    (time.time() - connect_started) * 1000))
            mqtt_holder["mqtt"] = mqtt
            mqtt.subscribe(topic(session, "up"), on_message)
            print(f"watching turn {turn}", file=sys.stderr)
            while not found.is_set() and time.time() < deadline \
                    and mqtt.connected.is_set():
                # Poll the collector so a greeting held in its
                # supersede grace window surfaces promptly.
                payload_out = collector.ready()
                if payload_out is not None:
                    found.payload = payload_out
                    found.set()
                    break
                found.wait(timeout=0.1 if collector.has_pending()
                           else 1)
        except Exception as exc:  # noqa: BLE001 - reconnect
            print(f"MQTT watch reconnecting: {exc}", file=sys.stderr)
            found.wait(timeout=2)
        finally:
            if mqtt:
                mqtt.close()

    if found.is_set() and found.payload:
        if found.payload.get("ended"):
            status = found.payload.get("status") or "ended"
            agent_timing("watcher_ended", session, turn)
            print("ENDED" if status == "ended"
                  else status.upper().replace("-", "_"))
            return 0
        print(json.dumps(found.payload, ensure_ascii=False))
        return 0
    agent_timing("watcher_timeout", session, turn)
    print("TIMEOUT")
    return 1

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("session")
    parser.add_argument("turn", type=int)
    parser.add_argument("--timeout", type=int, default=600)
    parser.add_argument("--send-reply", metavar="WAV",
                        help="send reply WAV via MQTT + GitHub in parallel")
    parser.add_argument("--ping-down", action="store_true",
                        help="ping runner to fetch reply WAV from GitHub")
    parser.add_argument("--no-github", action="store_true",
                        help="simulation only: skip GitHub channel")
    parser.add_argument("--send-reply-stream", action="store_true",
                        help="stream TTS reply chunks (fast path)")
    parser.add_argument("--text", help="reply text for streaming")
    parser.add_argument("--language", default="en")
    parser.add_argument("--hold", action="store_true",
                        help="long-work signal: extend reply deadline "
                             "(300s cap) only; music starts only "
                             "after the live interim calm-wait line")
    parser.add_argument("--no-auto-greet", action="store_true",
                        help="do not auto-send live greeting on "
                             "pickup (agent greets manually)")
    parser.add_argument("--allow-replay", action="store_true",
                        help="re-surface an already handled turn")
    parser.add_argument("--allow-stale", action="store_true",
                        help="send even if a newer turn arrived / "
                             "turn is partial (deliberate override)")
    parser.add_argument("--interim", action="store_true",
                        help="live calm-wait line (language-matched) "
                             "before hold music; not the reply, "
                             "turn stays open")
    parser.add_argument("--end-call", action="store_true",
                        help="hang up after this reply plays "
                             "(goodbye+task ack / screening close)")
    args = parser.parse_args()
    if args.hold:
        # Encrypted hold signal on down topic. Contract: this
        # ONLY extends the reply deadline (300s cap, once); it
        # never starts music. Music only after the interim
        # calm-wait line; reply/speech cuts it instantly.
        ensure_key_cache_perms()
        if not args.allow_stale:
            blocked, reason, newer = stale_check(
                args.session, args.turn)
            if blocked:
                agent_timing("stale_reply_aborted", args.session,
                             args.turn, newer_turn=newer or 0)
                print(f"STALE_REPLY_ABORTED turn={args.turn}: "
                      f"{reason}; hold not sent")
                return 3
        agent_timing("hold_send", args.session, args.turn)
        import mqtt_crypto
        payload = {"turn": args.turn, "hold": True,
                   "sent_ts": time.time()}
        wire = mqtt_crypto.wrap(
            payload, key=mqtt_crypto.load_key_agent())
        mqtt = MqttRelay().connect()
        mqtt.publish_json(topic(args.session, "down"), wire,
                          retain=False, wait_ack=True)
        mqtt.close()
        print(f"HOLD sent turn={args.turn}")
        return 0
    if args.send_reply_stream:
        from stream_reply import send_streaming_reply
        ensure_warm_sender()  # auto-ensure even with no watcher
        stats = send_streaming_reply(
            args.session, args.turn, args.text, args.language,
            wav_out=f"reply-{args.session}-{args.turn}.wav",
            use_github=not args.no_github and not args.interim,
            end_call=args.end_call,
            allow_stale=args.allow_stale, interim=args.interim)
        print(f"streamed reply turn {args.turn}: {stats}")
        return 3 if stats.get("stale_aborted") else 0
    if args.send_reply:
        return send_reply(args.session, args.turn, args.send_reply,
                          use_github=not args.no_github,
                          end_call=args.end_call,
                          allow_stale=args.allow_stale)
    if args.ping_down:
        return send_reply(args.session, args.turn, None,
                          use_github=False, end_call=args.end_call,
                          allow_stale=args.allow_stale)
    return watch(args.session, args.turn, args.timeout,
                 use_github=not args.no_github,
                 allow_replay=args.allow_replay,
                 auto_greet_enabled=not args.no_auto_greet)


if __name__ == "__main__":
    sys.exit(main())
