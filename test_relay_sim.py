#!/usr/bin/env python3
"""Simulated end-to-end relay tests: fake Call/SIP, REAL MQTT broker,
REAL watch_turn.py subprocess. No SIP call is placed.

Run: python3 test_relay_sim.py
Covers: utterance->transcript->reply->playback, reply sent before the
runner subscribes (retained + GitHub fallback), BYE during reply wait,
3 queued utterances combining into one turn, idle>15s subscription
(the 2026-12-27 live bug), dual-channel send-reply.
"""
import json
import os
import queue
import subprocess
import sys
import threading
import time
import uuid
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
os.environ.setdefault("GITHUB_TOKEN", "sim")
import mqtt_crypto  # noqa: E402
import relay  # noqa: E402

KEY = mqtt_crypto.load_key_agent()  # encrypted bus, like production

FAILURES = []


def check(name, condition, detail=""):
    print(f"{'PASS' if condition else 'FAIL'}: {name} {detail}")
    if not condition:
        FAILURES.append(name)


class FakeCall:
    def __init__(self):
        self.ended = threading.Event()
        self.stop = threading.Event()
        self.vad_speaking = threading.Event()
        self._utterances = queue.Queue()

    def say(self, seconds=1.0, end_offset=0.0):
        now = time.time()
        pcm = b"\x01\x00" * int(8000 * seconds)
        self._utterances.put((pcm, now - seconds, now - end_offset, now))

    def next_utterance_meta(self, client, deadline):
        while time.time() < deadline:
            if self.ended.is_set():
                return None
            try:
                return self._utterances.get(timeout=0.2)
            except queue.Empty:
                continue
        return None

    def drain_utterances_meta(self):
        items = []
        while True:
            try:
                items.append(self._utterances.get_nowait())
            except queue.Empty:
                return items


def run_serve(call, bus, session, played, fillers, get_file_fn=None,
              reply_wait=30):
    def transcribe(pcm):
        return f"sim-text-{len(pcm)}", "hi"
    return relay.serve(
        call, bus, session, time.time() + 60, transcribe,
        lambda pcm: played.append((time.time(), len(pcm))),
        lambda: fillers.append(time.time()),
        put_file_fn=lambda *a: (201, {}),
        get_file_fn=get_file_fn or (lambda path: None),
        reply_wait=reply_wait)


def watch(session, turn, timeout=30):
    return subprocess.Popen(
        [sys.executable, str(HERE / "watch_turn.py"), session, str(turn),
         "--timeout", str(timeout), "--no-github"],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)


def send_reply(session, turn, wav="greeting-1.wav"):
    started = time.time()
    out = subprocess.run(
        [sys.executable, str(HERE / "watch_turn.py"), "--send-reply",
         str(HERE / wav), session, str(turn), "--no-github"],
        capture_output=True, text=True, timeout=60)
    print("  send-reply:", out.stdout.strip(), out.stderr.strip())
    return started, out


def scenario_e2e():
    print("\n== e2e: utterance -> transcript -> reply -> playback ==")
    session = f"sim-{uuid.uuid4().hex[:8]}"
    call, bus = FakeCall(), relay.RelayBus(session, key=KEY)
    bus.start()
    time.sleep(2)  # subscription live
    played, fillers = [], []
    watcher = watch(session, 1)
    serve_thread = threading.Thread(
        target=run_serve, args=(call, bus, session, played, fillers),
        daemon=True)
    serve_thread.start()
    t_say = time.time()
    call.say(1.0)
    out, err = watcher.communicate(timeout=30)
    t_transcript = time.time()
    print("  watcher:", out.strip(), "|", err.strip().splitlines()[-1:])
    payload = json.loads(out)
    check("transcript received", payload["turn"] == 1
          and payload["text"].startswith("sim-text"))
    check("transcript latency <2.8s after speech end "
          "(0.65 endpoint + 0.45 grace whole-thing listening)",
          t_transcript - t_say < 2.8, f"({t_transcript-t_say:.2f}s)")
    t_send, _ = send_reply(session, 1)
    deadline = time.time() + 10
    while not played and time.time() < deadline:
        time.sleep(0.1)
    check("reply played", bool(played))
    if played:
        check("send->playback <3s", played[0][0] - t_send < 3.0,
              f"({played[0][0]-t_send:.2f}s)")
    check("filler played once", len(fillers) == 1)
    call.ended.set()
    serve_thread.join(timeout=5)
    check("serve exits on BYE", not serve_thread.is_alive())
    bus.close()


def scenario_reply_before_subscribe():
    print("\n== reply sent before runner subscribes ==")
    wav_bytes = (HERE / "greeting-1.wav").read_bytes()
    for attempt in range(3):
        session = f"sim-{uuid.uuid4().hex[:8]}"
        send_reply(session, 1)  # nobody subscribed yet; GitHub fallback must cover
        call, bus = FakeCall(), relay.RelayBus(session, key=KEY)
        bus.start()
        played, fillers = [], []
        serve_thread = threading.Thread(
            target=run_serve,
            args=(call, bus, session, played, fillers),
            kwargs={"get_file_fn": lambda path: wav_bytes},
            daemon=True)
        serve_thread.start()
        call.say(1.0)
        deadline = time.time() + 15
        while not played and time.time() < deadline:
            time.sleep(0.1)
        via = "mqtt-retained" if bus.replies or played else "?"
        check(f"pre-sent reply played (attempt {attempt}, {via} "
              "or github fallback)", bool(played))
        call.ended.set()
        serve_thread.join(timeout=5)
        bus.close()
        if played:
            break


def scenario_bye_during_wait():
    print("\n== BYE during reply wait ==")
    session = f"sim-{uuid.uuid4().hex[:8]}"
    call, bus = FakeCall(), relay.RelayBus(session, key=KEY)
    bus.start()
    time.sleep(1.5)
    played, fillers = [], []
    result = {}
    serve_thread = threading.Thread(
        target=lambda: result.update(
            turns=run_serve(call, bus, session, played, fillers)),
        daemon=True)
    serve_thread.start()
    call.say(1.0)
    time.sleep(1.5)  # transcript published, waiting for reply
    call.say(1.0)    # queued speech after BYE must not be processed
    t_bye = time.time()
    call.ended.set()
    serve_thread.join(timeout=10)
    check("serve aborts wait on BYE (<3s)",
          not serve_thread.is_alive() and time.time() - t_bye < 3)
    check("no playback after BYE", not played)
    check("only 1 turn attempted", result.get("turns") == 1,
          f"(turns={result.get('turns')})")
    bus.close()


def scenario_combine():
    print("\n== 3 queued utterances combine into one turn ==")
    session = f"sim-{uuid.uuid4().hex[:8]}"
    call, bus = FakeCall(), relay.RelayBus(session, key=KEY)
    bus.start()
    time.sleep(1.5)
    for _ in range(3):
        call.say(0.8)
    played, fillers = [], []
    watcher = watch(session, 1)
    serve_thread = threading.Thread(
        target=run_serve, args=(call, bus, session, played, fillers),
        daemon=True)
    serve_thread.start()
    out, _ = watcher.communicate(timeout=30)
    payload = json.loads(out)
    print("  combined payload:", payload)
    check("one turn with utterances=3", payload.get("utterances") == 3)
    send_reply(session, 1)
    deadline = time.time() + 10
    while not played and time.time() < deadline:
        time.sleep(0.1)
    check("combined turn reply played once", len(played) == 1)
    check("filler once for combined turn", len(fillers) == 1)
    call.ended.set()
    serve_thread.join(timeout=5)
    bus.close()


def scenario_idle_subscription():
    print("\n== idle subscription >15s still receives (live bug) ==")
    session = f"sim-{uuid.uuid4().hex[:8]}"
    bus = relay.RelayBus(session, key=KEY)
    bus.start()
    time.sleep(2)
    print("  idling 17s...")
    time.sleep(17)
    send_reply(session, 1)
    deadline = time.time() + 10
    found, wav = False, None
    while time.time() < deadline:
        found, wav = bus.take_reply(1)
        if found:
            break
        time.sleep(0.2)
    check("reply received after 17s idle", found and bool(wav))
    bus.close()


def scenario_dual_channel():
    print("\n== send-reply uses MQTT + GitHub in parallel ==")
    import watch_turn
    calls = []
    real_run = watch_turn.subprocess.run

    class FakeOut:
        stdout = '{"status": 201}'
    watch_turn.subprocess.run = lambda *a, **k: (
        calls.append(a[0]), FakeOut())[1]
    try:
        session = f"sim-{uuid.uuid4().hex[:8]}"
        rc = watch_turn.send_reply(session, 1,
                                   str(HERE / "greeting-1.wav"),
                                   use_github=True)
    finally:
        watch_turn.subprocess.run = real_run
    check("github put-file invoked", bool(calls)
          and "put-file" in calls[0]
          and f"relay/{session}/reply-1.wav" in calls[0],
          f"({calls})")
    check("send_reply rc=0", rc == 0)


def main():
    scenario_e2e()
    scenario_reply_before_subscribe()
    scenario_bye_during_wait()
    scenario_combine()
    scenario_idle_subscription()
    scenario_dual_channel()
    print("\nFAILURES:", FAILURES or "none")
    return 1 if FAILURES else 0


if __name__ == "__main__":
    sys.exit(main())
