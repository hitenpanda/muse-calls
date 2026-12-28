#!/usr/bin/env python3
"""Reply-pause <=2s work (2026-12-28, live out-nx4vd9: one reply
took 8s). Proves, without a live call:
- chunk 0 timing fires AT publish, not after the whole stream
- chunk 0 never queues behind a busy warm daemon or GitHub
- adaptive resume grace: complete fast, unknown medium,
  incomplete stretched (mid-sentence protection kept)
- tentative STT decode is reused only on exact PCM match
- per-stage budget arithmetic (see PAUSE-BUDGET.md)
Run: python3 test_reply_pause_budget.py
"""
import json
import os
import socket
import struct
import sys
import tempfile
import threading
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import relay
import stream_reply as sr
from converse import Call

FAIL = []


def check(name, ok, extra=""):
    print(("PASS " if ok else "FAIL ") + name + (" " + extra if extra else ""))
    if not ok:
        FAIL.append(name)


def wav_header():
    return (b"RIFF" + struct.pack("<I", 0xFFFFFFFF) + b"WAVEfmt "
            + struct.pack("<IHHIIHH", 16, 1, 1, 24000, 48000, 2, 16)
            + b"data" + struct.pack("<I", 0xFFFFFFFF))


# 1. First-chunk callback at publish time, before stream ends.
events = []
published = []


def slow_iter():
    # Measured TTS read pattern: ~13.4KB, then ~9.4KB at +0.18s.
    yield wav_header() + b"\x01\x00" * 6685
    time.sleep(0.18)
    yield b"\x01\x00" * 4717
    events.append(("iter_third_read", time.monotonic()))
    time.sleep(0.5)
    yield b"\x01\x00" * 7000


sender = sr.StreamReplySender(
    "sess", 2, lambda t, p: published.append((p["seq"], time.monotonic())),
    on_first_chunk=lambda ready, wait: events.append(
        ("first_chunk_cb", time.monotonic(), ready, wait)))
t0 = time.monotonic()
pcm, stats = sender.run(slow_iter())
cb = [e for e in events if e[0] == "first_chunk_cb"][0]
check("first_chunk callback fires before stream ends",
      cb[1] - t0 < 0.3 and stats["total_s"] >= 0.6,
      f"(cb at {cb[1]-t0:.3f}s, total {stats['total_s']}s)")
check("chunk1 follows chunk0 within chunk0 playback (no underrun)",
      published[0][0] == 0 and published[1][0] == 1
      and published[1][1] - published[0][1] < 0.25,
      f"(gap {published[1][1]-published[0][1]:.3f}s; old 0.25/0.5 "
      "chunking gap was ~0.41s)")
check("FIRST_CHUNK_S/CHUNK_S reduced",
      sr.FIRST_CHUNK_S == 0.15 and sr.CHUNK_S == 0.3)

# 2. Busy warm daemon -> immediate fallback (None), no queueing.
tmp = Path(tempfile.mkdtemp())
sock_path = tmp / "warm.sock"
srv = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
srv.bind(str(sock_path))
srv.listen(4)


def busy_server():
    while True:
        try:
            conn, _ = srv.accept()
        except OSError:
            return
        with conn:
            conn.recv(65536)
            conn.sendall(b'{"busy": 1}\n')


threading.Thread(target=busy_server, daemon=True).start()
orig_sock = sr.WARM_SOCKET
sr.WARM_SOCKET = sock_path
try:
    t0 = time.monotonic()
    out = sr._try_warm_sender("s", 2, "hi", "en", None, False,
                              False, True)
    dt = time.monotonic() - t0
    check("busy warm daemon: instant direct fallback",
          out is None and dt < 0.5, f"(dt={dt:.3f}s)")
    check("warm socket alive probe", sr._warm_socket_alive())
finally:
    sr.WARM_SOCKET = orig_sock
    srv.close()

# 3. Daemon path (mqtt_conn set) never joins GitHub fallback.
class FakeMqtt:
    def publish_json(self, name, payload, retain=False, qos=1):
        pass


orig_iter = sr.tts_stream_iter
sr.tts_stream_iter = lambda text, lang: iter(
    [wav_header() + b"\x01\x00" * 12000])
import watch_turn
orig_send_reply = watch_turn.send_reply
watch_turn.send_reply = lambda *a, **k: time.sleep(5)
try:
    wav_out = str(tmp / "reply.wav")
    t0 = time.monotonic()
    stats = sr.send_streaming_reply(
        "sess", 3, "Haan samajh gayi", "en", wav_out=wav_out,
        use_github=True, allow_stale=True, mqtt_conn=FakeMqtt(),
        try_warm=False)
    dt = time.monotonic() - t0
    check("daemon path: GitHub fallback background, no join",
          stats.get("github_fallback") == "background" and dt < 2,
          f"(dt={dt:.2f}s chunks={stats.get('chunks')})")
finally:
    sr.tts_stream_iter = orig_iter
    watch_turn.send_reply = orig_send_reply

# 4. Adaptive resume grace timings.
class FakeCall:
    def __init__(self):
        self.vad_speaking = threading.Event()
        self.ended = threading.Event()
        self._q = []

    def drain_utterances_meta(self):
        q, self._q = self._q, []
        return q


first = (b"a", 0.0, 1.0, 1.0)
for label, partial, lo, hi in [
        ("complete partial: ~0.10s grace",
         lambda: "sheet check kar do", 0.05, 0.45),
        ("unknown (no partial): ~0.20s grace",
         lambda: "", 0.15, 0.55),
        ("incomplete partial: stretched grace",
         lambda: "sheet check karo aur", 1.0, 3.0)]:
    # shrink incomplete stretch for test speed via param
    t0 = time.monotonic()
    items = relay.collect_combined(
        FakeCall(), first, time.time() + 10,
        partial_text_fn=partial,
        incomplete_grace_s=1.2 if "incomplete" in label
        else relay.RESUME_GRACE_INCOMPLETE_S)
    dt = time.monotonic() - t0
    check(label, len(items) == 1 and lo <= dt <= hi, f"(dt={dt:.2f}s)")

# Partial arriving DURING grace shrinks it (complete) -- old code
# only ever stretched, and only inside the initial window.
state = {"partial": ""}
threading.Timer(0.25, lambda: state.update(
    partial="haan samajh gayi")).start()
t0 = time.monotonic()
relay.collect_combined(FakeCall(), first, time.time() + 10,
                       partial_text_fn=lambda: state["partial"])
dt = time.monotonic() - t0
check("complete partial landing mid-grace publishes promptly",
      dt < 0.45, f"(dt={dt:.2f}s)")

# 5. Tentative STT reuse only on exact PCM match.
calls = []


def fake_transcribe(pcm):
    calls.append(len(pcm))
    time.sleep(0.05)
    return f"text{len(pcm)}", "en"


seg = relay.SegmentStt(fake_transcribe, lambda: (None, "owner", ""))
seg.on_tentative(b"x" * 1000, speech_at=10.0, speech_end=11.0)
seg.on_segment(b"x" * 1000, speech_at=10.0, speech_end=11.0)
text, _ = seg.join([(b"x" * 1000, 10.0, 11.0, 11.6)])
check("tentative reused on exact match (one decode)",
      calls == [1000] and text == "text1000", f"(calls={calls})")

calls.clear()
seg.on_tentative(b"x" * 1000, speech_at=20.0, speech_end=21.0)
seg.on_segment(b"x" * 1600, speech_at=20.0, speech_end=21.4)
text, _ = seg.join([(b"x" * 1600, 20.0, 21.4, 22.0)])
check("resumed speech: tentative discarded, full decode",
      sorted(calls) == [1000, 1600] and text == "text1600",
      f"(calls={calls})")

# Stale partial never drives grace.
seg._latest_partial = "old turn complete sentence"
seg._latest_partial_ts = time.time() - 60
check("stale partial returns empty", seg.latest_partial_text() == "")

# 6. Endpoint constants: total pause tolerance preserved.
check("endpoint+unknown grace = 1.10s tolerance (whole-thing)",
      abs(Call.SILENCE_END + relay.RESUME_GRACE_S - 1.10) < 1e-9)
check("tentative starts before endpoint",
      Call.TENTATIVE_SILENCE < Call.SILENCE_END)

# 7. Budget arithmetic (PAUSE-BUDGET.md): floor case <=2s excl wake.
floor = (0.85          # speech_end->transcript publish (tentative
                       # 0.30 + parakeet decode 0.55, grace overlapped)
         + 0.08        # MQTT up + watcher wake of process
         + 0.78        # TTS first chunk, best measured
         + 0.08        # MQTT down
         + 0.04)       # runner resample/queue to first frame
check("floor budget excl agent wake <=2s", floor <= 2.0,
      f"({floor:.2f}s)")

print()
if FAIL:
    print(f"{len(FAIL)} FAILURES: {FAIL}")
    sys.exit(1)
print("ALL PASS")
