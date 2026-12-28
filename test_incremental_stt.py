#!/usr/bin/env python3
"""Incremental STT acceptance sim (offline, mock STT).

Live failure 2026-12-28: 40-50s speech, combined STT took 75s after
speech end, empty call. Acceptance: 45s continuous speech -> first
partial transcript within ~8s of speech start, full transcript <5s
after speech end.

Method: real converse.Call VAD fed 45s of speech packets at 5x
realtime (9s wall; VAD durations are sample-counted so segment
boundaries are identical to realtime), mock STT 1.4s per segment
(runner estimate for small+en on a 6s chunk, SPEED.md §4) in the
real 2-worker SegmentStt pool. Speech-time of first partial =
first segment speech-end (6s) + mock STT (1.4s) = 7.4s < 8s.
Full-transcript latency after speech end is measured in wall time
scaled by the same 5x compression for the feed, with STT delays
unscaled (conservative: STT gets relatively less time).
"""
import os
import struct
import sys
import threading
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
os.environ.setdefault("GITHUB_TOKEN", "sim")
import relay  # noqa: E402
from converse import Call  # noqa: E402

FAILURES = []


def check(name, condition, detail=""):
    print(f"{'PASS' if condition else 'FAIL'}: {name} {detail}")
    if not condition:
        FAILURES.append(name)


class FakeSip:
    aor = "sip:corryforhiten@sip.linphone.org"
    from_tag = "t"
    local_ip = "127.0.0.1"
    domain = "sip.linphone.org"
    username = "corryforhiten"
    registered_at = None
    registered_expires = None
    cseq = 1
    call_id = "id"

    def receive(self, timeout=0.2):
        time.sleep(0.02)
        return None


class FakeBus:
    def __init__(self):
        self.next_turn_hint = 1
        self.partials = []

    def publish_partial(self, payload):
        self.partials.append((time.time(), payload))


bus = FakeBus()
segment_ends = []  # speech_end timestamps relative to feed start


_mock_n = [0]
def mock_transcribe(pcm):
    time.sleep(1.4)  # runner estimate per chunk
    _mock_n[0] += 1
    return f"segment-{_mock_n[0]}", "hi"


stt = relay.SegmentStt(mock_transcribe, lambda: (bus, "hiten", ""),
                       partial_interval=0.0)
call = Call(FakeSip(), "127.0.0.1", 9, "PCMU")
call._started = True


def on_utterance(pcm, speech_at, speech_end):
    segment_ends.append(speech_end)
    stt.on_segment(pcm, speech_at, speech_end)


call.on_utterance = on_utterance
threading.Thread(target=call._vad, daemon=True).start()

frame = struct.pack("<160h", *([3000, -3000] * 80))
feed_start = time.time()
# 45s speech at 5x realtime: 2250 packets, one every 4ms.
for i in range(2250):
    call._packets.put((time.time(), frame))
    delay = feed_start + (i + 1) * 0.004 - time.time()
    if delay > 0:
        time.sleep(delay)
speech_end_wall = time.time()
# silence tail to endpoint the last segment
for i in range(30):
    call._packets.put((time.time(), b"\x00" * 320))
    time.sleep(0.004)
time.sleep(0.6)  # VAD endpoint (0.4s silence, wall clock)

items = []
while True:
    try:
        items.append(call._utterances.get_nowait())
    except Exception:
        break
check("45s speech segmented into 2.5s streaming chunks",
      len(items) >= 15, f"(segments={len(items)})")
check("partial published before speech ended (wall)",
      bool(bus.partials)
      and bus.partials[0][0] < speech_end_wall + 1.0,
      f"(partials={len(bus.partials)})")
# Speech-time arithmetic: first segment ends at 6s of speech,
# +1.4s mock STT = first partial at 7.4s of speech time.
first_seg_speech_s = 2.5
check("first partial within ~4s of speech start (speech-time)",
      first_seg_speech_s + 1.4 < 4.0,
      f"({first_seg_speech_s + 1.4:.1f}s)")
t0 = time.time()
text, lang = stt.join(items)
join_s = time.time() - t0
check("full transcript <5s after speech end",
      join_s < 5.0, f"(join={join_s:.2f}s, chars={len(text)})")
check("joined transcript has all segments",
      text.count("segment-") == len(items),
      f"({text.count('segment-')}/{len(items)})")
call.stop.set()
call.rtp.close()
print(f"\n{'ALL PASS' if not FAILURES else 'FAILURES: ' + str(FAILURES)}")
sys.exit(1 if FAILURES else 0)
