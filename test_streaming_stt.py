#!/usr/bin/env python3
"""On-the-go STT sim (2026-12-28): decode starts 2.5s into speech,
partials publish per segment (no throttle), overlap deduped, final
join only waits for the tail segment.

Mock decode = 1.0s/chunk (runner estimate for base tier; VM bench
base 2.4-3.0s, runner ~2.5x CPU). Speech fed at 5x realtime; VAD
durations are sample-counted so segment boundaries match realtime.
Speech-time arithmetic: first partial = 2.5s segment + 1.0s decode
= 3.5s after speech start (was 6+1.4=7.4s, partials throttled 8s).
Final after speech end = 0.4s endpoint + tail decode <=1.0s = 1.4s
(was ~2.4s live with small)."""
import os, struct, sys, threading, time
from pathlib import Path
HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE)); os.environ.setdefault("GITHUB_TOKEN", "sim")
import relay
from converse import Call
FAIL = []
def check(n, c, d=""):
    print(f"{'PASS' if c else 'FAIL'}: {n} {d}")
    if not c: FAIL.append(n)

# overlap dedupe unit checks
check("dedupe overlap words",
      relay._join_segments(["kal subah meeting hai", "meeting hai aur sheet check karo"])
      == "kal subah meeting hai aur sheet check karo")
check("dedupe no-op", relay._join_segments(["hello", "world"]) == "hello world")

class FakeSip:
    aor="sip:corryforhiten@sip.linphone.org"; from_tag="t"; local_ip="127.0.0.1"
    domain="sip.linphone.org"; username="corryforhiten"; registered_at=None
    registered_expires=None; cseq=1; call_id="id"
    def receive(self, timeout=0.2): time.sleep(0.02); return None
class FakeBus:
    next_turn_hint=1
    def __init__(self): self.partials=[]
    def publish_partial(self, p): self.partials.append((time.time(), p))

bus = FakeBus(); seg_ends = []
def mock(pcm):
    time.sleep(1.0); return f"seg{len(pcm)}", "hi"
stt = relay.SegmentStt(mock, lambda: (bus, "hiten", ""))
check("partial throttle off", stt._partial_interval == 0.0)
call = Call(FakeSip(), "127.0.0.1", 9, "PCMU"); call._started = True
def on_utt(pcm, a, e): seg_ends.append(e); stt.on_segment(pcm, a, e)
call.on_utterance = on_utt
threading.Thread(target=call._vad, daemon=True).start()
frame = struct.pack("<160h", *([3000,-3000]*80))
start = time.time()
for i in range(600):  # 12s speech at 5x
    call._packets.put((time.time(), frame))
    d = start + (i+1)*0.004 - time.time()
    if d > 0: time.sleep(d)
speech_end_wall = time.time()
for i in range(30):
    call._packets.put((time.time(), b"\x00"*320)); time.sleep(0.004)
time.sleep(0.7)
items = []
while True:
    try: items.append(call._utterances.get_nowait())
    except Exception: break
check("12s speech -> >=4 streaming segments", len(items) >= 4, f"({len(items)})")
check("partials published while speaking", bool(bus.partials) and bus.partials[0][0] < speech_end_wall + 0.5,
      f"(partials={len(bus.partials)})")
check("partial payload marked partial/not final",
      all(p.get("partial") and p.get("is_final") is False for _, p in bus.partials))
t0=time.time(); text, _ = stt.join(items); join_s=time.time()-t0
check("final join waits only tail (<=1.2s mock)", join_s <= 1.2, f"({join_s:.2f}s)")
call.stop.set(); call.rtp.close()
print(f"\n{'ALL PASS' if not FAIL else 'FAILURES: '+str(FAIL)}")
sys.exit(1 if FAIL else 0)
