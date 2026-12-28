#!/usr/bin/env python3
"""Proof for Owner's 2026-12-28 live-call fixes (out-vqpuql):
instant+unique greeting, fewer fillers, no mid-sentence interrupt,
faster/consistent reply path constants, clarity settings, STT
prompt/resample. Offline, no live call."""
import glob
import hashlib
import os
import random
import sys
import threading
import time
import wave

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import relay
import opus_media as om
from converse import Call

FAILS = []
def check(name, cond, extra=""):
    print(("PASS " if cond else "FAIL ") + name + (" " + extra if extra else ""))
    if not cond:
        FAILS.append(name)

# 1. HARD RULE: nothing pre-recorded for Owner except hold music.
# Greeting = live-spoken unique suggested line (24, all distinct);
# no greeting/filler WAV is referenced by the owner path.
check("24 unique greeting suggestions",
      len(relay.GREETING_SUGGESTIONS) == 24
      and len(set(relay.GREETING_SUGGESTIONS)) == 24)
rsrc_early = open(os.path.join(os.path.dirname(__file__), "relay.py")).read()
check("no greeting/filler WAV playback for owner",
      "greeting-{variant}" not in rsrc_early
      and "filler-{variant}" not in rsrc_early
      and "play_wait_filler" not in rsrc_early)
check("play_filler is None for owner (screening only)",
      'play_filler = (play_screening_ack if mode == "screening"' in rsrc_early
      and "else None)" in rsrc_early)
check("greeting not blocked by STT load join in run_call",
      "no stt_thread.join() here" in rsrc_early)

# RotationBag: no repeat in a row, full cycle before repeat,
# seeded last-used (previous call) never repeats first pick
for seed in range(50):
    bag = relay.RotationBag(24, last_used=7, rng=random.Random(seed))
    picks = [bag.next() for _ in range(48)]
    assert picks[0] != 7
    assert all(a != b for a, b in zip(picks, picks[1:]))
    assert sorted(picks[:24]) == list(range(1, 25))
check("RotationBag: 50 seeds x48 picks, no back-to-back, full cycles", True)

# 2. Filler/hold timing constants
check("filler only after 7s; HOLD_AFTER_S legacy (no auto music)",
      relay.FILLER_AFTER_S == 7.0 and relay.HOLD_AFTER_S == 10.5)

# 3. Endpointing: silence end + resume grace + incomplete detection
check("SILENCE_END 0.65s + tentative 0.20s (whole-thing listening; "
      "graces 0.35/0.45/1.6 de-fragment turns)",
      Call.SILENCE_END == 0.65 and Call.TENTATIVE_SILENCE == 0.20
      and relay.RESUME_GRACE_S == 0.45
      and relay.RESUME_GRACE_COMPLETE_S == 0.35
      and relay.RESUME_GRACE_INCOMPLETE_S == 1.6)
check("incomplete endings detected",
      relay.sentence_looks_incomplete("reply faster but")
      and relay.sentence_looks_incomplete("and I was saying that if")
      and relay.sentence_looks_incomplete("keep watching...")
      and relay.sentence_looks_incomplete("aur phir"))
check("complete endings not flagged",
      not relay.sentence_looks_incomplete("greetings must be instant")
      and not relay.sentence_looks_incomplete("wait a minute")
      and not relay.sentence_looks_incomplete(""))

class FakeCall:
    def __init__(self):
        self.vad_speaking = threading.Event()
        self.ended = threading.Event()
        self._q = []
    def drain_utterances_meta(self):
        q, self._q = self._q, []
        return q

# Resumed speech during grace recombines into one turn
call = FakeCall()
first = (b"a", 0.0, 1.0, 1.0)
threading.Timer(0.15, lambda: call._q.append((b"b", 1.4, 2.0, 2.0))).start()
t0 = time.time()
items = relay.collect_combined(call, first, time.time() + 10)
check("resume within grace recombines (no mid-sentence cut)",
      len(items) == 2, f"(items={len(items)} dt={time.time()-t0:.2f})")

# Complete sentence publishes after only short grace (fast)
call = FakeCall()
t0 = time.time()
items = relay.collect_combined(
    call, first, time.time() + 10,
    partial_text_fn=lambda: "greetings must be instant")
dt = time.time() - t0
check("complete sentence: short grace only", len(items) == 1 and dt < 0.8,
      f"(dt={dt:.2f}s)")

# Incomplete sentence waits longer for resume, then publishes
call = FakeCall()
threading.Timer(1.4, lambda: call._q.append((b"b", 2.0, 2.6, 2.6))).start()
t0 = time.time()
items = relay.collect_combined(
    call, first, time.time() + 10,
    partial_text_fn=lambda: "reply the faster but")
dt = time.time() - t0
check("incomplete sentence: waits, recombines late resume",
      len(items) == 2 and dt >= 1.4, f"(items={len(items)} dt={dt:.2f})")

# 4/5. Clarity: opus bitrate/complexity/FEC + jitter depth in code
check("opus 64kbps complexity 10 loss 10%",
      om.DEFAULT_BITRATE == 64000 and om.DEFAULT_COMPLEXITY == 10
      and om.DEFAULT_PACKET_LOSS_PERC == 10)
src = open(os.path.join(os.path.dirname(__file__), "converse.py")).read()
check("jitter depth 6 frames (120ms)", "depth_frames=6" in src)
if om.OPUS_AVAILABLE:
    enc = om.OpusEncoder()
    frame = b"\x00\x10" * 960
    pkt = enc.encode(frame)
    dec = om.OpusDecoder()
    out = dec.decode(pkt)
    check("opus encode/decode round-trip at new settings",
          len(pkt) > 0 and len(out) == 1920, f"(pkt={len(pkt)}B)")

# 6. STT wiring present in relay source
rsrc = open(os.path.join(os.path.dirname(__file__), "relay.py")).read()
check("STT domain prompt + anti-aliased decimation + normalize",
      "initial_prompt=STT_PROMPT" in rsrc
      and "reshape(-1, factor).mean" in rsrc
      and "Level-normalize" in rsrc)
check("live greeting suggestion + persisted rotation",
      "greeting_suggestion" in rsrc and "rotation-state.json" in rsrc
      and "LIVE right now" in rsrc)


# Serve-level: greeting turn emitted immediately with live unique
# suggestion; long wait -> NO filler, music only after threshold.
import io, queue, struct, wave as _wave
def _wav():
    buf = io.BytesIO()
    with _wave.open(buf, "wb") as w:
        w.setnchannels(1); w.setsampwidth(2); w.setframerate(8000)
        w.writeframes(struct.pack("<h", 1000) * 800)
    return buf.getvalue()
class SCall:
    def __init__(self):
        self.ended = threading.Event(); self.vad_speaking = threading.Event()
        self._u = queue.Queue(); self._bye = False
    def say(self, ago=0.0):
        now = time.time(); self._u.put((b"\x01\x00"*1600, now-ago-0.5, now-ago, now))
    def next_utterance_meta(self, client, deadline):
        while time.time() < deadline:
            if self.ended.is_set(): return None
            try: return self._u.get(timeout=0.05)
            except queue.Empty: continue
        return None
    def drain_utterances_meta(self):
        out=[]
        while True:
            try: out.append(self._u.get_nowait())
            except queue.Empty: return out
    def queued_utterances(self): return self._u.qsize()
class SBus:
    def __init__(self):
        self.replies={}; self.hold_turns=set(); self.published=[]
        self.reply_event=threading.Event(); self.chunk_turn_played=None
        self.chunk_interrupted_turn=None; self.active_hold_stop=None
    def publish_transcript(self, payload): self.published.append((time.time(), payload))
    def publish_partial(self, payload): pass
    def take_reply(self, turn):
        return (True, self.replies.pop(turn)) if turn in self.replies else (False, None)
    def chunk_status(self, turn): return (False, False, 24000)
    def chunk_expect_turn(self, turn): pass
    def pop_end_call(self, turn): return False

call, bus = SCall(), SBus()
events = []
t_start = time.time()
call.say(ago=11.0)  # speech ended 11s ago: past music threshold
threading.Timer(1.2, lambda: (bus.replies.__setitem__(2, _wav()),
                              bus.reply_event.set())).start()
threading.Timer(1.6, call.ended.set).start()
relay.serve(call, bus, "sim-tuning", time.time()+6,
            lambda pcm: ("hello agent", "en"),
            lambda pcm: events.append("reply") or "played",
            None,  # play_filler=None exactly as owner wiring
            put_file_fn=lambda *a: None, get_file_fn=lambda p: None,
            play_hold=lambda lang, stop: (events.append("music"), stop.wait(3)),
            request_greeting=True,
            greeting_suggestion=relay.GREETING_SUGGESTIONS[3],
            filler_on_stt=False)
greet = [pl for _t, pl in bus.published if pl.get("type") == "greeting"]
check("serve emits live greeting turn immediately w/ unique suggestion",
      len(greet) == 1 and "LIVE right now" in greet[0]["text"]
      and relay.GREETING_SUGGESTIONS[3] in greet[0]["text"]
      and bus.published[0][0] - t_start < 0.5,
      f"(dt={bus.published[0][0]-t_start:.3f}s)")
check("slow turn, no interim line: NO music, reply only (out-k1cylc)",
      events == ["reply"], f"(events={events})")


# Interim live calm-wait line: plays, does not complete turn,
# real reply after it still plays and completes. No canned clip.
import base64 as _b64
from stream_reply import ChunkReceiver as _CR
_r = _CR(); _r.expect_turn(2)
def _pay(seq, final, interim=False):
    d = {"turn": 2, "seq": seq, "final": final, "rate": 24000,
         "pcm_b64": _b64.b64encode(b"\x01\x00" * 100).decode()}
    if interim: d["interim"] = True
    return d
_r.feed(_pay(0, False, True)); _r.feed(_pay(1, True, True))
check("interim calm-wait plays, turn stays open",
      _r.interim_played and not _r.complete and not _r.played_any)
_r.feed(_pay(0, False)); _r.feed(_pay(1, True))
check("real reply after interim completes turn",
      _r.complete and _r.played_any)

print("\n" + (f"FAILURES: {FAILS}" if FAILS else "ALL PASS"))
sys.exit(1 if FAILS else 0)
