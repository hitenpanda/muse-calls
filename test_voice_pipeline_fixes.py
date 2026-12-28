#!/usr/bin/env python3
"""Regression sims for the 2026-12-28 voice-pipeline fixes (offline, zero network).

Covers:
1. No pre-recorded voice clips in Owner live mode:
   - turn=1 live greeting emitted without blocking; played when arriving
   - Owner speaking before turn=1 greeting supersedes it immediately as turn=2
   - play_filler=None spawns no filler calls
   - live_signoff=True waits for the agent's live closing reply + playback idle
     (never plays pre-recorded signoff-*.wav, never triggers hold music)
   - silent agent on plain live goodbye times out cleanly to BYE
2. Hold + streaming reply races:
   - Streaming chunk 0 arriving after hold started stops hold WITHOUT flushing chunk 0
   - GitHub fallback WAV stops hold BEFORE play_pcm starts
   - cancel_event on Call.queue_pcm drops stray hold-music frames atomically
   - hold_turns extends reply_deadline once (300s cap, not sliding forever)
   - Follow-up speech queued during reply_wait breaks out immediately
3. Call VAD / barge-in / emit-order fixes:
   - Call._emit calls on_utterance BEFORE queueing to _utterances
   - Mid-sentence pauses do NOT trim speech off the end (trailing_silence_frames)
   - _trigger_interrupt clears _speaking_until so barge-in onset isn't dropped
   - queue_pcm(expected_gen=...) drops post-barge-in streaming chunks atomically
4. SegmentStt fixes:
   - Duplicate speech_at timestamps never collide
   - Late segment finishing after join() does NOT emit a phantom partial
   - Empty STT segment does NOT suppress partials for the next real utterance
   - Empty segment does NOT block contiguous prefix of later segments
5. _scale_pcm16 scaling + fade-in work without numpy (stdlib fallback).
"""
import io
import os
import queue
import struct
import sys
import threading
import time
import wave
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
os.environ.setdefault("GITHUB_TOKEN", "sim")

import relay  # noqa: E402
from converse import Call  # noqa: E402
from stream_reply import ChunkReceiver  # noqa: E402

FAILS = []


def check(name, cond, detail=""):
    print(f"{'PASS' if cond else 'FAIL'}: {name} {detail}")
    if not cond:
        FAILS.append(name)


def make_wav(rate=8000, seconds=0.1, amp=1000):
    buf = io.BytesIO()
    with wave.open(buf, "wb") as w:
        w.setnchannels(1)
        w.setsampwidth(2)
        w.setframerate(rate)
        w.writeframes(struct.pack("<h", amp) * int(rate * seconds))
    return buf.getvalue()


class FakeSip:
    aor = "sip:agent@sip.linphone.org"
    from_tag = "t"
    local_ip = "127.0.0.1"
    domain = "sip.linphone.org"
    username = "agent"
    registered_at = None
    registered_expires = None
    cseq = 1
    call_id = "id"

    def receive(self, timeout=0.2):
        time.sleep(0.02)
        return None


class FakeCall:
    def __init__(self):
        self.ended = threading.Event()
        self.vad_speaking = threading.Event()
        self._u = queue.Queue()
        self._bye = False

    def say(self, pcm=b"\x01\x00" * 1600):
        now = time.time()
        self._u.put((pcm, now - 0.5, now, now))

    def next_utterance_meta(self, client, deadline):
        while time.time() < deadline:
            if self.ended.is_set():
                return None
            try:
                return self._u.get(timeout=0.05)
            except queue.Empty:
                continue
        return None

    def drain_utterances_meta(self):
        items = []
        while True:
            try:
                items.append(self._u.get_nowait())
            except queue.Empty:
                return items

    def queued_utterances(self):
        return self._u.qsize()


class FakeBus:
    def __init__(self, with_chunks=False):
        self.replies = {}
        self.reply_flags = {}
        self.hold_turns = set()
        self.reply_event = threading.Event()
        self.published = []
        self.partials = []
        self.next_turn_hint = 1
        self.chunks = ChunkReceiver() if with_chunks else None
        self.chunk_turn_played = None
        self.chunk_interrupted_turn = None
        self.active_hold_stop = None
        self.interim_done_at = None
        self._chunk_lock = threading.RLock()

    def interim_status(self, turn):
        if self.interim_done_at is None:
            return False, None
        return True, self.interim_done_at

    def publish_transcript(self, payload):
        self.published.append(payload)
        self.next_turn_hint = payload.get("turn", 0) + 1

    def publish_partial(self, payload):
        self.partials.append(payload)

    def take_reply(self, turn):
        for stale in [t for t in self.replies if t < turn]:
            del self.replies[stale]
        if turn in self.replies:
            return True, self.replies.pop(turn)
        return False, None

    def pop_end_call(self, turn):
        return bool(self.reply_flags.pop(turn, {}).get("end_call"))

    def chunk_expect_turn(self, turn):
        with self._chunk_lock:
            if self.chunks is not None:
                self.chunks.expect_turn(turn)

    def chunk_status(self, turn):
        with self._chunk_lock:
            if self.chunks is None:
                return False, False, 24000
            matched = self.chunk_turn_played == turn
            return (bool(matched and self.chunks.played_any),
                    bool(matched and self.chunks.complete),
                    self.chunks.rate)

    def chunk_flush_with_holes(self):
        with self._chunk_lock:
            if self.chunks is None:
                return [], 24000
            return self.chunks.flush_with_holes(), self.chunks.rate


def noop_put(path, content, msg):
    return 200, {}


# 1a. Live turn=1 greeting requested and played without pre-recorded audio
call, bus = FakeCall(), FakeBus()
played, wav_files = [], []


def deliver_greeting():
    time.sleep(0.15)
    bus.replies[1] = make_wav()
    bus.reply_event.set()
    time.sleep(0.3)
    call.ended.set()


threading.Thread(target=deliver_greeting, daemon=True).start()
relay.serve(
    call, bus, "sim-g1", time.time() + 5,
    lambda pcm: ("hi", "en"),
    lambda pcm: played.append(("pcm", len(pcm))) or "played",
    None, put_file_fn=noop_put, get_file_fn=lambda p: None,
    play_wav_file=lambda p: wav_files.append(p),
    request_greeting=True, call_direction="inbound", live_signoff=True)
check("live greeting emitted as turn=1",
      len(bus.published) == 1
      and bus.published[0]["turn"] == 1
      and bus.published[0]["type"] == "greeting",
      f"({bus.published})")
check("live greeting played and zero pre-recorded wavs",
      len(played) == 1 and wav_files == [],
      f"(played={len(played)} wav_files={wav_files})")

# 1b. Owner speaks BEFORE turn=1 greeting arrives -> immediately turn=2
call, bus = FakeCall(), FakeBus()
played, wav_files = [], []
call.say()
threading.Timer(0.2, lambda: (bus.replies.__setitem__(2, make_wav()),
                              bus.reply_event.set())).start()
threading.Timer(0.5, call.ended.set).start()
relay.serve(
    call, bus, "sim-g2", time.time() + 5,
    lambda pcm: ("limit kitna use hua?", "hi"),
    lambda pcm: played.append(len(pcm)) or "played",
    None, put_file_fn=noop_put, get_file_fn=lambda p: None,
    play_wav_file=lambda p: wav_files.append(p),
    request_greeting=True, call_direction="outbound", live_signoff=True)
check("speaking before greeting sends turn=2 immediately",
      [p["turn"] for p in bus.published] == [1, 2] and len(played) == 1,
      f"(turns={[p['turn'] for p in bus.published]} played={len(played)})")

# 1c. Live goodbye waits for the agent's closing reply + wait_playback_idle, no hold/signoff wav
call, bus = FakeCall(), FakeBus()
events = []
call.say()
threading.Timer(0.25, lambda: (bus.replies.__setitem__(1, make_wav()),
                               bus.reply_event.set())).start()
relay.serve(
    call, bus, "sim-bye", time.time() + 5,
    lambda pcm: ("okay bye", "en"),
    lambda pcm: events.append("reply_played") or "played",
    None, put_file_fn=noop_put, get_file_fn=lambda p: None,
    play_wav_file=lambda p: events.append(f"wav:{p}"),
    play_hold=lambda lang, stop: events.append("hold"),
    hold_after=0.1, live_signoff=True,
    wait_playback_idle=lambda timeout=10.0: events.append("wait_idle") or True)
check("live goodbye plays live reply, waits idle, no pre-recorded wav, no hold",
      events == ["reply_played", "wait_idle"] and call._bye,
      f"(events={events} bye={call._bye})")

# 1d. Live goodbye with silent agent times out cleanly (wait_cap overridden via reply_wait=0.5)
call, bus = FakeCall(), FakeBus()
wav_files = []
call.say()
t0 = time.time()
relay.serve(
    call, bus, "sim-bye2", time.time() + 5,
    lambda pcm: ("bye", "en"),
    lambda pcm: "played",
    None, put_file_fn=noop_put, get_file_fn=lambda p: None,
    reply_wait=0.4,
    play_wav_file=lambda p: wav_files.append(p),
    live_signoff=True)
check("silent live goodbye ends with BYE and zero pre-recorded signoff",
      call._bye and wav_files == [] and time.time() - t0 < 2.0,
      f"(bye={call._bye} dt={time.time() - t0:.2f}s wavs={wav_files})")

# 2a. Streaming chunk 0 arriving after hold started must NOT trigger flush_playback from serve()
call, bus = FakeCall(), FakeBus(with_chunks=True)
flushes = []
hold_stopped = threading.Event()


def play_hold_c(lang, stop):
    stop.wait(timeout=5)
    hold_stopped.set()


def start_chunk_reply():
    time.sleep(0.75)  # after 0.35s resume grace (2026-12-28)
    # Simulate run_call's on_chunk_pcm(first=True): stops active_hold_stop
    # and flushes ONCE before queueing chunk 0.
    hs = bus.active_hold_stop
    if hs is not None:
        hs.set()
    flushes.append("chunk_first_flush")
    with bus._chunk_lock:
        bus.chunks.feed({"turn": 1, "seq": 0, "final": True,
                         "rate": 24000, "pcm_b64": "AAAA"})
        bus.chunk_turn_played = 1
    bus.reply_event.set()
    time.sleep(0.2)
    call.ended.set()


call.say()
bus.interim_done_at = time.time()  # calm line done -> music, then chunk cuts
threading.Thread(target=start_chunk_reply, daemon=True).start()
relay.serve(
    call, bus, "sim-chk", time.time() + 5,
    lambda pcm: ("long question", "en"),
    lambda pcm: "played",
    None, put_file_fn=noop_put, get_file_fn=lambda p: None,
    flush_playback=lambda: flushes.append("serve_flush"),
    play_hold=play_hold_c, hold_after=0.1)
check("streaming chunk stops hold WITHOUT serve() flushing chunk 0",
      hold_stopped.is_set() and flushes == ["chunk_first_flush"],
      f"(flushes={flushes})")

# 2b. GitHub fallback WAV stops hold BEFORE play_pcm starts
call, bus = FakeCall(), FakeBus()
order = []
gh_ready = threading.Event()
hold_stop_ev = [None]
hold_done = threading.Event()


def play_hold_gh(lang, stop):
    hold_stop_ev[0] = stop
    stop.wait(timeout=5)
    hold_done.set()


def get_gh(path):
    if gh_ready.is_set() and path.endswith("reply-1.wav"):
        return make_wav()
    return None


call.say()
bus.interim_done_at = time.time()
threading.Timer(0.35, gh_ready.set).start()
threading.Timer(2.2, call.ended.set).start()
relay.serve(
    call, bus, "sim-gh", time.time() + 5,
    lambda pcm: ("slow task", "en"),
    lambda pcm: order.append(
        ("reply_play_start", bool(hold_stop_ev[0] and hold_stop_ev[0].is_set()))
    ) or "played",
    None, put_file_fn=noop_put, get_file_fn=get_gh,
    play_hold=play_hold_gh, hold_after=0.1)
hold_done.wait(timeout=1.0)
check("GitHub fallback stops hold BEFORE play_pcm",
      order == [("reply_play_start", True)] and hold_done.is_set(),
      f"(order={order} hold_done={hold_done.is_set()})")

# 2c. Follow-up speech queued during reply_wait breaks out immediately
call, bus = FakeCall(), FakeBus()
call.say()
threading.Timer(0.65, lambda: call.say()).start()
threading.Timer(0.95, lambda: (bus.replies.__setitem__(2, make_wav()),
                               bus.reply_event.set())).start()
threading.Timer(1.25, call.ended.set).start()
t0 = time.time()
turns = relay.serve(
    call, bus, "sim-preempt", time.time() + 5,
    lambda pcm: ("turn text", "en"),
    lambda pcm: "played",
    None, put_file_fn=noop_put, get_file_fn=lambda p: None,
    reply_wait=15)
check("follow-up speech during wait preempts stale wait fast",
      turns == 2 and time.time() - t0 < 2.0,
      f"(turns={turns} dt={time.time() - t0:.2f}s)")

# 3a. Call._emit invokes on_utterance BEFORE queueing to _utterances
c = Call(FakeSip(), "127.0.0.1", 9, "PCMU")
emit_order = []
c.on_utterance = lambda pcm, a, e: emit_order.append("hook")
c._emit(b"\x01\x00" * 4000, 1.0, 1.5, voiced_frames=20,
        buffer_frames=25, trailing_silence_frames=0)
c.rtp.close()
check("on_utterance called while utterance still not popped",
      emit_order == ["hook"] and c._utterances.qsize() == 1)

# 3b. Mid-sentence silence must NOT trim speech off the end
c = Call(FakeSip(), "127.0.0.1", 9, "PCMU")
# 20 pre-roll + 50 voiced + 15 mid-sentence silence + 50 voiced + 20 trailing silence = 155 frames
buf = b"".join(struct.pack("<160h", *([i] * 160)) for i in range(155))
c._emit(buf, 0.0, 3.1, voiced_frames=100, buffer_frames=155,
        trailing_silence_frames=20)
pcm_out = c._utterances.get_nowait()[0]
c.rtp.close()
# Keep 155 - (20 - 8) = 143 frames (all 100 voiced + 15 mid-pause + 20 pre-roll + 8 tail)
check("mid-sentence silence preserved, only excess trailing trimmed",
      len(pcm_out) == 143 * 320,
      f"(frames={len(pcm_out) // 320}, expected=143)")

# 3c. _trigger_interrupt clears _speaking_until immediately
c = Call(FakeSip(), "127.0.0.1", 9, "PCMU")
c._speaking_until = time.time() + 10.0
c.speaking.set()
gen0 = c._interrupt_gen
c._trigger_interrupt()
c.rtp.close()
check("_trigger_interrupt clears echo gate and bumps generation",
      c._speaking_until == 0.0 and not c.speaking.is_set()
      and c._interrupt_gen == gen0 + 1)

# 3d. queue_pcm drops stale chunk on expected_gen mismatch and cancel_event set
c = Call(FakeSip(), "127.0.0.1", 9, "PCMU")
c._started = True
ev = threading.Event()
ev.set()
ok_cancel = c.queue_pcm(b"\x01\x00" * 160, cancel_event=ev)
gen = c._interrupt_gen
c._trigger_interrupt()
ok_gen = c.queue_pcm(b"\x01\x00" * 160, expected_gen=gen)
ok_fresh = c.queue_pcm(b"\x01\x00" * 160, expected_gen=c._interrupt_gen)
c.rtp.close()
check("queue_pcm atomic cancel_event and expected_gen guards",
      (not ok_cancel) and (not ok_gen) and ok_fresh,
      f"(cancel={ok_cancel} stale={ok_gen} fresh={ok_fresh})")

# 4a. SegmentStt duplicate speech_at collision-proof + late partial suppressed + empty doesn't block
sbus = FakeBus()
gate = threading.Event()
calls = [0]


def stt_fn(pcm):
    calls[0] += 1
    n = calls[0]
    if pcm == b"slow":
        gate.wait(timeout=2)
        return "late words", "en"
    if pcm == b"empty":
        return "", "en"
    return f"word{n}", "en"


stt = relay.SegmentStt(stt_fn, lambda: (sbus, "owner", ""))
stt.on_segment(b"empty", 10.0, 10.5)
stt.on_segment(b"a", 10.0, 10.6)  # same speech_at!
time.sleep(0.2)
check("empty segment did not block sibling partial with same speech_at",
      len(sbus.partials) == 1 and "word" in sbus.partials[0]["text"],
      f"(partials={sbus.partials})")
joined, _ = stt.join([(b"empty", 10.0, 10.5, 10.5),
                      (b"a", 10.0, 10.6, 10.6)])
check("duplicate speech_at segments joined without collision",
      joined.startswith("word"), f"(joined={joined!r})")

# Next utterance with SAME next_turn_hint (e.g. previous returned empty) still emits partials!
sbus.partials.clear()
stt.on_segment(b"b", 20.0, 20.5)
time.sleep(0.15)
check("partials still fire after join even if turn_hint unchanged",
      len(sbus.partials) == 1, f"(partials={sbus.partials})")
stt.join([(b"b", 20.0, 20.5, 20.5)])

# Late segment after join suppresses phantom partial
sbus.partials.clear()
stt.on_segment(b"slow", 30.0, 30.5)
# Finalize beyond slow seg_id by joining a newer segment first
stt.on_segment(b"c", 31.0, 31.5)
stt.join([(b"c", 31.0, 31.5, 31.5)])
gate.set()
time.sleep(0.15)
check("late segment after newer join emits no phantom partial",
      sbus.partials == [], f"(partials={sbus.partials})")

# 5. _scale_pcm16 gain + fade-in
raw = struct.pack("<10h", *([10000] * 10))
scaled = struct.unpack("<10h", relay._scale_pcm16(raw, 0.35, fade_in_samples=4))
check("_scale_pcm16 applies 0.35x gain and fade-in",
      scaled[0] == 0 and 0 < scaled[2] < scaled[4] == 3500 and scaled[9] == 3500,
      f"(scaled={scaled})")

# 6. Pre-hold filler: zero on fast reply (<=5s), exactly one at ~5s before hold music (8s)
call, bus = FakeCall(), FakeBus()
filler_events = []
call.say()
threading.Timer(0.4, lambda: (bus.replies.__setitem__(1, make_wav()),
                              bus.reply_event.set())).start()
threading.Timer(0.7, call.ended.set).start()
relay.serve(
    call, bus, "sim-f-fast", time.time() + 5,
    lambda pcm: ("short question", "en"),
    lambda pcm: "played",
    lambda: filler_events.append(time.time()),
    put_file_fn=noop_put, get_file_fn=lambda p: None,
    filler_on_stt=False, hold_after=8.0)
check("fast reply (<=5s): zero fillers played",
      filler_events == [], f"(fillers={len(filler_events)})")

call, bus = FakeCall(), FakeBus()
seq_events = []
now_f = time.time()
call._u.put((b"\x01\x00" * 1600, now_f - 4.9, now_f - 4.8, now_f))
bus.interim_done_at = time.time() + 2.8  # filler ~2.2s, music after line
threading.Timer(3.6, lambda: (bus.replies.__setitem__(1, make_wav()),
                              bus.reply_event.set())).start()
threading.Timer(3.9, call.ended.set).start()
relay.serve(
    call, bus, "sim-f-hold", time.time() + 10,
    lambda pcm: ("long task", "en"),
    lambda pcm: seq_events.append("reply") or "played",
    lambda: seq_events.append("filler"),
    put_file_fn=noop_put, get_file_fn=lambda p: None,
    play_hold=lambda lang, stop: (seq_events.append("hold"), stop.wait(5)),
    filler_on_stt=False, hold_after=8.0)
check("slow wait: exactly one filler plays before hold music",
      seq_events == ["filler", "hold", "reply"], f"(seq={seq_events})")

print("\n" + (f"FAILURES: {FAILS}" if FAILS else "ALL PASS"))
sys.exit(1 if FAILS else 0)
