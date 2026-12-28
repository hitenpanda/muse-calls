#!/usr/bin/env python3
"""Hold-state simulation (max-5s-pause rule, offline).

- Long task: no reply within hold_after -> announcement+music start,
  reply arrival stops hold and plays.
- Caller barges in over music: hold stops, serve returns to listening
  (next utterance collected as a new turn).
- Fast reply: hold never starts.
- Screening mode: hold never starts (acks only).
Run: python3 test_hold_sim.py
"""
import io
import os
import queue
import sys
import threading
import time
import wave
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
os.environ.setdefault("GITHUB_TOKEN", "sim")
import relay  # noqa: E402

FAILURES = []


def check(name, cond, detail=""):
    print(f"{'PASS' if cond else 'FAIL'}: {name} {detail}")
    if not cond:
        FAILURES.append(name)


class FakeCall:
    def __init__(self):
        self.ended = threading.Event()
        self.vad_speaking = threading.Event()
        self._utterances = queue.Queue()
        self._bye = False

    def say(self, text_pcm=b"\x01\x00" * 8000, ago=0.0):
        now = time.time()
        self._utterances.put((text_pcm, now - ago - 1, now - ago, now))

    def next_utterance_meta(self, client, deadline):
        while time.time() < deadline:
            if self.ended.is_set():
                return None
            try:
                return self._utterances.get(timeout=0.05)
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

    def queued_utterances(self):
        return self._utterances.qsize()


class FakeBus:
    def __init__(self):
        self.replies = {}
        self.reply_flags = {}
        self.hold_turns = set()
        self.reply_event = threading.Event()
        self.published = []
        self.interim_done_at = None  # calm-wait line finished at
        self.chunks = None
        self.chunk_turn_played = None

    def publish_transcript(self, payload):
        self.published.append(payload)

    def take_reply(self, turn):
        if turn in self.replies:
            return True, self.replies.pop(turn)
        return False, None

    def pop_end_call(self, turn):
        return bool(self.reply_flags.pop(turn, {}).get("end_call"))

    def interim_status(self, turn):
        if self.interim_done_at is None:
            return False, None
        return True, self.interim_done_at


def wav_bytes(rate=8000, seconds=0.2):
    buf = io.BytesIO()
    with wave.open(buf, "wb") as w:
        w.setnchannels(1)
        w.setsampwidth(2)
        w.setframerate(rate)
        w.writeframes(b"\x01\x00" * int(rate * seconds))
    return buf.getvalue()


def run_serve(call, bus, play_hold, mode="owner", hold_after=0.3,
              reply_wait=10):
    played = []
    turns = relay.serve(
        call, bus, "sim-session", time.time() + 20,
        lambda pcm: ("do the long task please", "en"),
        lambda pcm: played.append(len(pcm)) or "played",
        lambda: None,
        reply_wait=reply_wait, mode=mode,
        get_file_fn=lambda path: None,
        play_hold=play_hold, hold_after=hold_after)
    return turns, played


# --- long task: hold starts, reply stops it and plays
call, bus = FakeCall(), FakeBus()
events = []


def play_hold(lang, stop_event):
    events.append(("announce", lang, time.time()))
    events.append(("music", lang, time.time()))
    stop_event.wait(timeout=10)
    events.append(("stopped", lang, time.time()))


call.say(ago=7.5)
bus.interim_done_at = time.time() + 0.1  # music only at >=8s
t0 = time.time()
threading.Timer(1.2, lambda: (bus.replies.__setitem__(1, wav_bytes()),
                               bus.reply_event.set())).start()
threading.Timer(1.6, call.ended.set).start()
turns, played = run_serve(call, bus, play_hold)
kinds = [e[0] for e in events]
check("long task: announcement+music started", kinds[:2] ==
      ["announce", "music"], f"({kinds})")
check("hold started inside budget",
      events and events[0][2] - t0 < 1.2,
      f"({events[0][2] - t0:.2f}s, hold_after=0.3)")
check("reply stopped hold and played",
      "stopped" in kinds and len(played) == 1,
      f"(played={played})")

# --- barge-in over music: hold stops, his speech becomes next turn
call, bus = FakeCall(), FakeBus()
events.clear()
call.say(ago=7.5)
bus.interim_done_at = time.time() + 0.1


def barge():
    time.sleep(0.8)  # hold running by now
    call.vad_speaking.set()
    time.sleep(0.2)
    call.vad_speaking.clear()
    call.say()  # the interrupting utterance
    time.sleep(0.5)
    bus.replies[2] = wav_bytes()
    bus.reply_event.set()
    time.sleep(0.4)
    call.ended.set()


threading.Thread(target=barge, daemon=True).start()
turns, played = run_serve(call, bus, play_hold)
check("barge-in stopped hold", "stopped" in [e[0] for e in events])
check("interrupting speech collected as turn 2",
      len(bus.published) == 2 and turns == 2,
      f"(published={len(bus.published)} turns={turns})")

# --- fast reply: no hold
call, bus = FakeCall(), FakeBus()
events.clear()
call.say()
bus.replies[1] = wav_bytes()
threading.Timer(0.5, call.ended.set).start()
run_serve(call, bus, play_hold)
check("fast reply: hold never started", events == [], f"({events})")

# --- screening: no hold music
call, bus = FakeCall(), FakeBus()
events.clear()
call.say()
threading.Timer(1.0, lambda: (bus.replies.__setitem__(1, wav_bytes()),
                               bus.reply_event.set())).start()
threading.Timer(1.4, call.ended.set).start()
run_serve(call, bus, play_hold, mode="screening",
          )
check("screening: hold never started", events == [], f"({events})")

# --- explicit agent hold flag starts immediately
call, bus = FakeCall(), FakeBus()
events.clear()
bus.hold_turns.add(1)
call.say()
threading.Timer(0.9, lambda: (bus.replies.__setitem__(1, wav_bytes()),
                               bus.reply_event.set())).start()
threading.Timer(1.3, call.ended.set).start()
t0 = time.time()
run_serve(call, bus, play_hold, hold_after=60)
check("explicit --hold alone starts NO music (needs calm line)",
      events == [], f"({events})")

print()
if FAILURES:
    print(f"FAILURES: {FAILURES}")
    sys.exit(1)
print("ALL PASS")
