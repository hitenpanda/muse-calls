#!/usr/bin/env python3
"""Hold threshold proof (live bug 2026-12-28): announcement+music
ONLY if no reply by 8s after speech end.
(a) reply at 3s -> no hold  (b) reply at 6s -> no hold
(c) no reply by 8s -> announcement + real music frames >0,
    reply at 12s cuts music. Run: python3 test_hold_threshold_sim.py
"""
import io, os, queue, sys, threading, time, wave
from pathlib import Path
HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE)); os.environ.setdefault("GITHUB_TOKEN", "sim")
import relay
FAIL = []
def check(name, cond, detail=""):
    print(f"{'PASS' if cond else 'FAIL'}: {name} {detail}")
    if not cond: FAIL.append(name)

class FakeCall:
    def __init__(self):
        self.ended = threading.Event(); self.vad_speaking = threading.Event()
        self._u = queue.Queue(); self._bye = False
    def say(self):
        now = time.time(); self._u.put((b"\x01\x00" * 8000, now - 1, now, now))
    def next_utterance_meta(self, client, deadline):
        while time.time() < deadline:
            if self.ended.is_set(): return None
            try: return self._u.get(timeout=0.05)
            except queue.Empty: continue
    def drain_utterances_meta(self):
        items = []
        while True:
            try: items.append(self._u.get_nowait())
            except queue.Empty: return items
    def queued_utterances(self): return self._u.qsize()

class FakeBus:
    def __init__(self):
        self.replies = {}; self.hold_turns = set()
        self.reply_event = threading.Event(); self.published = []
        self.chunks = None; self.chunk_turn_played = None
    def publish_transcript(self, p): self.published.append(p)
    def take_reply(self, turn):
        return (True, self.replies.pop(turn)) if turn in self.replies else (False, None)
    def pop_end_call(self, turn): return False

def wav_bytes():
    buf = io.BytesIO()
    with wave.open(buf, "wb") as w:
        w.setnchannels(1); w.setsampwidth(2); w.setframerate(8000)
        w.writeframes(b"\x01\x00" * 1600)
    return buf.getvalue()

def scenario(reply_at):
    call, bus, events = FakeCall(), FakeBus(), []
    frames = [0]
    def play_hold(lang, stop_event):
        events.append(("announce", time.time()))
        # Real music file through the real decoder, paced frames.
        music = relay.wav_to_pcm(
            (HERE / "hold-music-1-8k.wav").read_bytes(), 8000)
        events.append(("music_start", time.time()))
        i = 0
        while not stop_event.is_set() and not call.ended.is_set():
            i = (i + 320) % len(music); frames[0] += 1
            time.sleep(0.018)
        events.append(("music_stop", time.time()))
    call.say(); t0 = time.time()
    threading.Timer(reply_at, lambda: (bus.replies.__setitem__(1, wav_bytes()),
                                       bus.reply_event.set())).start()
    threading.Timer(reply_at + 0.6, call.ended.set).start()
    played = []
    relay.serve(call, bus, "sim", time.time() + 30,
                lambda pcm: ("task please", "en"),
                lambda pcm: played.append(time.time()) or "played",
                lambda: None, reply_wait=30,
                get_file_fn=lambda path: None, play_hold=play_hold)
    return t0, events, frames[0], played

for at in (3, 6):
    t0, ev, fr, played = scenario(at)
    check(f"reply at {at}s: no hold announcement/music",
          ev == [] and fr == 0 and len(played) == 1, f"(events={ev} frames={fr})")

t0, ev, fr, played = scenario(12)
kinds = [e[0] for e in ev]
check("no reply by 8s: announcement then music", kinds[:2] == ["announce", "music_start"], f"({kinds})")
check("announcement at >=8s after speech end",
      ev and ev[0][1] - t0 >= 7.8, f"({ev[0][1]-t0:.2f}s)" if ev else "")
check("music frames actually sent >0", fr > 50, f"(frames={fr})")
check("reply at 12s cut music and played",
      "music_stop" in kinds and len(played) == 1
      and ev[-1][1] - t0 < 12.6, f"(stop={ev[-1][1]-t0:.2f}s)" if ev else "")
check("single announcement, no loop", kinds.count("announce") == 1)

print("\n" + (f"FAILURES: {FAIL}" if FAIL else "ALL PASS"))
sys.exit(1 if FAIL else 0)
