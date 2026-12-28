#!/usr/bin/env python3
"""Live fixes 2026-12-28 19:52: music only >=8s after speech_end
(interim finishing must NOT arm it); reply language matches last
clear turn immediately, short words don't flip-flop."""
import io, os, queue, sys, threading, time, wave
from pathlib import Path
HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE)); os.environ.setdefault("GITHUB_TOKEN", "sim")
import relay
from converse import CallLanguagePinner, guess_language
FAIL = []
def check(name, cond, detail=""):
    print(f"{'PASS' if cond else 'FAIL'}: {name} {detail}")
    if not cond: FAIL.append(name)

# --- language ---
p = CallLanguagePinner(switch_turns=2)
check("english turn -> en", p.update("please check this file now") == "en")
check("hindi turn -> hi immediately",
      p.update("yeh file abhi bhej do") == "hi")
check("english turn -> en immediately",
      p.update("what is the update on this") == "en")
check("short ok stays pinned en", p.update("ok") == "en")
check("hindi again -> hi", p.update("theek hai kal batao") == "hi")
check("short yes stays pinned hi", p.update("yes") == "hi")
check("sheet word alone not hindi",
      guess_language("check the sheet please") == "en")

class FakeCall:
    def __init__(self):
        self.ended = threading.Event(); self.vad_speaking = threading.Event()
        self._u = queue.Queue(); self._bye = False
    def say(self, ago):
        now = time.time()
        self._u.put((b"\x01\x00" * 8000, now - ago - 1, now - ago, now))
    def next_utterance_meta(self, client, deadline):
        while time.time() < deadline:
            if self.ended.is_set(): return None
            try: return self._u.get(timeout=0.05)
            except queue.Empty: continue
    def drain_utterances_meta(self): return []
    def queued_utterances(self): return self._u.qsize()

class FakeBus:
    def __init__(self):
        self.replies = {}; self.hold_turns = set()
        self.reply_event = threading.Event(); self.published = []
        self.chunks = None; self.chunk_turn_played = None
        self.interim_done_at = None; self.filler_events = []
    def interim_status(self, turn):
        if self.interim_done_at is None: return False, None
        return True, self.interim_done_at
    def publish_transcript(self, p): self.published.append(p)
    def publish_filler_needed(self, turn, lang, se, el):
        self.filler_events.append((turn, round(el, 1)))
    def take_reply(self, turn):
        return (True, self.replies.pop(turn)) if turn in self.replies else (False, None)
    def pop_end_call(self, turn): return False

def wav_bytes():
    buf = io.BytesIO()
    with wave.open(buf, "wb") as w:
        w.setnchannels(1); w.setsampwidth(2); w.setframerate(8000)
        w.writeframes(b"\x01\x00" * 1600)
    return buf.getvalue()

def scenario(ago, reply_at, interim=False):
    """speech ended `ago`s before wait; reply lands reply_at into wait,
    i.e. ago+reply_at after speech_end."""
    call, bus, events = FakeCall(), FakeBus(), []
    def play_hold(lang, stop_event):
        events.append(("music_start", time.time()))
        while not stop_event.is_set() and not call.ended.is_set():
            time.sleep(0.018)
        events.append(("music_stop", time.time()))
    call.say(ago); t0 = time.time()
    if interim: bus.interim_done_at = t0 + 0.2
    threading.Timer(reply_at, lambda: (bus.replies.__setitem__(1, wav_bytes()),
                                       bus.reply_event.set())).start()
    threading.Timer(reply_at + 0.6, call.ended.set).start()
    played = []
    relay.serve(call, bus, "sim", time.time() + 30,
                lambda pcm: ("task please", "en"),
                lambda pcm: played.append(time.time()) or "played",
                lambda: None, reply_wait=30,
                get_file_fn=lambda path: None, play_hold=play_hold)
    return t0, events, played, bus

# reply at speech_end+4s, interim finished at +3.2s: NO music
t0, ev, played, bus = scenario(ago=3.0, reply_at=1.0, interim=True)
check("reply at 4s + interim done: no music", ev == [] and len(played) == 1,
      f"(events={ev})")
# reply at +6s, interim done: NO music (the live complaint)
t0, ev, played, bus = scenario(ago=5.0, reply_at=1.0, interim=True)
check("reply at 6s + interim done: no music", ev == [] and len(played) == 1,
      f"(events={ev})")
# filler_needed at 3s mark (before any interim): reply at +4s
t0, ev, played, bus = scenario(ago=2.0, reply_at=2.0)
check("filler_needed fired once at >=3s, no music",
      len(bus.filler_events) == 1 and bus.filler_events[0][1] >= 3.0
      and ev == [], f"({bus.filler_events} events={ev})")
# no reply until +9s: music at ~+8s, reply cuts it
t0, ev, played, bus = scenario(ago=7.5, reply_at=1.5, interim=True)
kinds = [e[0] for e in ev]
check("music after 8s only", kinds[:1] == ["music_start"]
      and ev[0][1] - t0 >= 0.4, f"({kinds} start={ev[0][1]-t0:.2f}s)" if ev else "(none)")
check("reply cuts music", "music_stop" in kinds and len(played) == 1)

print("\n" + (f"FAILURES: {FAIL}" if FAIL else "ALL PASS"))
sys.exit(1 if FAIL else 0)
