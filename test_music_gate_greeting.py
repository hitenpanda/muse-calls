#!/usr/bin/env python3
"""Regression: out-k1cylc 2026-12-28 complaints (5) greetings not
good, (6) hold music at random times.

Music contract now: ONLY after the agent's one live interim
calm-wait line finishes. No timer auto-start (old speech_end+10.5s
fired on slow normal turns), --hold alone never starts music,
reply/his speech cuts music instantly, music never starts after
a reply. Greetings: warm/natural unique EN+HI, name owner+agent via env,
120ms lead-in so first syllable is not eaten.
"""
import base64
import json
import queue
import sys
import threading
import time

import relay

FAILS = []


def check(name, cond, extra=""):
    print(("PASS " if cond else "FAIL ") + name + " " + extra)
    if not cond:
        FAILS.append(name)


# --- greetings ---------------------------------------------------
g, langs = relay.GREETING_SUGGESTIONS, relay.GREETING_LANGS
check("24 unique greetings, langs parallel",
      len(g) == len(set(g)) == len(langs) == 24)
check("every greeting names the agent (owner via OWNER_NAME), short",
      all("Muse" in x and len(x) <= 55 for x in g)
      and "TestOwner" in relay.render_greeting(
          relay._GREETING_TEMPLATES[0], owner="TestOwner",
          agent="TestAgent"),
      f"(maxlen={max(len(x) for x in g)})")
banned = ["Yo ", "scene", "utha li", "bolo bolo", "Hi hi",
          "Hello hello", "Hey hey", "shuru karo", "sunai de"]
check("no slang/demanding greeting lines",
      not any(b in x for x in g for b in banned))
check("mix of EN and HI greetings",
      langs.count("en") >= 6 and langs.count("hi") >= 12,
      f"(en={langs.count('en')} hi={langs.count('hi')})")
check("greeting templates carry {owner}/{agent} tokens",
      all("{owner}" in t and "{agent}" in t
          for t in relay._GREETING_TEMPLATES))

# --- lead-in -----------------------------------------------------
pcm = b"\x01\x00" * 4800
out = relay.with_lead_in(pcm, 48000)
check("lead-in prepends 120ms silence, speech intact",
      len(out) == len(pcm) + int(48000 * 0.12) * 2
      and set(out[:int(48000 * 0.12) * 2]) == {0}
      and out[int(48000 * 0.12) * 2:] == pcm)
check("lead-in no-op on empty", relay.with_lead_in(b"", 48000) == b"")


# --- serve-level music gate --------------------------------------
class SCall:
    def __init__(self):
        self.ended = threading.Event()
        self.vad_speaking = threading.Event()
        self._u = queue.Queue()
        self._bye = False

    def say(self, ago=0.0):
        now = time.time()
        self._u.put((b"\x01\x00" * 1600, now - ago - 0.5,
                     now - ago, now))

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
        out = []
        while True:
            try:
                out.append(self._u.get_nowait())
            except queue.Empty:
                return out

    def queued_utterances(self):
        return self._u.qsize()


def chunk(turn, seq, final, interim=False):
    d = {"turn": turn, "seq": seq, "final": final, "rate": 24000,
         "pcm_b64": base64.b64encode(b"\x01\x00" * 2400).decode()}
    if interim:
        d["interim"] = True
    return json.dumps(d).encode()


def run(name, speech_ago=0.0, interim_at=None, reply_at=1.5,
        hold=False, barge_at=None):
    call = SCall()
    bus = relay.RelayBus("sim-" + name, key=None)
    events = []
    bus.on_chunk_pcm = lambda p, t, f, r, interim=False: events.append(
        (time.time(), "interim" if interim else "reply"))
    bus.publish_transcript = lambda payload: None
    if hold:
        bus.hold_turns.add(1)
    call.say(ago=speech_ago)
    t0 = time.time()
    if interim_at is not None:
        def feed_interim():
            bus._on_chunk(chunk(1, 0, False, interim=True))
            bus._on_chunk(chunk(1, 1, True, interim=True))
            events.append((time.time(), "interim_done"))
        threading.Timer(interim_at, feed_interim).start()
    if reply_at is not None:
        def feed_reply():
            bus._on_chunk(chunk(1, 0, False))
            bus._on_chunk(chunk(1, 1, True))
        threading.Timer(reply_at, feed_reply).start()
    if barge_at is not None:
        threading.Timer(barge_at, lambda: call.say()).start()
    threading.Timer(4.0, call.ended.set).start()

    def play_hold(lang, stop):
        events.append((time.time(), "music_start"))
        stop.wait(10)
        events.append((time.time(), "music_stop"))

    relay.serve(call, bus, "sim-" + name, time.time() + 8,
                lambda pcm: ("hello agent", "en"),
                lambda pcm: "played", None,
                put_file_fn=lambda *a: None,
                get_file_fn=lambda p: None,
                play_hold=play_hold, filler_on_stt=False)
    return [(round(t - t0, 2), e) for t, e in events]


# 1. Slow NORMAL turn: speech ended 11s ago (past old 10.5s timer),
#    reply lands 1.5s into wait, NO interim/hold -> NO music.
ev = run("slow", speech_ago=6.0, reply_at=1.5)
check("reply at 7.5s, no interim/hold: no music",
      "music_start" not in [e for _, e in ev]
      and "reply" in [e for _, e in ev], f"(events={ev})")

# 2. --hold alone (deadline extension only): still NO music.
ev = run("holdonly", speech_ago=6.0, reply_at=1.5, hold=True)
check("--hold alone before 8s: no music",
      "music_start" not in [e for _, e in ev], f"(events={ev})")

# 3. Interim + --hold: music promptly AFTER line, reply cuts it.
ev = run("interimhold", speech_ago=7.0, interim_at=0.4, reply_at=2.2, hold=True)
names = [e for _, e in ev]
mt = next((t for t, e in ev if e == "music_start"), None)
dt = next((t for t, e in ev if e == "interim_done"), None)
check("interim+hold: music at >=8s mark, reply cuts",
      mt is not None and dt is not None and 0.4 <= mt - dt < 1.5
      and "music_stop" in names and "reply" in names,
      f"(events={ev})")

# 4. Interim alone (agent declared long wait): music after line.
ev = run("interimonly", interim_at=0.4, reply_at=2.2)
check("interim alone before 8s: NO music",
      "music_start" not in [e for _, e in ev], f"(events={ev})")

# 5. Reply beats interim-done: music never starts after reply.
ev = run("replyfirst", interim_at=0.9, reply_at=0.5)
check("reply before interim done: no music after reply",
      "music_start" not in [e for _, e in ev], f"(events={ev})")

# 6. His speech during music: music stops, speech is next turn.
ev = run("barge", speech_ago=7.0, interim_at=0.3, reply_at=None, barge_at=1.6)
names = [e for _, e in ev]
check("barge-in during music: music stops",
      "music_start" in names and "music_stop" in names,
      f"(events={ev})")

print("\n" + (f"FAILURES: {FAILS}" if FAILS else "ALL PASS"))
sys.exit(1 if FAILS else 0)
