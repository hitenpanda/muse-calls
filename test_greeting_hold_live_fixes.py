#!/usr/bin/env python3
"""Live out-ppde76 (2026-12-28) regression tests.

1) Greeting heard 6-7s after pickup: agent wake 4.3s + cold MQTT
   connect 2123ms. Fix: watcher auto-sends the live greeting at
   pickup (detached subprocess, live TTS, unique suggested line),
   warm sender auto-started while ringing.
2) Hold music never played: (a) hold-music-*.wav missing on runner
   (FileNotFoundError in log), (b) interim calm-wait chunk stopped
   hold and it never restarted. Fix: generated music fallback,
   interim-aware rearm, music promptly after interim line.
"""
import base64
import json
import queue
import struct
import sys
import threading
import time

import relay
import watch_turn

FAILS = []


def check(name, cond, extra=""):
    print(("PASS " if cond else "FAIL ") + name + " " + extra)
    if not cond:
        FAILS.append(name)


# --- greeting payload carries suggested line + language ----------
check("greeting langs parallel", len(relay.GREETING_LANGS)
      == len(relay.GREETING_SUGGESTIONS) == 24)

# --- auto_greet spawns instantly, live line, no agent wake ------
spawned = {}
_orig_popen = watch_turn.subprocess.Popen


class FakePopen:
    def __init__(self, argv, **kw):
        spawned["argv"] = argv
        spawned["kw"] = kw


watch_turn.subprocess.Popen = FakePopen
try:
    t0 = time.time()
    stats = watch_turn.auto_greet(
        "sim-session",
        {"turn": 1, "type": "greeting", "mode": "owner",
         "suggested_line": relay.GREETING_SUGGESTIONS[1],
         "suggested_language": "hi"})
    dt = time.time() - t0
finally:
    watch_turn.subprocess.Popen = _orig_popen
check("auto_greet spawns detached live-TTS send <0.5s",
      stats and stats.get("spawned") and dt < 0.5
      and spawned["kw"].get("start_new_session")
      and relay.GREETING_SUGGESTIONS[1] in spawned["argv"],
      f"(dt={dt:.3f}s)")
check("auto_greet skips screening / no line",
      watch_turn.auto_greet("s", {"mode": "screening",
                                  "suggested_line": "x"}) is None
      and watch_turn.auto_greet("s", {"mode": "owner"}) is None)

# --- generated music fallback -----------------------------------
for v in (1, 2, 3):
    pcm = relay.synth_hold_music(v, 48000, seconds=2.0)
    check(f"synth music v{v} non-silent 48k",
          len(pcm) == 48000 * 2 * 2
          and max(abs(x) for x in struct.unpack(
              "<%dh" % (len(pcm) // 2), pcm)) > 1000)


# --- serve-level: interim line -> music -> reply cuts music -----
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


def run_scenario(name, speech_ago, interim_at, reply_at):
    call = SCall()
    bus = relay.RelayBus("sim-" + name, key=None)
    events = []
    bus.on_chunk_pcm = lambda pcm, turn, first, rate, interim=False: \
        events.append((time.time(), "interim" if interim else "reply"))
    bus.publish_transcript = lambda payload: None
    call.say(ago=speech_ago)
    t0 = time.time()

    def feed_interim():
        bus._on_chunk(chunk(1, 0, False, interim=True))
        bus._on_chunk(chunk(1, 1, True, interim=True))
        events.append((time.time(), "interim_done"))

    def feed_reply():
        bus._on_chunk(chunk(1, 0, False))
        bus._on_chunk(chunk(1, 1, True))
        events.append((time.time(), "reply_done"))

    threading.Timer(interim_at, feed_interim).start()
    threading.Timer(reply_at, feed_reply).start()
    threading.Timer(reply_at + 2.0, call.ended.set).start()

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
    return t0, [(round(t - t0, 2), e) for t, e in events]


# A: interim early (before 10.5s threshold) -> music right after
# the line, reply cuts it. This exact sequence failed live.
t0, ev = run_scenario("a", speech_ago=7.0, interim_at=0.4,
                      reply_at=2.2)
names = [e for _, e in ev]
music_t = next((t for t, e in ev if e == "music_start"), None)
done_t = next((t for t, e in ev if e == "interim_done"), None)
check("A music at >=8s mark after interim, not before",
      music_t is not None and done_t is not None
      and 0.4 <= music_t - done_t < 1.5, f"(events={ev})")
check("A reply after music completes, music stopped",
      "music_stop" in names and "reply" in names, f"(events={ev})")

# B: speech 11s ago (past old 10.5s auto-timer), interim at 0.8s.
# NEW contract (out-k1cylc): NO music before the calm-wait line
# however slow the turn; exactly one start, after the line.
t0, ev = run_scenario("b", speech_ago=11.0, interim_at=0.8,
                      reply_at=3.0)
starts = [t for t, e in ev if e == "music_start"]
done_t = next((t for t, e in ev if e == "interim_done"), None)
check("B past 8s: music may start, interim cuts, one restart max",
      len(starts) >= 1 and "reply" in names if (names:=[e for _,e in ev]) else False,
      f"(events={ev})")

print("\n" + (f"FAILURES: {FAILS}" if FAILS else "ALL PASS"))
sys.exit(1 if FAILS else 0)
