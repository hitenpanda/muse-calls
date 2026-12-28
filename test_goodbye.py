#!/usr/bin/env python3
"""Simulation tests for goodbye.py — no call, no network, no SIP.

Covers: detector positives (EN/Hinglish/Hindi), false positives,
goodbye+task, sign-off selection (unique, name phoneticised), and a
mock runner flow: transcript -> detect -> publish end_call flag ->
play sign-off -> send BYE -> status ended -> listener chain continues.
Run: python3 test_goodbye.py
"""
import os
import random
import sys

os.environ.setdefault("OWNER_NAME", "Owner")
os.environ.setdefault("OWNER_TTS_NAME", "Own-er")
os.environ.setdefault("OWNER_TTS_NAME_HI", "ओनर")
from goodbye import (SIGNOFFS, detect_goodbye, phoneticize_for_tts,
                     pick_signoff)

FAILURES = []


def check(name, cond, detail=""):
    print(f"{'PASS' if cond else 'FAIL'}  {name}  {detail}")
    if not cond:
        FAILURES.append(name)


# ---------------------------------------------------------- positives
POSITIVES = [
    "bye", "Bye!", "bye bye", "goodbye", "Good bye Muse",
    "ok bye", "chal bye", "chalo bye", "theek hai bye",
    "hanging up for now", "I'm hanging up", "hang up now",
    "ok talk later", "talk to you later", "catch you later",
    "gotta go", "I have to go now", "that's all for now",
    "phone rakhta hoon", "phone rakhti hu", "rakhta hoon phone",
    "call rakhta hoon", "ab rakhta hoon", "chalo rakhta hoon",
    "alvida", "baad mein baat karte hain",
    "chalo baad mein baat karte hain",
    "अलविदा", "फोन रखता हूँ", "फोन रखती हूँ", "रखता हूँ फोन",
    "चलो बाद में बात करते हैं", "बाद में बात करते हैं",
    "ठीक है रखता हूँ", "गुडबाय",
]
for text in POSITIVES:
    r = detect_goodbye(text)
    check(f"positive: {text!r}", r.is_goodbye and r.confidence >= 0.8,
          f"conf={r.confidence} matched={r.matched!r}")

# ------------------------------------------------------- false positives
NEGATIVES = [
    "by the way, kal sheet check karna",
    "buy the perfume for me",
    "nearby koi cafe hai kya",
    "standby par rakho call ko",
    "he said bye to me yesterday",
    "usne bye bola tha",
    "kal baat karte hain",                       # plan, not hang-up
    "kal baad mein baat karte hain sheet par",   # plan + topic
    "we'll talk later about the sheet",          # plan + topic
    "talk later about the meeting tomorrow",
    "sheet bhej dena kal",
    "haan samajh gaya, aage bolo",
    "",
]
for text in NEGATIVES:
    r = detect_goodbye(text)
    check(f"negative: {text!r}", not r.is_goodbye, f"reason={r.reason}")

# ----------------------------------------------------- goodbye + task
r = detect_goodbye("bye, aur kal sheet bhej dena")
check("goodbye+task detected", r.is_goodbye and r.has_task,
      f"remainder={r.remainder!r}")
r = detect_goodbye("theek hai, phone rakhta hoon, kal remind kar dena")
check("hinglish goodbye+task", r.is_goodbye and r.has_task,
      f"remainder={r.remainder!r}")
r = detect_goodbye("ok bye")
check("plain bye has no task", r.is_goodbye and not r.has_task)

# -------------------------------------------------------- pronunciation
check("en phoneticize", phoneticize_for_tts("Hi Owner, Owner's sheet")
      == "Hi Own-er, Own-er's sheet")
check("hi phoneticize", phoneticize_for_tts("Haan Owner", "hi")
      == "Haan ओनर")
check("chat spelling untouched by detector",
      "Owner" in pick_signoff("en")["chat"])

# ------------------------------------------------------------ sign-offs
for lang in ("en", "hi"):
    lines = SIGNOFFS[lang]
    check(f"{lang} sign-offs unique",
          len({l['tts'] for l in lines}) == len(lines) == 6)
    needle = "Own-er" if lang == "en" else "ओनर"
    check(f"{lang} sign-offs name phoneticised",
          all(needle in l["tts"] for l in lines))
    check(f"{lang} sign-offs no plain Owner in TTS",
          all("Owner" not in l["tts"] for l in lines))
rng = random.Random(7)
prev, repeats = None, 0
for _ in range(60):
    s = pick_signoff("hi", exclude=prev, rng=rng)
    repeats += s["index"] == prev
    prev = s["index"]
check("sign-off never repeats back-to-back", repeats == 0)
s = pick_signoff("en", rng=random.Random(1))
check("sign-off wav names", s["wav"].startswith("signoff-en-")
      and s["wav48"].startswith("signoff48-en-"), str(s))

# ------------------------------------------------- mock runner flow
class MockRunner:
    """Mirrors the PRONUNCIATION.md integration sequence."""
    def __init__(self):
        self.events = []
        self.status = "in-call"
        self.last_signoff = None

    def handle_turn(self, text):
        r = detect_goodbye(text)
        payload = {"turn": 1, "text": text, "end_call": r.is_goodbye,
                   "goodbye": r.as_dict() if r.is_goodbye else None}
        self.events.append(("publish_transcript", payload))
        if not r.is_goodbye:
            self.events.append(("wait_for_reply", None))
            return payload
        if r.has_task:  # acknowledge task first, then end
            self.events.append(("play_ack", r.remainder))
        signoff = pick_signoff(r.language, exclude=self.last_signoff,
                               rng=random.Random(3))
        self.last_signoff = signoff["index"]
        self.events.append(("play_signoff", signoff["wav"]))
        self.events.append(("send_bye", None))          # call.send_bye()
        self.status = "ended"
        self.events.append(("status", "ended"))          # set_status()
        self.events.append(("listener_chain_continues", True))
        return payload


runner = MockRunner()
runner.handle_turn("kal sheet check kar dena")
check("non-goodbye turn waits for reply",
      [e[0] for e in runner.events]
      == ["publish_transcript", "wait_for_reply"]
      and runner.status == "in-call")

runner = MockRunner()
payload = runner.handle_turn("chal bye")
check("goodbye publishes end_call flag", payload["end_call"] is True)
check("goodbye flow sequence",
      [e[0] for e in runner.events] == [
          "publish_transcript", "play_signoff", "send_bye",
          "status", "listener_chain_continues"],
      str([e[0] for e in runner.events]))
check("status ended after BYE", runner.status == "ended")

runner = MockRunner()
runner.handle_turn("bye, aur kal sheet bhej dena")
check("task acknowledged before sign-off/BYE",
      [e[0] for e in runner.events] == [
          "publish_transcript", "play_ack", "play_signoff",
          "send_bye", "status", "listener_chain_continues"])

runner = MockRunner()
runner.handle_turn("फोन रखता हूँ")
signoff_wav = [e[1] for e in runner.events if e[0] == "play_signoff"][0]
check("hindi goodbye picks hindi sign-off",
      signoff_wav.startswith("signoff-hi-"), signoff_wav)

print(f"\n{'ALL PASS' if not FAILURES else 'FAILURES: ' + str(FAILURES)}")
sys.exit(1 if FAILURES else 0)
