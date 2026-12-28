#!/usr/bin/env python3
"""Proof for the STT rescue-threshold latency fix (live
out-gkd8tm / out-k1cylc, 2026-12-28): the old -0.95 gate rescued
7 of 8 Hinglish segments at conf -0.99..-1.56, each adding a
serial small beam-3 decode (2.9-4.3s). Base transcripts at those
confs already served early in both calls (small still loading)
and hearing worked. Rescue must now fire only on empty text or
conf < STT_RESCUE_CONF (-1.60). Offline, no live call."""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import relay

FAILS = []


def check(name, cond, extra=""):
    print(("PASS " if cond else "FAIL ") + name
          + (" " + extra if extra else ""))
    if not cond:
        FAILS.append(name)


check("STT_RESCUE_CONF is -1.60", relay.STT_RESCUE_CONF == -1.60)

# Live confs from out-gkd8tm/out-k1cylc that must NOT rescue now
# (base accepted; these were the 2.9-4.3s tails / free early turns).
for conf in (-0.99, -1.09, -1.18, -1.33, -1.35, -1.48, -1.56):
    check(f"base accepted at live conf {conf}",
          not relay.stt_needs_rescue("haan bolo", conf))

# Truly bad / empty still rescues (hearing safety kept).
check("rescue at live conf -2.31",
      relay.stt_needs_rescue("kuch", -2.31))
check("rescue just below threshold",
      relay.stt_needs_rescue("kuch", -1.61))
check("no rescue exactly at threshold",
      not relay.stt_needs_rescue("kuch", -1.60))
check("rescue on empty text", relay.stt_needs_rescue("", -0.5))
check("rescue on whitespace text",
      relay.stt_needs_rescue("   ", None))
check("rescue on None text", relay.stt_needs_rescue(None, -0.5))
check("text with conf=None accepted (no evidence of bad decode)",
      not relay.stt_needs_rescue("haan", None))
check("high-conf base accepted",
      not relay.stt_needs_rescue("hello", -0.3))

# Wiring: _transcribe_whisper must use the helper, not a hard
# -0.95 gate; accepted-low-conf logging present for live proof.
src = open(os.path.join(os.path.dirname(__file__), "relay.py")).read()
check("relay uses stt_needs_rescue gate",
      "if not stt_needs_rescue(text, conf):" in src)
check("old -0.95 accept gate gone",
      "conf >= -0.95" not in src)
check("stt_base_accepted timing logged",
      'log_timing("stt_base_accepted"' in src)
check("small rescue decode kept for true rescues",
      'log_timing("stt_rescue_small"' in src
      and '_decode(stt_holder["model"], audio, beam=3)' in src)
# Hearing-working load fix untouched: import-cache retry +
# base-first load order.
check("import cache retry kept",
      "ensure_pip_packages_visible()" in src
      and "from faster_whisper import WhisperModel" in src)
check("base-first load kept (fast before small)",
      src.index('stt_holder["fast"] = WhisperModel')
      < src.index('stt_holder["model"] = WhisperModel'))

# MQTT NODELAY for chunk/transcript publishes.
msrc = open(os.path.join(os.path.dirname(__file__),
                         "mqtt_relay.py")).read()
check("TCP_NODELAY set on MQTT socket",
      "socket.TCP_NODELAY" in msrc)

print(f"\n{len(FAILS)} failure(s)")
sys.exit(1 if FAILS else 0)
