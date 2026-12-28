#!/usr/bin/env python3
"""Proof for the Hinglish STT prompt/beam fix (2026-12-28).

Live garbles ("Al-Azaria", "Awar hi hai", "Echolary") traced to
the keyword-list initial_prompt: base+en translated Hinglish to
English or garbled it. A/B on synthetic corpus + held-out TTS set
(bench_stt corpus, whole-decode, VM): keyword prompt mean WER
0.63/0.80, Roman-Hinglish sentence prompt beam2 0.20/0.39,
G.711 0.73 -> 0.28, decode time ~unchanged. Language auto/hi
decoded to Urdu script (WER ~0.93) -- en forcing stays. Small
as primary stays rejected (runner final ~2.9s vs base ~1.1s);
small beam3 rescue + STT_RESCUE_CONF gate untouched. Offline."""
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


p = relay.STT_PROMPT_DEFAULT
check("prompt is Roman-Hinglish sentences, not keyword list",
      "Hinglish mein baat" in p
      and "sheet check karo" in p
      and "mera limit kitna use hua hai" in p)
check("prompt carries domain terms in sentence form, no hardcoded names",
      "Google Sheet" in p and "Google Form" in p
      and "duplicates" in p)
check("prompt has no self-echo phrase",
      "awaaz saaf" not in p.lower())
check("prompt-echo filter drops low-conf echo, keeps confident/short",
      relay.is_prompt_echo("Awaaz saaf aa rahi hai", -1.2)
      and not relay.is_prompt_echo("Awaaz saaf aa rahi hai", -0.5)
      and not relay.is_prompt_echo("sheet check karo", -1.2)
      and relay.is_prompt_echo("mera limit kitna use hua hai", -1.2))
check("prompt has no Devanagari (Roman rule)",
      not any("\u0900" <= ch <= "\u097f" for ch in p))
check("fast beam default is 2", relay.STT_FAST_BEAM_DEFAULT == 2)
check("silence RMS gate sane", 0 < relay.STT_SILENCE_RMS < 0.01)

src = open(os.path.join(os.path.dirname(__file__), "relay.py")).read()
check("decode uses sentence prompt + loop guard",
      "initial_prompt=STT_PROMPT" in src
      and "no_repeat_ngram_size=3" in src)
check("env overrides with safe defaults (STT_PROMPT/STT_FAST_BEAM)",
      'os.environ.get("STT_PROMPT", "")' in src
      and "or STT_PROMPT_DEFAULT" in src
      and '"STT_FAST_BEAM"' in src)
check("fast tier decodes at stt_fast_beam",
      "_decode(fast, audio, beam=stt_fast_beam)" in src)
check("small final beam2 (beam3 truncated/looped on long audio)",
      "_decode(model, audio, beam=2)" in src
      and relay.STT_RESCUE_CONF == -1.60)
check("language=en forcing kept, hi still rejected",
      'os.environ.get("STT_LANGUAGE", "en")' in src
      and 'stt_language = "en"' in src)
check("near-silence gate before normalize/backend",
      "rms < STT_SILENCE_RMS" in src
      and 'log_timing("stt_silence_skip"' in src
      and src.index("stt_silence_skip")
      < src.index("0.001 < rms < 0.08"))
check("temperature 0 + no condition on previous text kept",
      "temperature=0.0" in src
      and "condition_on_previous_text=False" in src)

# Whole-turn final: guard, fallback, speculative reuse, revert flag
def _seg(final_fn):
    return relay.SegmentStt(
        lambda pcm: ("joined segment words here now", "hi"),
        lambda: (None, "owner", ""),
        final_transcribe_fn=final_fn,
        sample_rate_fn=lambda: 8000)

pcm = b"\x01\x00" * 8000
item = [(pcm, 100.0, 101.0, 101.0)]
check("whole-turn final wins over joined segments",
      _seg(lambda p: ("whole turn final text here", "hi")).join(item)[0]
      == "whole turn final text here")
check("word-count guard falls back to joined",
      _seg(lambda p: ("only", "hi")).join(item)[0]
      == "joined segment words here now")
check("empty final falls back to joined",
      _seg(lambda p: ("", "hi")).join(item)[0]
      == "joined segment words here now")
def _boom(p):
    raise RuntimeError("small down")
check("final error falls back to joined",
      _seg(_boom).join(item)[0] == "joined segment words here now")
os.environ["STT_FINAL"] = "segments"
try:
    check("STT_FINAL=segments reverts to joined",
          _seg(lambda p: ("whole turn final text here", "hi"))
          .join(item)[0] == "joined segment words here now")
finally:
    del os.environ["STT_FINAL"]
check("trimmed prompt: no status-claim echo phrases",
      "kaam ho gaya" not in relay.STT_PROMPT_DEFAULT
      and "sun rahi hoon, batao kya hua" in relay.STT_PROMPT_DEFAULT)

print(f"\n{len(FAILS)} failure(s)")
sys.exit(1 if FAILS else 0)
