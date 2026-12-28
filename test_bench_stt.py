#!/usr/bin/env python3
"""Unit tests for bench_stt.py scoring/corpus (no models, no network).
Run: python3 test_bench_stt.py"""
import json
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import bench_stt as b

FAIL = []


def check(name, cond, detail=""):
    print(f"{'PASS' if cond else 'FAIL'}: {name} {detail}")
    if not cond:
        FAIL.append(name)


check("wer identical", b.wer("sheet check karo", "Sheet check karo.") == 0)
check("wer one sub", abs(b.wer("a b c d", "a x c d") - 0.25) < 1e-9)
check("wer empty ref", b.wer("", "hello") is None)
check("keywords", b.keyword_hits(["sheet", "karo"], "Sheet check karo") == (2, 2))
check("devanagari detect", b.has_devanagari("शीट check"))
check("roman not devanagari", not b.has_devanagari("sheet check karo"))
check("join dedupe overlap",
      b.join_segments(["kal subah meeting hai",
                       "meeting hai aur sheet check karo"])
      == "kal subah meeting hai aur sheet check karo")
check("join empty", b.join_segments(["", "  "]) == "")

manifest = json.loads((HERE / "stt_bench_corpus" / "manifest.json")
                      .read_text())
by_id = {m["id"]: m for m in manifest}
for needed in ("short_limit", "short_sheet", "medium_codeswitch",
               "tech_en", "long_monologue", "silence", "noise"):
    check(f"corpus has {needed}", needed in by_id)
check("medium 10-15s", 10 <= by_id["medium_codeswitch"]["duration_s"] <= 15,
      f"({by_id['medium_codeswitch']['duration_s']})")
check("long 40-50s", 40 <= by_id["long_monologue"]["duration_s"] <= 50,
      f"({by_id['long_monologue']['duration_s']})")
check("references roman only",
      all(not b.has_devanagari(m["text"]) for m in manifest))
for m in manifest:
    audio = b.load_wav(HERE / "stt_bench_corpus" / m["file"])
    check(f"{m['id']} wav 16k mono duration",
          abs(len(audio) / 16000 - m["duration_s"]) < 0.05)

try:
    import numpy as np
    tone = (0.5 * np.sin(2 * np.pi * 440 *
                         np.arange(16000) / 16000)).astype(np.float32)
    degraded = b.g711_degrade(tone)
    check("g711 degrade keeps length/energy",
          abs(len(degraded) - 16000) <= 2 and
          float(abs(degraded).max()) > 0.2)
except ImportError:
    print("SKIP: numpy not installed (g711 check)")

print(f"\n{'ALL PASS' if not FAIL else 'FAILURES: ' + str(FAIL)}")
sys.exit(1 if FAIL else 0)
