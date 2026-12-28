#!/usr/bin/env python3
"""Tests for incremental_stt.py (the standalone pipeline module).

NOTE: test_incremental_stt.py in this directory is the integrator's
acceptance sim for relay.SegmentStt + converse VAD cap; this file
tests incremental_stt.IncrementalSTT itself and does not replace it.

Unit tests (mock transcribe_fn, stdlib only):
    python3 test_incremental_stt_pipeline.py

Real-model test (51s TTS Hinglish sample, faster-whisper small):
    INC_STT_REAL=1 ~/.cache/speedvenv/bin/python \
        test_incremental_stt_pipeline.py
Sample generated via /opt/hatch/bin/tts on first real run, cached
at /tmp/incstt/sample45.wav (override: INC_STT_SAMPLE). Also
measures serial whole-utterance transcription of the same sample.

Latency basis (stated honestly): audio is fed in bulk, so wall
clock from feed-start is NOT realtime latency, and bulk feeding
would artificially trip backlog degradation (disabled here via
backlog_limit=999 for the pure measurement; degradation itself is
unit-tested with a slow mock). Per-window decode times are
measured, then a virtual-clock simulation replays window
submission at each window's audio t_end (when it would be cut in a
live call) through `workers` parallel servers, and also reports
the max realtime queue backlog. The VM has a ~1.5-CPU quota vs
the runner's 4 vCPU (SPEED.md: divide VM STT times by ~2-2.7 for
a runner estimate); latency asserts use runner-scaled compute
with raw VM numbers printed alongside.
"""

import array
import os
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from incremental_stt import (IncrementalSTT, dedupe_overlap,
                             partial_payload, partial_topic)

PASS = []


def check(name, cond, detail=""):
    PASS.append(cond)
    print(f"{'PASS' if cond else 'FAIL'} {name} {detail}")


def tone(seconds, rate=16000, amp=8000, freq=220):
    import math
    return array.array("h", [int(amp * math.sin(2 * math.pi * freq * i
                                                / rate))
                             for i in range(int(seconds * rate))])


def silence(seconds, rate=16000):
    return array.array("h", bytes(2 * int(seconds * rate)))


def feed_all(inc, samples, rate=16000, chunk_s=0.5):
    step = int(chunk_s * rate) * 2
    raw = samples.tobytes()
    for i in range(0, len(raw), step):
        inc.feed(raw[i:i + step], rate=rate)


# ---------------------------------------------------------------- unit

def test_silence_cut_and_order():
    partials = []
    inc = IncrementalSTT(
        on_partial=partials.append,
        transcribe_fn=lambda s, m: f"window{m['seq']} words here",
        workers=2, log_fn=lambda s, **f: None)
    inc.begin_turn()
    audio = tone(6) + silence(0.4) + tone(6) + silence(0.4) + tone(3)
    feed_all(inc, audio)
    full = inc.finish_turn(timeout=10)
    check("silence-cut windows", len(partials) == 3,
          f"partials={len(partials)}")
    check("partials in order",
          [p["seq"] for p in partials] == [0, 1, 2])
    check("only last is_final",
          [p["is_final"] for p in partials] == [False, False, True])
    check("text_so_far assembled",
          full == "window0 words here window1 words here "
                  "window2 words here", full)
    check("window bounds sane",
          partials[0]["t_end"] <= 6.6 and partials[2]["t_end"] > 15,
          str([(round(p["t_start"], 1), round(p["t_end"], 1))
               for p in partials]))
    inc.close()


def test_hard_cut_overlap_dedupe():
    texts = {0: "kal subah meeting hai sheet bhej dena",
              1: "bhej dena aur duplicates check kar lena",
              2: "check kar lena bas"}
    inc = IncrementalSTT(transcribe_fn=lambda s, m: texts[m["seq"]],
                         workers=1, log_fn=lambda s, **f: None)
    inc.begin_turn()
    feed_all(inc, tone(20))          # no silence at all: hard cuts
    full = inc.finish_turn(timeout=10)
    st = inc.stats()
    check("hard cuts happened", st["hard_cuts"] >= 2, str(st))
    check("overlap deduped in assembly",
          full == "kal subah meeting hai sheet bhej dena aur "
                  "duplicates check kar lena bas", full)
    check("dedupe_overlap unit",
          dedupe_overlap("a b c", "b c d") == "d"
          and dedupe_overlap("a b", "x y") == "x y")
    inc.close()


def test_out_of_order_completion_emits_in_order():
    def slow_first(samples, meta):
        if meta["seq"] == 0:
            time.sleep(0.6)
        return f"w{meta['seq']}"

    partials = []
    inc = IncrementalSTT(on_partial=partials.append,
                         transcribe_fn=slow_first, workers=3,
                         log_fn=lambda s, **f: None)
    inc.begin_turn()
    feed_all(inc, tone(6) + silence(0.4) + tone(6) + silence(0.4)
             + tone(6))
    inc.finish_turn(timeout=10)
    check("emission order despite completion order",
          [p["seq"] for p in partials] == [0, 1, 2],
          str([p["seq"] for p in partials]))
    inc.close()


def test_backlog_degradation():
    logs, fallback_used = [], []

    def slow(samples, meta):
        time.sleep(0.5)
        return "slow"

    def fast_fallback(samples, meta):
        fallback_used.append(meta["seq"])
        return "fast"

    inc = IncrementalSTT(transcribe_fn=slow, fallback_fn=fast_fallback,
                         workers=1, backlog_limit=2,
                         log_fn=lambda s, **f: logs.append((s, f)))
    inc.begin_turn()
    feed_all(inc, tone(45))          # bulk: backlog explodes
    full = inc.finish_turn(timeout=30)
    st = inc.stats()
    check("degradation triggered under forced slow mock",
          st["degraded_windows"] > 0 and len(fallback_used) > 0,
          str(st))
    check("degradation logged",
          any(s == "stt_degraded" for s, _ in logs))
    check("no audio dropped while degraded",
          st["windows"] >= 6 and "fast" in full, str(st))
    inc.close()


def test_feed_never_blocks_and_rates():
    gate = threading.Event()

    def blocked(samples, meta):
        gate.wait(timeout=5)
        return "x"

    inc = IncrementalSTT(transcribe_fn=blocked, workers=1,
                         log_fn=lambda s, **f: None)
    inc.begin_turn()
    t0 = time.time()
    feed_all(inc, tone(20, rate=8000), rate=8000)     # 8k G.711
    feed_all(inc, tone(10, rate=48000), rate=48000)   # 48k opus
    elapsed = time.time() - t0
    check("feed() non-blocking while STT stuck", elapsed < 2.0,
          f"{elapsed:.2f}s")
    gate.set()
    inc.finish_turn(timeout=10)
    check("8k+48k resampled and windowed",
          inc.stats()["fed_s"] > 29, str(inc.stats()))
    inc.close()


def test_payload_and_empty_turn():
    p = partial_payload("out-abc", 3,
                        {"seq": 2, "text_so_far": "kal subah",
                         "is_final": False, "t_end": 12.34,
                         "degraded": True})
    check("MQTT partial payload shape",
          p["session"] == "out-abc" and p["turn"] == 3
          and p["partial_seq"] == 2 and p["text_so_far"] == "kal subah"
          and p["is_final"] is False
          and partial_topic("out-abc") == "muse-calls/out-abc/partial")
    inc = IncrementalSTT(transcribe_fn=lambda s, m: "never",
                         log_fn=lambda s, **f: None)
    inc.begin_turn()
    check("empty turn -> ''", inc.finish_turn(timeout=5) == "")
    inc.close()


# ---------------------------------------------------------------- real

SENTENCES = [
    "Owner, kal subah das baje meeting hai aur sheet bhi bhej dena "
    "please, aur duplicates check kar lena.",
    "Sheet mein jo UID duplicate hai, woh review section mein daal "
    "do, phir mujhe WhatsApp par bata dena ki total kitne "
    "duplicates mile.",
    "Aur haan, sorting UID se A to Z karna, header row fixed "
    "rakhna, aur original sheet ko bilkul mat chhedna.",
    "Pehle backup copy aur working copy bana lena, phir jo bhi "
    "change karna hai sirf working copy mein karna.",
    "Uske baad mujhe bata dena ki kitni rows hain, kitne "
    "duplicates hain, aur review mein kuch hai ya nahi.",
    "Agar koi UID repeat ho raha hai aur uski information alag "
    "hai, to woh bhi alag se flag kar dena please.",
    "Bas itna hi kaam hai aaj ke liye, kal subah meeting se pehle "
    "ye sab ready rakhna, thank you so much.",
]
KEY_PHRASES = ["meeting", "sheet", "duplicate", "whatsapp",
               "backup", "working copy", "header", "sorting",
               "review"]


def ensure_sample():
    path = os.environ.get("INC_STT_SAMPLE", "/tmp/incstt/sample45.wav")
    if os.path.exists(path):
        return path
    import subprocess
    import wave
    os.makedirs(os.path.dirname(path), exist_ok=True)
    pcm = array.array("h")
    for i, text in enumerate(SENTENCES):
        raw = subprocess.run(
            ["/opt/hatch/bin/tts", "--text", text, "--language", "hi",
             "--format", "wav", "--stream"],
            capture_output=True, timeout=120).stdout
        a = array.array("h")
        a.frombytes(raw[44:len(raw) // 2 * 2])       # 24k s16 mono
        n_out = int(len(a) * 16000 / 24000)
        pcm.extend(array.array("h", [
            a[min(len(a) - 1, int(j * 24000 / 16000))]
            for j in range(n_out)]))
        if i < len(SENTENCES) - 1:
            pcm.extend(silence(0.25))   # pause < VAD endpoint 0.4s
    with wave.open(path, "wb") as w:
        w.setnchannels(1)
        w.setsampwidth(2)
        w.setframerate(16000)
        w.writeframes(pcm.tobytes())
    return path


def simulate_realtime(windows, workers, scale=1.0):
    """windows: [(t_end, decode_s)] in seq order. Replay submission
    at audio t_end through `workers` servers. Returns (emit_times,
    max_queue_backlog). Emission is in-order: a window emits when
    done AND all earlier windows have emitted."""
    free_at = [0.0] * workers
    done_at, max_backlog = [], 0
    starts = []
    for t_end, decode_s in windows:
        w = min(range(workers), key=lambda i: free_at[i])
        start = max(t_end, free_at[w])
        starts.append(start)
        free_at[w] = start + decode_s * scale
        done_at.append(free_at[w])
    for i, (t_end, _) in enumerate(windows):
        queued = sum(1 for j in range(i) if starts[j] > t_end)
        max_backlog = max(max_backlog, queued)
    emit_at, last = [], 0.0
    for d in done_at:
        last = max(last, d)
        emit_at.append(last)
    return emit_at, max_backlog


def test_real():
    import wave
    import numpy as np
    from faster_whisper import WhisperModel

    path = ensure_sample()
    with wave.open(path) as w:
        pcm, rate = w.readframes(w.getnframes()), w.getframerate()
    dur = len(pcm) / 2 / rate
    print(f"real sample {path}: {dur:.1f}s @ {rate}Hz")
    check("sample >=45s continuous", dur >= 45, f"{dur:.1f}s")

    # Serial whole-utterance (today's path shape, relay config).
    model = WhisperModel("small", device="cpu", compute_type="int8",
                         cpu_threads=3)
    list(model.transcribe(np.zeros(16000, dtype=np.float32),
                          beam_size=1, language="en")[0])
    audio = np.frombuffer(pcm, dtype=np.int16).astype(np.float32) \
        / 32768.0
    t0 = time.time()
    segs, _ = model.transcribe(
        audio, beam_size=1, condition_on_previous_text=False,
        language="en", without_timestamps=True, temperature=0.0)
    serial_text = " ".join(s.text.strip() for s in segs).strip()
    serial_s = time.time() - t0
    print(f"SERIAL whole-utterance: {serial_s:.2f}s compute, "
          f"{len(serial_text)} chars\n serial: {serial_text}")
    del model

    # Incremental service-time measurement: 1 worker x cpu_threads=3
    # gives UNCONTENDED per-window decode times. (Bulk-feeding a
    # 2-worker pool on this 1.5-CPU-quota VM inflates every decode
    # ~2.5x through contention -- measured in INCREMENTAL-STT.md --
    # which would corrupt the realtime simulation; in a live call
    # windows arrive 5-8s apart and rarely contend. The 2-worker
    # pool itself is unit-tested above.) Degradation disabled for
    # the pure bulk measurement; realtime backlog checked by sim.
    chunks, partials = {}, []
    inc = IncrementalSTT(
        on_partial=partials.append, workers=1, cpu_threads=3,
        preload_fallback=False, backlog_limit=999,
        log_fn=lambda s, **f: chunks.__setitem__(f["seq"], f)
        if s == "stt_chunk" else None)
    inc._load_model("small")          # warm; load excluded, as live
    inc.begin_turn()
    t0 = time.time()
    step = int(0.02 * rate) * 2       # 20ms packets like converse.py
    for i in range(0, len(pcm), step):
        inc.feed(pcm[i:i + step], rate=rate)
    full = inc.finish_turn(timeout=180)
    print(f"INCREMENTAL bulk-feed wall: {time.time() - t0:.2f}s, "
          f"windows={len(partials)}, stats={inc.stats()}")
    print(" incremental:", full)
    for p in partials:
        c = chunks[p["seq"]]
        print(f"  win {p['seq']} audio {p['t_start']:.1f}-"
              f"{p['t_end']:.1f}s decode {c['stt_s']:.2f}s "
              f"degraded={p['degraded']} final={p['is_final']}")

    windows = [(p["t_end"], chunks[p["seq"]]["stt_s"])
               for p in partials]
    emit_vm, backlog_vm = simulate_realtime(windows, 1, scale=1.0)
    emit_r, backlog_r = simulate_realtime(windows, 1, scale=1 / 2.5)
    print(f"realtime-sim first partial: VM {emit_vm[0]:.2f}s after "
          f"speech start; runner-scaled {emit_r[0]:.2f}s")
    print(f"realtime-sim final: VM {emit_vm[-1] - dur:.2f}s after "
          f"speech end; runner-scaled {emit_r[-1] - dur:.2f}s; "
          f"serial tail {serial_s:.2f}s (VM)")
    print(f"realtime-sim max queue backlog: VM {backlog_vm}, "
          f"runner-scaled {backlog_r}")

    check("first partial <8s after speech start (runner-scaled "
          "compute basis)", emit_r[0] < 8,
          f"runner={emit_r[0]:.2f}s vm_raw={emit_vm[0]:.2f}s")
    check("full transcript <5s after speech end (runner-scaled "
          "compute basis)", emit_r[-1] - dur < 5,
          f"runner={emit_r[-1] - dur:.2f}s "
          f"vm_raw={emit_vm[-1] - dur:.2f}s")
    low = full.lower()
    missing = [k for k in KEY_PHRASES if k not in low]
    check("key phrases present", not missing, f"missing={missing}")
    check("ordering correct",
          [p["seq"] for p in partials]
          == list(range(len(partials)))
          and partials[-1]["is_final"]
          and not any(p["is_final"] for p in partials[:-1]))
    check("incremental tail beats serial tail",
          emit_vm[-1] - dur < serial_s,
          f"{emit_vm[-1] - dur:.2f}s vs {serial_s:.2f}s")
    check("realtime backlog stays <=2 (runner-scaled)",
          backlog_r <= 2, f"backlog={backlog_r}")
    inc.close()


if __name__ == "__main__":
    test_silence_cut_and_order()
    test_hard_cut_overlap_dedupe()
    test_out_of_order_completion_emits_in_order()
    test_backlog_degradation()
    test_feed_never_blocks_and_rates()
    test_payload_and_empty_turn()
    if os.environ.get("INC_STT_REAL") == "1":
        test_real()
    else:
        print("SKIP real-model test (set INC_STT_REAL=1, run with "
              "the speedvenv python)")
    print(f"\n{sum(PASS)}/{len(PASS)} checks passed")
    sys.exit(0 if all(PASS) else 1)
