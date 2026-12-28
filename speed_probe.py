#!/usr/bin/env python3
"""Latency probes for the Linphone relay call (workstream B: speed).

Subcommands (each prints a markdown table + writes JSON to --out):
  tts   /opt/hatch/bin/tts file mode vs --stream (wav + mp3), first-byte
        and total time, short/medium/long x English/Hinglish, N runs.
  mqtt  publish->watcher-exit latency against broker.emqx.io on a
        throwaway topic (real watch_turn.py process), connect+subscribe
        cost, QoS0 vs QoS1, retained-on-late-subscribe, chunk-sized
        payload delivery.
  stt   faster-whisper configs on TTS-generated Hinglish/English
        samples at 8k (relay upsample path) and true 16k. Needs
        faster-whisper importable (venv); models small/base cached,
        small.en / distil-small.en attempted if downloadable.
  vad   endpointing simulation: synthetic pause patterns through the
        current converse.py VAD logic vs proposed values.

Never calls the owner; MQTT topics are random throwaway probe topics.
"""
import argparse
import json
import os
import random
import statistics
import string
import subprocess
import sys
import threading
import time
import wave
from pathlib import Path

HERE = Path(__file__).resolve().parent
TTS = "/opt/hatch/bin/tts"

TEXTS = [
    # (label, language, text)  ~5 / ~15 / ~30 words
    ("en-short", "en", "Got it. Doing it now."),
    ("en-med", "en",
     "Got it. I will check the sheet and tell you exactly "
     "what needs fixing first."),
    ("en-long", "en",
     "Got it. I will check the sheet tonight, sort it by UID, "
     "move every duplicate into the duplicate section, flag the "
     "conflicting rows for review, and then call you back with the count."),
    ("hi-short", "hi", "Haan, samajh gayi, abhi karti hoon."),
    ("hi-med", "hi",
     "Haan, samajh gayi. Main sheet check karke batati hoon "
     "ki pehle kya fix karna hai."),
    ("hi-long", "hi",
     "Haan, samajh gayi. Main aaj raat sheet check karke UID se "
     "sort kar dungi, duplicates alag section mein daal dungi, aur jo "
     "rows conflict karein unhe review mein rakh ke tumhe call karke "
     "count bata dungi."),
]


def _median(xs):
    return round(statistics.median(xs), 3) if xs else None


# ---------------------------------------------------------------- TTS
def tts_stream(text, language, fmt):
    """Run tts --stream; return timing dict + raw bytes."""
    args = [TTS, "--text", text, "--language", language,
            "--format", fmt, "--stream"]
    t0 = time.monotonic()
    proc = subprocess.Popen(args, stdout=subprocess.PIPE,
                            stderr=subprocess.PIPE)
    first = None
    chunks = []
    buf = bytearray()
    # time when >=0.25s / >=0.5s of 24kHz s16 mono audio has arrived
    marks = {}
    while True:
        data = os.read(proc.stdout.fileno(), 65536)
        if not data:
            break
        now = time.monotonic() - t0
        if first is None:
            first = now
        chunks.append((round(now, 3), len(data)))
        buf.extend(data)
        if fmt == "wav":
            audio_s = max(0, len(buf) - 44) / 48000.0
            for target in (0.25, 0.5, 1.0):
                if target not in marks and audio_s >= target:
                    marks[target] = round(now, 3)
    rc = proc.wait()
    total = time.monotonic() - t0
    return {"rc": rc, "first_byte_s": round(first, 3) if first else None,
            "total_s": round(total, 3), "bytes": len(buf),
            "n_chunks": len(chunks), "chunks": chunks,
            "audio_ready_s": {str(k): v for k, v in marks.items()},
            "head_hex": bytes(buf[:16]).hex()}, bytes(buf)


def tts_file(text, language, out_mp3):
    """Current CALLME procedure: tts file mp3 + ffmpeg to 8k wav."""
    t0 = time.monotonic()
    subprocess.run([TTS, "--text", text, "--language", language,
                    "--output", str(out_mp3)],
                   capture_output=True, timeout=120)
    t_tts = time.monotonic() - t0
    out_wav = str(out_mp3) + ".wav"
    subprocess.run(["ffmpeg", "-y", "-loglevel", "error", "-i",
                    str(out_mp3), "-ar", "8000", "-ac", "1",
                    "-sample_fmt", "s16", out_wav],
                   capture_output=True, timeout=60)
    t_all = time.monotonic() - t0
    dur = None
    try:
        with wave.open(out_wav, "rb") as w:
            dur = round(w.getnframes() / w.getframerate(), 2)
    except Exception:
        pass
    return {"tts_file_s": round(t_tts, 3),
            "ffmpeg_s": round(t_all - t_tts, 3),
            "total_s": round(t_all, 3), "audio_dur_s": dur,
            "bytes": Path(out_mp3).stat().st_size
            if Path(out_mp3).exists() else 0}


def probe_tts(runs, tmpdir):
    rows = []
    # rotate mode order per run to spread warm/cold bias
    modes = ["file", "stream-wav", "stream-mp3"]
    for run in range(runs):
        order = modes[run % 3:] + modes[:run % 3]
        for label, language, text in TEXTS:
            for mode in order:
                if mode == "file":
                    r = tts_file(text, language,
                                 Path(tmpdir) / f"{label}-{run}.mp3")
                else:
                    fmt = mode.split("-")[1]
                    r, raw = tts_stream(text, language, fmt)
                    if fmt == "wav" and r["bytes"] > 44:
                        r["audio_dur_s"] = round((r["bytes"] - 44) / 48000, 2)
                    if run == 0 and label == "hi-short" and fmt == "wav":
                        Path(tmpdir, "stream-sample.wav").write_bytes(raw)
                r.update({"label": label, "mode": mode, "run": run,
                          "words": len(text.split())})
                rows.append(r)
                print(f"{label:9s} {mode:11s} run{run} "
                      f"first={r.get('first_byte_s')} "
                      f"total={r['total_s']} bytes={r['bytes']}",
                      file=sys.stderr, flush=True)
    # summary table
    print("\n| text | words | audio s | file total (med) | "
          "stream-wav first byte | stream-wav 0.25s audio ready | "
          "stream-wav total | stream-mp3 first byte | stream-mp3 total |")
    print("|---|---|---|---|---|---|---|---|---|")
    for label, language, text in TEXTS:
        def sel(mode, key):
            return [r[key] for r in rows if r["label"] == label
                    and r["mode"] == mode and r.get(key) is not None]
        dur = sel("stream-wav", "audio_dur_s") or sel("file", "audio_dur_s")
        ready = [r["audio_ready_s"]["0.25"] for r in rows
                 if r["label"] == label and r["mode"] == "stream-wav"
                 and "0.25" in r.get("audio_ready_s", {})]
        print(f"| {label} | {len(text.split())} | {_median(dur)} | "
              f"{_median(sel('file', 'total_s'))} | "
              f"{_median(sel('stream-wav', 'first_byte_s'))} | "
              f"{_median(ready)} | "
              f"{_median(sel('stream-wav', 'total_s'))} | "
              f"{_median(sel('stream-mp3', 'first_byte_s'))} | "
              f"{_median(sel('stream-mp3', 'total_s'))} |")
    return rows


# ---------------------------------------------------------------- MQTT
def probe_mqtt(runs):
    sys.path.insert(0, str(HERE))
    from mqtt_relay import MqttRelay, topic
    suffix = "".join(random.choices(string.ascii_lowercase + string.digits,
                                    k=8))
    session = f"probe-{suffix}"
    results = {"session": session}

    # 1) connect + subscribe cost (watcher started late pays this)
    costs = []
    for i in range(runs):
        t0 = time.monotonic()
        m = MqttRelay(client_id=f"muse-agent-{session}",
                      clean_session=False).connect()
        m.subscribe(topic(session, "up"), lambda p, r=False: None)
        costs.append(round(time.monotonic() - t0, 3))
        m.close()
        time.sleep(0.3)
    results["connect_subscribe_s"] = costs
    print(f"connect+subscribe: {costs}", file=sys.stderr)

    # 2) publish -> real watch_turn.py process exit (agent wake path)
    exit_times = []
    for turn in range(1, runs + 1):
        proc = subprocess.Popen(
            [sys.executable, str(HERE / "watch_turn.py"), session,
             str(turn), "--no-github", "--timeout", "60"],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        time.sleep(2.5)  # let watcher connect+subscribe (steady state)
        pub = MqttRelay().connect()
        payload = {"turn": turn, "text": "probe", "language": "en",
                   "speech_end_ts": time.time(), "publish_ts": time.time()}
        t0 = time.monotonic()
        pub.publish_json(topic(session, "up"), payload, retain=True,
                         wait_ack=True)
        t_ack = time.monotonic() - t0
        out, _ = proc.communicate(timeout=30)
        t_exit = time.monotonic() - t0
        exit_times.append({"turn": turn, "puback_s": round(t_ack, 3),
                           "publish_to_exit_s": round(t_exit, 3),
                           "out_ok": '"probe"' in out})
        pub.close()
        print(f"watcher exit turn{turn}: ack={t_ack:.3f} "
              f"exit={t_exit:.3f}", file=sys.stderr, flush=True)
    results["watcher_exit"] = exit_times

    # 3) in-process publish->callback, QoS1 vs QoS0, small + chunk-size
    sub = MqttRelay(client_id=f"probe-sub-{suffix}",
                    clean_session=False).connect()
    received = []
    sub.subscribe(topic(session, "down-chunk"),
                  lambda p, r=False: received.append(
                      (time.monotonic(), len(p))))
    time.sleep(1.0)
    pub = MqttRelay().connect()
    for qos in (1, 0):
        for size_label, payload in (
                ("small-json", b'{"turn":1,"text":"hi"}'),
                ("chunk-8.5KB", b"x" * 8536),
                ("wav-60KB", b"x" * 60000)):
            lat = []
            for _ in range(5):
                received.clear()
                t0 = time.monotonic()
                pub.publish(topic(session, "down-chunk"), payload,
                            qos=qos, wait_ack=(qos == 1))
                deadline = time.time() + 5
                while not received and time.time() < deadline:
                    time.sleep(0.002)
                if received:
                    lat.append(round(received[0][0] - t0, 3))
                time.sleep(0.2)
            results[f"pub_to_cb_qos{qos}_{size_label}"] = lat
            print(f"qos{qos} {size_label}: {lat}", file=sys.stderr)

    # 4) retained delivery to a late subscriber
    pub.publish_json(topic(session, "up"),
                     {"turn": 99, "text": "retained-probe"},
                     retain=True, wait_ack=True)
    time.sleep(0.5)
    got = threading.Event()
    t0 = time.monotonic()
    late = MqttRelay(client_id=f"probe-late-{suffix}",
                     clean_session=True).connect()
    late.subscribe(topic(session, "up"),
                   lambda p, r=False: got.set() if b"retained" in p
                   else None)
    got.wait(timeout=10)
    results["retained_late_subscribe_s"] = round(time.monotonic() - t0, 3)
    print(f"retained late subscribe: "
          f"{results['retained_late_subscribe_s']}", file=sys.stderr)
    # cleanup retained
    pub.clear_retained(topic(session, "up"))
    pub.clear_retained(topic(session, "down"))
    pub.close(); sub.close(); late.close()
    return results


# ---------------------------------------------------------------- STT
STT_SAMPLES = [
    ("roman-hinglish", "hi",
     "Kal subah das baje meeting hai, sheet bhi bhej dena "
     "please, aur duplicates check kar lena."),
    ("devanagari", "hi",
     "कल सुबह दस बजे मीटिंग है, शीट भी भेज देना और डुप्लिकेट "
     "चेक कर लेना।"),
    ("mixed-uid", "hi",
     "Sheet mein jo UID duplicate hai, woh review section mein "
     "daal do, phir mujhe WhatsApp par bata dena."),
    ("english", "en",
     "Please check the sheet tomorrow morning and tell me how many "
     "duplicates are there in the list."),
    # long turn (~20s): does STT scale with audio length or stay flat
    # (whisper pads to a 30s encoder window)?
    ("long-hinglish", "hi",
     "Kal subah das baje meeting hai aur sheet bhi bhej dena "
     "please. Sheet mein jo UID duplicate hai woh review section mein "
     "daal do, phir mujhe WhatsApp par bata dena ki total kitne "
     "duplicates mile. Aur haan, sorting UID se A to Z karna, header "
     "row fixed rakhna, aur original sheet ko bilkul mat chhedna, "
     "pehle backup copy aur working copy bana lena."),
]


def make_stt_samples(tmpdir):
    """TTS each sample; return {label: (wav8k_path, wav16k_path, dur)}.
    Cached: existing sample files in tmpdir are reused."""
    out = {}
    for label, language, text in STT_SAMPLES:
        src = Path(tmpdir) / f"stt-{label}-24k.wav"
        if not src.exists():
            _, raw = tts_stream(text, language, "wav")  # 24k s16 mono
            src.write_bytes(raw)
        paths = {}
        for rate in (8000, 16000):
            dst = Path(tmpdir) / f"stt-{label}-{rate}.wav"
            subprocess.run(["ffmpeg", "-y", "-loglevel", "error", "-i",
                            str(src), "-ar", str(rate), "-ac", "1",
                            "-sample_fmt", "s16", str(dst)],
                           check=True, capture_output=True)
            paths[rate] = dst
        with wave.open(str(paths[16000]), "rb") as w:
            dur = w.getnframes() / w.getframerate()
        out[label] = (paths[8000], paths[16000], round(dur, 2), text)
        print(f"sample {label}: {dur:.2f}s", file=sys.stderr)
    return out


def load_pcm(path):
    import numpy as np
    with wave.open(str(path), "rb") as w:
        frames = w.readframes(w.getnframes())
    return np.frombuffer(frames, dtype=np.int16).astype(np.float32) / 32768.0


def relay_upsample_8k_to_16k(audio8k):
    """Exactly relay.py transcribe()'s interpolation."""
    import numpy as np
    return np.interp(np.linspace(0, len(audio8k) - 1, len(audio8k) * 2),
                     np.arange(len(audio8k)), audio8k).astype(np.float32)


def probe_stt(tmpdir, models):
    from faster_whisper import WhisperModel
    samples = make_stt_samples(tmpdir)
    rows = []
    for model_name in models:
        t0 = time.monotonic()
        try:
            model = WhisperModel(model_name, device="cpu",
                                 compute_type="int8",
                                 cpu_threads=os.cpu_count() or 4)
        except Exception as exc:
            print(f"model {model_name} unavailable: {exc}",
                  file=sys.stderr)
            rows.append({"model": model_name, "error": str(exc)[:200]})
            continue
        load_s = round(time.monotonic() - t0, 2)
        print(f"model {model_name} loaded {load_s}s", file=sys.stderr,
              flush=True)
        # warmup (first decode pays lazy init)
        warm = load_pcm(samples["english"][1])
        list(model.transcribe(warm, beam_size=1)[0])
        for label, (p8, p16, dur, text) in samples.items():
            audio16 = load_pcm(p16)
            audio8up = relay_upsample_8k_to_16k(load_pcm(p8))
            # pad with 0.4s pre-roll + 0.5s trailing silence like the
            # real VAD buffer, for the "relay-realistic" variant
            import numpy as np
            padded = np.concatenate(
                [np.zeros(6400, dtype=np.float32), audio8up,
                 np.zeros(8000, dtype=np.float32)])
            variants = [
                ("16k auto", audio16, {}),
                ("8k-up auto (relay now)", padded, {}),
                ("8k-up vad_filter", padded, {"vad_filter": True}),
                ("8k-up no_timestamps", padded,
                 {"without_timestamps": True}),
                ("8k-up lang=hi", padded, {"language": "hi"}),
                ("8k-up lang=en", padded, {"language": "en"}),
            ]
            for vlabel, audio, kw in variants:
                times = []
                transcript = lang = None
                for _ in range(2):
                    t0 = time.monotonic()
                    segments, info = model.transcribe(
                        audio, beam_size=1,
                        condition_on_previous_text=False, **kw)
                    transcript = " ".join(
                        s.text.strip() for s in segments).strip()
                    lang = info.language
                    times.append(time.monotonic() - t0)
                best = min(times)
                rows.append({
                    "model": model_name, "sample": label,
                    "variant": vlabel, "audio_s": dur,
                    "stt_s": round(best, 3),
                    "rtf": round(best / dur, 3),
                    "lang_detected": lang, "transcript": transcript})
                print(f"{model_name} {label} [{vlabel}] "
                      f"{best:.2f}s rtf={best/dur:.2f} lang={lang} "
                      f"{transcript!r}", file=sys.stderr, flush=True)
        rows.append({"model": model_name, "load_s": load_s})
        del model
    # cpu_threads / compute_type sweep on the long sample, small+base
    for model_name in [m for m in models if m in ("small", "base")]:
        p8, p16, dur, _ = samples["long-hinglish"]
        import numpy as np
        padded = np.concatenate(
            [np.zeros(6400, dtype=np.float32),
             relay_upsample_8k_to_16k(load_pcm(p8)),
             np.zeros(8000, dtype=np.float32)])
        for threads in (1, 2, 4):
            for compute in ("int8", "float32"):
                if threads != 2 and compute != "int8":
                    continue
                try:
                    m = WhisperModel(model_name, device="cpu",
                                     compute_type=compute,
                                     cpu_threads=threads)
                except Exception as exc:
                    rows.append({"model": model_name,
                                 "variant": f"threads={threads} {compute}",
                                 "error": str(exc)[:150]})
                    continue
                list(m.transcribe(padded[:16000], beam_size=1)[0])
                t0 = time.monotonic()
                segments, info = m.transcribe(
                    padded, beam_size=1, condition_on_previous_text=False,
                    without_timestamps=True)
                text = " ".join(s.text.strip() for s in segments)
                dt = time.monotonic() - t0
                rows.append({"model": model_name,
                             "sample": "long-hinglish",
                             "variant": f"threads={threads} {compute}",
                             "audio_s": dur, "stt_s": round(dt, 3),
                             "rtf": round(dt / dur, 3),
                             "lang_detected": info.language,
                             "transcript": text.strip()})
                print(f"{model_name} threads={threads} {compute}: "
                      f"{dt:.2f}s", file=sys.stderr, flush=True)
                del m
    # segment-parallel: split long sample into 3 pause-separated
    # segments; earlier segments transcribe DURING speech, so only
    # the last segment's STT lands after speech-end.
    for model_name in [m for m in models if m in ("small", "base")]:
        p8, p16, dur, _ = samples["long-hinglish"]
        audio = load_pcm(p16)
        third = len(audio) // 3
        segs = [audio[:third], audio[third:2 * third], audio[2 * third:]]
        m = WhisperModel(model_name, device="cpu", compute_type="int8",
                         cpu_threads=os.cpu_count() or 4)
        list(m.transcribe(segs[0][:16000], beam_size=1)[0])
        times, texts = [], []
        for seg in segs:
            t0 = time.monotonic()
            segments, info = m.transcribe(
                seg, beam_size=1, condition_on_previous_text=False,
                without_timestamps=True)
            texts.append(" ".join(s.text.strip() for s in segments))
            times.append(round(time.monotonic() - t0, 3))
        rows.append({"model": model_name, "sample": "long-hinglish",
                     "variant": "3 segments (per-seg s)",
                     "audio_s": dur, "stt_s": times[-1],
                     "segment_times_s": times,
                     "transcript": " | ".join(texts)})
        print(f"{model_name} segments: {times}", file=sys.stderr,
              flush=True)
        del m
    return rows


# ---------------------------------------------------------------- VAD
def vad_sim():
    """Simulate converse.py _vad endpointing on synthetic RMS packets.

    Speech = packets at RMS 1500, pauses = RMS 80 (below threshold 350).
    Patterns: sentences with intra-sentence pauses of length P, then
    true end. Endpoint fires SILENCE_END after last loud packet.
    A 'split' = endpoint during an intra-sentence pause.
    Also models collect_combined(): a split is recombined only if the
    continuation is already VAD-active within the 1.5s grace AND its
    utterance endpoints before grace expiry (grace extends only when a
    queued utterance is collected)."""
    results = {}
    for silence_end in (0.5, 0.45, 0.4, 0.35, 0.3):
        splits = {}
        for pause in (0.2, 0.3, 0.35, 0.4, 0.45, 0.5, 0.6, 0.8, 1.0):
            splits[pause] = pause > silence_end
        results[str(silence_end)] = splits
    # filler-queue delay: reply PCM queues FIFO behind filler in _out
    filler_durs = []
    for f in sorted(HERE.glob("filler-[1-6].wav")):
        with wave.open(str(f), "rb") as w:
            filler_durs.append(round(w.getnframes() / w.getframerate(), 2))
    results["filler_durations_s"] = filler_durs
    print("endpoint split if intra-sentence pause > SILENCE_END:")
    for se, splits in results.items():
        if isinstance(splits, dict):
            print(f"  SILENCE_END={se}: splits at pauses "
                  f"{[p for p, s in splits.items() if s]}")
    print(f"filler durations: {filler_durs} "
          f"(reply queues FIFO behind filler: up to "
          f"{max(filler_durs)}s first-frame delay if reply ready early)")
    return results


def probe_stt_quick(tmpdir, models):
    """Trimmed matrix, 1 run each, incremental prints. Focus:
    model size, forced language (en vs hi vs auto), vad_filter,
    without_timestamps, initial_prompt, cpu_threads, segments.
    Input = relay-realistic 8k-upsampled + 0.4/0.5s silence padding."""
    from faster_whisper import WhisperModel
    import numpy as np
    samples = make_stt_samples(tmpdir)
    rows = []

    def padded8(label):
        p8 = samples[label][0]
        return np.concatenate(
            [np.zeros(6400, dtype=np.float32),
             relay_upsample_8k_to_16k(load_pcm(p8)),
             np.zeros(8000, dtype=np.float32)])

    prompt = ("Hinglish conversation. Sheet, UID, "
              "duplicate, review section, WhatsApp, meeting.")
    matrix = [
        ("roman-hinglish", "auto (relay now)", {}),
        ("roman-hinglish", "lang=en", {"language": "en"}),
        ("roman-hinglish", "lang=en+no_ts",
         {"language": "en", "without_timestamps": True}),
        ("roman-hinglish", "lang=en+vad+no_ts",
         {"language": "en", "without_timestamps": True,
          "vad_filter": True}),
        ("roman-hinglish", "lang=en+prompt",
         {"language": "en", "without_timestamps": True,
          "initial_prompt": prompt}),
        ("mixed-uid", "auto", {}),
        ("mixed-uid", "lang=en+no_ts+prompt",
         {"language": "en", "without_timestamps": True,
          "initial_prompt": prompt}),
        ("english", "auto", {}),
        ("english", "lang=en+no_ts",
         {"language": "en", "without_timestamps": True}),
        ("long-hinglish", "auto", {}),
        ("long-hinglish", "lang=en+no_ts",
         {"language": "en", "without_timestamps": True}),
        ("long-hinglish", "lang=en+vad+no_ts",
         {"language": "en", "without_timestamps": True,
          "vad_filter": True}),
    ]
    for model_name in models:
        t0 = time.monotonic()
        try:
            model = WhisperModel(model_name, device="cpu",
                                 compute_type="int8",
                                 cpu_threads=os.cpu_count() or 4)
        except Exception as exc:
            print(f"model {model_name} unavailable: {exc}",
                  file=sys.stderr, flush=True)
            rows.append({"model": model_name, "error": str(exc)[:200]})
            continue
        print(f"model {model_name} loaded "
              f"{time.monotonic()-t0:.1f}s", file=sys.stderr, flush=True)
        list(model.transcribe(padded8("english")[:16000],
                              beam_size=1)[0])  # warmup
        for label, vlabel, kw in matrix:
            audio = padded8(label)
            dur = samples[label][2]
            t0 = time.monotonic()
            segments, info = model.transcribe(
                audio, beam_size=1, condition_on_previous_text=False,
                **kw)
            text = " ".join(s.text.strip() for s in segments).strip()
            dt = time.monotonic() - t0
            row = {"model": model_name, "sample": label,
                   "variant": vlabel, "audio_s": dur,
                   "stt_s": round(dt, 2), "rtf": round(dt / dur, 2),
                   "lang": info.language, "transcript": text}
            rows.append(row)
            print(json.dumps(row, ensure_ascii=False), flush=True)
        # segment-parallel on long sample, lang=en+no_ts
        audio = load_pcm(samples["long-hinglish"][1])
        third = len(audio) // 3
        times, texts = [], []
        for seg in (audio[:third], audio[third:2 * third],
                    audio[2 * third:]):
            t0 = time.monotonic()
            segments, info = model.transcribe(
                seg, beam_size=1, condition_on_previous_text=False,
                language="en", without_timestamps=True)
            texts.append(" ".join(s.text.strip() for s in segments))
            times.append(round(time.monotonic() - t0, 2))
        row = {"model": model_name, "sample": "long-hinglish",
               "variant": "3 segments lang=en (per-seg s)",
               "segment_times_s": times,
               "transcript": " | ".join(texts)}
        rows.append(row)
        print(json.dumps(row, ensure_ascii=False), flush=True)
        del model
    # cpu_threads sweep: roman, lang=en+no_ts, small+base
    for model_name in [m for m in models if m in ("small", "base")]:
        for threads in (1, 2, 4):
            m = WhisperModel(model_name, device="cpu",
                             compute_type="int8", cpu_threads=threads)
            list(m.transcribe(padded8("english")[:16000],
                              beam_size=1)[0])
            t0 = time.monotonic()
            segments, info = m.transcribe(
                padded8("roman-hinglish"), beam_size=1,
                condition_on_previous_text=False, language="en",
                without_timestamps=True)
            text = " ".join(s.text.strip() for s in segments).strip()
            dt = time.monotonic() - t0
            row = {"model": model_name, "sample": "roman-hinglish",
                   "variant": f"threads={threads} lang=en+no_ts",
                   "stt_s": round(dt, 2), "transcript": text}
            rows.append(row)
            print(json.dumps(row, ensure_ascii=False), flush=True)
            del m
    return rows


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("probe", choices=["tts", "mqtt", "stt", "vad"])
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--models", default="small,base")
    parser.add_argument("--quick", action="store_true",
                        help="stt: trimmed matrix, 1 run each")
    parser.add_argument("--tmpdir", default="/tmp/speedprobe")
    parser.add_argument("--out", default=None)
    args = parser.parse_args()
    Path(args.tmpdir).mkdir(parents=True, exist_ok=True)
    if args.probe == "tts":
        data = probe_tts(args.runs, args.tmpdir)
    elif args.probe == "mqtt":
        data = probe_mqtt(args.runs)
    elif args.probe == "stt":
        if args.quick:
            data = probe_stt_quick(args.tmpdir, args.models.split(","))
        else:
            data = probe_stt(args.tmpdir, args.models.split(","))
    else:
        data = vad_sim()
    out = args.out or f"/tmp/speedprobe/{args.probe}.json"
    Path(out).write_text(json.dumps(data, indent=1, ensure_ascii=False))
    print(f"\nwrote {out}", file=sys.stderr)


if __name__ == "__main__":
    main()
