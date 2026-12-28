#!/usr/bin/env python3
"""Incremental (streaming) STT for the Linphone relay.

Why: live call out-fsvnw9 -- the owner spoke 40-50s continuously, VAD
(0.4s endpoint / 30s cap) emitted a few huge utterances, collect
combined them, and serial faster-whisper on the combined audio took
75s speech_end->stt_done. He heard only fillers for ~5 minutes.

This pipeline transcribes DURING speech: PCM chunks are fed as they
arrive, segmented into ~5-8s windows at silence/low-energy
boundaries (hard cut + 0.5s overlap as fallback), transcribed in a
thread pool, and partial transcripts are emitted in order via
callback. At speech end only the final window's STT remains on the
critical path.

Config per SPEED.md section 4: faster-whisper "small", int8,
language="en" forced (Roman Hinglish, ~10x faster than auto/hi
Devanagari decode), beam_size=1, condition_on_previous_text=False,
without_timestamps=True, temperature=0.0 (fallback-decode retries
capped -- they are a tail-latency multiplier on long audio).

Graceful degradation: if the backlog (submitted minus completed
windows) exceeds `backlog_limit` (default 2) when a new window is
submitted, that window (and subsequent ones while backlogged) go to
the fallback path: the "base" model if available/preloaded, else
the primary model with the same capped config. Every switch is
logged (TIMING stt_degraded ...). Degradation never drops audio.

Threading contract:
- feed() is non-blocking and safe to call from the audio/VAD thread;
  it only appends to a buffer and, on a cut, submits to the pool.
  It never waits on transcription. Audio capture cannot stall here.
- on_partial(partial_dict) is called from a worker thread, in
  window order. It must be fast/non-blocking (publish to MQTT,
  append to a list); do not play audio or wait inside it.
- One WhisperModel instance is shared by the pool with
  num_workers=workers (CTranslate2 inter-thread parallelism);
  cpu_threads is intra-op threads per call. Total STT threads =
  workers * cpu_threads. On the 4-vCPU runner keep that <= 3 so a
  core stays free for RTP/media (see INCREMENTAL-STT.md bench).

Partial dict (also the MQTT payload, plus session/turn):
    {"seq": int,            # window index within the turn, 0-based
     "t_start": float,      # s offset of window in the turn audio
     "t_end": float,        # s offset, exclusive
     "text": str,           # this window's transcript (deduped)
     "text_so_far": str,    # assembled transcript up to this window
     "is_final": bool,      # True only for the last window of a turn
     "degraded": bool,      # transcribed on the fallback path
     "stt_s": float}        # wall time for this window's decode

MQTT publish format (topic <namespace>/<session>/partial, QoS1,
not retained): see partial_payload() --
    {"session", "turn", "partial_seq", "text_so_far", "is_final",
     "t_end_s", "degraded", "publish_ts"}
The agent may start thinking on a partial but must reply only on
is_final, unless silence after the last partial exceeds 8s
(interim-ack procedure in INCREMENTAL-STT.md).
"""

import array
import math
import threading
import time
from concurrent.futures import ThreadPoolExecutor

TARGET_RATE = 16000
FRAME_S = 0.02            # 20ms energy frames, matches converse.py
SILENCE_RMS = 350.0       # int16 RMS; converse.py VAD floor is 350


def _resample_int16(samples, src_rate, dst_rate=TARGET_RATE):
    """Linear-interp resample of array('h') -> array('h')."""
    if src_rate == dst_rate or not samples:
        return samples
    n_out = max(1, int(len(samples) * dst_rate / src_rate))
    out = array.array("h", bytes(2 * n_out))
    ratio = src_rate / dst_rate
    last = len(samples) - 1
    for i in range(n_out):
        pos = i * ratio
        lo = int(pos)
        hi = lo + 1 if lo < last else last
        frac = pos - lo
        out[i] = int(samples[lo] * (1.0 - frac) + samples[hi] * frac)
    return out


def _frame_rms(samples, frame_len):
    """RMS per 20ms frame of array('h') -> list[float]."""
    n_frames = len(samples) // frame_len
    if n_frames == 0:
        return []
    try:
        import numpy as np
        a = np.frombuffer(samples.tobytes(), dtype=np.int16) \
            [:n_frames * frame_len].astype(np.float32)
        a = a.reshape(n_frames, frame_len)
        return np.sqrt((a * a).mean(axis=1)).tolist()
    except ImportError:
        pass
    out = []
    for i in range(n_frames):
        acc = 0
        for v in samples[i * frame_len:(i + 1) * frame_len]:
            acc += v * v
        out.append(math.sqrt(acc / frame_len))
    return out


def _norm_word(w):
    return w.strip(".,!?;:\"'()[]").lower()


def dedupe_overlap(prev_text, next_text, max_words=8):
    """Drop a repeated prefix of next_text that duplicates the tail
    of prev_text (hard-cut overlap windows re-hear 0.5s of speech).
    Returns next_text with the duplicated prefix removed."""
    prev = prev_text.split()
    nxt = next_text.split()
    if not prev or not nxt:
        return next_text
    best = 0
    for k in range(1, min(max_words, len(prev), len(nxt)) + 1):
        if [_norm_word(w) for w in prev[-k:]] == \
                [_norm_word(w) for w in nxt[:k]]:
            best = k
    return " ".join(nxt[best:])


def partial_payload(session, turn, partial):
    """MQTT payload for <namespace>/<session>/partial."""
    return {
        "session": session,
        "turn": turn,
        "partial_seq": partial["seq"],
        "text_so_far": partial["text_so_far"],
        "is_final": bool(partial["is_final"]),
        "t_end_s": round(partial["t_end"], 2),
        "degraded": bool(partial.get("degraded")),
        "publish_ts": time.time(),
    }


def partial_topic(session):
    from mqtt_relay import topic
    return topic(session, "partial")


class _Window:
    __slots__ = ("seq", "samples", "t_start", "t_end", "overlap",
                 "is_final", "degraded", "submitted_at", "started_at",
                 "done_at", "text", "error")

    def __init__(self, seq, samples, t_start, t_end, overlap=False,
                 is_final=False):
        self.seq = seq
        self.samples = samples          # array('h') @16k
        self.t_start = t_start
        self.t_end = t_end
        self.overlap = overlap          # starts with re-heard audio
        self.is_final = is_final
        self.degraded = False
        self.submitted_at = None
        self.started_at = None
        self.done_at = None
        self.text = None
        self.error = None


class IncrementalSTT:
    """One instance per call; begin_turn()/finish_turn() per turn.

    transcribe_fn(samples_array_h_16k, window_meta) -> str may be
    injected (tests/mocks). Default: lazy faster-whisper small.
    fallback_fn likewise for the degraded path; default: base model
    (preloaded in a background thread if preload_fallback=True).
    log_fn(stage, **fields) receives TIMING-style events; default
    prints "TIMING <stage> k=v ..." to stderr.
    """

    def __init__(self, on_partial=None, transcribe_fn=None,
                 fallback_fn=None, model_name="small",
                 fallback_model_name="base", workers=2, cpu_threads=2,
                 min_window_s=5.0, max_window_s=8.0, overlap_s=0.5,
                 silence_run_s=0.20, backlog_limit=2,
                 preload_fallback=True, log_fn=None):
        self.on_partial = on_partial
        self._transcribe_fn = transcribe_fn
        self._fallback_fn = fallback_fn
        self.model_name = model_name
        self.fallback_model_name = fallback_model_name
        self.workers = max(1, workers)
        self.cpu_threads = max(1, cpu_threads)
        self.min_window_s = min_window_s
        self.max_window_s = max_window_s
        self.overlap_s = overlap_s
        self.silence_run_s = silence_run_s
        self.backlog_limit = backlog_limit
        self._log_fn = log_fn
        self._pool = ThreadPoolExecutor(max_workers=self.workers,
                                        thread_name_prefix="inc-stt")
        self._models = {}               # name -> WhisperModel
        self._model_lock = threading.Lock()
        self._lock = threading.Lock()   # guards turn state below
        self._reset_turn_locked()
        self._turn_open = False
        self._degraded_active = False
        if preload_fallback and fallback_fn is None and \
                transcribe_fn is None:
            threading.Thread(target=self._load_model,
                             args=(fallback_model_name,),
                             daemon=True, name="inc-stt-fallback-load"
                             ).start()

    # -- logging --------------------------------------------------
    def _log(self, stage, **fields):
        if self._log_fn is not None:
            try:
                self._log_fn(stage, **fields)
            except Exception:
                pass
            return
        import sys
        parts = [f"TIMING {stage}"]
        for k, v in fields.items():
            parts.append(f"{k}={v:.3f}" if isinstance(v, float)
                         else f"{k}={v}")
        print(" ".join(parts), file=sys.stderr, flush=True)

    # -- model loading (default path) -----------------------------
    def _load_model(self, name):
        with self._model_lock:
            if name in self._models:
                return self._models[name]
            from faster_whisper import WhisperModel
            started = time.time()
            model = WhisperModel(
                name, device="cpu", compute_type="int8",
                cpu_threads=self.cpu_threads,
                num_workers=self.workers)
            self._models[name] = model
            self._log("stt_model_loaded", model=name,
                      load_s=time.time() - started)
            return model

    def _default_transcribe(self, samples, meta, model_name):
        import numpy as np
        model = self._load_model(model_name)
        audio = np.frombuffer(samples.tobytes(), dtype=np.int16) \
            .astype(np.float32) / 32768.0
        segments, _info = model.transcribe(
            audio, beam_size=1, condition_on_previous_text=False,
            language="en",            # SPEED.md s4: Roman Hinglish
            without_timestamps=True,
            temperature=0.0)          # capped: no fallback retries
        return " ".join(s.text.strip() for s in segments).strip()

    # -- turn lifecycle -------------------------------------------
    def _reset_turn_locked(self):
        self._buffer = array.array("h")     # uncut audio @16k
        self._buffer_t0 = 0.0               # turn-time of buffer[0]
        self._fed_s = 0.0                   # total audio fed this turn
        self._next_seq = 0
        self._results = {}                  # seq -> _Window (done)
        self._emit_seq = 0                  # next seq to emit
        self._submitted = 0
        self._completed = 0
        self._running = 0
        self._text_so_far = ""
        self._final_seq = None
        self._windows = {}
        self._prev_cut_overlap = False
        self._turn_started_at = None
        self._stats = {"windows": 0, "degraded_windows": 0,
                       "hard_cuts": 0, "max_backlog": 0,
                       "errors": 0}

    def begin_turn(self):
        with self._lock:
            self._reset_turn_locked()
            self._turn_open = True
            self._turn_started_at = time.time()

    def feed(self, pcm, rate=8000):
        """Accept s16le mono PCM at 8k/16k/48k (any rate resampled).
        Non-blocking; safe from the capture/VAD thread."""
        if not pcm:
            return
        samples = array.array("h")
        samples.frombytes(pcm[:len(pcm) // 2 * 2])
        if rate != TARGET_RATE:
            samples = _resample_int16(samples, rate)
        with self._lock:
            if not self._turn_open:
                self._reset_turn_locked()
                self._turn_open = True
                self._turn_started_at = time.time()
            self._buffer.extend(samples)
            self._fed_s += len(samples) / TARGET_RATE
            self._maybe_cut_locked()

    def finish_turn(self, timeout=None):
        """Flush the tail window, wait for all windows, return the
        full assembled transcript. Blocks the CALLER (serve thread),
        never the capture thread. Empty turn -> ''."""
        with self._lock:
            if self._buffer or self._next_seq == 0:
                self._cut_locked(len(self._buffer), is_final=True)
            elif self._final_seq is None:
                # All audio already cut into windows; mark the last
                # submitted window final. If it already emitted as
                # non-final, emit a closing final partial so MQTT
                # consumers always see is_final exactly once.
                self._final_seq = self._next_seq - 1
                last = self._windows.get(self._final_seq)
                if last is not None:
                    last.is_final = True
                if self._emit_seq > self._final_seq and last is not None:
                    self._emit_closing_final_locked(last)
            self._turn_open = False
            final_seq = self._final_seq
        deadline = None if timeout is None else time.time() + timeout
        while True:
            with self._lock:
                if self._emit_seq > final_seq:
                    return self._text_so_far.strip()
            if deadline is not None and time.time() > deadline:
                self._log("stt_finish_timeout", final_seq=final_seq,
                          emit_seq=self._emit_seq)
                with self._lock:
                    return self._text_so_far.strip()
            time.sleep(0.01)

    def stats(self):
        with self._lock:
            return dict(self._stats, fed_s=round(self._fed_s, 2),
                        degraded_active=int(self._degraded_active))

    def close(self):
        self._pool.shutdown(wait=False)

    # -- segmentation ---------------------------------------------
    def _maybe_cut_locked(self):
        """Cut a window if the buffer holds >= min_window_s and a
        silence boundary exists, or >= max_window_s regardless.
        Loops: one feed() may complete several windows (bulk feed)."""
        while True:
            dur = len(self._buffer) / TARGET_RATE
            if dur < self.min_window_s:
                return
            cut = self._find_silence_cut(dur)
            if cut is not None:
                self._cut_locked(cut)
                continue
            if dur >= self.max_window_s:
                cut, hard = self._find_low_energy_cut()
                self._cut_locked(cut, overlap=hard)
                continue
            return

    def _find_silence_cut(self, dur):
        """First silence run >= silence_run_s starting at/after
        min_window_s. Cut at run start + 0.1s (keep a breath of
        tail). Returns sample count or None."""
        frame_len = int(FRAME_S * TARGET_RATE)
        rms = _frame_rms(self._buffer, frame_len)
        need = max(1, int(self.silence_run_s / FRAME_S))
        start_frame = int(self.min_window_s / FRAME_S)
        run = 0
        for i in range(start_frame, len(rms)):
            if rms[i] < SILENCE_RMS:
                run += 1
                if run >= need:
                    cut_frame = i - need + 1 + int(0.10 / FRAME_S)
                    return min(cut_frame * frame_len,
                               len(self._buffer))
            else:
                run = 0
        return None

    def _find_low_energy_cut(self):
        """Buffer >= max_window_s with no silence: cut at the
        lowest-energy 20ms frame in [min_window, max_window] if it
        is clearly quieter than typical speech; else hard cut at
        max_window_s with overlap retained for the next window."""
        frame_len = int(FRAME_S * TARGET_RATE)
        rms = _frame_rms(self._buffer, frame_len)
        lo = int(self.min_window_s / FRAME_S)
        hi = min(int(self.max_window_s / FRAME_S), len(rms))
        if hi <= lo:
            return int(self.max_window_s * TARGET_RATE), True
        window = rms[lo:hi]
        quietest = min(range(len(window)), key=lambda i: window[i])
        typical = sorted(rms[:hi])[len(rms[:hi]) // 2] or 1.0
        if window[quietest] < 0.35 * typical:
            return (lo + quietest + 1) * frame_len, False
        return int(self.max_window_s * TARGET_RATE), True

    def _cut_locked(self, n_samples, overlap=False, is_final=False):
        n_samples = min(n_samples, len(self._buffer))
        samples = self._buffer[:n_samples]
        t_start = self._buffer_t0
        t_end = t_start + n_samples / TARGET_RATE
        if overlap and not is_final:
            # Retain overlap_s of audio at the head of the next
            # window so a word split by the hard cut is re-heard
            # whole; assembly dedupes the repeated words.
            keep = int(self.overlap_s * TARGET_RATE)
            del self._buffer[:max(0, n_samples - keep)]
            self._buffer_t0 = t_end - self.overlap_s
            self._stats["hard_cuts"] += 1
        else:
            del self._buffer[:n_samples]
            self._buffer_t0 = t_end
        # The window AFTER a hard cut starts with re-heard overlap
        # audio; its transcript may repeat prior words, so assembly
        # dedupes it. The hard-cut window itself starts clean.
        window = _Window(self._next_seq, samples, t_start, t_end,
                         overlap=bool(self._prev_cut_overlap
                                      and self._next_seq > 0),
                         is_final=is_final)
        self._prev_cut_overlap = bool(overlap)
        self._windows[window.seq] = window
        self._next_seq += 1
        if is_final:
            self._final_seq = window.seq
        self._submit_locked(window)


    # -- transcription pool ---------------------------------------
    def _submit_locked(self, window):
        backlog = self._submitted - self._completed - self._running
        self._stats["max_backlog"] = max(self._stats["max_backlog"],
                                         backlog)
        window.degraded = backlog > self.backlog_limit
        if window.degraded:
            self._stats["degraded_windows"] += 1
            if not self._degraded_active:
                self._degraded_active = True
                self._log("stt_degraded", seq=window.seq,
                          backlog=backlog,
                          fallback=self.fallback_model_name)
        elif self._degraded_active and backlog == 0:
            self._degraded_active = False
            self._log("stt_degraded_off", seq=window.seq)
        window.submitted_at = time.time()
        self._submitted += 1
        self._stats["windows"] += 1
        self._pool.submit(self._run_window, window)

    def _run_window(self, window):
        window.started_at = time.time()
        with self._lock:
            self._running += 1
        meta = {"seq": window.seq, "t_start": window.t_start,
                "t_end": window.t_end, "degraded": window.degraded,
                "is_final": window.is_final}
        try:
            if not window.samples:
                text = ""
            elif window.degraded and self._fallback_fn is not None:
                text = self._fallback_fn(window.samples, meta)
            elif self._transcribe_fn is not None:
                text = self._transcribe_fn(window.samples, meta)
            elif window.degraded:
                text = self._default_transcribe(
                    window.samples, meta, self.fallback_model_name)
            else:
                text = self._default_transcribe(
                    window.samples, meta, self.model_name)
            window.text = (text or "").strip()
        except Exception as exc:  # never lose the turn to one window
            window.error = f"{type(exc).__name__}: {exc}"
            window.text = ""
            with self._lock:
                self._stats["errors"] += 1
            self._log("stt_window_error", seq=window.seq,
                      error=type(exc).__name__)
        window.done_at = time.time()
        self._log("stt_chunk", seq=window.seq,
                  t_start=window.t_start, t_end=window.t_end,
                  audio_s=window.t_end - window.t_start,
                  stt_s=window.done_at - window.started_at,
                  queue_s=window.started_at - window.submitted_at,
                  degraded=int(window.degraded),
                  chars=len(window.text))
        with self._lock:
            self._completed += 1
            self._running -= 1
            self._results[window.seq] = window
            self._emit_ready_locked()

    def _emit_ready_locked(self):
        """Emit partials strictly in seq order as results land."""
        while self._emit_seq in self._results:
            window = self._results[self._emit_seq]
            text = window.text
            if window.overlap and self._text_so_far:
                text = dedupe_overlap(self._text_so_far, text)
            if text:
                self._text_so_far = (self._text_so_far + " " + text) \
                    .strip() if self._text_so_far else text
            partial = {
                "seq": window.seq,
                "t_start": window.t_start,
                "t_end": window.t_end,
                "text": text,
                "text_so_far": self._text_so_far,
                "is_final": bool(window.is_final),
                "degraded": window.degraded,
                "stt_s": (window.done_at - window.started_at)
                if window.done_at else 0.0,
            }
            self._emit_seq += 1
            if self.on_partial is not None:
                try:
                    self.on_partial(partial)
                except Exception:
                    pass  # a broken consumer must not kill STT

    def _emit_closing_final_locked(self, window):
        if self.on_partial is not None:
            try:
                self.on_partial({
                    "seq": window.seq, "t_start": window.t_start,
                    "t_end": window.t_end, "text": "",
                    "text_so_far": self._text_so_far,
                    "is_final": True, "degraded": window.degraded,
                    "stt_s": 0.0})
            except Exception:
                pass
