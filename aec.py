#!/usr/bin/env python3
"""Real acoustic echo cancellation (AEC) for relay calls (Part 2B).

Why: amplitude-only barge-in cannot tell the agent's own voice echoing
back from the owner's phone speaker (loud echo RMS~1500) from the owner quietly
barging in (RMS~500).  Lowering RMS thresholds trades one failure for
the other.  This module cancels the echo using the far-end reference
(the exact PCM the sender thread put on the wire) and hands the VAD a
residual plus an "unexplained energy" estimate: residual energy that
the echo path cannot explain.  Echo-only frames have unexplained ~0
even when nonlinear speakerphone distortion leaves a residual floor;
double-talk (quiet speech over loud echo) keeps unexplained ~= speech.

Engines, in preference order (env AEC_MODE=auto|speex|off;
legacy CORRY_AEC honoured):
  1. SpeexDSP via ctypes on libspeexdsp.so.1 (BSD-3-Clause, Xiph;
     tested 1.2.1-1ubuntu3; runner installs libspeexdsp1).  MDF
     adaptive filter + speex_preprocess residual echo suppression.
  2. None: caller falls back to the legacy RMS gate and logs
     TIMING ... aec_available=0.  Calls must never die for AEC.

Delay: echo delay (network + acoustic, 50-500ms+) is estimated by
normalized cross-correlation of near-end history against the far-end
reference ring (search 0-650ms, re-estimated continuously), and the
reference fed to the adaptive filter is pre-delayed so the echo sits
~20ms inside the filter tail.  A large delay jump resets the filter;
the coherence gate below suppresses echo while it re-converges.

All processing is 16kHz mono s16 internally, 20ms frames.
"""
import collections
import ctypes
import math
import os
import threading

try:
    import numpy as _np
except Exception:  # noqa: BLE001 - AEC unavailable, legacy RMS gate
    _np = None

RATE = 16000
FRAME = 320                    # 20ms at 16kHz
TAIL = 3200                    # 200ms adaptive-filter tail
MAX_DELAY_S = 0.65
RING_S = 1.8                   # far-end reference history kept


def _load_speex():
    for name in ("libspeexdsp.so.1", "libspeexdsp.so"):
        try:
            lib = ctypes.CDLL(name)
            lib.speex_echo_state_init.restype = ctypes.c_void_p
            lib.speex_preprocess_state_init.restype = ctypes.c_void_p
            return lib
        except OSError:
            continue
    return None


_SPEEX = _load_speex() if _np is not None else None


def _aec_env():
    return (os.environ.get("AEC_MODE")
            or os.environ.get("CORRY_AEC", "auto")).strip().lower()


def _compute_engine():
    if _aec_env() == "off" or _np is None:
        return None
    return "speex" if _SPEEX else None


AEC_ENGINE = _compute_engine()
AEC_AVAILABLE = AEC_ENGINE is not None


def refresh_aec_availability():
    """Lazy-retry load: on the runner, numpy arrives via background
    pip AFTER this module is first imported, so the import-time
    probe permanently saw _np=None and AEC never enabled
    (aec_available=0 on every live call incl. out-soe4s6, despite
    libspeexdsp being installed). Callers (converse.Call init + VAD
    loop) retry here once pip may have landed; mirrors
    relay.ensure_pip_packages_visible(). Returns AEC_AVAILABLE."""
    global _np, _SPEEX, AEC_ENGINE, AEC_AVAILABLE
    if AEC_AVAILABLE:
        return True
    if _np is None:
        try:
            import importlib
            importlib.invalidate_caches()
            import numpy as _np_retry
            _np = _np_retry
        except Exception:  # noqa: BLE001 - still not installed
            return False
    if _SPEEX is None:
        _SPEEX = _load_speex()
    AEC_ENGINE = _compute_engine()
    AEC_AVAILABLE = AEC_ENGINE is not None
    return AEC_AVAILABLE


def _to16k(pcm: bytes, rate: int):
    """s16 PCM bytes at `rate` -> float64 numpy array at 16kHz."""
    x = _np.frombuffer(pcm[:len(pcm) // 2 * 2], dtype="<i2").astype(_np.float64)
    if rate == RATE or len(x) == 0:
        return x
    if rate == 48000:
        n = len(x) // 3 * 3
        return x[:n].reshape(-1, 3).mean(axis=1)
    if rate == 8000:
        out = _np.empty(len(x) * 2)
        out[0::2] = x
        out[1::2] = x
        # light smoothing of the duplicated samples
        out[1:-1:2] = 0.5 * (x[:-1] + x[1:]) if len(x) > 1 else out[1::2]
        return out
    # generic linear resample
    n_out = int(round(len(x) * RATE / rate))
    return _np.interp(_np.linspace(0, len(x) - 1, n_out),
                      _np.arange(len(x)), x)


def _from16k(x, rate: int) -> bytes:
    """float64 16kHz array -> s16 PCM bytes at `rate`."""
    if rate == 48000:
        x = _np.repeat(x, 3)
    elif rate == 8000:
        x = x[0::2] if len(x) >= 2 else x
    elif rate != RATE:
        n_out = int(round(len(x) * rate / RATE))
        x = _np.interp(_np.linspace(0, len(x) - 1, n_out),
                       _np.arange(len(x)), x)
    return _np.clip(x, -32768, 32767).astype("<i2").tobytes()


class FarEndRing:
    """Timestamped ring of far-end (sent) audio at 16kHz.

    The sender thread pushes every 20ms frame it transmits (silence
    included, so the timeline has no holes); the VAD/AEC thread reads
    segments by wall-clock time.  ~1.8s kept: covers the 650ms delay
    search plus correlation window and echo tail after playback ends.
    """

    def __init__(self):
        self._lock = threading.Lock()
        self._frames = collections.deque()   # (start_ts, np.float64[320])
        self.last_voice_ts = 0.0

    def push(self, ts: float, pcm: bytes, rate: int):
        x = _to16k(pcm, rate)
        if len(x) != FRAME:
            x = _np.pad(x, (0, max(0, FRAME - len(x))))[:FRAME]
        with self._lock:
            self._frames.append((ts, x))
            if float(_np.sqrt(_np.mean(x * x))) > 200:
                self.last_voice_ts = ts
            cutoff = ts - RING_S
            while self._frames and self._frames[0][0] < cutoff:
                self._frames.popleft()

    def segment(self, start_ts: float, dur_s: float):
        """Samples sent in [start_ts, start_ts+dur_s), zero-filled."""
        n = int(round(dur_s * RATE))
        out = _np.zeros(n)
        with self._lock:
            frames = list(self._frames)
        if frames:
            # frames are ~20ms apart; start near the window
            guess = int((start_ts - frames[0][0]) / 0.02) - 2
            frames = frames[max(0, guess):]
        for ts, x in frames:
            if ts > start_ts + dur_s:
                break
            off = int(round((ts - start_ts) * RATE))
            lo, hi = max(0, off), min(n, off + FRAME)
            if hi > lo:
                out[lo:hi] = x[lo - off:hi - off]
        return out

    def rms_between(self, start_ts: float, dur_s: float) -> float:
        seg = self.segment(start_ts, dur_s)
        return float(_np.sqrt(_np.mean(seg * seg))) if len(seg) else 0.0

    def clear(self):
        with self._lock:
            self._frames.clear()
            self.last_voice_ts = 0.0


class _SpeexEngine:
    """SpeexDSP MDF echo canceller + preprocess residual suppression."""

    def __init__(self):
        self._lib = _SPEEX
        self._st = None
        self._pp = None
        self.reset()

    def reset(self):
        self.close()
        lib = self._lib
        self._st = lib.speex_echo_state_init(FRAME // 2, TAIL)
        rate = ctypes.c_int(RATE)
        lib.speex_echo_ctl(ctypes.c_void_p(self._st), 24,
                           ctypes.byref(rate))  # SET_SAMPLING_RATE
        self._pp = lib.speex_preprocess_state_init(FRAME // 2, RATE)
        # denoise off (pending A/B benchmark), AGC off (levels must
        # stay comparable), VAD on (prob used only as a hint),
        # residual echo suppression -25 dB.
        for req, val in ((0, 0), (2, 0), (4, 1), (20, -25), (22, 0)):
            v = ctypes.c_int(val)
            lib.speex_preprocess_ctl(ctypes.c_void_p(self._pp), req,
                                     ctypes.byref(v))
        lib.speex_preprocess_ctl(ctypes.c_void_p(self._pp), 24,
                                 ctypes.c_void_p(self._st))  # ECHO_STATE

    def process(self, near, far):
        """near/far float64[320] -> (residual, echo_estimate)."""
        rec = _np.clip(near, -32768, 32767).astype(_np.int16)
        play = _np.clip(far, -32768, 32767).astype(_np.int16)
        out = _np.zeros(FRAME, dtype=_np.int16)
        p16 = ctypes.POINTER(ctypes.c_int16)
        half = FRAME // 2
        for off in (0, half):
            # Playback/capture API: Speex's internal jitter buffer
            # aligns far/near itself (robust to our timestamp jitter).
            self._lib.speex_echo_playback(
                ctypes.c_void_p(self._st),
                play[off:off + half].ctypes.data_as(p16))
            self._lib.speex_echo_capture(
                ctypes.c_void_p(self._st),
                rec[off:off + half].ctypes.data_as(p16),
                out[off:off + half].ctypes.data_as(p16))
        raw = out.astype(_np.float64)
        for off in (0, half):
            self._lib.speex_preprocess_run(
                ctypes.c_void_p(self._pp),
                out[off:off + half].ctypes.data_as(p16))
        return out.astype(_np.float64), near - raw

    def close(self):
        if self._pp:
            self._lib.speex_preprocess_state_destroy(
                ctypes.c_void_p(self._pp))
            self._pp = None
        if self._st:
            self._lib.speex_echo_state_destroy(ctypes.c_void_p(self._st))
            self._st = None


class AecStats:
    __slots__ = ("far_active", "near_rms", "resid_rms", "unexplained_rms",
                 "corr", "delay_ms", "echo_rms", "voiced_conf", "spec_corr",
                 "echo_age", "delay_age",
                 "echo_explained")

    def __init__(self, **kw):
        for k in self.__slots__:
            setattr(self, k, kw.get(k, 0.0))
        self.far_active = bool(kw.get("far_active", False))
        self.echo_explained = bool(kw.get("echo_explained", False))


def _rms(x) -> float:
    return float(_np.sqrt(_np.mean(x * x))) if len(x) else 0.0


def _voiced_conf(x) -> float:
    """Pitch-periodicity confidence 0..1 (autocorr peak, 80-400Hz).

    Real voiced speech ("haan") is strongly periodic; clicks, fan
    noise and residual echo hiss are not.  Gates the MIN_SPEECH 0.20s
    shortcut so short answers survive without admitting noise bursts.
    """
    if _rms(x) < 250:
        return 0.0
    x = x - _np.mean(x)
    ac = _np.correlate(x, x, "full")[len(x) - 1:]
    if ac[0] <= 0:
        return 0.0
    lo, hi = RATE // 400, RATE // 80       # lags 40..200
    return float(max(0.0, _np.max(ac[lo:hi]) / ac[0]))


class AecProcessor:
    """Per-call AEC: delay estimation + cancellation + evidence stats.

    process() is called from the VAD thread only, once per near-end
    20ms packet.  Returns (residual_pcm_at_call_rate, AecStats).
    """

    def __init__(self, engine=None):
        refresh_aec_availability()
        self.engine_name = engine or AEC_ENGINE
        self._engine = None
        if self.engine_name == "speex" and _SPEEX:
            self._engine = _SpeexEngine()
        else:
            self.engine_name = None
        self.delay_s = 0.12          # initial guess, re-estimated live
        self._delay_valid = False
        self._near_hist = collections.deque(maxlen=50)   # 1.0s frames
        self._far_hist = collections.deque(maxlen=50)    # aligned far
        self._frame_no = 0
        self._resid_ratio = 0.40     # learned residual/echo floor ratio
        self._gain = 1.0
        self._echo_age = 0.0         # s of correlated echo seen
        self._smooth = {}            # EMA energies
        self._near_clock = None      # jitter-smoothed near timeline
        self._cooldown = 0           # frames of post-reset suppression
        self._delay_valid_frame = None

    @property
    def available(self):
        return self._engine is not None

    def reset(self):
        if self._engine:
            self._engine.reset()
        self._near_hist.clear()
        self._far_hist.clear()
        self._echo_age = 0.0
        self._gain = 1.0
        self._smooth.clear()
        self._near_clock = None

    def close(self):
        if self._engine:
            self._engine.close()

    # -- delay estimation ------------------------------------------------
    def _estimate_delay(self, ring: FarEndRing, near_end_ts: float):
        """Delay from envelope correlation + waveform refinement.

        Waveform correlation alone aliases on periodic speech and
        jumps under timestamp jitter; the 5ms RMS envelope peak is
        broad and stable.  Score = waveform_corr weighted by
        envelope_corr, searched 0..650ms.  FFT-based (cheap).
        """
        near = _np.concatenate(list(self._near_hist)[-20:])  # <=0.4s
        if _rms(near) < 300:
            return
        near_dur = len(near) / RATE
        far = ring.segment(near_end_ts - near_dur - MAX_DELAY_S,
                           near_dur + MAX_DELAY_S)
        if _rms(far) < 300:
            return
        max_lag = int(MAX_DELAY_S * RATE)
        # waveform correlation at every lag via FFT
        nfft = 1 << int(math.ceil(math.log2(len(near) + len(far))))
        conv = _np.fft.irfft(_np.fft.rfft(far, nfft)
                             * _np.fft.rfft(near[::-1], nfft), nfft)
        lags = _np.arange(0, max_lag + 1, 80)          # 5ms steps
        offs = max_lag - lags
        wave_num = conv[offs + len(near) - 1]
        far_cum = _np.concatenate([[0.0], _np.cumsum(far * far)])
        far_e = far_cum[offs + len(near)] - far_cum[offs]
        wave = wave_num / _np.sqrt(_np.maximum(
            float(_np.dot(near, near)) * far_e, 1.0))
        # envelope correlation at the same lags
        hop = 80
        def envelope(x):
            n = len(x) // hop * hop
            e = _np.sqrt(_np.mean(x[:n].reshape(-1, hop) ** 2, axis=1))
            return e - _np.mean(e)
        ne, fe = envelope(near), envelope(far)
        max_lag_hops = max_lag // hop
        nfft_e = 1 << int(math.ceil(math.log2(len(ne) + len(fe))))
        conv_e = _np.fft.irfft(_np.fft.rfft(fe, nfft_e)
                               * _np.fft.rfft(ne[::-1], nfft_e), nfft_e)
        lag_hops = lags // hop
        # eseg for lag h is fe[len(fe)-len(ne)-h : len(fe)-h]; conv
        # index = (len(fe)-len(ne)-h) + len(ne)-1 = len(fe)-h-1
        env_num = conv_e[len(fe) - lag_hops - 1]
        fe_cum = _np.concatenate([[0.0], _np.cumsum(fe * fe)])
        fe_e = (fe_cum[len(fe) - lag_hops]
                - fe_cum[len(fe) - len(ne) - lag_hops])
        env = env_num / _np.sqrt(_np.maximum(
            float(_np.dot(ne, ne)) * fe_e, 1e-9))
        scores = wave * (0.5 + 0.5 * _np.maximum(env, 0.0))
        best_i = int(_np.argmax(scores))
        best_lag, best_score = int(lags[best_i]), float(scores[best_i])
        if best_score < 0.30:
            return
        new_delay = best_lag / RATE
        if self._delay_valid:
            # Freeze a validated delay: EMA creep shifts the reference
            # under the adaptive filter and destabilizes it.  Only a
            # large, clearly-better jump (real path change) resets.
            cur_i = int(round(self.delay_s * RATE / 80))
            cur_score = float(scores[cur_i]) if cur_i < len(scores) else 0.0
            if (abs(new_delay - self.delay_s) <= 0.04
                    or best_score < cur_score + 0.15):
                return
            self._engine.reset()
            self._echo_age = 0.0
            self._cooldown = 25
        elif abs(new_delay - self.delay_s) > 0.04:
            self._engine.reset()   # filter tail misaligned
            self._echo_age = 0.0
        self.delay_s = new_delay
        if not self._delay_valid:
            self._delay_valid_frame = self._frame_no
        self._delay_valid = True

    # -- main ------------------------------------------------------------
    def process(self, pcm: bytes, rate: int, packet_ts: float,
                ring: FarEndRing):
        # Smooth near-end arrival jitter onto a 20ms grid: RTP arrival
        # timestamps jitter +-20ms, which smears AEC alignment.  The
        # grid resyncs only on a real gap (>100ms).
        if self._near_clock is None or abs(packet_ts - self._near_clock) > 0.1:
            self._near_clock = packet_ts
        else:
            packet_ts = self._near_clock
        self._near_clock = packet_ts + 0.02
        near = _to16k(pcm, rate)
        if len(near) != FRAME:
            near = _np.pad(near, (0, max(0, FRAME - len(near))))[:FRAME]
        near_rms = _rms(near)
        start_ts = packet_ts - 0.02
        far_recent = ring.rms_between(start_ts - 0.9, 0.92)
        far_active = far_recent > 200
        self._frame_no += 1
        self._near_hist.append(near)
        if not far_active:
            # No echo possible: pass near through untouched (STT gets
            # exactly what arrived), still report voiced confidence.
            self._far_hist.append(_np.zeros(FRAME))
            self._echo_age = 0.0
            self._gain = 1.0
            return pcm, AecStats(far_active=False, near_rms=near_rms,
                                 resid_rms=near_rms,
                                 unexplained_rms=near_rms,
                                 delay_ms=self.delay_s * 1000,
                                 voiced_conf=_voiced_conf(near))
        if (len(self._near_hist) >= 8
                and (not self._delay_valid and self._frame_no % 4 == 0
                     or self._frame_no % 25 == 0)):
            self._estimate_delay(ring, packet_ts)
        # Reference pre-delayed so echo sits ~50ms into the tail
        # (timestamp jitter +-40ms stays inside the filter).
        ref = ring.segment(start_ts, 0.02)  # playback API aligns
        aligned = ring.segment(start_ts - self.delay_s, 0.02)
        self._far_hist.append(aligned)
        # Speex MDF does its own double-talk step control.
        resid, echo = self._engine.process(near, ref)
        resid_rms, echo_rms = _rms(resid), _rms(echo)
        # Coherence: corr(near, aligned far) over last 200ms.
        corr = 0.0
        if len(self._near_hist) >= 5:
            # Max normalized correlation over +-40ms lag jitter:
            # periodic speech coherence collapses with 2ms misalignment
            # at a single lag, so a single-lag corr is meaningless.
            nh = _np.concatenate(list(self._near_hist)[-10:])
            fh = _np.concatenate(list(self._far_hist)[-16:])
            base = len(fh) - len(nh)
            ne = math.sqrt(float(_np.dot(nh, nh)))
            if ne > 0:
                for shift in range(-480, 481, 48):  # +-30ms jitter
                    seg = fh[base + shift:base + shift + len(nh)]
                    if len(seg) < len(nh):
                        continue
                    denom = ne * math.sqrt(float(_np.dot(seg, seg)))
                    if denom > 0:
                        corr = max(corr, float(_np.dot(nh, seg) / denom))
        # Smoothed energies (EMA ~5 frames) for stable decisions.
        sm = self._smooth
        for key, val in (("near", near_rms), ("resid", resid_rms),
                         ("echo", echo_rms)):
            sm[key] = 0.7 * sm.get(key, val) + 0.3 * val
        if (sm["near"] > 400 and sm["resid"] > 1.05 * sm["near"]
                and corr > 0.25 and self._cooldown == 0):
            self._engine.reset()       # diverged: start clean
            self._echo_age = 0.0
            self._cooldown = 25
        # Learn residual floor ratio during echo-dominated frames.
        if (corr > 0.55 and sm["echo"] > 300
                and sm["resid"] < 0.75 * sm["near"]):
            ratio = min(0.8, max(0.05, sm["resid"] / sm["echo"]))
            alpha = 0.2 if self._echo_age < 1.0 else 0.05
            self._resid_ratio = ((1-alpha) * self._resid_ratio
                                 + alpha * ratio)
            self._echo_age += 0.02
        elif corr <= 0.55:
            self._echo_age = max(0.0, self._echo_age - 0.02)
        floor = self._resid_ratio * sm["echo"]
        unexp = math.sqrt(max(sm["resid"] ** 2 - floor ** 2, 0.0))
        # Smoothed only: instantaneous residual spikes at far-envelope
        # onsets are echo, not speech; double-talk persists >100ms.
        sm["unexp"] = unexp
        # Echo-explained: near is strongly correlated with far and the
        # filter has not converged yet (or residual is all floor).
        # Suppress speech evidence then; real double-talk after
        # convergence keeps unexplained high and is trusted.
        converged = sm["resid"] < 0.65 * max(sm["near"], 1.0)
        if self._cooldown > 0:
            self._cooldown -= 1
        echo_explained = bool(
            corr > 0.20 and near_rms > 300 and self._cooldown > 0
            or corr > 0.30 and near_rms > 300
            and (not converged and self._echo_age < 1.5
                 or unexp < 0.35 * max(sm["resid"], 1.0)))
        if echo_explained:
            unexp_out = min(unexp, 200.0)
        else:
            unexp_out = unexp
        # Residual suppression gain (only when echo explains near).
        if corr > 0.5 and sm["resid"] > 50:
            target = min(1.0, max(0.04, unexp_out / sm["resid"]))
        else:
            target = 1.0
        # fast release (barge onset), slower attack (echo onset)
        alpha = 0.6 if target > self._gain else 0.35
        self._gain += alpha * (target - self._gain)
        out = resid * self._gain
        spec_corr = 0.0
        return _from16k(out, rate), AecStats(
            far_active=True, near_rms=near_rms, resid_rms=resid_rms,
            unexplained_rms=unexp_out, corr=corr,
            delay_ms=self.delay_s * 1000, echo_rms=echo_rms,
            voiced_conf=_voiced_conf(out), spec_corr=spec_corr,
            echo_age=self._echo_age,
            delay_age=((self._frame_no - self._delay_valid_frame) * 0.02
                       if self._delay_valid_frame is not None else 0.0),
            echo_explained=echo_explained)
