#!/usr/bin/env python3
"""Optional Parakeet STT backend behind the relay transcribe seam.

Part 2A bench (STT-BENCH.md, 2026-12-28): on the GitHub runner,
Parakeet TDT 0.6B v3 int8 (sherpa-onnx offline transducer) met the
integration bars -- final transcript 0.48-0.64s after speech end
incl. 0.4s VAD (<1s bar), mean segment WER 0.777 vs whisper-base
0.805, keywords 15/45 vs 16/45, Roman output, clean silence -- but
first partial is segment-bound (~2.7s, same class as whisper) and
VM numbers were slightly below base. So it is integrated OPT-IN
only: STT_BACKEND=parakeet enables it, default stays whisper, and
any load/decode failure falls back to whisper with a TIMING log.
Default does not change until accuracy is proven on real
voice (bench corpus is synthetic TTS only).

Licences: Parakeet weights CC-BY-4.0 (NVIDIA, attribution),
sherpa-onnx Apache-2.0. Model: sherpa-onnx-nemo-parakeet-tdt-0.6b-v3
-int8 (488MB tarball, cached under ~/.cache/muse-calls-stt on the runner).
No Hindi in Parakeet v3 (25 European languages); Hinglish works
phonetically in Roman, same trick as forced-en whisper.
"""
import os
import tarfile
import threading
import urllib.request
from pathlib import Path
from envutil import env_str

MODEL_URL = ("https://github.com/k2-fsa/sherpa-onnx/releases/download/"
             "asr-models/sherpa-onnx-nemo-parakeet-tdt-0.6b-v3-int8"
             ".tar.bz2")
MODEL_DIRNAME = "sherpa-onnx-nemo-parakeet-tdt-0.6b-v3-int8"
CACHE_DIR = Path(env_str(
    "STT_MODEL_CACHE",
    str(Path.home() / ".cache" / "muse-calls-stt")))


def select_backend(env=None):
    """STT_BACKEND env -> 'parakeet' | 'whisper' (default/fallback)."""
    value = (env if env is not None
             else os.environ.get("STT_BACKEND", "")).strip().lower()
    return "parakeet" if value == "parakeet" else "whisper"


class ParakeetTranscriber:
    """Segment decode: float32 16kHz mono -> text. Thread-safe enough
    for SegmentStt's 2-worker pool (one stream per call)."""

    def __init__(self, cache_dir=CACHE_DIR, num_threads=2):
        self.cache_dir = Path(cache_dir)
        self.num_threads = num_threads
        self._rec = None
        self._lock = threading.Lock()

    def _model_dir(self):
        dest = self.cache_dir / MODEL_DIRNAME
        if dest.exists():
            return dest
        self.cache_dir.mkdir(parents=True, exist_ok=True)
        tar = self.cache_dir / "parakeet-v3-int8.tar.bz2"
        if not tar.exists():
            tmp = tar.with_suffix(".part")
            urllib.request.urlretrieve(MODEL_URL, tmp)
            tmp.replace(tar)
        with tarfile.open(tar) as tf:
            tf.extractall(self.cache_dir)
        return dest

    def load(self):
        import sherpa_onnx  # pinned sherpa-onnx==2.0.4 in workflow
        dest = self._model_dir()
        files = {p.name: str(p) for p in dest.iterdir()}

        def pick(*names):
            for n in names:
                if n in files:
                    return files[n]
            raise FileNotFoundError(f"{names} in {sorted(files)}")

        self._rec = sherpa_onnx.OfflineRecognizer.from_transducer(
            encoder=pick("encoder.int8.onnx", "encoder.onnx"),
            decoder=pick("decoder.int8.onnx", "decoder.onnx"),
            joiner=pick("joiner.int8.onnx", "joiner.onnx"),
            tokens=pick("tokens.txt"), num_threads=self.num_threads,
            model_type="nemo_transducer")
        # Warm up: first real segment must not pay lazy-init.
        try:
            import numpy as np
            self.transcribe(np.zeros(16000, dtype=np.float32))
        except Exception:  # noqa: BLE001
            pass
        return self

    @property
    def loaded(self):
        return self._rec is not None

    def transcribe(self, audio_f32_16k):
        if self._rec is None:
            raise RuntimeError("parakeet not loaded")
        stream = self._rec.create_stream()
        stream.accept_waveform(16000, audio_f32_16k.tolist())
        self._rec.decode_stream(stream)
        return stream.result.text.strip()


class FallbackTranscriber:
    """Primary (parakeet) with whisper fallback, logged TIMING
    stt_backend=<used> on fallback and first success. SegmentStt
    invariants untouched: same (text, language) contract via the
    relay's transcribe() wrapper."""

    def __init__(self, primary, fallback_fn, log_timing):
        # primary: ParakeetTranscriber, None, or callable returning
        # one/None (parakeet loads in parallel; early segments use
        # whisper until it lands, never block on its download).
        self._primary = primary
        self._fallback = fallback_fn     # fn(audio) -> (text, lang)
        self._log = log_timing
        self._announced = False
        self._lock = threading.Lock()

    def _get_primary(self):
        primary = self._primary() if callable(self._primary) \
            else self._primary
        return primary if primary is not None and primary.loaded \
            else None

    def transcribe_audio(self, audio_f32_16k, guess_language):
        primary = self._get_primary()
        if primary is not None:
            try:
                text = primary.transcribe(audio_f32_16k)
                with self._lock:
                    if not self._announced:
                        self._announced = True
                        self._log("stt_backend", backend="parakeet")
                return text, guess_language(text)
            except Exception as exc:  # noqa: BLE001 - never lose a turn
                self._log("stt_backend", backend="whisper_fallback",
                          error=type(exc).__name__)
        return self._fallback(audio_f32_16k)
