#!/usr/bin/env python3
"""Unit tests for stt_backend.py (mocked model, no network/download).
Run: python3 test_stt_backend.py"""
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import stt_backend as sb

FAIL = []


def check(name, cond, detail=""):
    print(f"{'PASS' if cond else 'FAIL'}: {name} {detail}")
    if not cond:
        FAIL.append(name)


check("default backend whisper", sb.select_backend("") == "whisper")
check("parakeet opt-in", sb.select_backend("parakeet") == "parakeet")
check("parakeet case/space", sb.select_backend(" Parakeet ") == "parakeet")
check("unknown -> whisper", sb.select_backend("moonshine") == "whisper")


class FakePrimary:
    def __init__(self, text=None, error=None):
        self._text, self._error = text, error
        self.loaded = True

    def transcribe(self, audio):
        if self._error:
            raise self._error
        return self._text


def guess(text):
    return "hi" if "karo" in text else "en"


logs = []
log = lambda event, **kw: logs.append((event, kw))  # noqa: E731
fallback = lambda audio: ("whisper text karo", "hi")  # noqa: E731

ft = sb.FallbackTranscriber(FakePrimary("sheet check karo"), fallback, log)
check("primary used", ft.transcribe_audio(None, guess)
      == ("sheet check karo", "hi"))
check("announced parakeet once",
      logs == [("stt_backend", {"backend": "parakeet"})], str(logs))
ft.transcribe_audio(None, guess)
check("no repeat announce", len(logs) == 1)

logs.clear()
ft = sb.FallbackTranscriber(FakePrimary(error=RuntimeError("boom")),
                            fallback, log)
check("failure falls back to whisper",
      ft.transcribe_audio(None, guess) == ("whisper text karo", "hi"))
check("fallback logged TIMING stt_backend=whisper_fallback",
      logs and logs[0][0] == "stt_backend"
      and logs[0][1]["backend"] == "whisper_fallback", str(logs))

logs.clear()
ft = sb.FallbackTranscriber(None, fallback, log)
check("no primary -> whisper", ft.transcribe_audio(None, guess)[0]
      == "whisper text karo")
check("no log when whisper default", logs == [])

unloaded = FakePrimary("x")
unloaded.loaded = False
ft = sb.FallbackTranscriber(unloaded, fallback, log)
check("unloaded primary -> whisper",
      ft.transcribe_audio(None, guess)[0] == "whisper text karo")

print(f"\n{'ALL PASS' if not FAIL else 'FAILURES: ' + str(FAIL)}")
sys.exit(1 if FAIL else 0)
