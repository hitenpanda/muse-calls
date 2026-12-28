#!/usr/bin/env python3
"""E2E regression sim (2026-12-28, out-lvrfly): greeting heard,
Owner spoke 3x, NO transcript/reply. Root cause: background pip
install finished after relay.py started; Python finder cache hid
faster-whisper -> STT load failed permanently -> 3 utterances
endpointed, decoded 0 chars, silently discarded.

This chains the REAL path no suite chained before:
audio frames -> converse.Call VAD -> SegmentStt (fake STT) ->
relay.serve final transcript publish -> reply WAV -> play_pcm.
Plus: join() retry after STT failure, and the import-cache
mechanism + source guard so load_stt keeps invalidate_caches().
"""
import io, os, struct, sys, threading, time, wave
from pathlib import Path
HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE)); os.environ.setdefault("GITHUB_TOKEN", "sim")
import relay
from converse import Call

FAIL = []
def check(n, c, d=""):
    print(f"{'PASS' if c else 'FAIL'}: {n} {d}")
    if not c: FAIL.append(n)

# --- import-cache mechanism (the out-lvrfly bug) ---
import importlib, tempfile
src = (HERE / "relay.py").read_text()
check("load_stt invalidates import caches",
      "importlib.invalidate_caches()" in src)
with tempfile.TemporaryDirectory() as td:
    sys.path.insert(0, td)
    try:
        import late_pkg_xyz  # noqa
        check("late package invisible before install", False)
    except ImportError:
        check("late package invisible before install", True)
    Path(td, "late_pkg_xyz.py").write_text("X=1\n")
    try:
        import late_pkg_xyz  # noqa
        visible_without_invalidate = True
    except ImportError:
        visible_without_invalidate = False
    importlib.invalidate_caches()
    import late_pkg_xyz
    check("invalidate_caches makes late install importable",
          late_pkg_xyz.X == 1,
          f"(visible_without_invalidate={visible_without_invalidate})")
    sys.path.remove(td)

# --- SegmentStt.join retry: STT dead at tentative, alive at join ---
calls = {"n": 0}
def flaky(pcm):
    calls["n"] += 1
    if calls["n"] == 1:
        raise RuntimeError("STT unavailable: ModuleNotFoundError")
    return "haan agent suno", "hi"
class _Bus0:
    next_turn_hint = 2
    def publish_partial(self, p): pass
seg0 = relay.SegmentStt(flaky, lambda: (_Bus0(), "owner", ""))
now = time.time()
seg0.on_segment(b"\x00\x20" * 8000, now, now + 1)
text, _lang = seg0.join([(b"\x00\x20" * 8000, now, now + 1, now + 1)])
check("join retries decode after STT failure (speech not lost)",
      text == "haan agent suno", f"(text={text!r} calls={calls['n']})")

# --- Full chain: VAD -> SegmentStt -> serve -> reply audio ---
def make_wav():
    buf = io.BytesIO()
    with wave.open(buf, "wb") as w:
        w.setnchannels(1); w.setsampwidth(2); w.setframerate(8000)
        w.writeframes(struct.pack("<4000h", *([2000, -2000] * 2000)))
    return buf.getvalue()
REPLY_WAV = make_wav()

class FakeSip:
    aor = "sip:agent@sip.linphone.org"; from_tag = "t"
    local_ip = "127.0.0.1"; domain = "sip.linphone.org"
    username = "agent"; registered_at = None
    registered_expires = None; cseq = 1; call_id = "id"
    def receive(self, timeout=0.2): time.sleep(0.02); return None

published, partials, played = [], [], []
class Bus:
    next_turn_hint = 1
    replies = {}; hold_turns = set()
    reply_event = threading.Event()
    def publish_transcript(self, p):
        published.append(p)
        self.next_turn_hint = p["turn"] + 1
    def publish_partial(self, p): partials.append(p)
    def take_reply(self, turn): return (True, REPLY_WAV)
    def pop_end_call(self, turn): return False

bus = Bus()
heard = []
def fake_stt(pcm):
    heard.append(len(pcm))
    return "agent sheet check karo", "hi"
seg = relay.SegmentStt(fake_stt, lambda: (bus, "owner", ""))
call = Call(FakeSip(), "127.0.0.1", 9, "PCMU"); call._started = True
call.on_utterance = seg.on_segment
call.on_tentative = seg.on_tentative
threading.Thread(target=call._vad, daemon=True).start()

def play_pcm(pcm):
    played.append(len(pcm)); return "played"

serve_thread = threading.Thread(
    target=lambda: relay.serve(
        call, bus, "out-e2esim", time.time() + 25,
        transcribe=fake_stt, play_pcm=play_pcm, play_filler=None,
        filler_on_stt=False, transcribe_items=seg.join,
        partial_text_fn=seg.latest_partial_text,
        put_file_fn=lambda *a: (201, {}), get_file_fn=lambda p: None,
        request_greeting=True, live_signoff=True, reply_wait=3),
    daemon=True)
serve_thread.start()
time.sleep(0.5)  # greeting turn publishes first

speech = struct.pack("<160h", *([3000, -3000] * 80))
silence = b"\x00" * 320
for utt in range(3):  # Owner speaks 3 times (out-lvrfly shape)
    for _ in range(50):   # 1.0s speech, realtime 20ms frames
        call._packets.put((time.time(), speech)); time.sleep(0.02)
    for _ in range(70):   # 1.4s silence > SILENCE_END+grace
        call._packets.put((time.time(), silence)); time.sleep(0.02)
    time.sleep(0.8)       # reply plays, next utterance

deadline = time.time() + 10
while time.time() < deadline:
    turns = [p["turn"] for p in published if p.get("type") != "greeting"]
    if len(turns) >= 3 and len(played) >= 3:
        break
    time.sleep(0.2)
call.stop.set(); call.ended.set()
try: call.rtp.close()
except Exception: pass

greetings = [p for p in published if p.get("type") == "greeting"]
finals = [p for p in published if p.get("type") != "greeting"]
check("greeting turn 1 published", len(greetings) == 1,
      f"({[p['turn'] for p in published]})")
check("3 utterances -> 3 final transcripts (turns 2,3,4)",
      [p["turn"] for p in finals] == [2, 3, 4],
      f"({[(p['turn'], p.get('text')) for p in finals]})")
check("transcript text from STT chain",
      all("sheet check" in (p.get("text") or "") for p in finals))
check("STT received real speech PCM", len(heard) >= 3 and all(n > 8000 for n in heard),
      f"({heard})")
check("reply audio played per turn (>=3, non-empty)",
      len(played) >= 3 and all(n > 0 for n in played), f"({played})")

print(f"\n{'ALL PASS' if not FAIL else 'FAILURES: ' + str(FAIL)}")
sys.exit(1 if FAIL else 0)
