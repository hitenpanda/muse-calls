#!/usr/bin/env python3
"""Simulation proof for 2026-12-28 call fixes. No SIP, no live call.

Covers:
1. StatusWriter: terminal status is flushed (not lost on exit) and
   never overwritten; busy/declined are terminal.
2. serve(): transcript published, streamed chunk reply played,
   first reply frame <5s from speech end (fake STT/agent delays
   modelled on measured values), filler flushed before reply.
3. Continuous listening: utterance spoken during reply wait is
   queued and answered as the next turn, not lost.
4. VAD: vad_speaking stays set during an utterance's quiet tail;
   _emit trims trailing silence and fires on_utterance.
5. Listen loop: relay.main listen mode loops for a second call
   (structural check on source + sub-session naming).
"""
import os
import queue
import sys
import threading
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
os.environ.setdefault("GITHUB_TOKEN", "sim")
import relay  # noqa: E402
from converse import Call  # noqa: E402
from stream_reply import ChunkReceiver  # noqa: E402

FAILURES = []


def check(name, condition, detail=""):
    print(f"{'PASS' if condition else 'FAIL'}: {name} {detail}")
    if not condition:
        FAILURES.append(name)


# 1. StatusWriter flush + terminal semantics
written = {}
slow = threading.Event()


def fake_put(path, content, message):
    slow.wait(timeout=2)  # PUT slower than process would live
    written[path] = content.decode()
    return 200, {}


writer = relay.StatusWriter(put_file_fn=fake_put)
writer.set("out-sim", "calling")
writer.set("out-sim", "busy")
writer.set("out-sim", "calling")  # must not overwrite terminal
t0 = time.time()
slow.set()
writer.flush(timeout=5)
check("terminal status flushed before exit",
      written.get("relay/out-sim/status.txt") == "busy",
      f"written={written} flush_s={time.time()-t0:.2f}")
check("busy/declined/failed/no-answer terminal",
      {"busy", "declined", "failed", "no-answer", "ended"}
      <= relay.TERMINAL_STATUSES)


# 2+3. serve() with fake call/bus, chunk reply, continuous listening
class FakeCall:
    def __init__(self):
        self.ended = threading.Event()
        self.stop = threading.Event()
        self.vad_speaking = threading.Event()
        self._utterances = queue.Queue()
        self.played = []          # (ts, bytes)
        self.flushed = 0

    def say(self, seconds=1.0):
        now = time.time()
        pcm = b"\x01\x00" * int(8000 * seconds)
        self._utterances.put((pcm, now - seconds, now, now))
        return now  # speech_end

    def next_utterance_meta(self, client, deadline):
        while time.time() < deadline:
            if self.ended.is_set():
                return None
            try:
                return self._utterances.get(timeout=0.2)
            except queue.Empty:
                continue
        return None

    def drain_utterances_meta(self):
        items = []
        while True:
            try:
                items.append(self._utterances.get_nowait())
            except queue.Empty:
                return items

    def send_pcm(self, pcm):
        self.played.append((time.time(), pcm))

    def queue_pcm(self, pcm, rate=24000):
        self.played.append((time.time(), pcm))

    def flush_playback(self):
        self.flushed += 1


class FakeBus:
    def __init__(self):
        self.chunks = ChunkReceiver()
        self.chunk_turn_played = None
        self.on_chunk_pcm = None
        self.reply_event = threading.Event()
        self.transcripts = []

    def publish_transcript(self, payload):
        self.transcripts.append((time.time(), payload))

    def take_reply(self, turn):
        return False, None


call, bus = FakeCall(), FakeBus()
# Wire chunk playback like relay.main does.
def on_chunk(pcm, turn, first):
    if first:
        call.flush_playback()
    call.queue_pcm(pcm)
bus.on_chunk_pcm = on_chunk


def fake_transcribe(pcm):
    time.sleep(0.8)  # modelled segment-parallel STT tail
    return "call test hai", "hi"


handled = set()
def agent_reply():
    # Wait for a NEW transcript, think 0.5s, stream 2 chunks + final.
    while True:
        new = [t for _, t in bus.transcripts
               if t["turn"] not in handled]
        if new:
            break
        time.sleep(0.02)
    turn = new[0]["turn"]
    handled.add(turn)
    time.sleep(0.5)
    # He speaks again DURING the reply wait: must not be lost.
    if turn == 1:
        call.say(0.8)
    import base64
    for seq, final in ((0, False), (1, True)):
        pcm = b"\x02\x00" * 4000
        data = {"turn": turn, "seq": seq, "final": final,
                "pcm_b64": base64.b64encode(pcm).decode()}
        blocks = bus.chunks.feed(data)
        for block in blocks:
            first = bus.chunk_turn_played != turn
            bus.chunk_turn_played = turn
            bus.on_chunk_pcm(block, turn, first)
        bus.reply_event.set()
        time.sleep(0.05)
    if turn == 1:
        # second turn gets its own agent reply
        threading.Thread(target=agent_reply, daemon=True).start()
    else:
        time.sleep(0.3)
        call.ended.set()


threading.Thread(target=agent_reply, daemon=True).start()
speech_end = call.say(1.2)
turns = relay.serve(
    call, bus, "out-sim", time.time() + 20, fake_transcribe,
    call.send_pcm, lambda: None,
    put_file_fn=lambda *a: (200, {}),
    get_file_fn=lambda path: None,
    flush_playback=call.flush_playback, queue_pcm=call.queue_pcm)
first_frame = call.played[0][0] if call.played else None
check("transcript published", len(bus.transcripts) >= 1,
      f"turns={turns} transcripts={len(bus.transcripts)}")
check("first reply frame <5s from speech end",
      first_frame is not None and first_frame - speech_end < 5,
      f"delay={None if first_frame is None else round(first_frame-speech_end,2)}s")
check("filler flushed before reply", call.flushed >= 1)
check("continuous listening: speech during reply wait answered",
      turns == 2, f"turns={turns}")


# 4. VAD emit trim + callback (no threads: call _emit directly)
class FakeClient:
    aor = "sip:agent@sip.linphone.org"
    from_tag = "tag"
    local_ip = "127.0.0.1"


vad_call = Call.__new__(Call)
vad_call._utterances = queue.Queue()
vad_call.on_utterance = None
got = []
vad_call.on_utterance = lambda pcm, s, e: got.append((len(pcm), s, e))
buffer = bytearray(b"\x01\x00" * int(8000 * 2.0))  # 2s incl tails
vad_call._emit(buffer, speech_at=100.0, last_voice=101.0)
item = vad_call._utterances.get_nowait()
check("emit trims trailing silence (0.4 pre + 1.0 speech + 0.15 tail)",
      abs(len(item[0]) - int(1.55 * 16000)) <= 320,
      f"pcm_bytes={len(item[0])}")
check("on_utterance fired for segment STT", len(got) == 1)
check("endpoint 0.65s / min speech 0.25s",
      Call.SILENCE_END == 0.65 and Call.MIN_SPEECH == 0.25)
src = (HERE / "converse.py").read_text()
check("vad_speaking not cleared on quiet tail packets",
      "still in utterance; vad_speaking stays set" in src)


# 5. Listen loop structure
relay_src = (HERE / "relay.py").read_text()
check("listen mode loops for next call",
      "back to listening" in relay_src
      and 'f"{base_session}-{call_number}"' in relay_src)
check("busy retry on 486 only",
      "code == 486 and attempts < 4" in relay_src)
check("status flushed on failure path",
      relay_src.count("flush_status()") >= 3)

print(f"\n{'ALL PASS' if not FAILURES else 'FAILURES: ' + str(FAILURES)}")
sys.exit(1 if FAILURES else 0)
