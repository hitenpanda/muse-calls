#!/usr/bin/env python3
"""Regression sim for live failure out-xb47m7 (2026-12-28 12:25 IST).

Runner log: jitter received=11760 late=11706 decoded=54 plc=11730.
Playout PLC-advanced past the highest seq seen during DTX/silence,
raced ahead of the sender, and every later real packet was dropped
as "late" — Hiten's speech never reached VAD/STT, no transcript.

Covers: DTX gap then speech decoded (not late), greeting turn ->
user speech -> transcript published -> reply <5s (serve() fake call),
watcher client-id uniqueness.
"""
import sys, time, threading
sys.path.insert(0, ".")
import opus_media as om
from mqtt_relay import unique_client_id

class FakeDecoder:
    def decode(self, payload): return b"\x00\x10" * 960
    def decode_fec(self, payload): return b"\x00\x08" * 960
    def plc(self): return b"\x00\x00" * 960

def test_dtx_gap_then_speech():
    jb = om.JitterBuffer(FakeDecoder(), depth_frames=4)
    seq = 1000
    # 1s speech
    for i in range(50):
        jb.push(seq + i, b"x")
        jb.get_frame()
    for _ in range(10):
        jb.get_frame()  # drain depth backlog
    # 5s DTX silence: playout ticks keep firing, no packets arrive
    for _ in range(250):
        assert jb.get_frame() is None, "starved tick must not PLC-advance"
    # speech resumes, seq contiguous (DTX) — must decode, not late
    decoded_before = jb.stats["decoded"]
    for i in range(50, 100):
        jb.push(seq + i, b"x")
        assert jb.get_frame() is not None
    assert jb.stats["late"] == 0, jb.stats
    assert jb.stats["decoded"] > decoded_before + 40, jb.stats
    print("PASS dtx_gap_then_speech", jb.stats)

def test_seq_jump_resync():
    jb = om.JitterBuffer(FakeDecoder(), depth_frames=2)
    for i in range(10):
        jb.push(2000 + i, b"x"); jb.get_frame()
    for _ in range(10):
        jb.get_frame()
    for _ in range(100):
        jb.get_frame()
    # sender seq jumps +500 (restart/DTX numbering)
    for i in range(10):
        jb.push(2500 + i, b"x")
    frames = [jb.get_frame() for _ in range(10)]
    assert any(frames), jb.stats
    assert jb.stats["resyncs"] >= 1, jb.stats
    print("PASS seq_jump_resync", jb.stats)

def test_client_ids_unique():
    ids = {unique_client_id("corry-agent", "out-test") for _ in range(50)}
    assert len(ids) == 50
    print("PASS client_ids_unique")

def test_greeting_speech_transcript_reply():
    import relay
    published = []
    class Bus:
        replies = {}; hold_turns = set(); reply_event = threading.Event()
        def publish_transcript(self, p): published.append(p)
        def take_reply(self, turn): return (True, None)  # agent ack
        def pop_end_call(self, turn): return False
    class FakeCall:
        ended = threading.Event(); vad_speaking = threading.Event()
        def __init__(self):
            pcm = b"\x00\x20" * 8000
            now = time.time()
            self.items = [(pcm, now - 1, now, now)]
        def next_utterance_meta(self, client, deadline):
            return self.items.pop(0) if self.items else None
        def queued_utterances(self): return 0
        def drain_utterances_meta(self): return []
    t0 = time.time()
    relay.serve(FakeCall(), Bus(), "out-simtest", time.time() + 3,
                transcribe=lambda pcm: ("hello corry", "en"), play_filler=None, filler_on_stt=False,
                put_file_fn=lambda *a: (201, {}),
                get_file_fn=lambda p: None,
                play_pcm=lambda pcm: "played",
                request_greeting=True, reply_wait=1)
    elapsed = time.time() - t0
    turns = [(p["turn"], p.get("type", "speech")) for p in published]
    assert turns[0] == (1, "greeting"), turns
    assert any(t == 2 for t, _ in turns), turns
    assert elapsed < 5, elapsed  # incl. 1s reply-wait cap
    print(f"PASS greeting_speech_transcript_reply turns={turns} {elapsed:.2f}s")

if __name__ == "__main__":
    test_dtx_gap_then_speech()
    test_seq_jump_resync()
    test_client_ids_unique()
    test_greeting_speech_transcript_reply()
    print("ALL PASS")
