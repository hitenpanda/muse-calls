#!/usr/bin/env python3
"""Tests for stream_reply.py with mock MQTT + synthetic TTS stream.

Run: python3 -m pytest test_stream_reply.py -q
 or: python3 test_stream_reply.py
"""
import array
import base64
import math
import struct
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from stream_reply import (ChunkReceiver, StreamReplySender,  # noqa: E402
                          WavStreamParser, chunk_topic,
                          downsample_24k_to_8k)


def fake_wav_stream(seconds=2.0, rate=24000, freq=440, piece=4096,
                    delay=0.0):
    """Yield a tts --stream --format wav lookalike in small pieces:
    44-byte RIFF header with 0xFFFFFFFF sizes + s16le PCM."""
    n = int(seconds * rate)
    samples = array.array(
        "h", [int(8000 * math.sin(2 * math.pi * freq * i / rate))
              for i in range(n)])
    header = (b"RIFF" + struct.pack("<I", 0xFFFFFFFF) + b"WAVE"
              + b"fmt " + struct.pack("<IHHIIHH", 16, 1, 1, rate,
                                      rate * 2, 2, 16)
              + b"data" + struct.pack("<I", 0xFFFFFFFF))
    blob = header + samples.tobytes()
    for i in range(0, len(blob), piece):
        if delay:
            time.sleep(delay)
        yield blob[i:i + piece]


class MockMqtt:
    def __init__(self):
        self.messages = []  # (topic, payload, monotonic_ts)

    def publish(self, topic, payload):
        self.messages.append((topic, payload, time.monotonic()))


def test_downsample_length_and_value():
    pcm24 = array.array("h", [300, 600, 900] * 100).tobytes()
    out = array.array("h")
    out.frombytes(downsample_24k_to_8k(pcm24))
    assert len(out) == 100
    assert all(v == 600 for v in out)


def test_parser_split_header():
    parser = WavStreamParser()
    pieces = list(fake_wav_stream(seconds=0.1, piece=10))
    pcm = b"".join(parser.feed(p) for p in pieces)
    assert parser.sample_rate == 24000
    assert parser.channels == 1 and parser.bits == 16
    assert len(pcm) == int(0.1 * 24000) * 2


def test_sender_chunking_flags_and_sizes():
    mock = MockMqtt()
    sender = StreamReplySender("sess1", 3, mock.publish)
    pcm24, stats = sender.run(fake_wav_stream(seconds=2.0))
    msgs = [m[1] for m in mock.messages]
    assert all(m[0] == chunk_topic("sess1") for m in mock.messages)
    assert [m["seq"] for m in msgs] == list(range(len(msgs)))
    assert all(m["turn"] == 3 and m["rate"] == 24000 for m in msgs)
    assert msgs[-1]["final"] is True
    assert all(m["final"] is False for m in msgs[:-1])
    # first chunk FIRST_CHUNK_S, rest CHUNK_S, total 2.0s @24k
    from stream_reply import CHUNK_S, FIRST_CHUNK_S
    sizes = [len(base64.b64decode(m["pcm_b64"])) for m in msgs]
    assert sizes[0] == int(FIRST_CHUNK_S * 48000)
    assert all(s == int(CHUNK_S * 48000) for s in sizes[1:-1])
    assert sum(sizes) == 96000 == len(pcm24)
    assert stats["audio_s"] == 2.0 and stats["chunks"] == len(msgs)


def test_sender_first_chunk_before_stream_ends():
    mock = MockMqtt()
    sender = StreamReplySender("sess1", 1, mock.publish)
    t0 = time.monotonic()
    # 2s audio dribbled over ~0.5s wall time
    sender.run(fake_wav_stream(seconds=2.0, piece=8192, delay=0.04))
    total = time.monotonic() - t0
    first_at = mock.messages[0][2] - t0
    assert first_at < total * 0.6, (first_at, total)


def test_sender_short_reply_single_final_chunk():
    mock = MockMqtt()
    sender = StreamReplySender("s", 1, mock.publish)
    sender.run(fake_wav_stream(seconds=0.1))
    msgs = [m[1] for m in mock.messages]
    assert len(msgs) == 1 and msgs[0]["final"] is True


def _payload(turn, seq, pcm, final=False):
    return {"turn": turn, "seq": seq, "final": final, "rate": 24000,
            "pcm_b64": base64.b64encode(pcm).decode()}


def test_receiver_in_order_and_complete():
    rx = ChunkReceiver()
    rx.expect_turn(1)
    assert rx.feed(_payload(1, 0, b"aaaa")) == [b"aaaa"]
    assert rx.feed(_payload(1, 1, b"bbbb", final=True)) == [b"bbbb"]
    assert rx.complete and not rx.needs_fallback()


def test_receiver_out_of_order_and_duplicates():
    rx = ChunkReceiver()
    rx.expect_turn(1)
    assert rx.feed(_payload(1, 1, b"bbbb")) == []       # gap at 0
    assert rx.feed(_payload(1, 1, b"bbbb")) == []       # duplicate
    assert rx.feed(_payload(1, 0, b"aaaa")) == [b"aaaa", b"bbbb"]
    assert rx.feed(_payload(1, 0, b"aaaa")) == []       # replay
    assert rx.feed(_payload(1, 2, b"", final=True)) == []
    assert rx.complete


def test_receiver_stale_and_new_turn_reset():
    rx = ChunkReceiver()
    rx.expect_turn(2)
    assert rx.feed(_payload(1, 0, b"old!")) == []       # stale turn
    assert rx.feed(_payload(2, 0, b"new!")) == [b"new!"]
    # newer turn abandons incomplete older one
    assert rx.feed(_payload(3, 0, b"n3!!")) == [b"n3!!"]
    assert rx.turn == 3 and not rx.complete


def test_receiver_gap_needs_fallback_then_flush():
    rx = ChunkReceiver()
    rx.expect_turn(1)
    rx.feed(_payload(1, 1, b"bbbb"))
    rx.feed(_payload(1, 2, b"cccc", final=True))
    assert rx.needs_fallback()          # nothing played, hole at 0
    assert rx.flush_with_holes() == [b"bbbb", b"cccc"]
    assert rx.complete


def test_sender_receiver_roundtrip():
    mock = MockMqtt()
    sender = StreamReplySender("sess9", 7, mock.publish)
    pcm24, _ = sender.run(fake_wav_stream(seconds=1.7, piece=3000))
    rx = ChunkReceiver()
    rx.expect_turn(7)
    played = b""
    for _, payload, _ in mock.messages:
        played += b"".join(rx.feed(payload))
    assert played == pcm24
    assert rx.complete


if __name__ == "__main__":
    failures = 0
    for name, fn in sorted(globals().items()):
        if name.startswith("test_"):
            try:
                fn()
                print(f"PASS {name}")
            except Exception as exc:  # noqa: BLE001
                failures += 1
                print(f"FAIL {name}: {exc}")
    sys.exit(1 if failures else 0)
