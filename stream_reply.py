#!/usr/bin/env python3
"""Chunked streaming reply sender + receiver for the relay call.

Agent side: run /opt/hatch/bin/tts --stream --format wav, downsample
24kHz s16 mono PCM to 8kHz as bytes arrive, and publish audio chunks
over MQTT topic corry-relay/<session>/down-chunk so the runner can
start playing ~1s after the agent starts speaking synthesis instead
of waiting for the full TTS + ffmpeg + full-WAV upload.

Chunk protocol (JSON per message, QoS1, NOT retained — retained
delivery to late subscribers does not work on broker.emqx.io, proven
2026-12-27; the retained full WAV on .../down + GitHub file remain
the fallback, runner dedupes by turn):
  {"turn": n, "seq": i, "final": bool, "rate": 8000,
   "pcm_b64": "...", "sent_ts": epoch}
First chunk is published as soon as FIRST_CHUNK_S of audio exists
(default 0.25s); later chunks every CHUNK_S (0.5s = 8000 raw bytes,
~10.7KB base64). seq starts at 0. The final chunk may be short and
carries final=true; if the stream ends exactly on a chunk boundary a
zero-length final chunk is sent.

Runner side: ChunkReceiver (below) is the standalone reassembly
logic to wire into relay.py — feed() each down-chunk payload, it
returns PCM byte blocks in play order (out-of-order buffered,
duplicates/stale turns dropped) and flags when the turn is complete
or a gap makes the full-WAV fallback necessary.

CLI (agent):
  stream_reply.py --session <s> --turn <n> --text "<reply>"
                  [--language hi|en] [--wav-out reply.wav]
                  [--github] [--no-mqtt]
  --github also sends the completed WAV via watch_turn.send_reply
  (MQTT full-WAV + GitHub commit) as the parallel fallback, after
  streaming finishes. Streaming itself never waits on GitHub.
"""
import argparse
import array
import base64
import json
import os
import struct
import subprocess
import sys
import threading
import time
import wave
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

TTS = "/opt/hatch/bin/tts"
FIRST_CHUNK_S = 0.25
CHUNK_S = 0.5
RATE_OUT = 8000
BYTES_PER_S_OUT = RATE_OUT * 2  # s16 mono


def chunk_topic(session):
    return f"corry-relay/{session}/down-chunk"


# ------------------------------------------------------------------ DSP
def downsample_24k_to_8k(pcm24: bytes) -> bytes:
    """24kHz s16 mono -> 8kHz s16 mono, 3-tap box average.

    Input length must be a multiple of 6 bytes (3 samples); callers
    carry the remainder. Box averaging is a crude anti-alias filter,
    adequate for 8kHz telephony voice (the RTP codec is G.711)."""
    samples = array.array("h")
    samples.frombytes(pcm24[:len(pcm24) // 6 * 6])
    out = array.array("h", bytes(2 * (len(samples) // 3)))
    for i in range(len(out)):
        j = 3 * i
        out[i] = (samples[j] + samples[j + 1] + samples[j + 2]) // 3
    return out.tobytes()


class WavStreamParser:
    """Incremental parser for tts --stream --format wav output.

    Observed format (2026-12-27): RIFF header 44 bytes with chunk
    sizes 0xFFFFFFFF (streaming), fmt PCM s16le 24000Hz mono, then
    raw PCM. Parser tolerates header split across reads and skips
    any extra fmt bytes."""

    def __init__(self):
        self._buf = bytearray()
        self.header_done = False
        self.sample_rate = None
        self.channels = None
        self.bits = None

    def feed(self, data: bytes) -> bytes:
        """Return PCM bytes available now (may be b'')."""
        if self.header_done:
            return data
        self._buf.extend(data)
        if len(self._buf) < 44:
            return b""
        buf = bytes(self._buf)
        if buf[:4] != b"RIFF" or buf[8:12] != b"WAVE":
            raise ValueError(f"not a WAV stream: {buf[:12]!r}")
        # walk subchunks to find fmt + data
        offset = 12
        while offset + 8 <= len(buf):
            cid = buf[offset:offset + 4]
            size = struct.unpack("<I", buf[offset + 4:offset + 8])[0]
            if cid == b"fmt ":
                fmt = struct.unpack("<HHIIHH",
                                    buf[offset + 8:offset + 24])
                _, self.channels, self.sample_rate, _, _, self.bits = fmt
                offset += 8 + size + (size & 1)
            elif cid == b"data":
                self.header_done = True
                pcm = buf[offset + 8:]
                self._buf = bytearray()
                return pcm
            else:
                offset += 8 + size + (size & 1)
        return b""  # header incomplete; wait for more


# ---------------------------------------------------------------- sender
class StreamReplySender:
    """Publish down-chunk messages from a PCM24 byte iterator.

    publish_fn(topic, payload_dict) is injected (MQTT in prod, mock
    in tests). Returns (pcm8k_bytes, stats dict)."""

    def __init__(self, session, turn, publish_fn,
                 first_chunk_s=FIRST_CHUNK_S, chunk_s=CHUNK_S):
        self.session = session
        self.turn = turn
        self.publish_fn = publish_fn
        self.first_chunk_bytes = int(first_chunk_s * BYTES_PER_S_OUT)
        self.chunk_bytes = int(chunk_s * BYTES_PER_S_OUT)

    def run(self, pcm24_iter):
        started = time.monotonic()
        parser = WavStreamParser()
        carry = b""          # <6 leftover PCM24 bytes
        pending = bytearray()  # PCM8 not yet published
        full = bytearray()     # whole reply PCM8 (for WAV fallback)
        seq = 0
        first_chunk_at = None

        def publish(block, final):
            nonlocal seq, first_chunk_at
            self.publish_fn(chunk_topic(self.session), {
                "turn": self.turn, "seq": seq, "final": final,
                "rate": RATE_OUT,
                "pcm_b64": base64.b64encode(block).decode(),
                "sent_ts": time.time()})
            if first_chunk_at is None:
                first_chunk_at = time.monotonic() - started
            seq += 1

        for data in pcm24_iter:
            pcm24 = parser.feed(data)
            if not pcm24:
                continue
            pcm24 = carry + pcm24
            usable = len(pcm24) // 6 * 6
            carry = pcm24[usable:]
            pcm8 = downsample_24k_to_8k(pcm24[:usable])
            pending.extend(pcm8)
            full.extend(pcm8)
            threshold = (self.first_chunk_bytes if seq == 0
                         else self.chunk_bytes)
            while len(pending) >= threshold:
                publish(bytes(pending[:threshold]), final=False)
                del pending[:threshold]
                threshold = self.chunk_bytes
        # final chunk (possibly empty) always sent so runner knows
        # the turn is complete and can ignore the WAV fallback.
        publish(bytes(pending), final=True)
        stats = {"chunks": seq, "pcm8_bytes": len(full),
                 "audio_s": round(len(full) / BYTES_PER_S_OUT, 2),
                 "first_chunk_at_s": (round(first_chunk_at, 3)
                                      if first_chunk_at else None),
                 "total_s": round(time.monotonic() - started, 3),
                 "sample_rate_in": parser.sample_rate}
        return bytes(full), stats


def tts_stream_iter(text, language):
    proc = subprocess.Popen(
        [TTS, "--text", text, "--language", language,
         "--format", "wav", "--stream"],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    while True:
        data = os.read(proc.stdout.fileno(), 65536)
        if not data:
            break
        yield data
    rc = proc.wait()
    if rc != 0:
        raise RuntimeError(
            f"tts stream failed rc={rc}: "
            f"{proc.stderr.read().decode()[:300]}")


def write_wav8k(path, pcm8):
    with wave.open(str(path), "wb") as w:
        w.setnchannels(1)
        w.setsampwidth(2)
        w.setframerate(RATE_OUT)
        w.writeframes(pcm8)


def send_streaming_reply(session, turn, text, language="en",
                         wav_out=None, use_github=False,
                         use_mqtt=True):
    """Full agent-side send. Returns stats dict."""
    mqtt = None
    mqtt_ready = threading.Event()
    mqtt_error = []
    if use_mqtt:
        # Connect in parallel with TTS synthesis: connect+subscribe
        # measured 0.66-1.17s from the VM; chunk 1 is ready ~0.9s
        # into the stream, so serial connect would waste ~0.8s.
        def _connect():
            nonlocal mqtt
            try:
                from mqtt_relay import MqttRelay
                mqtt = MqttRelay(client_id=f"corry-agent-{session}",
                                 clean_session=False).connect()
            except Exception as exc:  # noqa: BLE001
                mqtt_error.append(exc)
            finally:
                mqtt_ready.set()
        threading.Thread(target=_connect, daemon=True).start()

        # QoS1, not retained, don't wait for PUBACK per chunk (acks
        # are handled by the reader thread; waiting would serialize
        # on broker RTT ~60-160ms per chunk).
        def publish_fn(name, payload):
            mqtt_ready.wait(timeout=15)
            if mqtt_error:
                raise mqtt_error[0]
            mqtt.publish_json(name, payload, retain=False, qos=1)
    else:
        def publish_fn(name, payload):
            print(f"[no-mqtt] {name} seq={payload['seq']} "
                  f"final={payload['final']} "
                  f"bytes={len(payload['pcm_b64'])}", file=sys.stderr)
    sender = StreamReplySender(session, turn, publish_fn)
    pcm8, stats = sender.run(tts_stream_iter(text, language))
    if wav_out:
        write_wav8k(wav_out, pcm8)
    if use_github and wav_out:
        # Parallel fallback: full WAV via MQTT down + GitHub commit.
        # Runs after streaming (WAV only exists complete now); the
        # runner ignores it if chunks already played for this turn.
        def _fallback():
            from watch_turn import send_reply
            send_reply(session, turn, wav_out, use_github=True)
        thread = threading.Thread(target=_fallback, daemon=True)
        thread.start()
        # Join: a daemon thread would be killed at process exit and
        # the fallback commit would never land. Watcher for the
        # next turn is started BEFORE sending (CALLME), so this
        # join does not delay transcript capture.
        thread.join(timeout=30)
        stats["github_fallback"] = "done" if not thread.is_alive() \
            else "timeout"
    if mqtt is not None:
        # brief drain so last chunk leaves before process exit
        time.sleep(0.3)
        mqtt.close()
    return stats


# --------------------------------------------------------------- receiver
class ChunkReceiver:
    """Runner-side reassembly for one session's down-chunk stream.

    feed(payload_dict) -> list[bytes] PCM8 blocks ready to play, in
    order. Rules:
    - Only the current expected turn is accepted; older turns and
      duplicates are dropped. A newer turn resets state (stale reply
      abandoned — never play a late reply over a new turn).
    - Out-of-order chunks are buffered until the gap fills.
    - complete=True once the final chunk has been played out.
    - needs_fallback() True if final arrived but a gap remains
      (lost chunk): runner should play the full-WAV fallback instead
      of a holed stream — but only if nothing has played yet;
      if playback already started, play what exists in order and
      skip the hole (better than restarting the reply)."""

    def __init__(self):
        self.turn = None
        self.next_seq = 0
        self.buffered = {}       # seq -> pcm bytes
        self.final_seq = None
        self.played_any = False
        self.complete = False

    def expect_turn(self, turn):
        if self.turn != turn:
            self.turn = turn
            self.next_seq = 0
            self.buffered = {}
            self.final_seq = None
            self.played_any = False
            self.complete = False

    def feed(self, payload):
        turn = payload.get("turn")
        if turn is None:
            return []
        if self.turn is None or turn > self.turn:
            self.expect_turn(turn)
        elif turn < self.turn:
            return []  # stale
        seq = payload.get("seq", 0)
        if seq < self.next_seq or seq in self.buffered:
            return []  # duplicate
        try:
            pcm = base64.b64decode(payload.get("pcm_b64", ""))
        except Exception:
            return []
        self.buffered[seq] = pcm
        if payload.get("final"):
            self.final_seq = seq
        out = []
        while self.next_seq in self.buffered:
            block = self.buffered.pop(self.next_seq)
            if block:
                out.append(block)
                self.played_any = True
            if self.final_seq is not None \
                    and self.next_seq == self.final_seq:
                self.complete = True
            self.next_seq += 1
        return out

    def needs_fallback(self):
        return (self.final_seq is not None and not self.complete
                and not self.played_any)

    def flush_with_holes(self):
        """If playback started and a chunk is lost for good, return
        remaining buffered blocks in seq order (skip the hole)."""
        out = [self.buffered[s] for s in sorted(self.buffered)
               if self.buffered[s]]
        self.buffered = {}
        if self.final_seq is not None:
            self.complete = True
        return out


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--session", required=True)
    parser.add_argument("--turn", type=int, required=True)
    parser.add_argument("--text", required=True)
    parser.add_argument("--language", default="en")
    parser.add_argument("--wav-out", default=None)
    parser.add_argument("--github", action="store_true",
                        help="also send full WAV fallback (needs "
                             "--wav-out)")
    parser.add_argument("--no-mqtt", action="store_true",
                        help="dry run: print chunks, publish nothing")
    args = parser.parse_args()
    stats = send_streaming_reply(
        args.session, args.turn, args.text, language=args.language,
        wav_out=args.wav_out, use_github=args.github,
        use_mqtt=not args.no_mqtt)
    print(json.dumps(stats))
    return 0


if __name__ == "__main__":
    sys.exit(main())
