#!/usr/bin/env python3
"""Chunked streaming reply sender + receiver for the relay call.

Agent side: run /opt/hatch/bin/tts --stream --format wav and publish
the native 24kHz s16 mono PCM in chunks over MQTT topic
<namespace>/<session>/down-chunk so the runner can start playing ~1s
after the agent starts speaking synthesis instead of waiting for the
full TTS + ffmpeg + full-WAV upload. Chunks stay at 24kHz: the runner
resamples to 48kHz on opus calls (keeping the clarity G.711 throws
away) or 8kHz on G.711 calls. Payloads are encrypted+HMACed
(mqtt_crypto.py) when the key is available.

Chunk protocol (JSON per message, QoS1, NOT retained — retained
delivery to late subscribers does not work on broker.emqx.io, proven
2026-12-27; the retained full WAV on .../down + GitHub file remain
the fallback, runner dedupes by turn):
  {"turn": n, "seq": i, "final": bool, "rate": 24000,
   "pcm_b64": "...", "sent_ts": epoch, "end_call": bool?}
First chunk is published as soon as FIRST_CHUNK_S of audio exists
(default 0.15s = 7200 raw bytes; measured 2026-12-28 the first
TTS read already carries ~0.28s, so this rarely binds -- it only
protects against a smaller first upstream block); later chunks
every CHUNK_S (0.3s, so chunk 1 usually publishes from the same
first read and playback never underruns waiting for it). seq
starts at 0. The final
chunk may be short and carries final=true; if the stream ends
exactly on a chunk boundary a zero-length final chunk is sent.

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

Watcher contract (watcher_contract.py): sends are stale-guarded --
if a newer turn arrived while drafting (incl. turn 2 superseding
the turn-1 greeting) or the turn is partial-only, NO audio is sent
(stats stale_aborted=true; --allow-stale overrides). The guard is
re-checked at first-chunk publish, so a turn arriving during TTS
still aborts before chunk 0. AGENT_TIMING lines + stats report
MQTT connect ms, TTS first-chunk-ready, first-chunk wait (the
connect time actually on the critical path after parallel
overlap) and overlap saved; no transcript text is ever logged.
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
from envutil import env_str

sys.path.insert(0, str(Path(__file__).resolve().parent))

TTS = env_str("TTS_CMD", "/opt/hatch/bin/tts")
FIRST_CHUNK_S = 0.15
CHUNK_S = 0.3
RATE_OUT = 24000  # native TTS rate; runner resamples per codec
BYTES_PER_S_OUT = RATE_OUT * 2  # s16 mono


def chunk_topic(session):
    from mqtt_relay import topic
    return topic(session, "down-chunk")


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
class StaleReplyAborted(Exception):
    """Newer turn arrived / partial-only: no (further) audio sent."""


class StreamReplySender:
    """Publish down-chunk messages from a PCM24 byte iterator.

    publish_fn(topic, payload_dict) is injected (MQTT in prod, mock
    in tests). Returns (pcm8k_bytes, stats dict)."""

    def __init__(self, session, turn, publish_fn,
                 first_chunk_s=FIRST_CHUNK_S, chunk_s=CHUNK_S,
                 end_call=False, before_publish=None, interim=False,
                 on_first_chunk=None):
        self.session = session
        self.turn = turn
        self.publish_fn = publish_fn
        # on_first_chunk(ready_s, wait_ms) fires the instant chunk 0
        # is actually published (not after the whole stream ends --
        # the old post-run log made chunk 0 look ~3.9s late live).
        self.on_first_chunk = on_first_chunk
        self.end_call = end_call
        # before_publish(seq) -> False aborts before that chunk
        # (stale-reply guard re-check); raising also aborts.
        self.before_publish = before_publish
        self.interim = interim  # live calm-wait line, not the reply
        self.first_chunk_bytes = int(first_chunk_s * BYTES_PER_S_OUT)
        self.chunk_bytes = int(chunk_s * BYTES_PER_S_OUT)

    def run(self, pcm24_iter):
        started = time.monotonic()
        parser = WavStreamParser()
        carry = b""          # <2 leftover PCM24 bytes
        pending = bytearray()  # PCM24 not yet published
        full = bytearray()     # whole reply PCM24 (for WAV fallback)
        seq = 0
        first_chunk_at = None
        first_chunk_ready_at = None

        def publish(block, final):
            nonlocal seq, first_chunk_at, first_chunk_ready_at
            if seq == 0:
                first_chunk_ready_at = time.monotonic() - started
            if self.before_publish is not None and \
                    self.before_publish(seq) is False:
                raise StaleReplyAborted(
                    f"aborted before chunk {seq}")
            payload = {
                "turn": self.turn, "seq": seq, "final": final,
                "rate": RATE_OUT,
                "pcm_b64": base64.b64encode(block).decode(),
                "sent_ts": time.time()}
            if self.end_call:
                payload["end_call"] = True
            if self.interim:
                payload["interim"] = True
            self.publish_fn(chunk_topic(self.session), payload)
            if first_chunk_at is None:
                first_chunk_at = time.monotonic() - started
                if self.on_first_chunk is not None:
                    try:
                        self.on_first_chunk(
                            first_chunk_ready_at,
                            round((first_chunk_at
                                   - first_chunk_ready_at) * 1000))
                    except Exception:  # noqa: BLE001 - timing only
                        pass
            seq += 1

        for data in pcm24_iter:
            pcm24 = parser.feed(data)
            if not pcm24:
                continue
            pcm24 = carry + pcm24
            usable = len(pcm24) // 2 * 2
            carry = pcm24[usable:]
            pending.extend(pcm24[:usable])
            full.extend(pcm24[:usable])
            threshold = (self.first_chunk_bytes if seq == 0
                         else self.chunk_bytes)
            while len(pending) >= threshold:
                publish(bytes(pending[:threshold]), final=False)
                del pending[:threshold]
                threshold = self.chunk_bytes
        # final chunk (possibly empty) always sent so runner knows
        # the turn is complete and can ignore the WAV fallback.
        publish(bytes(pending), final=True)
        stats = {"chunks": seq, "pcm_bytes": len(full),
                 "audio_s": round(len(full) / BYTES_PER_S_OUT, 2),
                 "first_chunk_at_s": (round(first_chunk_at, 3)
                                      if first_chunk_at else None),
                 "first_chunk_ready_s": (
                     round(first_chunk_ready_at, 3)
                     if first_chunk_ready_at is not None else None),
                 "first_chunk_wait_ms": (
                     round((first_chunk_at - first_chunk_ready_at)
                           * 1000)
                     if first_chunk_at is not None
                     and first_chunk_ready_at is not None else None),
                 "total_s": round(time.monotonic() - started, 3),
                 "sample_rate_in": parser.sample_rate}
        return bytes(full), stats


def tts_stream_iter(text, language):
    proc = subprocess.Popen(
        [TTS, "--text", text, "--language", language,
         "--format", "wav", "--stream"],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    # Drain stderr concurrently: an undrained PIPE can fill and
    # stall the TTS process mid-stream (chunk 0 waits on it).
    err_chunks = []
    def _drain():
        try:
            err_chunks.append(proc.stderr.read() or b"")
        except Exception:  # noqa: BLE001
            pass
    threading.Thread(target=_drain, daemon=True).start()
    while True:
        data = os.read(proc.stdout.fileno(), 65536)
        if not data:
            break
        yield data
    rc = proc.wait()
    if rc != 0:
        raise RuntimeError(
            f"tts stream failed rc={rc}: "
            f"{b''.join(err_chunks).decode(errors='replace')[:300]}")


def write_wav24k(path, pcm24):
    """Fallback WAV at native 24kHz; runner converts per codec."""
    with wave.open(str(path), "wb") as w:
        w.setnchannels(1)
        w.setsampwidth(2)
        w.setframerate(RATE_OUT)
        w.writeframes(pcm24)


write_wav8k = write_wav24k  # back-compat alias (rate is in header)


def send_streaming_reply(session, turn, text, language="en",
                         wav_out=None, use_github=False,
                         use_mqtt=True, end_call=False,
                         allow_stale=False, mqtt_conn=None,
                         try_warm=True, interim=False):
    """Full agent-side send. Returns stats dict. The name is
    phoneticised for TTS here (Hi-ten / हितेन) so no caller can
    forget; chat text elsewhere keeps the normal spelling.

    Stale/partial guard (watcher_contract.stale_check) runs before
    TTS and again before chunk 0 / every chunk: a newer turn
    arriving while drafting aborts with stats["stale_aborted"]
    and no audio sent for the old turn."""
    from watcher_contract import (agent_timing,
                                  ensure_key_cache_perms, stale_check)
    ensure_key_cache_perms()
    send_started = time.monotonic()

    def _guard(seq=None):
        if allow_stale:
            return True
        blocked, reason, newer = stale_check(session, turn)
        if blocked:
            agent_timing("stale_reply_aborted", session, turn,
                         newer_turn=newer or 0,
                         chunk_seq=seq if seq is not None else -1)
            print(f"STALE_REPLY_ABORTED turn={turn}: {reason}; "
                  "no audio sent, answer the newer turn",
                  file=sys.stderr)
            return False
        return True

    if not _guard():
        return {"stale_aborted": True, "chunks": 0, "turn": turn}
    # reply_send_start BEFORE warm delegation so the caller's log
    # always has the start line (the daemon logs its own copy to
    # .warm-sender.log).
    agent_timing("reply_send_start", session, turn,
                 end_call=int(end_call), chars=len(text or ""),
                 warm_attempt=int(bool(use_mqtt and mqtt_conn is None
                                       and try_warm)))
    # Warm sender: a long-lived local daemon holding an MQTT
    # connection (cold connect measured 532-1018ms, live 2123ms;
    # critical-path wait after TTS overlap 3-404ms, 2026-12-28).
    # Used only when its socket answers AND it is not busy; any
    # pre-send failure (incl. busy) falls back to the direct
    # parallel-connect path below -- chunk 0 never queues behind
    # a previous reply or its GitHub fallback. Never used
    # recursively by the daemon itself (mqtt_conn/try_warm False).
    if use_mqtt and mqtt_conn is None and try_warm:
        warm = _try_warm_sender(session, turn, text, language,
                                wav_out, use_github, end_call,
                                allow_stale, interim=interim)
        if warm is not None:
            # Accurate values, late line: the daemon's own
            # first_chunk_published fired at publish time in
            # .warm-sender.log; this copy keeps caller logs whole.
            agent_timing(
                "first_chunk_published", session, turn,
                first_chunk_ready_s=warm.get(
                    "first_chunk_ready_s") or -1,
                first_chunk_at_s=warm.get("first_chunk_at_s") or -1,
                first_chunk_wait_ms=warm.get(
                    "first_chunk_wait_ms") or -1,
                warm_sender=1)
            return warm
        # Auto-ensure: (re)start the daemon for the NEXT reply
        # while this one goes direct -- a dead/absent daemon must
        # not make every reply pay a cold connect.
        ensure_warm_sender()
    if use_mqtt:
        # Preload the MQTT key BEFORE TTS: first load in a process
        # can fetch from GitHub, and that must never sit between
        # chunk 0 ready and chunk 0 published.
        try:
            import mqtt_crypto
            mqtt_crypto.load_key_agent()
        except Exception:  # noqa: BLE001 - publish path retries
            pass
    from goodbye import phoneticize_for_tts
    text = phoneticize_for_tts(text, language)
    mqtt = mqtt_conn
    mqtt_ready = threading.Event()
    mqtt_error = []
    mqtt_timing = {}
    if mqtt_conn is not None:
        mqtt_ready.set()
        mqtt_timing["mqtt_connect_ms"] = 0
        mqtt_timing["warm_sender"] = 1
    if use_mqtt and mqtt_conn is None:
        # Connect in parallel with TTS synthesis: cold connect
        # measured 551-880ms from the VM (2026-12-28 probe);
        # chunk 1 is ready ~0.7-1.1s into the stream, so serial
        # connect would waste most of that. first_chunk_wait_ms in
        # stats is the connect time left on the critical path.
        def _connect():
            nonlocal mqtt
            connect_started = time.monotonic()
            try:
                from mqtt_relay import MqttRelay, unique_client_id
                mqtt = MqttRelay(client_id=unique_client_id("muse-agent", session),
                                 clean_session=False).connect()
                mqtt_timing["mqtt_connect_ms"] = round(
                    (time.monotonic() - connect_started) * 1000)
                mqtt_timing["mqtt_ready_at_s"] = round(
                    time.monotonic() - send_started, 3)
                agent_timing("mqtt_connect", session, turn,
                             connect_ms=mqtt_timing["mqtt_connect_ms"])
            except Exception as exc:  # noqa: BLE001
                mqtt_error.append(exc)
            finally:
                mqtt_ready.set()
        threading.Thread(target=_connect, daemon=True).start()

        # QoS1, not retained, don't wait for PUBACK per chunk (acks
        # are handled by the reader thread; waiting would serialize
        # on broker RTT ~60-160ms per chunk).
        def publish_fn(name, payload):
            # Bounded wait: a hung connect must surface as an error
            # instead of silently eating the whole reply pause.
            # Warm sender is the normal path; this is only the
            # cold fallback.
            if not mqtt_ready.wait(timeout=8):
                raise TimeoutError("mqtt connect >8s")
            if mqtt_error:
                raise mqtt_error[0]
            import mqtt_crypto
            key = mqtt_crypto.load_key_agent()
            mqtt.publish_json(name, mqtt_crypto.wrap(payload, key=key),
                              retain=False, qos=1)
    elif use_mqtt:
        def publish_fn(name, payload):
            import mqtt_crypto
            key = mqtt_crypto.load_key_agent()
            mqtt.publish_json(name, mqtt_crypto.wrap(payload, key=key),
                              retain=False, qos=1)
    else:
        def publish_fn(name, payload):
            print(f"[no-mqtt] {name} seq={payload['seq']} "
                  f"final={payload['final']} "
                  f"bytes={len(payload['pcm_b64'])}", file=sys.stderr)
    def _on_first_chunk(ready_s, wait_ms):
        # Emitted at actual chunk-0 publish, inside sender.run --
        # NOT after it (old code logged post-run, ~3.9s after
        # reply_send_start, hiding the true publish time).
        agent_timing("first_chunk_published", session, turn,
                     first_chunk_ready_s=round(ready_s, 3)
                     if ready_s is not None else -1,
                     first_chunk_wait_ms=wait_ms,
                     mqtt_connect_ms=mqtt_timing.get(
                         "mqtt_connect_ms") or -1,
                     warm_sender=mqtt_timing.get("warm_sender", 0))
    sender = StreamReplySender(session, turn, publish_fn,
                               end_call=end_call,
                               before_publish=_guard, interim=interim,
                               on_first_chunk=_on_first_chunk)
    agent_timing("tts_start", session, turn)
    try:
        pcm24, stats = sender.run(tts_stream_iter(text, language))
    except StaleReplyAborted:
        if mqtt is not None and mqtt_conn is None:
            mqtt.close()
        return {"stale_aborted": True, "chunks": 0, "turn": turn,
                **mqtt_timing}
    stats.update(mqtt_timing)
    if stats.get("first_chunk_wait_ms") is not None:
        # Connect time actually on the critical path, and how much
        # of the cold connect the parallel TTS overlap absorbed.
        stats["connect_critical_path_ms"] = \
            stats["first_chunk_wait_ms"]
        if mqtt_timing.get("mqtt_connect_ms") is not None:
            stats["connect_overlap_saved_ms"] = max(
                0, mqtt_timing["mqtt_connect_ms"]
                - stats["first_chunk_wait_ms"])
    # first_chunk_published already emitted at publish time by
    # _on_first_chunk above; do not re-emit here (post-run line
    # was the misleading ~3.9s timestamp).
    if wav_out:
        write_wav24k(wav_out, pcm24)
    if use_github and wav_out:
        # Parallel fallback: full WAV via MQTT down + GitHub commit.
        # Runs after streaming (WAV only exists complete now); the
        # runner ignores it if chunks already played for this turn.
        # send_reply re-runs the stale guard before committing.
        def _fallback():
            from watch_turn import send_reply
            send_reply(session, turn, wav_out, use_github=True,
                       end_call=end_call, allow_stale=allow_stale)
        thread = threading.Thread(target=_fallback, daemon=True)
        thread.start()
        if mqtt_conn is not None:
            # Warm-daemon path: NEVER join. The daemon is
            # long-lived so the thread completes, and joining here
            # made the NEXT reply's chunk 0 queue behind this
            # reply's GitHub commit (send_reply joins GitHub up to
            # 65s itself). Chunk 0 must never wait on GitHub.
            stats["github_fallback"] = "background"
        else:
            # Direct CLI path: join, or process exit kills the
            # daemon thread and the fallback commit never lands.
            # Watcher for the next turn starts BEFORE sending
            # (CALLME), so this join delays no transcript capture;
            # chunk 0 already published long before this point.
            thread.join(timeout=30)
            stats["github_fallback"] = "done" \
                if not thread.is_alive() else "timeout"
    if mqtt is not None and mqtt_conn is None:
        # brief drain so last chunk leaves before process exit
        time.sleep(0.3)
        mqtt.close()
    agent_timing("reply_send_done", session, turn,
                 total_ms=round(
                     (time.monotonic() - send_started) * 1000),
                 chunks=stats.get("chunks", 0))
    return stats


# ----------------------------------------------------------- warm sender
WARM_SOCKET = Path(__file__).resolve().parent / ".warm-sender.sock"
WARM_LOG = Path(__file__).resolve().parent / ".warm-sender.log"


def _warm_socket_alive():
    """True if a daemon actually accepts on WARM_SOCKET. A stale
    socket file (daemon died) must not block respawn forever --
    the old exists() check did exactly that."""
    import socket as _socket
    if not WARM_SOCKET.exists():
        return False
    try:
        with _socket.socket(_socket.AF_UNIX,
                            _socket.SOCK_STREAM) as sock:
            sock.settimeout(0.2)
            sock.connect(str(WARM_SOCKET))
        return True  # probe: daemon reads EOF, no request made
    except OSError:
        return False


def ensure_warm_sender(idle_seconds=3600):
    """Start the warm-sender daemon if absent/dead (detached, log
    to .warm-sender.log so its AGENT_TIMING lines survive -- they
    used to go to DEVNULL). Called at watcher start (while the
    phone rings), before every streaming send, and after any
    warm-delegation failure, so chunk 0 never pays a cold MQTT
    connect (live: 2123ms) just because nobody started it.
    Returns True if a spawn was attempted."""
    if os.environ.get("WARM_SENDER") == "0":
        return False
    if _warm_socket_alive():
        return False
    try:
        WARM_SOCKET.unlink(missing_ok=True)
    except OSError:
        pass
    try:
        log = open(WARM_LOG, "ab")
        subprocess.Popen(
            [sys.executable, str(Path(__file__).resolve()),
             "--warm-sender", "--warm-idle-seconds",
             str(idle_seconds)],
            stdout=log, stderr=log, start_new_session=True,
            cwd=str(Path(__file__).resolve().parent))
        return True
    except Exception:  # noqa: BLE001 - direct path still works
        return False


def _try_warm_sender(session, turn, text, language, wav_out,
                     use_github, end_call, allow_stale, interim=False):
    """Delegate to the warm-sender daemon if its socket answers.
    Returns stats dict, or None to fall back to direct send. Only
    pre-send failures fall back; once the daemon accepts, its
    result (incl. stale_aborted) is authoritative -- resending
    directly could duplicate audio. A BUSY daemon replies
    immediately ({"busy": 1}) so the caller goes direct instead
    of queueing chunk 0 behind the previous reply (old behaviour:
    silent wait up to 60s in the accept backlog)."""
    import socket as _socket
    if os.environ.get("WARM_SENDER") == "0" or \
            not WARM_SOCKET.exists():
        return None
    request = {"session": session, "turn": turn, "text": text,
               "language": language, "wav_out": wav_out,
               "use_github": use_github, "end_call": end_call,
               "allow_stale": allow_stale, "interim": interim}
    try:
        with _socket.socket(_socket.AF_UNIX,
                            _socket.SOCK_STREAM) as sock:
            sock.settimeout(0.25)
            sock.connect(str(WARM_SOCKET))
            sock.settimeout(60)
            sock.sendall((json.dumps(request) + "\n").encode())
            buf = b""
            while b"\n" not in buf:
                chunk = sock.recv(65536)
                if not chunk:
                    return None
                buf += chunk
        stats = json.loads(buf.split(b"\n")[0])
        if isinstance(stats, dict) and stats.get("busy"):
            return None  # daemon busy: direct send, no queueing
        if isinstance(stats, dict) and "chunks" in stats:
            stats["warm_sender"] = 1
            return stats
    except Exception:  # noqa: BLE001 - fall back to direct send
        return None
    return None


def run_warm_sender(idle_seconds=1800):
    """Long-lived sender daemon: holds ONE MQTT connection warm so
    reply chunk 0 never waits on a cold connect (measured critical
    path 3-404ms without it). Unix socket 0600 beside this file;
    local processes only. One send at a time -- a second request
    gets an instant busy reply and its caller sends direct, so
    chunk 0 never queues behind a previous reply/GitHub fallback.
    Reconnects MQTT if it dropped; exits after idle_seconds with
    no request. Sends fall back to direct parallel-connect when
    it is absent."""
    import socket as _socket
    from watcher_contract import agent_timing, ensure_key_cache_perms
    ensure_key_cache_perms()
    if _warm_socket_alive():
        return 0  # another daemon owns the socket; do not steal
    try:
        WARM_SOCKET.unlink(missing_ok=True)
    except OSError:
        pass
    server = _socket.socket(_socket.AF_UNIX, _socket.SOCK_STREAM)
    server.bind(str(WARM_SOCKET))
    os.chmod(WARM_SOCKET, 0o600)
    server.listen(8)
    server.settimeout(5)
    state = {"mqtt": None, "last_request": time.time()}
    send_lock = threading.Lock()
    agent_timing("warm_sender_start", None, None)
    # Preload key + pre-connect at startup so even the first reply
    # is warm; failure here is not fatal (retry on first request).
    try:
        import mqtt_crypto
        mqtt_crypto.load_key_agent()
    except Exception:  # noqa: BLE001
        pass
    try:
        from mqtt_relay import MqttRelay, unique_client_id
        started = time.monotonic()
        state["mqtt"] = MqttRelay(
            client_id=unique_client_id("muse-agent-warm"),
            clean_session=True).connect()
        agent_timing("mqtt_connect", None, None,
                     connect_ms=round(
                         (time.monotonic() - started) * 1000),
                     warm_sender=1)
    except Exception:  # noqa: BLE001
        state["mqtt"] = None

    def _handle(conn):
        with conn:
            conn.settimeout(60)
            buf = b""
            try:
                while b"\n" not in buf:
                    chunk = conn.recv(65536)
                    if not chunk:
                        return  # probe / empty: no request
                    buf += chunk
            except OSError:
                return
            if not send_lock.acquire(blocking=False):
                try:
                    conn.sendall(b'{"busy": 1}\n')
                except OSError:
                    pass
                return
            try:
                state["last_request"] = time.time()
                try:
                    req = json.loads(buf.split(b"\n")[0])
                    mqtt = state["mqtt"]
                    if mqtt is None or not mqtt.connected.is_set():
                        from mqtt_relay import (MqttRelay,
                                                unique_client_id)
                        if mqtt is not None:
                            mqtt.close()
                        started = time.monotonic()
                        mqtt = MqttRelay(
                            client_id=unique_client_id(
                                "muse-agent-warm"),
                            clean_session=True).connect()
                        state["mqtt"] = mqtt
                        agent_timing(
                            "mqtt_connect", req.get("session"),
                            req.get("turn"),
                            connect_ms=round(
                                (time.monotonic() - started) * 1000),
                            warm_sender=1)
                    stats = send_streaming_reply(
                        req["session"], req["turn"], req["text"],
                        req.get("language", "en"),
                        wav_out=req.get("wav_out"),
                        use_github=req.get("use_github", False),
                        end_call=req.get("end_call", False),
                        allow_stale=req.get("allow_stale", False),
                        mqtt_conn=mqtt, try_warm=False,
                        interim=req.get("interim", False))
                except Exception as exc:  # noqa: BLE001
                    stats = {"chunks": 0,
                             "error": type(exc).__name__}
                    state["mqtt"] = None  # reconnect next request
                try:
                    conn.sendall(
                        (json.dumps(stats) + "\n").encode())
                except OSError:
                    pass
            finally:
                send_lock.release()

    import signal
    def _stop(signum, frame):
        raise KeyboardInterrupt
    signal.signal(signal.SIGTERM, _stop)
    try:
        while time.time() - state["last_request"] < idle_seconds:
            try:
                conn, _ = server.accept()
            except _socket.timeout:
                continue
            threading.Thread(target=_handle, args=(conn,),
                             daemon=True).start()
    except KeyboardInterrupt:
        pass
    finally:
        if state["mqtt"] is not None:
            state["mqtt"].close()
        server.close()
        try:
            WARM_SOCKET.unlink()
        except OSError:
            pass
    return 0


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
        self.interim_played = False
        self.interim_done_ts = None  # final interim chunk fed at
        self.interim_first_ts = None
        self.interim_bytes = 0
        self.interim_rate = RATE_OUT
        self._interim_active = False
        self.rate = RATE_OUT     # PCM rate of current turn's chunks

    def expect_turn(self, turn):
        if self.turn != turn:
            self.turn = turn
            self.next_seq = 0
            self.buffered = {}
            self.final_seq = None
            self.played_any = False
            self.complete = False
            self.interim_played = False
            self.interim_done_ts = None
            self.interim_first_ts = None
            self.interim_bytes = 0
            self._interim_active = False

    def feed(self, payload):
        turn = payload.get("turn")
        if not isinstance(turn, int) or not 0 <= turn <= 10000:
            return []
        if self.turn is None or turn > self.turn:
            self.expect_turn(turn)
        elif turn < self.turn:
            return []  # stale
        interim = bool(payload.get("interim"))
        if interim and not self._interim_active:
            # Live calm-wait line (2026-12-28): plays, but is
            # NOT the reply. Separate seq space; real reply follows.
            self._interim_active = True
            self.next_seq = 0
            self.buffered = {}
            self.final_seq = None
        elif not interim and self._interim_active:
            self._interim_active = False
            self.next_seq = 0
            self.buffered = {}
            self.final_seq = None
        seq = payload.get("seq", 0)
        if not isinstance(seq, int) or seq < 0 or seq > 10000:
            return []
        if seq < self.next_seq or seq in self.buffered:
            return []  # duplicate
        rate = payload.get("rate", RATE_OUT)
        if rate not in (8000, 16000, 24000, 48000):
            return []
        self.rate = rate
        try:
            if len(payload.get("pcm_b64", "")) > 200_000:
                return []
            pcm = base64.b64decode(payload.get("pcm_b64", ""),
                                   validate=True)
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
                if interim:
                    self.interim_played = True
                else:
                    self.played_any = True
            if self.final_seq is not None \
                    and self.next_seq == self.final_seq:
                if interim:
                    # Calm-wait line fully received: serve() starts
                    # hold music promptly after it (2026-12-28 live
                    # failure: music never played after interim).
                    self.interim_done_ts = time.time()
                else:
                    self.complete = True
            self.next_seq += 1
        return out

    def interim_music_due_ts(self):
        """When hold music may start after the calm-wait line:
        after the line's audio has actually finished playing
        (chunks arrive faster than realtime), +0.2s gap."""
        if self.interim_done_ts is None:
            return None
        due = self.interim_done_ts + 0.4
        if self.interim_first_ts is not None and self.interim_bytes:
            audio_s = self.interim_bytes / (self.interim_rate * 2)
            due = max(due, self.interim_first_ts + audio_s + 0.2)
        return due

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
    parser.add_argument("--session")
    parser.add_argument("--turn", type=int)
    parser.add_argument("--text")
    parser.add_argument("--language", default="en")
    parser.add_argument("--wav-out", default=None)
    parser.add_argument("--github", action="store_true",
                        help="also send full WAV fallback (needs "
                             "--wav-out)")
    parser.add_argument("--no-mqtt", action="store_true",
                        help="dry run: print chunks, publish nothing")
    parser.add_argument("--end-call", action="store_true",
                        help="hang up after this reply plays")
    parser.add_argument("--interim", action="store_true",
                        help="live calm-wait line before hold music; "
                             "does not complete the turn")
    parser.add_argument("--allow-stale", action="store_true",
                        help="send even if a newer turn arrived")
    parser.add_argument("--warm-sender", action="store_true",
                        help="run the long-lived warm MQTT sender "
                             "daemon (unix socket, 0600)")
    parser.add_argument("--warm-idle-seconds", type=int,
                        default=1800)
    args = parser.parse_args()
    if args.warm_sender:
        return run_warm_sender(args.warm_idle_seconds)
    stats = send_streaming_reply(
        args.session, args.turn, args.text, language=args.language,
        wav_out=args.wav_out, use_github=args.github,
        use_mqtt=not args.no_mqtt, end_call=args.end_call,
        allow_stale=args.allow_stale, interim=args.interim)
    print(json.dumps(stats))
    return 3 if stats.get("stale_aborted") else 0


if __name__ == "__main__":
    sys.exit(main())
