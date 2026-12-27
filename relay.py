#!/usr/bin/env python3
"""Relay call: runner handles SIP + STT only. Each utterance transcript is
pushed instantly over MQTT (broker.emqx.io, see mqtt_relay.py) and
committed to the repo in parallel as fallback; Corry (the Muse agent)
reads it, thinks, and sends the reply WAV back over MQTT *and* GitHub
in parallel (watch_turn.py --send-reply does both); the runner plays
whichever arrives first and ignores duplicates.

Reliability rules (learned live 2026-12-27, run 52145484910):
- MQTT subscription must survive idle periods and reconnect/resubscribe
  automatically; retained QoS1 messages cover gaps (best-effort on the
  public broker cluster), GitHub files are the hard fallback.
- Reply wait caps at 30s and aborts instantly on BYE; utterances are
  never processed after the call ended.
- Speech queued while waiting for a reply is combined into ONE next
  turn, so Corry answers everything at once instead of a serial backlog.
- Every stage logs timestamps (TIMING ...) so latency is measurable.
"""
import argparse
import base64
import glob
import io
import json
import os
import random
import sys
import threading
import time
import urllib.request
import uuid
import wave

from converse import Call
from sip_client import (SipClient, load_config, log_sip, parse_sdp,
                        parse_session_expires, record_route_set, uri_of)

# Private-file routing (24/7 public runner, 2026-12-27): when
# PRIVATE_REPO + PRIVATE_TOKEN are set (public muse-calls workflow),
# ALL relay file commits/fetches (transcripts, status, replies,
# current-session) go to the PRIVATE repo with that token. Nothing
# private is ever committed to the public repo. Without them, fall
# back to the current repo + GITHUB_TOKEN (private corry-calls runs).
PRIVATE_REPO = os.environ.get("PRIVATE_REPO", "")
PRIVATE_TOKEN = os.environ.get("PRIVATE_TOKEN", "")
if PRIVATE_REPO and PRIVATE_TOKEN:
    REPO = PRIVATE_REPO
    TOKEN = PRIVATE_TOKEN
else:
    REPO = os.environ.get("GITHUB_REPOSITORY", "hitenpanda/corry-calls")
    TOKEN = os.environ.get("GITHUB_TOKEN", "")
API = f"https://api.github.com/repos/{REPO}/contents"
REPLY_WAIT_SECONDS = 30


def log_timing(stage, turn=None, **fields):
    parts = [f"TIMING {stage}"]
    if turn is not None:
        parts.append(f"turn={turn}")
    parts.append(f"t={time.time():.3f}")
    for key, value in fields.items():
        if isinstance(value, float):
            parts.append(f"{key}={value:.3f}")
        else:
            parts.append(f"{key}={value}")
    print(" ".join(parts), file=sys.stderr, flush=True)


def gh(method, path, body=None):
    req = urllib.request.Request(f"{API}/{path}", method=method)
    req.add_header("Authorization", f"Bearer {TOKEN}")
    req.add_header("Accept", "application/vnd.github+json")
    data = None
    if body is not None:
        data = json.dumps(body).encode()
        req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req, data=data, timeout=30) as resp:
            return resp.status, json.loads(resp.read() or b"{}")
    except urllib.error.HTTPError as e:
        return e.code, {}


def put_file(path, content: bytes, message):
    # Most relay files are new (user-<turn>.txt): PUT directly and only
    # fetch the sha if GitHub says the file already exists. Saves one
    # API round-trip on the latency-critical path.
    body = {"message": message,
            "content": base64.b64encode(content).decode(),
            "branch": "main"}
    status, data = gh("PUT", path, body)
    # Concurrent commits to the same branch (status + current-session
    # + transcript threads) can 409 even for a brand-new file; retry
    # the PUT itself, adding the sha only if the file now exists.
    for _ in range(3):
        if status not in (409, 422):
            break
        time.sleep(1)
        get_status, get_data = gh("GET", path)
        if get_status == 200 and get_data.get("sha"):
            body["sha"] = get_data["sha"]
        status, data = gh("PUT", path, body)
    return status, data


def get_file(path):
    status, data = gh("GET", path)
    if status != 200:
        return None
    return base64.b64decode(data["content"])


class RelayBus:
    """MQTT push channel to Corry, self-healing; GitHub is fallback.

    A monitor thread keeps the connection up: on drop it reconnects
    and resubscribes (retained reply, if any, is redelivered then).
    Persistent session (clean_session=False, stable client id) lets
    the broker queue QoS1 replies while we are briefly offline.
    """

    def __init__(self, session):
        self.session = session
        self.mqtt = None
        self.replies = {}            # turn -> wav bytes or None (ping)
        self.reply_event = threading.Event()
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._monitor = None
        # Streaming reply chunks (stream_reply.py): first audio ~1s
        # after agent starts TTS instead of ~5s file-mode. WAV on
        # `down` remains the fallback; dedupe by turn in serve().
        try:
            from stream_reply import ChunkReceiver
            self.chunks = ChunkReceiver()
        except Exception:  # noqa: BLE001 - chunk path is optional
            self.chunks = None
        self.chunk_turn_played = None
        self.on_chunk_pcm = None     # fn(pcm_bytes, turn, first)

    def start(self):
        if self._monitor is None:
            self._monitor = threading.Thread(
                target=self._monitor_loop, daemon=True)
            self._monitor.start()

    def _monitor_loop(self):
        from mqtt_relay import MqttRelay, topic
        backoff = 1.0
        while not self._stop.is_set():
            mqtt = None
            try:
                mqtt = MqttRelay(
                    client_id=f"corry-runner-{self.session}",
                    clean_session=False).connect()
                mqtt.subscribe(topic(self.session, "down"), self._on_reply)
                if self.chunks is not None:
                    mqtt.subscribe(topic(self.session, "down-chunk"),
                                   self._on_chunk)
                with self._lock:
                    self.mqtt = mqtt
                print("MQTT relay connected (subscribed down)",
                      file=sys.stderr, flush=True)
                log_timing("mqtt_connected")
                backoff = 1.0
                while not self._stop.is_set() and mqtt.connected.is_set():
                    self._stop.wait(0.5)
                if not self._stop.is_set():
                    print("MQTT relay dropped; reconnecting",
                          file=sys.stderr, flush=True)
            except Exception as exc:  # noqa: BLE001 - GitHub fallback
                print(f"MQTT relay unavailable: {exc}",
                      file=sys.stderr, flush=True)
            finally:
                with self._lock:
                    if self.mqtt is mqtt:
                        self.mqtt = None
                if mqtt is not None:
                    mqtt.close()
            if not self._stop.is_set():
                self._stop.wait(backoff)
                backoff = min(backoff * 2, 10.0)

    def _on_reply(self, payload, retained=False):
        try:
            if not payload:
                return  # retained-clear marker
            data = json.loads(payload)
            turn = data["turn"]
            wav = base64.b64decode(data["wav_b64"]) \
                if data.get("wav_b64") else None
            with self._lock:
                existing = self.replies.get(turn, "absent")
                if existing not in ("absent", None) and wav is None:
                    return  # ping must never overwrite a real WAV
                if existing not in ("absent", None) and wav is not None:
                    return  # duplicate delivery; first wins
                self.replies[turn] = wav
            log_timing("reply_received_mqtt", turn=turn,
                       retained=int(retained),
                       sent_to_received_s=(
                           time.time() - data["sent_ts"]
                           if data.get("sent_ts") else -1))
            self.reply_event.set()
        except Exception as exc:  # noqa: BLE001
            print(f"MQTT reply parse failed: {exc}", file=sys.stderr)

    def _on_chunk(self, payload, retained=False):
        try:
            data = json.loads(payload)
        except Exception:  # noqa: BLE001
            return
        blocks = self.chunks.feed(data)
        for block in blocks:
            first = self.chunk_turn_played != data["turn"]
            self.chunk_turn_played = data["turn"]
            if self.on_chunk_pcm is not None:
                self.on_chunk_pcm(block, data["turn"], first)
        if blocks or self.chunks.complete:
            log_timing("reply_chunk", turn=data.get("turn"),
                       seq=data.get("seq"),
                       complete=int(self.chunks.complete))
            self.reply_event.set()

    def publish_transcript(self, payload):
        """Retained QoS1 publish, twice (cluster retained is flaky;
        duplicates are ignored by turn check on the agent side)."""
        def _post():
            from mqtt_relay import topic
            for attempt in range(6):
                try:
                    with self._lock:
                        mqtt = self.mqtt
                    if mqtt is None or not mqtt.connected.is_set():
                        raise OSError("MQTT not connected")
                    mqtt.publish_json(topic(self.session, "up"), payload,
                                      retain=True, wait_ack=True)
                    log_timing("transcript_published",
                               turn=payload.get("turn"))
                    # Second copy 1.5s later covers a watcher that was
                    # mid-reconnect for the first.
                    time.sleep(1.5)
                    with self._lock:
                        mqtt = self.mqtt
                    if mqtt is not None and mqtt.connected.is_set():
                        mqtt.publish_json(topic(self.session, "up"),
                                          payload, retain=True)
                    return
                except Exception as exc:  # noqa: BLE001
                    print(f"MQTT publish failed ({attempt}): {exc}",
                          file=sys.stderr, flush=True)
                    time.sleep(1.0)
        threading.Thread(target=_post, daemon=True).start()

    def publish_status(self, status):
        def _post():
            from mqtt_relay import topic
            for _ in range(4):
                try:
                    with self._lock:
                        mqtt = self.mqtt
                    if mqtt is None or not mqtt.connected.is_set():
                        raise OSError("MQTT not connected")
                    mqtt.publish_json(
                        topic(self.session, "up"),
                        {"type": "status", "status": status,
                         "sent_ts": time.time()},
                        retain=True, wait_ack=True)
                    return
                except Exception:  # noqa: BLE001
                    time.sleep(1.0)
        threading.Thread(target=_post, daemon=True).start()

    def take_reply(self, turn):
        """(found, wav_bytes_or_None_for_ping); prunes stale turns."""
        with self._lock:
            for stale in [t for t in self.replies if t < turn]:
                del self.replies[stale]
            if turn in self.replies:
                return True, self.replies.pop(turn)
        return False, None

    def close(self):
        self._stop.set()
        with self._lock:
            mqtt, self.mqtt = self.mqtt, None
        if mqtt is not None:
            try:
                from mqtt_relay import topic
                # Clear retained state: no stale transcripts/replies
                # lingering on a public broker after the call.
                mqtt.clear_retained(topic(self.session, "up"))
                mqtt.clear_retained(topic(self.session, "down"))
                time.sleep(0.3)
            except Exception:  # noqa: BLE001
                pass
            mqtt.close()


def wav_to_pcm8k(data: bytes) -> bytes:
    """Decode a WAV to 8kHz mono s16 PCM, converting if needed.
    Raises ValueError on undecodable input (never play garbage)."""
    with wave.open(io.BytesIO(data), "rb") as wav:
        channels, width, rate = (wav.getnchannels(), wav.getsampwidth(),
                                 wav.getframerate())
        frames = wav.readframes(wav.getnframes())
    if width != 2:
        raise ValueError(f"unsupported sample width {width}")
    import array
    samples = array.array("h")
    samples.frombytes(frames[:len(frames) // 2 * 2])
    if channels == 2:
        samples = array.array(
            "h", [(samples[i] + samples[i + 1]) // 2
                  for i in range(0, len(samples) - 1, 2)])
    elif channels != 1:
        raise ValueError(f"unsupported channels {channels}")
    if rate != 8000:
        ratio = rate / 8000.0
        samples = array.array(
            "h", [samples[min(int(i * ratio), len(samples) - 1)]
                  for i in range(int(len(samples) / ratio))])
    return samples.tobytes()


def dial_out(client, cfg, session):
    """INVITE Hiten; return (connected Call or None, SIP status or
    None on timeout). 486 Busy (he is already in a call) must be
    distinguishable from 603 Decline / no-answer so the caller can
    retry busy instead of reporting a generic failure."""
    target = cfg["target"]
    if not target.startswith("sip:"):
        target = f"sip:{target}" if "@" in target else \
            f"sip:{target}@{client.domain}"
    call = Call(client, "0.0.0.0", 9, "PCMU")
    media_ip, media_port = call.media_address()
    sdp = "\r\n".join([
        "v=0",
        f"o={client.username} {int(time.time())} {int(time.time())} IN IP4 {media_ip}",
        "s=Corry call", f"c=IN IP4 {media_ip}", "t=0 0",
        f"m=audio {media_port} RTP/AVP 0 8 101",
        "a=rtpmap:0 PCMU/8000", "a=rtpmap:8 PCMA/8000",
        "a=rtpmap:101 telephone-event/8000",
        "a=fmtp:101 0-16", "a=ptime:20", "a=sendrecv", ""])
    timer_headers = {"Supported": "timer",
                     "Session-Expires": "180;refresher=uac", "Min-SE": "90"}
    cseq = client.request("INVITE", target, timer_headers, body=sdp,
                          to_uri=target)
    branch = client.last_branch
    deadline = time.time() + 90
    while time.time() < deadline:
        msg = client.receive(timeout=max(1, deadline - time.time()))
        if msg is None:
            break
        log_sip(msg)
        if msg.status in (401, 407):
            header = ("Proxy-Authenticate" if msg.status == 407
                      else "WWW-Authenticate")
            challenge = msg.header(header)
            client.request("ACK", target, to_uri=target,
                           to_tag=client._tag_of(msg.header("to")),
                           cseq=cseq, branch=branch)
            cseq = client.request(
                "INVITE", target, timer_headers, body=sdp, to_uri=target,
                auth=client._auth_for(challenge, "INVITE", target),
                auth_header=("Proxy-Authorization" if msg.status == 407
                             else "Authorization"))
            branch = client.last_branch
            continue
        if msg.status and 100 <= msg.status < 200:
            continue
        if msg.status == 200:
            to_tag = client._tag_of(msg.header("to"))
            remote_ip, remote_port, payloads = parse_sdp(msg.body)
            call.remote = (remote_ip, remote_port)
            if 0 not in payloads and 8 in payloads:
                call.codec = "PCMA"
                call.payload_type = 8
            seconds, refresher = parse_session_expires(
                msg.header("session-expires"))
            call.set_dialog(target, to_tag, sdp,
                            session_expires=seconds or 180,
                            refresher=refresher, we_are_uac=True,
                            remote_contact=uri_of(msg.header("contact")),
                            route_set=list(reversed(
                                record_route_set(msg))),
                            local_tag=client.from_tag)
            # ACK 2xx: to Contact URI, Route reversed, CSeq = INVITE's.
            # (Was: ACK to AOR with fresh CSeq -> 482 Loop Detected ->
            # peer BYE at Timer H, 32s after answer.)
            call.dialog_request("ACK", cseq=cseq)
            call.start_recorder()
            call._bye = True
            return call, 200
        if msg.status and msg.status >= 300:
            client.request("ACK", target, to_uri=target,
                           to_tag=client._tag_of(msg.header("to")),
                           cseq=cseq, branch=branch)
            print(f"INVITE -> {msg.status} {msg.reason}", file=sys.stderr)
            return None, msg.status
    return None, None




def collect_combined(call, first, deadline, grace_seconds=6.0):
    """Combine first utterance with everything already queued, plus a
    short grace window if Hiten is mid-sentence again (VAD active).
    One combined turn = one reply to everything he said."""
    items = [first]
    grace_deadline = time.time() + grace_seconds
    while time.time() < deadline:
        queued = call.drain_utterances_meta()
        if queued:
            items.extend(queued)
            grace_deadline = time.time() + grace_seconds
            continue
        if call.vad_speaking.is_set() and time.time() < grace_deadline \
                and not call.ended.is_set():
            time.sleep(0.05)
            continue
        break
    return items


def serve(call, bus, session, deadline, transcribe, play_pcm,
          play_filler, put_file_fn=put_file, get_file_fn=get_file,
          reply_wait=REPLY_WAIT_SECONDS, transcribe_items=None,
          flush_playback=None, queue_pcm=None):
    """Turn loop, factored out of main() for simulation testing.

    transcribe(pcm_bytes) -> (text, language)
    transcribe_items(items) -> (text, language): segment-parallel
        STT join (segments transcribed while he was still speaking);
        falls back to transcribe(joined pcm) when None.
    play_pcm(pcm_bytes) / play_filler() -> play into the call
    Returns number of turns answered-or-attempted.
    """
    turn = 0
    pending_reply_turn = None  # late reply worth playing next loop
    while time.time() < deadline and not call.ended.is_set():
        # A reply that arrived after its wait timed out still gets
        # played before we take the next turn (if call is alive).
        if pending_reply_turn is not None:
            found, wav = bus.take_reply(pending_reply_turn)
            if found and wav:
                try:
                    log_timing("late_reply_playback",
                               turn=pending_reply_turn)
                    play_pcm(wav_to_pcm8k(wav))
                except Exception as exc:  # noqa: BLE001
                    print(f"Late reply playback failed: {exc}",
                          file=sys.stderr)
                pending_reply_turn = None
            elif found:
                pending_reply_turn = None
        # Wait for the next utterance in short slices so a late reply
        # arriving meanwhile still gets played promptly.
        first = None
        while time.time() < deadline and not call.ended.is_set():
            first = call.next_utterance_meta(
                None, min(deadline, time.time() + 2))
            if first is not None:
                break
            if pending_reply_turn is not None:
                found, wav = bus.take_reply(pending_reply_turn)
                if found and wav:
                    try:
                        log_timing("late_reply_playback",
                                   turn=pending_reply_turn)
                        play_pcm(wav_to_pcm8k(wav))
                    except Exception as exc:  # noqa: BLE001
                        print(f"Late reply playback failed: {exc}",
                              file=sys.stderr)
                    pending_reply_turn = None
                elif found:
                    pending_reply_turn = None
        if first is None:
            break
        if call.ended.is_set():
            print("Utterance arrived after BYE; not processing",
                  file=sys.stderr)
            break
        items = collect_combined(call, first, deadline)
        if call.ended.is_set():
            print("Call ended while collecting utterances; "
                  "not processing", file=sys.stderr)
            break
        # Filler once per combined turn, while STT runs.
        threading.Thread(target=play_filler, daemon=True).start()
        pcm = (b"\x00" * 4800).join(item[0] for item in items)  # 0.3s gaps
        speech_end = items[-1][2]
        stt_started = time.time()
        if transcribe_items is not None:
            text, language = transcribe_items(items)
        else:
            text, language = transcribe(pcm)
        stt_done = time.time()
        text = text.strip()
        print(f"Hiten ({language}, {len(items)} utterance(s)): {text}",
              file=sys.stderr, flush=True)
        if not text:
            continue
        turn += 1
        payload = {"turn": turn, "text": text, "language": language,
                   "utterances": len(items),
                   "speech_end_ts": speech_end,
                   "stt_done_ts": stt_done,
                   "publish_ts": time.time()}
        log_timing("transcript_ready", turn=turn,
                   utterances=len(items),
                   speech_end_to_stt_done_s=stt_done - speech_end,
                   stt_s=stt_done - stt_started)
        if getattr(bus, "chunks", None) is not None:
            bus.chunks.expect_turn(turn)
        bus.publish_transcript(payload)
        threading.Thread(
            target=put_file_fn,
            args=(f"relay/{session}/user-{turn}.txt",
                  json.dumps(payload, ensure_ascii=False).encode(),
                  f"relay user turn {turn}"),
            daemon=True).start()
        # Wait for Corry's reply: MQTT first, GitHub fallback poll.
        # Cap 30s, abort instantly on BYE — never block 180s again.
        reply_deadline = min(deadline, time.time() + reply_wait)
        played = False
        next_poll = time.time() + 1.5
        chunk_gap_since = None
        while time.time() < reply_deadline and not call.ended.is_set():
            chunks = getattr(bus, "chunks", None)
            if chunks is not None and chunks.complete \
                    and getattr(bus, "chunk_turn_played", None) == turn:
                played = True  # streamed chunks already played
                break
            if chunks is not None and chunks.played_any \
                    and getattr(bus, "chunk_turn_played", None) == turn \
                    and not chunks.complete:
                # Playback started but final chunk has a hole: after
                # 1.5s flush what we have rather than stalling.
                if chunk_gap_since is None:
                    chunk_gap_since = time.time()
                elif time.time() - chunk_gap_since > 1.5 \
                        and queue_pcm is not None:
                    for block in chunks.flush_with_holes():
                        queue_pcm(block)
                    played = True
                    break
            found, wav = bus.take_reply(turn)
            if found and wav:
                if getattr(bus, "chunk_turn_played", None) == turn:
                    played = True  # chunks beat the WAV; ignore dup
                    break
                try:
                    log_timing("reply_playback_start", turn=turn,
                               via="mqtt")
                    if flush_playback is not None:
                        flush_playback()  # cut filler, reply now
                    play_pcm(wav_to_pcm8k(wav))
                    played = True
                except Exception as exc:  # noqa: BLE001
                    print(f"Reply WAV decode failed: {exc}",
                          file=sys.stderr)
                break
            if found or time.time() >= next_poll:
                data = get_file_fn(f"relay/{session}/reply-{turn}.wav")
                if data:
                    if getattr(bus, "chunk_turn_played", None) == turn:
                        played = True
                        break
                    try:
                        log_timing("reply_playback_start", turn=turn,
                                   via="github")
                        if flush_playback is not None:
                            flush_playback()
                        play_pcm(wav_to_pcm8k(data))
                        played = True
                    except Exception as exc:  # noqa: BLE001
                        print(f"GitHub reply WAV decode failed: {exc}",
                              file=sys.stderr)
                    break
                next_poll = time.time() + (0.4 if found else 1.5)
            bus.reply_event.wait(timeout=0.1)
            bus.reply_event.clear()
        if not played:
            if call.ended.is_set():
                print("Reply wait aborted: call ended", file=sys.stderr)
                break
            print(f"No reply within {reply_wait}s for turn {turn}; "
                  "moving on (late reply will still play)",
                  file=sys.stderr, flush=True)
            pending_reply_turn = turn
    return turn



class StatusWriter:
    """Tracked status-file writes, flushed before process exit.

    Previously fire-and-forget daemon threads: on the 486/no-answer
    path the process returned before the PUT landed, leaving
    status.txt stuck at "calling" (2026-12-28 00:09 IST). Terminal
    statuses are written once per session; nothing overwrites them.
    """

    def __init__(self, put_file_fn=put_file):
        self._put = put_file_fn
        self._lock = threading.Lock()
        self._terminal_done = set()
        # Single serialized worker: parallel PUT threads can land
        # out of order and resurrect "calling" over terminal "busy"
        # (caught in simulation, 2026-12-28).
        import queue as queue_mod
        self._queue = queue_mod.Queue()
        self._worker = threading.Thread(target=self._work, daemon=True)
        self._worker.start()

    def _work(self):
        while True:
            item = self._queue.get()
            if item is None:
                self._queue.task_done()
                return
            path, content, message = item
            try:
                self._put(path, content, message)
            except Exception:  # noqa: BLE001 - status is best-effort
                pass
            self._queue.task_done()

    def set(self, session, status, bus=None):
        with self._lock:
            if session in self._terminal_done:
                return
            if status in TERMINAL_STATUSES:
                self._terminal_done.add(session)
            self._queue.put((f"relay/{session}/status.txt",
                             status.encode(), f"relay {status}"))
        if bus is not None:
            bus.publish_status(status)

    def flush(self, timeout=15):
        done = threading.Event()
        def _join():
            self._queue.join()
            done.set()
        threading.Thread(target=_join, daemon=True).start()
        done.wait(timeout=timeout)


TERMINAL_STATUSES = {"ended", "busy", "declined", "failed", "no-answer"}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", required=True)
    parser.add_argument("mode", choices=["listen", "call"])
    parser.add_argument("--session", required=True)
    parser.add_argument("--greeting-wav", default="greeting-inbound.wav")
    parser.add_argument("--wait-seconds", type=int, default=900)
    parser.add_argument("--max-seconds", type=int, default=900)
    args = parser.parse_args()
    base_session = args.session

    # STT model loads in parallel with SIP setup so the phone
    # rings/answers without waiting on model load. Model size is
    # env-tunable: "small" measured 4.1-4.4s/turn on the runner,
    # which alone breaks the 5s reply bar; default "base".
    stt_holder = {}
    stt_model_name = os.environ.get("STT_MODEL", "base")

    def load_stt():
        from faster_whisper import WhisperModel
        started = time.time()
        stt_holder["model"] = WhisperModel(
            stt_model_name, device="cpu", compute_type="int8",
            cpu_threads=os.cpu_count() or 4)
        # Warm up: first real decode must not pay lazy-init.
        try:
            import numpy as np
            list(stt_holder["model"].transcribe(
                np.zeros(16000, dtype=np.float32), beam_size=1)[0])
        except Exception:  # noqa: BLE001
            pass
        log_timing("stt_model_loaded", load_s=time.time() - started,
                   model=stt_model_name)
    stt_thread = threading.Thread(target=load_stt, daemon=True)
    stt_thread.start()

    cfg = load_config(args.config)
    client = SipClient(cfg).connect()
    msg = client.register()
    print(f"REGISTER -> {msg.status if msg else 'timeout'}",
          file=sys.stderr)

    status_writer = StatusWriter()
    set_status = status_writer.set
    flush_status = status_writer.flush

    def transcribe(pcm):
        import numpy as np
        stt_thread.join()  # model loads in parallel; ready by now
        audio = np.frombuffer(pcm, dtype=np.int16).astype(np.float32) \
            / 32768.0
        # 8k -> 16k linear interpolation (was nearest-neighbour index
        # duplication, which adds aliasing buzz for STT).
        audio = np.interp(
            np.linspace(0, len(audio) - 1, len(audio) * 2),
            np.arange(len(audio)), audio).astype(np.float32)
        # language hint halves decode time vs auto-detect (bench
        # 2026-12-28: base 5.19s auto -> 2.52s lang=hi on VM;
        # vad_filter made it far worse, never enable). Hiten speaks
        # mostly Hinglish/Hindi; English still transcribes readably.
        segments, info = stt_holder["model"].transcribe(
            audio, beam_size=1, condition_on_previous_text=False,
            language=os.environ.get("STT_LANGUAGE", "hi"),
            without_timestamps=True)
        return " ".join(s.text.strip() for s in segments), info.language

    # Segment-parallel STT: each VAD segment transcribes in a worker
    # while Hiten keeps speaking; the turn joins segment results, so
    # only the last segment's STT is on the critical path.
    from concurrent.futures import ThreadPoolExecutor
    stt_pool = ThreadPoolExecutor(max_workers=1)
    segment_futures = {}
    segment_lock = threading.Lock()

    def on_segment(pcm, speech_at, speech_end):
        future = stt_pool.submit(transcribe, pcm)
        with segment_lock:
            segment_futures[speech_at] = future

    def transcribe_items(items):
        texts, language, longest = [], "en", -1
        for pcm, speech_at, speech_end, _emitted in items:
            with segment_lock:
                future = segment_futures.pop(speech_at, None)
            if future is not None:
                text, lang = future.result()
            else:
                text, lang = transcribe(pcm)
            if text.strip():
                texts.append(text.strip())
            if speech_end - speech_at > longest:
                longest = speech_end - speech_at
                language = lang
        return " ".join(texts), language

    def pick(pattern, fallback, exclude=None):
        options = [p for p in sorted(glob.glob(pattern)) if p != exclude]
        return random.choice(options) if options else fallback

    def run_call(call, session, bus):
        """Greeting + turn loop for one connected call."""
        def watch_ended():
            while not call.ended.wait(timeout=0.5):
                if call.stop.is_set():
                    return
            print("BYE received; marking status ended", file=sys.stderr)
            set_status(session, "ended", bus)
        threading.Thread(target=watch_ended, daemon=True).start()
        set_status(session, "in-call", bus)
        call.on_utterance = on_segment

        def play_wav_file(path):
            try:
                with open(path, "rb") as f:
                    call.send_pcm(wav_to_pcm8k(f.read()))
            except Exception as exc:  # noqa: BLE001
                print(f"play_wav_file {path} failed: {exc}",
                      file=sys.stderr)

        def on_chunk_pcm(pcm, turn, first):
            if first:
                call.flush_playback()  # cut filler, reply starts now
                log_timing("reply_playback_start", turn=turn,
                           via="chunk")
            call.queue_pcm(pcm)
        bus.on_chunk_pcm = on_chunk_pcm

        play_wav_file(pick("greeting-[1-6].wav", args.greeting_wav))
        last_filler = [None]

        def play_filler():
            last_filler[0] = pick("filler-[1-6].wav", "filler.wav",
                                  exclude=last_filler[0])
            play_wav_file(last_filler[0])

        started = time.time()
        turns = serve(call, bus, session, started + args.max_seconds,
                      transcribe, call.send_pcm, play_filler,
                      transcribe_items=transcribe_items,
                      flush_playback=call.flush_playback,
                      queue_pcm=call.queue_pcm)
        if getattr(call, "_bye", None) and not call.ended.is_set():
            call.send_bye()
        call.stop.set()
        set_status(session, "ended", bus)
        return turns, round(time.time() - started, 1)

    if args.mode == "call":
        session = base_session
        bus = RelayBus(session)
        bus.start()
        # 486 Busy = he is already in a call (e.g. a trigger call
        # beat the "call me" dispatch by seconds, 2026-12-28).
        # Retry for ~1 min so the call rings when he frees up,
        # instead of failing instantly. 603 Decline never retries.
        attempts = 0
        while True:
            attempts += 1
            set_status(session, "calling", bus)
            call, code = dial_out(client, cfg, session)
            if call is not None:
                break
            if code == 486 and attempts < 4:
                print(f"INVITE busy (attempt {attempts}); "
                      "retrying in 20s", file=sys.stderr, flush=True)
                set_status(session, "busy-retrying", bus)
                time.sleep(20)
                continue
            reason = {486: "busy", 603: "declined"}.get(
                code, "no-answer" if code is None else "failed")
            set_status(session, reason, bus)
            flush_status()
            bus.close()
            print(json.dumps({"answered": False, "reason": reason,
                              "sip_status": code,
                              "attempts": attempts}))
            return 2
        turns, duration = run_call(call, session, bus)
        flush_status()
        bus.close()
        print(json.dumps({"answered": True, "turns": turns,
                          "duration": duration}))
        return 0

    # Listen mode: serve call after call until the wait window
    # expires. Previously the window exited after ONE answered
    # call while its successor slept 21 min, leaving a ~15-min
    # no-listener gap in which inbound calls never connected
    # (2026-12-28 00:00-00:15 IST). Each call gets its own
    # sub-session, announced like the window session.
    window_deadline = time.time() + args.wait_seconds
    call_number = 0
    total_turns = 0
    while time.time() < window_deadline:
        call_number += 1
        session = base_session if call_number == 1 \
            else f"{base_session}-{call_number}"
        bus = RelayBus(session)
        bus.start()
        set_status(session, "listening", bus)
        if os.environ.get("ANNOUNCE_SESSION") == "1":
            threading.Thread(
                target=put_file,
                args=("relay/current-session.txt",
                      f"{session}\n{int(time.time())}".encode(),
                      "relay current session"), daemon=True).start()
        invite = None
        pending = getattr(client, "_pending_invites", [])
        if pending:
            invite = pending.pop(0)
        while invite is None and time.time() < window_deadline:
            msg = client.receive(
                timeout=max(1, window_deadline - time.time()))
            if msg is None:
                break
            log_sip(msg)
            if msg.start_line.startswith("INVITE "):
                invite = msg
                break
            if msg.start_line.startswith("OPTIONS "):
                client.respond(msg, 200, "OK")
        if invite is None:
            set_status(session, "ended", bus)
            flush_status()
            bus.close()
            print(json.dumps({"answered": call_number > 1,
                              "reason": "listen window expired",
                              "calls": call_number - 1,
                              "turns": total_turns}))
            return 0
        remote_ip, remote_port, payloads = parse_sdp(invite.body)
        codec = "PCMU" if 0 in payloads else "PCMA"
        call = Call(client, remote_ip, remote_port, codec)
        media_ip, media_port = call.media_address()
        pt = call.payload_type
        sdp = "\r\n".join([
            "v=0",
            f"o={client.username} {int(time.time())} {int(time.time())} IN IP4 {media_ip}",
            "s=Corry call", f"c=IN IP4 {media_ip}", "t=0 0",
            f"m=audio {media_port} RTP/AVP {pt} 101",
            f"a=rtpmap:{pt} {codec}/8000",
            "a=rtpmap:101 telephone-event/8000",
            "a=fmtp:101 0-16", "a=ptime:20", "a=sendrecv", ""])
        to_tag = uuid.uuid4().hex[:12]
        seconds, refresher = parse_session_expires(
            invite.header("session-expires"))
        call.set_dialog(uri_of(invite.header("from")), to_tag, sdp,
                        session_expires=seconds or 180, refresher=refresher,
                        we_are_uac=False,
                        remote_contact=uri_of(invite.header("contact")),
                        route_set=record_route_set(invite),
                        local_uri=uri_of(invite.header("to")) or client.aor,
                        local_tag=to_tag,
                        remote_tag=client._tag_of(invite.header("from")),
                        call_id=invite.header("call-id"))
        client.respond(invite, 180, "Ringing", to_tag=to_tag)
        ok_text = client.respond(
            invite, 200, "OK", body=sdp, to_tag=to_tag,
            extra_headers={"Supported": "timer",
                           "Session-Expires":
                               f"{seconds or 180};refresher={refresher or 'uas'}"})
        call.start_recorder()
        call.start_200_retransmit(ok_text)
        turns, duration = run_call(call, session, bus)
        total_turns += turns
        flush_status()
        bus.close()
        print(f"inbound call {call_number} done: turns={turns} "
              f"duration={duration}s; back to listening",
              file=sys.stderr, flush=True)
        # Fresh REGISTER so the next inbound INVITE routes here,
        # not to a stale contact from an overlapping window.
        try:
            client.register()
        except Exception as exc:  # noqa: BLE001
            print(f"re-REGISTER after call failed: {exc}",
                  file=sys.stderr)
    print(json.dumps({"answered": call_number > 0,
                      "calls": call_number, "turns": total_turns}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
