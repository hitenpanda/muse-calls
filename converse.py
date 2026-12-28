#!/usr/bin/env python3
"""Real-time conversational call for a Muse agent.

Inbound (listen) or outbound (call) SIP call where the agent converses:
VAD endpointing -> faster-whisper STT -> small local LLM -> TTS voice.
Language rule: owner speaks English -> reply English; Hinglish -> Hinglish.
Writes conversation.jsonl with every turn for the agent afterwards.
Names come from OWNER_NAME / AGENT_NAME env (generic defaults).
"""
import argparse
import asyncio
import json
import math
import os
import random
import re
import socket
import struct
import sys
import threading
import time
import uuid
import wave

from sip_client import (ConnectionClosed, SipClient, _caller_hash,
                        g711_to_pcm16, load_config, log_sip,
                        parse_sdp, parse_session_expires,
                        pcm16_to_g711, record_route_set,
                        stun_public_address, uri_host, uri_of)

try:
    from opus_media import (OPUS_AVAILABLE, OPUS_VERSION, JitterBuffer,
                            OpusDecoder, OpusEncoder, RtpPacketizer,
                            build_sdp, choose_codec, parse_rtp,
                            parse_sdp_audio)
except Exception:  # noqa: BLE001 - opus_media missing: G.711 only
    OPUS_AVAILABLE = False
    OPUS_VERSION = None
    JitterBuffer = OpusDecoder = OpusEncoder = RtpPacketizer = None
    build_sdp = choose_codec = parse_rtp = parse_sdp_audio = None

try:
    import aec as _aec_mod
    from aec import AEC_AVAILABLE, AEC_ENGINE, AecProcessor, FarEndRing
except Exception:  # noqa: BLE001 - AEC missing: legacy RMS gate
    _aec_mod = None
    AEC_AVAILABLE, AEC_ENGINE = False, None
    AecProcessor = FarEndRing = None


def aec_status():
    """Live (available, engine): AEC may lazy-load after import
    (background pip), so never trust the import-time constants
    for logging -- that hid aec_available=0's real cause."""
    if _aec_mod is None:
        return False, None
    return _aec_mod.AEC_AVAILABLE, _aec_mod.AEC_ENGINE

OWNER_NAME = os.environ.get("OWNER_NAME", "").strip()
AGENT_NAME = os.environ.get("AGENT_NAME", "").strip() or "Muse"

SYSTEM = (
    f"You are {AGENT_NAME}, "
    + (f"{OWNER_NAME}'s " if OWNER_NAME else "the owner's ")
    + "personal AI assistant, talking to them on a "
    f"phone call. Be warm, sharp and natural, in your own voice as {AGENT_NAME}. "
    "Keep replies short: 1-3 sentences, spoken "
    "style, no lists or markdown. IMPORTANT: never accept a task and jump "
    "straight into it. Exactly like in chat, first ask clarifying "
    "questions to remove every doubt so the work comes out exactly as he "
    "wants: what exactly, which file/sheet/person, format, deadline, and "
    "anything he would otherwise have to correct later. Ask ONE question "
    "at a time, listen to his answer, then ask the next, until the task "
    "is fully clear. For Google Sheets work always clarify columns and "
    "order, sorting, duplicates handling, and format. When everything is "
    "clear, summarise the full task back to him and ask 'sahi hai?' / "
    "'is that right?'. Only after he confirms, say you will do it right "
    "after the call and report back on WhatsApp and by calling again. "
    "The same applies when you called him about some work that came up: "
    "explain it, then ask him the questions needed before acting. "
    "Never invent facts "
    "about his accounts, sheets or schedule; if you don't know, say you "
    "will check after the call."
)


def rms(pcm: bytes) -> float:
    if len(pcm) < 2:
        return 0.0
    samples = struct.unpack(f"<{len(pcm)//2}h", pcm[: len(pcm)//2*2])
    return math.sqrt(sum(s * s for s in samples) / len(samples))


_HINGLISH_MARKERS = {
    "hai", "hain", "kar", "karo", "bhej", "kal", "bata", "batao",
    "mein", "mera", "meri", "nahi", "haan", "bhi", "aur", "kya",
    "kaise", "abhi", "phir", "wala", "wali", "dena", "lena",
    "chahiye", "mat", "bol", "sun", "hoon", "theek", "chalo",
    "rakhta", "rakhti", "baje", "sheet", "karna", "kijiye",
}


def guess_language(text):
    """Reply-language guess from a Roman-script transcript.

    STT forces language="en" (Hindi/Devanagari decode is ~10x slower
    and loops — SPEED.md §4), so Hinglish arrives in Roman script;
    marker words decide whether the agent replies in Hinglish or English.
    Never force language="hi" in STT."""
    words = {w.strip(".,!?").lower() for w in (text or "").split()}
    return "hi" if words & _HINGLISH_MARKERS else "en"


def wav_to_pcm(data: bytes, rate: int) -> bytes:
    """Decode a WAV to mono s16 PCM at `rate`, converting if needed.
    Raises ValueError on undecodable input (never play garbage).
    Empty WAV -> empty PCM (not an error)."""
    import array
    import io
    with wave.open(io.BytesIO(data), "rb") as wav:
        channels, width, src_rate = (wav.getnchannels(),
                                     wav.getsampwidth(),
                                     wav.getframerate())
        frames = wav.readframes(wav.getnframes())
    if width != 2:
        raise ValueError(f"unsupported sample width {width}")
    samples = array.array("h")
    samples.frombytes(frames[:len(frames) // 2 * 2])
    if channels == 2:
        samples = array.array(
            "h", [(samples[i] + samples[i + 1]) // 2
                  for i in range(0, len(samples) - 1, 2)])
    elif channels != 1:
        raise ValueError(f"unsupported channels {channels}")
    if not samples or src_rate == rate:
        return samples.tobytes()
    from sip_client import _resample_pcm
    return _resample_pcm(samples.tobytes(), src_rate, rate)


class Brain:
    def __init__(self):
        from faster_whisper import WhisperModel
        self.stt = WhisperModel("small", device="cpu", compute_type="int8")
        from huggingface_hub import hf_hub_download
        model_path = hf_hub_download(
            "Qwen/Qwen2.5-1.5B-Instruct-GGUF",
            "qwen2.5-1.5b-instruct-q4_k_m.gguf")
        from llama_cpp import Llama
        self.llm = Llama(model_path=model_path, n_ctx=4096,
                         n_threads=os.cpu_count() or 4, verbose=False)
        self.history = [{"role": "system", "content": SYSTEM}]

    def transcribe(self, pcm: bytes, rate: int = 8000):
        import numpy as np
        audio = np.frombuffer(pcm, dtype=np.int16).astype(np.float32) / 32768.0
        if rate != 16000 and len(audio):
            n_out = max(1, int(len(audio) * 16000 / rate))
            audio = np.interp(
                np.linspace(0, len(audio) - 1, n_out),
                np.arange(len(audio)), audio).astype(np.float32)
        # Forced en: Roman Hinglish, ~10x faster than hi decode
        # (SPEED.md §4). temperature=0 caps fallback-decode retries
        # (tested 2026-12-28: identical transcript, no slowdown).
        segments, _info = self.stt.transcribe(
            audio, beam_size=1, condition_on_previous_text=False,
            language="en", without_timestamps=True, temperature=0.0)
        text = " ".join(s.text.strip() for s in segments).strip()
        return text, guess_language(text)

    def reply(self, text: str, language: str) -> str:
        hinglish = language in ("hi", "ur")
        style = (
            "Reply in Hinglish: Hindi written in Roman script mixed with "
            "English, exactly like they speak. Example: 'Haan, samajh "
            "gayi, main abhi kar deti hoon.'"
            if hinglish else
            "Reply in English only, since he spoke English.")
        self.history.append({"role": "user", "content": text})
        messages = self.history + [{"role": "system", "content": style}]
        out = self.llm.create_chat_completion(
            messages=messages, max_tokens=60, temperature=0.7)
        answer = out["choices"][0]["message"]["content"].strip()
        self.history.append({"role": "assistant", "content": answer})
        return answer


async def _tts(text: str, hinglish: bool, out_mp3: str):
    import edge_tts
    voice = "hi-IN-SwaraNeural" if hinglish else "en-IN-NeerjaNeural"
    await edge_tts.Communicate(text, voice).save(out_mp3)


def speak_pcm(text: str, hinglish: bool, rate: int = 8000) -> bytes:
    """Synthesize speech, return mono 16-bit PCM at `rate`
    (48000 on opus calls so replies keep their clarity)."""
    mp3 = "/tmp/reply.mp3"
    asyncio.run(_tts(text, hinglish, mp3))
    import miniaudio
    decoded = miniaudio.decode_file(
        mp3, output_format=miniaudio.SampleFormat.SIGNED16,
        nchannels=1, sample_rate=rate)
    return decoded.samples.tobytes()


class Call:
    """RTP call with continuous send/listen.

    - Sender thread emits exactly one 20ms frame every 20ms: queued speech
      if any, else silence keepalive. RTP never stalls, so no jitter /
      media-timeout drops while waiting on STT or a relay reply.
    - Recorder always captures. A VAD thread segments utterances into a
      queue continuously, including while we wait for a reply, so speech
      is never lost. Speech during playback (sustained, loud: barge-in)
      interrupts playback and is kept; quieter audio during playback is
      treated as echo and dropped.
    """

    FRAME = 320          # 20ms of 8kHz mono s16 (instance attr on opus)
    SILENCE_END = 0.65   # s silence ends utterance. Whole-thing
    # listening first (out-soe4s6: 0.50 + 0.10/0.20 grace fragmented
    # turns on >0.6s pauses; each fragment stale-aborted the drafted
    # reply, 31/39 turns silent). 0.65 + graces below = ~1.0-1.1s
    # pause tolerance (complete/unknown), ~2.25s incomplete.
    # Tentative decode (0.20s, below) overlaps STT with this wait,
    # so the cost is +0.15s only when STT is already fast.
    TENTATIVE_SILENCE = 0.20  # s silence -> start STT decode
    # tentatively (on_tentative) before the endpoint confirms; if
    # he resumes, the tentative decode is discarded/replaced, if
    # not, join() reuses it -- decode overlaps the endpoint wait
    # instead of starting after it (~0.3s off every reply pause).
    MIN_SPEECH = 0.25    # s of speech for a valid utterance ("haan")

    def __init__(self, client, remote_ip, remote_port, codec,
                 payload_type=None):
        import collections
        import queue as queue_mod
        self._queue_mod = queue_mod
        self.client = client
        self.remote = (remote_ip, remote_port)
        self.codec = codec
        self.payload_type = payload_type if payload_type is not None \
            else (111 if codec == "opus" else 0 if codec == "PCMU" else 8)
        self.rtp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.rtp.bind(("", 0))
        self.seq = random.randint(0, 30000)
        self.timestamp = random.randint(0, 100000)
        self.ssrc = random.randint(0, 2**32 - 1)
        self.stop = threading.Event()     # set when call fully over
        self.ended = threading.Event()    # BYE received
        self.speaking = threading.Event()  # speech frames playing now
        self._speaking_until = 0.0
        self._packets = queue_mod.Queue()     # incoming PCM packets
        self._utterances = queue_mod.Queue()  # segmented utterances
        self._out = queue_mod.Queue()         # (pcm, done_event|None, owner)
        self._interrupt = threading.Event()
        # Generation-tagged barge-in (audit A4): each barge-in bumps
        # the generation; a send_pcm only aborts if a NEWER
        # generation than the one it started under appears. A reply
        # sent after a barge-in during the filler therefore plays
        # instead of flushing itself and being lost.
        self._interrupt_gen = 0
        self.on_interrupt = None  # fn(gen) e.g. mark chunks interrupted
        self._play_owner = 0
        self._flushed_owners = set()
        self._send_lock = threading.Lock()
        self._idle = threading.Event()
        self._idle.set()
        self.vad_speaking = threading.Event()  # in utterance, not emitted
        self.on_utterance = None  # fn(pcm, start, end): segment STT hook
        self.on_tentative = None  # fn(pcm, start, end): tentative STT
        self._rtp_seq = None
        self._rtp_source = None   # (addr, ssrc) locked after first pkt
        self._started = False
        self._bye = False
        self._remote_cseq = None
        # SIP dialog / session-timer state (set via set_dialog)
        self.dialog_uri = None       # remote target (Contact URI)
        self.dialog_call_id = None   # dialog Call-ID (peer's if inbound)
        self.dialog_to_uri = None    # remote party URI (To header)
        self.dialog_to_tag = None    # remote tag
        self.dialog_from_uri = None  # our URI (From header)
        self.dialog_from_tag = None  # our tag
        self.route_set = []          # Route header values, in order
        self.ack_received = threading.Event()
        self.local_sdp = None
        self.we_are_uac = True
        self.session_interval = None
        self.session_refresher = None
        self._dialog_started = None
        self._last_refresh = time.time()
        self._pending = None       # our in-flight UPDATE/re-INVITE
        self._pending_reg = None   # our in-flight REGISTER refresh
        self._reg_ids = None       # (call_id, from_tag, cseq) for REGISTER
        self._collections = collections
        # AEC (Part 2B): far-end reference ring fed by _sender tap;
        # processor runs in _vad.  None -> legacy RMS barge-in gate.
        # Lazy-retry: numpy may land via background pip after import
        # (aec.refresh_aec_availability); _vad keeps retrying.
        self._far_ring = None
        self._aec = None
        self._aec_retry_at = 0.0
        self._ensure_aec()
        self.set_codec(codec, self.payload_type)

    def _ensure_aec(self):
        """Construct AEC if it has become available since import.
        Returns True when AEC is live for this call."""
        if self._aec is not None:
            return True
        if _aec_mod is None:
            return False
        try:
            if not _aec_mod.refresh_aec_availability():
                return False
            proc = AecProcessor()
            if not proc.available:
                return False
            self._far_ring = FarEndRing()
            self._aec = proc
            print("TIMING aec_available=1 aec_engine="
                  f"{_aec_mod.AEC_ENGINE or 'none'} (lazy load)",
                  file=sys.stderr, flush=True)
            return True
        except Exception:  # noqa: BLE001 - never die for AEC
            self._aec = None
            self._far_ring = None
            return False

    def set_codec(self, codec, payload_type):
        """Set negotiated codec. Call before start_recorder(), and
        again if a re-INVITE renegotiates. Internal PCM rate follows
        the codec: 48k opus / 8k G.711. send_pcm/queue_pcm input
        must be PCM at self.sample_rate."""
        if codec == "opus" and not OPUS_AVAILABLE:
            raise ValueError("opus negotiated but libopus unavailable")
        old_packetizer = getattr(self, "_packetizer", None)
        self.codec = codec
        self.payload_type = payload_type
        self.sample_rate = 48000 if codec == "opus" else 8000
        self.FRAME = 1920 if codec == "opus" else 320
        self._encoder = OpusEncoder() if codec == "opus" else None
        self._decoder = OpusDecoder() if codec == "opus" else None
        self._jitter = (JitterBuffer(self._decoder, depth_frames=6)
                        if codec == "opus" else None)  # 120ms window:
        # clarity (fewer late drops/PLC) over 40ms extra latency
        self._packetizer = RtpPacketizer(
            payload_type=payload_type, ssrc=self.ssrc,
            seq=old_packetizer.seq if old_packetizer else self.seq,
            timestamp=(old_packetizer.timestamp if old_packetizer
                       else self.timestamp),
            ts_increment=960 if codec == "opus" else 160)
        self._was_silence = True
        if getattr(self, "_aec", None) is not None:
            self._aec.reset()
            self._far_ring.clear()
        self._rtp_seq = None
        self._rtp_source = None

    def _trigger_interrupt(self):
        self._interrupt_gen += 1
        self._interrupt.set()
        # Clear echo gate immediately so the interrupting utterance's
        # next frames aren't dropped or trigger a second interrupt.
        self._speaking_until = 0.0
        self.speaking.clear()
        self._flush_out()
        if self.on_interrupt is not None:
            try:
                self.on_interrupt(self._interrupt_gen)
            except Exception:  # noqa: BLE001
                pass

    def media_address(self):
        public = stun_public_address(self.rtp)
        if public:
            return public
        return self.client.local_ip, self.rtp.getsockname()[1]

    # -- threads ---------------------------------------------------------
    def start_recorder(self):
        if self._started:
            return
        # Validate media address before threads start (audit A7):
        # a missing/invalid SDP address must fail the call cleanly,
        # not kill the sender thread mid-call.
        if not self.remote[0] or not self.remote[1]:
            raise ValueError(f"invalid media address {self.remote!r}")
        self._started = True
        for target in (self._recorder, self._sender, self._vad,
                       self._playout, self._sip_watcher):
            threading.Thread(target=target, daemon=True).start()

    def _recorder(self):
        self.rtp.settimeout(1)
        while not self.stop.is_set():
            try:
                data, addr = self.rtp.recvfrom(2048)
            except (socket.timeout, TimeoutError):
                continue
            except OSError:
                break
            pkt = parse_rtp(data) if parse_rtp else None
            if pkt is None or pkt["pt"] != self.payload_type:
                continue
            # Lock source+SSRC after the first packet: stray/spoofed
            # RTP must not be inserted into the audio (audit B7).
            source = (addr, pkt["ssrc"])
            if self._rtp_source is None:
                self._rtp_source = source
            elif source != self._rtp_source:
                continue
            if self.codec == "opus":
                self._jitter.push(pkt["seq"], pkt["payload"])
                continue
            # G.711: drop duplicates/late packets, gap-fill forward
            # loss with silence (cap 0.5s) so speech never
            # time-compresses for VAD/STT.
            seq = pkt["seq"]
            if self._rtp_seq is not None:
                delta = (seq - self._rtp_seq) % 65536
                if delta == 0 or delta > 32768:
                    continue  # duplicate or out-of-order old packet
                gap = delta - 1
                if 0 < gap <= 25:
                    for _ in range(gap):
                        self._packets.put(
                            (time.time(), b"\x00" * self.FRAME))
            self._rtp_seq = seq
            self._packets.put((time.time(), g711_to_pcm16(
                pkt["payload"], self.codec)))

    def _playout(self):
        """Opus jitter-buffer playout tick (20ms). G.711 path feeds
        _packets directly from the recorder; this thread idles."""
        next_tick = time.monotonic()
        while not self.stop.is_set():
            if self.codec == "opus" and self._jitter is not None:
                try:
                    frame = self._jitter.get_frame()
                except Exception as exc:  # noqa: BLE001
                    print(f"opus playout error: {exc}", file=sys.stderr)
                    frame = None
                if frame is not None:
                    self._packets.put((time.time(), frame))
            next_tick += 0.02
            delay = next_tick - time.monotonic()
            if delay > 0:
                time.sleep(delay)
            elif delay < -0.1:
                next_tick = time.monotonic()

    # -- SIP dialog / session timer --------------------------------------
    def set_dialog(self, remote_uri, to_tag, local_sdp,
                   session_expires=None, refresher=None, we_are_uac=True,
                   remote_contact=None, route_set=None, local_uri=None,
                   local_tag=None, remote_tag=None, call_id=None):
        """Record dialog state so _sip_watcher can keep the session alive
        and route in-dialog requests correctly (RFC 3261 12).

        remote_uri: remote party URI (To header when we send).
        to_tag: legacy arg = remote tag for outbound; for inbound pass
            remote_tag=<peer From tag> and local_tag=<our To tag>.
        remote_contact: remote target URI from Contact (Request-URI for
            ACK/BYE/UPDATE/re-INVITE). Falls back to remote_uri.
        route_set: Route values in sending order. Outbound (UAC):
            Record-Route from the 200 reversed. Inbound (UAS):
            Record-Route from the INVITE as received.
        refresher is the RFC 4028 value from the negotiated
        Session-Expires header ('uac'/'uas' relative to the INVITE).
        """
        self.dialog_uri = remote_contact or remote_uri
        # Inbound dialogs carry the PEER's Call-ID. Using our own
        # REGISTER Call-ID made every inbound refresh a 481
        # (2026-12-27 listener log) and risks session-timer drops.
        self.dialog_call_id = call_id
        self.dialog_to_uri = remote_uri
        self.dialog_to_tag = remote_tag if remote_tag is not None else to_tag
        self.dialog_from_uri = local_uri or self.client.aor
        self.dialog_from_tag = local_tag or self.client.from_tag
        self.route_set = list(route_set or [])
        self.local_sdp = local_sdp
        self.we_are_uac = we_are_uac
        if session_expires:
            self.session_interval = session_expires
        self.session_refresher = refresher
        self._dialog_started = time.time()
        self._last_refresh = time.time()   # last refresh sent or received
        print(f"Dialog: interval={self.session_interval}s "
              f"refresher={refresher} we_are_uac={we_are_uac} "
              f"target_host={uri_host(self.dialog_uri)} "
              f"routes={len(self.route_set)}", file=sys.stderr)

    def dialog_request(self, method, headers=None, body="", cseq=None,
                       auth=None, auth_header="Authorization"):
        """Send an in-dialog request with correct routing: Request-URI =
        remote target (Contact), Route = dialog route set, From/To =
        dialog identities/tags. ACK with an explicit CSeq must not
        advance the dialog CSeq sequence."""
        # Explicit identity, no field swapping (audit A10): a
        # concurrent REGISTER refresh can never leak its Call-ID
        # into this dialog request, or vice versa.
        sent_cseq = self.client.request(
            method, self.dialog_uri, headers, body=body, auth=auth,
            to_uri=self.dialog_to_uri, to_tag=self.dialog_to_tag,
            cseq=cseq, auth_header=auth_header,
            routes=self.route_set,
            from_uri=self.dialog_from_uri,
            from_tag=self.dialog_from_tag,
            call_id=self.dialog_call_id or self.client.call_id)
        print(f"SIP -> {method} host={uri_host(self.dialog_uri)} "
              f"routes={len(self.route_set)} cseq={sent_cseq}",
              file=sys.stderr)
        return sent_cseq

    def send_bye(self):
        try:
            self.dialog_request("BYE")
        except OSError:
            pass

    def start_200_retransmit(self, ok_text):
        """Timer G/H for our inbound 200 OK: retransmit (T1 doubling to
        T2) until the peer's ACK arrives, give up after ~32s."""
        def retransmit():
            delay, elapsed = 0.5, 0.0
            while elapsed < 32 and not self.ack_received.is_set() \
                    and not self.ended.is_set() and not self.stop.is_set():
                if self.ack_received.wait(delay):
                    break
                elapsed += delay
                try:
                    self.client.send(ok_text)
                except OSError:
                    return
                print("SIP -> 200 OK retransmit (awaiting ACK)",
                      file=sys.stderr)
                delay = min(delay * 2, 4.0)
            if not self.ack_received.is_set():
                print("No ACK for our 200 within 32s", file=sys.stderr)
        threading.Thread(target=retransmit, daemon=True).start()

    def _refresh_due_in(self):
        # Refresh at half the interval, capped at 60s: the observed drop
        # was ~99s in, so never wait longer than that to refresh.
        interval = self.session_interval or 180
        period = max(20.0, min(interval / 2.0, 60.0))
        return self._last_refresh + period - time.time()

    def _send_refresh(self, method="UPDATE", min_se=None, auth=None,
                      auth_header="Authorization"):
        if not self.dialog_uri:
            return
        headers = {"Supported": "timer",
                   "Session-Expires": f"{min_se or self.session_interval or 180}"
                                      f";refresher="
                                      f"{'uac' if self.we_are_uac else 'uas'}"}
        if min_se:
            headers["Min-SE"] = str(min_se)
        body = self.local_sdp if method == "INVITE" else ""
        cseq = self.dialog_request(method, headers, body=body, auth=auth,
                                   auth_header=auth_header)
        self._pending = {"method": method, "cseq": cseq, "kind": "refresh",
                         "auth_tried": auth is not None, "min_se": min_se,
                         "deadline": time.time() + 10}
        print(f"SIP -> {method} (session refresh, cseq={cseq})",
              file=sys.stderr)

    def _send_reregister(self, auth=None, auth_header="Authorization"):
        """Refresh registration without clobbering dialog identifiers.

        REGISTER gets its own Call-ID/From-tag/CSeq sequence, saved and
        restored around the send; the response is handled by the watcher
        (sole receiver on the socket)."""
        client = self.client
        if self._reg_ids is None:
            self._reg_ids = (uuid.uuid4().hex, uuid.uuid4().hex[:12],
                             random.randint(1, 10000))
        reg_call_id, reg_from_tag, reg_cseq = self._reg_ids
        reg_cseq += 1
        self._reg_ids = (reg_call_id, reg_from_tag, reg_cseq)
        cseq = client.request(
            "REGISTER", f"sip:{client.domain}", {"Expires": "3600"},
            auth=auth, to_uri=client.aor, auth_header=auth_header,
            contact=client._register_contact(), call_id=reg_call_id,
            from_tag=reg_from_tag, cseq=reg_cseq)
        self._pending_reg = {"cseq": cseq, "auth_tried": auth is not None,
                             "deadline": time.time() + 10}
        print(f"SIP -> REGISTER (refresh, cseq={cseq})", file=sys.stderr)

    def _reregister_due(self):
        client = self.client
        if not client.registered_at:
            return False
        expires = client.registered_expires or 3600
        period = max(30.0, min(expires / 2.0, 240.0))
        return time.time() - client.registered_at > period

    def _handle_response(self, msg):
        """Responses to our UPDATE / re-INVITE / REGISTER refreshes."""
        cseq_parts = msg.header("cseq").split()
        method = cseq_parts[1].upper() if len(cseq_parts) > 1 else ""
        if method == "REGISTER" and self._pending_reg:
            if msg.status in (401, 407) and not self._pending_reg["auth_tried"]:
                header = ("www-authenticate" if msg.status == 401
                          else "proxy-authenticate")
                auth = self.client._auth_for(
                    msg.header(header), "REGISTER",
                    f"sip:{self.client.domain}")
                self._pending_reg = None
                self._send_reregister(
                    auth=auth,
                    auth_header=("Proxy-Authorization" if msg.status == 407
                                 else "Authorization"))
            elif msg.status == 200:
                self.client.registered_at = time.time()
                m = None
                import re as _re
                m = _re.search(r"expires=(\d+)", msg.header("contact"))
                if m:
                    self.client.registered_expires = int(m.group(1))
                self._pending_reg = None
                print("REGISTER refresh OK, expires="
                      f"{self.client.registered_expires}s", file=sys.stderr)
            elif msg.status and msg.status >= 300:
                print(f"REGISTER refresh failed: {msg.status} {msg.reason}",
                      file=sys.stderr)
                self.client.registered_at = time.time()  # back off
                self._pending_reg = None
            return
        pending = self._pending
        if not pending or method != pending["method"]:
            return
        if msg.status in (401, 407) and not pending["auth_tried"]:
            header = ("www-authenticate" if msg.status == 401
                      else "proxy-authenticate")
            auth = self.client._auth_for(msg.header(header), method,
                                         self.dialog_uri)
            self._pending = None
            self._send_refresh(
                method=method, min_se=pending.get("min_se"), auth=auth,
                auth_header=("Proxy-Authorization" if msg.status == 407
                             else "Authorization"))
            return
        if msg.status == 422:  # Session Interval Too Small
            min_se = msg.header("min-se")
            if min_se.isdigit():
                self.session_interval = int(min_se)
                print(f"422: retrying refresh with Min-SE={min_se}",
                      file=sys.stderr)
                self._pending = None
                self._send_refresh(method=method, min_se=int(min_se))
                return
        if msg.status and 200 <= msg.status < 300:
            seconds, refresher = parse_session_expires(
                msg.header("session-expires"))
            if seconds:
                self.session_interval = seconds
                self.session_refresher = refresher
            self._last_refresh = time.time()
            print(f"Session refresh OK ({method} -> {msg.status}, "
                  f"interval={self.session_interval}s)", file=sys.stderr)
            if method == "INVITE":  # ACK the re-INVITE 200
                contact = uri_of(msg.header("contact"))
                if contact:
                    self.dialog_uri = contact
                routes = record_route_set(msg)
                if routes:
                    self.route_set = list(reversed(routes))
                self.dialog_request("ACK", cseq=pending["cseq"])
            self._pending = None
            return
        if msg.status == 491:
            # Glare: peer is refreshing too. Wait a random 2-4s and
            # retry UPDATE; escalating to re-INVITE worsens glare
            # (audit A8).
            self._pending = None
            period = max(20.0, min((self.session_interval or 180) / 2.0,
                                   60.0))
            self._last_refresh = time.time() - period \
                + random.uniform(2, 4)
            print("491 glare on refresh; retrying UPDATE after backoff",
                  file=sys.stderr)
            return
        if msg.status and msg.status >= 300:
            print(f"Session refresh {method} failed: {msg.status} "
                  f"{msg.reason}", file=sys.stderr)
            self._pending = None
            self._last_refresh = time.time()  # don't spin; retry next period
            if method == "UPDATE":
                print("Falling back to re-INVITE refresh", file=sys.stderr)
                self._send_refresh(method="INVITE")

    def _dialog_matches(self, msg):
        """In-dialog request must match this dialog's Call-ID and
        tags (audit A11): any BYE must not end the call, any
        re-INVITE must not rewrite media (hijack). Unknown dialog
        identity (legacy/test paths) skips the check."""
        if self.dialog_call_id and \
                msg.header("call-id") != self.dialog_call_id:
            return False
        def _tag(value):
            m = re.search(r";tag=([^;>\s]+)", value or "")
            return m.group(1) if m else None
        from_tag = _tag(msg.header("from"))
        if self.dialog_to_tag and from_tag and \
                from_tag != self.dialog_to_tag:
            return False
        to_tag = _tag(msg.header("to"))
        if self.dialog_from_tag and to_tag and \
                to_tag != self.dialog_from_tag:
            return False
        return True

    def _handle_request(self, msg):
        method = msg.start_line.split(" ", 1)[0].upper()
        if method == "INVITE" and self.ended.is_set():
            # A NEW inbound call racing the old dialog's watcher:
            # stash it for the listen loop instead of answering it
            # as a session refresh on the dead dialog.
            pending = getattr(self.client, "_pending_invites", None)
            if pending is None:
                pending = self.client._pending_invites = []
            pending.append(msg)
            print("Stashed new INVITE for listen loop", file=sys.stderr)
            return
        if method in ("BYE", "INVITE", "UPDATE") \
                and not self._dialog_matches(msg):
            # Not our dialog: 481 for BYE/UPDATE, 486 for a new
            # INVITE while busy (call-waiting is not supported).
            try:
                self.client.respond(
                    msg, 486 if method == "INVITE" else 481,
                    "Busy Here" if method == "INVITE"
                    else "Call/Transaction Does Not Exist")
            except OSError:
                pass
            print(f"Rejected {method} for non-matching dialog",
                  file=sys.stderr)
            return
        if method in ("BYE", "INVITE", "UPDATE"):
            # Remote CSeq monotonicity (replayed requests rejected;
            # a retransmitted re-INVITE with the same CSeq is
            # re-answered below).
            try:
                remote_cseq = int(msg.header("cseq").split()[0])
            except (ValueError, IndexError):
                remote_cseq = None
            if remote_cseq is not None and self._remote_cseq is not None:
                if remote_cseq < self._remote_cseq or (
                        remote_cseq == self._remote_cseq
                        and method == "BYE"):
                    try:
                        self.client.respond(msg, 400, "Bad Request")
                    except OSError:
                        pass
                    return
            if remote_cseq is not None:
                self._remote_cseq = max(remote_cseq,
                                        self._remote_cseq or 0)
        if method == "BYE":
            try:
                self.client.respond(msg, 200, "OK")
            except OSError:
                pass
            self.ended.set()
        elif method in ("INVITE", "UPDATE"):
            # Session refresh (or media renegotiation) from the peer.
            seconds, refresher = parse_session_expires(
                msg.header("session-expires"))
            if seconds:
                self.session_interval = seconds
                self.session_refresher = refresher
            if msg.body:
                # Codec renegotiation incl. the re-INVITE trap: if
                # the peer re-offers opus/G.711, switch encoder,
                # decoder, frame size AND our answer SDP together
                # before responding — never answer stale SDP while
                # switching media, or vice versa.
                parsed = parse_sdp_audio(msg.body) \
                    if parse_sdp_audio else None
                choice = choose_codec(parsed) if parsed else None
                if not parsed or not choice or not parsed["ip"] \
                        or not parsed["port"]:
                    try:
                        self.client.respond(
                            msg, 488, "Not Acceptable Here")
                    except OSError:
                        pass
                    print(f"Rejected {method} with unsupported/invalid "
                          "SDP media", file=sys.stderr)
                    return
                self.remote = (parsed["ip"], parsed["port"])
                if choice != (self.codec, self.payload_type):
                    self._flush_out()
                    self.set_codec(*choice)
                    media_ip, media_port = self.media_address()
                    self.local_sdp = build_sdp(
                        self.client.username, media_ip, media_port,
                        chosen=choice)
                    print(f"Codec renegotiated to {choice[0]} "
                          f"pt={choice[1]}", file=sys.stderr)
            contact = uri_of(msg.header("contact"))
            if contact:
                self.dialog_uri = contact
            routes = record_route_set(msg)
            if routes:
                # We are UAS for this transaction: route set as received.
                self.route_set = routes
            headers = {"Supported": "timer",
                       "Allow": "INVITE, ACK, BYE, CANCEL, OPTIONS, UPDATE"}
            if self.session_interval:
                headers["Session-Expires"] = (
                    f"{self.session_interval};refresher="
                    f"{refresher or 'uas'}")
            try:
                # To tag in our response is OUR dialog tag, not the
                # peer's. For outbound dialogs dialog_from_tag is the
                # INVITE From tag; inbound it is our generated To tag.
                ok_text = self.client.respond(
                    msg, 200, "OK", body=self.local_sdp or "",
                    to_tag=self.dialog_from_tag, extra_headers=headers)
                if method == "INVITE":
                    # Peer must ACK this 200; retransmit until it does.
                    self.ack_received.clear()
                    self.start_200_retransmit(ok_text)
            except OSError:
                pass
            self._last_refresh = time.time()
            print(f"Answered {method} refresh with 200 OK", file=sys.stderr)
        elif method == "OPTIONS":
            try:
                self.client.respond(
                    msg, 200, "OK",
                    extra_headers={"Supported": "timer",
                                   "Allow": "INVITE, ACK, BYE, CANCEL, "
                                            "OPTIONS, UPDATE"})
            except OSError:
                pass
        elif method in ("ACK", "CANCEL", "INFO", "NOTIFY"):
            if method == "ACK":
                if not self.ack_received.is_set():
                    print("SIP <- ACK received", file=sys.stderr)
                self.ack_received.set()
            if method in ("INFO", "NOTIFY"):
                try:
                    self.client.respond(msg, 200, "OK")
                except OSError:
                    pass
            # ACK needs no reply; CANCEL of an established dialog: log only.
        else:
            try:
                self.client.respond(msg, 405, "Method Not Allowed")
            except OSError:
                pass

    def _sip_watcher(self):
        """Sole SIP receiver in-dialog: answers peer requests (incl.
        session-timer re-INVITE/UPDATE), sends our own refreshes and
        re-REGISTERs on schedule. This is what keeps long calls alive.
        Broad exception guard (audit A6): a malformed message must
        never kill this thread silently."""
        while not self.stop.is_set() and not self.ended.is_set():
            try:
                msg = self.client.receive(timeout=0.2)
            except ConnectionClosed:
                print("SIP connection closed; ending call",
                      file=sys.stderr)
                self.ended.set()
                break
            except OSError:
                msg = None
            if msg is not None:
                log_sip(msg)
                try:
                    if msg.status is not None:
                        self._handle_response(msg)
                    else:
                        self._handle_request(msg)
                except Exception as exc:  # noqa: BLE001 - watcher survives
                    print(f"SIP watcher error: {type(exc).__name__}: {exc}",
                          file=sys.stderr)
                    try:
                        if msg.status is None:
                            self.client.respond(msg, 400, "Bad Request")
                    except Exception:  # noqa: BLE001
                        pass
            if self.ended.is_set() or self.stop.is_set():
                break
            now = time.time()
            # Pending refresh/REGISTER deadlines (audit A8): one lost
            # response must not disable refreshes forever.
            if self._pending and now > self._pending.get("deadline", now):
                print("Session refresh response timeout; will retry",
                      file=sys.stderr)
                self._pending = None
                self._last_refresh = now - max(
                    20.0, min((self.session_interval or 180) / 2.0,
                              60.0)) + 5
            if self._pending_reg and \
                    now > self._pending_reg.get("deadline", now):
                print("REGISTER refresh response timeout; will retry",
                      file=sys.stderr)
                self._pending_reg = None
                self.client.registered_at = now  # back off one period
            try:
                if self.dialog_uri and not self._pending \
                        and self._refresh_due_in() <= 0:
                    self._send_refresh()
                if not self._pending_reg and self._reregister_due():
                    self._send_reregister()
            except Exception as exc:  # noqa: BLE001
                print(f"SIP refresh send error: {exc}", file=sys.stderr)
                self._last_refresh = now  # back off one period

    def _sender(self):
        next_tick = time.monotonic()
        silence_cache = {}
        while not self.stop.is_set():
            try:
                chunk, done, _owner = self._out.get_nowait()
            except self._queue_mod.Empty:
                chunk, done = None, None
            frame = self.FRAME
            if chunk is None:
                chunk = silence_cache.setdefault(frame, b"\x00" * frame)
                is_silence = True
            else:
                is_silence = False
                if len(chunk) != frame:
                    # Frame queued under a previous codec: pad/trim
                    # rather than crashing the encoder.
                    chunk = (chunk + b"\x00" * frame)[:frame]
            if not is_silence:
                self.speaking.set()
                self._idle.clear()
                self._speaking_until = time.time() + 0.04
            else:
                self.speaking.clear()
                self._idle.set()
            if self._aec is not None:
                # Far-end reference tap: exact PCM put on the wire,
                # timestamped, for AEC delay estimation/cancellation.
                try:
                    # Scheduled tick time, not wake time: clean 20ms
                    # grid for AEC alignment despite thread jitter.
                    self._far_ring.push(
                        next_tick + (time.time() - time.monotonic()),
                        chunk, self.sample_rate)
                except Exception:  # noqa: BLE001 - tap must not stall RTP
                    pass
            try:
                if self.codec == "opus":
                    payload = self._encoder.encode(chunk)
                else:
                    payload = pcm16_to_g711(chunk, self.codec)
                packet = self._packetizer.packetize(
                    payload,
                    marker=(self._was_silence and not is_silence))
                self._was_silence = is_silence
                self.rtp.sendto(packet, self.remote)
            except Exception as exc:  # noqa: BLE001 - audit A7
                # Missing/invalid media address or encoder failure:
                # log loudly and end the call cleanly instead of
                # the thread dying silently (media stops, call hangs).
                print(f"RTP sender error: {type(exc).__name__}: {exc}; "
                      "ending call", file=sys.stderr, flush=True)
                self.ended.set()
                self._idle.set()
                if done is not None:
                    done.set()
                return
            if done is not None:
                done.set()
            next_tick += 0.02
            delay = next_tick - time.monotonic()
            if delay > 0:
                time.sleep(delay)
            elif delay < -0.1:
                next_tick = time.monotonic()  # resync, never burst

    def _vad(self):
        pre_roll = self._collections.deque(maxlen=20)  # 0.4s
        buffer = bytearray()
        speech_at = None
        last_voice = None
        voiced_frames = 0     # sample-count duration (audit B3):
        continuation = False  # segment after a 2.5s cap emit
        buffer_frames = 0     # wall-clock breaks under backlog
        trailing_silence_frames = 0
        noise_floor = 120.0
        loud_run = []  # packets while speaking, for barge-in (legacy)
        # AEC barge-in candidate: weighted evidence score over recent
        # frames.  Echo-only residual spikes are sparse; real
        # double-talk evidence is dense.  Candidate packets are kept
        # so the interrupting onset is not lost.
        cand_packets = []
        cand_score = 0.0
        cand_conf_frames = 0
        far_active_frames = 0
        tentative_fired = False  # tentative STT sent this pause
        cand_window = self._collections.deque(maxlen=15)
        conf_frames = 0       # voiced-confidence frames in utterance
        echo_contaminated = False

        def effective_min_speech():
            # MIN_SPEECH 0.20 only on post-AEC VAD confidence: a short
            # "haan" (0.24s) with strong pitch periodicity and no echo
            # contamination survives; noise bursts keep the 0.25 bar.
            if continuation:
                return 0.05
            if (self._aec is not None and not echo_contaminated
                    and voiced_frames >= 10
                    and conf_frames >= 0.6 * max(voiced_frames, 1)):
                return 0.20
            return None

        def maybe_tentative(now):
            # Start STT decode at TENTATIVE_SILENCE, before the
            # endpoint confirms: decode overlaps the endpoint wait.
            # If he resumes, tentative_fired clears and a later
            # pause fires a fresh tentative with the longer audio;
            # SegmentStt reuses a tentative only on exact PCM
            # length match, so resumed speech is never answered
            # from the stale tentative transcript.
            nonlocal tentative_fired
            if (tentative_fired or self.on_tentative is None
                    or not speech_at or not last_voice
                    or now - last_voice <= self.TENTATIVE_SILENCE
                    or voiced_frames * 0.02
                    < (effective_min_speech() or self.MIN_SPEECH)):
                return
            tentative_fired = True
            try:
                pcm = self._trim_pcm(
                    buffer, voiced_frames * 0.02, voiced_frames,
                    buffer_frames, trailing_silence_frames)
                self.on_tentative(pcm, speech_at, last_voice)
            except Exception:  # noqa: BLE001 - never kill VAD
                pass

        while not self.stop.is_set():
            if self._aec is None and time.time() >= self._aec_retry_at:
                self._aec_retry_at = time.time() + 2.0
                self._ensure_aec()
            try:
                packet_ts, packet = self._packets.get(timeout=0.2)
            except self._queue_mod.Empty:
                packet, packet_ts = None, 0.0
            now = time.time()
            stats = None
            if packet is not None and self._aec is not None:
                try:
                    packet, stats = self._aec.process(
                        packet, self.sample_rate,
                        packet_ts or now, self._far_ring)
                except Exception as exc:  # noqa: BLE001
                    if os.environ.get("AEC_DEBUG"):
                        print(f"AEC_ERROR {exc!r}", file=sys.stderr)
                    stats = None
            far_playing = bool(packet_ts
                               and packet_ts < self._speaking_until + 0.25)
            if stats is not None and stats.far_active:
                far_active_frames += 1
            elif stats is not None:
                far_active_frames = 0
            if stats is not None and stats.far_active and speech_at is None:
                # AEC path while the agent's voice (or its echo tail) is
                # in the near end: only unexplained, voiced residual
                # energy counts as the owner speaking.  Echo is dropped
                # here however loud; quiet speech over echo scores.
                threshold = max(280.0, min(noise_floor * 2.5, 420.0))
                evidence = ((stats.near_rms > 3000
                             and stats.resid_rms > 2000)
                            or (not stats.echo_explained
                            and stats.near_rms > 300
                            and not (stats.corr > 0.45
                                     and stats.unexplained_rms
                                     > 0.75 * stats.near_rms)
                            and stats.unexplained_rms > threshold
                            and (stats.voiced_conf > 0.3
                                 or stats.unexplained_rms > 900)))
                cand_window.append(bool(evidence))
                if evidence:
                    cand_packets.append(packet)
                    cand_score += min(
                        1.0, (stats.unexplained_rms - 180.0) / 220.0)
                    if stats.voiced_conf > 0.45:
                        cand_conf_frames += 1
                else:
                    cand_score = max(0.0, cand_score
                                     - (1.0 if stats.echo_explained
                                        else 0.45))
                    if cand_score == 0.0:
                        cand_packets = []
                        cand_conf_frames = 0
                    elif cand_packets:
                        cand_packets.append(packet)
                if (cand_score >= 8.0 and len(cand_packets) >= 6
                        and sum(cand_window) >= 8
                        and (self._aec._delay_valid
                             or far_active_frames >= 18)
                        and ((far_active_frames >= 50
                              and stats.delay_age > 0.8)
                             or stats.corr < 0.3
                             or stats.echo_age > 0.4
                             or (stats.unexplained_rms > 1200
                                 and stats.near_rms > 2500))):
                    # Barge-in (or speech in echo tail): seed the
                    # utterance with the candidate onset, then cut
                    # playback.  _trigger_interrupt clears speaking
                    # state so following frames flow normally.
                    buffer = bytearray(b"".join(
                        list(pre_roll)[-10:] + cand_packets))
                    buffer_frames = min(10, len(pre_roll)) + len(cand_packets)
                    voiced_frames = len(cand_packets)
                    conf_frames = cand_conf_frames
                    trailing_silence_frames = 0
                    speech_at = now - 0.02 * len(cand_packets)
                    last_voice = now
                    echo_contaminated = True
                    cand_packets, cand_score, cand_conf_frames = [], 0.0, 0
                    self.vad_speaking.set()
                    if os.environ.get("AEC_DEBUG"):
                        print(f"AEC_TRIGGER far_frames={far_active_frames} "
                              f"score={cand_score:.1f} corr={stats.corr:.2f} "
                              f"unexp={stats.unexplained_rms:.0f} "
                              f"near={stats.near_rms:.0f} "
                              f"age={stats.echo_age:.2f}", file=sys.stderr)
                    if far_playing or self.speaking.is_set():
                        self._trigger_interrupt()
                else:
                    pre_roll.append(packet)
                continue
            if (stats is None and packet_ts
                    and packet_ts < self._speaking_until + 0.60):
                # Legacy fallback (aec_available=0): our voice is
                # playing (or its 0.60s echo tail); only sustained
                # decisive speech is barge-in, the rest is assumed
                # echo and dropped -- never emitted as an utterance.
                # Bar raised 900/15f -> 1400/25f: phone-speaker echo
                # RMS~1500 passed the old gate and interrupted our
                # own replies (out-soe4s6). Quiet barge-in is delayed
                # ~0.5s; decisive barge-in still works. Remove once
                # AEC=1 is proven live.
                if packet is not None and rms(packet) > 1400:
                    loud_run.append(packet)
                    if len(loud_run) >= 25:  # ~0.5s
                        buffer = bytearray(b"".join(loud_run))
                        buffer_frames = len(loud_run)
                        voiced_frames = len(loud_run)
                        conf_frames = 0
                        echo_contaminated = True
                        trailing_silence_frames = 0
                        speech_at = now - 0.5
                        last_voice = now
                        self.vad_speaking.set()
                        loud_run = []
                        self._trigger_interrupt()
                elif packet is not None:
                    loud_run = []
                continue
            loud_run = []
            cand_packets, cand_score, cand_conf_frames = [], 0.0, 0
            if packet is None:
                # No packets arriving: still endpoint on wall-clock.
                maybe_tentative(now)
                if speech_at and last_voice \
                        and now - last_voice > self.SILENCE_END:
                    self._emit(buffer, speech_at, last_voice,
                               voiced_frames, buffer_frames,
                               min_speech=effective_min_speech(),
                               trailing_silence_frames=trailing_silence_frames)
                    buffer, speech_at, last_voice = bytearray(), None, None
                    voiced_frames = buffer_frames = trailing_silence_frames = 0
                    conf_frames = 0
                    echo_contaminated = False
                    continuation = False
                    tentative_fired = False
                    self.vad_speaking.clear()
                continue
            # Level: post-AEC unexplained energy while far-end echo
            # may be present, else residual RMS (= near when bypassed).
            if stats is not None and stats.far_active:
                level = stats.unexplained_rms
                if stats.corr > 0.6:
                    echo_contaminated = True
            else:
                level = rms(packet)
            # Threshold capped: steady noise must not poison the
            # floor until quiet speech is dropped (audit B2).
            threshold = max(350.0, min(noise_floor * 3, 450.0))
            if level > threshold:
                if speech_at is None:
                    buffer = bytearray(b"".join(pre_roll))
                    buffer_frames = len(pre_roll)
                    voiced_frames = 0
                    conf_frames = 0
                    echo_contaminated = bool(
                        stats is not None and stats.far_active
                        and stats.corr > 0.6)
                    trailing_silence_frames = 0
                    speech_at = now
                    self.vad_speaking.set()
                    if far_playing:
                        # Speech onset during (quiet) playback with
                        # no echo explanation: barge-in.
                        self._trigger_interrupt()
                buffer.extend(packet)
                buffer_frames += 1
                voiced_frames += 1
                if stats is not None and stats.voiced_conf > 0.45:
                    conf_frames += 1
                trailing_silence_frames = 0
                last_voice = now
                tentative_fired = False
            elif speech_at is not None:
                buffer.extend(packet)
                buffer_frames += 1
                trailing_silence_frames += 1
                maybe_tentative(now)
                if now - last_voice > self.SILENCE_END:
                    self._emit(buffer, speech_at, last_voice,
                               voiced_frames, buffer_frames,
                               min_speech=effective_min_speech(),
                               trailing_silence_frames=trailing_silence_frames)
                    buffer, speech_at, last_voice = bytearray(), None, None
                    voiced_frames = buffer_frames = trailing_silence_frames = 0
                    conf_frames = 0
                    echo_contaminated = False
                    continuation = False
                    tentative_fired = False
                    self.vad_speaking.clear()
                # else: still in utterance; vad_speaking stays set so
                # collect_combined can wait for a resumed segment.
            else:
                if stats is None or not stats.far_active:
                    noise_floor = 0.98 * noise_floor + 0.02 * level
                pre_roll.append(packet)
            if speech_at and voiced_frames >= 125:
                # 2.5s streaming segment cap (2026-12-28 on-the-go
                # STT): emit while he is still speaking so decode
                # starts ~2.5s into speech, not after he stops.
                # Whisper decode cost is ~fixed per chunk (30s
                # encoder window), so smaller chunks mainly buy
                # earlier partials; 2.5s balances that against
                # mid-word cuts. Retain 0.4s overlap audio at the
                # head of the next segment so the cut word is
                # re-heard; SegmentStt dedupes the repeated words.
                # Continuation keeps vad_speaking set so
                # collect_combined recombines into one turn.
                self._emit(buffer, speech_at, last_voice or now,
                           voiced_frames, buffer_frames,
                           trailing_silence_frames=trailing_silence_frames)
                overlap = bytes(buffer[-20 * self.FRAME:])
                buffer = bytearray(overlap)
                buffer_frames = len(overlap) // self.FRAME
                voiced_frames = 0
                conf_frames = 0
                trailing_silence_frames = 0
                continuation = True
                tentative_fired = False
                speech_at = now - 0.4
                last_voice = now


    def _trim_pcm(self, buffer, voiced_s, voiced_frames=None,
                  buffer_frames=None, trailing_silence_frames=None):
        """Trim only actual trailing silence to a 0.16s tail:
        mid-sentence pauses must never trim speech off the end.
        Shared by _emit and tentative STT so both produce byte-
        identical PCM when no new speech arrives (join() reuses
        the tentative decode only on an exact length match)."""
        frame_bytes = self.FRAME
        if buffer_frames and trailing_silence_frames is not None:
            drop = max(0, trailing_silence_frames - 8)
            keep_frames = max(1, buffer_frames - drop)
            return bytes(buffer[:keep_frames * frame_bytes])
        if buffer_frames:
            keep_frames = min(buffer_frames, 20 + voiced_frames + 8)
            trailing = buffer_frames - 20 - voiced_frames
            if trailing > 8:
                keep_frames = buffer_frames - (trailing - 8)
            return bytes(buffer[:keep_frames * frame_bytes])
        keep_s = 0.4 + voiced_s + 0.15
        return bytes(buffer[:int(
            keep_s * getattr(self, "sample_rate", 8000) * 2)])

    def _emit(self, buffer, speech_at, last_voice,
              voiced_frames=None, buffer_frames=None, min_speech=None,
              trailing_silence_frames=None):
        # Duration from sample count when available (backlog-proof);
        # wall-clock only as fallback for direct callers.
        voiced_s = (voiced_frames * 0.02 if voiced_frames is not None
                    else last_voice - speech_at)
        if buffer and voiced_s >= (min_speech or self.MIN_SPEECH):
            pcm = self._trim_pcm(buffer, voiced_s, voiced_frames,
                                 buffer_frames,
                                 trailing_silence_frames)
            # Submit STT hook BEFORE queueing utterance so serve()
            # cannot wake up and call join() before on_segment()
            # registers the future (which caused double decode).
            if self.on_utterance is not None:
                try:
                    self.on_utterance(pcm, speech_at, last_voice)
                except Exception:  # noqa: BLE001 - STT hook must not kill VAD
                    pass
            # (pcm, speech_start, speech_end, emitted_at) for timing logs
            self._utterances.put(
                (pcm, speech_at, last_voice, time.time()))

    def _flush_out(self, except_owner=None):
        flushed = []
        while True:
            try:
                _chunk, done, owner = self._out.get_nowait()
            except self._queue_mod.Empty:
                break
            if except_owner is not None and owner == except_owner:
                flushed.append((_chunk, done, owner))
                continue
            if owner is not None:
                self._flushed_owners.add(owner)
            if done is not None:
                done.set()
        for item in flushed:
            self._out.put(item)
        if not flushed:
            self._idle.set()

    # -- public ----------------------------------------------------------
    def send_pcm(self, pcm: bytes, preempt=True):
        """Play PCM at self.sample_rate; newest speech pre-empts
        queued filler (audit B5). Returns "played" / "interrupted"
        (barge-in during THIS playback) / "flushed" (pre-empted by
        newer speech) / "ended". Callers must only claim delivery
        on "played" (audit A4)."""
        if not self._started:
            self.start_recorder()
        gen_at_start = self._interrupt_gen
        was_interrupt_set = self._interrupt.is_set()
        done = threading.Event()
        with self._send_lock:
            if not preempt and (not self._out.empty()
                                or self.speaking.is_set()):
                # Filler/ack arriving after the reply started must
                # never flush or talk over it.
                return "flushed"
            self._play_owner += 1
            owner = self._play_owner
            if preempt:
                self._flush_out()  # reply cuts remaining filler now
            self._idle.clear()
            frames = [pcm[i:i + self.FRAME]
                      for i in range(0, len(pcm), self.FRAME)] or [b""]
            for i, chunk in enumerate(frames):
                if len(chunk) < self.FRAME:
                    chunk += b"\x00" * (self.FRAME - len(chunk))
                self._out.put((chunk,
                               done if i == len(frames) - 1 else None,
                               owner))
        while not done.wait(0.05):
            if self._interrupt_gen > gen_at_start or (
                    not was_interrupt_set and self._interrupt.is_set()):
                self._flush_out(except_owner=None)
                return "interrupted"
            if self.stop.is_set() or self.ended.is_set():
                self._flush_out()
                return "ended"
        if owner in self._flushed_owners:
            self._flushed_owners.discard(owner)
            return "flushed"
        return "played"

    def queue_pcm(self, pcm: bytes, expected_gen=None, cancel_event=None):
        """Enqueue PCM for playback without blocking (chunked reply or
        hold music). Input must be at self.sample_rate. Returns False
        if dropped atomically due to barge-in (expected_gen mismatch)
        or cancellation (cancel_event set)."""
        if not self._started:
            self.start_recorder()
        with self._send_lock:
            if expected_gen is not None and self._interrupt_gen != expected_gen:
                return False
            if cancel_event is not None and cancel_event.is_set():
                return False
            self._idle.clear()
            self._play_owner += 1
            owner = self._play_owner
            for i in range(0, len(pcm), self.FRAME):
                chunk = pcm[i:i + self.FRAME]
                if len(chunk) < self.FRAME:
                    chunk += b"\x00" * (self.FRAME - len(chunk))
                self._out.put((chunk, None, owner))
        return True

    def wait_playback_idle(self, timeout=10.0):
        """Wait until all queued outbound audio finishes playing."""
        deadline = time.time() + timeout
        while time.time() < deadline:
            if self._idle.is_set() or self.stop.is_set() or self.ended.is_set():
                return True
            self._idle.wait(timeout=min(0.05, max(0.0, deadline - time.time())))
        return self._idle.is_set()

    def flush_playback(self):
        """Drop queued-but-unplayed audio (e.g. filler) so a reply
        starts immediately instead of queueing behind it."""
        self._flush_out()

    def say(self, text: str, hinglish: bool):
        from goodbye import phoneticize_for_tts
        text = phoneticize_for_tts(text, "hi" if hinglish else "en")
        return self.send_pcm(speak_pcm(text, hinglish,
                                       rate=self.sample_rate))

    def next_utterance(self, client, deadline):
        """Next queued utterance PCM, or None on BYE/deadline."""
        item = self.next_utterance_meta(client, deadline)
        return item[0] if item else None

    def next_utterance_meta(self, client, deadline):
        """(pcm, speech_start, speech_end, emitted_at) or None.

        After BYE nothing is processed: queued utterances are logged
        and discarded, never answered into a dead call."""
        if not self._started:
            self.start_recorder()
        while time.time() < deadline:
            if self.ended.is_set() or self.stop.is_set():
                discarded = 0
                while True:
                    try:
                        self._utterances.get_nowait()
                        discarded += 1
                    except self._queue_mod.Empty:
                        break
                if discarded:
                    print(f"Discarded {discarded} queued utterance(s) "
                          "after call ended", file=sys.stderr)
                return None
            try:
                item = self._utterances.get(timeout=0.2)
                # NOTE: _interrupt is NOT cleared here (audit A4):
                # consuming a pre-barge-in utterance must not cancel
                # the barge-in. Generation tagging in send_pcm is
                # the authority; the event is legacy signalling.
                return item
            except self._queue_mod.Empty:
                continue
        return None

    def drain_utterances_meta(self):
        """All already-queued utterances, without waiting."""
        items = []
        while True:
            try:
                items.append(self._utterances.get_nowait())
            except self._queue_mod.Empty:
                return items

    def queued_utterances(self):
        return self._utterances.qsize()


def converse(client, call, greeting, greeting_hinglish, max_seconds, log):
    call.start_recorder()
    started = time.time()
    deadline = started + max_seconds
    if BRAIN is None:
        # Answer instantly with the pre-recorded greeting while the brain
        # finishes loading, then start conversing.
        greeting_file = ("greeting48-inbound.wav"
                         if call.sample_rate == 48000
                         else "greeting-inbound.wav")
        try:
            with open(greeting_file, "rb") as f:
                call.send_pcm(wav_to_pcm(f.read(), call.sample_rate))
        except OSError:
            pass
        while BRAIN is None and time.time() < deadline:
            time.sleep(0.05)
    call.say(greeting, greeting_hinglish)
    log.append({"role": "assistant", "text": greeting})
    while time.time() < deadline:
        pcm = call.next_utterance(client, deadline)
        if pcm is None:
            break
        # Instant filler in the agent's own voice so the call never goes blank
        # while STT + LLM think.
        try:
            with open("filler.wav", "rb") as f:
                call.send_pcm(wav_to_pcm(f.read(), call.sample_rate),
                              preempt=False)
        except OSError:
            pass
        text, language = BRAIN.transcribe(pcm, rate=call.sample_rate)
        # No transcript/reply text in logs (audit A2).
        print(f"caller turn ({language}, {len(text)} chars)",
              file=sys.stderr)
        if not text:
            continue
        log.append({"role": "user", "text": text, "language": language})
        from goodbye import detect_goodbye, pick_signoff
        gb = detect_goodbye(text, language)
        if gb.is_goodbye and not gb.has_task:
            signoff = pick_signoff(gb.language)
            log.append({"role": "assistant", "text": signoff["chat"]})
            try:
                wav_name = (signoff["wav48"]
                            if call.sample_rate == 48000
                            else signoff["wav"])
                with open(wav_name, "rb") as f:
                    call.send_pcm(wav_to_pcm(f.read(),
                                             call.sample_rate))
            except OSError:
                call.say(signoff["tts"], gb.language == "hi")
            break
        answer = BRAIN.reply(text, language)
        log.append({"role": "assistant", "text": answer})
        call.say(answer, language in ("hi", "ur"))
        if gb.is_goodbye:
            break
    call.stop.set()
    return {"answered": True, "turns": len(log),
            "duration": round(time.time() - started, 1)}


BRAIN = None


def main():
    global BRAIN
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", required=True)
    parser.add_argument("mode", choices=["listen", "call"])
    _owner_tts = (os.environ.get("OWNER_TTS_NAME", "").strip()
                  or OWNER_NAME)
    parser.add_argument("--greeting", default=(
        f"Hi {_owner_tts + ', ' if _owner_tts else ''}"
        f"{AGENT_NAME} here. Boliye, kya kaam hai?"))
    parser.add_argument("--wait-seconds", type=int, default=600)
    parser.add_argument("--max-seconds", type=int, default=600)
    args = parser.parse_args()

    cfg = load_config(args.config)
    def load_brain():
        global BRAIN
        print("Loading brain (STT + LLM)...", file=sys.stderr)
        BRAIN = Brain()
        print("Brain ready.", file=sys.stderr)
    threading.Thread(target=load_brain, daemon=True).start()
    client = SipClient(cfg).connect()
    msg = client.register()
    print(f"REGISTER -> {msg.status if msg else 'timeout'}", file=sys.stderr)
    log = []

    if args.mode == "listen":
        deadline = time.time() + args.wait_seconds
        invite = None
        while time.time() < deadline:
            msg = client.receive(timeout=max(1, deadline - time.time()))
            if msg is None:
                break
            if msg.start_line.startswith("INVITE "):
                invite = msg
                break
            if msg.start_line.startswith("OPTIONS "):
                client.respond(msg, 200, "OK")
        if invite is None:
            print(json.dumps({"answered": False, "reason": "no inbound call"}))
            return 2
        # Caller allowlist (audit A3): the legacy converse path has
        # no screening, so strangers are rejected here; screened
        # calls go through relay.py.
        from screening import is_owner
        caller_uri = uri_of(invite.header("from")) or ""
        if not is_owner(caller_uri):
            print(f"Rejected non-allowlisted caller "
                  f"hash={_caller_hash(caller_uri)}", file=sys.stderr)
            client.respond(invite, 603, "Decline")
            print(json.dumps({"answered": False,
                              "reason": "caller not allowlisted"}))
            return 2
        parsed = parse_sdp_audio(invite.body) if parse_sdp_audio else None
        choice = choose_codec(parsed) if parsed else None
        if not parsed or not choice or not parsed["ip"] \
                or not parsed["port"]:
            client.respond(invite, 488, "Not Acceptable Here")
            print(json.dumps({"answered": False,
                              "reason": "no supported codec/media"}))
            return 2
        call = Call(client, parsed["ip"], parsed["port"], choice[0],
                    payload_type=choice[1])
        media_ip, media_port = call.media_address()
        sdp = build_sdp(client.username, media_ip, media_port,
                        chosen=choice)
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
        result = converse(client, call, args.greeting, True,
                          args.max_seconds, log)
        result["inbound"] = True
        result["caller_hash"] = _caller_hash(
            uri_of(invite.header("from")) or "")
    else:
        # Outbound: reuse SipClient.call plumbing is batch-only, so place
        # the INVITE here with the same auth handling via a greeting file
        # is not possible; use listen-style manual INVITE.
        result = outbound(client, cfg, args, log)

    with open("conversation.jsonl", "w") as f:
        for turn in log:
            f.write(json.dumps(turn, ensure_ascii=False) + "\n")
    print(json.dumps(result))
    return 0 if result.get("answered") else 2


def outbound(client, cfg, args, log):
    target = cfg["target"]
    if not target.startswith("sip:"):
        target = f"sip:{target}" if "@" in target else \
            f"sip:{target}@{client.domain}"
    # Provisional Call to allocate RTP port for SDP; remote filled later.
    call = Call(client, "0.0.0.0", 9, "PCMU")
    media_ip, media_port = call.media_address()
    sdp = build_sdp(client.username, media_ip, media_port)
    timer_headers = {"Supported": "timer",
                     "Session-Expires": "180;refresher=uac", "Min-SE": "90"}
    invite_cseq = client.request("INVITE", target, timer_headers, body=sdp,
                                 to_uri=target)
    invite_branch = client.last_branch
    deadline = time.time() + 60
    to_tag = None
    auth_tries = 0
    while time.time() < deadline:
        try:
            msg = client.receive(timeout=max(1, deadline - time.time()))
        except ConnectionClosed:
            break
        if msg is None:
            break
        if msg.status in (401, 407):
            auth_tries += 1
            if auth_tries > 2:
                break
            header = ("Proxy-Authenticate" if msg.status == 407
                      else "WWW-Authenticate")
            challenge = msg.header(header)
            client.request(
                "ACK", target, to_uri=target,
                to_tag=client._tag_of(msg.header("to")),
                cseq=invite_cseq, branch=invite_branch)
            invite_cseq = client.request(
                "INVITE", target, timer_headers, body=sdp, to_uri=target,
                auth=client._auth_for(challenge, "INVITE", target),
                auth_header=("Proxy-Authorization" if msg.status == 407
                             else "Authorization"))
            invite_branch = client.last_branch
            continue
        if msg.status and 100 <= msg.status < 200:
            continue
        if msg.status == 200:
            to_tag = client._tag_of(msg.header("to"))
            parsed = parse_sdp_audio(msg.body) \
                if parse_sdp_audio else None
            choice = choose_codec(parsed) if parsed else None
            if not parsed or not choice or not parsed["ip"] \
                    or not parsed["port"]:
                print("200 OK with no supported codec/media; BYE",
                      file=sys.stderr)
                return {"answered": False, "status": 488,
                        "reason": "no supported codec in answer"}
            call.remote = (parsed["ip"], parsed["port"])
            call.set_codec(*choice)
            print(f"TIMING codec codec={choice[0]} pt={choice[1]} "
                  f"rate={call.sample_rate} "
                  f"aec_available={int(aec_status()[0])} "
                  f"aec_engine={aec_status()[1] or 'none'}",
                  file=sys.stderr)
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
            call.dialog_request("ACK", cseq=invite_cseq)
            result = converse(client, call, args.greeting, True,
                              args.max_seconds, log)
            call.send_bye()
            return result
        if msg.status and msg.status >= 300:
            client.request("ACK", target, to_uri=target,
                           to_tag=client._tag_of(msg.header("to")),
                           cseq=invite_cseq, branch=invite_branch)
            return {"answered": False, "status": msg.status,
                    "reason": msg.reason}
    return {"answered": False, "reason": "no answer"}


if __name__ == "__main__":
    sys.exit(main())
