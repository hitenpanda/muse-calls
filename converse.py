#!/usr/bin/env python3
"""Real-time conversational call for Corry.

Inbound (listen) or outbound (call) SIP call where Corry converses:
VAD endpointing -> faster-whisper STT -> small local LLM -> edge-tts voice.
Language rule: Hiten speaks English -> reply English; Hinglish -> Hinglish.
Writes conversation.jsonl with every turn for Corry (the agent) afterwards.
"""
import argparse
import asyncio
import json
import math
import os
import random
import socket
import struct
import sys
import threading
import time
import uuid
import wave

from sip_client import (SipClient, g711_to_pcm16, load_config, log_sip,
                        parse_sdp, parse_session_expires,
                        pcm16_to_g711, record_route_set,
                        stun_public_address, uri_host, uri_of)

SYSTEM = (
    "You are Corry, Hiten's personal AI assistant, talking to him on a "
    "phone call. Be warm, sharp and natural, like FRIDAY to Iron Man but "
    "with your own personality. Keep replies short: 1-3 sentences, spoken "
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

    def transcribe(self, pcm8k: bytes):
        import numpy as np
        audio = np.frombuffer(pcm8k, dtype=np.int16).astype(np.float32) / 32768.0
        idx = np.arange(0, len(audio), 0.5).astype(int)
        audio = audio[idx]  # 8k -> 16k
        segments, info = self.stt.transcribe(audio, beam_size=1)
        text = " ".join(s.text.strip() for s in segments).strip()
        return text, info.language

    def reply(self, text: str, language: str) -> str:
        hinglish = language in ("hi", "ur")
        style = (
            "Reply in Hinglish: Hindi written in Roman script mixed with "
            "English, exactly like he speaks. Example: 'Haan Hiten, samajh "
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


def speak_pcm(text: str, hinglish: bool) -> bytes:
    """Synthesize speech, return 8kHz mono 16-bit PCM."""
    mp3 = "/tmp/reply.mp3"
    wav_path = "/tmp/reply.wav"
    asyncio.run(_tts(text, hinglish, mp3))
    import miniaudio
    decoded = miniaudio.decode_file(
        mp3, output_format=miniaudio.SampleFormat.SIGNED16,
        nchannels=1, sample_rate=8000)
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

    FRAME = 320          # 20ms of 8kHz mono s16
    SILENCE_END = 0.4    # s of silence that ends an utterance
    MIN_SPEECH = 0.25    # s of speech for a valid utterance ("haan")

    def __init__(self, client, remote_ip, remote_port, codec):
        import collections
        import queue as queue_mod
        self._queue_mod = queue_mod
        self.client = client
        self.remote = (remote_ip, remote_port)
        self.codec = codec
        self.payload_type = 0 if codec == "PCMU" else 8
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
        self._out = queue_mod.Queue()         # (pcm, done_event|None)
        self._interrupt = threading.Event()
        self.vad_speaking = threading.Event()  # in utterance, not emitted
        self.on_utterance = None  # fn(pcm, start, end): segment STT hook
        self._rtp_seq = None
        self._started = False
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

    def media_address(self):
        public = stun_public_address(self.rtp)
        if public:
            return public
        return self.client.local_ip, self.rtp.getsockname()[1]

    # -- threads ---------------------------------------------------------
    def start_recorder(self):
        if self._started:
            return
        self._started = True
        for target in (self._recorder, self._sender, self._vad,
                       self._sip_watcher):
            threading.Thread(target=target, daemon=True).start()

    def _recorder(self):
        self.rtp.settimeout(1)
        while not self.stop.is_set():
            try:
                data, _ = self.rtp.recvfrom(2048)
            except (socket.timeout, TimeoutError):
                continue
            except OSError:
                break
            if len(data) <= 12 or (data[1] & 0x7F) not in (0, 8):
                continue
            pt = data[1] & 0x7F
            # Parse RTP header properly: CSRC list + optional extension
            # (fixed 12-byte offset garbles audio if either is present).
            offset = 12 + 4 * (data[0] & 0x0F)
            if data[0] & 0x10 and len(data) >= offset + 4:  # extension
                ext_words = struct.unpack(
                    ">H", data[offset + 2:offset + 4])[0]
                offset += 4 + 4 * ext_words
            if offset >= len(data):
                continue
            # Fill sequence gaps with silence so packet loss does not
            # time-compress speech for VAD/STT (cap 0.5s of fill).
            seq = struct.unpack(">H", data[2:4])[0]
            if self._rtp_seq is not None:
                gap = (seq - self._rtp_seq - 1) % 65536
                if 0 < gap <= 25:
                    for _ in range(gap):
                        self._packets.put((time.time(), b"\x00" * self.FRAME))
            self._rtp_seq = seq
            self._packets.put((time.time(), g711_to_pcm16(
                data[offset:], "PCMU" if pt == 0 else "PCMA")))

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
        saved_cseq = self.client.cseq
        saved_call_id = self.client.call_id
        if self.dialog_call_id:
            self.client.call_id = self.dialog_call_id
        try:
            sent_cseq = self.client.request(
                method, self.dialog_uri, headers, body=body, auth=auth,
                to_uri=self.dialog_to_uri, to_tag=self.dialog_to_tag,
                cseq=cseq, auth_header=auth_header,
                routes=self.route_set,
                from_uri=self.dialog_from_uri,
                from_tag=self.dialog_from_tag)
        finally:
            self.client.call_id = saved_call_id
            if method == "ACK" and cseq is not None:
                self.client.cseq = saved_cseq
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
                         "auth_tried": auth is not None, "min_se": min_se}
        print(f"SIP -> {method} (session refresh, cseq={cseq})",
              file=sys.stderr)

    def _send_reregister(self, auth=None, auth_header="Authorization"):
        """Refresh registration without clobbering dialog identifiers.

        REGISTER gets its own Call-ID/From-tag/CSeq sequence, saved and
        restored around the send; the response is handled by the watcher
        (sole receiver on the socket)."""
        client = self.client
        saved = (client.call_id, client.from_tag, client.cseq)
        if self._reg_ids is None:
            self._reg_ids = (uuid.uuid4().hex, uuid.uuid4().hex[:12],
                             random.randint(1, 10000))
        client.call_id, client.from_tag, client.cseq = self._reg_ids
        try:
            cseq = client.request(
                "REGISTER", f"sip:{client.domain}", {"Expires": "3600"},
                auth=auth, to_uri=client.aor, auth_header=auth_header,
                contact=client._register_contact())
            self._reg_ids = (client.call_id, client.from_tag, client.cseq)
        finally:
            client.call_id, client.from_tag, client.cseq = saved
        self._pending_reg = {"cseq": cseq, "auth_tried": auth is not None}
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
        if msg.status and msg.status >= 300:
            print(f"Session refresh {method} failed: {msg.status} "
                  f"{msg.reason}", file=sys.stderr)
            self._pending = None
            self._last_refresh = time.time()  # don't spin; retry next period
            if method == "UPDATE":
                print("Falling back to re-INVITE refresh", file=sys.stderr)
                self._send_refresh(method="INVITE")

    def _handle_request(self, msg):
        method = msg.start_line.split(" ", 1)[0].upper()
        if method == "BYE":
            try:
                self.client.respond(msg, 200, "OK")
            except OSError:
                pass
            self.ended.set()
        elif method == "INVITE" and self.ended.is_set():
            # A NEW inbound call racing the old dialog's watcher:
            # stash it for the listen loop instead of answering it
            # as a session refresh on the dead dialog.
            pending = getattr(self.client, "_pending_invites", None)
            if pending is None:
                pending = self.client._pending_invites = []
            pending.append(msg)
            print("Stashed new INVITE for listen loop", file=sys.stderr)
        elif method in ("INVITE", "UPDATE"):
            # Session refresh (or media renegotiation) from the peer:
            # answer 200 with our current SDP so the dialog survives.
            seconds, refresher = parse_session_expires(
                msg.header("session-expires"))
            if seconds:
                self.session_interval = seconds
                self.session_refresher = refresher
            if msg.body:
                ip, port, payloads = parse_sdp(msg.body)
                if ip and port:
                    self.remote = (ip, port)
                    if 0 not in payloads and 8 in payloads:
                        self.codec, self.payload_type = "PCMA", 8
                    elif 0 in payloads:
                        self.codec, self.payload_type = "PCMU", 0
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
        re-REGISTERs on schedule. This is what keeps long calls alive."""
        while not self.stop.is_set() and not self.ended.is_set():
            try:
                msg = self.client.receive(timeout=0.2)
            except OSError:
                msg = None
            if msg is not None:
                log_sip(msg)
                try:
                    if msg.status is not None:
                        self._handle_response(msg)
                    else:
                        self._handle_request(msg)
                except OSError as exc:
                    print(f"SIP watcher error: {exc}", file=sys.stderr)
            if self.ended.is_set() or self.stop.is_set():
                break
            now = time.time()
            try:
                if self.dialog_uri and not self._pending \
                        and self._refresh_due_in() <= 0:
                    self._send_refresh()
                if not self._pending_reg and self._reregister_due():
                    self._send_reregister()
            except OSError as exc:
                print(f"SIP refresh send error: {exc}", file=sys.stderr)
                self._last_refresh = now  # back off one period

    def _sender(self):
        silence = b"\x00" * self.FRAME
        next_tick = time.monotonic()
        while not self.stop.is_set():
            try:
                chunk, done = self._out.get_nowait()
            except self._queue_mod.Empty:
                chunk, done = silence, None
            if chunk is not silence:
                self.speaking.set()
                self._speaking_until = time.time() + 0.04
            else:
                self.speaking.clear()
            payload = pcm16_to_g711(chunk, self.codec)
            header = struct.pack(">BBHII", 0x80, self.payload_type,
                                 self.seq, self.timestamp, self.ssrc)
            try:
                self.rtp.sendto(header + payload, self.remote)
            except OSError:
                pass
            self.seq = (self.seq + 1) % 65536
            self.timestamp = (self.timestamp + 160) % (2**32)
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
        noise_floor = 120.0
        loud_run = []  # packets while speaking, for barge-in
        while not self.stop.is_set():
            try:
                packet_ts, packet = self._packets.get(timeout=0.2)
            except self._queue_mod.Empty:
                packet, packet_ts = None, 0.0
            now = time.time()
            if packet_ts and packet_ts < self._speaking_until + 0.25:  # +echo tail
                # Our voice is playing: only sustained loud speech is
                # barge-in; the rest is echo and is dropped.
                if packet is not None and rms(packet) > 900:
                    loud_run.append(packet)
                    if len(loud_run) >= 15:  # ~0.3s
                        self._interrupt.set()
                        self._flush_out()
                        buffer = bytearray(b"".join(loud_run))
                        speech_at = now - 0.3
                        last_voice = now
                        self.vad_speaking.set()
                        loud_run = []
                elif packet is not None:
                    loud_run = []
                continue
            loud_run = []
            if packet is None:
                # No packets arriving: still endpoint on wall-clock.
                if speech_at and last_voice \
                        and now - last_voice > self.SILENCE_END:
                    self._emit(buffer, speech_at, last_voice)
                    buffer, speech_at, last_voice = bytearray(), None, None
                    self.vad_speaking.clear()
                continue
            level = rms(packet)
            threshold = max(350.0, noise_floor * 3)
            if level > threshold:
                if speech_at is None:
                    buffer = bytearray(b"".join(pre_roll))
                    speech_at = now
                    self.vad_speaking.set()
                buffer.extend(packet)
                last_voice = now
            elif speech_at is not None:
                buffer.extend(packet)
                if now - last_voice > self.SILENCE_END:
                    self._emit(buffer, speech_at, last_voice)
                    buffer, speech_at, last_voice = bytearray(), None, None
                    self.vad_speaking.clear()
                # else: still in utterance; vad_speaking stays set so
                # collect_combined can wait for a resumed segment.
            else:
                noise_floor = 0.95 * noise_floor + 0.05 * level
                pre_roll.append(packet)
            if speech_at and now - speech_at > 30:  # cap runaway utterance
                self._emit(buffer, speech_at, last_voice or now)
                buffer, speech_at, last_voice = bytearray(), None, None
                self.vad_speaking.clear()

    def _emit(self, buffer, speech_at, last_voice):
        if buffer and last_voice - speech_at >= self.MIN_SPEECH:
            # Trim endpoint silence to 0.15s tail (buffer holds 0.4s
            # pre-roll + speech + SILENCE_END tail): less STT audio,
            # less hallucination surface.
            keep_s = 0.4 + (last_voice - speech_at) + 0.15
            pcm = bytes(buffer[:int(keep_s * 16000)])
            # (pcm, speech_start, speech_end, emitted_at) for timing logs
            self._utterances.put(
                (pcm, speech_at, last_voice, time.time()))
            if self.on_utterance is not None:
                try:
                    self.on_utterance(pcm, speech_at, last_voice)
                except Exception:  # noqa: BLE001 - STT hook must not kill VAD
                    pass

    def _flush_out(self):
        while True:
            try:
                _, done = self._out.get_nowait()
            except self._queue_mod.Empty:
                return
            if done is not None:
                done.set()

    # -- public ----------------------------------------------------------
    def send_pcm(self, pcm: bytes):
        """Play PCM; returns when played or interrupted by barge-in."""
        if not self._started:
            self.start_recorder()
        # NOTE: do not clear _interrupt here: a barge-in during the
        # filler must not let the reply talk over Hiten. It is cleared
        # when the barge-in utterance is consumed (next_utterance*).
        done = threading.Event()
        frames = [pcm[i:i + self.FRAME]
                  for i in range(0, len(pcm), self.FRAME)] or [b""]
        for i, chunk in enumerate(frames):
            if len(chunk) < self.FRAME:
                chunk += b"\x00" * (self.FRAME - len(chunk))
            self._out.put((chunk, done if i == len(frames) - 1 else None))
        while not done.wait(0.05):
            if self._interrupt.is_set() or self.stop.is_set() \
                    or self.ended.is_set():
                self._flush_out()
                return

    def queue_pcm(self, pcm: bytes):
        """Enqueue PCM for playback without blocking (chunked reply)."""
        if not self._started:
            self.start_recorder()
        for i in range(0, len(pcm), self.FRAME):
            chunk = pcm[i:i + self.FRAME]
            if len(chunk) < self.FRAME:
                chunk += b"\x00" * (self.FRAME - len(chunk))
            self._out.put((chunk, None))

    def flush_playback(self):
        """Drop queued-but-unplayed audio (e.g. filler) so a reply
        starts immediately instead of queueing behind it."""
        self._flush_out()

    def say(self, text: str, hinglish: bool):
        self.send_pcm(speak_pcm(text, hinglish))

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
                self._interrupt.clear()  # barge-in speech consumed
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
        call.speaking.set()
        try:
            with wave.open("greeting-inbound.wav", "rb") as wav:
                call.send_pcm(wav.readframes(wav.getnframes()))
        except OSError:
            pass
        call.speaking.clear()
        while BRAIN is None and time.time() < deadline:
            call.send_pcm(b"\x00" * 320)
            time.sleep(0.02)
    call.say(greeting, greeting_hinglish)
    log.append({"role": "assistant", "text": greeting})
    while time.time() < deadline:
        pcm = call.next_utterance(client, deadline)
        if pcm is None:
            break
        # Instant filler in Corry's own voice so the call never goes blank
        # while STT + LLM think.
        call.speaking.set()
        try:
            with wave.open("filler.wav", "rb") as wav:
                call.send_pcm(wav.readframes(wav.getnframes()))
        except OSError:
            pass
        call.speaking.clear()
        text, language = BRAIN.transcribe(pcm)
        print(f"Hiten ({language}): {text}", file=sys.stderr)
        if not text:
            continue
        log.append({"role": "user", "text": text, "language": language})
        answer = BRAIN.reply(text, language)
        print(f"Corry: {answer}", file=sys.stderr)
        log.append({"role": "assistant", "text": answer})
        call.say(answer, language in ("hi", "ur"))
        if any(w in text.lower() for w in
               ("bye", "goodbye", "that's all", "bas itna", "rakhta hoon")):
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
    parser.add_argument("--greeting", default=(
        "Hi Hiten, Corry here. Boliye, kya kaam hai?"))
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
        result = converse(client, call, args.greeting, True,
                          args.max_seconds, log)
        result["inbound"] = True
        result["caller"] = invite.header("from")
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
    invite_cseq = client.request("INVITE", target, timer_headers, body=sdp,
                                 to_uri=target)
    invite_branch = client.last_branch
    deadline = time.time() + 60
    to_tag = None
    while time.time() < deadline:
        msg = client.receive(timeout=max(1, deadline - time.time()))
        if msg is None:
            break
        if msg.status in (401, 407):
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
