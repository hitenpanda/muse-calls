#!/usr/bin/env python3
"""Minimal SIP client written for Hiten's free Linphone calling setup.

Standard library only, no third-party code. Supports:
  - REGISTER with MD5 digest auth (TLS, TCP, or UDP)
  - Outbound INVITE call offering G.711 mu-law / A-law
  - Playing a WAV file (8 kHz mono 16-bit) into the call
  - Recording the other side to a WAV file
  - STUN binding to learn the public RTP address behind NAT

Config comes from a JSON file (keep it chmod 600):
  {"username": "corryforhiten", "password": "...", "domain": "sip.linphone.org",
   "target": "hitenpanda", "display_name": "Corry", "transport": "tls"}

Usage:
  sip_client.py --config config.json register-test
  sip_client.py --config config.json call --play greeting.wav --record answer.wav
"""
import argparse
import hashlib
import json
import os
import random
import re
import socket
import ssl
import struct
import sys
import threading
import time
import uuid
import wave

# ---------------------------------------------------------------- mu-law / A-law

def _mulaw_encode_sample(sample: int) -> int:
    BIAS = 0x84
    CLIP = 32635
    sign = 0x80 if sample < 0 else 0
    if sample < 0:
        sample = -sample
    if sample > CLIP:
        sample = CLIP
    sample += BIAS
    exponent = 7
    mask = 0x4000
    while exponent > 0 and not (sample & mask):
        exponent -= 1
        mask >>= 1
    mantissa = (sample >> (exponent + 3)) & 0x0F
    return ~(sign | (exponent << 4) | mantissa) & 0xFF


def _mulaw_decode_sample(byte: int) -> int:
    byte = ~byte & 0xFF
    sign = byte & 0x80
    exponent = (byte >> 4) & 0x07
    mantissa = byte & 0x0F
    sample = ((mantissa << 3) + 0x84) << exponent
    sample -= 0x84
    return -sample if sign else sample


def _alaw_encode_sample(sample: int) -> int:
    sign = 0x80 if sample >= 0 else 0
    if sample < 0:
        sample = -sample - 8
    if sample > 32256:
        sample = 32256
    if sample >= 256:
        exponent = 7
        mask = 0x4000
        while exponent > 1 and not (sample & mask):
            exponent -= 1
            mask >>= 1
        mantissa = (sample >> (exponent + 3)) & 0x0F
        byte = (exponent << 4) | mantissa
    else:
        byte = sample >> 4
    return (byte | sign) ^ 0x55


def _alaw_decode_sample(byte: int) -> int:
    byte ^= 0x55
    sign = byte & 0x80
    exponent = (byte >> 4) & 0x07
    mantissa = byte & 0x0F
    if exponent == 0:
        sample = (mantissa << 4) + 8
    else:
        sample = ((mantissa << 4) + 0x108) << (exponent - 1)
    return sample if sign else -sample


MULAW_ENC = [_mulaw_encode_sample(s - 32768) for s in range(65536)]
MULAW_DEC = [_mulaw_decode_sample(b) for b in range(256)]
ALAW_ENC = [_alaw_encode_sample(s - 32768) for s in range(65536)]
ALAW_DEC = [_alaw_decode_sample(b) for b in range(256)]


def pcm16_to_g711(pcm: bytes, codec: str) -> bytes:
    table = MULAW_ENC if codec == "PCMU" else ALAW_ENC
    return bytes(table[struct.unpack_from("<h", pcm, i)[0] + 32768]
                 for i in range(0, len(pcm) - 1, 2))


def g711_to_pcm16(data: bytes, codec: str) -> bytes:
    table = MULAW_DEC if codec == "PCMU" else ALAW_DEC
    return b"".join(struct.pack("<h", table[b]) for b in data)


# ---------------------------------------------------------------- SIP parsing

class SipMessage:
    def __init__(self, raw: bytes):
        text = raw.decode("utf-8", "replace")
        head, _, body = text.partition("\r\n\r\n")
        lines = head.split("\r\n")
        self.start_line = lines[0] if lines else ""
        self.headers = {}
        for line in lines[1:]:
            if ":" in line:
                name, value = line.split(":", 1)
                self.headers.setdefault(name.strip().lower(), []).append(value.strip())
        self.body = body
        m = re.match(r"SIP/2\.0 (\d+) (.*)", self.start_line)
        self.status = int(m.group(1)) if m else None
        self.reason = m.group(2) if m else ""

    def header(self, name, default=""):
        values = self.headers.get(name.lower())
        return values[0] if values else default


def parse_digest_challenge(value: str) -> dict:
    return dict(re.findall(r'(\w+)="?([^",]+)"?', value))


def digest_response(username, password, method, uri, challenge, cnonce, nc="00000001"):
    realm = challenge.get("realm", "")
    nonce = challenge.get("nonce", "")
    qop = challenge.get("qop", "")
    ha1 = hashlib.md5(f"{username}:{realm}:{password}".encode()).hexdigest()
    ha2 = hashlib.md5(f"{method}:{uri}".encode()).hexdigest()
    if qop:
        qop = qop.split(",")[0].strip()
        resp = hashlib.md5(
            f"{ha1}:{nonce}:{nc}:{cnonce}:{qop}:{ha2}".encode()).hexdigest()
    else:
        resp = hashlib.md5(f"{ha1}:{nonce}:{ha2}".encode()).hexdigest()
    parts = [
        f'username="{username}"', f'realm="{realm}"', f'nonce="{nonce}"',
        f'uri="{uri}"', f'response="{resp}"', "algorithm=MD5",
    ]
    if challenge.get("opaque"):
        parts.append(f'opaque="{challenge["opaque"]}"')
    if qop:
        parts += [f"qop={qop}", f"nc={nc}", f'cnonce="{cnonce}"']
    return "Digest " + ", ".join(parts)


def parse_sdp(body: str):
    """Return (ip, port, [payload types]) from an SDP answer."""
    ip, port, payloads = None, None, []
    for line in body.splitlines():
        line = line.strip()
        if line.startswith("c=IN IP4 "):
            ip = line.split()[-1]
        elif line.startswith("m=audio "):
            parts = line.split()
            if len(parts) >= 4:
                port = int(parts[1])
                payloads = [int(p) for p in parts[3:] if p.isdigit()]
    return ip, port, payloads


def parse_session_expires(value):
    """Parse Session-Expires: '180;refresher=uac' -> (180, 'uac').

    Returns (None, None) when absent/unparseable."""
    if not value:
        return None, None
    m = re.match(r"\s*(\d+)", value)
    seconds = int(m.group(1)) if m else None
    m = re.search(r"refresher\s*=\s*(uac|uas)", value)
    return seconds, (m.group(1) if m else None)


def uri_of(header_value):
    """Extract sip: URI from a From/To/Contact header value, or None.

    URI parameters inside <...> (e.g. ;transport=tls) are part of the
    URI and kept; header parameters outside <...> (;tag=, ;expires=)
    are not."""
    if not header_value:
        return None
    m = re.search(r"<(sip:[^>]+)>", header_value)
    if m:
        return m.group(1)
    m = re.search(r"(sip:[^\s;,>]+)", header_value)
    return m.group(1) if m else None


def _split_name_addrs(value):
    """Split a header value on commas that are outside <...> and quotes."""
    parts, buf, depth, quoted = [], [], 0, False
    for ch in value:
        if ch == '"' and depth == 0:
            quoted = not quoted
        elif not quoted:
            if ch == "<":
                depth += 1
            elif ch == ">":
                depth = max(0, depth - 1)
            elif ch == "," and depth == 0:
                parts.append("".join(buf).strip())
                buf = []
                continue
        buf.append(ch)
    if "".join(buf).strip():
        parts.append("".join(buf).strip())
    return [part for part in parts if part]


def record_route_set(msg):
    """Record-Route entries of a message, in the order received.

    Each entry is kept verbatim (name-addr with ;lr etc.) for use as a
    Route header value. Per RFC 3261 12.1: the UAC's route set is this
    list reversed; the UAS's route set is this list as-is."""
    routes = []
    for value in msg.headers.get("record-route", []):
        routes.extend(_split_name_addrs(value))
    return routes


def uri_host(uri):
    """Host part of a sip: URI, for logging (never log credentials)."""
    if not uri:
        return "?"
    hostport = uri.split("@")[-1].split(";")[0].split("/")[0]
    return hostport.rsplit(":", 1)[0] if ":" in hostport else hostport


def log_sip(msg, direction="<-"):
    """One-line diagnostic for every SIP message (session-timer debugging)."""
    if msg is None:
        return
    what = msg.start_line
    extra = []
    for name in ("session-expires", "min-se", "expires", "supported",
                 "require", "cseq"):
        value = msg.header(name)
        if value:
            extra.append(f"{name}={value}")
    print(f"SIP {direction} {what}" + (" | " + " ".join(extra) if extra else ""),
          file=sys.stderr, flush=True)


# ---------------------------------------------------------------- STUN

def stun_public_address(sock, server="stun.linphone.org", port=3478, timeout=3):
    """Ask a STUN server what our public IP:port looks like. None on failure."""
    try:
        txn = os.urandom(12)
        request = struct.pack(">HH", 0x0001, 0) + b"\x21\x12\xa4\x42" + txn
        sock.settimeout(timeout)
        sock.sendto(request, (server, port))
        data, _ = sock.recvfrom(2048)
        if len(data) < 20:
            return None
        offset = 20
        while offset + 4 <= len(data):
            attr_type, attr_len = struct.unpack_from(">HH", data, offset)
            value = data[offset + 4: offset + 4 + attr_len]
            if attr_type == 0x0020 and len(value) >= 8:  # XOR-MAPPED-ADDRESS
                xport = struct.unpack_from(">H", value, 2)[0] ^ 0x2112
                xip = struct.unpack_from(">I", value, 4)[0] ^ 0x2112A442
                return socket.inet_ntoa(struct.pack(">I", xip)), xport
            if attr_type == 0x0001 and len(value) >= 8:  # MAPPED-ADDRESS
                mport = struct.unpack_from(">H", value, 2)[0]
                return socket.inet_ntoa(value[4:8]), mport
            offset += 4 + attr_len + (-attr_len % 4)
    except OSError:
        return None
    return None


# ---------------------------------------------------------------- client

class SipClient:
    def __init__(self, cfg):
        self.username = cfg["username"]
        self.password = cfg["password"]
        self.domain = cfg.get("domain", "sip.linphone.org")
        self.display_name = cfg.get("display_name", "Corry")
        self.transport = cfg.get("transport", "tls").lower()
        self.sock = None
        self.buffer = b""
        self.cseq = random.randint(1, 10000)
        self.call_id = uuid.uuid4().hex
        self.from_tag = uuid.uuid4().hex[:12]
        self.branch = lambda: "z9hG4bK" + uuid.uuid4().hex[:16]
        self.local_ip = "127.0.0.1"
        self.local_port = 5060
        self._send_lock = threading.Lock()
        self.registered_expires = None   # seconds granted by registrar
        self.registered_at = None        # time.time() of last 200 OK

    @property
    def aor(self):
        return f"sip:{self.username}@{self.domain}"

    def connect(self):
        port = 5061 if self.transport == "tls" else 5060
        if self.transport == "udp":
            self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            self.sock.settimeout(10)
            self.sock.connect((self.domain, port))
        else:
            raw = socket.create_connection((self.domain, port), timeout=15)
            if self.transport == "tls":
                ctx = ssl.create_default_context()
                self.sock = ctx.wrap_socket(raw, server_hostname=self.domain)
            else:
                self.sock = raw
            self.sock.settimeout(15)
        self.local_ip, self.local_port = self.sock.getsockname()[:2]
        return self

    def _via(self, branch=None):
        proto = {"tls": "TLS", "tcp": "TCP", "udp": "UDP"}[self.transport]
        self.last_branch = branch or self.branch()
        return (f"SIP/2.0/{proto} {self.local_ip}:{self.local_port};"
                f"branch={self.last_branch};rport")

    @staticmethod
    def _tag_of(header_value):
        m = re.search(r";tag=([^;>\s]+)", header_value or "")
        return m.group(1) if m else None

    def _contact(self):
        """Dialog Contact: our AOR at the proxy domain.

        The runner's local IP is unreachable from the peer, so a Contact
        of sip:user@<local-ip> makes the peer's ACK/BYE unroutable and
        the dialog dies at Timer H (~32s). The AOR routes via the
        proxy's registrar binding back over our existing connection."""
        proto = "" if self.transport == "udp" else f";transport={self.transport}"
        return f"<sip:{self.username}@{self.domain}{proto}>"

    def _register_contact(self):
        """REGISTER Contact: the actual flow endpoint. This is what the
        registrar binds the AOR to, so it must stay the local address
        the proxy sees us on (it rewrites/handles NAT from there)."""
        proto = "" if self.transport == "udp" else f";transport={self.transport}"
        return f'<sip:{self.username}@{self.local_ip}:{self.local_port}{proto}>'

    def send(self, text: str):
        data = text.encode()
        with self._send_lock:
            if self.transport == "udp":
                self.sock.send(data)
            else:
                self.sock.sendall(data)

    def receive(self, timeout=15):
        """Read one SIP message. Returns SipMessage or None on timeout."""
        self.sock.settimeout(timeout)
        deadline = time.time() + timeout
        while True:
            if b"\r\n\r\n" in self.buffer:
                head, rest = self.buffer.split(b"\r\n\r\n", 1)
                m = re.search(rb"Content-Length:\s*(\d+)", head, re.I)
                length = int(m.group(1)) if m else 0
                if len(rest) >= length:
                    raw = head + b"\r\n\r\n" + rest[:length]
                    self.buffer = rest[length:]
                    return SipMessage(raw)
            remaining = deadline - time.time()
            if remaining <= 0:
                return None
            self.sock.settimeout(remaining)
            try:
                chunk = self.sock.recv(65536)
            except (socket.timeout, TimeoutError):
                return None
            if not chunk:
                return None
            if self.transport == "udp":
                return SipMessage(chunk)
            self.buffer += chunk

    def request(self, method, uri, extra_headers=None, body="", auth=None,
                to_uri=None, to_tag=None, cseq=None,
                auth_header="Authorization", branch=None, routes=None,
                from_uri=None, from_tag=None, contact=None):
        self.cseq = cseq if cseq is not None else self.cseq + 1
        to_value = f"<{to_uri or uri}>"
        if to_tag:
            to_value += f";tag={to_tag}"
        lines = [
            f"{method} {uri} SIP/2.0",
            f"Via: {self._via(branch)}",
            "Max-Forwards: 70",
        ]
        for route in (routes or []):
            lines.append(f"Route: {route}")
        lines += [
            f'From: "{self.display_name}" <{from_uri or self.aor}>'
            f";tag={from_tag or self.from_tag}",
            f"To: {to_value}",
            f"Call-ID: {self.call_id}",
            f"CSeq: {self.cseq} {method}",
            f"Contact: {contact or self._contact()}",
            "User-Agent: CorrySIP/1.0",
        ]
        if auth:
            lines.append(f"{auth_header}: {auth}")
        for name, value in (extra_headers or {}).items():
            lines.append(f"{name}: {value}")
        if body:
            lines.append("Content-Type: application/sdp")
        lines.append(f"Content-Length: {len(body.encode())}")
        self.send("\r\n".join(lines) + "\r\n\r\n" + body)
        return self.cseq

    def _auth_for(self, challenge_value, method, uri):
        challenge = parse_digest_challenge(challenge_value)
        return digest_response(self.username, self.password, method, uri,
                               challenge, uuid.uuid4().hex[:16])

    def register(self, expires=3600):
        uri = f"sip:{self.domain}"
        self.request("REGISTER", uri, {"Expires": str(expires)},
                     to_uri=self.aor, contact=self._register_contact())
        msg = self.receive()
        if msg and msg.status in (401, 407):
            header = "www-authenticate" if msg.status == 401 else "proxy-authenticate"
            auth = self._auth_for(msg.header(header), "REGISTER", uri)
            self.request("REGISTER", uri, {"Expires": str(expires)},
                         auth=auth, to_uri=self.aor,
                         contact=self._register_contact())
            msg = self.receive()
        if msg and msg.status == 200:
            self.registered_at = time.time()
            granted = None
            m = re.search(r"expires=(\d+)", msg.header("contact"))
            if m:
                granted = int(m.group(1))
            elif msg.header("expires").isdigit():
                granted = int(msg.header("expires"))
            self.registered_expires = granted or expires
            print(f"REGISTER granted expires={self.registered_expires}s",
                  file=sys.stderr)
        return msg

    def call(self, target_user, play_wav=None, record_wav=None,
             max_seconds=180, ring_timeout=45):
        """Place a call, optionally play a WAV, record the answer. Returns dict."""
        target = target_user.strip()
        if target.lower().startswith("sip:"):
            target = target[4:]
        if "@" not in target:
            target = f"{target}@{self.domain}"
        target_uri = f"sip:{target}"

        rtp_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        rtp_sock.bind(("", 0))
        rtp_port = rtp_sock.getsockname()[1]
        public = stun_public_address(rtp_sock)
        media_ip, media_port = public if public else (self.local_ip, rtp_port)
        print(f"RTP local port {rtp_port}, advertised {media_ip}:{media_port}",
              file=sys.stderr)

        sdp = "\r\n".join([
            "v=0",
            f"o={self.username} {int(time.time())} {int(time.time())} IN IP4 {media_ip}",
            "s=Corry call",
            f"c=IN IP4 {media_ip}",
            "t=0 0",
            f"m=audio {media_port} RTP/AVP 0 8 101",
            "a=rtpmap:0 PCMU/8000",
            "a=rtpmap:8 PCMA/8000",
            "a=rtpmap:101 telephone-event/8000",
            "a=fmtp:101 0-16",
            "a=ptime:20",
            "a=sendrecv",
            "",
        ])

        self.call_id = uuid.uuid4().hex
        self.from_tag = uuid.uuid4().hex[:12]
        invite_cseq = self.request("INVITE", target_uri, body=sdp,
                                   to_uri=target_uri)
        invite_branch = self.last_branch
        auth_tried = False
        to_tag = None
        remote = None
        trace = []
        deadline = time.time() + ring_timeout
        while time.time() < deadline:
            msg = self.receive(timeout=max(1, deadline - time.time()))
            if msg is None:
                break
            if msg.status is None:
                continue  # in-dialog request from peer; ignore for now
            print(f"<- {msg.status} {msg.reason}", file=sys.stderr)
            trace.append({"status": msg.status, "reason": msg.reason,
                          "warning": msg.header("warning"),
                          "server": msg.header("server")})
            to_header = msg.header("to")
            m = re.search(r";tag=([^;>\s]+)", to_header)
            if m:
                to_tag = m.group(1)
            if msg.status in (401, 407) and not auth_tried:
                auth_tried = True
                self.request("ACK", target_uri, to_uri=target_uri,
                             to_tag=to_tag, cseq=invite_cseq,
                             branch=invite_branch)
                header = ("www-authenticate" if msg.status == 401
                          else "proxy-authenticate")
                auth = self._auth_for(msg.header(header), "INVITE", target_uri)
                invite_cseq = self.request(
                    "INVITE", target_uri, body=sdp, auth=auth,
                    to_uri=target_uri,
                    auth_header=("Proxy-Authorization" if msg.status == 407
                                 else "Authorization"))
                invite_branch = self.last_branch
                continue
            if msg.status == 200:
                remote = parse_sdp(msg.body)
                # ACK for 2xx is a new transaction (RFC 3261 13.2.2.4):
                # Request-URI = Contact from the 200, Route = Record-Route
                # reversed, CSeq = INVITE CSeq. ACKing the AOR instead
                # gets 482 Loop Detected and the peer hangs up at Timer
                # H (~32s) for lack of a valid ACK.
                remote_target = uri_of(msg.header("contact")) or target_uri
                route_set = list(reversed(record_route_set(msg)))
                saved_cseq = self.cseq
                try:
                    self.request("ACK", remote_target, to_uri=target_uri,
                                 to_tag=to_tag, cseq=invite_cseq,
                                 routes=route_set)
                finally:
                    self.cseq = saved_cseq
                print(f"SIP -> ACK host={uri_host(remote_target)} "
                      f"routes={len(route_set)} cseq={invite_cseq}",
                      file=sys.stderr)
                break
            if msg.status >= 300:
                self.request("ACK", target_uri, to_uri=target_uri,
                             to_tag=to_tag, cseq=invite_cseq,
                             branch=invite_branch)
                rtp_sock.close()
                return {"answered": False, "status": msg.status,
                        "reason": msg.reason, "from": self.aor,
                        "target": target_uri, "trace": trace}
        else:
            msg = None
        if not remote or not remote[0]:
            try:
                self.request("CANCEL", target_uri, to_uri=target_uri,
                             cseq=invite_cseq, branch=invite_branch)
            except OSError:
                pass
            rtp_sock.close()
            return {"answered": False, "status": None, "reason": "no answer"}

        remote_ip, remote_port, payloads = remote
        codec = "PCMU" if 0 in payloads or not payloads else "PCMA"
        payload_type = 0 if codec == "PCMU" else 8
        print(f"Answered. Media {remote_ip}:{remote_port} codec {codec}",
              file=sys.stderr)

        recorded = bytearray()
        stop = threading.Event()

        def recorder():
            rtp_sock.settimeout(1)
            while not stop.is_set():
                try:
                    data, _ = rtp_sock.recvfrom(2048)
                except (socket.timeout, TimeoutError):
                    continue
                except OSError:
                    break
                if len(data) > 12 and (data[1] & 0x7F) in (0, 8):
                    pt = data[1] & 0x7F
                    recorded.extend(g711_to_pcm16(
                        data[12:], "PCMU" if pt == 0 else "PCMA"))

        thread = threading.Thread(target=recorder, daemon=True)
        thread.start()

        seq = random.randint(0, 30000)
        timestamp = random.randint(0, 100000)
        ssrc = random.randint(0, 2**32 - 1)
        started = time.time()

        def send_audio(pcm: bytes):
            nonlocal seq, timestamp
            frame = 320  # 20 ms of 8 kHz 16-bit mono
            next_tick = time.time()
            for i in range(0, len(pcm), frame):
                chunk = pcm[i:i + frame]
                if len(chunk) < frame:
                    chunk += b"\x00" * (frame - len(chunk))
                payload = pcm16_to_g711(chunk, codec)
                header = struct.pack(">BBHII", 0x80, payload_type, seq,
                                     timestamp, ssrc)
                try:
                    rtp_sock.sendto(header + payload, (remote_ip, remote_port))
                except OSError:
                    break
                seq = (seq + 1) % 65536
                timestamp = (timestamp + 160) % (2**32)
                next_tick += 0.02
                delay = next_tick - time.time()
                if delay > 0:
                    time.sleep(delay)

        if play_wav:
            with wave.open(play_wav, "rb") as wav:
                assert wav.getframerate() == 8000 and wav.getnchannels() == 1 \
                    and wav.getsampwidth() == 2, "WAV must be 8kHz mono 16-bit"
                send_audio(wav.readframes(wav.getnframes()))

        # Keep sending silence so NAT bindings stay open while we listen,
        # until max_seconds or the peer hangs up (BYE).
        self.sock.settimeout(0.5)
        silence = b"\x00" * 320
        while time.time() - started < max_seconds:
            send_audio(silence)
            try:
                msg = self.receive(timeout=0.1)
            except OSError:
                msg = None
            if msg and msg.start_line.startswith("BYE"):
                print("Peer hung up.", file=sys.stderr)
                try:
                    self.respond(msg, 200, "OK")
                except OSError:
                    pass
                break

        stop.set()
        thread.join(timeout=2)
        try:
            self.request("BYE", remote_target, to_uri=target_uri,
                         to_tag=to_tag, routes=route_set)
            print(f"SIP -> BYE host={uri_host(remote_target)} "
                  f"routes={len(route_set)}", file=sys.stderr)
        except OSError:
            pass
        rtp_sock.close()

        if record_wav and recorded:
            with wave.open(record_wav, "wb") as wav:
                wav.setnchannels(1)
                wav.setsampwidth(2)
                wav.setframerate(8000)
                wav.writeframes(bytes(recorded))
        return {"answered": True, "codec": codec,
                "recorded_bytes": len(recorded),
                "duration": round(time.time() - started, 1)}


    def respond(self, invite, status, reason, body="", to_tag=None,
                extra_headers=None):
        to_value = invite.header("to")
        if to_tag and ";tag=" not in to_value:
            to_value += f";tag={to_tag}"
        lines = [f"SIP/2.0 {status} {reason}"]
        for via in invite.headers.get("via", []):
            lines.append(f"Via: {via}")
        for rr in invite.headers.get("record-route", []):
            lines.append(f"Record-Route: {rr}")
        lines += [
            f"From: {invite.header('from')}",
            f"To: {to_value}",
            f"Call-ID: {invite.header('call-id')}",
            f"CSeq: {invite.header('cseq')}",
            f"Contact: {self._contact()}",
            "User-Agent: CorrySIP/1.0",
        ]
        for name, value in (extra_headers or {}).items():
            lines.append(f"{name}: {value}")
        if body:
            lines.append("Content-Type: application/sdp")
        lines.append(f"Content-Length: {len(body.encode())}")
        text = "\r\n".join(lines) + "\r\n\r\n" + body
        self.send(text)
        return text

    def listen(self, play_wav=None, record_wav=None, wait_seconds=300,
               max_seconds=300):
        """Wait for one inbound call, answer it, play greeting, record."""
        deadline = time.time() + wait_seconds
        invite = None
        while time.time() < deadline:
            msg = self.receive(timeout=max(1, deadline - time.time()))
            if msg is None:
                break
            if msg.start_line.startswith("INVITE "):
                invite = msg
                break
            if msg.start_line.startswith("OPTIONS "):
                self.respond(msg, 200, "OK")
        if invite is None:
            return {"answered": False, "reason": "no inbound call"}
        caller = invite.header("from")
        print(f"Inbound call from {caller}", file=sys.stderr)
        remote_ip, remote_port, payloads = parse_sdp(invite.body)
        codec = "PCMU" if 0 in payloads else "PCMA"
        payload_type = 0 if codec == "PCMU" else 8

        rtp_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        rtp_sock.bind(("", 0))
        rtp_port = rtp_sock.getsockname()[1]
        public = stun_public_address(rtp_sock)
        media_ip, media_port = public if public else (self.local_ip, rtp_port)
        sdp = "\r\n".join([
            "v=0",
            f"o={self.username} {int(time.time())} {int(time.time())} IN IP4 {media_ip}",
            "s=Corry call",
            f"c=IN IP4 {media_ip}",
            "t=0 0",
            f"m=audio {media_port} RTP/AVP {payload_type} 101",
            f"a=rtpmap:{payload_type} {codec}/8000",
            "a=rtpmap:101 telephone-event/8000",
            "a=fmtp:101 0-16",
            "a=ptime:20",
            "a=sendrecv",
            "",
        ])
        to_tag = uuid.uuid4().hex[:12]
        self.respond(invite, 180, "Ringing", to_tag=to_tag)
        ok_text = self.respond(invite, 200, "OK", body=sdp, to_tag=to_tag)
        ack_received = threading.Event()

        def retransmit_200():
            # Timer G/H: resend the 200 (T1 doubling to T2) until the
            # peer's ACK arrives; give up after ~32s. Without this a
            # single lost/misrouted ACK kills the call at 32s.
            delay, elapsed = 0.5, 0.0
            while elapsed < 32 and not ack_received.is_set():
                if ack_received.wait(delay):
                    break
                elapsed += delay
                try:
                    self.send(ok_text)
                except OSError:
                    return
                print("SIP -> 200 OK retransmit (awaiting ACK)",
                      file=sys.stderr)
                delay = min(delay * 2, 4.0)
            if not ack_received.is_set():
                print("No ACK for our 200 within 32s", file=sys.stderr)

        threading.Thread(target=retransmit_200, daemon=True).start()

        recorded = bytearray()
        stop = threading.Event()

        def recorder():
            rtp_sock.settimeout(1)
            while not stop.is_set():
                try:
                    data, _ = rtp_sock.recvfrom(2048)
                except (socket.timeout, TimeoutError):
                    continue
                except OSError:
                    break
                if len(data) > 12 and (data[1] & 0x7F) in (0, 8):
                    pt = data[1] & 0x7F
                    recorded.extend(g711_to_pcm16(
                        data[12:], "PCMU" if pt == 0 else "PCMA"))

        thread = threading.Thread(target=recorder, daemon=True)
        thread.start()
        seq = random.randint(0, 30000)
        timestamp = random.randint(0, 100000)
        ssrc = random.randint(0, 2**32 - 1)
        started = time.time()

        def send_audio(pcm):
            nonlocal seq, timestamp
            frame = 320
            next_tick = time.time()
            for i in range(0, len(pcm), frame):
                chunk = pcm[i:i + frame]
                if len(chunk) < frame:
                    chunk += b"\x00" * (frame - len(chunk))
                payload = pcm16_to_g711(chunk, codec)
                header = struct.pack(">BBHII", 0x80, payload_type, seq,
                                     timestamp, ssrc)
                try:
                    rtp_sock.sendto(header + payload,
                                    (remote_ip, remote_port))
                except OSError:
                    break
                seq = (seq + 1) % 65536
                timestamp = (timestamp + 160) % (2**32)
                next_tick += 0.02
                delay = next_tick - time.time()
                if delay > 0:
                    time.sleep(delay)

        if play_wav:
            with wave.open(play_wav, "rb") as wav:
                send_audio(wav.readframes(wav.getnframes()))
        silence = b"\x00" * 320
        while time.time() - started < max_seconds:
            send_audio(silence)
            try:
                msg = self.receive(timeout=0.1)
            except OSError:
                msg = None
            if msg and msg.start_line.startswith("ACK"):
                if not ack_received.is_set():
                    print("SIP <- ACK received", file=sys.stderr)
                ack_received.set()
            if msg and msg.start_line.startswith("BYE"):
                self.respond(msg, 200, "OK")
                break
            if msg and msg.start_line.startswith("INVITE "):
                # Retransmitted INVITE (our 200 not seen yet) or
                # re-INVITE: answer 200 again with the same dialog tag.
                self.respond(msg, 200, "OK", body=sdp, to_tag=to_tag)
        stop.set()
        thread.join(timeout=2)
        rtp_sock.close()
        if record_wav and recorded:
            with wave.open(record_wav, "wb") as wav:
                wav.setnchannels(1)
                wav.setsampwidth(2)
                wav.setframerate(8000)
                wav.writeframes(bytes(recorded))
        return {"answered": True, "inbound": True, "caller": caller,
                "codec": codec, "recorded_bytes": len(recorded),
                "duration": round(time.time() - started, 1)}


def load_config(path):
    with open(path) as f:
        return json.load(f)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True)
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("register-test")
    call_p = sub.add_parser("call")
    call_p.add_argument("--play")
    call_p.add_argument("--record")
    call_p.add_argument("--max-seconds", type=int, default=180)
    call_p.add_argument("--target", help="override config target username")
    listen_p = sub.add_parser("listen")
    listen_p.add_argument("--play")
    listen_p.add_argument("--record")
    listen_p.add_argument("--wait-seconds", type=int, default=300)
    listen_p.add_argument("--max-seconds", type=int, default=300)
    args = parser.parse_args()

    cfg = load_config(args.config)
    client = SipClient(cfg).connect()
    msg = client.register()
    print(f"REGISTER -> {msg.status if msg else 'timeout'} "
          f"{msg.reason if msg else ''}", file=sys.stderr)
    if not msg or msg.status != 200:
        return 1
    if args.command == "register-test":
        print(json.dumps({"registered": True, "aor": client.aor}))
        return 0
    if args.command == "listen":
        result = client.listen(play_wav=args.play, record_wav=args.record,
                               wait_seconds=args.wait_seconds,
                               max_seconds=args.max_seconds)
        print(json.dumps(result))
        return 0 if result.get("answered") else 2
    result = client.call(args.target or cfg["target"], play_wav=args.play,
                         record_wav=args.record, max_seconds=args.max_seconds)
    print(json.dumps(result))
    return 0 if result.get("answered") else 2


if __name__ == "__main__":
    sys.exit(main())
