#!/usr/bin/env python3
"""Opus media plane for Linphone SIP relay calls.

NEW FILE (overnight workstream A). Nothing in relay.py / converse.py /
sip_client.py imports this yet; see INTEGRATION-OPUS.md for the exact
patches the integrator applies.

Why ctypes on libopus instead of a pip package:
  - opuslib (pip) is a ctypes wrapper too, but its `inband_fec` setter is
    broken (ctl_set signature bug, verified on this VM 2026-12-27) and it
    cannot do PLC (decode(None) raises TypeError). FEC + PLC are the whole
    point on a lossy runner->phone path, so opuslib is unusable as-is.
  - PyAV ('av' wheel) bundles FFmpeg+libopus but exposes no clean
    per-frame FEC/PLC control and is a ~30MB wheel.
  - Direct ctypes needs ZERO pip installs. It only needs the system
    libopus shared library, present on this VM (libopus.so.0, v1.4) and
    on GitHub ubuntu-latest runners (libopus0 ships as an ffmpeg
    dependency in the runner image; INTEGRATION-OPUS.md has a one-line
    apt fallback guard for the workflow).
  - If libopus is missing, OPUS_AVAILABLE is False and every entry point
    degrades to the existing G.711 path (choose_codec never picks opus,
    build_offer omits it). Importing this module never raises.

Media parameters (RFC 7587 / RFC 6716):
  - 48kHz mono s16 PCM internally, 20ms frames (960 samples, 1920 bytes).
  - RTP clock 48000, timestamp increment 960/frame, dynamic PT 111.
  - Encoder: APPLICATION_VOIP, 64kbps VBR, complexity 10, in-band FEC
    on with packet_loss_perc=10, DTX OFF (32k/c5/fec10 -> 48k/c8/fec15
    2026-12-28 after clarity drops; -> 64k/c10/fec10 later that day
    when the voice was disliked on out-k1cylc: bandwidth is not the
    constraint, and fec15 diverts more of the budget from the main
    stream to redundancy than the observed loss needs).
    DTX off justification: our sender emits a frame every 20ms for the
    whole call by design (silence keepalive; the stream must never stall
    or the far end / NAT binding times out). DTX would only shrink those
    silence packets to 1 byte -- bandwidth is not the constraint -- while
    risking clipped speech onsets and far-end comfort-noise artefacts
    after every pause. Keep every frame full-rate and predictable.
  - Complexity 10: ~1ms/encode worst case on a throttled core, still
    5% of the 20ms frame budget next to whisper STT on the runner.
"""
import ctypes
import ctypes.util
import random
import struct

SAMPLE_RATE = 48000
CHANNELS = 1
FRAME_MS = 20
FRAME_SAMPLES = SAMPLE_RATE * FRAME_MS // 1000      # 960
FRAME_BYTES = FRAME_SAMPLES * 2                     # 1920, s16 mono
TS_INCREMENT = FRAME_SAMPLES                        # RTP clock = 48kHz
DEFAULT_OPUS_PT = 111
TELEPHONE_EVENT_PT = 101
DEFAULT_BITRATE = 64000
DEFAULT_COMPLEXITY = 10
DEFAULT_PACKET_LOSS_PERC = 10

# libopus constants
_OPUS_APPLICATION_VOIP = 2048
_OPUS_SET_BITRATE = 4002
_OPUS_SET_VBR = 4006
_OPUS_SET_COMPLEXITY = 4010
_OPUS_SET_INBAND_FEC = 4012
_OPUS_SET_PACKET_LOSS_PERC = 4014
_OPUS_SET_DTX = 4016
_OPUS_SET_SIGNAL = 4024
_OPUS_SIGNAL_VOICE = 3001


def _load_libopus():
    """Return (lib, None) or (None, reason). Never raises."""
    candidates = []
    found = ctypes.util.find_library("opus")
    if found:
        candidates.append(found)
    candidates += ["libopus.so.0", "libopus.so", "libopus.dylib",
                   "opus.dll"]
    errors = []
    for name in candidates:
        try:
            lib = ctypes.CDLL(name)
        except OSError as exc:
            errors.append(f"{name}: {exc}")
            continue
        try:
            lib.opus_get_version_string.restype = ctypes.c_char_p
            version = lib.opus_get_version_string().decode(
                "utf-8", "replace")
            lib.opus_encoder_create.restype = ctypes.c_void_p
            lib.opus_encoder_create.argtypes = [
                ctypes.c_int, ctypes.c_int, ctypes.c_int,
                ctypes.POINTER(ctypes.c_int)]
            lib.opus_decoder_create.restype = ctypes.c_void_p
            lib.opus_decoder_create.argtypes = [
                ctypes.c_int, ctypes.c_int, ctypes.POINTER(ctypes.c_int)]
            lib.opus_encode.restype = ctypes.c_int
            lib.opus_encode.argtypes = [
                ctypes.c_void_p, ctypes.c_char_p, ctypes.c_int,
                ctypes.c_char_p, ctypes.c_int]
            lib.opus_decode.restype = ctypes.c_int
            lib.opus_decode.argtypes = [
                ctypes.c_void_p, ctypes.c_char_p, ctypes.c_int,
                ctypes.c_char_p, ctypes.c_int, ctypes.c_int]
            # opus_encoder_ctl is variadic: declare only the fixed args.
            lib.opus_encoder_ctl.restype = ctypes.c_int
            lib.opus_encoder_ctl.argtypes = [ctypes.c_void_p, ctypes.c_int]
            lib.opus_encoder_destroy.argtypes = [ctypes.c_void_p]
            lib.opus_decoder_destroy.argtypes = [ctypes.c_void_p]
        except AttributeError as exc:
            errors.append(f"{name}: missing symbol {exc}")
            continue
        return lib, version
    return None, "; ".join(errors) or "libopus not found"


_LIB, _LIB_INFO = _load_libopus()
OPUS_AVAILABLE = _LIB is not None
OPUS_VERSION = _LIB_INFO if OPUS_AVAILABLE else None
OPUS_UNAVAILABLE_REASON = None if OPUS_AVAILABLE else _LIB_INFO


class OpusUnavailable(RuntimeError):
    pass


def _require():
    if not OPUS_AVAILABLE:
        raise OpusUnavailable(
            f"libopus unavailable ({OPUS_UNAVAILABLE_REASON}); "
            "fall back to G.711")


class OpusEncoder:
    """48kHz mono s16 -> Opus packets, one 20ms frame per encode()."""

    def __init__(self, bitrate=DEFAULT_BITRATE,
                 complexity=DEFAULT_COMPLEXITY, fec=True,
                 packet_loss_perc=DEFAULT_PACKET_LOSS_PERC, dtx=False):
        _require()
        err = ctypes.c_int(0)
        self._state = _LIB.opus_encoder_create(
            SAMPLE_RATE, CHANNELS, _OPUS_APPLICATION_VOIP,
            ctypes.byref(err))
        if not self._state or err.value != 0:
            raise OpusUnavailable(f"opus_encoder_create failed: {err.value}")
        self.bitrate = bitrate
        for req, val in ((_OPUS_SET_BITRATE, bitrate),
                         (_OPUS_SET_VBR, 1),
                         (_OPUS_SET_COMPLEXITY, complexity),
                         (_OPUS_SET_INBAND_FEC, 1 if fec else 0),
                         (_OPUS_SET_PACKET_LOSS_PERC, packet_loss_perc),
                         (_OPUS_SET_DTX, 1 if dtx else 0),
                         (_OPUS_SET_SIGNAL, _OPUS_SIGNAL_VOICE)):
            rc = _LIB.opus_encoder_ctl(
                ctypes.c_void_p(self._state), req, ctypes.c_int(val))
            if rc != 0:
                raise OpusUnavailable(f"opus_encoder_ctl {req}={val}: {rc}")
        self._out = ctypes.create_string_buffer(4000)

    def encode(self, pcm48: bytes) -> bytes:
        """Encode exactly one 20ms frame (1920 bytes s16 mono 48kHz)."""
        if len(pcm48) != FRAME_BYTES:
            raise ValueError(
                f"need {FRAME_BYTES} bytes (20ms 48k s16 mono), "
                f"got {len(pcm48)}")
        n = _LIB.opus_encode(ctypes.c_void_p(self._state), pcm48,
                             FRAME_SAMPLES, self._out, len(self._out))
        if n < 0:
            raise OpusUnavailable(f"opus_encode failed: {n}")
        return self._out.raw[:n]

    def close(self):
        if getattr(self, "_state", None):
            _LIB.opus_encoder_destroy(ctypes.c_void_p(self._state))
            self._state = None

    def __del__(self):
        try:
            self.close()
        except Exception:
            pass


class OpusDecoder:
    """Opus packets -> 48kHz mono s16 PCM, with FEC recovery and PLC."""

    def __init__(self):
        _require()
        err = ctypes.c_int(0)
        self._state = _LIB.opus_decoder_create(
            SAMPLE_RATE, CHANNELS, ctypes.byref(err))
        if not self._state or err.value != 0:
            raise OpusUnavailable(f"opus_decoder_create failed: {err.value}")
        self._out = ctypes.create_string_buffer(FRAME_BYTES)

    def _decode(self, packet, decode_fec):
        n = _LIB.opus_decode(
            ctypes.c_void_p(self._state),
            packet if packet else None, len(packet) if packet else 0,
            self._out, FRAME_SAMPLES, 1 if decode_fec else 0)
        if n < 0:
            raise OpusUnavailable(f"opus_decode failed: {n}")
        pcm = self._out.raw[:n * 2]
        if len(pcm) < FRAME_BYTES:      # short frame (e.g. 10ms packet)
            pcm += b"\x00" * (FRAME_BYTES - len(pcm))
        return pcm

    def decode(self, packet: bytes) -> bytes:
        """Decode one packet -> 1920 bytes PCM (zero-padded if short)."""
        return self._decode(packet, False)

    def decode_fec(self, next_packet: bytes) -> bytes:
        """Recover the LOST frame preceding next_packet from its in-band
        FEC (LBRR) data. Call this BEFORE decode(next_packet)."""
        return self._decode(next_packet, True)

    def plc(self) -> bytes:
        """Packet-loss concealment: synthesise one 20ms frame."""
        return self._decode(None, False)

    def close(self):
        if getattr(self, "_state", None):
            _LIB.opus_decoder_destroy(ctypes.c_void_p(self._state))
            self._state = None

    def __del__(self):
        try:
            self.close()
        except Exception:
            pass


# ---------------------------------------------------------------- RTP --

class RtpPacketizer:
    """Build RTP packets for one outbound stream.

    Marker bit: set marker=True on the first frame of a talkspurt (first
    speech frame after silence). With our continuous-silence sender the
    timestamp never jumps, but Linphone uses the marker to reset its
    jitter buffer / end comfort-noise, so speech onsets should carry it.
    """

    def __init__(self, payload_type=DEFAULT_OPUS_PT, ssrc=None,
                 seq=None, timestamp=None,
                 ts_increment=TS_INCREMENT):
        self.payload_type = payload_type
        self.ssrc = random.randint(0, 2**32 - 1) if ssrc is None else ssrc
        self.seq = random.randint(0, 30000) if seq is None else seq
        self.timestamp = (random.randint(0, 100000)
                          if timestamp is None else timestamp)
        self.ts_increment = ts_increment

    def packetize(self, payload: bytes, marker=False) -> bytes:
        header = struct.pack(
            ">BBHII", 0x80,
            (0x80 if marker else 0x00) | (self.payload_type & 0x7F),
            self.seq & 0xFFFF, self.timestamp & 0xFFFFFFFF, self.ssrc)
        self.seq = (self.seq + 1) % 65536
        self.timestamp = (self.timestamp + self.ts_increment) % (2**32)
        return header + payload


def parse_rtp(data: bytes):
    """Parse an RTP packet -> dict or None. Handles CSRC list, header
    extension and padding (Linphone may send extensions)."""
    if len(data) < 12 or (data[0] >> 6) != 2:
        return None
    has_padding = bool(data[0] & 0x20)
    has_ext = bool(data[0] & 0x10)
    cc = data[0] & 0x0F
    marker = bool(data[1] & 0x80)
    pt = data[1] & 0x7F
    seq, ts, ssrc = struct.unpack(">HII", data[2:12])
    offset = 12 + 4 * cc
    if has_ext:
        if len(data) < offset + 4:
            return None
        ext_words = struct.unpack(">H", data[offset + 2:offset + 4])[0]
        offset += 4 + 4 * ext_words
    if offset > len(data):
        return None
    payload = data[offset:]
    if has_padding and payload:
        pad = payload[-1]
        if 0 < pad <= len(payload):
            payload = payload[:-pad]
    return {"pt": pt, "seq": seq, "timestamp": ts, "ssrc": ssrc,
            "marker": marker, "payload": payload}


class JitterBuffer:
    """Reordering jitter buffer with FEC recovery + PLC.

    Playout model (matches converse.Call's recorder/VAD threads):
      - recorder thread: push(seq, payload) for every RTP packet.
      - a playout tick every 20ms: frame = get_frame(); if frame is not
        None, hand the 48k PCM to VAD/STT.
    Playout starts once `depth_frames` packets are buffered (default 4 =
    80ms reorder window, inside the 60-100ms target). After that each
    tick produces exactly one frame: decoded packet if present, else FEC
    recovery from the next packet if present, else PLC. Output therefore
    never time-compresses speech and never stalls mid-utterance.
    flush() marks end-of-stream (call ended): get_frame() then drains
    what remains and returns None past the highest sequence seen, instead
    of PLC-ing forever.

    The decoder is duck-typed (decode/decode_fec/plc) so tests can use a
    fake when libopus is absent.
    """

    def __init__(self, decoder, depth_frames=4, max_buffered=100):
        self.decoder = decoder
        self.depth_frames = depth_frames
        self.max_buffered = max_buffered
        self._buf = {}            # extended seq -> payload
        self._next = None         # extended seq to play next
        self._highest = None      # highest extended seq seen
        self._started = False
        self._flushed = False
        self.stats = {"received": 0, "duplicates": 0, "late": 0,
                      "reordered": 0, "decoded": 0, "fec_recovered": 0,
                      "plc_frames": 0, "lost": 0, "overflow_dropped": 0,
                      "resyncs": 0, "starved_ticks": 0}

    def _extend(self, seq):
        """Unwrap a 16-bit seq near the highest seen (handles wrap)."""
        if self._highest is None:
            return seq
        base = self._highest & ~0xFFFF
        cand = base | seq
        if cand < self._highest - 32768:
            cand += 65536
        elif cand > self._highest + 32768:
            cand -= 65536
        return cand

    def push(self, seq: int, payload: bytes):
        ext = self._extend(seq & 0xFFFF)
        self.stats["received"] += 1
        if self._next is not None and ext < self._next:
            self.stats["late"] += 1
            return
        if ext in self._buf:
            self.stats["duplicates"] += 1
            return
        if self._highest is not None and ext < self._highest:
            self.stats["reordered"] += 1
        if self._next is None:
            self._next = ext
        if self._highest is None or ext > self._highest:
            self._highest = ext
        if len(self._buf) >= self.max_buffered:
            self.stats["overflow_dropped"] += 1
            return
        self._buf[ext] = payload

    def flush(self):
        self._flushed = True
        self._started = True

    def get_frame(self):
        """One 20ms PCM frame, or None if playout hasn't started / drained."""
        if self._next is None:
            return None
        if not self._started:
            if len(self._buf) < self.depth_frames and not self._flushed:
                return None
            self._started = True
        if self._highest is not None and self._next > self._highest:
            # Starved: sender is silent (DTX) or packets are still in
            # flight. NEVER PLC-advance past the highest seq seen —
            # doing so races playout ahead of the sender and every
            # real packet after that is dropped as "late" forever
            # (live 2026-12-28 out-xb47m7: received=11760 late=11706
            # decoded=54, owner speech never reached VAD/STT).
            # Return None; _playout simply waits for the next packet.
            self.stats["starved_ticks"] += 1
            return None
        if self._buf and self._next not in self._buf:
            oldest = min(self._buf)
            if oldest - self._next > 25:
                # Gap >0.5s (DTX seq jump / long loss burst): resync
                # to the oldest buffered packet instead of PLC-ing
                # half a second of fake audio into VAD/STT.
                self.stats["lost"] += oldest - self._next
                self.stats["resyncs"] += 1
                self._next = oldest
        payload = self._buf.pop(self._next, None)
        if payload is not None:
            self._next += 1
            self.stats["decoded"] += 1
            return self.decoder.decode(payload)
        # Missing frame: try FEC from the following packet first.
        self.stats["lost"] += 1
        nxt = self._buf.get(self._next + 1)
        self._next += 1
        if nxt is not None:
            try:
                pcm = self.decoder.decode_fec(nxt)
                self.stats["fec_recovered"] += 1
                return pcm
            except Exception:
                pass
        self.stats["plc_frames"] += 1
        return self.decoder.plc()


# ---------------------------------------------------------------- SDP --

def opus_fmtp(pt=DEFAULT_OPUS_PT, bitrate=DEFAULT_BITRATE):
    # RFC 7587: rtpmap channels MUST be 2 for opus even when mono; the
    # stereo=0 fmtp asks the peer to send mono. useinbandfec=1 asks the
    # peer to enable FEC toward us; maxaveragebitrate caps their rate.
    # maxplaybackrate/sprop-maxcapturerate: explicitly allow fullband
    # both ways; some endpoints otherwise cap playback bandwidth.
    return (f"a=fmtp:{pt} minptime=10;useinbandfec=1;"
            f"maxaveragebitrate={bitrate};maxplaybackrate=48000;"
            f"sprop-maxcapturerate=48000;stereo=0;sprop-stereo=0")


def audio_media_lines(port, opus_pt=DEFAULT_OPUS_PT, include_opus=True,
                      chosen=None):
    """m=audio block lines.

    Offer (chosen=None): opus first (preference order), then PCMU, PCMA,
    telephone-event -- `m=audio <port> RTP/AVP 111 0 8 101`.
    Answer (chosen=(name, pt)): only the chosen codec + telephone-event,
    using the OFFERER's payload-type numbers (RFC 3264: the answer must
    reuse the offer's PT mapping; if Linphone offered opus as PT 96, we
    answer and send PT 96, not 111).
    """
    lines = []
    if chosen is not None:
        name, pt = chosen
        lines.append(f"m=audio {port} RTP/AVP {pt} {TELEPHONE_EVENT_PT}")
        if name == "opus":
            lines.append(f"a=rtpmap:{pt} opus/48000/2")
            lines.append(opus_fmtp(pt))
        else:
            lines.append(f"a=rtpmap:{pt} {name}/8000")
    else:
        pts = ([opus_pt] if include_opus else []) + [0, 8]
        lines.append(
            f"m=audio {port} RTP/AVP "
            + " ".join(str(p) for p in pts + [TELEPHONE_EVENT_PT]))
        if include_opus:
            lines.append(f"a=rtpmap:{opus_pt} opus/48000/2")
            lines.append(opus_fmtp(opus_pt))
        lines.append("a=rtpmap:0 PCMU/8000")
        lines.append("a=rtpmap:8 PCMA/8000")
    lines.append(f"a=rtpmap:{TELEPHONE_EVENT_PT} telephone-event/8000")
    lines.append(f"a=fmtp:{TELEPHONE_EVENT_PT} 0-16")
    lines.append("a=ptime:20")
    lines.append("a=sendrecv")
    return lines


def build_sdp(username, ip, port, opus_pt=DEFAULT_OPUS_PT,
              include_opus=None, chosen=None, session_name="Muse call"):
    """Full SDP body. include_opus=None -> OPUS_AVAILABLE (graceful
    degradation: no libopus, no opus in the offer, call still works)."""
    if include_opus is None:
        include_opus = OPUS_AVAILABLE
    import time
    now = int(time.time())
    lines = ["v=0", f"o={username} {now} {now} IN IP4 {ip}",
             f"s={session_name}", f"c=IN IP4 {ip}", "t=0 0"]
    lines += audio_media_lines(port, opus_pt=opus_pt,
                               include_opus=include_opus, chosen=chosen)
    return "\r\n".join(lines + [""])


def parse_sdp_audio(body: str):
    """Parse an SDP body -> {ip, port, codecs:[{pt,name,rate,channels,
    fmtp}]} in m=audio preference order, or None if no audio section.
    Static PTs 0/8 are recognised even without rtpmap (RFC 3551)."""
    if not body:
        return None
    ip = None
    port = None
    pts = []
    rtpmap = {}
    fmtp = {}
    in_audio = False
    for raw in body.replace("\r\n", "\n").split("\n"):
        line = raw.strip()
        if line.startswith("c=IN IP4 "):
            ip = line.split()[-1]
        elif line.startswith("m="):
            in_audio = line.startswith("m=audio ")
            if in_audio:
                parts = line.split()
                try:
                    port = int(parts[1])
                except (IndexError, ValueError):
                    return None
                for tok in parts[3:]:
                    try:
                        pts.append(int(tok))
                    except ValueError:
                        pass
        elif in_audio and line.startswith("a=rtpmap:"):
            rest = line[len("a=rtpmap:"):]
            pt_s, _, enc = rest.partition(" ")
            fields = enc.strip().split("/")
            try:
                rtpmap[int(pt_s)] = {
                    "name": fields[0].lower(),
                    "rate": int(fields[1]) if len(fields) > 1 else None,
                    "channels": int(fields[2]) if len(fields) > 2 else 1,
                }
            except ValueError:
                continue
        elif in_audio and line.startswith("a=fmtp:"):
            rest = line[len("a=fmtp:"):]
            pt_s, _, params = rest.partition(" ")
            try:
                fmtp[int(pt_s)] = params.strip()
            except ValueError:
                continue
    if port is None:
        return None
    static = {0: ("pcmu", 8000), 8: ("pcma", 8000)}
    codecs = []
    for pt in pts:
        info = rtpmap.get(pt)
        if info:
            codecs.append({"pt": pt, "name": info["name"],
                           "rate": info["rate"],
                           "channels": info["channels"],
                           "fmtp": fmtp.get(pt, "")})
        elif pt in static:
            name, rate = static[pt]
            codecs.append({"pt": pt, "name": name, "rate": rate,
                           "channels": 1, "fmtp": fmtp.get(pt, "")})
    return {"ip": ip, "port": port, "codecs": codecs}


def choose_codec(parsed, opus_available=None):
    """Pick (name, pt) from a parsed peer SDP: opus > PCMU > PCMA.
    name is 'opus' | 'PCMU' | 'PCMA' (matching converse.Call.codec).
    Returns None if nothing we support was offered/answered.
    For an ANSWER, the peer lists only what they accepted -- if opus is
    absent there, they chose G.711 and we must send G.711."""
    if opus_available is None:
        opus_available = OPUS_AVAILABLE
    if not parsed:
        return None
    by_name = {}
    for c in parsed["codecs"]:
        by_name.setdefault(c["name"], c)
    if opus_available and "opus" in by_name:
        return ("opus", by_name["opus"]["pt"])
    if "pcmu" in by_name:
        return ("PCMU", by_name["pcmu"]["pt"])
    if "pcma" in by_name:
        return ("PCMA", by_name["pcma"]["pt"])
    return None


# ----------------------------------------------------------- resample --

def _samples(pcm: bytes):
    n = len(pcm) // 2
    return list(struct.unpack(f"<{n}h", pcm[:n * 2]))


def _pack(samples) -> bytes:
    clipped = [max(-32768, min(32767, int(round(s)))) for s in samples]
    return struct.pack(f"<{len(clipped)}h", *clipped) if clipped else b""


def _fir_coeffs(half_taps=16, cutoff=0.92):
    """Blackman windowed-sinc lowpass, 2*half_taps+1 taps, DC gain 1."""
    import math
    coeffs = []
    for k in range(-half_taps, half_taps + 1):
        x = k * cutoff
        sinc = 1.0 if abs(x) < 1e-9 else math.sin(math.pi * x) / (math.pi * x)
        t = k / half_taps
        win = (0.42 - 0.5 * math.cos(math.pi * (t + 1))
               + 0.08 * math.cos(2 * math.pi * (t + 1)))
        coeffs.append(sinc * win)
    total = sum(coeffs)
    return [c / total for c in coeffs]


def _interp(src, pos, half_taps=8, cutoff=0.92):
    """Windowed-sinc interpolation at fractional index pos (pure
    python fallback; numpy path below is the normal one). Linear
    interpolation (the old upsample) rolls off sibilance and leaves
    imaging: 36dB SNR vs a soxr reference on reply-out-k1cylc-1."""
    import math
    lo = int(math.floor(pos))
    acc = wsum = 0.0
    n = len(src)
    for k in range(lo - half_taps + 1, lo + half_taps + 1):
        x = (pos - k) * cutoff
        t = (pos - k) / half_taps
        if abs(t) >= 1.0:
            continue
        win = (0.42 - 0.5 * math.cos(math.pi * (t + 1))
               + 0.08 * math.cos(2 * math.pi * (t + 1)))
        w = (1.0 if abs(x) < 1e-9
             else math.sin(math.pi * x) / (math.pi * x)) * win
        idx = 0 if k < 0 else (n - 1 if k >= n else k)
        acc += src[idx] * w
        wsum += w
    return acc / wsum if wsum else 0.0


def upsample(pcm: bytes, src_rate: int, dst_rate: int = SAMPLE_RATE) -> bytes:
    """Windowed-sinc upsample (24k TTS -> 48k opus, 8k assets -> 48k).
    Same output length as the old linear version (len * ratio).
    Numpy FIR when available (runner has it for STT/AEC): a 0.3s
    chunk resamples in ~1ms, vs ~0.4s for a naive python kernel --
    chunk 0 latency must not pay for clarity."""
    if src_rate == dst_rate:
        return pcm
    src = _samples(pcm)
    if not src:
        return b""
    ratio = dst_rate / src_rate
    try:
        import numpy as np
        x = np.asarray(src, dtype=np.float64)
        if ratio == int(ratio):
            r = int(ratio)
            up = np.zeros(len(x) * r)
            up[::r] = x
            # cutoff in output-rate terms: keep src band, kill images
            coeffs = np.asarray(_fir_coeffs(16 * r, 0.92 / r)) * r
            y = np.convolve(np.pad(up, len(coeffs) // 2, mode="edge"),
                            coeffs, mode="valid")
            return _pack(y[:len(x) * r].tolist())
    except Exception:  # noqa: BLE001 - fall through to python kernel
        pass
    if ratio == 2.0:
        out = [0.0] * (len(src) * 2)
        out[0::2] = src
        for i in range(len(src)):
            out[2 * i + 1] = _interp(src, i + 0.5)
        return _pack(out)
    return _pack([_interp(src, i / ratio)
                  for i in range(int(len(src) * ratio))])


def downsample(pcm: bytes, src_rate: int, dst_rate: int) -> bytes:
    """Decimate with a windowed-sinc anti-alias filter (48k -> 16k
    whisper, 24k/48k -> 8k G.711). The old box average aliases HF
    back into the voice band as harshness. Integer ratios only."""
    if src_rate == dst_rate:
        return pcm
    if src_rate % dst_rate:
        raise ValueError(f"non-integer ratio {src_rate}->{dst_rate}")
    factor = src_rate // dst_rate
    src = _samples(pcm)
    try:
        import numpy as np
        coeffs = np.asarray(_fir_coeffs(16 * factor, 0.92 / factor))
        x = np.asarray(src, dtype=np.float64)
        y = np.convolve(np.pad(x, len(coeffs) // 2, mode="edge"),
                        coeffs, mode="valid")
        return _pack(y[::factor][:len(src) // factor].tolist())
    except Exception:  # noqa: BLE001
        return _pack([_interp(src, i * factor, cutoff=0.92 / factor)
                      for i in range(len(src) // factor)])


def apply_gain_db(pcm: bytes, gain_db=3.0, ceiling=30000) -> bytes:
    """Fixed presence gain with soft-knee limiting. TTS replies land
    at -17..-19dBFS RMS (reply-out-k1cylc-*, 2026-12-28 samples),
    quiet next to greetings (-15.4dBFS); +3dB with tanh soft-clip
    above the knee lifts level without hard clipping peaks."""
    import math
    if not pcm or gain_db == 0:
        return pcm
    g = 10 ** (gain_db / 20.0)
    knee = ceiling * 0.75
    out = []
    for v in _samples(pcm):
        x = v * g
        ax = abs(x)
        if ax > knee:
            x = math.copysign(
                knee + (ceiling - knee) * math.tanh(
                    (ax - knee) / (ceiling - knee)), x)
        out.append(x)
    return _pack(out)


class RunningGainNormalizer:
    """Streaming loudness normalizer (zero lookahead) with soft-knee
    limiting so consecutive turns/greetings stay within ~+-1 dB of
    target RMS instead of drifting by ~3 dB with fixed gain."""

    def __init__(self, target_dbfs=-16.0, min_gain_db=-12.0,
                 max_gain_db=9.0, ceiling=30000, alpha=0.35,
                 silence_rms=150.0):
        self.target_rms = 32768.0 * (10.0 ** (target_dbfs / 20.0))
        self.min_gain = 10.0 ** (min_gain_db / 20.0)
        self.max_gain = 10.0 ** (max_gain_db / 20.0)
        self.ceiling = ceiling
        self.alpha = alpha
        self.silence_rms = silence_rms
        self._gain = 1.0

    def reset(self):
        self._gain = 1.0

    def process(self, pcm: bytes) -> bytes:
        import math
        if not pcm:
            return pcm
        samples = _samples(pcm)
        if not samples:
            return b""
        rms = math.sqrt(sum(s * s for s in samples) / len(samples))
        if rms >= self.silence_rms:
            desired = self.target_rms / rms
            desired = max(self.min_gain, min(self.max_gain, desired))
            self._gain = (1.0 - self.alpha) * self._gain + self.alpha * desired
        g = self._gain
        knee = self.ceiling * 0.75
        out = []
        for v in samples:
            x = v * g
            ax = abs(x)
            if ax > knee:
                x = math.copysign(
                    knee + (self.ceiling - knee) * math.tanh(
                        (ax - knee) / (self.ceiling - knee)), x)
            out.append(x)
        return _pack(out)


def pcm48_to_16k(pcm48: bytes) -> bytes:
    """48k -> 16k: feed whisper directly (better STT than the current
    8k -> fake-16k upsample; the 4-8kHz band is real speech energy)."""
    return downsample(pcm48, 48000, 16000)


def pcm48_to_8k(pcm48: bytes) -> bytes:
    return downsample(pcm48, 48000, 8000)


def pcm8k_to_48k(pcm8k: bytes) -> bytes:
    return upsample(pcm8k, 8000, 48000)
