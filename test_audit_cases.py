#!/usr/bin/env python3
"""Audit proof cases (Workstream E, 2026-12-27). OFFLINE: no network,
no SIP call, no MQTT broker. Real converse.Call VAD/sender/recorder
threads + real relay.serve/collect_combined/RelayBus, fake SIP client,
loopback UDP capture.

Run: python3 test_audit_cases.py
PASS  = behaviour matches the acceptance bar (continuous listening,
        barge-in <0.5s, echo rejected, queued speech combined).
The 4 former XFAILs (quiet barge-in, loud echo, +350ms echo, short
"haan") were closed 2026-12-28 by real AEC (aec.py: SpeexDSP/FDAF +
far-end reference + unexplained-energy VAD); those cases now use
realistic speech/echo signals (the old square-wave frames made echo
and speech literally identical waveforms) and must PASS.  Zero XFAIL.
FAIL = unexpected regression.  Exit 1 only on FAIL/XPASS.
"""
import json
import os
import queue
import socket
import struct
import sys
import threading
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
os.environ.setdefault("GITHUB_TOKEN", "audit-sim")
import relay  # noqa: E402
import converse  # noqa: E402
from converse import Call  # noqa: E402
from sip_client import (SipClient, SipMessage, digest_response,  # noqa: E402
                        g711_to_pcm16, parse_sdp, stun_public_address)

RESULTS = []  # (status, name, detail)


def record(name, ok, detail="", xfail=False):
    if xfail:
        status = "XPASS" if ok else "XFAIL"
    else:
        status = "PASS" if ok else "FAIL"
    RESULTS.append((status, name, detail))
    print(f"{status}: {name} {detail}", flush=True)


class FakeSip:
    aor = "sip:agent@sip.linphone.org"
    from_tag = "ourtag"
    local_ip = "127.0.0.1"
    domain = "sip.linphone.org"
    username = "agent"
    registered_at = None
    registered_expires = None

    def __init__(self):
        self.cseq = 100
        self.call_id = "dialog-call-id"
        self.sent = []

    def send(self, text):
        self.sent.append(text)

    def receive(self, timeout=0.2):
        time.sleep(min(timeout, 0.05))
        return None

    def request(self, method, uri, headers=None, body="", **kw):
        self.cseq = kw.get("cseq") or self.cseq + 1
        self.sent.append(f"{method} {uri} call-id={self.call_id} "
                         f"cseq={self.cseq}")
        return self.cseq

    def respond(self, msg, status, reason, **kw):
        self.sent.append(f"{status} {reason}")
        return "SIP/2.0 200 OK\r\nContent-Length: 0\r\n\r\n"

    def _auth_for(self, *a):
        return "Digest x"

    def _register_contact(self):
        return "<sip:agent@127.0.0.1:5061>"


def frame(amp):
    return struct.pack("<160h", *([amp, -amp] * 80))


class FakeRtpSocket:
    """Loopback UDP send is blocked in this sandbox; capture instead.
    Sender/recorder/VAD logic under test is the real code."""
    def __init__(self):
        self.packets = []          # (monotonic_t, bytes) sent
        self.incoming = queue.Queue()
        self.timeout = 1
    def bind(self, addr):
        pass
    def getsockname(self):
        return ("127.0.0.1", 40000)
    def settimeout(self, t):
        self.timeout = t
    def sendto(self, data, addr):
        if addr[0] is None or addr[1] is None:
            raise TypeError("sendto(): AF_INET address must be tuple")
        self.packets.append((time.monotonic(), data))
        return len(data)
    def recvfrom(self, n):
        try:
            return self.incoming.get(timeout=self.timeout), ("127.0.0.1", 5000)
        except queue.Empty:
            raise socket.timeout()
    def close(self):
        pass


def make_call(remote=("127.0.0.1", 9), vad=False, sender=False):
    call = Call(FakeSip(), remote[0], remote[1], "PCMU")
    call.rtp.close()
    call.rtp = FakeRtpSocket()
    call._started = True  # manual threads; never start _sip_watcher
    if vad:
        threading.Thread(target=call._vad, daemon=True).start()
    if sender:
        threading.Thread(target=call._sender, daemon=True).start()
    return call


def feed(call, amp, seconds, realtime=True):
    n = int(seconds / 0.02)
    start = time.monotonic()
    for i in range(n):
        call._packets.put((time.time(), frame(amp)))
        if realtime:
            delay = start + (i + 1) * 0.02 - time.monotonic()
            if delay > 0:
                time.sleep(delay)


def wait_utterance(call, timeout=2.0):
    try:
        return call._utterances.get(timeout=timeout)
    except queue.Empty:
        return None


def drain(call):
    items = []
    while True:
        try:
            items.append(call._utterances.get_nowait())
        except queue.Empty:
            return items



# ------------------------------------------------- realistic AEC signals
def speech_like(seconds, f0base, rms, seed=1):
    """Voiced speech-like 8kHz signal (harmonic stack, syllabic env)."""
    import math as _math
    import random as _random
    rng = _random.Random(seed)
    out = []
    phase = 0.0
    n = int(seconds * 8000)
    for i in range(n):
        t = i / 8000
        f0 = f0base * (1 + 0.12 * _math.sin(2 * _math.pi * 0.6 * t + seed))
        phase += 2 * _math.pi * f0 / 8000
        x = sum(_math.sin(h * phase + h * 0.4) / h ** 0.9
                for h in range(1, 10))
        env = 0.55 + 0.45 * _math.sin(2 * _math.pi * 2.7 * t + seed) ** 2
        out.append(x * env + 0.04 * rng.gauss(0, 1) * env)
    cur = _math.sqrt(sum(v * v for v in out) / len(out))
    return [v * rms / cur for v in out]


def echo_of(far, delay_ms, rms):
    """Speakerphone echo: delay + reverb taps + tanh soft clipping."""
    import math as _math
    y = [0.0] * len(far)
    for ms, a in ((0, 1.0), (25, 0.25), (60, 0.12), (110, 0.05)):
        s = int((delay_ms + ms) * 8)
        for i in range(s, len(far)):
            y[i] += a * far[i - s]
    cur = _math.sqrt(sum(v * v for v in y) / len(y)) or 1.0
    y = [_math.tanh(0.6 * v / cur) for v in y]
    cur = _math.sqrt(sum(v * v for v in y) / len(y)) or 1.0
    return [v * rms / cur for v in y]


def to_pcm(samples):
    return struct.pack(f"<{len(samples)}h",
                       *[max(-32768, min(32767, int(v))) for v in samples])


def feed_signal(call, samples):
    start = time.monotonic()
    wall = time.time()
    for i in range(0, len(samples) - 159, 160):
        call._packets.put((wall + (i + 160) / 8000,
                           to_pcm(samples[i:i + 160])))
        delay = start + (i // 160 + 1) * 0.02 - time.monotonic()
        if delay > 0:
            time.sleep(delay)


def playback_signal(seconds=6.0, seed=1):
    call = make_call(vad=True, sender=True)
    far = speech_like(seconds, 120, 4500, seed=seed)
    done = threading.Event()
    result = {}
    def play():
        t0 = time.time()
        call.send_pcm(to_pcm(far))
        result["returned_after"] = time.time() - t0
        done.set()
    threading.Thread(target=play, daemon=True).start()
    time.sleep(0.4)  # playback underway
    return call, done, result, far


def sim_aec(far, near):
    """Deterministic AEC/VAD sim on a scheduled timeline (no sender
    thread jitter): far frames into the reference ring, near packets
    with scheduled timestamps, fed at 10x realtime."""
    call = make_call(vad=True, sender=False)
    base = time.time()
    call.speaking.set()
    call._speaking_until = base + len(far) / 8000
    for i in range(0, len(near) - 159, 160):
        if i + 160 <= len(far):
            call._far_ring.push(base + i / 8000,
                                to_pcm(far[i:i + 160]), 8000)
        call._packets.put((base + (i + 160) / 8000,
                           to_pcm(near[i:i + 160])))
        time.sleep(0.002)
    for j in range(40):
        call._packets.put((base + len(near) / 8000 + (j + 1) * 0.02,
                           to_pcm([0.0] * 160)))
    deadline = time.time() + 10
    while time.time() < deadline and not call._packets.empty():
        time.sleep(0.02)
    time.sleep(0.9)
    items = drain(call)
    interrupted = call._interrupt.is_set()
    call.stop.set(); call.rtp.close()
    return interrupted, items

# ---------------------------------------------------------------- VAD core
def case_speech_during_wait():
    call = make_call(vad=True)
    feed(call, 3000, 1.0)          # speech while "waiting for reply"
    t_end = time.time()
    item = wait_utterance(call, 2)
    emit_latency = time.time() - t_end
    record("speech during wait is queued as utterance", item is not None,
           f"(bytes={len(item[0]) if item else 0})")
    record("endpoint latency after speech end <0.95s",
           item is not None and emit_latency < 0.95,
           f"({emit_latency:.2f}s; SILENCE_END=0.65)")
    call.stop.set(); call.rtp.close()


def case_silence_and_short():
    call = make_call(vad=True)
    feed(call, 0, 1.5)
    record("silence produces no utterance", wait_utterance(call, 0.8) is None)
    feed_signal(call, speech_like(0.24, 200, 2500, seed=7))  # "haan"
    feed(call, 0, 0.8)
    item = wait_utterance(call, 1.0)
    record("short answer (0.24s 'haan') is kept", item is not None,
           "(AEC voiced-confidence gates MIN_SPEECH 0.20)")
    call.stop.set(); call.rtp.close()


def case_noise_floor_poisoning():
    call = make_call(vad=True)
    feed(call, 250, 4.0, realtime=False)   # steady fan/traffic noise
    time.sleep(0.3)                        # let VAD adapt floor
    feed(call, 500, 0.8)                   # quiet-but-clear speech
    feed(call, 0, 0.8)
    item = wait_utterance(call, 1.0)
    record("quiet speech after steady noise is kept", item is not None,
           "(floor adapts per-packet; threshold=max(350,3*floor)~750)",
           )
    call.stop.set(); call.rtp.close()


def case_vad_speaking_tail():
    call = make_call(vad=True)
    feed(call, 3000, 0.6)
    feed(call, 0, 0.1)             # pause, utterance not yet endpointed
    speaking = call.vad_speaking.is_set()
    queued = call.queued_utterances()
    record("vad_speaking stays set until endpoint emit",
           speaking or queued > 0,
           f"(vad_speaking={speaking} queued={queued} during 0.5s tail; "
           "collect_combined grace depends on it)")
    call.stop.set(); call.rtp.close()


def case_long_monologue_backlog():
    call = make_call(vad=True)
    feed(call, 3000, 40.0, realtime=False)  # 40s of audio, VAD behind
    items = []
    deadline = time.time() + 4
    while time.time() < deadline and not items:
        time.sleep(0.2)
        items = drain(call)
    secs = [len(i[0]) / 16000 for i in items]
    record("monologue capped at 30s per utterance",
           bool(secs) and max(secs) <= 31,
           f"(utterances={[round(s,1) for s in secs]}s; duration/cap are "
           "wall-clock processing time, not audio time: backlog either "
           "drops the utterance via MIN_SPEECH or emits >30s; queues "
           "unbounded)")
    call.stop.set(); call.rtp.close()


# ------------------------------------------------------------- barge-in/echo
def playback_call(seconds=6.0, amp=6000):
    call = make_call(vad=True, sender=True)
    done = threading.Event()
    result = {}
    def play():
        t0 = time.time()
        call.send_pcm(frame(amp) * int(seconds / 0.02))
        result["returned_after"] = time.time() - t0
        done.set()
    threading.Thread(target=play, daemon=True).start()
    time.sleep(0.4)  # playback underway
    return call, done, result


def case_barge_in_loud():
    # Realistic loud speech over realistic playback (square waves made
    # speech and echo identical waveforms, which AEC rightly cancels).
    far = speech_like(4, 120, 4500, seed=1)
    near = ([0.0] * 3200 + speech_like(0.8, 215, 4000, seed=5)
            + [0.0] * 6400)
    call = make_call(vad=True, sender=False)
    base = time.time()
    call.speaking.set()
    call._speaking_until = base + len(far) / 8000
    interrupt_at = []
    call.on_interrupt = lambda gen: interrupt_at.append(
        call._aec._frame_no)
    for i in range(0, len(near) - 159, 160):
        if i + 160 <= len(far):
            call._far_ring.push(base + i / 8000,
                                to_pcm(far[i:i + 160]), 8000)
        call._packets.put((base + (i + 160) / 8000,
                           to_pcm(near[i:i + 160])))
        time.sleep(0.002)
    deadline = time.time() + 10
    while time.time() < deadline and not call._packets.empty():
        time.sleep(0.02)
    time.sleep(0.9)
    latency = (interrupt_at[0] - 20) * 0.02 if interrupt_at else 99
    record("loud barge-in interrupts playback <0.5s",
           bool(interrupt_at) and latency < 0.5,
           f"(audio latency={latency:.2f}s)")
    items = drain(call)
    record("barge-in speech is kept as utterance", bool(items),
           f"(utterances={len(items)})")
    call.stop.set(); call.rtp.close()


def case_barge_in_quiet():
    far = speech_like(4, 120, 4500, seed=1)
    near = ([0.0] * 3200 + speech_like(1.2, 215, 500, seed=5)
            + [0.0] * 3200)
    interrupted, items = sim_aec(far, near)
    record("quiet barge-in (RMS500) interrupts playback",
           interrupted, "(AEC unexplained-energy gate)")
    record("quiet barge-in speech kept as utterance", bool(items),
           f"(utterances={len(items)})")


def case_echo():
    far = speech_like(4, 120, 4500, seed=2)
    interrupted, items = sim_aec(
        far, echo_of(far, 150, 600)[:24000])   # moderate echo 3s
    record("moderate echo (RMS600) does not barge in",
           not interrupted and not items)
    interrupted, items = sim_aec(
        far, echo_of(far, 150, 1500)[:24000])  # loud echo 3s
    record("loud echo (RMS1500) does not self-interrupt",
           not interrupted and not items,
           "(AEC cancels own voice; amplitude gate alone failed)")


def case_echo_tail():
    far = speech_like(1.0, 120, 4500, seed=3)
    near = echo_of(far + [0.0] * 8000, 350, 1400)
    interrupted, items = sim_aec(far + [0.0] * 8000, near[:14400])
    record("echo arriving 350ms after playback is rejected",
           not interrupted and not items,
           "(far-end ring + delay estimation covers +350ms tail)")


def case_interrupt_cleared_by_old_utterance():
    call = make_call()
    now = time.time()
    call._utterances.put((frame(3000) * 50, now - 2, now - 1, now))
    call._interrupt.set()                   # barge-in happened after queueing
    call.next_utterance_meta(None, time.time() + 1)
    record("consuming a pre-barge-in utterance keeps _interrupt set",
           call._interrupt.is_set(),
           "(next_utterance_meta clears it unconditionally; next reply "
           "can talk over the barge-in speech)")
    call.rtp.close()


def case_reply_after_filler_bargein():
    # serve(): filler thread plays; barge-in sets _interrupt; reply then
    # arrives and play_pcm=call.send_pcm is called with _interrupt still
    # set (cleared only when the barge-in utterance is consumed, which
    # happens AFTER the reply). serve marks played=True regardless.
    call = make_call(vad=True, sender=True)
    call._interrupt.set()
    t0 = time.time()
    call.send_pcm(frame(6000) * 100)        # 2s reply
    elapsed = time.time() - t0
    record("reply plays after barge-in during filler",
           elapsed > 1.5,
           f"(send_pcm returned in {elapsed:.2f}s, reply flushed; "
           "serve() still sets played=True, reply lost)")
    call.stop.set(); call.rtp.close()


# ------------------------------------------------------------------- sender
def captured(call):
    out = []
    for t, data in list(call.rtp.packets):
        seq, ts = struct.unpack(">HI", data[2:8])
        sample = struct.unpack("<h", g711_to_pcm16(data[12:13], "PCMU"))[0]
        out.append((t, seq, ts, sample))
    return out


def case_sender_pacing():
    call = make_call(sender=True)
    time.sleep(2.5)                 # silence keepalive only
    call.stop.set(); time.sleep(0.1)
    pkts = captured(call)
    gaps = [b[0] - a[0] for a, b in zip(pkts, pkts[1:])]
    seq_ok = all((b[1] - a[1]) % 65536 == 1 for a, b in zip(pkts, pkts[1:]))
    ts_ok = all((b[2] - a[2]) % 2**32 == 160 for a, b in zip(pkts, pkts[1:]))
    record("sender emits continuous 20ms silence frames",
           110 <= len(pkts) <= 140 and seq_ok and ts_ok,
           f"({len(pkts)} pkts/2.5s, max gap {max(gaps)*1000:.0f}ms, "
           f"seq_ok={seq_ok} ts_ok={ts_ok})")
    call.rtp.close()


def case_filler_delays_reply():
    call = make_call(sender=True)
    threading.Thread(target=lambda: call.send_pcm(frame(2000) * 100),
                     daemon=True).start()   # 2s filler
    time.sleep(0.3)
    t_reply = time.monotonic()
    threading.Thread(target=lambda: call.send_pcm(frame(9000) * 50),
                     daemon=True).start()   # reply queued behind filler
    deadline = time.time() + 4
    first_reply = None
    while time.time() < deadline and first_reply is None:
        for t, _, _, sample in captured(call):
            if t >= t_reply and abs(sample) > 5000:
                first_reply = t - t_reply
                break
        time.sleep(0.05)
    record("reply pre-empts remaining filler (<0.5s to first frame)",
           first_reply is not None and first_reply < 0.5,
           f"(first reply frame after {first_reply and round(first_reply,2)}s; "
           "_out is strict FIFO, no filler flush on reply)")
    call.stop.set(); call.rtp.close()


def case_concurrent_send_pcm():
    call = make_call()              # inspect _out queue order directly
    a = threading.Thread(target=lambda: call.send_pcm(frame(2000) * 4000),
                         daemon=True)
    b = threading.Thread(target=lambda: call.send_pcm(frame(9000) * 4000),
                         daemon=True)
    old_interval = sys.getswitchinterval()
    sys.setswitchinterval(1e-6)     # force preemption inside put loop
    a.start(); b.start()
    time.sleep(0.5)
    sys.setswitchinterval(old_interval)
    call._interrupt.set()           # release both send_pcm waiters
    a.join(timeout=2); b.join(timeout=2)
    kinds = []
    while True:
        try:
            chunk, _ = call._out.get_nowait()
        except queue.Empty:
            break
        amp = abs(struct.unpack("<h", chunk[:2])[0])
        kinds.append("B" if amp > 5000 else "A" if amp > 500 else "-")
    runs = sum(1 for x, y in zip(kinds, kinds[1:]) if x != y and "-" not in (x, y))
    record("concurrent send_pcm calls do not interleave frames",
           runs <= 1, f"(A/B transitions={runs} in _out; queueing loop "
           "is short so interleave window is tiny, but there is no lock "
           "and flush/done semantics are shared)")
    call.rtp.close()


def case_sender_remote_none():
    errors = []
    old_hook = threading.excepthook
    threading.excepthook = lambda args: errors.append(args.exc_type.__name__)
    try:
        call = make_call(remote=(None, None), sender=True)  # SDP w/o media
        time.sleep(0.5)
        alive = any(t.is_alive() and t.name != "MainThread"
                    for t in threading.enumerate())
        call.stop.set(); call.rtp.close()
    finally:
        threading.excepthook = old_hook
    record("sender survives missing SDP media address",
           not errors, f"(thread died with {errors}; sendto TypeError is "
           "not OSError, nothing logs/restarts it)")


# ----------------------------------------------------------------- recorder
def rtp_packet(seq, amp=3000, pt=0, csrc=0, ext=False, payload_frames=1):
    from sip_client import pcm16_to_g711
    payload = pcm16_to_g711(frame(amp) * payload_frames, "PCMU")
    first = 0x80 | (0x10 if ext else 0) | csrc
    hdr = struct.pack(">BBHII", first, pt, seq, seq * 160, 12345)
    hdr += b"\x00" * (4 * csrc)
    if ext:
        hdr += struct.pack(">HH", 0xBEDE, 1) + b"\x00" * 4
    return hdr + payload


def case_recorder():
    call = make_call()
    threading.Thread(target=call._recorder, daemon=True).start()
    for pkt in (rtp_packet(100, csrc=2, ext=True),       # CSRC + extension
                rtp_packet(101), rtp_packet(101),        # duplicate
                rtp_packet(99),                          # out-of-order old
                rtp_packet(105)):                        # gap 102-104
        call.rtp.incoming.put(pkt)
    time.sleep(0.6)
    call.stop.set()
    got = []
    while True:
        try:
            got.append(call._packets.get_nowait()[1])
        except queue.Empty:
            break
    speech = [g for g in got if any(g)]
    record("recorder parses CSRC+extension header offset",
           len(speech) >= 2 and all(len(g) == 320 for g in speech),
           f"({len(got)} packets queued, {len(speech)} speech)")
    record("duplicate/out-of-order RTP dropped, gap filled once",
           len(got) == 2 + 3 + 1,
           f"(queued={len(got)} for seq 100,101,101,99,105; duplicates "
           "and late packets are inserted into audio)")
    call.rtp.close()


# ------------------------------------------------------------- serve / relay
class FakeCall:
    def __init__(self):
        self.ended = threading.Event()
        self.vad_speaking = threading.Event()
        self._utterances = queue.Queue()

    def say(self, text_pcm=b"\x01\x00" * 8000):
        now = time.time()
        self._utterances.put((text_pcm, now - 1, now, now))

    def next_utterance_meta(self, client, deadline):
        while time.time() < deadline:
            if self.ended.is_set():
                return None
            try:
                return self._utterances.get(timeout=0.1)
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


class FakeBus:
    def __init__(self, replies=None):
        self.replies = dict(replies or {})
        self.reply_event = threading.Event()
        self.published = []

    def publish_transcript(self, payload):
        self.published.append(payload)

    def take_reply(self, turn):
        if turn in self.replies:
            return True, self.replies.pop(turn)
        return False, None


def wav_bytes(seconds=0.2):
    import io
    import wave
    buf = io.BytesIO()
    with wave.open(buf, "wb") as w:
        w.setnchannels(1); w.setsampwidth(2); w.setframerate(8000)
        w.writeframes(frame(3000) * int(seconds / 0.02))
    return buf.getvalue()


def case_serve_speech_during_wait_and_combine():
    call, bus = FakeCall(), FakeBus()
    played, texts = [], []
    def transcribe(pcm):
        texts.append(len(pcm))
        return f"text-{len(texts)}", "en"
    def delayed_reply():
        time.sleep(1.0)
        bus.replies[1] = wav_bytes()
        bus.reply_event.set()
        time.sleep(0.5)
        bus.replies[2] = wav_bytes()
        bus.reply_event.set()
    threading.Thread(target=delayed_reply, daemon=True).start()
    call.say()
    def speak_during_wait():
        time.sleep(0.4)             # while turn-1 reply is pending
        for _ in range(3):
            call.say()
    threading.Thread(target=speak_during_wait, daemon=True).start()
    timer = threading.Timer(4.0, call.ended.set)
    timer.start()
    turns = relay.serve(call, bus, "audit", time.time() + 6, transcribe,
                        lambda pcm: played.append(time.time()),
                        lambda: None, put_file_fn=lambda *a: (201, {}),
                        get_file_fn=lambda p: None, reply_wait=5)
    timer.cancel()
    record("speech during reply wait combines into the turn "
           "(whole-thing grace; not fragmented)",
           len(played) >= 1
           and sum(p["utterances"] for p in bus.published) == 4,
           f"(turns={turns} played={len(played)} "
           f"published={[p['utterances'] for p in bus.published]})")


def case_collect_combined_long_sentence():
    call = FakeCall()
    call.vad_speaking.set()         # Owner mid-sentence, keeps talking
    now = time.time()
    first = (b"\x01\x00" * 8000, now - 1, now, now)
    t0 = time.time()
    items = relay.collect_combined(call, first, time.time() + 10,
                                   grace_seconds=1.5)
    elapsed = time.time() - t0
    record("collect_combined waits while VAD still speaking",
           elapsed > 3 or len(items) > 1,
           f"(returned after {elapsed:.1f}s with vad_speaking still set; "
           "sentence split into a later turn)")


def case_serve_exceptions():
    for name, kwargs in (
        ("transcribe exception does not kill serve loop",
         {"transcribe": lambda pcm: (_ for _ in ()).throw(RuntimeError("stt"))}),
        ("GitHub poll exception does not kill serve loop",
         {"transcribe": lambda pcm: ("hello", "en"),
          "get_file_fn": lambda p: (_ for _ in ()).throw(OSError("net"))}),
    ):
        call = FakeCall()
        bus = FakeBus({1: None})    # ping -> immediate GitHub poll
        call.say()
        threading.Timer(3.0, call.ended.set).start()
        error = None
        try:
            relay.serve(call, bus, "audit", time.time() + 4,
                        kwargs["transcribe"], lambda pcm: None, lambda: None,
                        put_file_fn=lambda *a: (201, {}),
                        get_file_fn=kwargs.get("get_file_fn", lambda p: None),
                        reply_wait=2)
        except Exception as exc:  # noqa: BLE001
            error = type(exc).__name__
        record(name, error is None,
               f"(serve raised {error}; call thread dies, status stays "
               "in-call)")


def case_relaybus_dedupe():
    bus = relay.RelayBus("audit")
    payload = json.dumps({"turn": 1, "wav_b64": "AAAA"}).encode()
    bus._on_reply(payload)
    bus._on_reply(json.dumps({"turn": 1}).encode())       # ping after wav
    bus._on_reply(payload)                                # duplicate
    found, wav = bus.take_reply(1)
    record("RelayBus first-WAV-wins, ping/duplicate ignored",
           found and wav == b"\x00\x00\x00")
    bus._on_reply(json.dumps({"turn": 1, "wav_b64": "!!!"}).encode())
    got = bus.take_reply(1)
    record("RelayBus malformed wav_b64 rejected, not stored as ping",
           got == (False, None),
           f"(take_reply={got}; b64decode without validate=True turns "
           "garbage into empty WAV = ping)")


def case_relaybus_close_race():
    import mqtt_relay
    release = threading.Event()
    subscribed = []
    class SlowMqtt:
        connected = threading.Event()
        def __init__(self, **kw):
            pass
        def connect(self):
            release.wait(timeout=5)
            self.connected.set()
            return self
        def subscribe(self, *a):
            subscribed.append(time.time())
        def close(self):
            self.connected.clear()
    real = mqtt_relay.MqttRelay
    mqtt_relay.MqttRelay = SlowMqtt
    try:
        bus = relay.RelayBus("audit")
        bus.start()
        time.sleep(0.2)
        t_close = time.time()
        bus.close()                  # close while connect() in flight
        release.set()
        time.sleep(0.5)
        leaked = bool(subscribed and subscribed[0] > t_close)
        bus._stop.set()
    finally:
        mqtt_relay.MqttRelay = real
    record("RelayBus.close during connect prevents later subscribe",
           not leaked, "(monitor subscribes after close returned; "
           "retained-clear in close() already skipped)")


def case_wav_decode():
    record("wav_to_pcm8k stereo 16k converts",
           len(relay.wav_to_pcm8k(_wav(2, 16000, 0.2))) == 3200)
    try:
        relay.wav_to_pcm8k(_wav(1, 16000, 0))
        ok, detail = True, ""
    except Exception as exc:  # noqa: BLE001
        ok, detail = False, f"(empty 16k WAV raises {type(exc).__name__}; "
        detail += "serve breaks reply wait, reply lost)"
    record("wav_to_pcm8k empty non-8k WAV handled", ok, detail)


def _wav(channels, rate, seconds):
    import io
    import wave
    buf = io.BytesIO()
    with wave.open(buf, "wb") as w:
        w.setnchannels(channels); w.setsampwidth(2); w.setframerate(rate)
        w.writeframes(b"\x01\x00" * channels * int(rate * seconds))
    return buf.getvalue()


# --------------------------------------------------------------------- MQTT
def case_mqtt_packets():
    from mqtt_relay import MqttRelay, _encode_length
    for n in (0, 127, 128, 16383, 16384, 2097151):
        body = b"x" * n
        pkt = bytes([0x30]) + _encode_length(n) + body
        packets, rest = MqttRelay._split_packets(pkt)
        assert packets and packets[0][1] == body and not rest, n
    record("MQTT remaining-length encode/split round-trip", True)
    # Malformed: 5-byte varint (spec max 4) + huge claimed length.
    packets, rest = MqttRelay._split_packets(b"\x30\xff\xff\xff\xff\x7f" + b"x" * 10)
    record("MQTT malformed/huge remaining-length rejected",
           not rest, f"(buffered {len(rest)} bytes awaiting more; "
           "_mqtt_buffer grows unbounded)")


def case_mqtt_reader_death():
    from mqtt_relay import MqttRelay
    mqtt = MqttRelay(client_id="audit")
    mqtt.connected.set()
    # PUBLISH QoS1, topic-len says 10 but body truncated -> struct.error
    bad = bytes([0x32, 4, 0, 10, 65, 66])
    calls = {"n": 0}
    def fake_recv():
        calls["n"] += 1
        if calls["n"] == 1:
            return 0x2, bad
        time.sleep(0.2)
        raise OSError("closed")
    mqtt._ws_recv_frame = fake_recv
    errors = []
    old_hook = threading.excepthook
    threading.excepthook = lambda a: errors.append(a.exc_type.__name__)
    try:
        t = threading.Thread(target=mqtt._read_loop, daemon=True)
        t.start(); t.join(timeout=3)
    finally:
        threading.excepthook = old_hook
    record("MQTT reader death on malformed PUBLISH clears connected",
           bool(errors) and not mqtt.connected.is_set(),
           f"(reader died with {errors} via traceback only, but finally "
           "clears connected so RelayBus/watch_turn reconnect; "
           "watch_listener never checks it)")


# ---------------------------------------------------------------------- SIP
def case_sip_parse():
    msg = SipMessage(b"INVITE sip:x SIP/2.0\r\n"
                     b"f: <sip:h@sip.linphone.org>;tag=abc\r\n"
                     b"i: call1\r\nl: 0\r\n\r\n")
    record("SIP compact header forms parsed (f/i/l)",
           msg.header("from") != "" and msg.header("call-id") != "",
           "(only long names recognised)")
    ip, port, payloads = parse_sdp(
        "v=0\r\nc=IN IP4 203.0.113.7\r\n"
        "m=audio 40000 RTP/AVP 0 101\r\n"
        "m=video 40002 RTP/AVP 96\r\nc=IN IP4 198.51.100.4\r\n")
    record("parse_sdp keeps audio-section address",
           (ip, port, payloads) == ("203.0.113.7", 40000, [0, 101]),
           f"(got ip={ip} port={port} payloads={payloads}; last c= wins "
           "regardless of section)")
    auth = digest_response(
        "u", "p", "INVITE", "sip:x",
        {"realm": "r", "nonce": "n", "qop": "auth-int,auth"}, "cnonce")
    record("digest prefers qop=auth over auth-int",
           "qop=auth," in auth or auth.endswith("qop=auth") or "qop=auth " in auth,
           f"({auth.split('qop=')[-1][:20]}...; auth-int needs body hash, "
           "response will be rejected)")


def case_sip_watcher_malformed():
    call = make_call()
    call.set_dialog("sip:h@sip.linphone.org", "tag", "sdp")
    msg = SipMessage(b"INVITE sip:x SIP/2.0\r\nFrom: <sip:h@x>;tag=t\r\n"
                     b"To: <sip:c@x>;tag=o\r\nCall-ID: c\r\n"
                     b"CSeq: 5 INVITE\r\nContent-Length: 38\r\n\r\n"
                     b"v=0\r\nc=IN IP4 1.2.3.4\r\nm=audio NaN RTP/AVP 0\r\n")
    error = None
    try:
        call._handle_request(msg)
    except Exception as exc:  # noqa: BLE001
        error = type(exc).__name__
    record("SIP watcher survives malformed re-INVITE SDP",
           error is None, f"(_handle_request raised {error}; _sip_watcher "
           "catches only OSError, thread dies silently)")
    call.rtp.close()


def case_receive_closed():
    a, b = socket.socketpair()
    client = SipClient({"username": "u", "password": "p",
                        "transport": "tcp"})
    client.sock = a
    b.close()
    try:
        result = client.receive(timeout=1)
        raised = False
    except Exception as exc:  # ConnectionClosed (audit A9 fix)
        result, raised = None, type(exc).__name__ == "ConnectionClosed"
    record("closed SIP connection distinguishable from timeout",
           raised, "(both return None; watcher loops forever "
           "refreshing a dead socket, call never ends)")
    a.close()


def case_reregister_race():
    client = FakeSip()
    call = Call(client, "127.0.0.1", 9, "PCMU")
    call.set_dialog("sip:h@sip.linphone.org", "peertag", "sdp")
    entered, release = threading.Event(), threading.Event()
    real_request = client.request
    def slow_request(method, uri, headers=None, body="", **kw):
        if method == "REGISTER":
            entered.set()
            release.wait(timeout=5)
        return real_request(method, uri, headers, body, **kw)
    client.request = slow_request
    t = threading.Thread(target=call._send_reregister, daemon=True)
    t.start()
    entered.wait(timeout=2)
    call.dialog_request("BYE")       # main thread hangs up mid-REGISTER
    release.set(); t.join(timeout=2)
    bye = [s for s in client.sent if s.startswith("BYE")][0]
    record("BYE during REGISTER refresh keeps dialog Call-ID",
           "call-id=dialog-call-id" in bye,
           f"({bye}; _send_reregister swaps client.call_id/cseq fields "
           "with no lock)")
    call.rtp.close()


def case_stun_spoof():
    class FakeSock:
        def settimeout(self, t):
            pass
        def sendto(self, data, addr):
            self.txn = data[8:20]
        def recvfrom(self, n):
            # Response from anyone, wrong transaction id, attacker media addr
            attr = struct.pack(">HHBBH", 0x0001, 8, 0, 1, 9999) \
                + socket.inet_aton("198.51.100.9")
            return struct.pack(">HH", 0x0101, len(attr)) \
                + b"\x21\x12\xa4\x42" + b"\x00" * 12 + attr, ("6.6.6.6", 1)
    got = stun_public_address(FakeSock())
    record("STUN response transaction/source verified",
           got is None, f"(accepted spoofed {got}; media redirected)",
           )


# ------------------------------------------------------------------ watchers
def case_watch_listener():
    import mqtt_crypto
    import watch_listener
    key = bytes(range(32))
    mqtt_crypto.set_key(key)
    w = watch_listener.Watcher("sess", 3)
    w._on_up(json.dumps(mqtt_crypto.encrypt_payload(
        {"type": "status", "status": "ended"}, key)).encode())
    record("watch_listener reacts to MQTT status=ended",
           getattr(w, "ended", w.found).is_set(),
           "(fixed concurrently during audit, watch_listener.py:111-129)")
    w2 = watch_listener.Watcher("sess", 3)
    w2._on_up(json.dumps(mqtt_crypto.encrypt_payload(
        {"turn": 3}, key)).encode())   # no text/type
    w3 = watch_listener.Watcher("sess", 3)
    w3._on_up(json.dumps({"turn": 3, "text": "fake plaintext"}).encode())
    record("watch_listener rejects fake plaintext transcript",
           not w3.found.is_set(), "(encrypted payloads only when key "
           "loaded, audit A1)")
    record("watch_listener ignores payload without transcript text",
           not w2.found.is_set(), "(wakes Muse with empty turn)",
           )


def main():
    started = time.time()
    for fn in (case_speech_during_wait, case_silence_and_short,
               case_noise_floor_poisoning, case_vad_speaking_tail,
               case_long_monologue_backlog, case_barge_in_loud,
               case_barge_in_quiet, case_echo, case_echo_tail,
               case_interrupt_cleared_by_old_utterance,
               case_reply_after_filler_bargein, case_sender_pacing,
               case_filler_delays_reply, case_concurrent_send_pcm,
               case_sender_remote_none, case_recorder,
               case_serve_speech_during_wait_and_combine,
               case_collect_combined_long_sentence, case_serve_exceptions,
               case_relaybus_dedupe, case_relaybus_close_race,
               case_wav_decode, case_mqtt_packets, case_mqtt_reader_death,
               case_sip_parse, case_sip_watcher_malformed,
               case_receive_closed, case_reregister_race, case_stun_spoof,
               case_watch_listener):
        try:
            fn()
        except Exception as exc:  # noqa: BLE001
            record(fn.__name__, False, f"(test harness error {exc!r})")
    counts = {}
    for status, _, _ in RESULTS:
        counts[status] = counts.get(status, 0) + 1
    print(f"\n{counts} in {time.time()-started:.1f}s")
    print("XFAIL evidence:", [n for s, n, _ in RESULTS if s == "XFAIL"])
    return 1 if counts.get("FAIL") or counts.get("XPASS") else 0


if __name__ == "__main__":
    sys.exit(main())
