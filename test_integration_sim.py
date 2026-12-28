#!/usr/bin/env python3
"""Wave-2 integration simulation (offline, no calls, no broker).

Covers the seams between workstreams:
- opus offer / G.711-only answer fallback SDP + Call.set_codec rates
- screening stranger flow through relay.serve (mode/caller payload,
  agent state machine, end_call close)
- goodbye end-to-end mock (sign-off played, _bye set, no reply wait;
  goodbye+task falls through to agent ack with end_call)
- streaming chunk playback mock (24k chunks -> resampled per codec,
  encrypted envelope through RelayBus._on_chunk)
- MQTT crypto round-trip / tamper / plaintext rejection
- guess_language Hinglish heuristic
Run: python3 test_integration_sim.py
"""
import base64
import json
import os
import queue
import sys
import threading
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
os.environ.setdefault("GITHUB_TOKEN", "sim")
import mqtt_crypto  # noqa: E402
import relay  # noqa: E402
from converse import Call, guess_language  # noqa: E402
from opus_media import build_sdp, choose_codec, parse_sdp_audio  # noqa: E402
from screening import ScreeningSession, is_owner  # noqa: E402

FAILURES = []


def check(name, condition, detail=""):
    print(f"{'PASS' if condition else 'FAIL'}: {name} {detail}")
    if not condition:
        FAILURES.append(name)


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

    def receive(self, timeout=0.2):
        time.sleep(0.02)
        return None

    def _tag_of(self, header):
        return None


class FakeCall:
    def __init__(self):
        self.ended = threading.Event()
        self.vad_speaking = threading.Event()
        self._utterances = queue.Queue()
        self._bye = False
        self.played = []

    def say(self):
        now = time.time()
        self._utterances.put((b"\x01\x00" * 8000, now - 1, now, now))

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

    def queued_utterances(self):
        return self._utterances.qsize()


class FakeBus:
    def __init__(self):
        self.replies = {}
        self.reply_flags = {}
        self.reply_event = threading.Event()
        self.published = []
        self.chunks = None
        self.chunk_turn_played = None

    def publish_transcript(self, payload):
        self.published.append(payload)

    def take_reply(self, turn):
        if turn in self.replies:
            return True, self.replies.pop(turn)
        return False, None

    def pop_end_call(self, turn):
        return bool(self.reply_flags.pop(turn, {}).get("end_call"))


def wav_bytes(rate=8000, seconds=0.2):
    import io
    import wave
    buf = io.BytesIO()
    with wave.open(buf, "wb") as w:
        w.setnchannels(1)
        w.setsampwidth(2)
        w.setframerate(rate)
        w.writeframes(b"\x01\x00" * int(rate * seconds))
    return buf.getvalue()


# ---------------------------------------------------------- SDP / codec
offer = build_sdp("agent", "203.0.113.7", 40000)
check("offer includes opus first", "m=audio 40000 RTP/AVP 111 0 8 101"
      in offer)
g711_answer = ("v=0\r\nc=IN IP4 198.51.100.4\r\n"
               "m=audio 50000 RTP/AVP 0 101\r\n"
               "a=rtpmap:0 PCMU/8000\r\n")
choice = choose_codec(parse_sdp_audio(g711_answer))
check("G.711-only answer falls back to PCMU", choice == ("PCMU", 0),
      f"({choice})")
opus_answer = ("v=0\r\nc=IN IP4 198.51.100.4\r\n"
               "m=audio 50000 RTP/AVP 96 101\r\n"
               "a=rtpmap:96 opus/48000/2\r\n")
choice = choose_codec(parse_sdp_audio(opus_answer))
check("opus answer on PT96 honoured", choice == ("opus", 96),
      f"({choice})")
call = Call(FakeSip(), "127.0.0.1", 9, "PCMU")
check("g711 call rate/frame", call.sample_rate == 8000
      and call.FRAME == 320)
call.set_codec("opus", 96)
check("opus call rate/frame/pt", call.sample_rate == 48000
      and call.FRAME == 1920 and call.payload_type == 96)
call.set_codec("PCMA", 8)
check("renegotiate back to G.711", call.sample_rate == 8000
      and call.codec == "PCMA")
call.rtp.close()
check("garbage SDP rejected", parse_sdp_audio(
    "v=0\r\nm=audio NaN RTP/AVP 0\r\n") is None)
check("is_owner routing",
      is_owner("sip:owner@sip.linphone.org",
               ("sip:owner@sip.linphone.org",))
      and not is_owner("sip:stranger@sip.linphone.org",
                       ("sip:owner@sip.linphone.org",)))

# ---------------------------------------------------------- crypto
key = bytes(range(32))
env = mqtt_crypto.encrypt_payload({"turn": 1, "text": "secret"}, key)
check("crypto envelope hides plaintext",
      "secret" not in json.dumps(env))
check("crypto round-trip",
      mqtt_crypto.decrypt_payload(env, key)["text"] == "secret")
bad = dict(env)
bad["ct"] = ("A" if env["ct"][0] != "A" else "B") + env["ct"][1:]
check("crypto tamper rejected",
      mqtt_crypto.decrypt_payload(bad, key) is None)
check("plaintext rejected when key loaded",
      mqtt_crypto.unwrap({"turn": 1, "text": "fake"}, key=key) is None)
check("guess_language hinglish",
      guess_language("kal sheet bhej dena please") == "hi"
      and guess_language("please send the report tomorrow") == "en")

# ---------------------------------------------------------- screening serve
call, bus = FakeCall(), FakeBus()
session = ScreeningSession(caller_uri="sip:stranger@sip.linphone.org",
                           greeting_variant=1)
played = []


def screening_agent():
    # Agent loop: wait transcript, run state machine, reply+end_call
    # when done. Spam closes in one turn.
    deadline = time.time() + 10
    while time.time() < deadline and not bus.published:
        time.sleep(0.02)
    payload = bus.published[0]
    line = session.handle_caller(payload["text"])
    bus.replies[payload["turn"]] = wav_bytes()
    if session.done:
        bus.reply_flags[payload["turn"]] = {"end_call": True}
    bus.reply_event.set()
    return line


agent = threading.Thread(target=screening_agent, daemon=True)
agent.start()
call.say()
turns = relay.serve(
    call, bus, "sim-screen", time.time() + 15,
    lambda pcm: ("You have won a lottery prize, claim your free gift "
                 "offer now", "en"),
    lambda pcm: played.append(len(pcm)) or "played",
    lambda: None, put_file_fn=lambda *a: (201, {}),
    get_file_fn=lambda p: None, reply_wait=5,
    mode="screening", caller_uri="sip:stranger@sip.linphone.org",
    greeting_variant=1)
check("screening payload carries mode/caller/variant",
      bus.published and bus.published[0]["mode"] == "screening"
      and "stranger" in bus.published[0]["caller_uri"]
      and bus.published[0]["greeting_variant"] == 1)
check("screening spam closed + end_call bye",
      session.done and call._bye and turns == 1 and bool(played),
      f"(done={session.done} bye={call._bye} turns={turns})")
check("screening summary produced",
      "Screened call" in session.summary_text())

# ---------------------------------------------------------- goodbye serve
call, bus = FakeCall(), FakeBus()
signoffs = []
call.say()
turns = relay.serve(
    call, bus, "sim-bye", time.time() + 15,
    lambda pcm: ("theek hai bye", "hi"),
    lambda pcm: "played", lambda: None,
    put_file_fn=lambda *a: (201, {}), get_file_fn=lambda p: None,
    reply_wait=5, mode="owner",
    play_wav_file=lambda name: signoffs.append(name))
check("goodbye: signoff played, bye set, one turn, no reply wait",
      turns == 1 and call._bye and len(signoffs) == 1
      and signoffs[0].startswith("signoff-hi-"),
      f"(turns={turns} signoffs={signoffs})")
check("goodbye payload flagged end_call",
      bus.published[0].get("end_call") is True
      and bus.published[0]["goodbye"]["is_goodbye"])

# goodbye + task: falls through, agent ack carries end_call
call, bus = FakeCall(), FakeBus()
played = []


def ack_agent():
    deadline = time.time() + 10
    while time.time() < deadline and not bus.published:
        time.sleep(0.02)
    bus.replies[1] = wav_bytes()
    bus.reply_flags[1] = {"end_call": True}
    bus.reply_event.set()


threading.Thread(target=ack_agent, daemon=True).start()
call.say()
turns = relay.serve(
    call, bus, "sim-bye-task", time.time() + 15,
    lambda pcm: ("bye, aur kal sheet bhej dena", "hi"),
    lambda pcm: played.append(1) or "played", lambda: None,
    put_file_fn=lambda *a: (201, {}), get_file_fn=lambda p: None,
    reply_wait=5, mode="owner",
    play_wav_file=lambda name: signoffs.append(name))
check("goodbye+task: ack played then bye",
      turns == 1 and call._bye and bool(played)
      and bus.published[0]["goodbye"]["has_task"])

# ---------------------------------------------------------- chunk playback
bus = relay.RelayBus("sim-chunks", key=key)
received = []
bus.on_chunk_pcm = lambda pcm, turn, first, rate: received.append(
    (len(pcm), turn, first, rate))
bus.chunks.expect_turn(1)
pcm24 = b"\x02\x00" * 6000  # 0.25s at 24k
for seq, final in ((0, False), (1, True)):
    payload = {"turn": 1, "seq": seq, "final": final, "rate": 24000,
               "pcm_b64": base64.b64encode(pcm24).decode(),
               "sent_ts": time.time()}
    wire = mqtt_crypto.encrypt_payload(payload, key)
    bus._on_chunk(json.dumps(wire).encode())
check("encrypted 24k chunks decoded in order",
      received == [(12000, 1, True, 24000), (12000, 1, False, 24000)]
      and bus.chunks.complete, f"({received})")
# plaintext chunk rejected when key loaded
bus.chunks.expect_turn(2)
bus._on_chunk(json.dumps(
    {"turn": 2, "seq": 0, "final": True, "rate": 24000,
     "pcm_b64": base64.b64encode(pcm24).decode()}).encode())
check("plaintext chunk rejected with key", len(received) == 2)
# resample lengths per codec
from sip_client import _resample_pcm  # noqa: E402
check("24k->48k opus resample doubles",
      len(_resample_pcm(pcm24, 24000, 48000)) == 24000)
check("24k->8k g711 resample thirds",
      len(_resample_pcm(pcm24, 24000, 8000)) == 4000)
check("reply WAV 24k -> 48k/8k conversion",
      len(relay.wav_to_pcm(wav_bytes(24000, 0.5), 48000)) == 48000
      and len(relay.wav_to_pcm(wav_bytes(24000, 0.5), 8000)) == 8000)

print(f"\n{'ALL PASS' if not FAILURES else 'FAILURES: ' + str(FAILURES)}")
sys.exit(1 if FAILURES else 0)
