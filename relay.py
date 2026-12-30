#!/usr/bin/env python3
"""Relay call: runner handles SIP + STT only. Each utterance transcript is
pushed instantly over MQTT (broker.emqx.io, see mqtt_relay.py) and
committed to the private repo in parallel as fallback; the Muse agent reads it, thinks, and sends the reply back over MQTT *and*
GitHub in parallel (streaming chunks first, full WAV as fallback);
the runner plays whichever arrives first and ignores duplicates.

MQTT payloads are end-to-end encrypted + HMAC-authenticated
(mqtt_crypto.py, audit A1) and never retained. Logs carry timing,
turn numbers and lengths only — never transcript/reply text, caller
URIs or session ids (public runner logs are public, audit A2).

Inbound routing: the owner (allowlisted SIP URI, see screening.py) gets the normal
relay; anyone else gets call screening (screening.py state machine
run by the agent, mode/caller in the transcript payload).
Goodbye: the owner saying bye ends the call from the agent's side with a
unique sign-off + BYE (goodbye.py).

Reliability rules (learned live 2026-12-27, run 52145484910):
- MQTT subscription must survive idle periods and reconnect/resubscribe
  automatically; retained QoS1 messages cover gaps (best-effort on the
  public broker cluster), GitHub files are the hard fallback.
- Reply wait caps at 30s and aborts instantly on BYE; utterances are
  never processed after the call ended.
- Speech queued while waiting for a reply is combined into ONE next
  turn, so the agent answers everything at once instead of a serial backlog.
- Every stage logs timestamps (TIMING ...) so latency is measurable.
"""
import argparse
import base64
import glob
import json
import os
import random
import re
import signal
import sys
import threading
import time
import urllib.error
import urllib.request
import uuid

import mqtt_crypto
from envutil import env_float, env_int, env_str
import stt_backend
from converse import (OPUS_AVAILABLE, aec_status,
                      Call, CallLanguagePinner, build_sdp, choose_codec,
                      guess_language, parse_sdp_audio, wav_to_pcm)
from sip_client import (ConnectionClosed, SipClient, _caller_hash,
                        load_config, log_sip, parse_session_expires,
                        record_route_set, uri_of)

# Private-file routing: when PRIVATE_REPO + PRIVATE_TOKEN are set
# (public workflow: vars.PRIVATE_REPO + secrets.PRIVATE_TOKEN),
# ALL relay file commits/fetches (transcripts, status, replies,
# current-session) go to that PRIVATE repo. Nothing private is
# ever committed to the public repo: if the workflow declares
# GITHUB_FALLBACK_PRIVATE_ONLY=1 and the private pair is missing,
# the GitHub fallback is DISABLED (MQTT only) rather than writing
# transcripts publicly. A private-repo workflow (no such flag)
# falls back to its own repo + GITHUB_TOKEN.
PRIVATE_REPO = os.environ.get("PRIVATE_REPO", "")
PRIVATE_TOKEN = os.environ.get("PRIVATE_TOKEN", "")
if PRIVATE_REPO and PRIVATE_TOKEN:
    REPO = PRIVATE_REPO
    TOKEN = PRIVATE_TOKEN
elif os.environ.get("GITHUB_FALLBACK_PRIVATE_ONLY") == "1":
    REPO = ""
    TOKEN = ""
    print("WARNING: PRIVATE_REPO/PRIVATE_TOKEN unset; GitHub "
          "fallback disabled (MQTT only), nothing written to "
          "the public repo", file=sys.stderr, flush=True)
else:
    REPO = os.environ.get("GITHUB_REPOSITORY", "")
    TOKEN = os.environ.get("GITHUB_TOKEN", "")
API = f"https://api.github.com/repos/{REPO}/contents"
REPLY_WAIT_SECONDS = 30

# --- Live-call pause contract (updated 2026-12-28) ----------
# 0..3.0s from speech_end: target reply window (no filler, no music).
# >=3.0s: emit filler_needed ONCE per turn so the agent speaks one
#   unique live-TTS filler (never prerecorded, never repeated).
# >=8.0s: fade in hold music (or promptly after an agent-sent
#   --interim calm-wait line finishes), never over an active line,
#   never on goodbye turns, cut atomically by reply or barge-in.
FILLER_AFTER_S = env_float("CALL_FILLER_AFTER_S", 3.0)
HOLD_MUSIC_AFTER_S = env_float("CALL_HOLD_MUSIC_AFTER_S", 8.0)
HOLD_AFTER_S = HOLD_MUSIC_AFTER_S  # back-compat alias
RESUME_GRACE_S = 0.45    # after endpoint, wait this long for the
                        # speaker to resume before publishing when
                        # completeness is UNKNOWN. SILENCE_END 0.65
                        # + 0.45 = 1.10s pause tolerance. (Was
                        # 0.50+0.20=0.70: fragmented turns on
                        # thinking pauses, out-soe4s6.)
RESUME_GRACE_COMPLETE_S = 0.35  # partial already sounds complete:
                        # 0.65+0.35 = 1.00s tolerance (was 0.60s).
RESUME_GRACE_INCOMPLETE_S = 1.6  # partial ends mid-thought:
                        # 0.65+1.6 = 2.25s tolerance (was 2.7s;
                        # the 2.2 grace rarely bound, it just added
                        # tail latency when it did).
STT_RESCUE_CONF = -1.60  # base avg_logprob below this -> small
                        # rescue. Was -0.95: live out-gkd8tm /
                        # out-k1cylc (2026-12-28) 7 of 8 rescues
                        # fired at conf -0.99..-1.56 (normal
                        # Hinglish), each adding a serial small
                        # beam-3 decode of 2.9-4.3s after base.
                        # Those same confs already served as
                        # base-only early in both calls (small
                        # still loading) and hearing worked, so
                        # accept base down to -1.60; rescue only
                        # empty or truly low-confidence segments
                        # (e.g. conf -2.31 still rescues).


def stt_needs_rescue(text, conf):
    """True when the fast (base) decode must be rescued by the
    small tier: empty text, or confidence below STT_RESCUE_CONF.
    conf=None (no logprobs reported) with text present is
    accepted -- rescuing it would pay the small decode for no
    evidence of a bad transcript."""
    if not (text or "").strip():
        return True
    return conf is not None and conf < STT_RESCUE_CONF


# Owner/agent display names: config, never hardcoded. A fork sets
# OWNER_NAME / AGENT_NAME (Actions vars, see SETUP.md); generic
# defaults keep greetings/STT prompt sensible with neither set.
OWNER_NAME = os.environ.get("OWNER_NAME", "").strip()
AGENT_NAME = os.environ.get("AGENT_NAME", "").strip() or "Muse"


def _stt_prompt_default(owner=OWNER_NAME, agent=AGENT_NAME):
    # Roman-Hinglish sentence prompt: keyword-list prompts made
    # base translate Hinglish into English or garble it live; a
    # natural preceding-transcript prompt keeps the decoder in
    # Hinglish mode. Env STT_PROMPT overrides; empty = default.
    # NOTE: no "awaaz saaf..."-style sentence here -- that exact
    # phrase self-echoed on echo/quiet segments (out-soe4s6).
    who = (f"{owner} {agent} se Hinglish mein baat kar raha hai. "
           if owner else "Hinglish mein baat ho rahi hai. ")
    return (who
            + "Haan bolo, samajh gaya, theek hai. "
            + (f"{agent}, " if agent else "")
            + "sheet check karo, duplicates batao, mera limit "
              "kitna use hua hai, kal subah call karna hai, "
              "Google Sheet aur Google Form bhi dekh lena. "
              "Haan, sun rahi hoon, batao kya hua.")


STT_PROMPT_DEFAULT = _stt_prompt_default()


def _norm_words(text):
    return " ".join(
        "".join(ch for ch in w.lower() if ch.isalnum())
        for w in (text or "").split()).strip()


# Legacy prompt-echo phrase + common Whisper silence/noise hallucinations.
_PROMPT_ECHO_PHRASES = ("awaaz saaf aa rahi hai",)
_NOISE_HALLUCINATIONS = {
    "you", "thank you", "thanks for watching", "thank you for watching",
    "please subscribe", "subscribe", "bye bye", "hmm", "uh", "um",
    "subtitle by", "subtitles by", "amara org", "transcribed by",
}


def is_hallucination(text, conf, audio_rms=None):
    """Drop obvious Whisper silence/noise fabrications at low confidence
    or near-silent RMS so invented words never reach the agent."""
    norm = _norm_words(text)
    if not norm:
        return False
    if norm in _NOISE_HALLUCINATIONS:
        if conf is not None and conf < -0.8:
            return True
        if audio_rms is not None and audio_rms < 0.012:
            return True
    if any(p in norm for p in ("thanks for watching", "subtitle by",
                               "subtitles by", "amara org")):
        return True
    return False


def resolve_stt_prompt(env_prompt=None, env_mode=None):
    """Default OFF (no initial_prompt) so zero prompt phrases can leak
    into transcripts. Opt-in via STT_PROMPT=... or
    STT_PROMPT_MODE=sentence for A/B benchmarking."""
    explicit = (os.environ.get("STT_PROMPT", "") if env_prompt is None
                else env_prompt).strip()
    if explicit:
        return explicit
    mode = (env_str("STT_PROMPT_MODE", "off") if env_mode is None
            else env_mode).strip().lower()
    return STT_PROMPT_DEFAULT if mode == "sentence" else ""


def resolve_stt_language(raw_lang=None, allow_slow_hi=None):
    """Return (effective_language, fallback_used).
    Default 'en' (proven fast Roman Hinglish). 'auto' is allowed for
    benchmarked auto-detection. 'hi' falls back to 'en' unless
    STT_ALLOW_SLOW_HI=1 (live benchmark: forced 'hi' was ~10x slower)."""
    lang = (env_str("STT_LANGUAGE", "en") if raw_lang is None
            else raw_lang).strip().lower() or "en"
    allow_hi = (os.environ.get("STT_ALLOW_SLOW_HI", "") == "1"
                if allow_slow_hi is None else bool(allow_slow_hi))
    if lang == "auto":
        return None, False  # faster-whisper auto-detect
    if lang == "hi" and not allow_hi:
        return "en", True
    return lang, False


def is_prompt_echo(text, conf, prompt=None):
    """True when a decode is the STT prompt echoing itself on
    echo/quiet audio: near-verbatim prompt substring (or the legacy
    echo phrase) at low confidence. Confident speech (conf >= -0.9)
    is always kept -- the owner may genuinely say these words."""
    if conf is not None and conf >= -0.9:
        return False
    norm = _norm_words(text)
    if len(norm.split()) < 4:  # short genuine commands survive
        return False
    if any(phrase in norm for phrase in _PROMPT_ECHO_PHRASES):
        return True
    return norm in _norm_words(
        STT_PROMPT_DEFAULT if prompt is None else prompt)


# Fast tier beam: 2 beat 1 on WER (corpus 0.23 -> 0.20, held-out
# 0.44 -> 0.39, segment-mode medium 0.53 -> 0.38) at ~+0.1s VM
# whole-decode; beam 3 was mixed (segment mode worse) and costs
# more of the <=1.3s final-publish budget. Rescue stays beam 3.
STT_FAST_BEAM_DEFAULT = 2
# Near-silence gate (pre-normalize RMS): sentence prompts can echo
# on pure silence (bench); real speech
# segments are well above this floor. Skipping also saves a decode.
STT_SILENCE_RMS = 0.0035
# HARD RULE: NOTHING pre-recorded on the owner's calls except hold
# music on long wait. Greeting is spoken LIVE (live TTS turn),
# unique every call; no filler clips whatsoever. The runner only
# SUGGESTS a fresh greeting line (rotated, persisted) so the agent
# can speak it instantly without thinking time; audio is generated
# live every call. Names come from OWNER_NAME / AGENT_NAME env
# (Actions vars); generic defaults work with neither set -- the
# owner name is simply omitted, never hardcoded.
_GREETING_TEMPLATES = [
    "Haan {owner}, main {agent}. Kaise ho?",
    "Hi {owner}, it's {agent}. How are you?",
    "{owner}, {agent} bol rahi hoon. Batao, kya baat hai?",
    "Namaste {owner}, main {agent}. Sun rahi hoon, batao.",
    "Hello {owner}, {agent} here. Tell me, what's up?",
    "Are {owner}, main {agent}. Kya hua, batao na?",
    "{owner}, haan, {agent} yahin hai. Kaise ho tum?",
    "Hey {owner}, it's me, {agent}. How's it going?",
    "Sun rahi hoon {owner}, main {agent}. Batao.",
    "{owner}, main {agent} aa gayi. Kya kaam hai, batao?",
    "Kaise ho {owner}? Main {agent}, sun rahi hoon.",
    "{owner}, hi! {agent} here, I'm listening.",
    "Haan ji {owner}, {agent} bol rahi hai. Batao.",
    "{owner}, {agent} haazir hai. Kya baat hai?",
    "Good to hear you, {owner}. It's {agent}, go ahead.",
    "Main {agent} hoon {owner}. Batao, kya chahiye?",
    "{owner}, sab theek? Main {agent}, batao na.",
    "Hi {owner}, {agent} speaking. What do you need?",
    "Are wah {owner}, main {agent}. Kaise ho?",
    "{owner}, main {agent}. Tum batao, main sunti hoon.",
    "Hello {owner}, it's {agent}. I'm all ears.",
    "Haan {owner}, {agent} yahin hoon. Kya hua?",
    "Namaste {owner}, {agent} bol rahi hoon. Kaise ho?",
    "Hey {owner}, {agent} here. How can I help?",
]


def render_greeting(template, owner=OWNER_NAME, agent=AGENT_NAME):
    """Fill {owner}/{agent}; empty owner drops cleanly (no stray
    commas/spaces) so generic defaults still sound natural."""
    text = template.format(owner=owner, agent=agent)
    text = re.sub(r"\s+([,.!?])", r"\1", text)
    text = re.sub(r",([.!?])", r"\1", text)
    text = re.sub(r"^[,\s]+", "", text)
    text = re.sub(r"\s{2,}", " ", text).strip()
    return text[:1].upper() + text[1:] if text else text


GREETING_SUGGESTIONS = [render_greeting(t)
                        for t in _GREETING_TEMPLATES]

# Language per suggestion (parallel list): Hinglish lines are
# spoken with Hindi TTS, English lines with English TTS. Names
# keep normal spelling here; the streaming sender phoneticises
# for TTS when it knows the pronunciation (goodbye.py). Do NOT
# pre-phoneticise these strings.
GREETING_LANGS = ["hi","en","hi","hi","en","hi","hi","en","hi","hi",
                  "hi","en","hi","hi","en","hi","hi","en","hi","hi",
                  "en","hi","hi","en"]

_INCOMPLETE_ENDINGS = {
    "and", "but", "so", "or", "because", "if", "then", "the", "a",
    "an", "to", "of", "in", "on", "for", "with", "that", "this",
    "is", "are", "was", "were", "i", "you", "it", "like", "aur",
    "lekin", "toh", "kyunki", "agar", "phir", "matlab", "jo", "ki",
    "ka", "ke", "mein", "hai", "tha", "bhi", "na", "ya",
}


def sentence_looks_incomplete(text):
    """True when a partial transcript ends mid-thought (trailing
    conjunction/preposition/ellipsis). Used to extend the resume
    grace so the agent never answers half a sentence; a complete-
    sounding ending publishes immediately (fast reply)."""
    words = [w.strip(".,!?;:").lower() for w in (text or "").split()]
    words = [w for w in words if w]
    if not words:
        return False
    if (text or "").rstrip().endswith("..."):
        return True
    return words[-1] in _INCOMPLETE_ENDINGS


def synth_hold_music(variant=1, sample_rate=48000, seconds=12.0):
    """Generated hold-music loop (PCM16 mono) used when the music
    WAV assets are absent on the runner -- live 2026-12-28
    out-ppde76: hold-music-*.wav were never pushed to either repo,
    preload+load both FileNotFoundError, so NO music played.
    A soft chord pad (3 rotations) can never be missing. Music is
    the one pre-recorded/generated thing allowed on long
    wait; this is generated in code, no voice, no filler."""
    import math
    chords = [(220.0, 261.63, 329.63), (196.0, 246.94, 293.66),
              (174.61, 220.0, 261.63)]
    freqs = chords[(variant - 1) % 3]
    n = int(sample_rate * seconds)
    out = bytearray(n * 2)
    for i in range(n):
        t = i / sample_rate
        # slow chord swell, loop-crossfaded ends
        env = 0.55 + 0.45 * math.sin(2 * math.pi * t / seconds)
        edge = min(1.0, i / (sample_rate * 0.4),
                   (n - i) / (sample_rate * 0.4))
        v = sum(math.sin(2 * math.pi * f * t) +
                0.4 * math.sin(2 * math.pi * f * 2 * t)
                for f in freqs) / (len(freqs) * 1.4)
        sample = int(max(-1.0, min(1.0, v * env * edge)) * 9000)
        out[2 * i:2 * i + 2] = sample.to_bytes(2, "little",
                                               signed=True)
    return bytes(out)


class RotationBag:
    """Shuffle-bag picker: every variant plays once before any
    repeat, and never twice in a row across bag refills. Seeded
    with the last-used index (persisted in the private repo) so
    consecutive CALLS also never repeat the greeting/filler."""

    def __init__(self, count, last_used=None, rng=None):
        self.count = max(1, count)
        self._rng = rng or random
        self._last = last_used
        self._bag = []

    def next(self):
        if not self._bag:
            self._bag = list(range(1, self.count + 1))
            self._rng.shuffle(self._bag)
            if len(self._bag) > 1 and self._bag[-1] == self._last:
                self._bag[-1], self._bag[0] = self._bag[0], self._bag[-1]
        self._last = self._bag.pop()
        return self._last

    @property
    def last(self):
        return self._last



def ensure_pip_packages_visible():
    """Make background-`pip install`ed packages importable.

    Root cause out-lvrfly + out-slvjib (2026-12-28): the workflow
    backgrounds pip so the phone rings sooner; pip installs into
    the USER site-packages dir (~/.local/lib/pythonX.Y/
    site-packages), which did not exist when relay.py started, so
    site.py never put it on sys.path. importlib.invalidate_caches()
    alone cannot fix a MISSING sys.path entry -- every import of
    faster_whisper/numpy raised ModuleNotFoundError forever while
    pip reported exit=0, greeting worked, and every utterance
    decoded 0 chars. Add every site-packages dir pip could have
    used, then invalidate finder caches."""
    import importlib
    import site
    candidates = []
    try:
        candidates.append(site.getusersitepackages())
    except Exception:  # noqa: BLE001
        pass
    try:
        candidates.extend(site.getsitepackages())
    except Exception:  # noqa: BLE001
        pass
    for path in candidates:
        if path and path not in sys.path:
            sys.path.insert(0, path)
    importlib.invalidate_caches()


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
    """GitHub API call with retry on transport errors / 5xx.

    Never raises (audit A5): a URLError mid-call must not kill
    serve(). Returns (0, {}) when every attempt fails."""
    if not REPO or not TOKEN:
        return 0, {}
    data = None
    if body is not None:
        data = json.dumps(body).encode()
    last_status = 0
    for attempt in range(3):
        req = urllib.request.Request(f"{API}/{path}", method=method)
        req.add_header("Authorization", f"Bearer {TOKEN}")
        req.add_header("Accept", "application/vnd.github+json")
        if data is not None:
            req.add_header("Content-Type", "application/json")
        try:
            with urllib.request.urlopen(req, data=data,
                                        timeout=30) as resp:
                return resp.status, json.loads(resp.read() or b"{}")
        except urllib.error.HTTPError as e:
            last_status = e.code
            if e.code < 500 and e.code != 429:
                return e.code, {}
        except (urllib.error.URLError, OSError, ValueError) as exc:
            print(f"gh {method} {path.split('/')[0]} attempt {attempt} "
                  f"failed: {type(exc).__name__}", file=sys.stderr)
            last_status = 0
        time.sleep(1.0 * (attempt + 1))
    return last_status, {}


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
    for _ in range(4):
        if status not in (409, 422, 0) and status < 500:
            break
        time.sleep(1)
        get_status, get_data = gh("GET", path)
        if get_status == 200 and get_data.get("sha"):
            body["sha"] = get_data["sha"]
        status, data = gh("PUT", path, body)
    if status not in (200, 201):
        # Silent fallback-write failure hid the out-xb47m7 status/
        # transcript 404s (GITHUB_TOKEN contents:read). Log it.
        print(f"put_file {path} failed status={status}",
              file=sys.stderr, flush=True)
    return status, data


def get_file(path):
    """Fetch a repo file's bytes, or None. Never raises; large files
    (Contents API omits inline content >~1MB) fall back to the
    download_url with auth (audit A5/B19)."""
    try:
        status, data = gh("GET", path)
        if status != 200:
            return None
        content = data.get("content")
        if content:
            return base64.b64decode(content)
        url = data.get("download_url")
        if url:
            req = urllib.request.Request(url)
            req.add_header("Authorization", f"Bearer {TOKEN}")
            with urllib.request.urlopen(req, timeout=30) as resp:
                return resp.read()
        return None
    except Exception as exc:  # noqa: BLE001
        print(f"get_file failed: {type(exc).__name__}", file=sys.stderr)
        return None


# Rotation state: last greeting/filler variant used, persisted in
# the PRIVATE repo so consecutive calls never repeat. Prefetched in
# a background thread at startup (ringing/listen time), so pickup
# never waits on GitHub. Falls back to session-hash seeding.
_rotation = {"loaded": False, "greeting": None, "filler": None}
_rotation_lock = threading.Lock()


def load_rotation_state():
    try:
        raw = get_file("relay/rotation-state.json")
        data = json.loads(raw.decode()) if raw else {}
    except Exception:  # noqa: BLE001
        data = {}
    with _rotation_lock:
        _rotation["greeting"] = data.get("greeting")
        _rotation["filler"] = data.get("filler")
        _rotation["loaded"] = True
    log_timing("rotation_state", loaded=1,
               greeting=_rotation["greeting"] or 0,
               filler=_rotation["filler"] or 0)


def persist_rotation_state():
    with _rotation_lock:
        payload = {"greeting": _rotation["greeting"],
                   "filler": _rotation["filler"]}
    threading.Thread(
        target=put_file,
        args=("relay/rotation-state.json",
              json.dumps(payload).encode(), "relay rotation state"),
        daemon=True).start()


class RelayBus:
    """MQTT push channel to the agent, self-healing; GitHub is fallback.

    A monitor thread keeps the connection up: on drop it reconnects
    and resubscribes. Persistent session (clean_session=False, stable
    client id) lets the broker queue QoS1 messages while we are
    briefly offline. Payloads are encrypted+HMACed when a key is
    loaded (audit A1) and never retained; plaintext replies are
    rejected when a key is loaded.
    """

    def __init__(self, session, key=None):
        self.session = session
        self._mqtt_client_id = f"muse-runner-{session}-{uuid.uuid4().hex[:8]}"
        self.key = key
        self.mqtt = None
        self.replies = {}            # turn -> wav bytes or None (ping)
        self.reply_flags = {}        # turn -> {"end_call": bool}
        self.hold_turns = set()      # turns agent put on hold
        self.reply_event = threading.Event()
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self.subscribed = threading.Event()
        self.in_call = False
        self.announce_enabled = False
        self.runner_commit = ""
        self.chain_info = None
        self._monitor = None
        self._publish_threads = []
        # Streaming reply chunks (stream_reply.py): first audio ~1s
        # after agent starts TTS instead of ~5s file-mode. WAV on
        # `down` remains the fallback; dedupe by turn in serve().
        try:
            from stream_reply import ChunkReceiver
            self.chunks = ChunkReceiver()
        except Exception:  # noqa: BLE001 - chunk path is optional
            self.chunks = None
        self.chunk_turn_played = None
        self.chunk_interrupted_turn = None
        # Warm-dial requests (ring-gap fix 2026-12-28): the agent
        # asks the already-registered 24/7 listener to dial OUT
        # over this bus's `down` topic instead of dispatching a
        # fresh runner (~49s dispatch->ringing measured live
        # out-nx4vd9; warm path is MQTT + INVITE, ~2-3s). Requests
        # queue here; the listen loop polls and consumes them.
        # Minimal RelayBus surface: this queue + publish_dial_ack.
        self.dial_requests = []      # validated request dicts
        self._dial_seen = set()      # request_ids (dedupe copies)
        self.dial_event = threading.Event()
        self.next_turn_hint = 1
        self.on_chunk_pcm = None     # fn(pcm, turn, first, rate)
        self.active_hold_stop = None
        self._chunk_lock = threading.RLock()

    def start(self):
        if self._monitor is None:
            self._monitor = threading.Thread(
                target=self._monitor_loop, daemon=True)
            self._monitor.start()

    def _monitor_loop(self):
        from mqtt_relay import MqttRelay, topic, unique_client_id
        backoff = 1.0
        while not self._stop.is_set():
            mqtt = None
            try:
                mqtt = MqttRelay(
                    client_id=getattr(self, "_mqtt_client_id", None) or unique_client_id("muse-runner", self.session),
                    clean_session=False).connect()
                if self._stop.is_set():
                    # close() raced the connect: never subscribe
                    # after close returned (audit A12).
                    mqtt.close()
                    return
                mqtt.subscribe(topic(self.session, "down"), self._on_reply)
                if self.chunks is not None:
                    mqtt.subscribe(topic(self.session, "down-chunk"),
                                   self._on_chunk)
                if self.announce_enabled:
                    from mqtt_relay import control_topic
                    mqtt.subscribe(control_topic("discover"),
                                   self._on_discover)
                    mqtt.subscribe(control_topic("chain-discover"),
                                   self._on_chain_discover)
                with self._lock:
                    self.mqtt = mqtt
                self.subscribed.set()
                print("MQTT relay connected (subscribed down)",
                      file=sys.stderr, flush=True)
                log_timing("mqtt_connected", encrypted=int(bool(self.key)))
                backoff = 1.0
                while not self._stop.is_set() and mqtt.connected.is_set():
                    self._stop.wait(0.5)
                if not self._stop.is_set():
                    self.subscribed.clear()
                    print("MQTT relay dropped; reconnecting",
                          file=sys.stderr, flush=True)
            except Exception as exc:  # noqa: BLE001 - GitHub fallback
                self.subscribed.clear()
                print(f"MQTT relay unavailable: {type(exc).__name__}",
                      file=sys.stderr, flush=True)
            finally:
                self.subscribed.clear()
                with self._lock:
                    if self.mqtt is mqtt:
                        self.mqtt = None
                if mqtt is not None:
                    mqtt.close()
            if not self._stop.is_set():
                self._stop.wait(backoff)
                backoff = min(backoff * 2, 10.0)

    def _decode(self, payload):
        """Bytes -> payload dict or None (drop). Enforces encryption
        when a key is loaded."""
        try:
            data = json.loads(payload)
        except Exception:  # noqa: BLE001
            return None
        return mqtt_crypto.unwrap(data, key=self.key)

    def _on_reply(self, payload, retained=False):
        try:
            if not payload:
                return  # retained-clear marker (legacy)
            data = self._decode(payload)
            if data is None:
                print("MQTT reply dropped (undecryptable/plaintext)",
                      file=sys.stderr)
                return
            if data.get("type") == "dial_request":
                self._on_dial_request(data)
                return
            turn = data.get("turn")
            if not isinstance(turn, int) or not 0 <= turn <= 10000:
                return
            if data.get("hold"):
                with self._lock:
                    self.hold_turns.add(turn)
                log_timing("hold_requested", turn=turn)
                self.reply_event.set()
                return
            wav = None
            if data.get("wav_b64"):
                if len(data["wav_b64"]) > 3_000_000:
                    return  # size cap (audit B18)
                # validate=True: garbage must be rejected, not stored
                # as an empty-WAV ping.
                wav = base64.b64decode(data["wav_b64"], validate=True)
                if not wav:
                    return
            with self._lock:
                existing = self.replies.get(turn, "absent")
                if existing not in ("absent", None):
                    return  # duplicate delivery; first WAV wins
                if existing is None and wav is None:
                    return  # duplicate ping
                self.replies[turn] = wav
                if data.get("end_call"):
                    self.reply_flags[turn] = {"end_call": True}
            log_timing("reply_received_mqtt", turn=turn,
                       retained=int(retained),
                       end_call=int(bool(data.get("end_call"))),
                       sent_to_received_s=(
                           time.time() - data["sent_ts"]
                           if data.get("sent_ts") else -1))
            self.reply_event.set()
        except Exception as exc:  # noqa: BLE001
            print(f"MQTT reply parse failed: {type(exc).__name__}",
                  file=sys.stderr)

    def _on_chunk(self, payload, retained=False):
        data = self._decode(payload)
        if data is None or self.chunks is None:
            return
        turn = data.get("turn")
        if data.get("end_call") and isinstance(turn, int):
            with self._lock:
                self.reply_flags[turn] = {"end_call": True}
        events = []
        interim = bool(data.get("interim"))
        if interim:
            # Calm-wait line arriving cuts hold music (serve()
            # rearms it after the line). Done here, not only in
            # run_call wiring, so it can never be missed.
            hs = getattr(self, "active_hold_stop", None)
            if hs is not None and not hs.is_set():
                hs.set()
                log_timing("hold_stop", turn=turn,
                           via="interim_chunk")
        with self._chunk_lock:
            blocks = self.chunks.feed(data)
            rate = self.chunks.rate
            complete = self.chunks.complete
            for block in blocks:
                # Interim calm-wait line is NOT the reply: it must
                # not mark the turn played (that stopped hold music
                # live 2026-12-28 and it never restarted).
                first = (self.chunk_turn_played != turn
                         and not interim)
                if not interim:
                    self.chunk_turn_played = turn
                events.append((block, first, rate, interim))
        for block, first, rate, interim_flag in events:
            if self.on_chunk_pcm is not None:
                try:
                    self.on_chunk_pcm(block, turn, first, rate,
                                      interim_flag)
                except TypeError:
                    self.on_chunk_pcm(block, turn, first, rate)
        if events or complete:
            # transit_s: agent publish -> runner receipt (chunk
            # payload sent_ts). Live out-gkd8tm/out-k1cylc this
            # leg measured ~0.93-0.99s by cross-clock compare
            # while broker transit VM-side is ~0.14-0.19s;
            # log it directly so the next call proves where
            # the ~0.8s sits (broker/runner leg vs clock skew).
            log_timing("reply_chunk", turn=turn,
                       seq=data.get("seq"),
                       complete=int(complete),
                       transit_s=(time.time() - data["sent_ts"]
                                  if data.get("sent_ts") else -1))
            self.reply_event.set()

    def chunk_expect_turn(self, turn):
        with self._chunk_lock:
            if self.chunks is not None:
                self.chunks.expect_turn(turn)

    def chunk_status(self, turn):
        """(played_any_for_turn, complete_for_turn, rate) atomically."""
        with self._chunk_lock:
            if self.chunks is None:
                return False, False, 24000
            matched = self.chunk_turn_played == turn
            return (bool(matched and self.chunks.played_any),
                    bool(matched and self.chunks.complete),
                    self.chunks.rate)

    def interim_status(self, turn):
        """(interim_played, interim_done_ts) for turn."""
        with self._chunk_lock:
            if self.chunks is None or self.chunks.turn != turn:
                return False, None
            return (bool(self.chunks.interim_played),
                    self.chunks.interim_music_due_ts()
                    if hasattr(self.chunks, "interim_music_due_ts")
                    else self.chunks.interim_done_ts)

    def chunk_flush_with_holes(self):
        with self._chunk_lock:
            if self.chunks is None:
                return [], 24000
            return self.chunks.flush_with_holes(), self.chunks.rate

    def _publish(self, direction, payload, second_copy=True):
        def _post():
            from mqtt_relay import topic
            try:
                wire = mqtt_crypto.wrap(payload, key=self.key)
            except mqtt_crypto.KeyRequiredError as exc:
                log_timing("mqtt_fail_closed", direction=direction)
                print(f"MQTT publish aborted (fail closed): {exc}",
                      file=sys.stderr, flush=True)
                return
            for attempt in range(6):
                if self._stop.is_set():
                    return
                try:
                    with self._lock:
                        mqtt = self.mqtt
                    if mqtt is None or not mqtt.connected.is_set():
                        raise OSError("MQTT not connected")
                    # NOT retained (audit A1 + SPEED §2: retained
                    # never reaches late subscribers here anyway).
                    mqtt.publish_json(topic(self.session, direction),
                                      wire, retain=False, wait_ack=True)
                    if direction == "up" and payload.get("turn") is not None:
                        log_timing("transcript_published",
                                   turn=payload.get("turn"))
                    if second_copy:
                        # Second copy 1.5s later covers a watcher
                        # that was mid-reconnect for the first.
                        time.sleep(1.5)
                        with self._lock:
                            mqtt = self.mqtt
                        if mqtt is not None \
                                and mqtt.connected.is_set() \
                                and not self._stop.is_set():
                            mqtt.publish_json(
                                topic(self.session, direction), wire,
                                retain=False)
                    return
                except Exception as exc:  # noqa: BLE001
                    print(f"MQTT publish failed ({attempt}): "
                          f"{type(exc).__name__}",
                          file=sys.stderr, flush=True)
                    time.sleep(1.0)
        thread = threading.Thread(target=_post, daemon=True)
        self._publish_threads.append(thread)
        thread.start()

    def publish_transcript(self, payload):
        self.next_turn_hint = payload.get("turn", 0) + 1
        self._publish("up", payload)

    def publish_partial(self, payload):
        """Early partial transcript while he is still speaking, so
        the agent can start thinking. Single copy (no second-copy churn
        for the watcher), encrypted like everything else."""
        self._publish("up", payload, second_copy=False)

    def publish_status(self, status):
        self._publish("up", {"type": "status", "status": status,
                             "sent_ts": time.time()},
                      second_copy=False)

    def _reply_control(self, payload, expect_type, builder):
        """Shared validated encrypted responder for live listener /
        chain discovery (works even when brokers drop retained msgs)."""
        from mqtt_relay import NAMESPACE
        data = self._decode(payload)
        if not isinstance(data, dict) or data.get("type") != expect_type:
            return
        rt = data.get("reply_topic") or ""
        nonce = data.get("nonce") or ""
        if (not isinstance(rt, str)
                or not re.fullmatch(
                    rf"{re.escape(NAMESPACE)}/reply-[a-f0-9]{{10}}", rt)
                or not isinstance(nonce, str) or not 4 <= len(nonce) <= 32):
            return
        body = builder(nonce)
        if body is None:
            return
        try:
            wire = mqtt_crypto.wrap(body, key=self.key)
        except mqtt_crypto.KeyRequiredError:
            return
        with self._lock:
            mqtt = self.mqtt
        if mqtt is None or not mqtt.connected.is_set():
            return
        try:
            mqtt.publish_json(rt, wire, retain=False, qos=1)
        except Exception:  # noqa: BLE001
            pass

    def _on_discover(self, payload, retained=False):
        if self.in_call:
            return
        self._reply_control(
            payload, "who_is_listening",
            lambda nonce: {
                "type": "listener_here",
                "nonce": nonce,
                "session": self.session,
                "ts": time.time(),
                "runner_commit": self.runner_commit,
            })

    def _on_chain_discover(self, payload, retained=False):
        if not self.chain_info:
            return
        self._reply_control(
            payload, "chain_query",
            lambda nonce: {**self.chain_info, "nonce": nonce})

    def publish_listener_announce(self, runner_commit=""):
        """Publish retained encrypted listener heartbeat so dial_fast
        and watch_listener discover this listener without PRIVATE_REPO."""
        from mqtt_relay import control_topic
        payload = {"session": self.session,
                   "ts": time.time(),
                   "runner_commit": runner_commit}
        try:
            wire = mqtt_crypto.wrap(payload, key=self.key)
        except mqtt_crypto.KeyRequiredError:
            log_timing("mqtt_fail_closed", stage="announce")
            return False
        with self._lock:
            mqtt = self.mqtt
        if mqtt is None or not mqtt.connected.is_set():
            return False
        try:
            mqtt.publish_json(control_topic("current"), wire,
                              retain=True, qos=1, wait_ack=True)
            log_timing("listener_announce_mqtt", retained=1)
            return True
        except Exception as exc:  # noqa: BLE001 - best-effort
            print(f"MQTT announce failed: {type(exc).__name__}",
                  file=sys.stderr, flush=True)
            return False

    def publish_filler_needed(self, turn, language, speech_end_ts,
                              elapsed_s):
        """Signal the agent ONCE past FILLER_AFTER_S (3.0s) to speak
        a unique live-TTS calm-wait filler via --interim. Intentionally
        carries NO 'text' field so watchers never treat it as a
        transcript or stale-abort trigger."""
        self._publish("up", {"type": "filler_needed",
                             "turn": turn,
                             "language": language,
                             "speech_end_ts": speech_end_ts,
                             "elapsed_s": round(elapsed_s, 3),
                             "sent_ts": time.time()},
                      second_copy=False)

    # --- Warm dial (listener dials out on agent request) --------
    # Payload (encrypted+HMAC via _decode, like replies; plaintext
    # is dropped when a key is loaded, so a stranger on the public
    # broker cannot make the listener call anyone):
    #   {"type": "dial_request", "request_id": str,
    #    "session": "out-xxxxxx", "greeting_url": "" | private-repo
    #    path | https URL, "max_seconds": int,
    #    "sent_ts": epoch, "expires_ts": epoch}
    # Expiry is load-bearing: dial_fast.py falls back to a fresh
    # workflow dispatch if no ack lands in ~8s, so a request the
    # listener only reaches later (e.g. queued during an inbound
    # call) must be dropped, never dialled as a second call.
    def _on_dial_request(self, data):
        import re
        now = time.time()
        request_id = data.get("request_id")
        session = data.get("session")
        greeting_url = data.get("greeting_url") or ""
        if not isinstance(request_id, str) or not re.fullmatch(
                r"[A-Za-z0-9_-]{4,64}", request_id):
            return
        if not isinstance(session, str) or not re.fullmatch(
                r"[A-Za-z0-9][A-Za-z0-9_-]{3,40}", session):
            return
        if session == self.session:
            return  # outbound session must be its own topics/files
        if not isinstance(greeting_url, str) \
                or len(greeting_url) > 300 \
                or ".." in greeting_url \
                or (greeting_url and not (
                    greeting_url.startswith("relay/")
                    or greeting_url.startswith("https://"))):
            return
        try:
            sent_ts = float(data.get("sent_ts") or 0)
            expires_ts = float(data.get("expires_ts") or 0)
            max_seconds = int(data.get("max_seconds") or 900)
        except (TypeError, ValueError):
            return
        if not (0 < expires_ts - sent_ts <= 60) \
                or expires_ts < now or sent_ts > now + 30:
            log_timing("dial_request_dropped", reason="expired")
            return
        greeting_text = data.get("greeting_text") or ""
        greeting_lang = data.get("greeting_language") or "en"
        if not isinstance(greeting_text, str) or len(greeting_text) > 300:
            return
        if greeting_lang not in ("en", "hi"):
            greeting_lang = "en"
        with self._lock:
            if request_id in self._dial_seen:
                return  # dial_fast republishes once; dial once
            self._dial_seen.add(request_id)
            req_entry = {
                "request_id": request_id, "session": session,
                "greeting_url": greeting_url,
                "greeting_text": greeting_text.strip(),
                "greeting_language": greeting_lang,
                "max_seconds": max(60, min(2700, max_seconds)),
                "sent_ts": sent_ts, "expires_ts": expires_ts,
                "received_ts": now}
            if self.in_call:
                # Immediately tell dial_fast we're busy so it falls
                # back at once instead of waiting for ack timeout.
                log_timing("dial_request_in_call_ack")
                self.publish_dial_ack(req_entry, "in-call")
                return
            self.dial_requests.append(req_entry)
        log_timing("dial_request_received",
                   queue=len(self.dial_requests),
                   custom_greeting=int(bool(greeting_url)),
                   agent_greeting=int(bool(greeting_text.strip())))
        self.dial_event.set()

    def take_dial_request(self):
        """Next unexpired dial request, or None. Expired queued
        requests are dropped here too (see expiry note above)."""
        now = time.time()
        with self._lock:
            while self.dial_requests:
                req = self.dial_requests.pop(0)
                if req["expires_ts"] >= now:
                    if not self.dial_requests:
                        self.dial_event.clear()
                    return req
                log_timing("dial_request_dropped", reason="stale_queue")
            self.dial_event.clear()
        return None

    def publish_dial_ack(self, req, status):
        """Ack on the LISTENER session's `up` topic (dial_fast.py
        subscribes there; the outbound session's own status stream
        starts with set_status(session, "calling")). Sent only
        when dialling actually starts, never on mere receipt, so
        no-ack still means the fallback dispatch is safe."""
        self._publish("up", {"type": "dial_ack",
                             "request_id": req["request_id"],
                             "session": req["session"],
                             "status": status,
                             "sent_ts": time.time()},
                      second_copy=False)

    def take_reply(self, turn):
        """(found, wav_bytes_or_None_for_ping); prunes stale turns."""
        with self._lock:
            for stale in [t for t in self.replies if t < turn]:
                del self.replies[stale]
            if turn in self.replies:
                return True, self.replies.pop(turn)
        return False, None

    def pop_end_call(self, turn):
        with self._lock:
            return bool(self.reply_flags.pop(turn, {}).get("end_call"))

    def peek_end_call(self, turn):
        with self._lock:
            return bool(self.reply_flags.get(turn, {}).get("end_call"))

    def close(self):
        self._stop.set()
        # Join publishers briefly so no publish resurrects state
        # after close (audit A12); bounded so close never hangs.
        deadline = time.time() + 2
        for thread in self._publish_threads:
            thread.join(timeout=max(0, deadline - time.time()))
        with self._lock:
            mqtt, self.mqtt = self.mqtt, None
        if mqtt is not None:
            try:
                from mqtt_relay import topic
                # Clear any legacy retained state on the topics.
                mqtt.clear_retained(topic(self.session, "up"))
                mqtt.clear_retained(topic(self.session, "down"))
                time.sleep(0.3)
            except Exception:  # noqa: BLE001
                pass
            mqtt.close()
        if self._monitor is not None:
            self._monitor.join(timeout=0.5)


def wav_to_pcm8k(data: bytes) -> bytes:
    """Back-compat wrapper: decode a WAV to 8kHz mono s16 PCM."""
    return wav_to_pcm(data, 8000)


def dial_out(client, cfg, session):
    """INVITE the owner; return (connected Call or None, SIP status or
    None on timeout). 486 Busy (he is already in a call) must be
    distinguishable from 603 Decline / no-answer so the caller can
    retry busy instead of reporting a generic failure."""
    target = cfg["target"]
    if not target.startswith("sip:"):
        target = f"sip:{target}" if "@" in target else \
            f"sip:{target}@{client.domain}"
    call = Call(client, "0.0.0.0", 9, "PCMU")
    media_ip, media_port = call.media_address()
    # Opus first (48k clarity + FEC), G.711 fallback; if libopus is
    # missing the offer is G.711-only and the call still works.
    sdp = build_sdp(client.username, media_ip, media_port)
    timer_headers = {"Supported": "timer",
                     "Session-Expires": "180;refresher=uac", "Min-SE": "90"}
    cseq = client.request("INVITE", target, timer_headers, body=sdp,
                          to_uri=target)
    branch = client.last_branch
    deadline = time.time() + 90
    auth_tries = 0
    while time.time() < deadline:
        try:
            msg = client.receive(timeout=max(1, deadline - time.time()))
        except ConnectionClosed:
            print("SIP connection closed during INVITE", file=sys.stderr)
            return None, None
        if msg is None:
            break
        log_sip(msg)
        if msg.status in (401, 407):
            auth_tries += 1
            if auth_tries > 2:  # cap auth loop (audit B16)
                print("INVITE auth loop capped", file=sys.stderr)
                return None, msg.status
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
            parsed = parse_sdp_audio(msg.body) \
                if parse_sdp_audio else None
            choice = choose_codec(parsed) if parsed else None
            if not parsed or not choice or not parsed["ip"] \
                    or not parsed["port"]:
                # Peer accepted nothing we support / invalid media:
                # ACK then BYE, fail cleanly (audit A7). Sending a
                # codec they did not accept = silence on his phone.
                print("200 OK with no supported codec/media; ACK+BYE",
                      file=sys.stderr)
                call.set_dialog(target, to_tag, sdp, we_are_uac=True,
                                remote_contact=uri_of(
                                    msg.header("contact")),
                                route_set=list(reversed(
                                    record_route_set(msg))),
                                local_tag=client.from_tag)
                try:
                    call.dialog_request("ACK", cseq=cseq)
                    call.dialog_request("BYE")
                except OSError:
                    pass
                return None, 488
            call.remote = (parsed["ip"], parsed["port"])
            try:
                call.set_codec(*choice)  # BEFORE start_recorder()
            except Exception as exc:  # noqa: BLE001
                print(f"set_codec failed: {exc}; ACK+BYE",
                      file=sys.stderr)
                return None, 488
            log_timing("codec", codec=choice[0], pt=choice[1],
                       rate=call.sample_rate,
                       runner_commit=os.environ.get(
                           "GITHUB_SHA", "")[:12] or "unknown",
                       opus_available=int(OPUS_AVAILABLE),
                       aec_available=int(aec_status()[0]),
                       aec_engine=aec_status()[1] or "none")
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




def collect_combined(call, first, deadline, grace_seconds=6.0,
                     max_collect_seconds=75.0, partial_text_fn=None,
                     resume_grace_s=RESUME_GRACE_S,
                     complete_grace_s=RESUME_GRACE_COMPLETE_S,
                     incomplete_grace_s=RESUME_GRACE_INCOMPLETE_S):
    """Combine first utterance with everything already queued, plus
    keep waiting while he is mid-sentence again (VAD active), so an
    endpoint split recombines into ONE turn instead of answering a
    partial sentence. The wait-while-speaking cap is at least 4s
    (audit B4); segment STT runs behind it meanwhile.

    2026-12-28 (mid-sentence interruption + reply pause): after
    the endpoint fires there is a resume grace during which
    resumed speech (VAD or a queued utterance) extends the turn
    instead of becoming a second turn the agent talks over. Adaptive
    (polled every loop, partials land during the grace): partial
    ends mid-thought ("...and", "...but") -> stretch to
    incomplete_grace_s so a thinking pause is not cut; partial
    sounds complete -> shrink to complete_grace_s and publish
    fast; no partial yet (short utterance, STT still running) ->
    resume_grace_s. STT decode runs behind the grace meanwhile
    (tentative decode starts even earlier, in converse VAD), so
    grace is rarely the critical path unless STT is fast."""
    items = [first]
    started = time.time()
    deadline = min(deadline, started + max_collect_seconds)
    hard_cap = started + max(grace_seconds, 4.0)
    grace_deadline = started + resume_grace_s
    while time.time() < deadline:
        queued = call.drain_utterances_meta()
        if queued:
            items.extend(queued)
            grace_deadline = time.time() + resume_grace_s
            hard_cap = time.time() + max(grace_seconds, 4.0)
            continue
        speaking = call.vad_speaking.is_set() and not call.ended.is_set()
        if speaking and time.time() < hard_cap:
            time.sleep(0.03)
            continue
        if partial_text_fn is not None:
            # Adaptive grace, re-polled: the partial for this turn
            # may land (or update) during the grace window.
            try:
                partial = (partial_text_fn() or "").strip()
            except Exception:  # noqa: BLE001
                partial, partial_text_fn = "", None
            if partial:
                if sentence_looks_incomplete(partial):
                    grace_deadline = min(
                        hard_cap,
                        max(grace_deadline,
                            started + incomplete_grace_s))
                else:
                    grace_deadline = min(
                        grace_deadline,
                        started + complete_grace_s)
        if time.time() < grace_deadline and not call.ended.is_set():
            time.sleep(0.03)
            continue
        break
    return items

def _scale_pcm16(pcm: bytes, gain: float, fade_in_samples: int = 0) -> bytes:
    """Scale s16le mono PCM safely with optional linear fade-in.

    Uses numpy when installed (fast on 48kHz music loops) and falls
    back cleanly to stdlib array.array on minimal runtimes.
    """
    n_bytes = len(pcm) // 2 * 2
    if not n_bytes:
        return b""
    try:
        import numpy as np
        arr = np.frombuffer(pcm[:n_bytes], dtype=np.int16).astype(np.float32)
        arr *= gain
        if fade_in_samples > 0 and len(arr):
            k = min(fade_in_samples, len(arr))
            arr[:k] *= np.linspace(0.0, 1.0, k, dtype=np.float32)
        return np.clip(arr, -32768, 32767).astype(np.int16).tobytes()
    except ImportError:
        import array as _array
        samples = _array.array("h")
        samples.frombytes(pcm[:n_bytes])
        fade_n = min(fade_in_samples, len(samples)) if fade_in_samples > 0 else 0
        for i in range(len(samples)):
            scale = gain * (i / fade_n) if i < fade_n else gain
            v = int(samples[i] * scale)
            samples[i] = -32768 if v < -32768 else (32767 if v > 32767 else v)
        return samples.tobytes()


LEAD_IN_S = 0.12  # silence before first speech chunk


def with_lead_in(pcm, sample_rate, lead_s=LEAD_IN_S):
    """Prepend a short silence lead-in to first speech audio.

    Live greeting WAVs (out-k1cylc/nx4vd9) start speaking ~40ms in
    with near-peak amplitude in the second 50ms -- no ramp. The
    RTP stream itself is continuous silence (DTX off), but the
    phone-side earpiece/VAD/noise-gate still ramps on the first
    syllable after pickup, eating e.g. the "Hey"/"Haan". 120ms of
    silence lets that ramp open before speech; cost is 120ms on
    the first chunk only, not per chunk."""
    if not pcm or lead_s <= 0:
        return pcm
    return b"\x00" * (int(sample_rate * lead_s) * 2) + pcm


def serve(call, bus, session, deadline, transcribe, play_pcm,
          play_filler, put_file_fn=put_file, get_file_fn=get_file,
          reply_wait=REPLY_WAIT_SECONDS, transcribe_items=None,
          flush_playback=None, queue_pcm=None, mode="owner",
          caller_uri="", greeting_variant=0, sample_rate=8000,
          play_wav_file=None, play_hold=None,
          hold_after=HOLD_AFTER_S, request_greeting=False,
          call_direction="inbound", live_signoff=False,
          wait_playback_idle=None, filler_on_stt=True,
          partial_text_fn=None, greeting_suggestion="",
          greeting_language="hi", agent_composed_greeting=False):
    """Turn loop, factored out of main() for simulation testing.

    transcribe(pcm_bytes) -> (text, language)
    transcribe_items(items) -> (text, language): segment-parallel
        STT join (segments transcribed while he was still speaking);
        falls back to transcribe(joined pcm) when None.
    play_pcm(pcm_bytes) -> status str ("played"/"interrupted"/...)
        or None for legacy fakes (treated as played).
    play_filler() -> instant ack/filler while STT+agent run (None to
        disable pre-recorded fillers completely).
    play_wav_file(path) -> play a pre-rendered WAV (screening only).
    request_greeting: emit a live greeting turn (turn=1, type=greeting)
        on connect without blocking listening (replaces pre-recorded
        greetings so the agent greets in its own live voice/mind).
    live_signoff: on goodbye, wait for the agent's live closing reply
        (capped at 10s for plain goodbye) instead of playing any
        pre-recorded signoff-*.wav.
    hold_after: legacy, ignored -- music never auto-starts on a
        timer (out-k1cylc); only after the interim calm-wait line.
    mode: "owner" (normal relay + goodbye hang-up) or "screening"
        (stranger; agent runs screening.py, end_call flag closes).
    Returns number of turns answered-or-attempted.
    """
    from goodbye import detect_goodbye, pick_signoff
    turn = 0
    pending_reply_turn = None  # late reply worth playing next loop
    pending_since = 0.0
    unanswered_segments = []   # [(turn, text)] coalesced across waits
    last_signoff_idx = None
    lang_pinner = CallLanguagePinner(switch_turns=2)
    greeting_active = False
    greeting_poll_until = 0.0
    greeting_next_poll = 0.0
    greeting_turn = 1

    def _chunk_expect(t):
        if hasattr(bus, "chunk_expect_turn"):
            bus.chunk_expect_turn(t)
        elif getattr(bus, "chunks", None) is not None:
            bus.chunks.expect_turn(t)

    def _chunk_status(t):
        if hasattr(bus, "chunk_status"):
            return bus.chunk_status(t)
        ch = getattr(bus, "chunks", None)
        if ch is None:
            return False, False, 24000
        matched = getattr(bus, "chunk_turn_played", None) == t
        return (bool(matched and getattr(ch, "played_any", False)),
                bool(matched and getattr(ch, "complete", False)),
                getattr(ch, "rate", 24000))

    def _chunk_flush_holes():
        if hasattr(bus, "chunk_flush_with_holes"):
            return bus.chunk_flush_with_holes()
        ch = getattr(bus, "chunks", None)
        if ch is None:
            return [], 24000
        return ch.flush_with_holes(), getattr(ch, "rate", 24000)

    def _wait_idle():
        if wait_playback_idle is not None:
            wait_playback_idle(timeout=10.0)

    def play_signoff(language):
        nonlocal last_signoff_idx
        signoff = pick_signoff(language, exclude=last_signoff_idx)
        last_signoff_idx = signoff["index"]
        name = signoff["wav48"] if sample_rate == 48000 \
            else signoff["wav"]
        try:
            if play_wav_file is not None:
                play_wav_file(name)
            else:
                with open(name, "rb") as f:
                    play_pcm(wav_to_pcm(f.read(), sample_rate))
        except Exception as exc:  # noqa: BLE001
            print(f"sign-off playback failed: {type(exc).__name__}",
                  file=sys.stderr)
        return signoff

    def try_play_greeting():
        """Non-blocking poll for the agent's live turn=1 greeting."""
        nonlocal greeting_active, greeting_next_poll
        if not greeting_active:
            return
        ch_played, ch_complete, _ = _chunk_status(greeting_turn)
        if ch_complete:
            greeting_active = False
            return
        if ch_played:
            return  # currently streaming live greeting
        found, wav = bus.take_reply(greeting_turn)
        if found and wav:
            try:
                log_timing("reply_playback_start", turn=greeting_turn,
                           via="mqtt", greeting=1)
                if flush_playback is not None:
                    flush_playback()
                play_pcm(with_lead_in(
                    wav_to_pcm(wav, sample_rate), sample_rate))
            except Exception as exc:  # noqa: BLE001
                print(f"Live greeting playback failed: "
                      f"{type(exc).__name__}", file=sys.stderr)
            greeting_active = False
            return
        now = time.time()
        if now >= greeting_poll_until:
            greeting_active = False
            return
        if found or now >= greeting_next_poll:
            try:
                data = get_file_fn(
                    f"relay/{session}/reply-{greeting_turn}.wav")
            except Exception as exc:  # noqa: BLE001
                print(f"GitHub greeting poll failed: "
                      f"{type(exc).__name__}", file=sys.stderr)
                data = None
            if data:
                ch_p, ch_c, _ = _chunk_status(greeting_turn)
                if not ch_p and not ch_c:
                    try:
                        log_timing("reply_playback_start",
                                   turn=greeting_turn,
                                   via="github", greeting=1)
                        if flush_playback is not None:
                            flush_playback()
                        play_pcm(with_lead_in(
                            wav_to_pcm(data, sample_rate),
                            sample_rate))
                    except Exception as exc:  # noqa: BLE001
                        print(f"GitHub greeting decode failed: "
                              f"{type(exc).__name__}", file=sys.stderr)
                greeting_active = False
                return
            greeting_next_poll = now + (0.4 if found else 1.5)

    def try_play_pending():
        """Play a late reply if the call is alive and he is not
        mid-sentence; returns True when resolved (played/dropped)."""
        nonlocal pending_reply_turn
        if pending_reply_turn is None:
            return True
        if time.time() - pending_since > 60:
            print("Dropping stale pending reply", file=sys.stderr)
            pending_reply_turn = None
            return True
        if call.vad_speaking.is_set() or (
                call.queued_utterances()
                if hasattr(call, "queued_utterances") else False):
            return False  # he is speaking; do not talk over him
        found, wav = bus.take_reply(pending_reply_turn)
        if found and wav:
            try:
                log_timing("late_reply_playback", turn=pending_reply_turn)
                if flush_playback is not None:
                    flush_playback()
                status = play_pcm(wav_to_pcm(wav, sample_rate))
                if status in ("interrupted", "flushed"):
                    return False  # keep pending, retry next loop
            except Exception as exc:  # noqa: BLE001
                print(f"Late reply playback failed: "
                      f"{type(exc).__name__}", file=sys.stderr)
            pending_reply_turn = None
            return True
        if found:
            pending_reply_turn = None
            return True
        return False

    if request_greeting and mode == "owner" and not call.ended.is_set():
        # Emit greeting as turn=1 so both watch_listener.py and
        # watch_turn.py <session> 1 wake immediately with zero
        # watcher changes. Never block listening if he speaks first.
        turn = 1
        greeting_turn = 1
        # Live greeting: emitted the instant serve() starts (no
        # STT-load wait before it); agent speaks it live via TTS.
        greeting_active = True
        greeting_poll_until = time.time() + 12.0
        greeting_next_poll = time.time()  # poll immediately, no 1.5s wait
        _chunk_expect(turn)
        g_payload = {
            "turn": turn, "type": "greeting",
            "text": ("[CALL_CONNECTED] Greet "
                     + (OWNER_NAME or "the owner")
                     + " LIVE right now, unique line, nothing "
                     "pre-recorded. Suggested: "
                     + greeting_suggestion),
            "language": greeting_language, "mode": mode,
            "suggested_line": greeting_suggestion,
            "suggested_language": greeting_language,
            "agent_composed": bool(agent_composed_greeting),
            "direction": call_direction,
            "caller_uri": caller_uri,
            "publish_ts": time.time(),
        }
        log_timing("greeting_requested", turn=turn,
                   direction=call_direction, live=1,
                   agent_composed=int(bool(agent_composed_greeting)))
        bus.publish_transcript(g_payload)
        threading.Thread(
            target=put_file_fn,
            args=(f"relay/{session}/user-{turn}.txt",
                  json.dumps(g_payload, ensure_ascii=False).encode(),
                  f"relay greeting turn {turn}"),
            daemon=True).start()

    while time.time() < deadline and not call.ended.is_set():
        try_play_greeting()
        try_play_pending()
        # Wait for the next utterance in short slices so a live
        # greeting or late reply plays promptly as soon as it arrives.
        first = None
        while time.time() < deadline and not call.ended.is_set():
            slice_s = 0.1 if greeting_active else 2.0
            first = call.next_utterance_meta(
                None, min(deadline, time.time() + slice_s))
            if first is not None:
                break
            try_play_greeting()
            try_play_pending()
        if first is None:
            break
        if call.ended.is_set():
            print("Utterance arrived after BYE; not processing",
                  file=sys.stderr)
            break
        greeting_active = False
        items = collect_combined(call, first, deadline,
                                 partial_text_fn=partial_text_fn)
        if call.ended.is_set():
            print("Call ended while collecting utterances; "
                  "not processing", file=sys.stderr)
            break
        # Immediate STT-start filler only when filler_on_stt=True
        # (screening); the owner gets at most ONE filler, only on a
        # genuinely long wait (FILLER_AFTER_S=7s, 2026-12-28: at 5s
        # it fired almost every turn and annoyed him). Hold music
        # never auto-starts on a timer (out-k1cylc): only after the
        # agent's live interim calm-wait line.
        if play_filler is not None and filler_on_stt:
            threading.Thread(target=play_filler, daemon=True).start()
        gap = b"\x00" * int(sample_rate * 0.3) * 2  # 0.3s gaps
        pcm = gap.join(item[0] for item in items)
        speech_end = items[-1][2]
        stt_started = time.time()
        try:
            if transcribe_items is not None:
                text, language = transcribe_items(items)
            else:
                text, language = transcribe(pcm)
        except Exception as exc:  # noqa: BLE001 - audit A5
            print(f"STT failed this turn: {type(exc).__name__}; "
                  "continuing call", file=sys.stderr, flush=True)
            continue
        stt_done = time.time()
        text = (text or "").strip()
        # Length only: transcript text never enters public logs.
        print(f"caller turn ({language}, {len(items)} utterance(s), "
              f"{len(text)} chars)", file=sys.stderr, flush=True)
        if not text:
            continue
        language = lang_pinner.update(text, language)
        turn += 1
        # A new spoken turn supersedes any interrupted/stale reply.
        pending_reply_turn = None
        # Coalescing: preserve unanswered prior speech so the agent
        # always sees the full combined context instead of starving.
        unanswered_segments.append((turn, text))
        if len(unanswered_segments) > 4:
            unanswered_segments = unanswered_segments[-4:]
        coalesced = len(unanswered_segments) > 1
        context_text = " ".join(t for _, t in unanswered_segments)
        if len(context_text) > 1000:
            context_text = context_text[-1000:]
        gb = detect_goodbye(text, language) if mode == "owner" else None
        payload = {"turn": turn, "text": text, "language": language,
                   "mode": mode, "caller_uri": caller_uri,
                   "greeting_variant": greeting_variant,
                   "utterances": len(items),
                   "speech_end_ts": speech_end,
                   "stt_done_ts": stt_done,
                   "publish_ts": time.time()}
        if coalesced:
            payload["coalesced_turns"] = [t for t, _ in unanswered_segments]
            payload["context_text"] = context_text
            log_timing("turn_coalesced", turn=turn,
                       merged=len(unanswered_segments),
                       context_chars=len(context_text))
        if gb is not None and gb.is_goodbye:
            payload["end_call"] = True
            payload["goodbye"] = gb.as_dict()
        log_timing("transcript_ready", turn=turn,
                   utterances=len(items),
                   speech_end_to_stt_done_s=stt_done - speech_end,
                   stt_s=stt_done - stt_started)
        _chunk_expect(turn)
        bus.publish_transcript(payload)
        threading.Thread(
            target=put_file_fn,
            args=(f"relay/{session}/user-{turn}.txt",
                  json.dumps(payload, ensure_ascii=False).encode(),
                  f"relay user turn {turn}"),
            daemon=True).start()
        if gb is not None and gb.is_goodbye and not gb.has_task \
                and not live_signoff:
            # Legacy path (screening / callers with live_signoff=False):
            # pre-rendered sign-off + BYE immediately.
            if flush_playback is not None:
                flush_playback()  # cut filler
            play_signoff(gb.language)
            call._bye = True
            log_timing("goodbye_end", turn=turn)
            return turn
        # Wait for the agent's reply: MQTT chunks/WAV first, GitHub
        # fallback poll. Cap 30s (10s for plain live goodbye), abort
        # instantly on BYE.
        wait_cap = min(reply_wait, 10.0) if (
            gb is not None and gb.is_goodbye
            and not gb.has_task and live_signoff) else reply_wait
        reply_deadline = min(deadline, time.time() + wait_cap)
        played = False
        end_after_reply = bool(gb is not None and gb.is_goodbye)
        next_poll = time.time() + 1.5
        chunk_gap_since = None
        wait_started = time.time()
        wait_started_mono = time.monotonic()
        speech_end_elapsed_base = max(0.0, wait_started - speech_end)
        extra_fillers = 0
        filler_requested = False
        # Filler/ack only when play_filler is enabled (screening).
        next_filler_at = speech_end + FILLER_AFTER_S
        # Hold state (2026-12-28 pause contract):
        # - 0..3.0s: silent reply window (zero fillers, zero music).
        # - >=3.0s: emit filler_needed ONCE so the agent speaks one
        #   unique live-TTS filler (--interim); never prerecorded.
        # - >=8.0s: start hold music automatically if still waiting
        #   (or earlier right after an agent-sent --interim line
        #   finishes). Never over an active interim line, never on
        #   goodbye turns, never after reply audio started.
        hold_stop = threading.Event()
        hold_thread = [None]
        hold_started = [False]
        hold_deadline_extended = [False]
        music_armed = [False]  # 8.0s timer or interim done -> allowed
        if hasattr(bus, "active_hold_stop"):
            bus.active_hold_stop = hold_stop

        def start_hold(trigger="interim_done"):
            nonlocal hold_stop
            if hold_started[0] or play_hold is None or mode != "owner" \
                    or end_after_reply or not music_armed[0]:
                return
            # Re-check at start time (not just loop top): never
            # start music over/after a reply that just landed.
            _ch_p, _ch_c, _ = _chunk_status(turn)
            if _ch_p or _ch_c or turn in getattr(bus, "replies", {}):
                return
            if hold_stop.is_set():
                # Interim line set it before music ever started;
                # music needs a fresh stop event or it exits
                # instantly (double-start in sim A).
                hold_stop = threading.Event()
                if hasattr(bus, "active_hold_stop"):
                    bus.active_hold_stop = hold_stop
            hold_started[0] = True
            log_timing("hold_announce", turn=turn, trigger=trigger,
                       after_s=round(time.time() - wait_started, 2))
            hold_thread[0] = threading.Thread(
                target=lambda hs=hold_stop: play_hold(language, hs),
                daemon=True)
            hold_thread[0].start()

        def stop_hold(flush=True):
            if hasattr(bus, "active_hold_stop") \
                    and bus.active_hold_stop is hold_stop:
                bus.active_hold_stop = None
            if hold_started[0] and not hold_stop.is_set():
                hold_stop.set()
                log_timing("hold_stop", turn=turn)
                if flush and flush_playback is not None:
                    flush_playback()  # cut music/announcement now

        while time.time() < reply_deadline and not call.ended.is_set():
            if hold_started[0] \
                    and getattr(call, "vad_speaking", None) is not None \
                    and call.vad_speaking.is_set():
                # Caller speaks over hold music: stop, listen to him.
                stop_hold(flush=True)
                log_timing("hold_barge_in", turn=turn)
                break
            if turn in getattr(bus, "hold_turns", set()) \
                    and not hold_deadline_extended[0]:
                # Agent flagged long work: extend wait once (real 300s
                # cap, never sliding forward forever).
                hold_deadline_extended[0] = True
                reply_deadline = min(deadline, max(reply_deadline,
                                                   wait_started + 300))
            ch_played, ch_complete, ch_rate = _chunk_status(turn)
            _reply_started = (turn in getattr(bus, "replies", {}) or ch_played)
            # Follow-up speech arrived during wait before any reply
            # started: break immediately and answer it instead of
            # stalling behind a stale reply.
            if not _reply_started and not end_after_reply \
                    and hasattr(call, "queued_utterances") \
                    and call.queued_utterances() > 0:
                stop_hold(flush=True)
                log_timing("wait_preempted_by_speech", turn=turn)
                break
            # Monotonic elapsed time since speech_end (immune to
            # NTP/wall-clock jumps during a wait).
            _elapsed_since_speech = (
                speech_end_elapsed_base
                + (time.monotonic() - wait_started_mono))
            # Interim calm-wait line status (agent-sent live TTS).
            _interim_played, _interim_done = (False, None)
            if hasattr(bus, "interim_status"):
                _interim_played, _interim_done = \
                    bus.interim_status(turn)
            # 3.0s mark: ask the agent ONCE for a unique live-TTS
            # calm-wait filler (never prerecorded, never repeated).
            if (mode == "owner" and not filler_requested
                    and not _reply_started and not _interim_played
                    and not end_after_reply and not hold_started[0]
                    and _elapsed_since_speech >= FILLER_AFTER_S
                    and not call.ended.is_set()):
                filler_requested = True
                log_timing("filler_needed", turn=turn,
                           after_s=round(_elapsed_since_speech, 2))
                if hasattr(bus, "publish_filler_needed"):
                    try:
                        bus.publish_filler_needed(
                            turn, language, speech_end,
                            _elapsed_since_speech)
                    except Exception:  # noqa: BLE001 - best-effort
                        pass
            if hold_started[0] and hold_stop.is_set() \
                    and _interim_played and not _reply_started \
                    and not end_after_reply:
                hold_started[0] = False
                hold_stop = threading.Event()
                if hasattr(bus, "active_hold_stop"):
                    bus.active_hold_stop = hold_stop
                log_timing("hold_rearm_after_interim", turn=turn)
            # Hold music starts either (a) promptly after an
            # agent-sent --interim calm-wait line finishes, or
            # (b) at >=HOLD_MUSIC_AFTER_S (8.0s) if still waiting
            # with no reply and no interim line mid-playback.
            _interim_music_due = (_interim_done is not None
                                  and time.time() >= _interim_done)
            _timer_music_due = (
                _elapsed_since_speech >= HOLD_MUSIC_AFTER_S
                and not (_interim_played and _interim_done is None))
            _music_due = _interim_music_due or _timer_music_due
            if _music_due:
                music_armed[0] = True
            if not hold_started[0] and play_hold is not None \
                    and mode == "owner" and not end_after_reply \
                    and not _reply_started and _music_due \
                    and not (_interim_played
                             and _interim_done is None):
                start_hold(trigger=("interim_done"
                                    if _interim_music_due
                                    else "timer_8s"))
                if not hold_deadline_extended[0]:
                    hold_deadline_extended[0] = True
                    reply_deadline = min(deadline, max(reply_deadline,
                                                       wait_started + 300))
            if hold_started[0] and ch_played:
                # Streaming reply already flushed & queued chunk 0 on
                # the MQTT thread; stop music without flushing chunk 0!
                stop_hold(flush=False)
            if ch_complete:
                if getattr(bus, "chunk_interrupted_turn", None) == turn:
                    # Barge-in flushed the chunk playback: fall back
                    # to the full WAV instead of claiming delivery.
                    bus.chunk_interrupted_turn = None
                else:
                    played = True  # streamed chunks enqueued
                    break
            if ch_played and not ch_complete:
                # Playback started but final chunk has a hole: after
                # 1.5s flush what we have rather than stalling.
                if chunk_gap_since is None:
                    chunk_gap_since = time.time()
                elif time.time() - chunk_gap_since > 1.5 \
                        and queue_pcm is not None:
                    blocks, hole_rate = _chunk_flush_holes()
                    for block in blocks:
                        queue_pcm(block, hole_rate)
                    played = True
                    break
            found, wav = bus.take_reply(turn)
            if found and wav:
                _, ch_c_now, _ = _chunk_status(turn)
                if ch_c_now:
                    played = True  # chunks beat the WAV; ignore dup
                    break
                try:
                    stop_hold(flush=True)
                    log_timing("reply_playback_start", turn=turn,
                               via="mqtt")
                    if flush_playback is not None:
                        flush_playback()  # cut filler, reply now
                    status = play_pcm(wav_to_pcm(wav, sample_rate))
                    if status in ("interrupted", "flushed"):
                        # Barge-in during reply: NOT played. Keep it
                        # pending for replay unless a new turn arrives.
                        pending_reply_turn = turn
                        pending_since = time.time()
                        if hasattr(bus, "replies"):
                            bus.replies[turn] = wav
                    else:
                        played = True
                except Exception as exc:  # noqa: BLE001
                    print(f"Reply WAV decode failed: "
                          f"{type(exc).__name__}", file=sys.stderr)
                break
            if found or time.time() >= next_poll:
                try:
                    data = get_file_fn(
                        f"relay/{session}/reply-{turn}.wav")
                except Exception as exc:  # noqa: BLE001 - audit A5
                    print(f"GitHub reply poll failed: "
                          f"{type(exc).__name__}", file=sys.stderr)
                    data = None
                if data:
                    _, ch_c_now, _ = _chunk_status(turn)
                    if ch_c_now:
                        played = True
                        break
                    try:
                        # Stop hold thread BEFORE starting playback so
                        # it cannot queue music frames after the reply.
                        stop_hold(flush=False)
                        log_timing("reply_playback_start", turn=turn,
                                   via="github")
                        if flush_playback is not None:
                            flush_playback()
                        status = play_pcm(wav_to_pcm(data, sample_rate))
                        if status in ("interrupted", "flushed"):
                            pending_reply_turn = turn
                            pending_since = time.time()
                            if hasattr(bus, "replies"):
                                bus.replies[turn] = data
                        else:
                            played = True
                    except Exception as exc:  # noqa: BLE001
                        print(f"GitHub reply WAV decode failed: "
                              f"{type(exc).__name__}", file=sys.stderr)
                    break
                next_poll = time.time() + (0.4 if found else 1.5)
            # Long wait: varied acknowledgement at most once before
            # hold music (or up to 2 when filler_on_stt=True), never on
            # goodbye turns or after reply audio started.
            max_wait_fillers = 2 if filler_on_stt else 1
            if play_filler is not None and not _reply_started \
                    and not end_after_reply \
                    and time.time() >= next_filler_at \
                    and extra_fillers < max_wait_fillers \
                    and not hold_started[0] \
                    and not call.ended.is_set():
                extra_fillers += 1
                next_filler_at = time.time() + 12  # then sparse
                threading.Thread(target=play_filler,
                                 daemon=True).start()
            bus.reply_event.wait(timeout=0.1)
            bus.reply_event.clear()
        stop_hold(flush=False)
        # end_call flag from the agent's reply (screening close, or
        # goodbye+task acknowledgement): hang up after playback drains.
        if played:
            unanswered_segments.clear()
        if hasattr(bus, "pop_end_call") and bus.pop_end_call(turn):
            end_after_reply = True
        if end_after_reply and not call.ended.is_set():
            if played:
                # Streamed chunks return as soon as enqueued; wait for
                # audio to finish playing before sending BYE.
                _wait_idle()
            elif pending_reply_turn != turn and not live_signoff \
                    and mode == "owner":
                # Legacy fallback only when live_signoff is disabled.
                play_signoff(gb.language if gb else language)
            call._bye = True
            log_timing("end_call", turn=turn, played=int(played))
            return turn
        if not played and pending_reply_turn != turn:
            if call.ended.is_set():
                print("Reply wait aborted: call ended", file=sys.stderr)
                break
            # Only queue as late-pending if no follow-up speech cut wait.
            if hasattr(call, "queued_utterances") \
                    and call.queued_utterances() > 0:
                continue
            print(f"No reply within {reply_wait}s for turn {turn}; "
                  "moving on (late reply will still play)",
                  file=sys.stderr, flush=True)
            pending_reply_turn = turn
            pending_since = time.time()
    return turn


def _dedupe_overlap(prev_text, next_text, max_words=8):
    """Drop repeated prefix of next_text duplicating prev tail
    (2.5s streaming segments retain 0.4s overlap audio)."""
    def norm(w):
        return w.strip(".,!?;:").lower()
    prev, nxt = prev_text.split(), next_text.split()
    best = 0
    for k in range(1, min(max_words, len(prev), len(nxt)) + 1):
        if [norm(w) for w in prev[-k:]] == [norm(w) for w in nxt[:k]]:
            best = k
    return " ".join(nxt[best:])


def _join_segments(texts):
    joined = ""
    for t in texts:
        t = _dedupe_overlap(joined, t.strip()) if joined else t.strip()
        if t:
            joined = (joined + " " + t).strip()
    return joined


class SegmentStt:
    """Incremental/chunked STT (live lesson 2026-12-28: a 40-50s
    combined utterance took 75s to transcribe serially after speech
    end — empty call). VAD emits 2.5s streaming segments while he speaks; each
    transcribes in a 2-worker pool behind his speech; a partial
    transcript is published as soon as segment text exists
    (every segment, no throttle) so the agent can start thinking; the final turn joins
    segment results, so only the last segment's STT is on the
    critical path after speech end."""

    def __init__(self, transcribe_fn, bus_getter, max_workers=2,
                 partial_interval=0.0, final_transcribe_fn=None,
                 sample_rate_fn=None):
        from collections import deque
        from concurrent.futures import ThreadPoolExecutor
        self._transcribe = transcribe_fn
        # Final = whole-turn re-decode (small beam2) when provided;
        # segment joins are partials/fallback only. STT_FINAL=
        # segments reverts to joined-segment finals instantly.
        self._final_transcribe = final_transcribe_fn
        self._sample_rate_fn = sample_rate_fn or (lambda: 8000)
        self._bus_getter = bus_getter  # fn() -> (bus, mode, caller)
        self._pool = ThreadPoolExecutor(max_workers=max_workers)
        self._next_seg_id = 0
        self._by_speech_at = {}  # speech_at -> deque[seg_id]
        self._futures = {}       # seg_id -> Future
        self._texts = {}         # seg_id -> (text, lang, speech_end)
        self._seg_meta = {}      # seg_id -> (bus, mode, caller, turn_hint)
        self._order = []         # seg_id in submission order
        self._finalized_max_seg = -1
        self._partial_seq = 0
        self._degraded = False
        self._lock = threading.Lock()
        self._partial_interval = partial_interval
        self._partial_state = {"last_publish": 0.0, "turn": None}
        self.partials_published = []  # (ts, turn, chars) for tests/logs
        self._latest_partial = ""
        self._latest_partial_ts = 0.0
        self._tentative = {}  # speech_at -> (future, pcm_len, ts)
        self._tentative_final = {}  # speech_at -> (future, pcm_len)
        self._deque = deque

    def on_tentative(self, pcm, speech_at, speech_end):
        """Tentative decode started at 0.30s silence (converse
        TENTATIVE_SILENCE), before the endpoint confirms. Reused
        by on_segment only if the final PCM is byte-length
        identical (no resumed speech); otherwise discarded and
        the full segment decodes normally -- resumed speech is
        never answered from a stale tentative transcript."""
        future = self._pool.submit(self._transcribe, pcm)
        # Speculative whole-turn final decode overlaps endpoint+
        # grace; reused only on exact PCM match in join().
        final_future = (self._pool.submit(self._final_transcribe, pcm)
                        if self._final_transcribe is not None
                        and env_str("STT_FINAL", "whole-small")
                        != "segments" else None)
        with self._lock:
            self._tentative[speech_at] = (future, len(pcm),
                                          time.time())
            if final_future is not None:
                self._tentative_final[speech_at] = (final_future,
                                                    len(pcm))
                while len(self._tentative_final) > 8:
                    self._tentative_final.pop(
                        next(iter(self._tentative_final)))
            # Bound memory: tentative entries for utterances that
            # never emitted (echo/min-speech) expire by count.
            while len(self._tentative) > 8:
                self._tentative.pop(next(iter(self._tentative)))

    def on_segment(self, pcm, speech_at, speech_end):
        bus, mode, caller_uri = self._bus_getter()
        turn_hint = getattr(bus, "next_turn_hint", 1) if bus is not None else 1
        with self._lock:
            pending = sum(1 for f in self._futures.values()
                          if not f.done())
            seg_id = self._next_seg_id
            self._next_seg_id += 1
            self._order.append(seg_id)
            self._by_speech_at.setdefault(speech_at, self._deque()).append(
                seg_id)
            self._seg_meta[seg_id] = (bus, mode, caller_uri, turn_hint)
        if pending > 4 and not self._degraded:
            # Backlog degradation: never drop audio; capped decode
            # config already bounds per-segment cost. (Base-model
            # routing not preloaded: memory/load time on runner;
            # see INCREMENTAL-STT.md section 6B.3.)
            self._degraded = True
            log_timing("stt_backlog", pending=pending)
        elif pending <= 2 and self._degraded:
            self._degraded = False
            log_timing("stt_degraded_off", pending=pending)
        with self._lock:
            tentative = self._tentative.pop(speech_at, None)
        if tentative is not None and tentative[1] == len(pcm):
            future = tentative[0]  # decode already running/done
            log_timing("stt_tentative_reused", bytes=len(pcm))
        else:
            future = self._pool.submit(self._transcribe, pcm)
        with self._lock:
            self._futures[seg_id] = future
        future.add_done_callback(
            lambda fut: self._done(fut, seg_id, speech_end))

    def _done(self, fut, seg_id, speech_end):
        try:
            text, lang = fut.result()
        except Exception:  # noqa: BLE001
            return
        if not text.strip():
            with self._lock:
                self._texts[seg_id] = (text, lang, speech_end)
            return
        with self._lock:
            self._texts[seg_id] = (text, lang, speech_end)
            meta = self._seg_meta.get(seg_id)
            if meta is None:
                return
            bus, mode, caller_uri, turn_hint = meta
            if bus is None or seg_id <= self._finalized_max_seg:
                return
            # Contiguous prefix only for this turn: a later segment
            # finishing first must not publish a partial missing
            # earlier speech (partial ordering, INCREMENTAL-STT 6B.2).
            ordered = []
            for key in self._order:
                km = self._seg_meta.get(key)
                if km is None or km[3] != turn_hint:
                    continue
                if key not in self._texts:
                    break
                ordered.append(self._texts[key])
            if not ordered:
                return
            now = time.time()
            if self._partial_state["turn"] != turn_hint:
                self._partial_state.update(turn=turn_hint, last_publish=0.0)
            if now - self._partial_state["last_publish"] \
                    < self._partial_interval:
                return
            joined = _join_segments([t for t, _l, _e in ordered])
            if not joined:
                return
            self._latest_partial = joined
            self._latest_partial_ts = now
            self._partial_state["last_publish"] = now
            self._partial_seq += 1
            partial_seq = self._partial_seq
            self.partials_published.append((now, turn_hint, len(joined)))
            degraded = self._degraded
        log_timing("partial_transcript", turn=turn_hint,
                   chars=len(joined), segments=len(ordered))
        bus.publish_partial({
            "turn": turn_hint, "text": joined,
            "text_so_far": joined,
            "partial_seq": partial_seq,
            "is_final": False, "degraded": degraded,
            "language": ordered[-1][1], "partial": True,
            "mode": mode, "caller_uri": caller_uri,
            "speech_end_ts": speech_end, "publish_ts": now})

    def latest_partial_text(self):
        """Partial transcript for the CURRENT turn (endpoint
        completeness). Stale partials (previous turn, >6s old, or
        already consumed by join) return "" so collect_combined
        uses the unknown-completeness grace instead of shrinking/
        stretching on last turn's ending."""
        with self._lock:
            if self._latest_partial and \
                    time.time() - self._latest_partial_ts <= 6.0:
                return self._latest_partial
            # Short utterance: no segment partial exists, but the
            # tentative decode may already be done -- its text
            # tells collect_combined whether the sentence sounds
            # complete, so grace can shrink instead of binding.
            for future, _n, ts in reversed(
                    list(self._tentative.values())):
                if time.time() - ts > 6.0 or not future.done():
                    continue
                try:
                    text, _lang = future.result()
                except Exception:  # noqa: BLE001
                    continue
                if text and text.strip():
                    return text.strip()
            return ""

    def join(self, items):
        """Join segment results for a combined turn."""
        texts, language, longest = [], "en", -1
        for pcm, speech_at, speech_end, _emitted in items:
            with self._lock:
                q = self._by_speech_at.get(speech_at)
                seg_id = q.popleft() if q else None
                if q is not None and not q:
                    del self._by_speech_at[speech_at]
                future = self._futures.pop(seg_id, None) \
                    if seg_id is not None else None
                meta = self._seg_meta.pop(seg_id, None) \
                    if seg_id is not None else None
                if seg_id is not None:
                    self._texts.pop(seg_id, None)
                    if seg_id in self._order:
                        self._order.remove(seg_id)
                    if seg_id > self._finalized_max_seg:
                        self._finalized_max_seg = seg_id
            if future is not None:
                try:
                    # 90s, not 20: first turn may wait on cold STT
                    # load (pip+model download on fallback runner).
                    # Discarding here loses his speech permanently
                    # (out-lvrfly class); a late transcript beats none.
                    text, lang = future.result(timeout=150)
                except Exception as exc:  # noqa: BLE001
                    # Detail, not just type: "ModuleNotFoundError"
                    # with no module name cost two live calls.
                    log_timing("stt_join_error",
                               error=type(exc).__name__,
                               detail=str(exc).replace(" ", "_")[:80])
                    # Retry once synchronously: STT load may have
                    # succeeded since the tentative failed.
                    try:
                        text, lang = self._transcribe(pcm)
                        log_timing("stt_join_retry_ok",
                                   chars=len(text.strip()))
                    except Exception as exc2:  # noqa: BLE001
                        log_timing("stt_join_retry_failed",
                                   error=type(exc2).__name__,
                                   detail=str(exc2).replace(
                                       " ", "_")[:80])
                        text, lang = "", language
            else:
                text, lang = self._transcribe(pcm)
            if text.strip():
                texts.append(text.strip())
            if speech_end - speech_at > longest:
                longest = speech_end - speech_at
                language = lang
        with self._lock:
            self._latest_partial = ""  # consumed; next turn fresh
            self._latest_partial_ts = 0.0
        joined = _join_segments(texts)
        if (self._final_transcribe is None
                or env_str("STT_FINAL", "whole-small")
                == "segments" or not items):
            return joined, language
        # Whole-turn final: concat item PCMs, stripping the 0.4s
        # overlap head from continuation segments (same speech_at).
        rate = self._sample_rate_fn() or 8000
        overlap = int(rate * 0.4) * 2
        parts, prev_speech_at = [], None
        for pcm, speech_at, _end, _emitted in items:
            if speech_at == prev_speech_at and len(pcm) > overlap:
                pcm = pcm[overlap:]
            parts.append(pcm)
            prev_speech_at = speech_at
        turn_pcm = b"".join(parts)
        started = time.time()
        try:
            final_budget_s = env_float("STT_FINAL_BUDGET_S", 1.2)
        except Exception:
            final_budget_s = 1.2
        try:
            speculative = None
            if len(items) == 1:
                with self._lock:
                    speculative = self._tentative_final.pop(
                        items[0][1], None)
            if speculative is not None and speculative[1] == len(turn_pcm):
                wait_t = (final_budget_s if final_budget_s > 0 else 30.0)
                final_text, final_lang = speculative[0].result(
                    timeout=wait_t)
                log_timing("stt_final_speculative_reused",
                           bytes=len(turn_pcm))
            elif final_budget_s > 0:
                fut = self._pool.submit(
                    self._final_transcribe, turn_pcm)
                final_text, final_lang = fut.result(
                    timeout=final_budget_s)
            else:
                final_text, final_lang = self._final_transcribe(
                    turn_pcm)
        except TimeoutError:
            log_timing("stt_final_fallback", reason="budget",
                       budget_s=final_budget_s)
            return joined, language
        except Exception as exc:  # noqa: BLE001 - fallback, never lose
            log_timing("stt_final_fallback", reason="error",
                       error=type(exc).__name__)
            return joined, language
        final_text = (final_text or "").strip()
        joined_words = len(joined.split())
        final_words = len(final_text.split())
        # Word-count sanity guard: truncation/loop signature.
        if (joined_words >= 4 and final_words
                and not (0.5 * joined_words <= final_words
                         <= 2.0 * joined_words)):
            log_timing("stt_final_fallback", reason="word_count",
                       joined_words=joined_words,
                       final_words=final_words)
            return joined, language
        if not final_text:
            log_timing("stt_final_fallback", reason="empty",
                       joined_words=joined_words)
            return joined, language
        log_timing("stt_final", model="small", beam=2,
                   decode_s=round(time.time() - started, 3),
                   chars=len(final_text), joined_words=joined_words,
                   final_words=final_words)
        return final_text, final_lang or language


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
    parser.add_argument(
        "--greeting-url", default="",
        help="custom greeting for outbound trigger calls: a private-"
             "repo path (relay/<session>/greeting.wav, fetched with "
             "PRIVATE_TOKEN) or an https URL. Played on answer "
             "instead of the rotating greeting, so a briefing/sheet "
             "alert plays even if he answers silently.")
    parser.add_argument("--wait-seconds", type=int, default=900)
    parser.add_argument("--max-seconds", type=int, default=900)
    args = parser.parse_args()
    base_session = args.session

    # STT loads in parallel with SIP setup so the phone rings/answers
    # without waiting on model load. Config (SPEED.md §4): small +
    # forced language="en" (Roman Hinglish; hi/Devanagari decode is
    # ~10x slower and loops — never force hi), beam=1,
    # without_timestamps, temperature=0 (tested identical output).
    stt_holder = {}
    stt_ready = threading.Event()  # set when ANY whisper tier usable
    stt_model_name = env_str("STT_MODEL", "small")
    stt_language, lang_fb = resolve_stt_language()
    if lang_fb:
        log_timing("stt_language_fallback", requested="hi", used="en")
        print("STT_LANGUAGE=hi ignored (set STT_ALLOW_SLOW_HI=1 to override): "
              "falling back to en (Roman Hinglish)", file=sys.stderr)
    stt_backend_name = stt_backend.select_backend()
    runner_commit = os.environ.get("GITHUB_SHA", "")[:12]
    if not runner_commit:
        try:
            import subprocess
            runner_commit = subprocess.check_output(
                ["git", "rev-parse", "--short=12", "HEAD"],
                stderr=subprocess.DEVNULL, text=True, timeout=3).strip()
        except Exception:  # noqa: BLE001 - best-effort log metadata
            runner_commit = "unknown"
    stt_final_mode = env_str("STT_FINAL", "whole-small")
    log_timing("config", stt_model=stt_model_name,
               stt_backend=stt_backend_name,
               stt_language=(stt_language or "auto"),
               stt_final_mode=stt_final_mode,
               runner_commit=runner_commit,
               opus_available=int(OPUS_AVAILABLE),
               aec_available=int(aec_status()[0]),
               aec_engine=aec_status()[1] or "none",
               mode=args.mode, wait_s=args.wait_seconds,
               max_s=args.max_seconds)

    def load_stt():
        # Ring-gap trim: the workflow backgrounds `pip install`
        # (faster-whisper/numpy/sherpa are only needed here, never
        # before INVITE -- relay/converse/sip imports are stdlib +
        # optional ctypes) and touches RELAY_PIP_SENTINEL when done.
        # Wait for it in THIS thread so ringing/answering never
        # waits on pip; first utterance joins this thread anyway.
        sentinel = os.environ.get("RELAY_PIP_SENTINEL", "")
        if sentinel:
            deadline = time.time() + 180
            while not os.path.exists(sentinel) \
                    and not os.path.exists(sentinel + ".failed") \
                    and time.time() < deadline:
                time.sleep(0.25)
            log_timing("pip_sentinel",
                       ready=int(os.path.exists(sentinel)),
                       failed=int(os.path.exists(
                           sentinel + ".failed")))
        try:
            # CRITICAL (out-lvrfly 2026-12-28): pip installs
            # faster-whisper in the BACKGROUND after this process
            # started. Python's finder caches site-packages
            # directory listings from before the install, so a
            # plain import raises ModuleNotFoundError forever --
            # greeting fine, every utterance 0 chars, silence.
            # Invalidate caches and retry the import until pip's
            # install is actually visible.
            WhisperModel = None
            import_deadline = time.time() + 120
            while True:
                # NOT invalidate_caches alone: pip's user
                # site-packages may be missing from sys.path
                # entirely (see ensure_pip_packages_visible).
                ensure_pip_packages_visible()
                try:
                    from faster_whisper import WhisperModel
                    break
                except ImportError:
                    if time.time() >= import_deadline:
                        raise
                    time.sleep(1.0)
            started = time.time()
            # Base (fast) tier FIRST: usable STT in seconds, small
            # rescue loads after. Previously small loaded first
            # and transcribe() joined the whole thread, so a cold
            # fallback runner had no STT for the first turns.
            fast_name = env_str("STT_FAST_MODEL", "base")
            if fast_name != stt_model_name:
                try:
                    stt_holder["fast"] = WhisperModel(
                        fast_name, device="cpu", compute_type="int8",
                        cpu_threads=2, num_workers=2)
                    stt_ready.set()
                    log_timing("stt_fast_loaded", model=fast_name)
                except Exception as exc:  # noqa: BLE001
                    print(f"fast STT load failed, using main: "
                          f"{type(exc).__name__}", file=sys.stderr)
            stt_holder["model"] = WhisperModel(
                stt_model_name, device="cpu", compute_type="int8",
                cpu_threads=2, num_workers=2)  # parallel segment decode
            stt_ready.set()
            # Fast streaming tier (2026-12-28 on-the-go STT): base
            # decodes ~3x faster than small at near-fixed cost per
            # chunk (measured VM: base 2.4-3.0s vs small 6.7-8.0s
            # for 2-8.5s Hinglish chunks). Streaming segments use
            # base so partials/final land fast; small rescues
            # empty/low-confidence segments only.
            # Warm up BOTH models so the first live streaming segment
            # (base) and any rescue (small) never pay lazy-init.
            try:
                import numpy as np
                zeros = np.zeros(16000, dtype=np.float32)
                for key in ("model", "fast"):
                    m = stt_holder.get(key)
                    if m is not None:
                        list(m.transcribe(
                            zeros, beam_size=1, language="en",
                            without_timestamps=True, temperature=0.0,
                            condition_on_previous_text=False)[0])
                        if key == "fast":
                            log_timing("stt_fast_warmed", model=fast_name)
            except Exception:  # noqa: BLE001
                pass
            log_timing("stt_model_loaded", load_s=time.time() - started,
                       model=stt_model_name)
            # Opt-in Parakeet backend (STT_BACKEND=parakeet, bench
            # STT-BENCH.md): final <1s on runner, accuracy ~base.
            # Default stays whisper; any failure here leaves
            # stt_holder without "parakeet" and transcribe() falls
            # back to whisper, logged TIMING stt_backend=.
            if stt_backend_name == "parakeet":
                # Own thread: 488MB first download must never block
                # whisper readiness or the first segment.
                def load_parakeet():
                    try:
                        started = time.time()
                        stt_holder["parakeet"] = \
                            stt_backend.ParakeetTranscriber().load()
                        log_timing("stt_backend",
                                   backend="parakeet_loaded",
                                   load_s=time.time() - started)
                    except Exception as exc:  # noqa: BLE001
                        print(f"parakeet STT load failed, whisper "
                              f"only: {type(exc).__name__}",
                              file=sys.stderr, flush=True)
                        log_timing("stt_backend",
                                   backend="whisper_fallback",
                                   error=type(exc).__name__)
                threading.Thread(target=load_parakeet,
                                 daemon=True).start()
        except Exception as exc:  # noqa: BLE001 - audit A13
            stt_holder["error"] = f"{type(exc).__name__}: {exc}"
            print(f"STT load failed: {stt_holder['error']}",
                  file=sys.stderr, flush=True)
    stt_thread = threading.Thread(target=load_stt, daemon=True)
    stt_thread.start()

    # MQTT encryption key: MQTT_KEY_HEX env first, else private
    # repo fetch (audit A1). Fetched
    # in parallel; buses created after this read it. If it cannot be
    # fetched, payloads degrade to plaintext with a loud warning —
    # the call still works, privacy does not.
    key_holder = {}

    def load_key():
        # MQTT_KEY_HEX env (Actions secret) first; legacy
        # private-repo fetch as fallback (migration step 1).
        key = mqtt_crypto.parse_key_hex(
            os.environ.get("MQTT_KEY_HEX", ""))
        source = "env" if key else "none"
        if not key:
            try:
                raw = get_file(mqtt_crypto.KEY_REPO_PATH)
                key = mqtt_crypto.parse_key_hex(
                    raw.decode() if raw else "")
                source = "private_repo" if key else "none"
            except Exception:  # noqa: BLE001
                key = None
        key_holder["key"] = key
        mqtt_crypto.set_key(key)
        log_timing("mqtt_key", loaded=int(bool(key)), source=source)
        if not key:
            print("WARNING: MQTT key unavailable; payloads PLAINTEXT "
                  "on public broker (audit A1 degraded)",
                  file=sys.stderr, flush=True)
    key_thread = threading.Thread(target=load_key, daemon=True)
    key_thread.start()
    threading.Thread(target=load_rotation_state, daemon=True).start()

    if mqtt_crypto.require_key():
        key_thread.join(timeout=20)
        if not key_holder.get("key"):
            log_timing("mqtt_fail_closed", stage="startup")
            print("FATAL: MQTT_REQUIRE_KEY=1 but MQTT key is unavailable; "
                  "refusing to start call/listener.", file=sys.stderr,
                  flush=True)
            print(json.dumps({"answered": False,
                              "reason": "mqtt_key_required"}))
            return 1

    cfg = load_config(args.config)
    client = SipClient(cfg).connect()
    msg = client.register()
    print(f"REGISTER -> {msg.status if msg else 'timeout'}",
          file=sys.stderr)
    key_thread.join(timeout=20)

    status_writer = StatusWriter()
    set_status = status_writer.set
    flush_status = status_writer.flush

    # SIGTERM (job timeout / cancel): BYE + status ended + retained
    # clear instead of dying mid-call (audit A14).
    active = {"call": None, "bus": None, "session": base_session}

    def on_sigterm(signum, frame):
        print("SIGTERM: ending call cleanly", file=sys.stderr,
              flush=True)
        call, bus = active["call"], active["bus"]
        try:
            if call is not None and not call.ended.is_set():
                call.send_bye()
                call.stop.set()
            set_status(active["session"], "ended", bus)
            flush_status(timeout=5)
            if bus is not None:
                bus.close()
        finally:
            os._exit(0)
    signal.signal(signal.SIGTERM, on_sigterm)

    # Sample rate of the current call's PCM (set per call in run_call;
    # segment STT needs it to resample 48k opus utterances to 16k).
    call_rate = [8000]

    # Default OFF (no prompt injection/echo). Opt-in via
    # STT_PROMPT=... or STT_PROMPT_MODE=sentence for A/B benchmarks.
    STT_PROMPT = resolve_stt_prompt()
    try:
        stt_fast_beam = min(5, max(1, env_int(
            "STT_FAST_BEAM", STT_FAST_BEAM_DEFAULT)))
    except ValueError:
        stt_fast_beam = STT_FAST_BEAM_DEFAULT
    log_timing("stt_prompt", chars=len(STT_PROMPT),
               fast_beam=stt_fast_beam)

    def _decode(model, audio, beam=1):
        kw = dict(beam_size=beam, condition_on_previous_text=False,
                  language=stt_language, without_timestamps=True,
                  temperature=0.0,
                  # Loop guard: prevents runaway repetition.
                  no_repeat_ngram_size=3,
                  no_speech_threshold=0.6)
        if STT_PROMPT:
            kw["initial_prompt"] = STT_PROMPT
        segments, _info = model.transcribe(audio, **kw)
        parts, logprobs = [], []
        for seg in segments:
            parts.append(seg.text.strip())
            if getattr(seg, "avg_logprob", None) is not None:
                logprobs.append(seg.avg_logprob)
        text = " ".join(p for p in parts if p).strip()
        conf = min(logprobs) if logprobs else None
        return text, conf

    def _audio_rms(audio):
        if not len(audio):
            return 0.0
        import numpy as _np
        return float(_np.sqrt(_np.mean(_np.square(audio))))

    def _transcribe_whisper(audio, allow_rescue=False):
        # Partials: base beam2 only. Serial small rescue is gone
        # from the partial path (confidence cannot separate garble
        # from good Hinglish); accuracy comes from the whole-turn
        # small final decode below. allow_rescue kept for the
        # parakeet fallback path only.
        fast = stt_holder.get("fast")
        text = ""
        if fast is not None:
            text, conf = _decode(fast, audio, beam=stt_fast_beam)
            if (STT_PROMPT and is_prompt_echo(text, conf, STT_PROMPT)) \
                    or is_hallucination(text, conf, _audio_rms(audio)):
                log_timing("stt_prompt_echo_drop", chars=len(text),
                           conf=round(conf, 2) if conf is not None
                           else -9)
                return "", guess_language("")
            if not allow_rescue or not stt_needs_rescue(text, conf):
                if conf is not None and conf < -0.95:
                    # Accepted low-ish confidence base (would
                    # have rescued under the old -0.95 gate):
                    # log so the next live call proves the
                    # latency saving and hearing quality.
                    log_timing("stt_base_accepted",
                               chars=len(text),
                               conf=round(conf, 2))
                return text, guess_language(text)
            if not text and len(audio):
                # Empty base decode on near-silence: rescue tier
                # only hallucinates ("you", STT-BENCH) and adds
                # ~1s+ tail latency. Real quiet speech is well
                # above this RMS floor and still gets rescued.
                import numpy as _np
                if float(_np.sqrt(_np.mean(
                        _np.square(audio)))) < 0.006:
                    log_timing("stt_empty_quiet_skip_rescue")
                    return "", guess_language("")
            log_timing("stt_rescue_small", chars=len(text),
                       conf=round(conf, 2) if conf is not None else -9)
        # Rescue tier (parakeet fallback only): small beam2.
        # (accuracy over the
        # ~0.3s extra; only on low-confidence segments). While
        # small is still loading (cold fallback), fast result --
        # even empty/low-conf -- beats raising and losing speech.
        if "model" not in stt_holder:
            return (text if fast is not None else ""), \
                guess_language(text if fast is not None else "")
        text, _conf = _decode(stt_holder["model"], audio, beam=2)
        if is_prompt_echo(text, _conf, STT_PROMPT):
            log_timing("stt_prompt_echo_drop", chars=len(text),
                       conf=round(_conf, 2) if _conf is not None
                       else -9)
            return "", guess_language("")
        return text, guess_language(text)

    _fallback_transcriber = [None]

    def _prepare_audio(pcm):
        """PCM bytes -> 16k float audio, silence-gated/normalized.
        Returns None for near-silence (prompt-echo guard)."""
        if not stt_ready.is_set():
            stt_ready.wait(timeout=120)
        ensure_pip_packages_visible()
        import numpy as np
        if "model" not in stt_holder and "fast" not in stt_holder:
            raise RuntimeError(
                f"STT unavailable: {stt_holder.get('error', 'timeout')}")
        audio = np.frombuffer(pcm, dtype=np.int16).astype(np.float32) \
            / 32768.0
        rate = call_rate[0]
        if rate != 16000 and len(audio):
            if rate % 16000 == 0:
                factor = rate // 16000
                n = len(audio) // factor * factor
                audio = audio[:n].reshape(-1, factor).mean(axis=1)
            else:
                n_out = max(1, int(len(audio) * 16000 / rate))
                audio = np.interp(
                    np.linspace(0, len(audio) - 1, n_out),
                    np.arange(len(audio)), audio).astype(np.float32)
        if len(audio):
            rms = float(np.sqrt(np.mean(audio ** 2))) or 0.0
            if rms < STT_SILENCE_RMS:
                log_timing("stt_silence_skip", rms=round(rms, 5))
                return None
            if 0.001 < rms < 0.08:
                audio = np.clip(audio * min(0.08 / rms, 4.0),
                                -1.0, 1.0).astype(np.float32)
        return audio

    def transcribe(pcm):
        """Partial/segment decode: base beam2 (advisory partials +
        fallback). Final accuracy is transcribe_final's job."""
        audio = _prepare_audio(pcm)
        if audio is None:
            return "", guess_language("")
        if stt_backend_name == "parakeet":
            if _fallback_transcriber[0] is None:
                _fallback_transcriber[0] = \
                    stt_backend.FallbackTranscriber(
                        lambda: stt_holder.get("parakeet"),
                        lambda a: _transcribe_whisper(
                            a, allow_rescue=True),
                        log_timing)
            return _fallback_transcriber[0].transcribe_audio(
                audio, guess_language)
        return _transcribe_whisper(audio)

    def transcribe_final(pcm):
        """Whole-turn final: small beam2 re-decode of the full turn
        (<=20s whole; longer in 10s windows, 0.5s overlap, dedupe
        join). Segmented base finals garbled Hinglish (real-voice
        disagreement 0.73 segmented vs 0.11 small whole). Raises /
        returns empty when small is not loaded yet -> join() falls
        back to joined segments. STT_FINAL=segments reverts."""
        audio = _prepare_audio(pcm)
        if audio is None:
            return "", guess_language("")
        model = stt_holder.get("model")
        if model is None:
            log_timing("stt_final_fallback", reason="small_not_loaded")
            return "", guess_language("")
        seconds = len(audio) / 16000.0
        if seconds <= 20.0:
            text, conf = _decode(model, audio, beam=2)
            if (STT_PROMPT and is_prompt_echo(text, conf, STT_PROMPT)) \
                    or is_hallucination(text, conf, _audio_rms(audio)):
                log_timing("stt_prompt_echo_drop", chars=len(text),
                           conf=round(conf, 2) if conf is not None
                           else -9)
                return "", guess_language("")
            return text, guess_language(text)
        texts = []
        step = int(9.5 * 16000)
        window = int(10 * 16000)
        for start in range(0, len(audio), step):
            chunk = audio[start:start + window]
            if len(chunk) < 1600:  # <0.1s tail
                break
            text, conf = _decode(model, chunk, beam=2)
            if text.strip() and not (
                    STT_PROMPT and is_prompt_echo(text, conf, STT_PROMPT)) \
                    and not is_hallucination(text, conf, _audio_rms(chunk)):
                texts.append(text.strip())
            if start + window >= len(audio):
                break
        joined = _join_segments(texts)
        return joined, guess_language(joined)

    # Incremental segment STT (see SegmentStt): ~7s VAD segments
    # transcribe in parallel while he speaks, partials publish
    # early, final turn joins results.
    segment_stt = SegmentStt(
        transcribe,
        lambda: (active.get("bus"), active.get("mode", "owner"),
                  active.get("caller_uri", "")),
        # Parakeet keeps segment finals (whole-turn parakeet
        # dropped audio on long turns in bench; not for 21:00).
        final_transcribe_fn=(None if stt_backend_name == "parakeet"
                             else transcribe_final),
        sample_rate_fn=lambda: call_rate[0])
    on_segment = segment_stt.on_segment
    transcribe_items = segment_stt.join

    def pick(pattern, fallback, exclude=None):
        options = [p for p in sorted(glob.glob(pattern)) if p != exclude]
        return random.choice(options) if options else fallback

    def asset_variant(path, rate):
        """48k variant of a greeting/filler/screen/signoff asset on
        opus calls, with 8k fallback (runtime upsample in wav_to_pcm
        covers a missing 48k file)."""
        if rate != 48000:
            return path
        if path.startswith("hold-") and path.endswith("-8k.wav"):
            candidate = path[:-7] + "-48k.wav"
            return candidate if os.path.exists(candidate) else path
        for prefix in ("greeting-", "filler-", "filler.",
                       "morning-greeting-", "morning-signoff-",
                       "screen-", "signoff-"):
            if path.startswith(prefix):
                stem = prefix.rstrip("-.")
                candidate = stem + "48" + path[len(stem):]
                if os.path.exists(candidate):
                    return candidate
                return path
        return path

    def fetch_custom_greeting(source=None):
        """Custom greeting WAV bytes for trigger calls, or None.
        `source` overrides --greeting-url (warm-dial requests carry
        their own greeting path; validated in _on_dial_request)."""
        source = (args.greeting_url if source is None
                  else source or "").strip()
        if not source:
            return None
        try:
            if source.startswith("https://"):
                req = urllib.request.Request(source)
                with urllib.request.urlopen(req, timeout=20) as resp:
                    data = resp.read(2_000_000)
            else:
                data = get_file(source)
            if data and data[:4] == b"RIFF":
                log_timing("custom_greeting", bytes=len(data))
                return data
            print("custom greeting fetch failed/invalid; using "
                  "rotating greeting", file=sys.stderr)
        except Exception as exc:  # noqa: BLE001
            print(f"custom greeting fetch failed: "
                  f"{type(exc).__name__}", file=sys.stderr)
        return None

    def run_call(call, session, bus, mode="owner", caller_uri="",
                 greeting_variant=0, custom_greeting=None,
                 call_direction="inbound", max_seconds=None,
                 greeting_text="", greeting_language_override=None):
        """Greeting + turn loop for one connected call."""
        active.update(call=call, bus=bus, session=session, mode=mode,
                      caller_uri=caller_uri)
        bus.in_call = True
        call_rate[0] = call.sample_rate

        def watch_ended():
            while not call.ended.wait(timeout=0.5):
                if call.stop.is_set():
                    return
            print("BYE received; marking status ended", file=sys.stderr)
            set_status(session, "ended", bus)
        threading.Thread(target=watch_ended, daemon=True).start()
        set_status(session, "in-call", bus)
        call.on_utterance = on_segment
        call.on_tentative = segment_stt.on_tentative

        chunk_turn_gen = {}
        from opus_media import RunningGainNormalizer
        gain_norm = RunningGainNormalizer()

        def on_interrupt(gen):
            # Barge-in flushed chunk playback: serve must fall back
            # to the WAV, not claim the chunks were heard.
            if bus.chunk_turn_played is not None:
                bus.chunk_interrupted_turn = bus.chunk_turn_played
        call.on_interrupt = on_interrupt

        def play_wav_file(path, preempt=True):
            path = asset_variant(path, call.sample_rate)
            try:
                with open(path, "rb") as f:
                    return call.send_pcm(
                        wav_to_pcm(f.read(), call.sample_rate),
                        preempt=preempt)
            except Exception as exc:  # noqa: BLE001
                print(f"play_wav_file {path} failed: "
                      f"{type(exc).__name__}", file=sys.stderr)
                return "ended"

        def on_chunk_pcm(pcm, turn, first, rate, interim=False):
            # Streaming chunks are 24k PCM: resample to 48k on opus
            # calls (clarity), 8k on G.711. On chunk 0, stop any active
            # hold music BEFORE flushing playback once so chunk 0 is
            # never wiped by serve()'s stop_hold(). Track interrupt gen
            # so post-barge-in chunks are dropped atomically.
            from sip_client import _resample_pcm
            if interim and turn not in chunk_turn_gen:
                # Calm-wait line: cut queued music so line is clear;
                # serve() rearms music after the line. Do not mark
                # reply started.
                hs = getattr(bus, "active_hold_stop", None)
                if hs is not None and not hs.is_set():
                    hs.set()
                    log_timing("hold_stop", turn=turn,
                               via="interim_chunk")
                call.flush_playback()
                chunk_turn_gen[turn] = call._interrupt_gen
                gain_norm.reset()
                log_timing("interim_playback_start", turn=turn)
            if first:
                hs = getattr(bus, "active_hold_stop", None)
                if hs is not None and not hs.is_set():
                    hs.set()
                    log_timing("hold_stop", turn=turn, via="chunk")
                call.flush_playback()
                chunk_turn_gen[turn] = call._interrupt_gen
                gain_norm.reset()
                log_timing("reply_playback_start", turn=turn,
                           via="chunk", chunk_rate=rate)
            gen = chunk_turn_gen.get(turn)
            ok = call.queue_pcm(
                gain_norm.process(_resample_pcm(pcm, rate,
                                                call.sample_rate)),
                expected_gen=gen)
            if not ok:
                bus.chunk_interrupted_turn = turn
        bus.on_chunk_pcm = on_chunk_pcm

        def queue_pcm(pcm, rate=24000):
            from sip_client import _resample_pcm
            from opus_media import apply_gain_db
            call.queue_pcm(apply_gain_db(
                _resample_pcm(pcm, rate, call.sample_rate)))

        # Greeting (HARD RULE, 2026-12-28):
        # "mujhe kuch bhi pre-recorded nahi chahiye, sirf music jo
        # long wait pe activate hoga; koi filler pre-recorded nahi."
        # - owner normal call: greeting spoken LIVE by the agent.
        #   serve() emits turn 1 the instant it starts (no STT-load
        #   wait in front of it any more) with a rotated unique
        #   suggested line; agent streams it live via TTS at once.
        #   NO greeting WAV, NO filler WAV ever plays for the owner.
        # - custom_greeting: briefing/sheet-alert audio the agent
        #   generated for that specific call (not a canned clip).
        # - screening (stranger): existing screening greeting.
        import hashlib as _hashlib
        _seed = int(_hashlib.sha256(session.encode()).hexdigest()[:8], 16)
        with _rotation_lock:
            _last_g = _rotation["greeting"]
        _bag = RotationBag(
            len(GREETING_SUGGESTIONS),
            last_used=_last_g if _last_g else
            (_seed % len(GREETING_SUGGESTIONS)) + 1)
        _g_idx = _bag.next()
        with _rotation_lock:
            _rotation["greeting"] = _g_idx
        persist_rotation_state()
        agent_composed_greeting = bool((greeting_text or "").strip())
        if agent_composed_greeting:
            greeting_suggestion = greeting_text.strip()
            greeting_language = (greeting_language_override
                                 if greeting_language_override in ("en", "hi")
                                 else guess_language(greeting_suggestion))
        else:
            greeting_suggestion = GREETING_SUGGESTIONS[_g_idx - 1]
            greeting_language = GREETING_LANGS[_g_idx - 1]
        if mode == "screening":
            play_wav_file(f"screen-greet-en-{greeting_variant + 1}.wav")
        elif custom_greeting:
            try:
                call.send_pcm(wav_to_pcm(custom_greeting,
                                         call.sample_rate))
            except Exception as exc:  # noqa: BLE001
                print(f"custom greeting play failed: "
                      f"{type(exc).__name__}", file=sys.stderr)
        last_filler = [None]

        def play_screening_ack():
            last_filler[0] = pick("screen-ack-en-[1-3].wav",
                                  "screen-ack-en-1.wav",
                                  exclude=last_filler[0])
            play_wav_file(last_filler[0], preempt=False)

        # No pre-recorded fillers for the owner, ever (hard rule).
        # Long waits: one live calm-wait line, then MUSIC only.
        play_filler = (play_screening_ack if mode == "screening"
                       else None)

        # Preload + pre-scale hold music in background so zero CPU/IO
        # stall occurs when music starts. Only music is pre-recorded (no
        # hold voice announcements or check-ins).
        hold_music_cache = {}
        if mode == "owner":
            def _preload_hold_music():
                fade_samples = int(call.sample_rate * 0.4)
                for idx in (1, 2, 3):
                    path = asset_variant(f"hold-music-{idx}-8k.wav",
                                         call.sample_rate)
                    try:
                        with open(path, "rb") as f:
                            raw = wav_to_pcm(f.read(), call.sample_rate)
                        hold_music_cache[idx] = _scale_pcm16(
                            raw, 0.35, fade_in_samples=fade_samples)
                    except Exception as exc:  # noqa: BLE001
                        # Assets missing on runner (live out-ppde76):
                        # generated loop so music ALWAYS plays.
                        print(f"hold music preload {idx} file "
                              f"missing ({type(exc).__name__}); "
                              "using generated loop",
                              file=sys.stderr)
                        hold_music_cache[idx] = synth_hold_music(
                            idx, call.sample_rate)
            threading.Thread(target=_preload_hold_music, daemon=True).start()

        hold_variant = [random.randint(1, 3)]

        def play_hold(language, stop_event):
            """Music-only hold, started by serve() ONLY after the
            agent's live interim calm-wait line. No voice announcements or
            check-ins. Smooth 0.4s fade-in at 0.35x volume, paced
            ~0.5s ahead and gated by cancel_event=stop_event so
            replies/barge-in cut it atomically."""
            if stop_event.is_set() or call.ended.is_set():
                return
            v = hold_variant[0]
            hold_variant[0] = v % 3 + 1
            music = hold_music_cache.get(v)
            if music is None:
                music_path = asset_variant(f"hold-music-{v}-8k.wav",
                                           call.sample_rate)
                try:
                    with open(music_path, "rb") as f:
                        raw = wav_to_pcm(f.read(), call.sample_rate)
                    music = _scale_pcm16(
                        raw, 0.35,
                        fade_in_samples=int(call.sample_rate * 0.4))
                    hold_music_cache[v] = music
                except Exception as exc:  # noqa: BLE001
                    print(f"hold music file missing "
                          f"({type(exc).__name__}); generated loop",
                          file=sys.stderr)
                    music = synth_hold_music(v, call.sample_rate)
                    hold_music_cache[v] = music
            log_timing("hold_music_start", variant=v)
            frame = call.FRAME
            music_frames = 0
            while not stop_event.is_set() and not call.ended.is_set():
                for i in range(0, len(music), frame):
                    if stop_event.is_set() or call.ended.is_set():
                        log_timing("hold_music_end",
                                   frames=music_frames)
                        return
                    if not call.queue_pcm(music[i:i + frame],
                                          cancel_event=stop_event):
                        log_timing("hold_music_end",
                                   frames=music_frames)
                        return
                    music_frames += 1
                    if music_frames % 250 == 0:
                        log_timing("hold_music_frames",
                                   frames=music_frames)
                    # Pace: one 20ms frame per ~18ms keeps ~0.5s
                    # queued max; flush stays instant.
                    time.sleep(0.018)

        # NOTE: no stt_thread.join() here. It used to block serve()
        # (and thus the live greeting turn) until whisper loaded --
        # a root cause of the slow greeting. transcribe() joins
        # the load thread itself when the first utterance arrives;
        # greeting + listening start instantly on pickup.

        started = time.time()
        try:
            turns = serve(call, bus, session,
                          started + (max_seconds or args.max_seconds),
                          transcribe, call.send_pcm, play_filler,
                          transcribe_items=transcribe_items,
                          flush_playback=call.flush_playback,
                          queue_pcm=queue_pcm, mode=mode,
                          caller_uri=caller_uri,
                          greeting_variant=greeting_variant,
                          sample_rate=call.sample_rate,
                          play_wav_file=play_wav_file,
                          play_hold=play_hold,
                          request_greeting=(mode == "owner"
                                            and not custom_greeting),
                          call_direction=call_direction,
                          live_signoff=(mode == "owner"),
                          wait_playback_idle=call.wait_playback_idle,
                          filler_on_stt=(mode == "screening"),
                          partial_text_fn=segment_stt.latest_partial_text,
                          greeting_suggestion=greeting_suggestion,
                          greeting_language=greeting_language,
                          agent_composed_greeting=agent_composed_greeting)
        finally:
            bus.in_call = False
            # Always BYE on exit (goodbye, screening close, max
            # seconds, error) unless he already hung up (audit A14).
            if not call.ended.is_set():
                call.send_bye()
            call.stop.set()
            set_status(session, "ended", bus)
            if getattr(call, "_jitter", None) is not None:
                log_timing("jitter", **call._jitter.stats)
            active.update(call=None, bus=None)
        return turns, round(time.time() - started, 1)

    def do_outbound(session, greeting_source=None, max_seconds=None,
                    ack_bus=None, ack_req=None,
                    greeting_text="", greeting_language=None):
        """Dial the owner and serve the outbound call on `session`.

        Shared by mode=call (fresh runner, fallback route) and the
        warm listener (dial_request over MQTT, ring-gap fix).
        Returns (answered, turns, duration, reason, sip_code).
        When ack_bus/ack_req are given, the dial ack is published
        on the listener bus just before the first INVITE, so
        dial_fast.py knows the warm route took it and must not
        fall back to a second dispatch."""
        bus = RelayBus(session, key=key_holder.get("key"))
        bus.start()
        active.update(bus=bus, session=session)
        # Ack FIRST: from here the warm route owns the call, so
        # dial_fast.py must not fall back even if the greeting
        # fetch below is slow.
        if ack_bus is not None and ack_req is not None:
            ack_bus.publish_dial_ack(ack_req, "ringing")
            log_timing("dial_ack_sent",
                       request_age_s=time.time() - ack_req["sent_ts"])
        # Custom greeting fetch (private-repo path / https): one
        # GitHub GET (~0.3s), must be ready at pickup; only when
        # a greeting was actually requested.
        custom_greeting = fetch_custom_greeting(greeting_source) \
            if greeting_source else None
        # 486 Busy = he is already in a call. Retry for ~1 min so
        # the call rings when he frees up. 603 Decline never retries.
        attempts = 0
        while True:
            attempts += 1
            set_status(session, "calling", bus)
            log_timing("invite_start", attempt=attempts)
            call, code = dial_out(client, cfg, session)
            if call is not None:
                break
            if code == 486 and attempts < 4:
                print(f"INVITE busy (attempt {attempts}); "
                      "retrying in 20s", file=sys.stderr, flush=True)
                set_status(session, "busy-retrying", bus)
                time.sleep(20)
                continue
            reason = {486: "busy", 603: "declined",
                      408: "no-answer"}.get(
                code, "no-answer" if code is None else "failed")
            set_status(session, reason, bus)
            flush_status()
            bus.close()
            return False, 0, 0, reason, code
        turns, duration = run_call(
            call, session, bus, custom_greeting=custom_greeting,
            call_direction="outbound", max_seconds=max_seconds,
            greeting_text=greeting_text,
            greeting_language_override=greeting_language)
        flush_status()
        bus.close()
        return True, turns, duration, "answered", 200

    if args.mode == "call":
        answered, turns, duration, reason, code = do_outbound(
            base_session,
            greeting_source=(args.greeting_url or None))
        print(json.dumps({"answered": answered, "reason": reason,
                          "sip_status": code, "turns": turns,
                          "duration": duration}))
        # Unanswered/declined/busy is a normal call outcome, not a
        # workflow failure: exit 0 so GitHub does not mail a
        # failure alert for every missed briefing call
        # (2026-12-30 10:03 IST). Status file carries the reason.
        return 0 if answered or reason in (
            "no-answer", "declined", "busy") else 2

    # Listen mode: serve call after call until the wait window
    # expires. Each call gets its own sub-session, announced like
    # the window session. Owner -> normal relay; stranger ->
    # screening (audit A3: never relay a stranger as the owner).
    from screening import is_owner
    window_deadline = time.time() + args.wait_seconds
    call_number = 0
    total_turns = 0
    # Dial requests that arrived during an inbound call queue on
    # that call's bus; carry them to the next listen iteration
    # (expiry in take_dial_request drops the ones dial_fast.py
    # already fell back from, so they can never double-dial).
    pending_dial = []
    while time.time() < window_deadline or pending_dial:
        call_number += 1
        session = base_session if call_number == 1 \
            else f"{base_session}-{call_number}"
        bus = RelayBus(session, key=key_holder.get("key"))
        announce_enabled = os.environ.get("ANNOUNCE_SESSION") == "1"
        bus.announce_enabled = announce_enabled
        bus.runner_commit = runner_commit
        if os.environ.get("CHAIN_ID"):
            try:
                _nw = env_float("CHAIN_NEXT_WAKE", 0)
            except ValueError:
                _nw = 0
            bus.chain_info = {
                "chain_id": os.environ["CHAIN_ID"],
                "slot": os.environ.get("CHAIN_SLOT", "a"),
                "run_id": os.environ.get("GITHUB_RUN_ID", ""),
                "next_wake": _nw,
            }
        if pending_dial:
            with bus._lock:
                for req in pending_dial:
                    if req["request_id"] not in bus._dial_seen:
                        bus._dial_seen.add(req["request_id"])
                        bus.dial_requests.append(req)
            bus.dial_event.set()
            pending_dial = []
        bus.start()
        active.update(bus=bus, session=session)
        set_status(session, "listening", bus)
        log_timing("listening", encrypted=int(bool(key_holder.get("key"))),
                   runner_commit=runner_commit,
                   opus_available=int(OPUS_AVAILABLE),
                   aec_available=int(aec_status()[0]),
                   aec_engine=aec_status()[1] or "none")
        last_announce_ts = 0.0
        def _announce(msg="relay current session"):
            nonlocal last_announce_ts
            last_announce_ts = time.time()
            # Primary: retained encrypted MQTT heartbeat (single-repo).
            threading.Thread(
                target=bus.publish_listener_announce,
                args=(runner_commit,), daemon=True).start()
            # Legacy companion repo file (only when configured).
            if REPO and TOKEN:
                threading.Thread(
                    target=put_file,
                    args=("relay/current-session.txt",
                          f"{session}\n{int(last_announce_ts)}".encode(),
                          msg), daemon=True).start()
        if announce_enabled:
            # Wait briefly for MQTT subscribe so dial_requests sent
            # right after announcement cannot race past SUBACK.
            if bus.subscribed.wait(timeout=5.0):
                _announce("relay current session")
            else:
                log_timing("announce_deferred", reason="not_subscribed")
        invite = None
        dial_req = None
        sip_dead = False
        pending = getattr(client, "_pending_invites", [])
        if pending:
            invite = pending.pop(0)
        # Poll (0.25s) instead of one blocking receive so a warm
        # dial_request on MQTT is acted on within ~0.25s while
        # this runner is already registered + STT-warm: phone
        # rings ~2-3s after the agent asks, vs ~49s for a fresh
        # dispatch (measured out-nx4vd9 / out-ppde76).
        while invite is None and dial_req is None:
            if announce_enabled and bus.subscribed.is_set() \
                    and time.time() - last_announce_ts >= 55.0:
                _announce("relay listener heartbeat")
            dial_req = bus.take_dial_request()
            if dial_req is not None:
                break
            if time.time() >= window_deadline:
                break
            try:
                msg = client.receive(timeout=0.25)
            except ConnectionClosed:
                # Server reset the idle TLS connection (2026-12-30:
                # both listener windows crashed ~16 min in and
                # GitHub mailed failure alerts). Reconnect +
                # re-REGISTER in place and keep listening; only
                # give up the window if reconnect keeps failing.
                print("SIP connection lost while listening; "
                      "reconnecting", file=sys.stderr, flush=True)
                reconnected = False
                for attempt in range(5):
                    if time.time() >= window_deadline:
                        break
                    try:
                        client.connect()
                        client.register()
                        reconnected = True
                        break
                    except Exception as exc:  # noqa: BLE001
                        print(f"SIP reconnect attempt {attempt + 1} "
                              f"failed: {type(exc).__name__}",
                              file=sys.stderr, flush=True)
                        time.sleep(min(2 ** attempt, 15))
                if reconnected:
                    log_timing("sip_reconnected")
                    last_announce_ts = 0.0
                    continue
                print("SIP reconnect failed; ending window",
                      file=sys.stderr)
                sip_dead = True
                break
            if msg is None:
                continue
            log_sip(msg)
            if msg.start_line.startswith("INVITE "):
                invite = msg
                break
            if msg.start_line.startswith("OPTIONS "):
                client.respond(msg, 200, "OK")
        if dial_req is not None and not sip_dead:
            # Warm outbound: ack + INVITE from this registered
            # runner on the requested session, then back to
            # listening (fresh REGISTER + new announced session).
            # A dial starting near/past the window deadline runs
            # to completion; the successor window covers inbound.
            log_timing("warm_dial_start",
                       custom_greeting=int(
                           bool(dial_req["greeting_url"])))
            answered, turns, duration, reason, code = do_outbound(
                dial_req["session"],
                greeting_source=dial_req["greeting_url"] or None,
                max_seconds=dial_req["max_seconds"],
                ack_bus=bus, ack_req=dial_req,
                greeting_text=dial_req.get("greeting_text", ""),
                greeting_language=dial_req.get("greeting_language"))
            total_turns += turns
            print(f"warm outbound done: answered={answered} "
                  f"reason={reason} turns={turns} "
                  f"duration={duration}s; back to listening",
                  file=sys.stderr, flush=True)
            with bus._lock:
                pending_dial = list(bus.dial_requests)
            bus.close()
            try:
                client.register()
            except Exception as exc:  # noqa: BLE001
                print(f"re-REGISTER after warm dial failed: "
                      f"{type(exc).__name__}", file=sys.stderr)
            continue
        if invite is None:
            set_status(session, "ended", bus)
            flush_status()
            bus.close()
            print(json.dumps({"answered": call_number > 1,
                              "reason": "listen window expired",
                              "calls": call_number - 1,
                              "turns": total_turns}))
            return 0
        caller_uri = uri_of(invite.header("from")) or ""
        screening_mode = not is_owner(caller_uri)
        greeting_variant = random.randint(0, 1)
        print(f"INBOUND caller_hash={_caller_hash(caller_uri)} "
              f"screening={int(screening_mode)}",
              file=sys.stderr, flush=True)
        parsed = parse_sdp_audio(invite.body) \
            if parse_sdp_audio else None
        choice = choose_codec(parsed) if parsed else None
        if not parsed or not choice or not parsed["ip"] \
                or not parsed["port"]:
            client.respond(invite, 488, "Not Acceptable Here")
            print("Rejected INVITE: no supported codec/media",
                  file=sys.stderr)
            with bus._lock:
                pending_dial = list(bus.dial_requests)
            bus.close()
            continue
        try:
            call = Call(client, parsed["ip"], parsed["port"],
                        choice[0], payload_type=choice[1])
        except Exception as exc:  # noqa: BLE001
            print(f"Call setup failed: {type(exc).__name__}",
                  file=sys.stderr)
            client.respond(invite, 500, "Server Internal Error")
            with bus._lock:
                pending_dial = list(bus.dial_requests)
            bus.close()
            continue
        media_ip, media_port = call.media_address()
        # Answer with the offerer's PT numbers (RFC 3264).
        sdp = build_sdp(client.username, media_ip, media_port,
                        chosen=choice)
        log_timing("codec", codec=choice[0], pt=choice[1],
                   rate=call.sample_rate,
                   runner_commit=runner_commit,
                   opus_available=int(OPUS_AVAILABLE),
                   aec_available=int(aec_status()[0]),
                   aec_engine=aec_status()[1] or "none",
                   screening=int(screening_mode))
        to_tag = uuid.uuid4().hex[:12]
        seconds, refresher = parse_session_expires(
            invite.header("session-expires"))
        call.set_dialog(caller_uri, to_tag, sdp,
                        session_expires=seconds or 180,
                        refresher=refresher, we_are_uac=False,
                        remote_contact=uri_of(invite.header("contact")),
                        route_set=record_route_set(invite),
                        local_uri=uri_of(invite.header("to"))
                        or client.aor,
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
        turns, duration = run_call(
            call, session, bus,
            mode="screening" if screening_mode else "owner",
            caller_uri=caller_uri,
            greeting_variant=greeting_variant,
            call_direction="inbound")
        total_turns += turns
        flush_status()
        with bus._lock:
            pending_dial = list(bus.dial_requests)
        bus.close()
        print(f"inbound call {call_number} done: turns={turns} "
              f"duration={duration}s; back to listening",
              file=sys.stderr, flush=True)
        # Fresh REGISTER so the next inbound INVITE routes here,
        # not to a stale contact from an overlapping window.
        try:
            client.register()
        except Exception as exc:  # noqa: BLE001
            print(f"re-REGISTER after call failed: "
                  f"{type(exc).__name__}", file=sys.stderr)
    print(json.dumps({"answered": call_number > 0,
                      "calls": call_number, "turns": total_turns}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
