#!/usr/bin/env python3
"""Watcher contract shared by watch_listener.py, watch_turn.py and
stream_reply.py (2026-12-28 voice-pipeline fixes, Part 1).

The relay now emits, for owner calls with no custom greeting:

- turn=1, type="greeting", text="[CALL_CONNECTED] Greet the owner briefly
  in your own voice." the moment the call connects (live greeting in
  the agent's own voice, no pre-recorded clip). This is NOT something
  the owner said: never post it to chat as "You said", never reply to it
  as a transcript. Greet briefly (1 short sentence) as turn 1.
- If the owner speaks first, their speech is turn=2 and SUPERSEDES the
  greeting: a greeting that surfaces after turn 2 exists must be
  skipped, and a greeting reply drafted while turn 2 arrived must
  never be sent (stale-reply guard).
- Partial transcripts (partial=true) surface early so the agent can warm
  up / pre-draft, but audio must NEVER be sent from a partial alone:
  restart the watcher for the SAME turn and wait for the final.
- Replay guard: last_handled_turn is persisted per session (local
  state file, 0600, never committed). A watcher restarted naively
  from turn 1 must not replay the greeting or an already-surfaced
  turn. Intentional re-read: --allow-replay on the watcher CLIs.
- AGENT_TIMING lines (stderr) instrument every stage per turn with
  timestamps/deltas only: no transcript text, no caller URI, and the
  session id is hashed, so the lines are safe in any log.

Reply discipline itself lives in CALLME.md (1 short sentence,
language match, Hi-ten/हितेन TTS spelling only, goodbye --end-call,
--hold semantics). This module enforces the machine-checkable parts:
greeting classification, supersede, stale-reply abort, partial
no-send, and replay suppression.

State file: $WATCHER_STATE_FILE or .watcher-state.json beside this
file. Local agent state only; never push it to either repo (it holds
session ids). Writes are atomic (tmp + rename) under an flock so the
turn+1 watcher and a reply sender can update it concurrently.
"""
import hashlib
import json
import os
import sys
import threading
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
GREETING_PREFIX = "[CALL_CONNECTED]"
# How long a greeting is held to let an already-queued newer turn
# (persistent-session backlog / GitHub files both present on a late
# watcher start) supersede it before it surfaces. Small: greeting
# wake must stay fast; a real turn 2 needs speech + STT, so it can
# only already exist in the backlog case.
GREETING_SUPERSEDE_GRACE_S = 0.4
_STATE_MAX_SESSIONS = 50
_STATE_MAX_AGE_S = 24 * 3600


def state_path(explicit=None):
    if explicit:
        return Path(explicit)
    env = os.environ.get("WATCHER_STATE_FILE")
    return Path(env) if env else HERE / ".watcher-state.json"


def session_hash(session):
    return hashlib.sha256(str(session).encode()).hexdigest()[:10]


def agent_timing(stage, session=None, turn=None, **nums):
    """One AGENT_TIMING stderr line: stage + timestamps/deltas only.

    Never pass transcript text / caller URI / raw session id here;
    numeric values only (non-numeric values are dropped)."""
    parts = [f"AGENT_TIMING stage={stage}"]
    if session is not None:
        parts.append(f"session_hash={session_hash(session)}")
    if turn is not None:
        parts.append(f"turn={turn}")
    parts.append(f"ts={time.time():.3f}")
    for key in sorted(nums):
        val = nums[key]
        if isinstance(val, bool):
            val = int(val)
        if isinstance(val, (int, float)):
            parts.append(f"{key}={val:.3f}" if isinstance(val, float)
                         else f"{key}={val}")
    line = " ".join(parts)
    print(line, file=sys.stderr, flush=True)
    return line


def ensure_key_cache_perms():
    """Keep .mqtt-key-cache at 0600 (it holds the MQTT key). Called
    before load_key_agent() on agent paths; a cache written by an
    older run with looser perms is tightened, never loosened."""
    cache = HERE / ".mqtt-key-cache"
    try:
        if cache.exists():
            mode = cache.stat().st_mode & 0o777
            if mode != 0o600:
                os.chmod(cache, 0o600)
            return oct(cache.stat().st_mode & 0o777)
    except OSError:
        pass
    return None


# ------------------------------------------------------------ payload
def is_greeting(payload):
    if not isinstance(payload, dict):
        return False
    if payload.get("type") == "greeting":
        return True
    text = payload.get("text") or ""
    return isinstance(text, str) and text.startswith(GREETING_PREFIX)


def annotate_payload(payload, session=None, received_ts=None):
    """Add watcher_note / greeting flag / agent_timing to a payload
    about to surface to the agent. Mutates and returns payload."""
    now = received_ts or time.time()
    if session is not None:
        payload["session"] = session
    timing = {"watcher_received_ts": round(now, 3)}
    for src, dst in (("publish_ts", "publish_to_wake_ms"),
                     ("speech_end_ts", "speech_end_to_wake_ms"),
                     ("stt_done_ts", "stt_done_to_wake_ms")):
        val = payload.get(src)
        if isinstance(val, (int, float)):
            timing[dst] = round((now - val) * 1000)
    payload["agent_timing"] = timing
    if is_greeting(payload):
        payload["greeting"] = True
        payload["do_not_post_as_transcript"] = True
        if payload.get("auto_greeted"):
            payload["watcher_note"] = (
                "CALL_CONNECTED: live greeting ALREADY auto-sent "
                "by watcher at pickup (unique line, live TTS, "
                "nothing pre-recorded). Do NOT greet again. Start "
                "watcher for turn+1 immediately and wait for his "
                "speech. Never post this as 'You said'.")
        else:
            payload["watcher_note"] = (
                "CALL_CONNECTED greeting turn: the owner did NOT say "
                "this; never post as 'You said'. Start watcher "
                "for turn+1 FIRST, then greet briefly (1 short "
                "sentence, his language) as this turn. If a newer "
                "turn has already arrived, skip the greeting and "
                "answer that instead.")
    elif payload.get("partial"):
        payload["watcher_note"] = (
            "PARTIAL: he is still speaking; warm up / pre-draft "
            "only, NEVER send audio from a partial alone. Restart "
            "watcher for the SAME turn and wait for the final.")
    return payload


# -------------------------------------------------------------- state
class _FileLock:
    def __init__(self, path):
        self._path = str(path) + ".lock"
        self._fh = None

    def __enter__(self):
        try:
            import fcntl
            self._fh = open(self._path, "a+")
            fcntl.flock(self._fh, fcntl.LOCK_EX)
        except Exception:  # noqa: BLE001 - lock is best-effort
            self._fh = None
        return self

    def __exit__(self, *exc):
        if self._fh is not None:
            try:
                import fcntl
                fcntl.flock(self._fh, fcntl.LOCK_UN)
                self._fh.close()
            except Exception:  # noqa: BLE001
                pass


def _load_state(path):
    try:
        data = json.loads(Path(path).read_text())
        if isinstance(data, dict) and isinstance(
                data.get("sessions"), dict):
            return data
    except Exception:  # noqa: BLE001 - corrupt state = start fresh
        pass
    return {"sessions": {}}


def _save_state(path, data):
    path = Path(path)
    now = time.time()
    sessions = data.get("sessions", {})
    # Prune: drop day-old sessions, keep the most recent few.
    sessions = {s: v for s, v in sessions.items()
                if now - v.get("updated_ts", 0) < _STATE_MAX_AGE_S}
    if len(sessions) > _STATE_MAX_SESSIONS:
        keep = sorted(sessions.items(),
                      key=lambda kv: kv[1].get("updated_ts", 0),
                      reverse=True)[:_STATE_MAX_SESSIONS]
        sessions = dict(keep)
    data["sessions"] = sessions
    tmp = path.with_suffix(path.suffix + f".tmp{os.getpid()}")
    tmp.write_text(json.dumps(data))
    os.chmod(tmp, 0o600)
    os.replace(tmp, path)
    try:
        os.chmod(path, 0o600)
    except OSError:
        pass


def _session_entry(data, session):
    return data["sessions"].setdefault(session, {
        "last_handled_turn": 0,   # highest final/greeting surfaced
        "last_seen_turn": 0,      # highest turn seen (incl partial)
        "partial_turn": None,     # turn with partial but no final yet
        "greeting_turn": None,
        "updated_ts": time.time(),
    })


def get_session_state(session, path=None):
    data = _load_state(state_path(path))
    entry = data["sessions"].get(session)
    return dict(entry) if entry else None


def record_seen(session, payload, path=None, surfaced=False):
    """Persist what a watcher saw/surfaced for replay + stale guards.

    surfaced=True (payload is being handed to the agent) advances
    last_handled_turn for final/greeting turns. Partials never
    advance it: the final for the same turn must still surface.
    Returns the session entry."""
    turn = payload.get("turn")
    if not isinstance(turn, int):
        return None
    path = state_path(path)
    with _FileLock(path):
        data = _load_state(path)
        entry = _session_entry(data, session)
        entry["last_seen_turn"] = max(entry.get("last_seen_turn", 0),
                                      turn)
        if is_greeting(payload):
            entry["greeting_turn"] = turn
            if entry.get("partial_turn") == turn:
                entry["partial_turn"] = None
        elif payload.get("partial"):
            if turn > entry.get("last_handled_turn", 0):
                entry["partial_turn"] = turn
        else:
            if entry.get("partial_turn") is not None and \
                    entry["partial_turn"] <= turn:
                entry["partial_turn"] = None
        if surfaced and not payload.get("partial"):
            entry["last_handled_turn"] = max(
                entry.get("last_handled_turn", 0), turn)
        entry["updated_ts"] = time.time()
        _save_state(path, data)
        return dict(entry)


def replay_blocked(session, payload, path=None):
    """True if this final/greeting turn was already surfaced for the
    session (naive watcher restart must not replay turn 1/greeting).
    Partials are never blocked by this: final-after-partial and a
    re-watched partial are legitimate."""
    if payload.get("partial"):
        return False
    turn = payload.get("turn")
    if not isinstance(turn, int):
        return False
    entry = get_session_state(session, path)
    return bool(entry and turn <= entry.get("last_handled_turn", 0))


def stale_check(session, turn, path=None):
    """Stale-reply / partial no-send guard, checked before any audio
    is sent for `turn`. Returns (blocked, reason, newer_turn).

    Blocked when a newer turn has been seen (he spoke again while
    the reply was being drafted: abort the old reply, answer the
    new turn) or when this turn is only partial so far (never send
    audio from a partial alone). No state = not blocked (watcher
    may not have run; cannot prove staleness)."""
    entry = get_session_state(session, path)
    if not entry or not isinstance(turn, int):
        return False, "", None
    newer = entry.get("last_seen_turn", 0)
    if newer > turn:
        return True, (f"newer turn {newer} arrived while drafting "
                      f"turn {turn}"), newer
    if entry.get("partial_turn") == turn and \
            entry.get("greeting_turn") != turn:
        return True, (f"turn {turn} is partial only; never send "
                      "audio from a partial alone"), None
    return False, "", None


# ------------------------------------------------------- turn collector
class TurnCollector:
    """Decides what a watcher surfaces, applying greeting supersede.

    Feed payloads as they arrive (MQTT + GitHub fallback). A final
    or partial surfaces immediately. A greeting is held for
    GREETING_SUPERSEDE_GRACE_S: if a newer turn arrives in that
    window (backlog case), the greeting is dropped and the newer
    turn surfaces instead. `ready()` returns the payload to surface
    or None; callers poll it in their main loop."""

    def __init__(self, session, min_turn=1, grace_s=None,
                 state_file=None, allow_replay=False):
        self.session = session
        self.min_turn = min_turn
        self.grace_s = (GREETING_SUPERSEDE_GRACE_S if grace_s is None
                        else grace_s)
        self.state_file = state_file
        self.allow_replay = allow_replay
        self._lock = threading.Lock()
        self._ready = None          # payload cleared to surface
        self._pending_greeting = None
        self._greeting_since = None
        self.dropped = []           # (reason, turn) for tests/logs

    def feed(self, payload, received_ts=None):
        """Returns True if payload was accepted (ready or pending)."""
        if not isinstance(payload, dict):
            return False
        if payload.get("type") in ("status", "filler_needed", "dial_ack"):
            return False
        turn = payload.get("turn")
        if not isinstance(turn, int) or turn < self.min_turn:
            return False
        if not payload.get("text"):
            return False
        now = received_ts or time.time()
        with self._lock:
            if self._ready is not None:
                # Already have something to surface; only a newer
                # turn may replace a not-yet-surfaced greeting.
                if is_greeting(self._ready) and turn > \
                        self._ready.get("turn", 0):
                    self.dropped.append(
                        ("greeting_superseded", self._ready["turn"]))
                    self._ready = None
                else:
                    return False
            if not self.allow_replay and replay_blocked(
                    self.session, payload, self.state_file):
                self.dropped.append(("replay_blocked", turn))
                record_seen(self.session, payload, self.state_file)
                return False
            record_seen(self.session, payload, self.state_file)
            if is_greeting(payload):
                # Supersede guard: newer turn already known?
                entry = get_session_state(self.session,
                                          self.state_file)
                if not self.allow_replay and entry and \
                        entry.get("last_seen_turn", 0) > turn:
                    self.dropped.append(("greeting_superseded", turn))
                    agent_timing("greeting_superseded", self.session,
                                 turn,
                                 newer_turn=entry["last_seen_turn"])
                    return False
                self._pending_greeting = annotate_payload(
                    dict(payload), self.session, now)
                self._greeting_since = now
                agent_timing("greeting_received", self.session, turn)
                return True
            # Newer real turn supersedes a pending greeting.
            if self._pending_greeting is not None and turn > \
                    self._pending_greeting.get("turn", 0):
                self.dropped.append(
                    ("greeting_superseded",
                     self._pending_greeting["turn"]))
                agent_timing("greeting_superseded", self.session,
                             self._pending_greeting["turn"],
                             newer_turn=turn)
                self._pending_greeting = None
            stage = "partial_received" if payload.get("partial") \
                else "transcript_received"
            agent_timing(stage, self.session, turn,
                         chars=len(payload.get("text") or ""))
            self._ready = annotate_payload(dict(payload),
                                           self.session, now)
            return True

    def ready(self, now=None):
        """Payload to surface now, or None (greeting still in its
        supersede grace window / nothing arrived)."""
        now = now or time.time()
        with self._lock:
            if self._ready is not None:
                payload, self._ready = self._ready, None
                record_seen(self.session, payload, self.state_file,
                            surfaced=True)
                agent_timing("watcher_surface", self.session,
                             payload.get("turn"),
                             partial=int(bool(payload.get("partial"))),
                             greeting=int(is_greeting(payload)))
                return payload
            if self._pending_greeting is not None and \
                    now - self._greeting_since >= self.grace_s:
                payload = self._pending_greeting
                self._pending_greeting = None
                record_seen(self.session, payload, self.state_file,
                            surfaced=True)
                agent_timing("watcher_surface", self.session,
                             payload.get("turn"), greeting=1)
                return payload
            return None

    def has_pending(self):
        with self._lock:
            return self._ready is not None or \
                self._pending_greeting is not None
