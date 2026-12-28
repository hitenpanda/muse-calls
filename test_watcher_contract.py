#!/usr/bin/env python3
"""Offline sims for the watcher contract (Part 1, 2026-12-28).

Covers: greeting handled (never "You said"), greeting superseded
by turn 2 (backlog + within grace + already-seen), stale-reply
guard aborting before any audio, partial surfaces early but
no-send until final, replay guard (never replay turn 1/greeting),
AGENT_TIMING without transcript text/session id, watcher
supervision restart on TIMEOUT/ENDED, rotation reset, and
.mqtt-key-cache 0600 enforcement. Zero network, zero live calls.
"""
import io
import os
import stat
import sys
import tempfile
import time
from contextlib import redirect_stderr
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import watcher_contract as wc  # noqa: E402

FAILS = []


def check(name, cond, detail=""):
    print(f"{'PASS' if cond else 'FAIL'}: {name} {detail}")
    if not cond:
        FAILS.append(name)


def greeting(turn=1):
    return {"turn": turn, "type": "greeting",
            "text": "[CALL_CONNECTED] Greet Hiten briefly in your "
                    "own voice.",
            "language": "en", "mode": "hiten",
            "publish_ts": time.time()}


def final(turn, text="haan suno"):
    return {"turn": turn, "text": text, "language": "hi",
            "mode": "hiten", "speech_end_ts": time.time() - 1,
            "publish_ts": time.time()}


def partial(turn, text="haan sun"):
    return {"turn": turn, "text": text, "language": "hi",
            "mode": "hiten", "partial": True,
            "publish_ts": time.time()}


def fresh_state():
    fd, path = tempfile.mkstemp(suffix=".json")
    os.close(fd)
    os.unlink(path)
    return path


# 1. Greeting handled: annotated, not a transcript, surfaces fast.
state = fresh_state()
c = wc.TurnCollector("sess-a", min_turn=1, grace_s=0.05,
                     state_file=state)
check("greeting accepted", c.feed(greeting()))
check("greeting held in supersede grace", c.ready() is None)
time.sleep(0.07)
out = c.ready()
check("greeting surfaces after grace", out is not None
      and out["turn"] == 1)
check("greeting flagged do-not-post",
      out.get("greeting") is True
      and out.get("do_not_post_as_transcript") is True)
check("greeting watcher_note says never You said",
      "never post as 'You said'" in out.get("watcher_note", ""))
check("greeting agent_timing present, numeric only",
      isinstance(out.get("agent_timing", {}).get(
          "publish_to_wake_ms"), int))

# 2. Supersede: backlog greeting + turn 2 -> only turn 2.
state = fresh_state()
c = wc.TurnCollector("sess-b", min_turn=1, grace_s=0.05,
                     state_file=state)
c.feed(greeting())
c.feed(final(2, "pehle meri baat suno"))
out = c.ready()
check("backlog supersede surfaces turn 2 only",
      out is not None and out["turn"] == 2
      and not out.get("greeting"))
check("supersede recorded", ("greeting_superseded", 1) in c.dropped)

# 3. Supersede: turn 2 already seen in state, greeting arrives late.
state = fresh_state()
wc.record_seen("sess-c", final(2), path=state, surfaced=True)
c = wc.TurnCollector("sess-c", min_turn=1, grace_s=0,
                     state_file=state)
check("late greeting dropped when turn 2 seen",
      c.feed(greeting()) is False and c.ready() is None)

# 4. Stale-reply guard: newer turn while drafting aborts old.
state = fresh_state()
wc.record_seen("sess-d", greeting(), path=state, surfaced=True)
blocked, _, _ = wc.stale_check("sess-d", 1, path=state)
check("greeting reply not stale before turn 2", not blocked)
wc.record_seen("sess-d", final(2), path=state, surfaced=True)
blocked, reason, newer = wc.stale_check("sess-d", 1, path=state)
check("stale guard blocks turn 1 after turn 2",
      blocked and newer == 2, reason)
blocked, _, _ = wc.stale_check("sess-d", 2, path=state)
check("current turn not stale", not blocked)

# 5. Partial: surfaces early with note, no-send until final.
state = fresh_state()
c = wc.TurnCollector("sess-e", min_turn=2, grace_s=0,
                     state_file=state)
c.feed(partial(2))
out = c.ready()
check("partial surfaces early", out is not None
      and out.get("partial") is True)
check("partial note warm/pre-draft never send",
      "NEVER send audio from a partial" in
      out.get("watcher_note", ""))
blocked, reason, _ = wc.stale_check("sess-e", 2, path=state)
check("partial no-send guard blocks", blocked, reason)
c2 = wc.TurnCollector("sess-e", min_turn=2, grace_s=0,
                      state_file=state)
c2.feed(final(2, "haan suno pura"))
out = c2.ready()
check("final same turn surfaces after partial",
      out is not None and not out.get("partial"))
blocked, _, _ = wc.stale_check("sess-e", 2, path=state)
check("send unblocked after final", not blocked)

# 6. Replay guard: naive restart never replays greeting/turn 1.
state = fresh_state()
c = wc.TurnCollector("sess-f", min_turn=1, grace_s=0,
                     state_file=state)
c.feed(greeting())
check("first greeting surfaces", c.ready() is not None)
c = wc.TurnCollector("sess-f", min_turn=1, grace_s=0,
                     state_file=state)
check("replayed greeting blocked", c.feed(greeting()) is False
      and c.ready() is None)
check("replayed turn-1 final blocked",
      c.feed(final(1)) is False and c.ready() is None)
c.feed(final(2))
out = c.ready()
check("turn 2 still surfaces after replay blocks",
      out is not None and out["turn"] == 2)
c = wc.TurnCollector("sess-f", min_turn=1, grace_s=0,
                     state_file=state, allow_replay=True)
c.feed(greeting())
check("allow_replay deliberately re-surfaces",
      c.ready() is not None)
check("state file is 0600",
      stat.S_IMODE(os.stat(state).st_mode) == 0o600)

# 7. AGENT_TIMING: no transcript text, no raw session id.
state = fresh_state()
buf = io.StringIO()
with redirect_stderr(buf):
    c = wc.TurnCollector("sess-secret-id", min_turn=2, grace_s=0,
                         state_file=state)
    c.feed(final(2, "mera private transcript text"))
    c.ready()
    wc.agent_timing("reply_send_start", "sess-secret-id", 2,
                    chars=27)
log = buf.getvalue()
check("AGENT_TIMING emitted", "AGENT_TIMING" in log)
check("AGENT_TIMING has no transcript text",
      "private transcript" not in log)
check("AGENT_TIMING has no raw session id",
      "sess-secret-id" not in log
      and "session_hash=" in log)

# 8. Streaming sender stale abort: no chunk published.
os.environ["WATCHER_STATE_FILE"] = fresh_state()
wc.record_seen("sess-g", final(2), surfaced=True)
from stream_reply import send_streaming_reply, StreamReplySender, \
    StaleReplyAborted  # noqa: E402
stats = send_streaming_reply("sess-g", 1, "greeting reply",
                             use_github=False)
check("stream send stale-aborted before TTS/audio",
      stats.get("stale_aborted") is True
      and stats.get("chunks") == 0)
published = []
sender = StreamReplySender(
    "sess-g", 1, lambda t, p: published.append(p),
    before_publish=lambda seq: False)
import io as _io
import wave as _wave
_buf = _io.BytesIO()
with _wave.open(_buf, "wb") as _w:
    _w.setnchannels(1)
    _w.setsampwidth(2)
    _w.setframerate(24000)
    _w.writeframes(b"\x00\x00" * 24000)
try:
    sender.run(iter([_buf.getvalue()]))
    aborted = False
except StaleReplyAborted:
    aborted = True
check("sender abort hook stops chunk 0", aborted
      and published == [])

# 9. watch_turn send_reply stale abort returns 3, no network.
import watch_turn  # noqa: E402
rc = watch_turn.send_reply("sess-g", 1, None, use_github=False)
check("watch_turn stale send returns 3", rc == 3)

# 10. Supervision: TIMEOUT -> ENDED -> transcript restarts fresh.
import watch_listener  # noqa: E402
kinds = iter([("TIMEOUT", None), ("ENDED", None),
              ("transcript", {"turn": 1, "type": "greeting"})])
fresh_flags = []


def fake_run_once(fresh):
    fresh_flags.append(fresh)
    return next(kinds)


out = watch_listener.supervise(fake_run_once, backoff_s=0.01,
                               sleep=lambda s: None)
check("supervise restarts on TIMEOUT/ENDED then surfaces",
      out is not None and out["turn"] == 1
      and fresh_flags == [False, True, True])
out = watch_listener.supervise(
    lambda fresh: ("TIMEOUT", None), max_restarts=2,
    backoff_s=0.01, sleep=lambda s: None)
check("supervise max_restarts gives up cleanly", out is None)

# 11. Rotation resets collector; replay guard is per-session.
os.environ["WATCHER_STATE_FILE"] = fresh_state()
w = watch_listener.Watcher("sess-old", 1)
w.collector.grace_s = 0
w.feed(greeting())
check("watcher surfaces greeting", w.payload is not None
      and w.payload.get("greeting") is True)
# rotate() subscribes MQTT; stub it out for the offline sim.
w.subscribe = lambda: None
w.rotate("sess-new")
check("rotation resets turn/collector",
      w.session == "sess-new" and w.turn == 1)
w.collector.grace_s = 0
w.payload = None
w.found.clear()
w.feed(greeting())
check("new session greeting not replay-blocked",
      w.payload is not None)

# 12. .mqtt-key-cache perms enforced to 0600.
with tempfile.TemporaryDirectory() as td:
    cache = Path(td) / ".mqtt-key-cache"
    cache.write_text("00" * 32)
    os.chmod(cache, 0o644)
    old_here = wc.HERE
    wc.HERE = Path(td)
    try:
        mode = wc.ensure_key_cache_perms()
    finally:
        wc.HERE = old_here
    check("key cache tightened to 0600", mode == "0o600"
          and stat.S_IMODE(os.stat(cache).st_mode) == 0o600)
check("real key cache is 0600",
      wc.ensure_key_cache_perms() == "0o600")

# 13. Warm sender absent/disabled -> direct fallback signal.
os.environ["WARM_SENDER"] = "0"
from stream_reply import _try_warm_sender  # noqa: E402
check("warm sender disabled falls back",
      _try_warm_sender("s", 1, "hi", "en", None, False, False,
                       False) is None)
del os.environ["WARM_SENDER"]

print("\n" + (f"FAILURES: {FAILS}" if FAILS else "ALL PASS"))
sys.exit(1 if FAILS else 0)
