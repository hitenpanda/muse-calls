#!/usr/bin/env python3
"""Hold-music state machine: reference implementation + offline simulation.

Rule (Owner, 2026-12-28): MAX 5s pause in any reply. If the reply is not
ready in time, Muse announces she is working, plays soothing hold music,
and replies the moment it is done.

This file is self-contained (no SIP/network/model I/O) so the integrator can
lift `HoldController` into relay.py verbatim and wire its hooks:
  play_wav(name)   -> queue a pre-rendered WAV (announcement / check-in)
  start_music(n)   -> loop hold-music-<n>-{8k,48k}.wav until stopped
  stop_music()     -> flush queued music frames immediately (<=1 frame)
  play_reply()     -> play the ready reply (after stop_music)
  on_barge_in()    -> caller spoke over hold: capture utterance, drop reply
  on_hold_cap()    -> max hold reached: escalate (message + callback offer)

Timing contract:
  t=0        caller stops speaking; filler/ack already covers ~0-2s
  t<=4.0s    reply ready  -> play it, hold never engages
  t=4.0s     no reply     -> announcement starts (pause budget 5s kept:
                             announcement audio begins before t=5s even
                             with 0.5s VAD + queueing slack)
  announce end -> music loop starts (announcement NEVER loops)
  every 60s of music -> soft check-in line over a brief music dip,
                        then music resumes; announcement not repeated
  reply ready any time -> music stops immediately, reply plays
  caller speech any time during hold -> music stops, speech captured,
                        pending reply marked stale
  t=300s     max hold cap -> on_hold_cap() once, hold ends

Run: python3 test_hold_music.py   (exit 0 = all pass)
"""
import os
import sys
import wave

HERE = os.path.dirname(os.path.abspath(__file__))

ANNOUNCE_AT_S = 4.0        # start announcement if no reply by then
PAUSE_BUDGET_S = 5.0       # Owner's hard max silence
CHECKIN_EVERY_S = 60.0     # soft check-in cadence during music
MAX_HOLD_S = 300.0         # cap: escalate instead of holding forever
ANNOUNCE_DUR_S = 7.0       # nominal; real WAVs are 6.1-7.1s
CHECKIN_DUR_S = 3.0        # nominal; real WAVs are 2.5-3.8s


class HoldController:
    """One instance per turn. Drive with tick(now) from the relay loop;
    call reply_ready(now) / caller_speech(now) on those events.
    All times are seconds on any monotonic clock."""

    def __init__(self, hooks, language="en", variant=1):
        self.h = hooks
        self.language = language if language in ("en", "hi") else "en"
        self.variant = ((variant - 1) % 3) + 1
        self.state = "idle"          # idle|waiting|announcing|music|checkin|done
        self.t0 = None
        self.music_since = None      # when current music stretch began
        self.music_total = 0.0       # accumulated music seconds (check-in cadence)
        self._seg_start = None
        self.checkins = 0
        self.announcements = 0
        self.reply_stale = False

    # -- events ---------------------------------------------------------
    def turn_started(self, now):
        self.state = "waiting"
        self.t0 = now

    def reply_ready(self, now):
        if self.state in ("idle", "done"):
            return
        if self.state in ("music", "checkin", "announcing"):
            self.h.stop_music()      # interrupt immediately, then speak
        self.state = "done"
        self.h.play_reply()

    def caller_speech(self, now):
        """Barge-in: caller talks over announcement/music/check-in."""
        if self.state in ("announcing", "music", "checkin"):
            self.h.stop_music()
            self.reply_stale = True  # pending reply answers an old turn
            self.state = "done"
            self.h.on_barge_in()
        elif self.state == "waiting":
            self.reply_stale = True
            self.state = "done"
            self.h.on_barge_in()

    # -- clock ----------------------------------------------------------
    def tick(self, now):
        if self.state in ("idle", "done") or self.t0 is None:
            return
        elapsed = now - self.t0
        if elapsed >= MAX_HOLD_S:
            if self.state in ("music", "checkin", "announcing"):
                self.h.stop_music()
            self.state = "done"
            self.h.on_hold_cap()
            return
        if self.state == "waiting" and elapsed >= ANNOUNCE_AT_S:
            self.state = "announcing"
            self.announcements += 1
            self._seg_start = now
            self.h.play_wav(
                f"hold-announce-{self.language}-{self.variant}-8k.wav")
        elif self.state == "announcing" and now - self._seg_start >= ANNOUNCE_DUR_S:
            self.state = "music"
            self.music_since = now
            self._seg_start = now
            self.h.start_music(self.variant)
        elif self.state == "music":
            if self.music_total + (now - self._seg_start) >= \
                    CHECKIN_EVERY_S * (self.checkins + 1):
                self.music_total += now - self._seg_start
                self.state = "checkin"
                self.checkins += 1
                self._seg_start = now
                self.h.stop_music()  # dip: check-in line, then resume
                self.h.play_wav(
                    f"hold-checkin-{self.language}-"
                    f"{(self.checkins - 1) % 2 + 1}-8k.wav")
        elif self.state == "checkin" and now - self._seg_start >= CHECKIN_DUR_S:
            self.state = "music"
            self._seg_start = now
            self.h.start_music(self.variant)  # resume music, no announcement


# ----------------------------------------------------------------------
# Simulation harness
# ----------------------------------------------------------------------
class MockHooks:
    def __init__(self, clock):
        self.clock = clock
        self.events = []       # (t, kind, detail)
        self.music_on = False

    def _log(self, kind, detail=""):
        self.events.append((round(self.clock[0], 2), kind, detail))

    def play_wav(self, name):
        self._log("play_wav", name)

    def start_music(self, variant):
        assert not self.music_on, "music started twice"
        self.music_on = True
        self._log("music_start", f"hold-music-{variant}")

    def stop_music(self):
        self.music_on = False
        self._log("music_stop")

    def play_reply(self):
        assert not self.music_on, "reply played over music"
        self._log("reply")

    def on_barge_in(self):
        assert not self.music_on, "barge-in while music still on"
        self._log("barge_in_captured")

    def on_hold_cap(self):
        assert not self.music_on, "hold cap while music still on"
        self._log("hold_cap")


def run(reply_at=None, barge_at=None, until=30.0, language="en", variant=1):
    clock = [0.0]
    hooks = MockHooks(clock)
    ctl = HoldController(hooks, language=language, variant=variant)
    ctl.turn_started(0.0)
    t = 0.0
    while t <= until:
        clock[0] = t
        if reply_at is not None and abs(t - reply_at) < 1e-9:
            ctl.reply_ready(t)
        if barge_at is not None and abs(t - barge_at) < 1e-9:
            ctl.caller_speech(t)
        ctl.tick(t)
        t = round(t + 0.1, 10)
    return ctl, hooks.events


def kinds(events):
    return [k for _, k, _ in events]


def check(name, cond, detail=""):
    print(f"{'PASS' if cond else 'FAIL'}  {name}  {detail}")
    if not cond:
        globals()["FAILURES"] += 1


FAILURES = 0


def main():
    # 1. Reply ready <=5s (at 3.0s): no hold at all
    ctl, ev = run(reply_at=3.0, until=10)
    check("fast reply: no announcement, no music",
          kinds(ev) == ["reply"], str(ev))

    # 2. Reply at exactly 4.9s, just inside budget: announcement already
    #    started at 4.0s (by design), reply interrupts it, music never starts
    ctl, ev = run(reply_at=4.9, until=10)
    check("reply at 4.9s interrupts announcement, music never starts",
          "music_start" not in kinds(ev) and kinds(ev)[-1] == "reply"
          and ctl.announcements == 1, str(ev))

    # 3. Long task: announcement at ~4s (<=5s budget), then music,
    #    reply at 40s interrupts music immediately
    ctl, ev = run(reply_at=40.0, until=45)
    ann_t = next(t for t, k, _ in ev if k == "play_wav")
    mus_t = next(t for t, k, _ in ev if k == "music_start")
    stop_t = next(t for t, k, _ in ev if k == "music_stop")
    rep_t = next(t for t, k, _ in ev if k == "reply")
    check("announcement starts at 4.0s (<=5s pause budget)",
          ann_t == 4.0 and ann_t <= PAUSE_BUDGET_S, f"t={ann_t}")
    check("music starts after announcement, reply stops it same tick",
          mus_t == 11.0 and stop_t == 40.0 and rep_t == 40.0, str(ev))
    check("announcement played exactly once", ctl.announcements == 1)

    # 4. Caller barge-in during music: music stops, speech captured,
    #    pending reply marked stale, late reply does not play over caller
    ctl, ev = run(barge_at=25.0, until=30)
    check("barge-in stops music and captures speech",
          kinds(ev)[-2:] == ["music_stop", "barge_in_captured"]
          and ctl.reply_stale, str(ev))
    ctl2, ev2 = run(reply_at=26.0, barge_at=25.0, until=30)
    check("reply arriving after barge-in is dropped (stale)",
          "reply" not in kinds(ev2), str(ev2))

    # 5. Barge-in during announcement also works
    ctl, ev = run(barge_at=6.0, until=10)
    check("barge-in during announcement", "barge_in_captured" in kinds(ev)
          and "music_start" not in kinds(ev), str(ev))

    # 6. Very long task: check-in every ~60s of music, announcement never
    #    loops, music resumes after each check-in
    ctl, ev = run(reply_at=210.0, until=215)
    checkins = [d for _, k, d in ev if k == "play_wav" and "checkin" in d]
    check("check-ins at ~60s music cadence (3 by t=210)",
          len(checkins) == 3, str(checkins))
    check("announcement never loops on long hold", ctl.announcements == 1)
    check("music resumes after check-in, reply still interrupts",
          kinds(ev).count("music_start") == 4 and kinds(ev)[-1] == "reply",
          str(ev))

    # 7. Max hold cap at 300s: escalate once, music off, no reply after
    ctl, ev = run(until=320)
    cap_t = next(t for t, k, _ in ev if k == "hold_cap")
    check("max hold cap fires at 300s, once",
          cap_t == 300.0 and kinds(ev).count("hold_cap") == 1, f"t={cap_t}")

    # 8. Hinglish + variant rotation wiring
    ctl, ev = run(reply_at=80.0, until=85, language="hi", variant=2)
    names = [d for _, k, d in ev if k in ("play_wav", "music_start")]
    check("hinglish announcement/check-in + music variant 2",
          names[0] == "hold-announce-hi-2-8k.wav"
          and "hold-music-2" in names
          and any("hold-checkin-hi-" in n for n in names), str(names))

    # 9. Assets exist, correct rates, music RMS/peak/seam sane
    import math
    import struct
    for lang in ("en", "hi"):
        for i in (1, 2, 3):
            for rate in ("8k", "48k"):
                p = os.path.join(HERE, f"hold-announce-{lang}-{i}-{rate}.wav")
                assert os.path.exists(p), p
        for i in (1, 2):
            for rate in ("8k", "48k"):
                p = os.path.join(HERE, f"hold-checkin-{lang}-{i}-{rate}.wav")
                assert os.path.exists(p), p
    check("announcement + check-in WAVs exist (3+3 announce, 2+2 check-in, 8k+48k)", True)
    for v in (1, 2, 3):
        for rate, sr in (("8k", 8000), ("48k", 48000)):
            p = os.path.join(HERE, f"hold-music-{v}-{rate}.wav")
            with wave.open(p) as w:
                assert w.getframerate() == sr and w.getnchannels() == 1
                raw = w.readframes(w.getnframes())
            x = [s / 32768 for s in struct.unpack(f"<{len(raw)//2}h", raw)]
            dur = len(x) / sr
            rms_db = 20 * math.log10(math.sqrt(sum(s*s for s in x) / len(x)))
            peak_db = 20 * math.log10(max(abs(s) for s in x))
            seam = abs(x[0] - x[-1])
            ok = 30 <= dur <= 60 and -20 <= rms_db <= -16 and peak_db < -1 \
                and seam < 0.05
            check(f"hold-music-{v}-{rate}: {dur:.0f}s RMS {rms_db:.1f}dBFS "
                  f"peak {peak_db:.1f}dBFS seam {seam:.4f}", ok)

    print(f"\n{'ALL PASSED' if FAILURES == 0 else f'{FAILURES} FAILURES'}")
    return 1 if FAILURES else 0


if __name__ == "__main__":
    sys.exit(main())
