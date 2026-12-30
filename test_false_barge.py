#!/usr/bin/env python3
"""False barge-in regression (2026-12-30): Corey's reply cut off
mid-sentence while the owner was NOT interrupting.

Fake-AEC VAD sim, no SIP call, no Speex needed:
1. Loud echo stats (near>3000, resid>2000, corr high = our own
   voice) must NOT interrupt playback. The old loud branch counted
   this as barge-in evidence, bypassing every echo check.
2. Real double-talk stats (corr low, unexplained voiced) MUST
   interrupt.
3. One loud frame during a far-end pause must NOT cut playback
   (old normal-VAD path interrupted on a single onset frame).
4. Sustained speech during a far-end pause MUST interrupt.
Exit 1 on any FAIL.
"""
import os
import queue
import socket
import sys
import threading
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
os.environ.setdefault("GITHUB_TOKEN", "false-barge-sim")

import numpy as np  # noqa: E402

import aec  # noqa: E402
from converse import Call  # noqa: E402

SR = 8000
FAILS = []


def check(name, cond, detail=""):
    print(f"{'PASS' if cond else 'FAIL'}: {name} {detail}", flush=True)
    if not cond:
        FAILS.append(name)


def speech_like(seconds, f0base, rms, seed=1):
    rng = np.random.default_rng(seed)
    t = np.arange(int(seconds * SR)) / SR
    f0 = f0base * (1 + 0.12 * np.sin(2 * np.pi * 0.6 * t + seed))
    ph = np.cumsum(2 * np.pi * f0 / SR)
    x = np.zeros_like(t)
    for h in range(1, 10):
        x += np.sin(h * ph + h * 0.4) / h ** 0.9
    env = 0.55 + 0.45 * np.sin(2 * np.pi * 2.7 * t + seed) ** 2
    x = x * env + 0.04 * rng.standard_normal(len(t)) * env
    return x * (rms / np.sqrt(np.mean(x * x)))


def to_pcm(x):
    return np.clip(x, -32768, 32767).astype("<i2").tobytes()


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

    def send(self, text):
        pass

    def receive(self, timeout=0.2):
        time.sleep(min(timeout, 0.05))
        return None

    def request(self, method, uri, headers=None, body="", **kw):
        self.cseq = kw.get("cseq") or self.cseq + 1
        return self.cseq

    def respond(self, msg, status, reason, **kw):
        return "SIP/2.0 200 OK\r\nContent-Length: 0\r\n\r\n"

    def _auth_for(self, *a):
        return "Digest x"

    def _register_contact(self):
        return "<sip:agent@127.0.0.1:5061>"


class FakeRtpSocket:
    def __init__(self):
        self.packets = []
        self.incoming = queue.Queue()
        self.timeout = 1

    def bind(self, addr):
        pass

    def getsockname(self):
        return ("127.0.0.1", 40000)

    def settimeout(self, t):
        self.timeout = t

    def sendto(self, data, addr):
        self.packets.append((time.monotonic(), data))
        return len(data)

    def recvfrom(self, n):
        try:
            return self.incoming.get(timeout=self.timeout), ("127.0.0.1", 5000)
        except queue.Empty:
            raise socket.timeout()

    def close(self):
        pass


class FakeAec:
    """Scripted AEC stats; packet passed through unchanged."""

    def __init__(self, stats_fn):
        self.stats_fn = stats_fn
        self._delay_valid = True
        self._frame_no = 0

    def process(self, pcm, rate, ts, ring):
        self._frame_no += 1
        return pcm, self.stats_fn(self._frame_no)


def run(stats_fn, near, seconds_far=6.0):
    call = Call(FakeSip(), "127.0.0.1", 9, "PCMU")
    call.rtp.close()
    call.rtp = FakeRtpSocket()
    call._started = True
    call._aec = FakeAec(stats_fn)
    call._far_ring = aec.FarEndRing()
    threading.Thread(target=call._vad, daemon=True).start()
    base = time.time()
    frame = SR // 50
    call.speaking.set()
    call._speaking_until = base + seconds_far
    interrupts = []
    call.on_interrupt = lambda gen: interrupts.append(gen)
    for i in range(0, len(near) - frame + 1, frame):
        call._packets.put((base + (i + frame) / SR,
                           to_pcm(near[i:i + frame])))
        time.sleep(0.002)
    time.sleep(0.6)
    call.stop.set()
    return interrupts


def stats(**kw):
    d = dict(far_active=True, near_rms=3500, resid_rms=2500,
             unexplained_rms=1500, corr=0.65, voiced_conf=0.6,
             echo_age=2.0, delay_age=5.0, echo_explained=False)
    d.update(kw)
    return aec.AecStats(**d)


def main():
    near = speech_like(3.0, 120, 3500, seed=2)
    i1 = run(lambda n: stats(), near)
    check("loud echo corr=0.65 does not cut playback", not i1,
          f"(interrupts={len(i1)})")
    i2 = run(lambda n: stats(near_rms=1800, resid_rms=1200,
                             unexplained_rms=900, corr=0.1), near)
    check("real double-talk corr=0.1 interrupts", bool(i2),
          f"(interrupts={len(i2)})")

    def pause_stats(n):
        return stats(far_active=False, near_rms=2000, resid_rms=2000,
                     unexplained_rms=2000, corr=0.0)

    near3 = np.concatenate([np.zeros(160 * 10),
                            speech_like(0.02, 200, 4000, seed=3),
                            np.zeros(160 * 60)])
    i3 = run(pause_stats, near3)
    check("single loud frame in far pause does not cut", not i3,
          f"(interrupts={len(i3)})")
    near4 = np.concatenate([np.zeros(160 * 10),
                            speech_like(1.0, 215, 2500, seed=4),
                            np.zeros(160 * 40)])
    i4 = run(pause_stats, near4)
    check("sustained speech in far pause interrupts", bool(i4),
          f"(interrupts={len(i4)})")
    print(f"\n{'ALL PASS' if not FAILS else 'FAILURES: ' + str(FAILS)}")
    return 1 if FAILS else 0


if __name__ == "__main__":
    raise SystemExit(main())
