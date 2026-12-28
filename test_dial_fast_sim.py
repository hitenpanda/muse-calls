#!/usr/bin/env python3
"""Warm-dial (ring-gap) sim tests. No SIP call is placed.

Run: python3 test_dial_fast_sim.py [--mqtt]
Default: offline unit sim (RelayBus dial queue validation /
expiry / dedupe, ack publish, dial_fast request + ack waiter,
listen-poll latency). --mqtt adds a real-broker round trip:
dial_fast.try_warm -> fake listener RelayBus -> dial_ack,
random sessions, no phone involved.
"""
import json
import os
import sys
import threading
import time
import uuid
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
os.environ.setdefault("GITHUB_TOKEN", "sim")
import mqtt_crypto  # noqa: E402
import relay  # noqa: E402
import dial_fast  # noqa: E402

KEY = bytes(range(32))
FAILURES = []


def check(name, condition, detail=""):
    print(f"{'PASS' if condition else 'FAIL'}: {name} {detail}")
    if not condition:
        FAILURES.append(name)


def wire(payload, key=KEY):
    return json.dumps(mqtt_crypto.wrap(payload, key=key)).encode()


def req(**over):
    base = dial_fast.build_request(
        "out-sim123", "", 900, 8.0, request_id="dial-sim-1")
    base.update(over)
    return base


def main():
    bus = relay.RelayBus("in-simlistener", key=KEY)

    # Valid request queues; duplicate copy deduped.
    bus._on_reply(wire(req()))
    bus._on_reply(wire(req()))
    check("valid dial_request queued once",
          len(bus.dial_requests) == 1, f"queue={len(bus.dial_requests)}")
    check("dial_event set", bus.dial_event.is_set())

    # Plaintext (no key) dropped: stranger cannot dial.
    bus._on_reply(json.dumps(req(request_id="dial-plain")).encode())
    check("plaintext dial_request dropped",
          len(bus.dial_requests) == 1)

    # Wrong key dropped.
    bus._on_reply(wire(req(request_id="dial-wrongkey"),
                       key=bytes([9] * 32)))
    check("wrong-key dial_request dropped",
          len(bus.dial_requests) == 1)

    # Expired request dropped at receipt (fallback already fired).
    now = time.time()
    bus._on_reply(wire(req(request_id="dial-expired",
                           sent_ts=now - 30, expires_ts=now - 18)))
    check("expired dial_request dropped",
          len(bus.dial_requests) == 1)

    # Bad greeting paths / session collision dropped.
    for rid, over in [
            ("dial-badgreet", {"greeting_url": "relay/../secret.wav"}),
            ("dial-badgreet2", {"greeting_url": "http://x/y.wav"}),
            ("dial-collide", {"session": "in-simlistener"}),
            ("dial-badsess", {"session": "x"})]:
        bus._on_reply(wire(req(request_id=rid, **over)))
    check("invalid dial_requests dropped",
          len(bus.dial_requests) == 1)

    # Custom greeting (private path + https) accepted, clamped max.
    bus._on_reply(wire(req(request_id="dial-greet",
                           session="out-brief1",
                           greeting_url="relay/out-brief1/greeting.wav",
                           max_seconds=99999)))
    check("custom-greeting request queued",
          len(bus.dial_requests) == 2
          and bus.dial_requests[1]["max_seconds"] == 2700)

    # take_dial_request: FIFO, then stale-queue drop.
    first = bus.take_dial_request()
    check("take FIFO", first and first["request_id"] == "dial-sim-1")
    with bus._lock:
        bus.dial_requests[0]["expires_ts"] = time.time() - 1
    check("stale queued request dropped on take",
          bus.take_dial_request() is None
          and not bus.dial_event.is_set())

    # Ack publish shape (capture _publish, no broker).
    sent = []
    bus._publish = lambda d, p, second_copy=True: sent.append((d, p))
    bus.publish_dial_ack(req(), "ringing")
    check("dial_ack published on up",
          sent and sent[0][0] == "up"
          and sent[0][1]["type"] == "dial_ack"
          and sent[0][1]["request_id"] == "dial-sim-1"
          and sent[0][1]["status"] == "ringing")

    # Normal replies still work (turn path untouched).
    bus._on_reply(wire({"turn": 1, "wav_b64": "UklGRg=="}))
    found, wav = bus.take_reply(1)
    check("reply path untouched", found and bool(wav))

    # dial_fast request expiry = ack deadline (no slack: slack = double-dial window).
    r = dial_fast.build_request("out-x1y2z3", "", 900, 8.0, now=1000.0)
    check("request expiry window", r["expires_ts"] - r["sent_ts"] == 8.0)

    # AckWaiter: encrypted ack accepted, plaintext/fake dropped,
    # outbound-session calling status also proves warm route.
    waiter = dial_fast.AckWaiter("dial-sim-1", "out-sim123", KEY)
    waiter.feed(json.dumps({"type": "dial_ack",
                            "request_id": "dial-sim-1",
                            "status": "ringing"}).encode())
    check("plaintext ack dropped", not waiter.acked.is_set())
    waiter.feed(wire({"type": "dial_ack", "request_id": "other",
                      "status": "ringing"}))
    check("wrong-request ack dropped", not waiter.acked.is_set())
    waiter.feed(wire({"type": "dial_ack", "request_id": "dial-sim-1",
                      "status": "ringing"}))
    check("encrypted ack accepted", waiter.acked.is_set())
    waiter2 = dial_fast.AckWaiter("dial-2", "out-sim123", KEY)
    waiter2.feed(wire({"type": "status", "status": "calling"}))
    check("calling status accepted as ack", waiter2.acked.is_set())

    # Stale listener announcement -> no warm attempt.
    dial_fast.gh_get = lambda path: (
        f"in-old\n{int(time.time()) - 3600}")
    sess, _ = dial_fast.current_listener()
    check("stale listener skipped", sess is None)
    dial_fast.gh_get = lambda path: f"in-fresh\n{int(time.time())}"
    sess, _ = dial_fast.current_listener()
    check("fresh listener used", sess == "in-fresh")

    # Listen-poll latency sim: 0.25s poll loop like relay.py.
    bus2 = relay.RelayBus("in-pollsim", key=KEY)
    taken = {}

    def poll():
        while True:
            got = bus2.take_dial_request()
            if got:
                taken["at"] = time.time()
                return
            time.sleep(0.25)

    t = threading.Thread(target=poll, daemon=True)
    t.start()
    time.sleep(0.1)
    sent_at = time.time()
    bus2._on_reply(wire(req(request_id="dial-poll")))
    t.join(timeout=2)
    latency = taken.get("at", 99) - sent_at
    check("poll picks up dial_request <0.35s", latency < 0.35,
          f"latency={latency:.3f}s")

    if "--mqtt" in sys.argv:
        # Real broker round trip, random sessions, NO SIP:
        # fake listener bus acks as soon as a request queues
        # (relay.py listen loop does this via do_outbound).
        suffix = uuid.uuid4().hex[:8]
        listener_session = f"in-sim{suffix}"
        out_session = f"out-sim{suffix}"
        real_key = mqtt_crypto.load_key_agent()
        check("mqtt key available", bool(real_key))
        if real_key:
            fake = relay.RelayBus(listener_session, key=real_key)
            fake.start()
            stop = threading.Event()

            def fake_listen():
                while not stop.is_set():
                    got = fake.take_dial_request()
                    if got:
                        fake.publish_dial_ack(got, "ringing")
                        return
                    time.sleep(0.25)

            threading.Thread(target=fake_listen, daemon=True).start()
            time.sleep(1.5)  # let fake subscribe
            started = time.time()
            ok, detail = dial_fast.try_warm(
                out_session, "", 900, 8.0,
                listener_session=listener_session)
            elapsed = time.time() - started
            check("mqtt warm dial ack round trip", ok,
                  f"detail={detail} elapsed={elapsed:.2f}s")
            check("mqtt ack fast (<4s incl connect)", elapsed < 4.0,
                  f"elapsed={elapsed:.2f}s")
            stop.set()
            fake.close()

    print(f"\n{'ALL PASS' if not FAILURES else 'FAILURES: ' + str(FAILURES)}")
    return 1 if FAILURES else 0


if __name__ == "__main__":
    sys.exit(main())
