#!/usr/bin/env python3
"""Minimal MQTT-over-WebSocket client (stdlib only) for relay-call push.

Why: ntfy.sh is blocked by the Muse VM egress proxy, and GitHub-commit
polling adds seconds per turn. broker.emqx.io (public EMQX broker) is
reachable over HTTPS/WSS from both the GitHub runner and the Muse VM,
so transcripts and reply audio can be pushed instantly:

  <namespace>/<session>/up    runner -> agent  transcript JSON
  <namespace>/<session>/down  agent  -> runner reply JSON (WAV base64)
Namespace: MQTT_NAMESPACE env (per-owner, ideally unguessable;
default "muse-calls"). Runner and agent MUST share it.

Topics derive from the session id: use a hard-to-guess session id
(e.g. out-x7k2p9). The broker is public and unauthenticated, so every
payload is end-to-end encrypted + HMAC-authenticated (mqtt_crypto.py,
audit A1); a wildcard subscriber sees only ciphertext. GitHub files
(private repo) remain the fallback.

Transcripts/replies are published QoS1, NOT retained: retained
messages do not reach late subscribers on this broker (proven
2026-12-27, SPEED.md) and retaining plaintext/ciphertext on a public
broker only widens exposure. Persistent-session QoS1 queueing
(clean_session=False + stable client id) is the real gap cover.

Implements just enough WebSocket (RFC 6455 client) + MQTT 3.1.1
(CONNECT/SUBSCRIBE/PUBLISH QoS0/1/PING) for pub/sub of JSON payloads.
Honours https_proxy (HTTP CONNECT tunnel) when set, e.g. on the Muse VM.

BUG HISTORY (2026-12-27 live failure): the socket had a 15s timeout
and _read_loop treated socket.timeout as fatal, so any subscription
idle >15s silently died and replies published after that were lost
(runner connected 17:31:51, reader dead ~17:32:06, reply 17:32:15
never arrived). The socket is now blocking after handshake; liveness
is via MQTT PINGREQ every 25s (keepalive 60s), and callers reconnect
+ resubscribe when `connected` clears (retained messages cover gaps).
"""
import base64
import inspect
import json
import os
import socket
import ssl
import struct
import sys
import threading
import time
import urllib.parse
import uuid
from envutil import env_str

BROKER = env_str("MQTT_BROKER", "broker.emqx.io")
PORT = 8084
PATH = "/mqtt"
NAMESPACE = (os.environ.get("MQTT_NAMESPACE", "").strip()
             or "muse-calls").strip("/")


def topic(session, direction):
    return f"{NAMESPACE}/{session}/{direction}"


def control_topic(name):
    """Per-fork listener control topic (e.g. 'current', 'chain')."""
    return f"{NAMESPACE}/listener/{name}"


def query_control(discover_name, query_type, key, timeout=2.0,
                  retained_name=None, mqtt=None):
    """Live encrypted request/reply discovery over MQTT.

    Public EMQX (broker.emqx.io) drops retained messages for late
    subscribers (proven live 2026-12-28). Publishing an encrypted
    query on <ns>/listener/<discover_name> gets a live reply from
    the active listener in ~1 RTT (~275ms) AND still listens for
    retained <ns>/listener/<retained_name> on brokers that keep it.
    Returns decrypted dict or None.
    """
    import mqtt_crypto
    if not key:
        return None
    nonce = uuid.uuid4().hex[:12]
    reply_topic = f"{NAMESPACE}/reply-{uuid.uuid4().hex[:10]}"
    ev = threading.Event()
    result = []
    owns_mqtt = mqtt is None

    def _accept(payload, expected_nonce=None):
        if not payload or ev.is_set():
            return
        try:
            data = mqtt_crypto.unwrap(json.loads(payload.decode()), key=key)
        except Exception:  # noqa: BLE001
            return
        if not isinstance(data, dict):
            return
        if expected_nonce is not None and data.get("nonce") != expected_nonce:
            return
        result.append(data)
        ev.set()

    try:
        if owns_mqtt:
            mqtt = MqttRelay(client_id=unique_client_id("muse-disc"),
                             clean_session=True).connect()
        mqtt.subscribe(reply_topic, lambda p, r=False: _accept(p, nonce), qos=1)
        if retained_name:
            mqtt.subscribe(control_topic(retained_name),
                           lambda p, r=False: _accept(p, None), qos=1)
        wire = mqtt_crypto.wrap({
            "type": query_type,
            "reply_topic": reply_topic,
            "nonce": nonce,
            "sent_ts": time.time(),
        }, key=key)
        mqtt.publish_json(control_topic(discover_name), wire,
                          retain=False, qos=1, wait_ack=True)
        ev.wait(timeout=timeout)
        return result[0] if result else None
    except Exception:  # noqa: BLE001 - caller falls back
        return None
    finally:
        if owns_mqtt and mqtt is not None:
            mqtt.close()


def fetch_retained(topic_name, timeout=2.0, client_id_prefix="muse-peek"):
    """Return retained payload bytes for `topic_name` or None."""
    got = []
    ev = threading.Event()
    mqtt = None
    try:
        mqtt = MqttRelay(client_id=unique_client_id(client_id_prefix),
                         clean_session=True).connect()
        def _cb(payload, retained=False):
            if payload and not ev.is_set():
                got.append(payload)
                ev.set()
        mqtt.subscribe(topic_name, _cb, qos=1)
        ev.wait(timeout=timeout)
        return got[0] if got else None
    except Exception:  # noqa: BLE001 - caller falls back
        return None
    finally:
        if mqtt is not None:
            mqtt.close()


def probe_rtt(runs=5, timeout=5.0):
    """Measure same-clock broker round-trip RTT (ms) to separate
    network transit from agent-vs-runner clock skew."""
    probe_topic = f"{NAMESPACE}/probe-{uuid.uuid4().hex[:10]}"
    mqtt = MqttRelay(client_id=unique_client_id("muse-rtt"),
                     clean_session=True).connect()
    try:
        ev = threading.Event()
        rx = []
        mqtt.subscribe(probe_topic, lambda p, r=False: (
            rx.append(time.perf_counter()), ev.set()), qos=0)
        time.sleep(0.5)
        rtts_ms = []
        for _ in range(runs):
            ev.clear()
            rx.clear()
            t0 = time.perf_counter()
            mqtt.publish_json(probe_topic, {"t": t0}, retain=False, qos=0)
            if ev.wait(timeout=timeout) and rx:
                rtts_ms.append(round((rx[0] - t0) * 1000, 1))
            time.sleep(0.15)
        return rtts_ms
    finally:
        mqtt.close()


def unique_client_id(prefix, session=""):
    """Per-PROCESS unique MQTT client id.

    Two connections with the same client id kick each other off the
    broker in a WS-close reconnect loop (live 2026-12-28 out-xb47m7:
    turn-2 + turn-3 watchers both used agent-<session>).
    Generate ONCE per process/watcher instance and reuse it across
    that instance's reconnects (persistent-session QoS1 queueing
    still works within the instance); never share across instances.
    """
    base = f"{prefix}-{session}" if session else prefix
    return f"{base}-{os.getpid()}-{uuid.uuid4().hex[:8]}"


def _encode_length(n):
    out = b""
    while True:
        digit = n % 128
        n //= 128
        if n:
            digit |= 0x80
        out += bytes([digit])
        if not n:
            return out


def _mqtt_packet(header_byte, body):
    return bytes([header_byte]) + _encode_length(len(body)) + body


def _mqtt_string(text):
    data = text.encode()
    return struct.pack(">H", len(data)) + data


class MqttRelay:
    """One connection; publish() and/or subscribe with a callback.

    Callback is fn(payload_bytes) or fn(payload_bytes, retained_bool).
    """

    def __init__(self, client_id=None, timeout=15, clean_session=True):
        self.clean_session = clean_session
        self.client_id = client_id or f"muse-calls-{uuid.uuid4().hex[:12]}"
        self.timeout = timeout
        self.sock = None
        self._ws_buffer = b""
        self._mqtt_buffer = b""
        self._send_lock = threading.Lock()
        self._callbacks = {}   # topic -> fn(payload_bytes[, retained])
        self._reader = None
        self.connected = threading.Event()
        self._closed = False
        self._packet_id = 0
        self._ack_waiters = {}  # packet_id -> Event
        self._id_lock = threading.Lock()  # packet ids + ack waiters
        self._callback_arity = {}

    # -- transport -------------------------------------------------------
    def _open_socket(self):
        proxy = os.environ.get("https_proxy") or os.environ.get("HTTPS_PROXY")
        if proxy:
            parsed = urllib.parse.urlparse(proxy)
            raw = socket.create_connection(
                (parsed.hostname, parsed.port or 3128), timeout=self.timeout)
            request = (f"CONNECT {BROKER}:{PORT} HTTP/1.1\r\n"
                       f"Host: {BROKER}:{PORT}\r\n"
                       "Proxy-Connection: Keep-Alive\r\n"
                       "User-Agent: MuseCallsRelay/1.0\r\n\r\n")
            raw.sendall(request.encode())
            response = b""
            while b"\r\n\r\n" not in response:
                chunk = raw.recv(4096)
                if not chunk:
                    raise OSError("proxy closed during CONNECT")
                response += chunk
            status = response.split(b"\r\n", 1)[0]
            if b" 200 " not in status:
                raise OSError(f"proxy CONNECT failed: {status!r}")
        else:
            raw = socket.create_connection((BROKER, PORT),
                                           timeout=self.timeout)
        # Realtime chunks/transcripts: Nagle + delayed ACK can
        # hold a small publish for hundreds of ms (live
        # out-gkd8tm/out-k1cylc chunk-0 publish->runner was a
        # consistent ~0.93-0.99s). NODELAY is safe here: every
        # send is a complete MQTT packet, never a byte stream
        # that benefits from coalescing.
        try:
            raw.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        except OSError:
            pass
        ctx = ssl.create_default_context()
        self.sock = ctx.wrap_socket(raw, server_hostname=BROKER)
        self.sock.settimeout(self.timeout)

    def _ws_handshake(self):
        key = base64.b64encode(os.urandom(16)).decode()
        request = (
            f"GET {PATH} HTTP/1.1\r\n"
            f"Host: {BROKER}:{PORT}\r\n"
            "Upgrade: websocket\r\n"
            "Connection: Upgrade\r\n"
            f"Sec-WebSocket-Key: {key}\r\n"
            "Sec-WebSocket-Version: 13\r\n"
            "Sec-WebSocket-Protocol: mqtt\r\n\r\n")
        self.sock.sendall(request.encode())
        response = b""
        while b"\r\n\r\n" not in response:
            chunk = self.sock.recv(4096)
            if not chunk:
                raise OSError("broker closed during WS handshake")
            response += chunk
        head, _, rest = response.partition(b"\r\n\r\n")
        if b" 101 " not in head.split(b"\r\n", 1)[0]:
            raise OSError(f"WS handshake failed: {head[:120]!r}")
        self._ws_buffer = rest

    def _ws_send(self, payload: bytes, opcode=0x2):
        mask = os.urandom(4)
        length = len(payload)
        if length < 126:
            header = struct.pack("BB", 0x80 | opcode, 0x80 | length)
        elif length < 65536:
            header = struct.pack(">BBH", 0x80 | opcode, 0x80 | 126, length)
        else:
            header = struct.pack(">BBQ", 0x80 | opcode, 0x80 | 127, length)
        # Fast masking via big-int XOR (payloads can be ~100KB of WAV).
        reps = (length + 3) // 4
        masked = (int.from_bytes(payload, "big") ^
                  int.from_bytes(mask * reps, "big") >> (8 * (reps * 4 - length))
                  ).to_bytes(length, "big") if length else b""
        with self._send_lock:
            self.sock.sendall(header + mask + masked)

    def _ws_recv_exact(self, n):
        while len(self._ws_buffer) < n:
            chunk = self.sock.recv(65536)
            if not chunk:
                raise OSError("broker closed connection")
            self._ws_buffer += chunk
        out, self._ws_buffer = self._ws_buffer[:n], self._ws_buffer[n:]
        return out

    def _ws_recv_frame(self):
        """Return (opcode, payload) for one complete WS message."""
        payload = b""
        while True:
            first, second = self._ws_recv_exact(2)
            fin = first & 0x80
            opcode = first & 0x0F
            length = second & 0x7F
            if length == 126:
                length = struct.unpack(">H", self._ws_recv_exact(2))[0]
            elif length == 127:
                length = struct.unpack(">Q", self._ws_recv_exact(8))[0]
            if length > 4_000_000:  # cap: reply WAVs are ~100KB
                raise OSError(f"WS frame too large: {length}")
            if second & 0x80:  # masked (servers shouldn't, but handle)
                mask = self._ws_recv_exact(4)
                data = bytes(b ^ mask[i % 4] for i, b in
                             enumerate(self._ws_recv_exact(length)))
            else:
                data = self._ws_recv_exact(length)
            if opcode == 0x9:      # ping -> pong
                self._ws_send(data, opcode=0xA)
                continue
            if opcode == 0x8:      # close
                raise OSError("broker sent WS close")
            if opcode == 0xA:      # pong
                continue
            payload += data
            if fin:
                return opcode, payload

    # -- MQTT ------------------------------------------------------------
    def connect(self, attempts=3):
        last = None
        for _ in range(attempts):
            try:
                return self._connect_once()
            except (OSError, ssl.SSLError) as exc:
                last = exc
                # Reset per attempt: a half-open socket / stale
                # buffers from a failed attempt must not poison
                # the retry (audit B11).
                try:
                    if self.sock is not None:
                        self.sock.close()
                except OSError:
                    pass
                self.sock = None
                self._ws_buffer = b""
                self._mqtt_buffer = b""
                self.connected.clear()
                time.sleep(1)
        raise last

    def _connect_once(self):
        self._open_socket()
        self._ws_handshake()
        variable = (_mqtt_string("MQTT") + bytes([4, 0x02 if self.clean_session else 0x00]) +
                    struct.pack(">H", 60))  # clean session, keepalive 60s
        payload = _mqtt_string(self.client_id)
        self._ws_send(_mqtt_packet(0x10, variable + payload))
        # Wait for CONNACK (0x20), buffering anything else.
        deadline = time.time() + self.timeout
        while time.time() < deadline:
            _, data = self._ws_recv_frame()
            self._mqtt_buffer += data
            packets, self._mqtt_buffer = self._split_packets(self._mqtt_buffer)
            for header, body in packets:
                if header >> 4 == 2:  # CONNACK
                    if len(body) >= 2 and body[1] != 0:
                        raise OSError(f"MQTT CONNACK refused rc={body[1]}")
                    # Blocking socket from here: an idle subscription
                    # must NEVER die on a recv timeout (the 2026-12-27
                    # live bug). Liveness = PINGREQ thread below.
                    self.sock.settimeout(None)
                    self._closed = False
                    self.connected.set()
                    self._reader = threading.Thread(
                        target=self._read_loop, daemon=True)
                    self._reader.start()
                    threading.Thread(target=self._keepalive,
                                     daemon=True).start()
                    return self
        raise OSError("MQTT CONNACK timeout")

    @staticmethod
    def _split_packets(buffer):
        packets = []
        while buffer:
            if len(buffer) < 2:
                break
            # remaining-length varint: spec max 4 bytes, cap payload
            # at 4MB; malformed/huge claims drop the buffer instead
            # of buffering unboundedly awaiting bytes (audit B11).
            multiplier, value, idx = 1, 0, 1
            while True:
                if idx >= len(buffer):
                    return packets, buffer
                if idx > 4:
                    return packets, b""
                digit = buffer[idx]
                idx += 1
                value += (digit & 0x7F) * multiplier
                multiplier *= 128
                if not digit & 0x80:
                    break
            if value > 4_000_000:
                return packets, b""
            if len(buffer) < idx + value:
                break
            packets.append((buffer[0], buffer[idx:idx + value]))
            buffer = buffer[idx + value:]
        return packets, buffer

    def _next_packet_id(self):
        with self._id_lock:
            self._packet_id = (self._packet_id % 65535) + 1
            return self._packet_id

    def _read_loop(self):
        try:
            while not self._closed:
                _, data = self._ws_recv_frame()
                self._mqtt_buffer += data
                packets, self._mqtt_buffer = self._split_packets(
                    self._mqtt_buffer)
                for header, body in packets:
                    ptype = header >> 4
                    if ptype == 3 and len(body) >= 2:  # PUBLISH
                        qos = (header >> 1) & 0x03
                        retained = bool(header & 0x01)
                        tlen = struct.unpack(">H", body[:2])[0]
                        if 2 + tlen > len(body) or tlen > 512:
                            raise ValueError("malformed PUBLISH topic length")
                        name = body[2:2 + tlen].decode("utf-8", "replace")
                        offset = 2 + tlen
                        if qos > 0:  # packet identifier follows topic
                            if offset + 2 > len(body):
                                raise ValueError("truncated PUBLISH packet id")
                            pid = struct.unpack(
                                ">H", body[offset:offset + 2])[0]
                            offset += 2
                            if qos == 1:  # PUBACK
                                self._ws_send(_mqtt_packet(
                                    0x40, struct.pack(">H", pid)))
                        payload = body[offset:]
                        callback = self._callbacks.get(name)
                        if callback:
                            try:
                                arity = self._callback_arity.get(name)
                                if arity is None:
                                    arity = len(inspect.signature(
                                        callback).parameters)
                                    self._callback_arity[name] = arity
                                if arity >= 2:
                                    callback(payload, retained)
                                else:
                                    callback(payload)
                            except Exception as exc:  # noqa: BLE001
                                print(f"MQTT callback error: {exc}",
                                      file=sys.stderr)
                    elif ptype == 4 and len(body) >= 2:  # PUBACK
                        pid = struct.unpack(">H", body[:2])[0]
                        waiter = self._ack_waiters.pop(pid, None)
                        if waiter:
                            waiter.set()
                    # SUBACK (9) / PINGRESP (13): nothing to do.
        except Exception as exc:  # noqa: BLE001 - log + clear connected
            if not self._closed:
                print(f"MQTT read loop ended: {type(exc).__name__}: {exc}",
                      file=sys.stderr)
            if not isinstance(exc, (OSError, ssl.SSLError)):
                raise
        finally:
            self.connected.clear()
            for waiter in self._ack_waiters.values():
                waiter.set()
            self._ack_waiters.clear()

    def _keepalive(self):
        while self.connected.is_set() and not self._closed:
            time.sleep(25)
            if not self.connected.is_set() or self._closed:
                return
            try:
                self._ws_send(_mqtt_packet(0xC0, b""))  # PINGREQ
            except OSError:
                self.connected.clear()
                return

    def subscribe(self, name, callback, qos=1):
        self._callbacks[name] = callback
        pid = self._next_packet_id()
        body = struct.pack(">H", pid) + _mqtt_string(name) + bytes([qos])
        self._ws_send(_mqtt_packet(0x82, body))

    def publish(self, name, payload: bytes, retain=False, qos=1,
                wait_ack=False, ack_timeout=5.0):
        """Publish; QoS1 by default. Returns True if broker PUBACKed
        (only meaningful with wait_ack=True)."""
        header = 0x30 | (qos << 1) | (0x01 if retain else 0x00)
        body = _mqtt_string(name)
        waiter = None
        pid = None
        if qos > 0:
            pid = self._next_packet_id()
            body += struct.pack(">H", pid)
            if wait_ack:
                waiter = threading.Event()
                with self._id_lock:
                    self._ack_waiters[pid] = waiter
        body += payload
        self._ws_send(_mqtt_packet(header, body))
        if waiter is not None:
            acked = waiter.wait(ack_timeout)
            with self._id_lock:
                self._ack_waiters.pop(pid, None)
            return acked
        return True

    def publish_json(self, name, payload: dict, retain=False, qos=1,
                     wait_ack=False):
        return self.publish(
            name, json.dumps(payload, ensure_ascii=False).encode(),
            retain=retain, qos=qos, wait_ack=wait_ack)

    def clear_retained(self, name):
        """Delete the retained message on a topic (empty retained)."""
        try:
            self.publish(name, b"", retain=True, qos=1)
        except OSError:
            pass

    def close(self):
        self._closed = True
        self.connected.clear()
        try:
            self._ws_send(_mqtt_packet(0xE0, b""))  # DISCONNECT
        except (OSError, AttributeError):
            pass
        try:
            # shutdown() unblocks the reader thread's recv().
            self.sock.shutdown(socket.SHUT_RDWR)
        except (OSError, AttributeError):
            pass
        try:
            self.sock.close()
        except (OSError, AttributeError):
            pass


if __name__ == "__main__":
    if "--probe-rtt" in sys.argv:
        rtts = probe_rtt()
        if not rtts:
            print("RTT probe: no replies", file=sys.stderr)
            sys.exit(1)
        print(json.dumps({
            "broker": BROKER,
            "rtts_ms": rtts,
            "median_ms": sorted(rtts)[len(rtts) // 2],
            "estimated_one_way_ms": round(
                sorted(rtts)[len(rtts) // 2] / 2.0, 1)}))
