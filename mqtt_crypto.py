#!/usr/bin/env python3
"""End-to-end encryption + authentication for relay MQTT payloads.

Audit A1: broker.emqx.io is public with no auth — anyone can subscribe
`<namespace>/#` and read every transcript/reply, or publish fakes.
Session ids being unguessable does not help against a wildcard
subscription. Fix: every JSON payload on the up / down / down-chunk
topics is wrapped in an authenticated-encryption envelope:

    {"enc": 1, "nonce": b64(16B), "ct": b64, "mac": b64(32B)}

Cipher: SHA256-CTR keystream (block i = SHA256(enc_key||nonce||i)),
encrypt-then-MAC with HMAC-SHA256 over nonce||ct. Subkeys derived
from the master key via HMAC labels. Tampered or wrong-key payloads
fail MAC verification and are dropped by receivers.

Key distribution (migration step 1): MQTT_KEY_HEX env FIRST on
both sides (Actions secret on the runner, agent env locally);
fallback is the legacy private-repo file relay/mqtt-key.txt
(runner fetches with PRIVATE_TOKEN; agent via the github helper,
cached locally 0600). Generate per owner: openssl rand -hex 32.
The key never travels over MQTT and never lands in a public repo.

Degraded mode: if no key can be loaded, payloads go plaintext and a
loud warning is logged -- treat that as a privacy incident, not
normal. Set MQTT_REQUIRE_KEY=1 to fail closed instead: wrap()
raises and plaintext payloads are rejected, so a missing key can
never silently degrade to plaintext on the public broker. When a
key IS loaded, receivers always reject plaintext payloads.
"""
import base64
import hashlib
import hmac
import json
import os
import struct
import subprocess
import sys
import time
from pathlib import Path
from envutil import env_bool, env_str

KEY_REPO_PATH = "relay/mqtt-key.txt"
_CACHE = Path(__file__).resolve().parent / ".mqtt-key-cache"
_key = None
_key_tried = False


def _subkey(master, label):
    return hmac.new(master, label, hashlib.sha256).digest()


def encrypt_payload(payload: dict, key: bytes) -> dict:
    """dict -> envelope dict (JSON-serialisable)."""
    plaintext = json.dumps(payload, ensure_ascii=False).encode()
    nonce = os.urandom(16)
    enc_key = _subkey(key, b"corry-relay-enc")
    mac_key = _subkey(key, b"corry-relay-mac")
    keystream = bytearray()
    counter = 0
    while len(keystream) < len(plaintext):
        keystream += hashlib.sha256(
            enc_key + nonce + struct.pack(">Q", counter)).digest()
        counter += 1
    ct = bytes(p ^ k for p, k in zip(plaintext, keystream))
    mac = hmac.new(mac_key, nonce + ct, hashlib.sha256).digest()
    return {"enc": 1,
            "nonce": base64.b64encode(nonce).decode(),
            "ct": base64.b64encode(ct).decode(),
            "mac": base64.b64encode(mac).decode()}


def decrypt_payload(envelope: dict, key: bytes):
    """Envelope dict -> payload dict, or None on any failure
    (bad shape, MAC mismatch = tamper/wrong key, bad JSON)."""
    try:
        if not isinstance(envelope, dict) or envelope.get("enc") != 1:
            return None
        nonce = base64.b64decode(envelope["nonce"], validate=True)
        ct = base64.b64decode(envelope["ct"], validate=True)
        mac = base64.b64decode(envelope["mac"], validate=True)
        if len(nonce) != 16 or len(mac) != 32 or len(ct) > 4_000_000:
            return None
        mac_key = _subkey(key, b"corry-relay-mac")
        expected = hmac.new(mac_key, nonce + ct, hashlib.sha256).digest()
        if not hmac.compare_digest(mac, expected):
            return None
        enc_key = _subkey(key, b"corry-relay-enc")
        keystream = bytearray()
        counter = 0
        while len(keystream) < len(ct):
            keystream += hashlib.sha256(
                enc_key + nonce + struct.pack(">Q", counter)).digest()
            counter += 1
        plaintext = bytes(c ^ k for c, k in zip(ct, keystream))
        payload = json.loads(plaintext.decode())
        return payload if isinstance(payload, dict) else None
    except Exception:  # noqa: BLE001 - any failure = drop payload
        return None


def is_envelope(data) -> bool:
    return isinstance(data, dict) and data.get("enc") == 1


def parse_key_hex(text):
    """Hex string (maybe with whitespace/newline) -> 32 bytes or None."""
    if not text:
        return None
    cleaned = "".join(text.split())
    try:
        key = bytes.fromhex(cleaned)
    except ValueError:
        return None
    return key if len(key) == 32 else None


def set_key(key):
    global _key, _key_tried
    _key = key
    _key_tried = True


def get_key():
    return _key


def load_key_agent(force=False):
    """Agent side: env MQTT_KEY_HEX, else local cache, else fetch from
    the private repo via the github_calls helper. Returns key or None.
    Result is memoised per process; failures are NOT memoised as
    success, but are memoised for the process to avoid stalling every
    send on a dead fetch (watchers are short-lived per turn)."""
    global _key, _key_tried
    if _key is not None:
        return _key
    if _key_tried and not force:
        return None
    _key_tried = True
    key = parse_key_hex(os.environ.get("MQTT_KEY_HEX", ""))
    if key:
        _key = key
        return key
    try:
        if _CACHE.exists() and time.time() - _CACHE.stat().st_mtime < 86400:
            key = parse_key_hex(_CACHE.read_text())
            if key:
                _key = key
                return key
    except OSError:
        pass
    helper = Path(env_str(
        "GITHUB_CALLS_HELPER",
        str(Path.home() / "workspace/custom-connectors/"
            "custom.github-actions-calls/bin/github_calls.py")))
    if helper.exists():
        try:
            out = subprocess.run(
                [sys.executable, str(helper), "get-file", KEY_REPO_PATH],
                capture_output=True, text=True, timeout=30).stdout
            data = json.loads(out)
            if data.get("status") == 200:
                key = parse_key_hex(data.get("text", ""))
        except Exception:  # noqa: BLE001
            key = None
    if key:
        _key = key
        try:
            _CACHE.write_text(key.hex())
            os.chmod(_CACHE, 0o600)
        except OSError:
            pass
        return key
    print("WARNING: MQTT encryption key unavailable; payloads will "
          "be PLAINTEXT on the public broker (audit A1 degraded mode)",
          file=sys.stderr, flush=True)
    return None


class KeyRequiredError(RuntimeError):
    pass


def require_key():
    return env_bool("MQTT_REQUIRE_KEY", False)


def wrap(payload: dict, key=None) -> dict:
    """Encrypt if a key is available, else return payload unchanged
    (degraded mode) -- or raise KeyRequiredError when
    MQTT_REQUIRE_KEY=1 (fail closed, no plaintext on the broker)."""
    key = key if key is not None else _key
    if key:
        return encrypt_payload(payload, key)
    if require_key():
        raise KeyRequiredError(
            "MQTT_KEY_HEX unavailable and MQTT_REQUIRE_KEY=1")
    return payload


def unwrap(data, key=None, require_enc=None):
    """Receiver side. Returns payload dict or None (drop).

    - Envelope + key: decrypt (None on tamper).
    - Envelope, no key: None (cannot read it; GitHub fallback covers).
    - Plaintext + key loaded: None when require_enc (default True
      when a key is loaded) — fake plaintext must not be acted on.
    - Plaintext, no key: accepted (degraded mode, both sides keyless).
    """
    key = key if key is not None else _key
    if is_envelope(data):
        if not key:
            return None
        return decrypt_payload(data, key)
    if not isinstance(data, dict):
        return None
    if key and (require_enc is None or require_enc):
        return None
    if require_key():
        return None
    return data
