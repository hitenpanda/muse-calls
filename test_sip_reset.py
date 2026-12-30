#!/usr/bin/env python3
"""SIP connection-reset regression (2026-12-30 listener crashes).

Linphone reset idle TLS connections ~16 min into both listener
windows; recv() raised ConnectionResetError, which nobody caught,
crashing the run and mailing GitHub failure alerts. receive() must
surface any socket error as ConnectionClosed, which the listen
loop handles by reconnecting + re-registering in place.
"""
import socket
import sys

sys.path.insert(0, ".")
from sip_client import ConnectionClosed, SipClient


class ResetSock:
    def settimeout(self, _t):
        pass

    def recv(self, _n):
        raise ConnectionResetError(104, "Connection reset by peer")


class TimeoutSock:
    def settimeout(self, _t):
        pass

    def recv(self, _n):
        raise socket.timeout()


def _client(sock):
    c = SipClient.__new__(SipClient)
    c.sock = sock
    c.buffer = b""
    c.transport = "tls"
    return c


def main():
    try:
        _client(ResetSock()).receive(timeout=1)
        print("FAIL: reset did not raise")
        return 1
    except ConnectionClosed:
        print("PASS: ConnectionResetError -> ConnectionClosed")
    except ConnectionResetError:
        print("FAIL: raw ConnectionResetError escaped")
        return 1
    assert _client(TimeoutSock()).receive(timeout=1) is None
    print("PASS: timeout still returns None")
    print("ALL PASS")
    return 0


if __name__ == "__main__":
    sys.exit(main())
