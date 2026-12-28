#!/usr/bin/env python3
"""Offline tests for sip_client.py (no network, no accounts)."""
import hashlib
import struct
import sys

sys.path.insert(0, "/home/hatch/workspace/linphone-calling")
from sip_client import (SipMessage, digest_response, g711_to_pcm16,
                        parse_digest_challenge, parse_sdp, pcm16_to_g711)

failures = []


def check(name, condition):
    print(("PASS" if condition else "FAIL"), name)
    if not condition:
        failures.append(name)


# G.711 round-trip stays close to the original
pcm = b"".join(struct.pack("<h", int(12000 * ((i % 40) / 40 - 0.5) * 2))
               for i in range(800))
for codec in ("PCMU", "PCMA"):
    back = g711_to_pcm16(pcm16_to_g711(pcm, codec), codec)
    orig = struct.unpack("<800h", pcm)
    decoded = struct.unpack("<800h", back)
    max_err = max(abs(a - b) for a, b in zip(orig, decoded))
    check(f"{codec} round-trip max error {max_err} < 600", max_err < 600)
check("mu-law silence encodes to 0xFF",
      pcm16_to_g711(struct.pack("<h", 0), "PCMU") == b"\xff")

# Digest auth matches RFC 2617 example
challenge = parse_digest_challenge(
    'Digest realm="testrealm@host.com", qop="auth", '
    'nonce="dcd98b7102dd2f0e8b11d0f600bfb0c093", '
    'opaque="5ccc069c403ebaf9f0171e9517f40e41"')
auth = digest_response("Mufasa", "Circle Of Life", "GET", "/dir/index.html",
                       challenge, cnonce="0a4f113b")
check("RFC2617 digest response",
      'response="6629fae49393a05397450978507c4ef1"' in auth)

# SIP response parsing
msg = SipMessage(
    b"SIP/2.0 200 OK\r\nTo: <sip:h@sip.linphone.org>;tag=abc123\r\n"
    b"Content-Length: 4\r\n\r\nbody")
check("status parsed", msg.status == 200 and msg.reason == "OK")
check("to header parsed", "tag=abc123" in msg.header("to"))
check("body parsed", msg.body == "body")

# SDP answer parsing
ip, port, payloads = parse_sdp(
    "v=0\r\nc=IN IP4 203.0.113.7\r\nm=audio 40000 RTP/AVP 0 101\r\n")
check("sdp parsed", (ip, port, payloads) == ("203.0.113.7", 40000, [0, 101]))

# --- Dialog routing (ACK/BYE/UPDATE) regression tests -------------------
# Bug: ACK for 200 went to the AOR with a fresh CSeq and no Route set ->
# 482 Loop Detected -> peer BYE at Timer H (32s after answer).
import time as _time
from sip_client import SipClient, record_route_set, uri_of
from converse import Call

cfg = {"username": "agent", "password": "x",
       "domain": "sip.linphone.org", "transport": "tls"}
client = SipClient(cfg)
client.local_ip, client.local_port = "10.0.0.5", 5061
sent = []
client.send = sent.append

ok200 = SipMessage((
    "SIP/2.0 200 OK\r\n"
    "Via: SIP/2.0/TLS 10.0.0.5:5061;branch=z9hG4bKabc;rport\r\n"
    "Record-Route: <sip:proxy1.example.net;lr>, "
    "<sip:proxy2.example.net;lr>\r\n"
    "Record-Route: <sip:sip.linphone.org;lr;transport=tls>\r\n"
    "From: \"Muse\" <sip:agent@sip.linphone.org>;tag=ourtag\r\n"
    "To: <sip:peer@sip.linphone.org>;tag=peertag\r\n"
    "Call-ID: testcall\r\nCSeq: 3610 INVITE\r\n"
    "Contact: <sip:peer@192.0.2.9:5060;transport=tls>;expires=3600\r\n"
    "Content-Length: 0\r\n\r\n").encode())
check("contact uri keeps transport param",
      uri_of(ok200.header("contact")) ==
      "sip:peer@192.0.2.9:5060;transport=tls")
routes = record_route_set(ok200)
check("record-route parsed in order", routes == [
    "<sip:proxy1.example.net;lr>", "<sip:proxy2.example.net;lr>",
    "<sip:sip.linphone.org;lr;transport=tls>"])

client.call_id, client.from_tag, client.cseq = "testcall", "ourtag", 3610
call = Call(client, "192.0.2.9", 40000, "PCMU")
call.set_dialog("sip:peer@sip.linphone.org", "peertag", "sdp",
                we_are_uac=True,
                remote_contact=uri_of(ok200.header("contact")),
                route_set=list(reversed(routes)),
                local_tag=client.from_tag)
call.dialog_request("ACK", cseq=3610)
ack = sent[-1]
check("ACK request-uri is Contact, not AOR",
      ack.startswith("ACK sip:peer@192.0.2.9:5060;transport=tls SIP/2.0"))
check("ACK cseq matches INVITE", "CSeq: 3610 ACK" in ack)
check("ACK does not advance dialog cseq", client.cseq == 3610)
check("ACK route set reversed", ack.index("Route: <sip:sip.linphone.org")
      < ack.index("Route: <sip:proxy2") < ack.index("Route: <sip:proxy1"))
check("ACK to/from tags", "To: <sip:peer@sip.linphone.org>;tag=peertag" in ack
      and ";tag=ourtag" in ack)

call.dialog_request("UPDATE")
check("UPDATE routed to Contact, cseq increments",
      sent[-1].startswith("UPDATE sip:peer@192.0.2.9")
      and "CSeq: 3611 UPDATE" in sent[-1]
      and "Route: <sip:sip.linphone.org" in sent[-1])
call.send_bye()
check("BYE routed to Contact, cseq increments",
      sent[-1].startswith("BYE sip:peer@192.0.2.9")
      and "CSeq: 3612 BYE" in sent[-1])

# Inbound dialog identity: From = our To-uri/tag, To = peer From-uri/tag
call2 = Call(client, "192.0.2.9", 40000, "PCMU")
call2.set_dialog("sip:peer@sip.linphone.org", "ourtotag", "sdp",
                 we_are_uac=False,
                 remote_contact="sip:peer@192.0.2.9:5060",
                 route_set=routes,  # UAS: as received, not reversed
                 local_uri="sip:agent@sip.linphone.org",
                 local_tag="ourtotag", remote_tag="peerfromtag")
call2.dialog_request("BYE")
bye = sent[-1]
check("inbound BYE from/to identities",
      "From: \"Muse\" <sip:agent@sip.linphone.org>;tag=ourtotag"
      in bye and "To: <sip:peer@sip.linphone.org>;tag=peerfromtag" in bye)
check("inbound BYE route set as received",
      bye.index("Route: <sip:proxy1") < bye.index("Route: <sip:proxy2"))

# Contact: dialog = routable AOR, REGISTER = local flow endpoint
check("dialog contact is AOR",
      client._contact() ==
      "<sip:agent@sip.linphone.org;transport=tls>")
check("register contact is local flow",
      client._register_contact() ==
      "<sip:agent@10.0.0.5:5061;transport=tls>")

# 200 retransmit until ACK
before = len(sent)
call2.start_200_retransmit("SIP/2.0 200 OK\r\nContent-Length: 0\r\n\r\n")
_time.sleep(1.7)
resends = len(sent) - before
check(f"200 retransmitted while awaiting ACK ({resends} resends)",
      resends >= 2)
call2.ack_received.set()
_time.sleep(1.2)
check("200 retransmit stops after ACK", len(sent) - before == resends)
call.rtp.close(); call2.rtp.close()

print("FAILURES:", failures if failures else "none")
sys.exit(1 if failures else 0)
