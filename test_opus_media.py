#!/usr/bin/env python3
"""Tests for opus_media.py. Run: python3 -m unittest test_opus_media -v
Codec tests skip cleanly if libopus is absent; SDP/jitter logic tests
always run. Runner-side: same command in the workflow (see
INTEGRATION-OPUS.md); libopus0 must be present or codec tests skip --
check the skip count in CI output, a silent skip is not a pass.
"""
import math
import os
import random
import struct
import time
import unittest
import wave

import opus_media as om

HERE = os.path.dirname(os.path.abspath(__file__))


def speech_like(seconds=2.0, rate=48000):
    """Harmonic stack, f0 gliding 110->160Hz, harmonics to ~12kHz with
    1/k rolloff, syllabic AM. Energy above 4kHz is what G.711 destroys."""
    out = []
    n = int(seconds * rate)
    phase = 0.0
    for i in range(n):
        t = i / rate
        f0 = 110 + 50 * (t / seconds)
        phase += 2 * math.pi * f0 / rate
        env = 0.55 + 0.45 * math.sin(2 * math.pi * 3.5 * t)
        s = 0.0
        k = 1
        while f0 * k < 12000:
            s += math.sin(k * phase) / k
            k += 1
        out.append(int(9000 * env * s))
    return struct.pack(f"<{len(out)}h", *out)


def samples(pcm):
    return list(struct.unpack(f"<{len(pcm)//2}h", pcm[:len(pcm)//2*2]))


def best_corr_snr(ref, got, max_lag=2000):
    """Correlation + SNR at the best alignment lag (codec delay).
    Coarse search then 1-sample refinement: opus delay is ~312 samples
    and a 24-sample lag error destroys high-frequency correlation."""
    best = (-2.0, 0.0, 0)
    lags = list(range(-max_lag, max_lag, 24))
    for lag in lags:
        a = ref[max(0, -lag):]
        b = got[max(0, lag):max(0, lag) + len(a)]
        m = min(len(a), len(b))
        if m < 4800:
            break
        a, b = a[:m], b[:m]
        sa = sum(x * x for x in a)
        sb = sum(x * x for x in b)
        if not sa or not sb:
            continue
        corr = sum(x * y for x, y in zip(a, b)) / math.sqrt(sa * sb)
        if corr > best[0]:
            err = sum((x - y) ** 2 for x, y in zip(a, b))
            snr = 10 * math.log10(sa / err) if err else 99.0
            best = (corr, snr, lag)
    for lag in range(best[2] - 24, best[2] + 25):
        a = ref[max(0, -lag):]
        b = got[max(0, lag):max(0, lag) + len(a)]
        m = min(len(a), len(b))
        a, b = a[:m], b[:m]
        sa = sum(x * x for x in a); sb = sum(x * x for x in b)
        if not sa or not sb:
            continue
        corr = sum(x * y for x, y in zip(a, b)) / math.sqrt(sa * sb)
        if corr > best[0]:
            err = sum((x - y) ** 2 for x, y in zip(a, b))
            best = (corr, 10 * math.log10(sa / err) if err else 99.0, lag)
    return best


def spectral(ref_pcm, got_pcm, lag):
    """(log-spectral distance dB 0-12kHz, 4-12kHz energy ratio got/ref).
    Waveform SNR favours waveform coders (G.711) and punishes perceptual
    coders (Opus) whose phase differs; LSD + high-band energy are the
    honest clarity metrics. Needs numpy (present on VM and runner)."""
    import numpy as np
    ref = np.frombuffer(ref_pcm, dtype=np.int16).astype(np.float64)
    got = np.frombuffer(got_pcm, dtype=np.int16).astype(np.float64)
    if lag >= 0:
        got = got[lag:lag + len(ref)]
    else:
        ref = ref[-lag:]
        got = got[:len(ref)]
    n = min(len(ref), len(got)) // 1024 * 1024
    ref, got = ref[:n].reshape(-1, 1024), got[:n].reshape(-1, 1024)
    win = np.hanning(1024)
    R = np.abs(np.fft.rfft(ref * win, axis=1)) ** 2
    G = np.abs(np.fft.rfft(got * win, axis=1)) ** 2
    freqs = np.fft.rfftfreq(1024, 1 / 48000)
    band = freqs <= 12000
    hi = (freqs >= 4000) & (freqs <= 12000)
    active = R[:, band].sum(axis=1) > np.percentile(R[:, band].sum(axis=1), 50)
    lsd = float(np.sqrt(np.mean(
        (10 * np.log10(R[active][:, band] + 1e-6)
         - 10 * np.log10(G[active][:, band] + 1e-6)) ** 2)))
    hi_ratio = float(G[:, hi].sum() / max(R[:, hi].sum(), 1e-9))
    return lsd, hi_ratio


def frames(pcm):
    return [pcm[i:i + om.FRAME_BYTES]
            for i in range(0, len(pcm) - om.FRAME_BYTES + 1,
                           om.FRAME_BYTES)]


class TestSdp(unittest.TestCase):
    def test_offer_lines(self):
        sdp = om.build_sdp("corryforhiten", "203.0.113.7", 40000,
                           include_opus=True)
        self.assertIn("m=audio 40000 RTP/AVP 111 0 8 101", sdp)
        self.assertIn("a=rtpmap:111 opus/48000/2", sdp)
        self.assertIn("a=fmtp:111 minptime=10;useinbandfec=1;"
                      "maxaveragebitrate=48000", sdp)
        self.assertIn("a=rtpmap:101 telephone-event/8000", sdp)

    def test_offer_without_opus_degrades(self):
        sdp = om.build_sdp("u", "203.0.113.7", 40000, include_opus=False)
        self.assertIn("m=audio 40000 RTP/AVP 0 8 101", sdp)
        self.assertNotIn("opus", sdp)

    def test_parse_opus_offered_linphone_style(self):
        body = "\r\n".join([
            "v=0", "o=- 1 1 IN IP4 198.51.100.9", "s=-",
            "c=IN IP4 198.51.100.9", "t=0 0",
            "m=audio 7078 RTP/AVP 111 0 8 101",
            "a=rtpmap:111 opus/48000/2",
            "a=fmtp:111 useinbandfec=1",
            "a=rtpmap:0 PCMU/8000", "a=rtpmap:8 PCMA/8000",
            "a=rtpmap:101 telephone-event/8000", ""])
        parsed = om.parse_sdp_audio(body)
        self.assertEqual(parsed["ip"], "198.51.100.9")
        self.assertEqual(parsed["port"], 7078)
        self.assertEqual(om.choose_codec(parsed, opus_available=True),
                         ("opus", 111))
        self.assertEqual(om.choose_codec(parsed, opus_available=False),
                         ("PCMU", 0))

    def test_parse_g711_only_answer(self):
        body = ("v=0\r\nc=IN IP4 198.51.100.9\r\n"
                "m=audio 7078 RTP/AVP 8 101\r\n"
                "a=rtpmap:8 PCMA/8000\r\n"
                "a=rtpmap:101 telephone-event/8000\r\n")
        self.assertEqual(
            om.choose_codec(om.parse_sdp_audio(body), True), ("PCMA", 8))

    def test_parse_opus_different_pt(self):
        # Peer maps opus to PT 96: answer/send MUST use 96, not 111.
        body = ("v=0\r\nc=IN IP4 198.51.100.9\r\n"
                "m=audio 7078 RTP/AVP 96 0 101\r\n"
                "a=rtpmap:96 opus/48000/2\r\n"
                "a=fmtp:96 useinbandfec=1;stereo=1\r\n"
                "a=rtpmap:0 PCMU/8000\r\n")
        self.assertEqual(
            om.choose_codec(om.parse_sdp_audio(body), True), ("opus", 96))
        answer = om.build_sdp("u", "203.0.113.7", 40000,
                              chosen=("opus", 96))
        self.assertIn("m=audio 40000 RTP/AVP 96 101", answer)
        self.assertIn("a=rtpmap:96 opus/48000/2", answer)

    def test_parse_static_pts_no_rtpmap(self):
        body = "v=0\r\nc=IN IP4 198.51.100.9\r\nm=audio 7078 RTP/AVP 0 8\r\n"
        self.assertEqual(
            om.choose_codec(om.parse_sdp_audio(body), True), ("PCMU", 0))

    def test_parse_garbage(self):
        self.assertIsNone(om.parse_sdp_audio(""))
        self.assertIsNone(om.parse_sdp_audio("v=0\r\nm=video 9 RTP/AVP 96\r\n"))
        self.assertIsNone(om.choose_codec(None, True))


class FakeDecoder:
    def decode(self, pkt):
        return pkt.ljust(om.FRAME_BYTES, b"\x01")[:om.FRAME_BYTES]

    def decode_fec(self, pkt):
        return b"\x02" * om.FRAME_BYTES

    def plc(self):
        return b"\x03" * om.FRAME_BYTES


class TestJitterLogic(unittest.TestCase):
    def test_reorder_and_fec_and_plc(self):
        jb = om.JitterBuffer(FakeDecoder(), depth_frames=3)
        for seq in (10, 12, 11, 14, 16):     # 13,15 missing; 11 reordered
            jb.push(seq, bytes([seq]))
        jb.flush()
        out = []
        while True:
            f = jb.get_frame()
            if f is None:
                break
            out.append(f)
        self.assertEqual(len(out), 7)        # seq 10..16, no compression
        self.assertEqual(jb.stats["reordered"], 1)
        self.assertEqual(jb.stats["decoded"], 5)
        # 13 recovered via FEC from 14; 15 via FEC from 16
        self.assertEqual(jb.stats["fec_recovered"], 2)
        self.assertEqual(jb.stats["plc_frames"], 0)

    def test_plc_when_no_next_packet(self):
        jb = om.JitterBuffer(FakeDecoder(), depth_frames=2)
        jb.push(0, b"a")
        jb.push(3, b"d")                     # 1,2 missing; FEC only for 2
        jb.flush()
        out = [jb.get_frame() for _ in range(4)]
        self.assertTrue(all(len(f) == om.FRAME_BYTES for f in out))
        self.assertEqual(jb.stats["plc_frames"], 1)
        self.assertEqual(jb.stats["fec_recovered"], 1)

    def test_late_and_duplicate_dropped(self):
        jb = om.JitterBuffer(FakeDecoder(), depth_frames=1)
        jb.push(5, b"a")
        jb.push(5, b"a")
        self.assertIsNotNone(jb.get_frame())
        jb.push(5, b"a")                    # now late
        self.assertEqual(jb.stats["duplicates"], 1)
        self.assertEqual(jb.stats["late"], 1)

    def test_rtp_roundtrip_and_marker(self):
        pk = om.RtpPacketizer(payload_type=111, ssrc=42, seq=65535,
                              timestamp=1000)
        p1 = om.parse_rtp(pk.packetize(b"hello", marker=True))
        p2 = om.parse_rtp(pk.packetize(b"world"))
        self.assertEqual((p1["pt"], p1["seq"], p1["timestamp"],
                          p1["marker"], p1["payload"]),
                         (111, 65535, 1000, True, b"hello"))
        self.assertEqual((p2["seq"], p2["timestamp"], p2["marker"]),
                         (0, 1960, False))   # seq wrap, ts += 960


@unittest.skipUnless(om.OPUS_AVAILABLE,
                     f"libopus absent: {om.OPUS_UNAVAILABLE_REASON}")
class TestOpusCodec(unittest.TestCase):
    def roundtrip(self, pcm48, loss=0.0, reorder=False, seed=7):
        enc, dec = om.OpusEncoder(), om.OpusDecoder()
        pk = om.RtpPacketizer()
        packets = []
        for fr in frames(pcm48):
            packets.append(pk.packetize(enc.encode(fr)))
        rng = random.Random(seed)
        kept = [p for p in packets if rng.random() >= loss]
        dropped = len(packets) - len(kept)
        if reorder:  # shuffle within 4-packet (80ms) windows
            shuffled = []
            for i in range(0, len(kept), 4):
                window = kept[i:i + 4]
                rng.shuffle(window)
                shuffled += window
            kept = shuffled
        jb = om.JitterBuffer(dec, depth_frames=4)
        out = []
        # Interleave push/playout like the real recorder+tick threads;
        # pushing everything first would overflow the buffer cap.
        for p in kept:
            parsed = om.parse_rtp(p)
            jb.push(parsed["seq"], parsed["payload"])
            f = jb.get_frame()
            if f is not None:
                out.append(f)
        jb.flush()
        while True:
            f = jb.get_frame()
            if f is None:
                break
            out.append(f)
        return b"".join(out), jb.stats, dropped, len(packets)

    def test_roundtrip_snr_vs_g711(self):
        from sip_client import g711_to_pcm16, pcm16_to_g711
        pcm = speech_like(2.0)
        ref = samples(pcm)
        opus_out, stats, dropped, total = self.roundtrip(pcm)
        self.assertEqual(len(opus_out), total * om.FRAME_BYTES)
        o_corr, o_snr, o_lag = best_corr_snr(ref, samples(opus_out))
        # G.711 path: 48k -> 8k -> mu-law -> 8k PCM -> upsample 48k
        pcm8 = om.pcm48_to_8k(pcm)
        g711_back = om.pcm8k_to_48k(
            g711_to_pcm16(pcm16_to_g711(pcm8, "PCMU"), "PCMU"))
        g_corr, g_snr, g_lag = best_corr_snr(ref, samples(g711_back))
        o_lsd, o_hi = spectral(pcm, opus_out, o_lag)
        g_lsd, g_hi = spectral(pcm, g711_back, g_lag)
        print(f"\n[quality] opus48k corr={o_corr:.4f} snr={o_snr:.1f}dB "
              f"lag={o_lag} LSD={o_lsd:.2f}dB hi-band={o_hi:.2f} | "
              f"g711-8k corr={g_corr:.4f} snr={g_snr:.1f}dB lag={g_lag} "
              f"LSD={g_lsd:.2f}dB hi-band={g_hi:.3f} | stats={stats}")
        # Opus is a perceptual coder: waveform corr/SNR understates it.
        # The clarity win is spectral: lower LSD and the 4-12kHz band
        # (fricatives, presence) survives instead of being cut at 4kHz.
        self.assertGreater(o_corr, 0.7)
        self.assertLess(o_lsd, g_lsd)
        self.assertGreater(o_hi, 0.4)
        self.assertLess(g_hi, 0.1)

    def test_real_greeting_wav(self):
        path = os.path.join(HERE, "greeting48-inbound.wav")
        if not os.path.exists(path):
            path = os.path.join(HERE, "greeting-1.wav")
        with wave.open(path, "rb") as wav:
            rate, chans = wav.getframerate(), wav.getnchannels()
            raw = wav.readframes(wav.getnframes())
        self.assertEqual(chans, 1)
        pcm = raw if rate == 48000 else om.upsample(raw, rate)
        out, stats, _, total = self.roundtrip(pcm)
        corr, snr, lag = best_corr_snr(samples(pcm), samples(out))
        print(f"\n[greeting] {os.path.basename(path)} rate={rate} "
              f"frames={total} corr={corr:.4f} snr={snr:.1f}dB lag={lag}")
        self.assertGreater(corr, 0.9)

    def test_packet_loss_5_and_10_percent(self):
        pcm = speech_like(4.0)
        ref = samples(pcm)
        for loss in (0.05, 0.10):
            out, stats, dropped, total = self.roundtrip(
                pcm, loss=loss, reorder=True)
            # Continuity: every frame in the received span is produced
            # (head/tail drops shorten the span; interior loss must not
            # time-compress), and no produced frame is silent.
            self.assertGreaterEqual(len(out),
                                    (total - dropped) * om.FRAME_BYTES)
            self.assertLessEqual(len(out), total * om.FRAME_BYTES)
            silent = sum(1 for f in frames(out) if not any(f))
            corr, snr, lag = best_corr_snr(ref, samples(out))
            print(f"\n[loss {loss:.0%}] dropped={dropped}/{total} "
                  f"stats={stats} silent_frames={silent} "
                  f"corr={corr:.4f} snr={snr:.1f}dB")
            self.assertEqual(silent, 0)
            self.assertGreater(stats["fec_recovered"] + stats["plc_frames"],
                               0)
            # clean-signal corr is 0.80 (perceptual coder); loss
            # must degrade gracefully, not collapse.
            self.assertGreater(corr, 0.65 if loss == 0.05 else 0.5)

    def test_encode_cpu_per_frame(self):
        enc = om.OpusEncoder()
        fr = frames(speech_like(1.0))[10]
        t0 = time.perf_counter()
        for _ in range(500):
            pkt = enc.encode(fr)
        ms = (time.perf_counter() - t0) / 500 * 1000
        print(f"\n[cpu] encode {ms:.3f} ms/frame, packet {len(pkt)} bytes "
              f"({len(pkt) * 8 / 0.02 / 1000:.1f} kbps payload)")
        self.assertLess(ms, 2.0)  # 20ms budget; expect ~0.1-0.3ms

    def test_silence_packet_and_plc(self):
        enc, dec = om.OpusEncoder(), om.OpusDecoder()
        pkt = enc.encode(b"\x00" * om.FRAME_BYTES)
        self.assertEqual(len(dec.decode(pkt)), om.FRAME_BYTES)
        self.assertEqual(len(dec.plc()), om.FRAME_BYTES)
        with self.assertRaises(ValueError):
            enc.encode(b"\x00" * 320)  # 8k frame must be rejected loudly


if __name__ == "__main__":
    unittest.main(verbosity=2)
