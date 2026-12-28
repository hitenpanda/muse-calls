# AEC — real echo cancellation (Part 2B, 2026-12-28)

Closes the 4 audit XFAILs: quiet barge-in RMS~500 lost, loud echo
RMS~1500 false-barge, delayed echo +350ms, short 0.24s "haan" dropped.
No RMS threshold was blindly lowered; the amplitude-only gate is
replaced (when AEC is available) by cancellation + evidence.

## Design

- **Far-end reference tap** (`converse.Call._sender`): every 20ms frame
  put on the wire (silence included) is pushed, timestamped on the
  sender's scheduled tick grid, into a 1.8s ring (`aec.FarEndRing`),
  resampled to 16kHz.
- **Engine** (`aec.AecProcessor`, 16kHz mono, 20ms frames):
  1. **SpeexDSP via ctypes** (`libspeexdsp.so.1`, BSD-3-Clause Xiph,
     tested 1.2.1-1ubuntu3; workflow installs `libspeexdsp1`):
     MDF adaptive filter, 200ms tail + `speex_preprocess` residual
     echo suppression (denoise/AGC off, VAD on, echo-suppress -25dB,
     active 0dB).
  2. **None** (`CORRY_AEC=off`, no numpy, lib load failure): legacy
     RMS>900 barge-in gate, `TIMING ... aec_available=0 aec_engine=none`
     in relay codec/config/listening logs. Calls never die for AEC.
  Env override: `CORRY_AEC=auto|speex|off`.
- **Delay estimation** 0-650ms: 5ms RMS-envelope correlation weighted
  waveform correlation (FFT), hysteresis against reverb-tap aliases;
  reference pre-delayed so echo sits ~50ms inside the filter tail
  (timestamp jitter stays in-tail). Large delay jump resets filter.
  Near-end arrival timestamps are smoothed onto a 20ms grid.
- **Evidence, not amplitude**: VAD receives residual PCM plus
  *unexplained RMS* = residual energy above the learned residual/echo
  floor ratio, coherence corr(near, aligned far) over +-30ms jitter,
  and pitch-periodicity voiced confidence. Echo-only frames are
  dropped however loud (echo-explained suppression while the filter
  converges); quiet speech over loud echo keeps unexplained ~= speech
  and scores in a weighted candidate (score + evidence density
  >=7/15 frames) before `_trigger_interrupt` cuts playback. Candidate
  onset packets seed the utterance, so interrupting speech is kept.
- **Residual suppression gain** applied to residual audio when echo
  explains the near end (fast release for barge onset).
- **MIN_SPEECH**: 0.25s normally; **0.20s only** when post-AEC voiced
  confidence is strong (>=60% of voiced frames pitch-periodic) and
  the utterance is not echo-contaminated. A 0.24s "haan" survives;
  a 0.24s noise burst does not.
- Invariants preserved: `_trigger_interrupt` clears speaking state,
  `trailing_silence_frames` trimming, `on_utterance` before
  `_utterances.put`, atomic `expected_gen`/`cancel_event` in
  `queue_pcm`. Screening untouched. No third-party SIP code.

## Proof (`test_aec.py`, offline)

Speech-like far end; echo = delay + reverb taps + tanh soft-clipping
scaled to stated RMS; near speech is a different voice.

- Quiet barge RMS500 interrupts + utterance kept.
- Loud echo RMS1500 at delays 50/150/250/350/500ms: no self-barge,
  no utterance.
- Delayed echo +350ms after playback: rejected.
- 0.24s "haan" kept; 0.24s noise burst rejected.
- Double-talk: echo RMS1500 established, then quiet RMS500 over it
  interrupts; no barge on echo-only phase.
- Hold-music echo RMS900: no self-barge; speech RMS800 over music
  interrupts.
- CPU and RTP pacing (max gap <=24ms) measured with AEC active.
- Fallback: legacy loud barge works; `CORRY_AEC=off` reports
  `aec_available=0`.
- `test_audit_cases.py`: the 4 former XFAIL cases rewritten with
  realistic signals (old square waves made echo and speech identical
  waveforms) and must PASS; zero XFAIL.

## Unproven / notes

- **No live call was placed.** Live proof still needed: Hiten on
  speakerphone (echo path) + earpiece, quiet barge, hold-music barge.
- Linphone Android likely applies its own AEC/NS on Hiten's phone,
  which may already reduce echo before it reaches the runner; our
  AEC is then a second line of defence and must not distort his
  speech when echo is absent (bypass when far end inactive).
- Opus 48kHz path resamples reference/near to 16kHz for AEC and back;
  sim-proven at 8kHz G.711 rates, live Opus negotiation unproven.
- Runner must install `libspeexdsp1` (workflow step); if apt fails,
  legacy RMS gate engages and TIMING logs `aec_available=0`.
