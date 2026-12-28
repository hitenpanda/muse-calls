# muse-calls — free two-way voice calls for your own AI agent

A real, ringing, two-way phone-style call between **you (the owner)** and
**your own AI agent**, at zero per-minute telephony cost. No Twilio, no
paid SIP trunk, no substitute in-call model: the agent that answers is
your agent, in its own voice and under its own name, thinking on its own
machine. The cloud side is only ears, mouth and a SIP registration.

Fork this repo, plug in your own accounts and secrets, enable the
workflows, and your agent can call you — and you can call it — from the
free Linphone app. Nothing in this repo is tied to any particular owner
or agent: names, SIP accounts, keys and language are all configuration
you supply in your fork (see `SETUP.md`).

## What you get

- **Outbound calls**: your agent rings your phone (Linphone app) and
  holds a live two-way conversation — it hears you, transcribes, thinks,
  and replies in voice during the call.
- **Inbound calls**: you dial your agent's SIP address any time; a 24/7
  listener chain keeps it registered.
- **Warm dial**: outbound calls normally ring in ~2–3 s via the already
  registered listener, instead of ~30–50 s for a cold workflow dispatch.
- **Call screening**: unknown SIP callers are screened with a
  deterministic question flow (who → why → urgency → callback); nothing
  private is shared and nothing is committed on your behalf.
- **Triggers**: a daily briefing call and an alert call when e.g. a
  document is shared with you — the agent calls, asks one question at a
  time, and confirms before acting.
- **Language matching**: reply in the language the owner speaks
  (English → English, Hinglish → Hinglish in the reference setup;
  configure your own pair).
- **Privacy by design**: transcripts and reply audio travel over an
  encrypted MQTT relay, never through this public repo, its logs, or its
  artifacts.

## Architecture

```
 Owner phone (Linphone app, owner's SIP account)
        ^  SIP INVITE / RTP audio (Opus 48 kHz preferred, G.711 fallback)
        v
 GitHub Actions runner  (this repo's call.yml — public code, your secrets)
   relay.py        SIP registration, call control, VAD/endpointing,
                   echo/noise handling, playback, hold music
   converse.py     media loop, barge-in, jitter buffer
   opus_media.py   Opus codec, resampling, gain
   STT             faster-whisper on the runner (incremental segments,
                   partial transcripts while the owner is still speaking)
        ^  encrypted + HMAC MQTT (QoS 1, random per-session topics)
        v
 Agent machine (your Muse / agent host — private, never in this repo)
   watcher         surfaces each transcript turn to the agent
   agent           thinks, drafts ONE short reply, confirms tasks
   streaming TTS   agent's own voice, chunked, sent back over MQTT
```

Key properties:

- **Single public repo (plug-and-play).** All runner and agent-side
  code lives here — no companion private repo required. Per-call state
  (transcripts, status, replies, listener heartbeats) moves over MQTT
  encrypted with a per-fork key (`MQTT_KEY_HEX`), or stays on the agent
  machine. Legacy `PRIVATE_REPO` fallback remains optional.
- **The runner is dumb on purpose.** SIP + media + STT only. All
  intelligence, memory, tools and judgement stay with your agent. There
  is deliberately no small in-call LLM and no substitute voice.
- **24/7 listener chain.** GitHub Actions jobs are time-boxed, so the
  listener workflow perpetuates itself: each window dispatches its
  successor before expiring, the newest SIP REGISTER wins, and a cron
  schedule is the backstop. The same warm listener dials outbound, which
  is what makes ringing fast and STT warm.
- **Watcher/reply protocol.** The agent starts a watcher for turn N+1
  *before* sending the reply to turn N, so speech is never missed.
  Partials are for pre-drafting only — audio is never sent from a
  partial. A stale guard aborts a drafted reply if a newer turn has
  already superseded it.
- **Free only.** Linphone SIP accounts are free; public-repo Actions
  minutes are free; the default MQTT broker is a public one (payloads
  are encrypted end-to-end; you may point `MQTT_BROKER` at your own).

## Privacy model

- This repo contains **code and generic assets only**: no transcripts,
  no recordings, no session files, no config, no secrets, no artifacts.
- Public workflow **logs and run inputs are world-readable**, so the
  runner logs timing/turn/length/hash only — never transcript or reply
  text, never caller URIs in clear.
- MQTT payloads are encrypted (SHA-256-CTR keystream + HMAC-SHA256,
  encrypt-then-MAC) with a 32-byte key generated per fork. Topics are
  random per session under your own unguessable `MQTT_NAMESPACE`.
  If the key is missing the relay must **fail closed**, not degrade to
  plaintext.
- A fork inherits **no secrets** from upstream (GitHub behaviour) and
  scheduled workflows are **disabled in forks until you enable them**.
  Your SIP accounts and MQTT key are yours alone — never reuse anyone
  else's, and never commit them.
- SIP usernames are not credentials, but once published they are
  permanently public and anyone can INVITE them (spam/ringing load).
  Keep yours in secrets (`SIP_USERNAME`, `SIP_TARGET`, `SIP_ALLOWLIST`),
  not in code or docs.

## Quickstart

1. Fork this repo.
2. Create two free Linphone SIP accounts (one for you, one for your
   agent) and install the Linphone app on your phone.
3. Set the Actions secrets and variables listed in `SETUP.md`
   (`SIP_USERNAME`, `SIP_PASSWORD`, `SIP_TARGET`, `MQTT_KEY_HEX`,
   `SIP_ALLOWLIST`; vars `OWNER_NAME`, `AGENT_NAME`, `MQTT_NAMESPACE`, …).
4. Enable Actions workflows in your fork and start the listener chain.
5. Point your agent at `CALLME.md` (the agent playbook) and
   `SYSTEM-PROMPT.md` (the full coding-agent specification).

Full step-by-step: **`SETUP.md`**. Agent procedure: **`CALLME.md`**.
Deep specification and repair history: **`SYSTEM-PROMPT.md`**.

## Status, honestly

This system has run real multi-turn live calls both ways, and also has
known, documented failure modes (echo cancellation that must be proven
enabled on the runner, endpointing/stale-reply interaction, warm-dial
coverage gaps, latency dominated by agent wake time). `SYSTEM-PROMPT.md`
separates what is implemented-and-proven from implemented-not-proven and
to-implement, with acceptance criteria for each. Do not trust any claim
of "fixed" that does not come with simulation or log proof — that rule
is part of the system, not a slogan.
