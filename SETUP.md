# SETUP — from fork to first call

This guide takes **any owner with their own AI agent** from a fresh fork
to a working two-way call. Everything personal — names, SIP accounts,
keys, language — is configuration you supply. There is no upstream
account to reuse and nothing to ask permission for.

You need:

- A GitHub account (the fork's Actions run the SIP/media/STT side).
- Two free Linphone SIP accounts: one for **you (the owner)**, one for
  **your agent**.
- The Linphone app on your phone, signed in as the owner account.
- Your agent running somewhere private (your Muse host / VM) with:
  Python 3, a TTS command that can stream WAV in your agent's voice,
  outbound HTTPS/MQTT, and a GitHub credential scoped to **your fork**
  (Actions read/write; contents read is enough for the runner side).
- ~30 minutes. No paid service at any step.

## 1. Fork the repo

Fork `muse-calls` into your own account. Then, in your fork:

- **Enable Actions**: forks have scheduled workflows disabled until you
  enable them (Actions tab → enable workflows). Nothing will listen or
  ring before this.
- Know that **a fork inherits no secrets**. Every secret below is yours
  to create; upstream values never travel with a fork, by design.

## 2. Create the two Linphone accounts

At linphone.org, create two free SIP accounts:

| Account | Used by | Goes where |
|---|---|---|
| Owner account | You, in the Linphone phone app | `SIP_TARGET` (the URI to ring) and `SIP_ALLOWLIST` |
| Agent account | The GitHub Actions runner | `SIP_USERNAME` + `SIP_PASSWORD` |

Pick usernames you are happy to keep private: **do not publish either
username** in code, docs, issues or screenshots. A SIP username is not a
password, but once public it is permanently public — anyone can INVITE
it and ring/spam the account, and knows exactly which account to target.
Keep usernames only in Actions secrets (below) and your agent's private
config.

Sign the phone app in as the owner account and confirm it registers.
Allow notifications/microphone, and exempt the app from aggressive
battery killing if your phone does that — a killed app cannot ring.

## 3. Generate your MQTT key and namespace

Transcripts and reply audio travel over MQTT, encrypted with a key only
your fork and your agent know:

```bash
openssl rand -hex 32   # this is your MQTT_KEY_HEX — generate your own
```

Also choose an unguessable topic namespace, e.g. a random 16+ character
string. This becomes the `MQTT_NAMESPACE` variable, so forks never share
a readable topic tree. The default broker is a public one; payloads are
encrypted + HMAC'd end-to-end, but if you prefer your own broker, set
`MQTT_BROKER` accordingly on both sides.

**Fail-closed rule:** if `MQTT_KEY_HEX` is missing or wrong, the relay
must refuse to carry call content rather than fall back to plaintext on
a public broker. Verify this in your fork before your first real call
(step 7).

## 4. Set Actions secrets and variables

In your fork: Settings → Secrets and variables → Actions.

**Secrets** (never committed, never logged, names only in code):

| Secret | Value |
|---|---|
| `SIP_USERNAME` | Agent account's SIP username |
| `SIP_PASSWORD` | Agent account's SIP password |
| `SIP_TARGET` | Owner SIP URI the agent rings, e.g. `sip:<owner>@sip.linphone.org` |
| `MQTT_KEY_HEX` | Your generated 32-byte hex key from step 3 |
| `SIP_ALLOWLIST` | Owner SIP URI(s) allowed inbound without screening, comma-separated (optional if `SIP_TARGET` is your URI — used as fallback) |
| `PRIVATE_TOKEN` | *Optional legacy* PAT for a private companion fallback repo (not required in single-repo MQTT mode) |

**Variables** (non-sensitive configuration):

| Variable | Meaning |
|---|---|
| `OWNER_NAME` | How the agent addresses you |
| `AGENT_NAME` | Your agent's own name (it never uses a substitute persona) |
| `MQTT_NAMESPACE` | Your unguessable topic prefix from step 3 (must match agent side exactly) |
| `OWNER_TTS_NAME` / `OWNER_TTS_NAME_HI` | Spelling TTS pronounces correctly, if different from `OWNER_NAME` (EN / Hindi TTS) |
| `PRIVATE_REPO` | *Optional legacy* `you/your-private-repo` fallback |
| `MQTT_REQUIRE_KEY` | `1` (recommended) = fail closed if MQTT key missing (no plaintext degrade) |
| `STT_FINAL` | `whole-small` (default, capped by `STT_FINAL_BUDGET_S`) or `segments` |
| `STT_FINAL_BUDGET_S` | `1.2` default: max wait on `whole-small` before falling back to decoded `base` text |
| `STT_PROMPT_MODE` | `off` (default, zero prompt-echo) or `sentence` (A/B benchmark only) |
| `STT_LANGUAGE` | `en` (default, fast Roman Hinglish), `auto` (bench A/B), or `hi` (requires `STT_ALLOW_SLOW_HI=1`) |
| `STT_SEGMENT_FRAMES` | Streaming emit window in 20 ms frames (`125` = 2.5 s; clamped `75..250`) |
| `CALL_FILLER_AFTER_S` | `3.0` default: emit `filler_needed` once after 3 s silence |
| `CALL_HOLD_MUSIC_AFTER_S` | `8.0` default: fade in hold music after 8 s wait |
| `MQTT_BROKER` | Broker host (default: public EMQX) |
| `STT_BACKEND` / `STT_MODEL` | Speech-to-text choice (`whisper` default; `parakeet` opt-in) |
| `LISTENER_CHAIN` | `on` to keep the 24/7 listener self-perpetuating |

Also configure, on the **agent side** (private machine, not GitHub):
the same `MQTT_KEY_HEX` (env var or a `0600` cache file), your
`OWNER_NAME`/`AGENT_NAME`, a pronunciation entry for your name if TTS
mis-says it (a phonetic spelling used **only** inside TTS text — chat
and logs always use your real name), your language pair (e.g.
English/Hinglish), and your GitHub credential scoped to your fork.

## 5. Enable workflows and start the listener

1. Actions tab → enable workflows in the fork.
2. Dispatch the call workflow once in listen mode (or wait for the cron
   backstop). The listener registers the agent SIP account, warms STT,
   announces itself over encrypted MQTT, and dispatches its successor
   before its window expires — that chain is what keeps your agent
   reachable 24/7 and makes outbound ringing fast (~2–3 s warm vs
   ~30–50 s cold dispatch).
3. Confirm health before relying on it: the listener announcement is
   fresh (heartbeat < ~90 s old), its next-wake is in the future, and
   the run log shows registration + `aec_available` + codec lines
   (timing/hash only — no transcript text should ever appear in a
   public log).

Kill switch: disable the workflow in your fork (hard stop), or publish
the chain STOP signal described in `SYSTEM-PROMPT.md`.

## 6. Wire up your agent

Give your agent two documents from this repo:

- **`CALLME.md`** — the operational playbook: random session id, start
  the turn watcher *before* dialling, warm-dial with cold fallback, the
  reply loop (one short sentence, language-matched, watcher for turn+1
  first), the long-wait contract, goodbye handling, screening, triggers.
- **`SYSTEM-PROMPT.md`** — the full specification for a coding agent
  maintaining or repairing the system: owner requirements, architecture,
  what broke and why, proven vs unproven, acceptance criteria, safety
  rules. Paste it as the system prompt for any coding session on this
  repo.

The agent-side loop in one paragraph: on "call me", mint a random
session id, start the turn-1 watcher in the background, ask the warm
listener to dial over MQTT (fall back to a fresh workflow dispatch with
the same session if no ack), greet **live** the instant the owner picks
up, then per turn: post the transcript to chat, start the next watcher,
send one short streaming-TTS reply. Never send audio from a partial
transcript; never retry a stale-aborted reply — answer the newest turn.

## 7. Prove it before you trust it (no test-call spam)

Run the offline/simulation gates first — they exist so the owner is not
the test harness:

```bash
python3 test_relay_sim.py        # fake SIP, real broker + watcher
python3 test_stream_reply.py     # streaming TTS chunks
python3 test_screening_sim.py    # screening state machine
python3 test_opus_media.py       # codec / SDP / jitter
# plus the STT proof gate: dispatch the workflow in stt-test mode —
# cold runner, background install, import + model + transcribe a sample,
# must print STT-TEST PASS and assert aec_available=1
```

Then **one** live call, with the owner's permission, checking the log
evidence afterwards: codec negotiated, STT ready before first speech,
`reply_playback_start` per reply, speech-end → first-audio latency per
turn, zero echo-generated turns. `SYSTEM-PROMPT.md` §acceptance criteria
gives the measurable bars (reply ≤3 s, 2 s target; whole-utterance
listening; mic-focus/noise test; greeting instant at pickup).

## 8. Privacy checklist for your fork

- [ ] No secret, username, transcript, recording, session file or config
      committed — ever. Keep a `.gitignore` covering runtime files
      (key caches, watcher state, reply WAVs, briefing output, `calls/`).
- [ ] No workflow uploads artifacts (public-repo artifacts are
      downloadable by anyone) and no `pull_request` trigger can reach
      secrets.
- [ ] Logs carry timing/turn/length/hash only.
- [ ] `MQTT_KEY_HEX` is your own, generated per fork; rotate it if it
      ever lived anywhere shared.
- [ ] Hold-music / greeting audio assets are yours to redistribute, or
      replaced with your own (the agent's greetings and fillers are live
      TTS by rule — see CALLME.md — so shipped clips are only for hold
      music and screening).
- [ ] Screening policy examples reviewed and approved by you before a
      stranger can reach them; default-deny stays default.

## Troubleshooting (the failures we actually hit)

- **Greeting fine, then silence / empty transcripts** — background
  package install finished after the relay started, so imports failed.
  The fix (ensure package dirs are on `sys.path`, wait for STT-ready
  before importing numeric libs) is in the code; the stt-test dispatch
  in step 7 is the proof gate after any STT/workflow change.
- **Agent hears itself / fake turns during replies** — echo cancellation
  not actually enabled on the runner (import-timing bug class). Check
  `aec_available=1` in the log; do not announce echo fixed without it.
- **Warm dial no-ack, slow ring** — listener coverage gap (predecessor
  died, successor still sleeping) or stale announcement trusted too
  long. Heartbeat freshness checks and early successor dispatch are the
  fixes; cold fallback still rings, just slower.
- **Sometimes answers, sometimes not** — turn fragmentation plus the
  stale-reply guard starving replies. See SYSTEM-PROMPT.md: coalesce
  follow-up speech, auto-send the one live calm-wait line on long waits,
  never leave 30 s of silence.
- **Voice sounds different turn to turn** — language flips changing TTS
  prosody, loudness spread, codec fallback to G.711, or warm vs cold
  runners running different code versions. Pin language per call,
  normalise loudness, log the codec and runner commit every call.


## Single-repo MQTT-first mode (default)

No private companion repo is required: listener discovery uses live
encrypted MQTT request/reply (`<MQTT_NAMESPACE>/listener/discover` and
`/chain-discover`, proven live on `broker.emqx.io`, which drops retained
messages for late subscribers) alongside retained `current`/`chain` for
private brokers. Transcripts, replies, and `filler_needed` signals all
travel encrypted over MQTT using `MQTT_KEY_HEX`. Cold-dispatch fallback
in `dial_fast.py` calls the GitHub Actions REST API directly using
`GITHUB_REPOSITORY` + `GITHUB_TOKEN`. If `PRIVATE_REPO` / `PRIVATE_TOKEN`
or `GITHUB_CALLS_HELPER` are set, they continue to work as legacy
fallbacks. Run `python3 mqtt_relay.py --probe-rtt` on your agent host to
separate broker latency from clock skew.
