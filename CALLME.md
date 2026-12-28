# CALLME — agent playbook for live calls

Generic playbook for any owner + their own agent. Replace `<OWNER>` /
`<AGENT>` with your configured `OWNER_NAME` / `AGENT_NAME`; paths assume
your agent-side checkout of this repo. When the owner messages **"call"**
(or "call me"), do not ask questions — execute immediately, in seconds.
The same loop serves outbound, inbound and trigger calls.

## 1. Random session id

`out-<6 random chars>`, never reused or guessable. MQTT topics derive
from it; payloads are encrypted + HMAC'd with your per-fork key, and the
topics stay random under your `MQTT_NAMESPACE`.

## 2. Dial outbound — warm listener first

A fresh workflow dispatch takes ~30–50 s to ring (runner start, caches,
installs, INVITE). The 24/7 listener is already registered and
STT-warm, so ask **it** to dial out over MQTT — the phone rings in
~2–3 s. Start the turn-1 watcher (§3) **first**, then:

```bash
python3 dial_fast.py <session> [--greeting-url "<custom greeting>"]
```

`dial_fast.py` reads the current listener announcement (encrypted MQTT
heartbeat), publishes an encrypted `dial_request` (session, optional
custom greeting, max seconds, expiry) and waits a few seconds for its
`dial_ack`. No ack — listener dead, in a call, or announcement stale —
falls back to a fresh workflow dispatch with the **same** session.
Either way the watcher/reply loop below is identical. The request
expires seconds after sending, so a listener that reaches it after the
fallback fired drops it: never a double call.

Never dial while another call is active (two INVITEs to the same phone
→ busy/486 or a stolen registration). A second dispatch while a call
run is active is refused — wait.

## 3. Immediately start the turn-1 watcher (background)

Start **before** dialling so turn 1 cannot race past:

```bash
python3 watch_turn.py <session> 1
```

MQTT payloads are encrypted and not retained; the watcher decrypts and
drops fake/plaintext payloads. If the key is unavailable, fail closed —
do not accept plaintext call content.

## 4. Tell the owner, one short line

In chat, matching their language. E.g. "Calling you — pick up 📞".
Short and direct; speed is the product.

## 5. Reply loop (every turn, fast, no overthinking)

On each watcher handoff (transcript JSON):

1. **Greeting turn first.** `type: "greeting"` / text starting
   `[CALL_CONNECTED]` (turn 1, no custom greeting) means the call
   connected and the agent must greet **live, in its own voice,
   instantly, unique every call**. Hard rule: nothing pre-recorded on
   owner calls except hold music on a long wait — no greeting or filler
   clips, ever. To beat agent wake latency, the watcher auto-sends a
   live-TTS greeting at pickup (warm sender started while ringing), so
   greeting audio starts <2 s after pickup; the payload then carries
   `auto_greeted=true` — do not greet again, just start the turn-2
   watcher. Only if `auto_greeted` is absent do you greet manually.
   The owner did not say the greeting marker: never post it as
   "You said: …". If the owner spoke first, their speech is turn 2 and
   supersedes the greeting — a greeting drafted after turn 2 arrived is
   stale-aborted with no audio; answer turn 2 instead.
2. **Real transcript:** post it to chat as it comes:
   `📞 You said: "<text>"` (Hinglish in Roman script in the reference
   setup; use your configured script convention).
   - `partial: true` = owner is **still speaking** (incremental STT).
     Post it marked partial, pre-draft only, restart the watcher for the
     **same** turn, and **never send audio from a partial alone** (the
     sender enforces this until the final lands).
   - `mode: "screening"` = stranger caller → §9, not this loop.
   - `end_call: true` + goodbye → §7.
3. **Reply discipline:** ONE short sentence. Match the owner's language
   (English → English, Hinglish → Hinglish; Hindi-heavy = Devanagari
   text + Hindi TTS language, with correct Hindi pronunciation). Pin
   the judged language for the call; do not flip turn to turn unless the
   owner clearly switches. ONE clarifying question at a time for a task;
   summarise and confirm before acting. No paragraphs, no overthinking.
4. **Watcher first, then send.** Start the watcher for turn+1 in the
   background, **then** send the streaming reply in one command (first
   audio ~1 s):
   ```bash
   python3 watch_turn.py --send-reply-stream --text "<reply>" \
     --language <hi|en> <session> <turn>
   ```
   Owner-name pronunciation: write the name naturally in chat/logs; in
   TTS text the sender applies your configured phonetic spelling
   automatically. Never invent exaggerated phonetic spellings in copy.
   Fallback if streaming fails: render a WAV file and send it as the
   reply file for that turn. **Stale guard:** if a newer turn arrived
   while drafting, every send path aborts (`STALE_REPLY_ABORTED`, no
   audio) — do not retry the old reply; answer the newest (coalesced)
   turn. An explicit allow-stale override exists for deliberate cases
   only.
5. **Post the short chat note. Never leave the owner talking to
   silence.** BUSY = owner already in a call (runner retries briefly);
   say so plainly, do not redispatch blindly. DECLINED / FAILED /
   NO_ANSWER: say so.

## 6. Long-wait contract (exact sequence, once each)

Nothing pre-recorded except the music itself:

- The agent speaks **exactly one live calm-wait line** (live TTS,
  `--interim`), language-matched to the conversation. Send it as soon as
  you know the reply will take long — and automatically if no reply
  audio has started within ~2.5 s of speech end. It plays without
  closing the turn; the real reply follows on the same turn.
- No other fillers. No canned clips. No repetition — a repeated filler
  is a bug, not a feature.
- **Hold music starts promptly after the calm-wait line finishes, and
  only then.** No interim line = no music, however slow the turn; a
  hold/deadline extension alone never starts music. (An earlier
  auto-timer played music at "random times" on slow normal turns —
  removed; do not reintroduce it.) Low volume, fade-in, no
  announcement. Reply arrival or owner speech cuts music instantly;
  speech over music becomes the next turn.
- Reply deadline: 30 s normally; hold extends it **once** to a 300 s
  cap (not sliding).
- Agent side: the moment a check will take long, send the interim line
  (that is what arms music after it) **and** hold to extend the
  deadline; hold alone only buys time. Then work, then send the real
  reply — music stops, reply plays immediately. If thinking itself will
  exceed ~8 s, a short real interim line (acknowledgement or the one
  clarifying question) beats music. Never 30 s of silence.

## 7. Goodbye — live sign-off, end the call

The runner detects goodbye after STT; no pre-recorded sign-off plays for
the owner. The agent closes live:

- **Plain goodbye** (`end_call: true`, no task): send ONE short sign-off
  sentence with `--end-call` immediately (runner waits ~10 s max, then
  hangs up from its side either way). Start no turn+1 watcher; post the
  transcript + a short summary to chat; return to the listener watcher.
- **Goodbye + task:** acknowledge the task and sign off in ONE short
  reply with `--end-call`, no turn+1 watcher, then do the task and
  report in chat. Do not call back just to report unless the task needs
  the owner's answer. Never keep the owner on the call for clarifying
  questions after bye.

## 8. Custom greeting (briefing / alert calls)

Briefing/alert audio plays on answer even if the owner answers
silently. Render the WAV (24 kHz mono preferred; runner resamples),
deliver it to the runner over the encrypted channel (never a public URL
or public-repo path — briefing content is personal), dial warm-first
with the greeting attached, watcher turn 1 immediately; the owner's
first speech answers the briefing's closing question. Normal reply loop
from there. Keep spoken briefings under ~45 s with exactly one closing
question.

## 9. Screening (stranger inbound callers)

Inbound From-URI allowlist (`SIP_ALLOWLIST`): the owner gets the normal
loop. Anyone else is screened: the runner plays the screening greeting,
payloads carry `mode: "screening"`.

1. Run the deterministic state machine (`screening.py`): one question
   at a time — who → why → urgency → callback.
2. Any agent-written line must pass the reply checker first. Never share
   private information; never commit the owner to payments, meetings,
   deadlines, purchases or decisions; never claim to be the owner or
   human; answer recording/transcription questions honestly.
   Pre-approved answers are default-deny: unapproved = do not speak.
3. Close with the closing line + `--end-call`.
4. Summary to chat; flag important/urgent loudly. Spam closes politely
   in the same turn.

Note: screening reaches SIP callers dialling the agent's SIP address.
Real mobile-number calls need a telephony bridge (not built; would break
the free-only rule unless a free route exists). Get the owner's approval
for greeting wording, policy examples, urgent escalation and the
known-caller list, plus one controlled live test, before relying on it.

## 10. Call end and reporting

Watcher prints `ENDED`/`TIMEOUT`, or check session status over the
encrypted channel. Then: do any confirmed task, report back in chat,
and call again only where the owner has given permission to call about
that task (standing triggers in §12) — otherwise chat is the report.

## 11. Rules that never change

- The agent's **own voice and name only**. Never a substitute persona,
  never a substitute in-call brain/model. Greeting and sign-off are
  live and unique every call; nothing pre-recorded except hold music on
  a long wait, preceded by exactly one live, language-matched calm-wait
  line (§6).
- **Mic focus:** the system listens to the owner's microphone voice and
  ignores background noise. Noise must not corrupt transcription, create
  false turns, or trigger replies; the agent's own voice must never be
  transcribed back as the owner (echo cancellation on, proven — see
  SYSTEM-PROMPT.md).
- One short sentence per reply; match the owner's language; listen to
  the **whole** utterance — never answer a fragment, never cut the
  owner off mid-thought.
- Transcript of everything the owner says goes to chat as it comes,
  partials included (marked partial).
- Reply pause: **≤3 s speech-end → first audio heard, 2 s target.**
  One short sentence, streaming send immediately on the final
  transcript, no extra tool calls before replying. Long wait → §6.
- Short replies, think less. One clarifying question at a time,
  summarise + confirm before acting.
- **No test calls.** Only work calls the owner has given permission
  for; inform first. Prove fixes in simulation / stt-test, never by
  ringing the owner repeatedly.
- Progress updates on ongoing work, proactively, as milestones land —
  started, each fix proven, blocked, finished. Silence is not
  acceptable. When a task completes and it requires calling, just call;
  do not wait for confirmation.

## 12. 24/7 listener and triggers

The owner can dial the agent's SIP address any time; the workflow chain
keeps a listener registered (self-perpetuating windows, newest REGISTER
wins). Keep a supervised listener watcher running on the agent machine
at all times (it follows rotation internally; a replay guard persists
the last handled turn per session so restarts never replay turn 1), plus
the warm MQTT sender (cold connect costs 0.5–1 s; warm keeps chunk 0
instant):

```bash
python3 watch_listener.py --supervise
python3 stream_reply.py --warm-sender
```

After each reply restart the in-call watcher at turn+1 (except
goodbye/end-call); on ENDED/TIMEOUT return to the supervised fresh
watch. Strangers route to screening (§9) automatically. Diagnostics log
stage timestamps + hashed session only — never transcript text.

**Trigger A — daily briefing call** (owner-approved time): gather
read-only (mail summary, usage, anything the owner pinned), spoken
script <~45 s with one closing question → chat summary first →
custom-greeting call (§8) → reply loop. Quiet day still sends and
calls. Unanswered: chat note + retry **once** after 10 min (new
session); second failure: note, stop.

**Trigger B — shared-document alert call:** a watcher polls for new
shares (dedupe by message id + same document <24 h). New share: dial
immediately (warm first), live unique greeting naming the document,
reply loop. Ask one at a time: what to do / exact format, which parts,
sort/format choices, duplicate-check key. **Never open or access the
shared document before the owner answers**, and follow the owner's
standing rules for that document type exactly. Call fails: chat alert,
retry at most once after 10 min.

**Mid-call live checks** (each <5 s, e.g. usage / time / mail search):
speak the language-matched line; on failure speak the failure line,
never stall. If a check will take >5 s, hold first (§6).

## 13. Regression gates (learned the hard way)

- After any STT / install / workflow change, dispatch the workflow in
  **stt-test mode** (cold runner, background install, process started
  pre-install, import + model + transcribe a sample, prints
  `STT-TEST PASS`, asserts `aec_available=1`) **before** any live call.
  Root cause this guards: background installs land in a package
  directory that did not exist at process start, so it never reaches
  `sys.path` — greeting fine, every utterance silently empty. Also:
  never import numeric/STT libraries before the STT-ready signal.
- Listener windows rotate onto new code within one chain cycle; a
  sleeping successor runs the commit from its dispatch time. After a
  push, wait a full cycle (or dispatch a fresh listener) before judging
  behaviour live, so warm and cold routes run identical code.
- After every call, read the log evidence before claiming anything:
  codec, `aec_available`, STT config, per-turn speech-end → playback
  latency, `reply_playback_start` count vs turns. Never claim a reply
  was heard without playback evidence or the owner confirming.
