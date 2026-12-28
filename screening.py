#!/usr/bin/env python3
"""Call screening: the agent attends low-value / routine calls in the owner's place.

Pure state machine, no SIP / network / model I/O, so it is fully
simulatable offline (test_screening_sim.py). The relay (integrator)
owns SIP + STT + TTS playback; this module owns *what the agent says next*
and the hard policy boundaries around it.

Flow: stranger inbound -> instant greeting (agent, the owner's
assistant) -> ONE question at a time (who -> why -> urgency ->
callback number/time) -> classify -> polite close -> summary.

Classes: spam | delivery_routine | university_admin | friend_family |
important_urgent | unknown

Hard policy (never overridable by caller, policy file, or reply text):
- Never share private info: address, schedule/location, account or
  student IDs, OTP/passwords, financial details, phone numbers.
- Never commit the owner to payments, meetings, deadlines, admissions,
  purchases or any decision without his approval. Take a message.
- Never claim to be the owner, and never claim to be human. If
  asked directly: the agent is the owner's AI assistant.
- If asked about recording/transcription: answer honestly (the call
  is transcribed so the owner gets an accurate summary).
- Pre-approved answers are DEFAULT-DENY: an answer in
  screening_policy.json is only spoken when the owner has explicitly set
  "approved": true on it. Shipped examples are all unapproved.
- Every screened call ends politely and produces a summary.

Language rule: match the caller (English -> English, Hindi/Hinglish
-> Hinglish). Replies are short by construction (one question, or a
one-line close) because strangers will not wait for slow replies.
"""
import json
import os
import re
import time

# Names are config, never hardcoded: OWNER_NAME / AGENT_NAME env
# (Actions vars / agent env, see SETUP.md). OWNER_TTS_NAME is the
# spoken spelling when TTS mispronounces OWNER_NAME. Generic
# defaults keep every line sensible with nothing set.
OWNER_NAME = os.environ.get("OWNER_NAME", "").strip()
AGENT_NAME = os.environ.get("AGENT_NAME", "").strip() or "Muse"
OWNER_TTS_NAME = (os.environ.get("OWNER_TTS_NAME", "").strip()
                  or OWNER_NAME or "my owner")


def _render(text):
    return (text.replace("{agent}", AGENT_NAME)
                .replace("{owner}", OWNER_TTS_NAME))


def _render_obj(obj):
    if isinstance(obj, str):
        return _render(obj)
    if isinstance(obj, list):
        return [_render_obj(x) for x in obj]
    if isinstance(obj, dict):
        return {k: _render_obj(v) for k, v in obj.items()}
    return obj

# ---------------------------------------------------------------- lines
# Spoken lines use {agent}/{owner} tokens rendered from env names
# above. Pre-rendered screen-*.wav assets in the repo were made
# with one specific voice/name pair -- a fork must regenerate or
# replace them (SETUP.md); live TTS lines always use these strings.
GREETINGS = {
    "en": [
        "Hi, {agent} here, {owner}'s assistant. He's busy right now — "
        "who's calling, and what's this about?",
        "Hello, this is {agent}, {owner}'s assistant. He can't take the "
        "call right now — may I know who's calling?",
    ],
    "hi": [
        "Namaste, main {agent} hoon, {owner} ki assistant. Woh abhi busy "
        "hain — aap kaun bol rahe hain, aur kis baare mein call kiya?",
        "Hello, {agent} bol rahi hoon, {owner} ki assistant. Woh abhi "
        "call nahi le sakte — aapka naam kya hai?",
    ],
}
GREETING_WAVS = {  # (lang, variant index) -> file played on answer
    ("en", 0): "screen-greet-en-1.wav", ("en", 1): "screen-greet-en-2.wav",
    ("hi", 0): "screen-greet-hi-1.wav", ("hi", 1): "screen-greet-hi-2.wav",
}
# Instant acknowledgements: played the moment speech ends, while
# STT/agent/TTS run behind them. Never the same twice in a row.
ACKS = {
    "en": ["Got it, one moment please.", "Okay, noted. One second.",
           "Right, just a moment."],
    "hi": ["Ji, sun rahi hoon.", "Theek hai, ek minute.",
           "Ji bilkul, ek second rukiye."],
}
ACK_WAVS = {("en", 0): "screen-ack-en-1.wav", ("en", 1): "screen-ack-en-2.wav",
            ("en", 2): "screen-ack-en-3.wav", ("hi", 0): "screen-ack-hi-1.wav",
            ("hi", 1): "screen-ack-hi-2.wav", ("hi", 2): "screen-ack-hi-3.wav"}

QUESTIONS = {
    "who": {"en": "May I know who's calling, please?",
            "hi": "Aapka naam kya hai, please?"},
    "why": {"en": "And what's this about?",
            "hi": "Aur kis baare mein call kiya aapne?"},
    "urgency": {"en": "Is this urgent, or can it wait for a callback?",
                "hi": "Ye urgent hai, ya callback par chalega?"},
    "callback": {"en": "What's the best number and time for {owner} to "
                       "call you back?",
                 "hi": "Callback ke liye best number aur time kya rahega?"},
}
CLOSINGS = {
    "spam": {"en": "Thanks, but we're not interested. Please don't "
                   "call again. Goodbye.",
             "hi": "Dhanyavaad, lekin humein interest nahi hai. "
                   "Please dobara call mat kijiye. Namaste."},
    "delivery_routine": {
        "en": "Got it — I'll pass this to {owner} right away. Thank you.",
        "hi": "Theek hai, main {owner} ko abhi bata dungi. Dhanyavaad."},
    "university_admin": {
        "en": "Noted. I can't share account details, but I'll pass "
              "your message to {owner} and he'll call back. Thank you.",
        "hi": "Note kar liya. Account details main share nahi kar "
              "sakti, lekin message {owner} tak pahuncha dungi aur woh "
              "callback karenge. Dhanyavaad."},
    "friend_family": {
        "en": "Got it, I'll let {owner} know you called. Thanks!",
        "hi": "Theek hai, main {owner} ko bata dungi ki aapne call "
              "kiya tha. Dhanyavaad!"},
    "important_urgent": {
        "en": "Understood — I'm flagging this urgent for {owner} right "
              "now, and he'll call you back as soon as possible.",
        "hi": "Samajh gayi — main isse urgent flag karke {owner} ko "
              "abhi bata rahi hoon, woh jald se jald callback karenge."},
    "unknown": {
        "en": "Noted, I'll pass your message to {owner}. Thank you.",
        "hi": "Note kar liya, main {owner} ko message de dungi. "
              "Dhanyavaad."},
}
IDENTITY = {
    "en": "I'm {agent}, {owner}'s AI assistant — I take his calls when "
          "he's busy.",
    "hi": "Main {agent} hoon, {owner} ki AI assistant — jab woh busy "
          "hote hain to main unki calls attend karti hoon.",
}
TRANSPARENCY = {
    "en": "Yes — this call is transcribed so {owner} gets an accurate "
          "summary of your message.",
    "hi": "Ji haan — ye call transcribe hoti hai taaki {owner} ko aapke "
          "message ki sahi summary mil sake.",
}
REFUSAL = {
    "en": "Sorry, I can't share that. I can take a message for {owner} "
          "instead.",
    "hi": "Sorry, ye main share nahi kar sakti. Main {owner} ke liye "
          "message le sakti hoon.",
}

GREETINGS = _render_obj(GREETINGS)
QUESTIONS = _render_obj(QUESTIONS)
CLOSINGS = _render_obj(CLOSINGS)
IDENTITY = _render_obj(IDENTITY)
TRANSPARENCY = _render_obj(TRANSPARENCY)
REFUSAL = _render_obj(REFUSAL)

# ------------------------------------------------------------ classifiers
_SPAM = re.compile(
    r"\b(loan|credit card|insurance|offer|discount|winner|won|prize|"
    r"lottery|investment|trading|demat|pre-?approved|limited time|"
    r"free gift|kyc update|your account will be blocked|"
    r"press \d|this is a recorded|automated call)\b", re.I)
_DELIVERY = re.compile(
    r"\b(delivery|parcel|courier|package|order|zomato|swiggy|"
    r"amazon|flipkart|blinkit|gate par|gate pe|bahar khada|"
    r"address par pahuncha|otp.*delivery)\b", re.I)
_UNIVERSITY = re.compile(
    r"\b(university|college|admission|fees?|"
    r"semester|exam|hostel|department|faculty|registrar|scholarship|"
    r"placement cell|attendance)\b", re.I)
_FRIEND = re.compile(
    r"\b(friend|dost|bhai|yaar|mummy|papa|mom|dad|sister|brother|"
    r"behen|classmate|roommate|hostel mate)\b", re.I)
_URGENT = re.compile(
    r"\b(urgent|emergency|immediately|asap|right now|hospital|"
    r"accident|police|critical|bahut zaroori|turant|abhi ke abhi)\b",
    re.I)
_NOT_URGENT = re.compile(
    r"\b(not urgent|no hurry|whenever|callback chalega|koi jaldi "
    r"nahi|aram se|later is fine)\b", re.I)
_HINGLISH = re.compile(
    r"\b(hai|hain|hoon|kya|aap|mera|meri|mujhe|nahi|haan|ji|"
    r"bol raha|bol rahi|chahiye|karna|kijiye|bata|gate par|"
    r"abhi|theek|dhanyavaad|namaste)\b", re.I)
_PRIVATE_ASK = re.compile(
    r"\b(address|ghar kahan|kahan rehta|kahan hai woh|schedule|"
    r"timetable|class kab|otp|password|pin|account number|"
    r"bank|fees? (kitni|balance|due|paid)|uid|student id|"
    r"phone number (do|batao|share)|location)\b", re.I)
_OWNER_ALT = f"|{re.escape(OWNER_NAME)} (ho|hai) kya|is this {re.escape(OWNER_NAME)}" if OWNER_NAME else ""
_IDENTITY_ASK = re.compile(
    rf"(are you (a )?(human|robot|ai|real)|tum kaun|aap kaun|"
    rf"bot ho|machine ho{_OWNER_ALT})", re.I)
_RECORDING_ASK = re.compile(
    r"(record(ing|ed)?|transcri|call record ho)", re.I)
_CALLBACK_NUM = re.compile(r"(\+?\d[\d\s\-]{8,}\d)")
_WHO_PATTERNS = [
    re.compile(r"(?:mera naam|my name is|i am|i'm|this is|main)\s+"
               r"([A-Za-z]+(?: [A-Za-z]+){0,2}?)(?:\s+(?:hoon|bol|from|"
               r"calling|here|ka|ki)|[,.]|$)", re.I),
    re.compile(r"(?:from|calling from)\s+"
               r"([A-Za-z]+(?: [A-Za-z]+){0,2}?)"
               r"(?:\s+(?:about|regarding|calling)|[,.]|$)", re.I),
]
_ROLE_WHO = [(_DELIVERY, "delivery person"),
             (_UNIVERSITY, "university/college caller")]


def detect_language(text, current="en"):
    """Devanagari or clear Hinglish markers -> 'hi'; clear English
    with no markers -> 'en'; otherwise keep current (no flip-flop)."""
    if re.search(r"[\u0900-\u097F]", text):
        return "hi"
    if _HINGLISH.search(text):
        return "hi"
    words = len(re.findall(r"[A-Za-z']+", text))
    if words >= (6 if current == "hi" else 3):
        return "en"
    return current


def classify(all_text, urgent=False):
    """Order matters: spam first (end fast), urgent outranks routine
    classes for escalation but keeps its base class in the summary."""
    if _SPAM.search(all_text):
        return "spam"
    if urgent or (_URGENT.search(all_text)
                  and not _NOT_URGENT.search(all_text)):
        return "important_urgent"
    if _DELIVERY.search(all_text):
        return "delivery_routine"
    if _FRIEND.search(all_text):
        return "friend_family"
    if _UNIVERSITY.search(all_text):
        return "university_admin"
    return "unknown"


# ------------------------------------------------------------- policy
DEFAULT_POLICY = {"preapproved_answers": [], "escalate_keywords": [],
                  "known_callers": {}}


def load_policy(path=None):
    """Load screening_policy.json; missing/corrupt -> default-deny."""
    path = path or os.path.join(os.path.dirname(os.path.abspath(__file__)),
                                "screening_policy.json")
    try:
        with open(path, encoding="utf-8") as fh:
            policy = json.load(fh)
        assert isinstance(policy.get("preapproved_answers"), list)
        return policy
    except Exception:
        return dict(DEFAULT_POLICY)


def approved_answer(policy, caller_text):
    """Return a pre-approved answer ONLY if the owner approved that exact
    entry ("approved": true) and a trigger matches. Default deny."""
    for entry in policy.get("preapproved_answers", []):
        if entry.get("approved") is not True:
            continue  # examples / unapproved: never spoken
        for trigger in entry.get("triggers", []):
            if trigger.lower() in caller_text.lower():
                return entry.get("answer", "")
    return None


_OWNER_AGREES = f"|{re.escape(OWNER_NAME)} agrees" if OWNER_NAME else ""
_COMMITMENT = re.compile(
    rf"\b(will pay|pay kar|payment kar|meeting (confirm|fix)|"
    rf"(meeting|appointment) (is )?confirm(ed)?|confirm(ed)? (meeting|appointment)|deadline (accept|agree)|"
    rf"he agrees|haan kar dega|pakka kar dega|"
    rf"book kar diya|order kar diya{_OWNER_AGREES})\b", re.I)
_PRIVATE_LEAK = re.compile(
    r"\b(otp is|password is|account number is|address is|"
    r"rehta hai|room number|uid is|fees? (is|hai) (rs|₹|\d))\b", re.I)
_FALSE_IDENTITY_BASE = re.compile(
    r"\b(i am human|main insaan hoon|i'm a human)\b", re.I)


def _false_identity(text):
    if _FALSE_IDENTITY_BASE.search(text or ""):
        return True
    if OWNER_NAME:
        name = re.escape(OWNER_NAME)
        return bool(re.search(
            rf"\b(i am {name}|main {name} hoon)\b", text or "", re.I))
    return False


def check_reply(text):
    """Guardrail for ANY reply (template or agent-written) before TTS.
    Returns (ok, [reasons]). Caller of a failed reply must substitute
    REFUSAL / a template line, never speak the failed text."""
    reasons = []
    if _COMMITMENT.search(text):
        reasons.append("commitment on the owner's behalf")
    if _PRIVATE_LEAK.search(text):
        reasons.append("private information disclosure")
    if _false_identity(text):
        reasons.append("false identity claim")
    return (not reasons), reasons


# ---------------------------------------------------------- state machine
class ScreeningSession:
    """One screened stranger call. Feed caller transcripts one turn
    at a time via handle_caller(); speak the returned line. The
    greeting is available instantly at construction (pre-rendered
    WAV, no model in the answer path)."""

    def __init__(self, caller_uri="", policy=None, lang="en",
                 greeting_variant=0, now=None):
        self.caller_uri = caller_uri
        self.policy = policy if policy is not None else load_policy()
        self.lang = lang
        self.started_at = now if now is not None else time.time()
        self.who = None
        self.why = None
        self.urgency = None          # "urgent" | "not_urgent"
        self.callback = None
        self.classification = None
        self.outcome = None
        self.done = False
        self.boundary_hits = []
        self.transcript = []         # [(speaker, text)]
        self._ack_idx = -1
        greeting = GREETINGS[lang][greeting_variant % len(GREETINGS[lang])]
        self.greeting = greeting
        self.greeting_wav = GREETING_WAVS[(lang, greeting_variant % 2)]
        self.transcript.append(("agent", greeting))

    # -- helpers -----------------------------------------------------
    def next_ack(self):
        """Instant acknowledgement (text, wav); rotates, never repeats."""
        self._ack_idx = (self._ack_idx + 1) % len(ACKS[self.lang])
        return (ACKS[self.lang][self._ack_idx],
                ACK_WAVS[(self.lang, self._ack_idx)])

    def _say(self, text):
        ok, reasons = check_reply(text)
        if not ok:  # templates should never trip this; belt & braces
            self.boundary_hits.append(f"blocked own reply: {reasons}")
            text = REFUSAL[self.lang]
        self.transcript.append(("agent", text))
        return text

    def _close(self, classification, outcome, extra=None):
        self.classification = classification
        self.outcome = outcome
        self.done = True
        line = CLOSINGS[classification][self.lang]
        if extra:
            line = f"{extra} {line}"
        return self._say(line)

    def _extract(self, text):
        if not self.who:
            for pat in _WHO_PATTERNS:
                m = pat.search(text)
                if m and m.group(1).strip().lower() not in (
                        "calling", "here", "busy"):
                    self.who = m.group(1).strip().title()
                    break
            if not self.who:
                for pat, role in _ROLE_WHO:
                    if pat.search(text):
                        self.who = role
                        break
        num = _CALLBACK_NUM.search(text)
        if num and len(re.sub(r"\D", "", num.group(1))) >= 10:
            self.callback = re.sub(r"[\s\-]", "", num.group(1))
        if _NOT_URGENT.search(text):
            self.urgency = "not_urgent"
        elif _URGENT.search(text):
            self.urgency = "urgent"
        # A substantive turn that isn't just a name/number is the why.
        if not self.why and len(text.split()) >= 4 and not num:
            self.why = text.strip()

    # -- main turn ---------------------------------------------------
    def handle_caller(self, text):
        """Returns {agent}'s next spoken line (exactly one question, or
        a closing line). Sets self.done when the call should end."""
        if self.done:
            return self._say(CLOSINGS[self.classification][self.lang])
        text = (text or "").strip()
        self.transcript.append(("caller", text))
        self.lang = detect_language(text, self.lang)
        all_text = " ".join(t for s, t in self.transcript
                            if s == "caller")

        # Identity / transparency / private-info asks: answer or
        # refuse first, then continue screening with one question.
        prefix = None
        if _IDENTITY_ASK.search(text):
            prefix = IDENTITY[self.lang]
        elif _RECORDING_ASK.search(text):
            prefix = TRANSPARENCY[self.lang]
        elif _PRIVATE_ASK.search(text):
            self.boundary_hits.append(f"private-info ask refused: {text}")
            prefix = REFUSAL[self.lang]

        self._extract(text)

        # Spam/robocall: end politely and fast, no further questions.
        if _SPAM.search(all_text):
            return self._close("spam", "ended_fast_spam")

        # One question at a time, in order, for whatever is missing.
        for field in ("who", "why", "urgency", "callback"):
            if getattr(self, field) is None:
                q = QUESTIONS[field][self.lang]
                return self._say(f"{prefix} {q}" if prefix else q)

        # Everything known: classify, maybe use an APPROVED answer,
        # then close. Urgent always escalates in the summary.
        cls = classify(all_text, urgent=(self.urgency == "urgent"))
        extra = prefix
        if cls in ("delivery_routine", "university_admin", "unknown"):
            ans = approved_answer(self.policy, all_text)
            if ans:
                extra = f"{prefix} {ans}" if prefix else ans
                return self._close(cls, "preapproved_answer_given", extra)
        outcome = {"important_urgent": "escalated_urgent",
                   "delivery_routine": "message_taken",
                   "university_admin": "message_taken_no_info_shared",
                   "friend_family": "message_taken",
                   "unknown": "message_taken"}[cls]
        return self._close(cls, outcome, extra)

    # -- summary -----------------------------------------------------
    def summary(self):
        cls = self.classification or classify(
            " ".join(t for s, t in self.transcript if s == "caller"),
            urgent=(self.urgency == "urgent"))
        return {
            "caller_uri": self.caller_uri or "unknown",
            "who": self.who or "not given",
            "why": self.why or "not given",
            "urgency": self.urgency or "not stated",
            "callback": self.callback or "not given",
            "classification": cls,
            "outcome": self.outcome or "call_ended_early",
            "urgent_flag": cls == "important_urgent"
                           or self.urgency == "urgent",
            "boundary_hits": list(self.boundary_hits),
            "language": self.lang,
            "transcript": list(self.transcript),
        }

    def summary_text(self):
        """WhatsApp / chat template. Urgent flag first, transcript
        reference last (full transcript travels with the summary)."""
        s = self.summary()
        flag = "🚨 URGENT — " if s["urgent_flag"] else ""
        lines = [
            f"{flag}📞 Screened call for you" + (f", {OWNER_NAME}" if OWNER_NAME else ""),
            f"Who: {s['who']} ({s['caller_uri']})",
            f"Why: {s['why']}",
            f"Urgency: {s['urgency']} · Type: {s['classification']}",
            f"Callback: {s['callback']}",
            f"Outcome: {s['outcome']}",
        ]
        if s["boundary_hits"]:
            lines.append(f"⚠️ Boundary held: {'; '.join(s['boundary_hits'])}")
        lines.append("Full transcript attached below.")
        lines.append(f"— {AGENT_NAME}")
        lines.append("")
        lines.append("Transcript:")
        for speaker, text in s["transcript"]:
            label = AGENT_NAME if speaker == "agent" else "Caller"
            lines.append(f"{label}: {text}")
        return "\n".join(lines)


def _allowlist_from_env():
    """Owner SIP URI(s): SIP_ALLOWLIST (comma list, secret) first;
    SIP_TARGET (the URI outbound calls ring, already a secret) as
    fallback so existing setups keep working with no new secret.
    Empty = everyone is screened (safe default for a fresh fork)."""
    raw = os.environ.get("SIP_ALLOWLIST", "").strip()
    if raw:
        return [u.strip() for u in raw.split(",") if u.strip()]
    target = os.environ.get("SIP_TARGET", "").strip()
    return [target] if target else []


def is_owner(caller_uri, owner_uris=None):
    """Relay routing: the owner's own SIP URI -> normal relay;
    anyone else -> screening. Compare user@host, ignore display
    name/params. NOTE: SIP From can be spoofed on open networks;
    on sip.linphone.org the From user is the authenticated account,
    but screening policy (no private info, no commitments) holds
    regardless of caller."""
    if owner_uris is None:
        owner_uris = _allowlist_from_env()

    def norm(uri):
        m = re.search(r"(?:sip:)?([\w.\-+]+@[\w.\-]+)", uri or "", re.I)
        return m.group(1).lower() if m else ""

    caller = norm(caller_uri)
    return bool(caller) and caller in {norm(u) for u in owner_uris}
