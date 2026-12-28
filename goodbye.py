#!/usr/bin/env python3
"""Goodbye detection + sign-off selection for Corry's relay calls.

Hiten's rule (2026-12-27): when he says "bye" / "hanging up for now"
(or Hindi/Hinglish equivalents), Corry ends the call from her side:
play a short unique sign-off, send BYE, status ended. This module is
pure logic (no SIP/network/TTS) so it is fully simulatable offline;
see test_goodbye.py and PRONUNCIATION.md for the integration patches.

Also owns the name-pronunciation rule: his name is "hi-ten"
(हितेन, short i + ten — corrected by Hiten himself 2026-12-28;
NOT "hit-in", NOT "hee-ten"/हीतेन).
  - English TTS input:  write "Hi-ten"  (plain "Hiten" synthesises
    inconsistently as "hit-in"/"hi-then"; "Hi-ten" = "hit-in", wrong.
    "Hi-ten" round-trips as "Hi Ten", PRONUNCIATION.md)
  - Hindi TTS input:    write "हितेन" in Devanagari, --language hi
  - Chat / WhatsApp / logs: always normal spelling "Hiten".
Use phoneticize_for_tts() on any reply text before synthesis.
"""
import random
import re
from dataclasses import dataclass, field

# ------------------------------------------------------------- pronunciation
TTS_NAME_EN = "Hi-ten"     # synthesises as "hi-ten" (whisper round-trip)
TTS_NAME_HI = "हितेन"       # Devanagari, use with --language hi


def phoneticize_for_tts(text, language="en"):
    """Rewrite the name in TTS input so it is spoken "hi-ten" (हितेन).

    language: "hi" (Hindi/Hinglish rendered in Devanagari) -> हितेन;
    anything else -> Hi-ten. Chat text must NOT go through this.
    """
    if not text:
        return text
    if language == "hi":
        text = re.sub(r"\bHiten(?:'s|’s)?\b", TTS_NAME_HI, text)
        return text
    text = re.sub(r"\bHiten(?:'s|’s)\b", TTS_NAME_EN + "'s", text)
    text = re.sub(r"\bHiten\b", TTS_NAME_EN, text)
    return text


# ------------------------------------------------------------------ detector
@dataclass
class GoodbyeResult:
    is_goodbye: bool
    confidence: float = 0.0        # 0..1
    matched: str = ""              # phrase that matched
    category: str = ""             # en | hinglish | hindi
    has_task: bool = False         # goodbye + a task in the same breath
    remainder: str = ""            # text outside the goodbye phrase
    language: str = "en"           # en | hi (for sign-off choice)
    reason: str = ""

    def as_dict(self):
        return dict(self.__dict__)


# Strong closers: unambiguous hang-up intent wherever they appear.
_STRONG = [
    # English
    (r"\bgood\s?bye\b", "en", 0.97),
    (r"\bhanging up\b", "en", 0.97),
    (r"\bhang up\b", "en", 0.95),
    (r"\bi'?m hanging up\b", "en", 0.97),
    (r"\bbye+\b", "en", 0.92),            # bye / byee (word-bounded)
    (r"\bbye\s+bye\b", "en", 0.97),
    (r"\bgotta go\b", "en", 0.88),
    (r"\bi (have|need) to go\b", "en", 0.85),
    (r"\bthat'?s all for now\b", "en", 0.85),
    # Hinglish (roman)
    (r"\b(chal|chalo|theek hai|ok|okay|acha|accha)\s+bye\b", "hinglish", 0.97),
    (r"\bphone\s+rakh(ta|ti| raha| rahi)\s+(hoon|hu|hun)\b", "hinglish", 0.97),
    (r"\brakh(ta|ti)\s+(hoon|hu|hun)\s+phone\b", "hinglish", 0.97),
    (r"\bcall\s+rakh(ta|ti)\s+(hoon|hu|hun)\b", "hinglish", 0.95),
    (r"\bab\s+rakh(ta|ti)\s+(hoon|hu|hun)\b", "hinglish", 0.92),
    (r"\b(chalo|chal|theek hai)\s+rakh(ta|ti)\s+(hoon|hu|hun)\b", "hinglish", 0.95),
    (r"\balvida\b", "hinglish", 0.95),
    # Hindi (Devanagari)
    (r"अलविदा", "hindi", 0.97),
    (r"फोन\s+रख(ता|ती| रहा| रही)\s+(हूँ|हूं)", "hindi", 0.97),
    (r"रख(ता|ती)\s+(हूँ|हूं)\s+फोन", "hindi", 0.97),
    (r"(चलो|ठीक है|अब)\s+रख(ता|ती)\s+(हूँ|हूं)", "hindi", 0.95),
    (r"गुडबाय|गुड बाय", "hindi", 0.95),
    (r"\bबाय\b", "hindi", 0.9),
]

# Soft closers: hang-up intent only as a closing (end of utterance, or
# paired with a strong closer). With a future time/topic they are a
# PLAN, not a hang-up: "kal baat karte hain" / "we'll talk later
# about the sheet" must NOT end the call. Decision documented in
# PRONUNCIATION.md.
_SOFT = [
    (r"\btalk (to you )?later\b", "en", 0.85),
    (r"\bcatch you later\b", "en", 0.85),
    (r"\bbaad mein baat karte hain\b", "hinglish", 0.88),
    (r"\bbaad me baat karte hai\b", "hinglish", 0.88),
    (r"बाद में बात करते हैं", "hindi", 0.9),
    (r"चलो बाद में बात करते हैं", "hindi", 0.93),
    (r"\bchalo baad mein baat karte hain\b", "hinglish", 0.93),
]

# Guards: never a goodbye even if a pattern above fires.
_GUARDS = [
    r"\bby the way\b",                       # not "bye"
    r"\bbuy\b",                              # homophone, shopping
    r"\b(nearby|standby|bye-?laws?|goodbye kiss)\b",
    r"\b(he|she|they|usne|woh|wo)\s+(said|bola|boli|kaha|kahi)\b.*\b(bye|alvida)\b",
    r"\b(said|bola|kaha)\s+(bye|alvida)\b",  # reported speech
    r"\b(bye|alvida)\s+(bola|boli|kaha|kahi)\b",  # "usne bye bola tha"
]
# Future-plan markers that demote a soft closer to a plan.
_PLAN_MARKERS = re.compile(
    r"\b(kal|parso|shaam ko|subah|raat ko|tomorrow|tonight|"
    r"next week|about|regarding|sheet|meeting)\b|कल|परसों|शाम को|सुबह",
    re.I)
# Task markers: goodbye combined with an instruction to still do.
_TASK_MARKERS = re.compile(
    r"\b(bhej|bhejna|kar dena|karna|check|dekh|bata|remind|"
    r"send|do it|please|kal|tomorrow)\b|भेज|कर देना|बता|देख",
    re.I)


def _normalize(text):
    t = (text or "").strip().lower()
    t = t.replace("’", "'")
    t = re.sub(r"[.!?…]+$", "", t).strip()
    return t


def detect_goodbye(text, language=None):
    """Detect hang-up intent in one transcript utterance.

    Returns GoodbyeResult. is_goodbye True only at confidence >= 0.8.
    has_task/remainder let the caller acknowledge a task bundled with
    the goodbye ("bye, aur kal sheet bhej dena") before ending.
    """
    raw = (text or "").strip()
    t = _normalize(raw)
    lang = "hi" if (language == "hi" or re.search(r"[ऀ-ॿ]", raw)
                    or re.search(r"\b(rakhta|rakhti|baat karte|chalo|"
                                 r"alvida|theek hai)\b", t)) else "en"
    if not t:
        return GoodbyeResult(False, language=lang, reason="empty")
    for guard in _GUARDS:
        if re.search(guard, t):
            # "by the way, bye" still counts: guard only wins if no
            # separate strong closer exists outside the guard span.
            rest = re.sub(guard, " ", t)
            if not any(re.search(p, rest) for p, _, _ in _STRONG):
                return GoodbyeResult(False, language=lang,
                                     reason=f"guard:{guard}")
            t = rest

    best = None  # (confidence, matched, category, span)
    for pattern, cat, conf in _STRONG:
        m = re.search(pattern, t)
        if m and (best is None or conf > best[0]):
            best = (conf, m.group(0), cat, m.span())
    if best is None:
        for pattern, cat, conf in _SOFT:
            m = re.search(pattern, t)
            if not m:
                continue
            tail = t[m.end():].strip(" ,")
            # Soft closer counts only at the end, and not as a plan.
            if tail or _PLAN_MARKERS.search(t):
                continue
            if best is None or conf > best[0]:
                best = (conf, m.group(0), cat, m.span())
    if best is None:
        return GoodbyeResult(False, language=lang, reason="no match")

    conf, matched, cat, (s, e) = best
    remainder = (t[:s] + " " + t[e:]).strip(" ,")
    remainder = re.sub(r"\s+", " ", remainder)
    # Filler-only remainder ("ok", "chal", "theek hai") is not a task.
    filler = re.fullmatch(
        r"(ok|okay|chal|chalo|theek hai|acha|accha|haan|yes|"
        r"ठीक है|चलो|हाँ|aur|and)?", remainder)
    has_task = bool(remainder and not filler
                    and _TASK_MARKERS.search(remainder))
    return GoodbyeResult(
        is_goodbye=conf >= 0.8, confidence=conf, matched=matched,
        category=cat, has_task=has_task, remainder=remainder,
        language=lang,
        reason="strong" if conf >= 0.9 else "soft-closing")


# ----------------------------------------------------------------- sign-offs
# Unique lines, never the same twice in a row (pick_signoff exclude=).
# "tts" is what goes to synthesis (name phoneticised); "chat" is the
# normal-spelling version for chat/WhatsApp. WAVs pre-rendered:
# signoff-{en,hi}-1..6.wav (8k) + signoff48-{en,hi}-1..6.wav (48k).
SIGNOFFS = {
    "en": [
        {"tts": "Bye Hi-ten! Talk soon.", "chat": "Bye Hiten! Talk soon."},
        {"tts": "Okay Hi-ten, hanging up. Take care!",
         "chat": "Okay Hiten, hanging up. Take care!"},
        {"tts": "Got it, bye for now Hi-ten.",
         "chat": "Got it, bye for now Hiten."},
        {"tts": "Alright Hi-ten, call me anytime. Bye!",
         "chat": "Alright Hiten, call me anytime. Bye!"},
        {"tts": "Done, ending the call. Bye Hi-ten!",
         "chat": "Done, ending the call. Bye Hiten!"},
        {"tts": "Sure thing. Bye Hi-ten, see you soon!",
         "chat": "Sure thing. Bye Hiten, see you soon!"},
    ],
    "hi": [  # Devanagari TTS (--language hi), name हितेन
        {"tts": "ठीक है हितेन, फोन रखती हूँ। बाय!",
         "chat": "Theek hai Hiten, phone rakhti hoon. Bye!"},
        {"tts": "चलो हितेन, बाद में बात करते हैं। बाय!",
         "chat": "Chalo Hiten, baad mein baat karte hain. Bye!"},
        {"tts": "समझ गई हितेन, कॉल खत्म करती हूँ। अलविदा!",
         "chat": "Samajh gayi Hiten, call khatam karti hoon. Alvida!"},
        {"tts": "ठीक है, रखती हूँ हितेन। अपना ध्यान रखना!",
         "chat": "Theek hai, rakhti hoon Hiten. Apna dhyaan rakhna!"},
        {"tts": "हो गया हितेन, बाय! ज़रूरत हो तो कॉल कर देना।",
         "chat": "Ho gaya Hiten, bye! Zaroorat ho to call kar dena."},
        {"tts": "चलो ठीक है हितेन, फिर बात होगी। बाय बाय!",
         "chat": "Chalo theek hai Hiten, phir baat hogi. Bye bye!"},
    ],
}


def pick_signoff(language="en", exclude=None, rng=None):
    """Pick a sign-off (never repeating `exclude` index back-to-back).

    Returns dict: index, tts, chat, wav (8k), wav48.
    """
    lang = "hi" if language == "hi" else "en"
    options = [i for i in range(len(SIGNOFFS[lang])) if i != exclude]
    idx = (rng or random).choice(options)
    line = SIGNOFFS[lang][idx]
    return {"index": idx, "language": lang, "tts": line["tts"],
            "chat": line["chat"],
            "wav": f"signoff-{lang}-{idx + 1}.wav",
            "wav48": f"signoff48-{lang}-{idx + 1}.wav"}


if __name__ == "__main__":  # manual check: python3 goodbye.py "chal bye"
    import sys
    print(detect_goodbye(" ".join(sys.argv[1:])).as_dict())
