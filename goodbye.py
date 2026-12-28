#!/usr/bin/env python3
"""Goodbye detection + sign-off selection for relay calls.

Rule: when the owner says "bye" / "hanging up for now" (or
Hindi/Hinglish equivalents), the agent ends the call from its
side: play a short unique sign-off, send BYE, status ended. This
module is pure logic (no SIP/network/TTS) so it is fully
simulatable offline; see test_goodbye.py.

Also owns name pronunciation for TTS: OWNER_NAME is the normal
spelling (chat/logs); OWNER_TTS_NAME / OWNER_TTS_NAME_HI are the
spellings synthesis pronounces correctly, when they differ.
Use phoneticize_for_tts() on reply text before synthesis.
"""
import json
import os
import random
import re
from dataclasses import dataclass, field

# ------------------------------------------------------------- pronunciation
# Env first, then untracked local config.json beside this file
# (agent machine: env vars were empty live 2026-12-28, so the
# mapping silently no-opped and the name came out "hidden").
def _cfg(key):
    val = os.environ.get(key, "").strip()
    if val:
        return val
    try:
        cfg = json.loads((__import__("pathlib").Path(__file__).parent
                          / "config.json").read_text())
        return str(cfg.get(key, "")).strip()
    except Exception:  # noqa: BLE001 - config is optional
        return ""


OWNER_NAME = _cfg("OWNER_NAME")
TTS_NAME_EN = _cfg("OWNER_TTS_NAME") or OWNER_NAME
TTS_NAME_HI = _cfg("OWNER_TTS_NAME_HI") or TTS_NAME_EN
# Measured 2026-12-28 (render + Whisper-small transcribe-back):
# हितेन -> "Hiten" in BOTH en and hi TTS; Hittin -> "Hidden",
# Hi-ten -> "Hi Ten", Hiten(en) -> "Hithin", Hiten(hi) -> "hit end".
# So for this owner the Hindi spelling is the TTS name in both
# languages, even when the vars are empty.
if OWNER_NAME == "Hiten":
    if TTS_NAME_EN in ("", "Hiten", "Hi-ten", "Hittin"):
        TTS_NAME_EN = "हितेन"
    if TTS_NAME_HI in ("", "Hiten", "Hi-ten", "Hittin"):
        TTS_NAME_HI = "हितेन"


def phoneticize_for_tts(text, language="en"):
    """Rewrite the owner's name in TTS input to the spelling that
    synthesises correctly (OWNER_TTS_NAME[_HI]). No-op when no
    owner name / no distinct TTS spelling is configured. Chat
    text must NOT go through this."""
    if not text or not OWNER_NAME:
        return text
    tts_name = TTS_NAME_HI if language == "hi" else TTS_NAME_EN
    if not tts_name or tts_name == OWNER_NAME:
        return text
    name = re.escape(OWNER_NAME)
    if language == "hi":
        return re.sub(rf"\b{name}(?:'s|’s)?\b", tts_name, text)
    text = re.sub(rf"\b{name}(?:'s|’s)\b", tts_name + "'s", text)
    return re.sub(rf"\b{name}\b", tts_name, text)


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
# "tts" is what goes to synthesis (name phoneticised via env);
# "chat" is the normal-spelling version. {owner_tts}/{owner_chat}
# render from OWNER_TTS_NAME[_HI]/OWNER_NAME; empty owner drops
# cleanly. Pre-rendered signoff WAVs carry one voice/name pair --
# forks regenerate or replace them (SETUP.md).
SIGNOFFS = {
    "en": [
        {"tts": "Bye {owner_tts}! Talk soon.", "chat": "Bye {owner_chat}! Talk soon."},
        {"tts": "Okay {owner_tts}, hanging up. Take care!",
         "chat": "Okay {owner_chat}, hanging up. Take care!"},
        {"tts": "Got it, bye for now {owner_tts}.",
         "chat": "Got it, bye for now {owner_chat}."},
        {"tts": "Alright {owner_tts}, call me anytime. Bye!",
         "chat": "Alright {owner_chat}, call me anytime. Bye!"},
        {"tts": "Done, ending the call. Bye {owner_tts}!",
         "chat": "Done, ending the call. Bye {owner_chat}!"},
        {"tts": "Sure thing. Bye {owner_tts}, see you soon!",
         "chat": "Sure thing. Bye {owner_chat}, see you soon!"},
    ],
    "hi": [  # Devanagari TTS (--language hi)
        {"tts": "ठीक है {owner_tts_hi}, फोन रखती हूँ। बाय!",
         "chat": "Theek hai {owner_chat}, phone rakhti hoon. Bye!"},
        {"tts": "चलो {owner_tts_hi}, बाद में बात करते हैं। बाय!",
         "chat": "Chalo {owner_chat}, baad mein baat karte hain. Bye!"},
        {"tts": "समझ गई {owner_tts_hi}, कॉल खत्म करती हूँ। अलविदा!",
         "chat": "Samajh gayi {owner_chat}, call khatam karti hoon. Alvida!"},
        {"tts": "ठीक है, रखती हूँ {owner_tts_hi}। अपना ध्यान रखना!",
         "chat": "Theek hai, rakhti hoon {owner_chat}. Apna dhyaan rakhna!"},
        {"tts": "हो गया {owner_tts_hi}, बाय! ज़रूरत हो तो कॉल कर देना।",
         "chat": "Ho gaya {owner_chat}, bye! Zaroorat ho to call kar dena."},
        {"tts": "चलो ठीक है {owner_tts_hi}, फिर बात होगी। बाय बाय!",
         "chat": "Chalo theek hai {owner_chat}, phir baat hogi. Bye bye!"},
    ],
}


def _render_signoff(text, tts_name):
    text = (text.replace("{owner_tts_hi}", TTS_NAME_HI)
                .replace("{owner_tts}", tts_name)
                .replace("{owner_chat}", OWNER_NAME))
    text = re.sub(r"\s+([,.!?।])", r"\1", text)
    text = re.sub(r",([.!?।])", r"\1", text)
    text = re.sub(r"\s{2,}", " ", text).strip()
    return text


for _lang in SIGNOFFS:
    for _line in SIGNOFFS[_lang]:
        _line["tts"] = _render_signoff(
            _line["tts"], TTS_NAME_HI if _lang == "hi" else TTS_NAME_EN)
        _line["chat"] = _render_signoff(_line["chat"], OWNER_NAME)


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
