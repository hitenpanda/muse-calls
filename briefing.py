#!/usr/bin/env python3
"""Morning Jarvis briefing builder.

Agent-driven: the agent fills a JSON with live items (Gmail, usage, etc.),
this produces (a) a natural Hinglish spoken script for the 10am call
(< ~45s before the closing question) and (b) a short WhatsApp version.

Usage:
  python3 briefing.py items.json [--out-prefix briefing-today]
  python3 briefing.py --sample          # dry-run with sample data

Input JSON shape:
{
  "date_label": "Monday, 28 December",          // optional, computed if absent
  "items": [                                     // grouped, most important first
    {"group": "University", "text": "Semester fee ki last date kal hai"},
    {"group": "Travel", "text": "Kalka train confirmed hai, Friday subah"}
  ],
  "usage_percent_used": 7,                       // optional
  "usage_reset": "3 January, raat 12:02",        // optional
  "reel_url": "https://www.instagram.com/reel/..." // optional, daily reel
}
Empty items -> quiet-day script. Output: <prefix>.spoken.txt,
<prefix>.whatsapp.txt, and prints both.
"""
import argparse
import datetime
import os
import re
import json
import random
import sys

# Names from env (OWNER_NAME / OWNER_TTS_NAME / AGENT_NAME); spoken
# script is TTS input so it uses the TTS spelling. Generic defaults
# omit the owner name cleanly.
OWNER_TTS_NAME = (os.environ.get("OWNER_TTS_NAME", "").strip()
                  or os.environ.get("OWNER_NAME", "").strip())
AGENT_NAME = os.environ.get("AGENT_NAME", "").strip() or "Muse"
NOTIFY_CHANNEL = os.environ.get("NOTIFY_CHANNEL", "chat").strip() or "chat"


def _render(text):
    text = (text.replace("{owner}", OWNER_TTS_NAME)
                .replace("{agent}", AGENT_NAME))
    text = re.sub(r"\s+([,.!?])", r"\1", text)
    text = re.sub(r",([.!?])", r"\1", text)
    return re.sub(r"\s{2,}", " ", text).strip()


GREETINGS = [_render(g) for g in [
    "Good morning {owner}! Main {agent}. Chai ho gayi? Aaj ka din shuru karte hain.",
    "Subah bakhair {owner}, {agent} yahan hai. Kal ka din gaya, aaj fresh start hai.",
    "Morning {owner}! {agent} bol rahi hoon. Aaj ke liye ready ho?",
    "Hello {owner}, good morning. Main {agent}, tumhari subah ki briefing lekar aayi hoon.",
    "Uth gaye {owner}? {agent} here. Aaj kuch bada karte hain.",
    "Good morning, {owner}. {agent} speaking — pehle briefing, phir action.",
]]

GROUP_INTROS = {
    "University": "University se",
    "Travel": "Travel mein",
    "Courses": "Courses mein",
    "Orders": "Orders mein",
}
DEFAULT_INTRO = "Ek update hai"

QUESTION = _render("Toh batao {owner}, aaj sabse pehle kya karein?")


def spoken_script(data):
    lines = []
    greeting = data.get("greeting") or random.choice(GREETINGS)
    date_label = data.get("date_label") or datetime.date.today().strftime("%A, %d %B")
    lines.append(f"{greeting} Aaj {date_label} hai.")

    items = data.get("items") or []
    if not items:
        lines.append("Aaj inbox bilkul shaant hai — university, travel, courses, "
                     "orders, kuch urgent nahi. Din tumhara hai.")
    else:
        # Group preserving order, cap at 4 spoken items: greeting +
        # items + usage + reel + closing question must stay < ~45s
        # total (the call auto-plays a greeting before this script).
        groups = {}
        for it in items[:4]:
            groups.setdefault(it.get("group", ""), []).append(it["text"].rstrip("."))
        for group, texts in groups.items():
            intro = GROUP_INTROS.get(group, DEFAULT_INTRO)
            lines.append(f"{intro}: " + "; ".join(texts) + ".")
        if len(items) > 4:
            lines.append(f"Aur {len(items) - 4} chhoti updates {NOTIFY_CHANNEL} par bhej di hain.")

    used = data.get("usage_percent_used")
    if used is not None:
        left = 100 - used
        reset = data.get("usage_reset")
        line = f"{AGENT_NAME} usage sirf {used} percent hai, {left} percent bacha hai"
        if reset:
            line += f", reset {reset} par"
        lines.append(line + ".")

    if data.get("reel_url"):
        lines.append(f"Aur haan, aaj ki reel dekhna mat bhoolna — link {NOTIFY_CHANNEL} par hai. "
                     "Dekh kar 'watched' reply kar dena.")

    lines.append(QUESTION)
    return " ".join(lines)


def whatsapp_text(data):
    date_label = data.get("date_label") or datetime.date.today().strftime("%A, %d %B")
    lines = [f"☀️ Morning briefing — {date_label}"]
    items = data.get("items") or []
    if not items:
        lines.append("Inbox shaant hai. University / travel / courses / orders — kuch urgent nahi.")
    else:
        current = None
        for it in items:
            group = it.get("group", "Update")
            if group != current:
                lines.append(f"\n*{group}*")
                current = group
            lines.append(f"• {it['text']}")
    used = data.get("usage_percent_used")
    if used is not None:
        line = f"\n{AGENT_NAME} usage: {used}% used, {100 - used}% left"
        if data.get("usage_reset"):
            line += f" (reset {data['usage_reset']})"
        lines.append(line)
    if data.get("reel_url"):
        lines.append(f"\n🎬 Aaj ki reel: {data['reel_url']}\nDekh kar 'watched' reply karo.")
    lines.append("\nToh, aaj sabse pehle kya karein?")
    return "\n".join(lines)


SAMPLE = {
    "date_label": "Monday, 28 December",
    "items": [
        {"group": "University", "text": "Semester fee ki last date kal hai, online portal se bhar sakte ho"},
        {"group": "Travel", "text": "Morning train confirmed hai, window seat mili hai"},
        {"group": "Courses", "text": "Online course ka naya lecture aa gaya hai"},
        {"group": "Orders", "text": "Tumhara delivery order out for delivery hai"},
    ],
    "usage_percent_used": 7,
    "usage_reset": "3 January, raat 12:02",
    "reel_url": "https://example.com/reel",
}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("items_json", nargs="?")
    ap.add_argument("--sample", action="store_true")
    ap.add_argument("--out-prefix", default="briefing-today")
    args = ap.parse_args()

    if args.sample:
        data = SAMPLE
    elif args.items_json:
        with open(args.items_json) as f:
            data = json.load(f)
    else:
        ap.error("give items.json or --sample")

    spoken = spoken_script(data)
    whats = whatsapp_text(data)
    words = len(spoken.split())
    # ~2.4 words/sec spoken Hinglish -> seconds estimate
    est = round(words / 2.4)

    with open(f"{args.out_prefix}.spoken.txt", "w") as f:
        f.write(spoken + "\n")
    with open(f"{args.out_prefix}.whatsapp.txt", "w") as f:
        f.write(whats + "\n")

    print(f"--- SPOKEN (~{est}s, {words} words) ---")
    print(spoken)
    print("\n--- WHATSAPP ---")
    print(whats)
    if est > 60:
        print("\nWARNING: spoken script over ~60s — trim items.", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
