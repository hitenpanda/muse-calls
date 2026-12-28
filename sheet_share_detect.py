#!/usr/bin/env python3
"""Detect NEW Google Sheets share emails; never calls anyone itself.

Input: Gmail +triage JSON ({"messages":[{id,from,subject,snippet,...}]})
from stdin or a file. State: a seen-file JSON list of
{"id","title","ts"} already handled, so each share alerts once.

A message counts ONLY if ALL hold:
  - sender contains drive-shares-dm-noreply@google.com
  - it is a SPREADSHEET share: subject starts "Spreadsheet shared
    with you:" or snippet says "shared a spreadsheet" /
    "following spreadsheet". Docs/Slides/Forms/folder shares ignored.
  - its message id is not in the seen file (dedupe by id)
  - same spreadsheet title was not already alerted in this batch or
    in the seen file within 24h (Google re-sends on every permission
    change — e.g. 4 mails for one sheet on 2026-11-03)

Output: JSON {"new_shares":[{id,title,sharer,subject,
dispatch_command,spoken_line}], "ignored":[{id,reason}]}
dispatch_command is CONSTRUCTED ONLY — the agent runs it (after
starting the watcher plan in CALLME.md); this script never calls,
never touches Gmail, never opens the sheet.

Usage:
  ... +triage ... | python3 sheet_share_detect.py --seen <seen.json>
  python3 sheet_share_detect.py --seen <seen.json> --commit < triage.json
      (--commit appends new_shares + ignored ids to the seen file)
  python3 sheet_share_detect.py --self-test   # fixture dry-run, no I/O
First run ever (seen file missing): agent must seed with --commit
and NOT call for those — they are backlog, not new shares.
"""
import argparse
import json
import os
import re
import secrets
import string
import sys
import time

SENDER = "drive-shares-dm-noreply@google.com"
TITLE_RE = re.compile(r"Spreadsheet shared with you:\s*[‘'\"](.+?)[’'\"]")
SHARER_RE = re.compile(r'^"?(.+?)\s*\(via Google Sheets\)')
DEDUP_WINDOW_S = 24 * 3600


def is_spreadsheet_share(msg):
    subject = msg.get("subject") or ""
    snippet = msg.get("snippet") or ""
    if subject.startswith("Spreadsheet shared with you:"):
        return True
    return ("shared a spreadsheet" in snippet
            or "following spreadsheet" in snippet)


def detect(messages, seen, now=None):
    now = now or time.time()
    seen_ids = {e["id"] for e in seen}
    recent_titles = {e["title"].strip().lower() for e in seen
                     if e.get("title") and now - e.get("ts", 0) < DEDUP_WINDOW_S}
    new, ignored = [], []
    for msg in messages:
        mid = msg.get("id") or ""
        sender = msg.get("from") or ""
        subject = msg.get("subject") or ""
        if SENDER not in sender:
            ignored.append({"id": mid, "reason": "not a Drive share sender"})
            continue
        if not is_spreadsheet_share(msg):
            ignored.append({"id": mid, "reason": "not a spreadsheet share (Doc/other)"})
            continue
        if mid in seen_ids:
            ignored.append({"id": mid, "reason": "duplicate message id (already seen)"})
            continue
        m = TITLE_RE.search(subject)
        title = m.group(1).strip() if m else subject.strip()
        if title.lower() in recent_titles:
            ignored.append({"id": mid, "reason": f"same sheet already alerted <24h: {title}"})
            continue
        sm = SHARER_RE.search(sender)
        sharer = sm.group(1).strip() if sm else "Someone"
        session = "out-" + "".join(
            secrets.choice(string.ascii_lowercase + string.digits)
            for _ in range(6))
        owner_tts = (os.environ.get("OWNER_TTS_NAME_HI", "").strip()
                     or os.environ.get("OWNER_TTS_NAME", "").strip()
                     or os.environ.get("OWNER_NAME", "").strip())
        greeting_line = (
            (f"{owner_tts}, " if owner_tts else "")
            + f"{sharer} ne ek Google Sheet share ki hai: "
            f"{title}. Main sheet abhi kholi nahi hai. "
            "Batao, is par kya karna hai?")
        new.append({
            "id": mid, "title": title, "sharer": sharer, "subject": subject,
            "session": session,
            "dispatch_command": (
                f'python3 dial_fast.py {session} '
                f'--greeting-text "{greeting_line}" '
                '--greeting-language hi'),
            "watcher_command": f"python3 watch_turn.py {session} 1",
            "spoken_line": greeting_line,
        })
        recent_titles.add(title.lower())
        seen_ids.add(mid)
    return {"new_shares": new, "ignored": ignored}


FIXTURE = [
    # 1. genuine new spreadsheet share -> alert
    {"id": "fix001", "from": '"Siddesh (via Google Sheets)" <drive-shares-dm-noreply@google.com>',
     "subject": "Spreadsheet shared with you: ‘Attendance Dec’",
     "snippet": "Siddesh shared a spreadsheet Siddesh has invited you to edit the following spreadsheet: Attendance Dec"},
    # 2. same sheet re-shared minutes later, new id -> duplicate title, ignore
    {"id": "fix002", "from": '"Siddesh (via Google Sheets)" <drive-shares-dm-noreply@google.com>',
     "subject": "Spreadsheet shared with you: ‘Attendance Dec’",
     "snippet": "Siddesh shared a spreadsheet Siddesh has invited you to view the following spreadsheet: Attendance Dec"},
    # 3. Google Doc share -> ignore
    {"id": "fix003", "from": '"Priya (via Google Docs)" <drive-shares-dm-noreply@google.com>',
     "subject": "Document shared with you: ‘Fest Plan’",
     "snippet": "Priya shared a document Priya has invited you to edit the following document: Fest Plan"},
    # 4. already-seen spreadsheet share -> dedupe by id
    {"id": "fix004", "from": '"Event (via Google Sheets)" <drive-shares-dm-noreply@google.com>',
     "subject": "Spreadsheet shared with you: ‘MASTER DATA’",
     "snippet": "Event shared a spreadsheet Event has invited you to edit the following spreadsheet: MASTER DATA"},
    # 5. unrelated sender mentioning a spreadsheet -> ignore
    {"id": "fix005", "from": "newsletter@example.com",
     "subject": "Spreadsheet shared with you: ‘Fake’",
     "snippet": "shared a spreadsheet"},
    # 6. second genuine sheet -> alert
    {"id": "fix006", "from": '"Aman (via Google Sheets)" <drive-shares-dm-noreply@google.com>',
     "subject": "Spreadsheet shared with you: ‘Budget 2027’",
     "snippet": "Aman shared a spreadsheet Aman has invited you to edit the following spreadsheet: Budget 2027"},
]


def self_test():
    seen = [{"id": "fix004", "title": "MASTER DATA", "ts": time.time() - 3600}]
    result = detect(FIXTURE, seen)
    print(json.dumps(result, indent=2, ensure_ascii=False))
    new_ids = [s["id"] for s in result["new_shares"]]
    reasons = {i["id"]: i["reason"] for i in result["ignored"]}
    assert new_ids == ["fix001", "fix006"], new_ids
    assert "same sheet" in reasons["fix002"], reasons
    assert "not a spreadsheet" in reasons["fix003"], reasons
    assert "duplicate message id" in reasons["fix004"], reasons
    assert "not a Drive share sender" in reasons["fix005"], reasons
    for s in result["new_shares"]:
        assert s["session"] in s["dispatch_command"]
        assert "dial_fast.py" in s["dispatch_command"]
    # second pass with committed state: nothing new (full dedupe)
    seen2 = seen + [{"id": s["id"], "title": s["title"], "ts": time.time()}
                    for s in result["new_shares"]]
    again = detect(FIXTURE, seen2)
    assert again["new_shares"] == [], again
    print("SELF-TEST PASS: 2 alerts (fix001, fix006); ignored duplicate-title, "
          "Doc share, seen id, wrong sender; re-run alerts nothing. "
          "Dispatch commands constructed only — no call made.")
    return 0


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--seen", help="path to seen-state JSON")
    ap.add_argument("--commit", action="store_true",
                    help="append handled ids to the seen file")
    ap.add_argument("--self-test", action="store_true")
    args = ap.parse_args()
    if args.self_test:
        return self_test()
    seen = []
    if args.seen and os.path.exists(args.seen):
        with open(args.seen) as f:
            seen = json.load(f)
    raw = sys.stdin.read().strip()
    # +triage prints plain text ("No messages found...") / nothing on
    # zero matches instead of JSON — that means zero shares, not error.
    try:
        data = json.loads(raw) if raw else {}
    except json.JSONDecodeError:
        data = {}
    result = detect(data.get("messages") or [], seen)
    print(json.dumps(result, indent=2, ensure_ascii=False))
    if args.commit and args.seen:
        now = time.time()
        handled = [{"id": s["id"], "title": s["title"], "ts": now}
                   for s in result["new_shares"]]
        handled += [{"id": i["id"], "title": "", "ts": now}
                    for i in result["ignored"] if i["id"]]
        os.makedirs(os.path.dirname(os.path.abspath(args.seen)), exist_ok=True)
        with open(args.seen, "w") as f:
            json.dump(seen + handled, f, indent=2)
    return 0


if __name__ == "__main__":
    sys.exit(main())
