#!/usr/bin/env python3
"""Mid-call live checks — each prints ONE short spoken-style
line in English + Hinglish, each designed to finish in <5s so the owner
is never left in silence. Run during a call, then speak the line that
matches his language via watch_turn.py --send-reply (see CALLME.md).

Usage:
  python3 midcall_check.py usage
  python3 midcall_check.py time
  python3 midcall_check.py gmail "<gmail search query>"
  python3 midcall_check.py gmail            # unread inbox count

Sources (discovered, not invented):
  usage -> `subscription-status status` (/opt/hatch/bin, ~0.3s)
  gmail -> /opt/hatch/bin/hatch_gws_cli gmail +triage (read-only)
  time  -> local clock, Asia/Calcutta
Never modifies mail. On any failure prints a short honest fallback
line instead of raising, so the call never stalls on an exception.
"""
import datetime
import json
import os
import re
import subprocess
import sys
from envutil import env_int, env_str

_TZ_OFFSET_MIN = env_int("LOCAL_TZ_OFFSET_MIN", 330)
_TZ_LABEL = env_str("LOCAL_TZ_LABEL", "IST")
LOCAL_TZ = datetime.timezone(datetime.timedelta(minutes=_TZ_OFFSET_MIN), _TZ_LABEL)
USAGE_CMD = env_str("USAGE_STATUS_CMD", "subscription-status")
GWS_CLI = env_str("HATCH_GWS_CLI", "/opt/hatch/bin/hatch_gws_cli")
AGENT_NAME = os.environ.get("AGENT_NAME", "").strip() or "Muse"

TIMEOUT = 4.5  # seconds, hard cap per check


def run(cmd):
    return subprocess.run(cmd, capture_output=True, text=True,
                          timeout=TIMEOUT).stdout


def check_usage():
    out = run([USAGE_CMD, "status"])
    m = re.search(r"Usage:\s*(\d+)%", out)
    reset = re.search(r"resets\s+(.+)", out)
    if not m:
        raise ValueError(f"unparseable usage output: {out[:120]!r}")
    used = int(m.group(1))
    left = 100 - used
    reset_txt = reset.group(1).strip() if reset else ""
    en = f"{AGENT_NAME} usage is {used} percent, {left} percent left"
    hi = f"{AGENT_NAME} usage {used} percent hai, {left} percent bacha hai"
    if reset_txt:
        en += f", resets {reset_txt}"
        hi += f", reset {reset_txt} par"
    return en + ".", hi + "."


def check_time():
    now = datetime.datetime.now(LOCAL_TZ)
    clock = now.strftime("%I:%M %p").lstrip("0")
    day = now.strftime("%A, %d %B")
    return (f"It's {clock} {_TZ_LABEL}, {day}.",
            f"Abhi {clock} baje hain, {day}.")


def check_gmail(query):
    cmd = [GWS_CLI, "gmail", "+triage",
           "--max", "5", "--format", "json"]
    if query:
        cmd += ["--query", query]
    data = json.loads(run(cmd))
    msgs = data.get("messages") or []
    if not msgs:
        return ("No matching mail found.",
                "Us topic par koi mail nahi mili.")
    top = (msgs[0].get("subject") or "no subject").strip()
    n = len(msgs)
    en = f"Found {n} matching mail{'s' if n > 1 else ''}. Latest: {top}."
    hi = f"{n} mail mili. Sabse latest: {top}."
    return en, hi


def main():
    if len(sys.argv) < 2 or sys.argv[1] not in ("usage", "time", "gmail"):
        print(__doc__)
        return 2
    kind = sys.argv[1]
    try:
        if kind == "usage":
            en, hi = check_usage()
        elif kind == "time":
            en, hi = check_time()
        else:
            en, hi = check_gmail(" ".join(sys.argv[2:]))
    except Exception as exc:  # noqa: BLE001 - call must not stall
        print(f"EN: Ek second, woh check abhi fail ho gaya — main dobara dekhti hoon.")
        print(f"HI: Ek second, woh check abhi fail ho gaya — main dobara dekhti hoon.")
        print(f"(error: {type(exc).__name__}: {exc})", file=sys.stderr)
        return 1
    print(f"EN: {en}")
    print(f"HI: {hi}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
