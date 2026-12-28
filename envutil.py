"""Env parsing that treats empty/blank as unset.

GitHub Actions passes unset vars as empty strings when a workflow
does `VAR: ${{ vars.VAR }}`, so os.environ.get("X", "3.0") returns
"" and float("") crashes the runner at import (run 52313107176).
Every numeric/bool/string-with-default env read goes through here.
"""
import os


def env_str(name, default=""):
    value = os.environ.get(name)
    if value is None or not str(value).strip():
        return default
    return str(value).strip()


def env_float(name, default):
    value = os.environ.get(name)
    if value is None or not str(value).strip():
        return float(default)
    try:
        return float(str(value).strip())
    except ValueError:
        return float(default)


def env_int(name, default):
    value = os.environ.get(name)
    if value is None or not str(value).strip():
        return int(default)
    try:
        return int(float(str(value).strip()))
    except ValueError:
        return int(default)


def env_bool(name, default=False):
    value = os.environ.get(name)
    if value is None or not str(value).strip():
        return bool(default)
    return str(value).strip().lower() in ("1", "true", "yes", "on")
