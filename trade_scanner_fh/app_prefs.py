"""The app's saved preferences, read without Qt (9.4.0) — READ ONLY.

The app keeps its menu switches in QSettings("trade_scanner_fh",
"Trade_Scanner_FH"), which on Windows is the registry key
HKCU\\Software\\trade_scanner_fh\\Trade_Scanner_FH (a "group/name" key is the
subkey "group" with the value "name"; booleans are the strings "true" /
"false"). The command line's `refresh` honours the switches the launch
sequence honours (the daily Nasdaq sweep, the rate-limit backoff) without
importing Qt, and never writes them.

Tests: `_BACKEND` is a dict standing in for the registry (the conftest seals
it for every test).
"""
from __future__ import annotations

import sys
from typing import Any, Optional

ORG = "trade_scanner_fh"
APP = "Trade_Scanner_FH"

NASDAQ_AUTO_REFRESH = "menu/nasdaq_auto_refresh"
BACKOFF_ENABLED = "menu/backoff_enabled"

_BACKEND: Optional[dict] = None


def _read_registry(key: str) -> Any:
    import winreg
    group, _sep, name = key.rpartition("/")
    path = f"Software\\{ORG}\\{APP}" + (("\\" + group.replace("/", "\\")) if group else "")
    try:
        with winreg.OpenKey(winreg.HKEY_CURRENT_USER, path) as k:
            value, _kind = winreg.QueryValueEx(k, name)
            return value
    except OSError:
        return None


def value(key: str, default: Any = None) -> Any:
    if _BACKEND is not None:
        return _BACKEND.get(key, default)
    if sys.platform != "win32":
        return default
    try:
        v = _read_registry(key)
    except Exception:
        return default
    return default if v is None else v


def coerce_bool(v: Any, *, default: bool) -> bool:
    """QSettings round-trips bools as 'true' / 'false' strings on Windows."""
    if isinstance(v, bool):
        return v
    if isinstance(v, str):
        s = v.strip().lower()
        if s in ("true", "1", "yes", "on"):
            return True
        if s in ("false", "0", "no", "off"):
            return False
        return default
    if isinstance(v, int):
        return bool(v)
    return default


def flag(key: str, default: bool) -> bool:
    v = value(key, None)
    return default if v is None else coerce_bool(v, default=default)
