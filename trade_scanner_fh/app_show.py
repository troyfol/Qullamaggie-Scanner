"""Bring the open app forward (10.0.0) - Qt-free.

A scheduled refresh opens the app minimized and leaves it there, so in the
morning it is running with no window in sight. Starting it again (the desktop
shortcut) must then show that copy, not say "already running". The second
start leaves a file; the open app looks for it twice a second, removes it and
comes forward (`MainWindow._bring_forward`).
"""
from __future__ import annotations

import sys
import time
from pathlib import Path

SHOW_FILE = "app_show.request"
ANSWER_SEC = 8.0                 # the open app answers within its timer's half second
ASFW_ANY = -1


def _path() -> Path:
    from . import config
    return Path(config.DATA_DIR) / SHOW_FILE


def _let_it_come_forward() -> None:
    """Windows lets only the program in use bring a window forward; the one
    just started by a click is that, and may pass it on."""
    if sys.platform != "win32":
        return
    try:
        import ctypes
        ctypes.windll.user32.AllowSetForegroundWindow(ASFW_ANY)
    except Exception:                                     # noqa: BLE001
        pass


def ask(*, wait_sec: float = ANSWER_SEC, tick=None) -> bool:
    """Ask the open app to show itself; whether it did. `tick`: called while
    waiting (the caller's event loop)."""
    p = _path()
    _let_it_come_forward()
    try:
        p.write_text("show", encoding="utf-8")
    except OSError:
        return False
    deadline = time.monotonic() + wait_sec
    while time.monotonic() < deadline:
        if not p.exists():
            return True
        if tick:
            tick()
        time.sleep(0.1)
    try:
        p.unlink()
    except FileNotFoundError:
        return True                       # answered in the last moment
    except OSError:
        pass
    return False


def take() -> bool:
    """The open app: is there a request? Removes it."""
    p = _path()
    try:
        p.unlink()
        return True
    except OSError:
        return False
