"""Keep the PC from going to sleep while a refresh runs (10.0.0) - Qt-free.

A scheduled refresh runs for hours with nobody at the keyboard, which is what
Windows' sleep timer waits for. The request ends with the block, and with the
thread that made it; the screen may still switch off.
"""
from __future__ import annotations

import logging
import sys
from contextlib import contextmanager

log = logging.getLogger("scanner.refresh")

ES_CONTINUOUS = 0x80000000
ES_SYSTEM_REQUIRED = 0x00000001


def _set(flags: int) -> bool:
    if sys.platform != "win32":
        return False
    try:
        import ctypes
        fn = ctypes.windll.kernel32.SetThreadExecutionState
        fn.argtypes, fn.restype = (ctypes.c_uint,), ctypes.c_uint
        return bool(fn(flags))
    except Exception as exc:                              # noqa: BLE001
        log.debug("sleep setting not changed: %s", exc)
        return False


@contextmanager
def keep_awake():
    """The PC doesn't go to sleep by itself inside this block. It has to be
    entered and left on the same thread."""
    _set(ES_CONTINUOUS | ES_SYSTEM_REQUIRED)
    try:
        yield
    finally:
        _set(ES_CONTINUOUS)
