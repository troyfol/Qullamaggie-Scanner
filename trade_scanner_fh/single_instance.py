"""One running app per data folder (v9.0.0).

Found 2026-11-14 while tracing README open issue 1 ("two Nasdaq sweeps at
once"): on 2026-10-18 two copies of the app were launched within the same
second. They shared one session log (its name has one-second resolution),
each started its own Nasdaq sweep — each window's "a sweep is already
running" guard can only see its own worker — and both ran the launch-time
store passes. Those passes do canonical saves of earnings_history.parquet,
and `HISTORY_WRITE_LOCK` serialises writers inside ONE process only, so two
processes can overwrite each other's saves.

`acquire` takes a Windows named mutex keyed to the resolved data folder, so a
dev run against a scratch store never blocks the installed app, and vice
versa. The OS releases the mutex when the process exits, however it exits.
Qt-free: `main()` calls it before anything touches the store.
"""
from __future__ import annotations

import hashlib
import sys
from pathlib import Path

ERROR_ALREADY_EXISTS = 183
_HANDLES: dict[str, int] = {}


def mutex_name(data_dir) -> str:
    key = str(Path(data_dir).resolve()).lower().encode("utf-8")
    return "Local\\TradeScannerFH-" + hashlib.sha1(key).hexdigest()[:16]


def acquire(data_dir) -> bool:
    """True when this process is now the only app instance on `data_dir`.

    Never raises. Where a mutex can't be created (another platform, an API
    failure) it returns True: the guard protects the store, but it must never
    be the thing that stops the app starting.
    """
    name = mutex_name(data_dir)
    if name in _HANDLES:
        return True                      # already ours (re-entrant per process)
    if sys.platform != "win32":
        return True
    try:
        import ctypes
        from ctypes import wintypes
        k32 = ctypes.WinDLL("kernel32", use_last_error=True)
        k32.CreateMutexW.restype = wintypes.HANDLE
        k32.CreateMutexW.argtypes = (ctypes.c_void_p, wintypes.BOOL, wintypes.LPCWSTR)
        k32.CloseHandle.argtypes = (wintypes.HANDLE,)
        handle = k32.CreateMutexW(None, False, name)
        err = ctypes.get_last_error()
        if not handle:
            return True
        if err == ERROR_ALREADY_EXISTS:
            k32.CloseHandle(handle)
            return False
        _HANDLES[name] = handle          # held for the life of the process
        return True
    except Exception:
        return True


def release(data_dir) -> None:
    """Close this process's mutex for `data_dir` (tests; the OS does it at exit)."""
    handle = _HANDLES.pop(mutex_name(data_dir), None)
    if handle and sys.platform == "win32":
        try:
            import ctypes
            from ctypes import wintypes
            k32 = ctypes.WinDLL("kernel32", use_last_error=True)
            k32.CloseHandle.argtypes = (wintypes.HANDLE,)
            k32.CloseHandle(handle)
        except Exception:
            pass
