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

9.1.0: a command-line run that writes the store (`--allow-writes`) takes the
same guard for its whole run (`hold`), so it is refused while the app is open
and the app cannot start halfway through it. Read-only runs never touch it.
"""
from __future__ import annotations

import hashlib
import sys
from contextlib import contextmanager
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


SYNCHRONIZE = 0x00100000


def held_elsewhere(data_dir) -> bool:
    """True when ANOTHER process holds the guard for `data_dir` (9.1.0).

    A probe only: it opens the mutex by name and never creates it, so asking
    can't itself block the app. False when this process holds the guard, on
    other platforms, and on any API failure (the same fail-open rule as
    `acquire`)."""
    name = mutex_name(data_dir)
    if name in _HANDLES or sys.platform != "win32":
        return False
    try:
        import ctypes
        from ctypes import wintypes
        k32 = ctypes.WinDLL("kernel32", use_last_error=True)
        k32.OpenMutexW.restype = wintypes.HANDLE
        k32.OpenMutexW.argtypes = (wintypes.DWORD, wintypes.BOOL, wintypes.LPCWSTR)
        k32.CloseHandle.argtypes = (wintypes.HANDLE,)
        handle = k32.OpenMutexW(SYNCHRONIZE, False, name)
        if not handle:
            return False
        k32.CloseHandle(handle)
        return True
    except Exception:
        return False


@contextmanager
def hold(data_dir):
    """Hold the guard for `data_dir` around a block that writes the store from
    outside the app (9.1.0: a command-line run with --allow-writes).

    Yields False, holding nothing, when another process has the guard (the
    app is open, or another writing run is in progress). Holding it for the
    whole block also stops the app from starting halfway through. Releases on
    exit only a guard it acquired itself: inside the app (which already holds
    it) the block runs and the app keeps it."""
    already = mutex_name(data_dir) in _HANDLES
    ok = acquire(data_dir)
    try:
        yield ok
    finally:
        if ok and not already:
            release(data_dir)


@contextmanager
def turn(name_for, *, timeout_sec: float = 10.0):
    """Wait for this program's turn at something several of its processes
    write, `name_for` being a path that names it (10.0.1: the skip-list files,
    which the finished-jobs window changes while the app is open).

    Unlike the guard above it is held for a moment only, and by a thread: the
    same thread may take it again inside. Yields whether it was had. Not
    getting it within `timeout_sec`, or on another platform, is no reason not
    to go on: the write itself is atomic either way."""
    handle = k32 = None
    had = False
    if sys.platform == "win32":
        try:
            import ctypes
            from ctypes import wintypes
            k32 = ctypes.WinDLL("kernel32", use_last_error=True)
            k32.CreateMutexW.restype = wintypes.HANDLE
            k32.CreateMutexW.argtypes = (ctypes.c_void_p, wintypes.BOOL, wintypes.LPCWSTR)
            k32.WaitForSingleObject.restype = wintypes.DWORD
            k32.WaitForSingleObject.argtypes = (wintypes.HANDLE, wintypes.DWORD)
            k32.ReleaseMutex.argtypes = (wintypes.HANDLE,)
            k32.CloseHandle.argtypes = (wintypes.HANDLE,)
            handle = k32.CreateMutexW(None, False, mutex_name(name_for) + "-turn")
            # 0: had it; 0x80: its last holder died with it, so it is ours now.
            had = bool(handle) and k32.WaitForSingleObject(
                handle, int(timeout_sec * 1000)) in (0, 0x80)
        except Exception:
            had = False
    try:
        yield had
    finally:
        if handle:
            try:
                if had:
                    k32.ReleaseMutex(handle)
                k32.CloseHandle(handle)
            except Exception:
                pass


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
