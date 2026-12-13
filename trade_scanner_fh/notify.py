"""Windows notifications without Qt (9.1.0).

The app's scheduled scans show their toast through Qt's QSystemTrayIcon. The
command line imports no Qt (the CLI exe is built without it), so this module
makes the same Win32 call Qt makes underneath: a hidden window, a tray icon,
and `Shell_NotifyIconW` with a balloon, which Windows 10 / 11 shows as a toast.
No new dependency.

`toast()` blocks for `hold_seconds` while the notification is on screen,
then removes its tray icon: a process that exits at once would take the toast
with it. It never raises; on another platform, or when any call fails, it
returns False and the caller carries on.

The summary helpers (`scan_summary`, `backtest_summary`, `failure_summary`)
turn the CLI's JSON output into the toast text, so `--toast` and a scheduled
job say the same thing.
"""
from __future__ import annotations

import logging
import sys
import time
from pathlib import Path
from typing import Optional

log = logging.getLogger("scanner.notify")

TITLE = "Trading Scanner"            # the in-app scheduled-scan toast's title
HOLD_SECONDS = 8.0

# Shell_NotifyIconW
NIM_ADD, NIM_MODIFY, NIM_DELETE = 0, 1, 2
NIF_ICON, NIF_TIP, NIF_INFO = 0x02, 0x04, 0x10
NIIF_INFO, NIIF_WARNING = 0x01, 0x02
IMAGE_ICON, LR_LOADFROMFILE, LR_DEFAULTSIZE = 1, 0x10, 0x40
IDI_APPLICATION = 32512
PM_REMOVE = 0x0001

# Field limits of NOTIFYICONDATAW (including the terminating NUL).
TIP_CHARS, INFO_CHARS, TITLE_CHARS = 128, 256, 64


def _clip(text: str, chars: int) -> str:
    text = " ".join(str(text).split())
    return text if len(text) < chars else text[:chars - 2] + "…"


def _icon_file() -> Optional[Path]:
    """The app icon: beside a frozen exe there is none (the exe carries it),
    so this only finds the repo's .ico when running from source."""
    here = Path(__file__).resolve().parent.parent / "barchart_zacks.ico"
    return here if here.exists() else None


def toast(message: str, title: str = TITLE, *, warning: bool = False,
          hold_seconds: float = HOLD_SECONDS, _api=None) -> bool:
    """Show a Windows notification. True when the shell accepted it.

    `_api` is a test seam: an object with the same methods as `_Win32`."""
    if _api is None:
        if sys.platform != "win32":
            return False
        try:
            _api = _Win32()
        except Exception as exc:              # noqa: BLE001
            log.warning("toast unavailable: %s", exc)
            return False
    hwnd = icon = None
    added = False
    try:
        hwnd = _api.create_window()
        if not hwnd:
            return False
        icon = _api.load_icon(_icon_file())
        added = _api.notify(NIM_ADD, hwnd, icon, tip=_clip(title, TIP_CHARS))
        if not added:
            return False
        shown = _api.notify(NIM_MODIFY, hwnd, icon, tip=_clip(title, TIP_CHARS),
                            info=_clip(message, INFO_CHARS),
                            info_title=_clip(title, TITLE_CHARS),
                            info_flags=NIIF_WARNING if warning else NIIF_INFO)
        if shown:
            _api.wait(hold_seconds)
        return bool(shown)
    except Exception as exc:                  # noqa: BLE001
        log.warning("toast failed: %s", exc)
        return False
    finally:
        try:
            if added:
                _api.notify(NIM_DELETE, hwnd, icon)
            if hwnd:
                _api.destroy_window(hwnd)
            if icon:
                _api.destroy_icon(icon)
        except Exception:                     # noqa: BLE001
            pass


class _Win32:
    """The Win32 calls, behind methods so tests can stand in a fake."""

    def __init__(self):
        import ctypes
        from ctypes import wintypes
        self.ct, self.wt = ctypes, wintypes

        class GUID(ctypes.Structure):
            _fields_ = [("Data1", wintypes.DWORD), ("Data2", wintypes.WORD),
                        ("Data3", wintypes.WORD), ("Data4", ctypes.c_ubyte * 8)]

        class NOTIFYICONDATAW(ctypes.Structure):
            _fields_ = [
                ("cbSize", wintypes.DWORD), ("hWnd", wintypes.HWND),
                ("uID", wintypes.UINT), ("uFlags", wintypes.UINT),
                ("uCallbackMessage", wintypes.UINT), ("hIcon", wintypes.HICON),
                ("szTip", wintypes.WCHAR * TIP_CHARS),
                ("dwState", wintypes.DWORD), ("dwStateMask", wintypes.DWORD),
                ("szInfo", wintypes.WCHAR * INFO_CHARS),
                ("uVersion", wintypes.UINT),            # union with uTimeout
                ("szInfoTitle", wintypes.WCHAR * TITLE_CHARS),
                ("dwInfoFlags", wintypes.DWORD), ("guidItem", GUID),
                ("hBalloonIcon", wintypes.HICON),
            ]
        self.NID = NOTIFYICONDATAW
        u32 = ctypes.WinDLL("user32", use_last_error=True)
        s32 = ctypes.WinDLL("shell32", use_last_error=True)
        k32 = ctypes.WinDLL("kernel32", use_last_error=True)
        u32.CreateWindowExW.restype = wintypes.HWND
        u32.CreateWindowExW.argtypes = (
            wintypes.DWORD, wintypes.LPCWSTR, wintypes.LPCWSTR, wintypes.DWORD,
            ctypes.c_int, ctypes.c_int, ctypes.c_int, ctypes.c_int,
            wintypes.HWND, wintypes.HMENU, wintypes.HINSTANCE, wintypes.LPVOID)
        u32.DestroyWindow.argtypes = (wintypes.HWND,)
        u32.LoadImageW.restype = wintypes.HANDLE
        u32.LoadImageW.argtypes = (wintypes.HINSTANCE, wintypes.LPCWSTR, wintypes.UINT,
                                   ctypes.c_int, ctypes.c_int, wintypes.UINT)
        u32.LoadIconW.restype = wintypes.HICON
        u32.LoadIconW.argtypes = (wintypes.HINSTANCE, wintypes.LPVOID)
        u32.DestroyIcon.argtypes = (wintypes.HICON,)
        u32.PeekMessageW.argtypes = (wintypes.LPVOID, wintypes.HWND, wintypes.UINT,
                                     wintypes.UINT, wintypes.UINT)
        u32.TranslateMessage.argtypes = (wintypes.LPVOID,)
        u32.DispatchMessageW.argtypes = (wintypes.LPVOID,)
        s32.Shell_NotifyIconW.restype = wintypes.BOOL
        s32.Shell_NotifyIconW.argtypes = (wintypes.DWORD, wintypes.LPVOID)
        s32.ExtractIconExW.restype = wintypes.UINT
        s32.ExtractIconExW.argtypes = (wintypes.LPCWSTR, ctypes.c_int,
                                       ctypes.POINTER(wintypes.HICON),
                                       ctypes.POINTER(wintypes.HICON), wintypes.UINT)
        k32.GetModuleHandleW.restype = wintypes.HMODULE
        k32.GetModuleHandleW.argtypes = (wintypes.LPCWSTR,)
        self.u32, self.s32, self.k32 = u32, s32, k32
        self._own_icon = False

    def create_window(self):
        # A hidden STATIC window: the tray icon needs an owner window, and a
        # system class needs no window procedure of our own.
        return self.u32.CreateWindowExW(0, "STATIC", TITLE, 0, 0, 0, 0, 0,
                                        None, None, self.k32.GetModuleHandleW(None),
                                        None)

    def destroy_window(self, hwnd):
        self.u32.DestroyWindow(hwnd)

    def load_icon(self, ico: Optional[Path]):
        """The frozen exe's own icon, else the repo's .ico, else the stock
        application icon (never destroyed: it is shared)."""
        if getattr(sys, "frozen", False):
            large = self.wt.HICON()
            if self.s32.ExtractIconExW(sys.executable, 0, self.ct.byref(large),
                                       None, 1) and large.value:
                self._own_icon = True
                return large.value
        if ico is not None:
            h = self.u32.LoadImageW(None, str(ico), IMAGE_ICON, 0, 0,
                                    LR_LOADFROMFILE | LR_DEFAULTSIZE)
            if h:
                self._own_icon = True
                return h
        self._own_icon = False
        return self.u32.LoadIconW(None, self.ct.c_void_p(IDI_APPLICATION))

    def destroy_icon(self, icon):
        if self._own_icon:
            self.u32.DestroyIcon(icon)

    def notify(self, op, hwnd, icon, *, tip="", info=None, info_title="",
               info_flags=0) -> bool:
        nid = self.NID()
        nid.cbSize = self.ct.sizeof(self.NID)
        nid.hWnd = hwnd
        nid.uID = 1
        if op != NIM_DELETE:
            nid.uFlags = NIF_ICON | NIF_TIP
            nid.hIcon = icon
            nid.szTip = tip
            if info is not None:
                nid.uFlags |= NIF_INFO
                nid.szInfo = info
                nid.szInfoTitle = info_title
                nid.dwInfoFlags = info_flags
        return bool(self.s32.Shell_NotifyIconW(op, self.ct.byref(nid)))

    def wait(self, seconds: float):
        """Keep the icon alive while the toast shows, pumping this thread's
        messages so the shell is never kept waiting on the window."""
        msg = self.ct.create_string_buffer(64)
        end = time.monotonic() + max(0.0, seconds)
        while time.monotonic() < end:
            while self.u32.PeekMessageW(msg, None, 0, 0, PM_REMOVE):
                self.u32.TranslateMessage(msg)
                self.u32.DispatchMessageW(msg)
            time.sleep(0.05)


# ── what the toast says ─────────────────────────────────────────────────────

def _plural(n: int, word: str) -> str:
    if n == 1:
        return f"{n:,} {word}"
    return f"{n:,} {word}" + ("es" if word.endswith(("ch", "sh", "s", "x")) else "s")


def scan_summary(label: str, report: dict) -> str:
    """'<label>: 42 results, 7 new' for the first period (the in-app toast's
    rule), with the other periods' counts after it. 'new' is only stated when
    the run had a previous run to compare with."""
    periods = list(report.get("periods") or [])
    if not periods:
        return f"{label}: no periods ran"
    head = periods[0]
    n = int(head.get("rows") or 0)
    noun = "match" if report.get("kind") == "lookup" else "result"
    text = f"{label}: {_plural(n, noun)}"
    new = head.get("new")
    if isinstance(new, list):
        text += f", {len(new):,} new"
    if len(periods) > 1:
        rest = ", ".join(f"{p.get('label')} {int(p.get('rows') or 0):,}"
                         for p in periods[1:])
        text += f" ({head.get('label')}; {rest})"
    return text


def backtest_summary(label: str, payload: dict) -> str:
    sig = (payload.get("scorecard") or {}).get("significant") or []
    tests = int((payload.get("scorecard") or {}).get("tests") or 0)
    dates = int(payload.get("dates") or 0)
    return (f"{label}: backtest done - {_plural(dates, 'date')}, "
            f"{len(sig)} of {_plural(tests, 'test')} significant")


def failure_summary(label: str, payload: dict, exit_code: int) -> str:
    kind = payload.get("error") or f"exit {exit_code}"
    errors = payload.get("errors") or []
    first = str(errors[0]) if errors else ""
    return f"{label} failed ({kind}): {first}".rstrip(": ")


def summary_for(command: str, label: str, payload: Optional[dict],
                exit_code: int) -> tuple[str, bool]:
    """(text, warning) for a finished CLI command."""
    payload = payload if isinstance(payload, dict) else {}
    # 9.4.0: a data refresh says what it did, step by step (refresh.toast_text);
    # any failed or stopped step, or a warning, makes it a warning toast.
    if command == "refresh" and ("steps" in payload or payload.get("handed_off")
                                 or payload.get("refused")):
        from .refresh import toast_text
        warn = (exit_code != 0 or payload.get("ok") is False
                or bool(payload.get("warnings")) or bool(payload.get("stopped")))
        return toast_text(payload), warn
    if payload.get("error") == "stopped":          # 9.5.0: Stop in the progress window
        return f"{label}: {(payload.get('errors') or ['stopped'])[0]}", True
    if exit_code != 0 or payload.get("ok") is False:
        if command == "scan" and payload.get("periods"):
            return (scan_summary(label, payload) + " - finished with errors", True)
        return failure_summary(label, payload, exit_code), True
    if command == "scan":
        return scan_summary(label, payload), False
    if command == "backtest":
        return backtest_summary(label, payload), False
    return f"{label}: {command} done", False
