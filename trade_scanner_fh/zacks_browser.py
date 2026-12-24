"""Getting new Zacks cookies by itself (9.5.0) — Qt-free.

zacks.com answers with its bot check once the saved cookies have gone stale.
A browser passes that check by loading a page, so new cookies come from
Firefox on the Zacks profile. Until 9.5.0:

* the app opened that Firefox maximised in front of everything and, once it
  had the cookies, left the window for its user to close;
* a background refresh didn't do it at all: it stopped Zacks at the first
  block, so every scheduled run lost its Zacks half once the cookies were
  stale.

Both now call `renew_cookies()`:

1. Firefox's window is put beyond the edge of the desktop as it starts, and
   the focus goes straight back.
2. Cookies it is given are tried with one real request. Only cookies that
   get a page are saved; then Firefox is closed.
3. If that hasn't worked within `QUIET_SEC`, the page is loaded once more:
   "Pardon Our Interruption" has nothing to answer, it asks for a reload.
4. If that didn't help either, the window comes up (on the monitor pinned in
   Settings) so that its user can answer whatever the page asks. It is watched
   the same way, and closes as soon as it has worked.

The trial request is what makes hiding the window safe. Cookies can look
complete and still be refused - zacks.com hands out a token with a CAPTCHA
page too, and a profile carries old ones - and a hidden window that closed on
those would go round for ever with nobody seeing why.

Nothing here solves a CAPTCHA. Only Firefox processes started on the Zacks
profile are ever touched, never the owner's own Firefox.
"""
from __future__ import annotations

import contextlib
import logging
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, Optional

from . import app_prefs
from . import zacks_scraper as zs

log = logging.getLogger("scanner.zacks")

QUIET_SEC = 25.0         # out of sight for this long (captures take 4-9 s), then shown
ATTENDED_SEC = 6 * 3600  # shown in the app: a person may walk away from a CAPTCHA
UNATTENDED_SEC = 300.0   # shown by a background refresh: then Zacks is skipped
START_GRACE_SEC = 10.0   # Firefox's launcher hands over to the real process
WINDOW_WAIT_SEC = 15.0   # for the window to appear and settle
HOLD_SEC = 1.0           # out of the way this long without coming back: it stays
PARK_GAP = 2000          # pixels beyond the right edge of the desktop
CLOSE_WAIT_SEC = 15.0    # a polite close first, then the process is ended
POLL_SEC = 1.0
TRIES_UNCLEAR = 3        # a trial that fails for the network says nothing
RETRY_SEC = 30.0         # shown: an answered CAPTCHA need not change the cookies,
RETRY_FOR_SEC = 300.0    # so the same ones are tried again, for a while
MAX_PER_RUN = 40         # a bulk fill needs new cookies about every 20 minutes
TRIAL_TICKER = "AAPL"

MONITOR_KEYS = tuple(f"cookie_browser_monitor/{k}" for k in "xywh")
WINDOW_CLASS = "MozillaWindowClass"

# One capture at a time in a process (the app's menu action and a refresh
# handed to the app could meet).
CAPTURE_LOCK = threading.Lock()


@dataclass
class Renewal:
    ok: bool
    reason: str = ""         # why not, in words for the log
    new: bool = False        # a different session from the saved one
    cookies: int = 0
    shown: bool = False      # the window had to come up
    stopped: bool = False    # asked to stop while waiting
    no_browser: bool = False
    seconds: float = 0.0


# ── the monitor ───────────────────────────────────────────────────────────

def _signed(v) -> int:
    """QSettings stores an int as an unsigned 32-bit registry value, so a
    monitor left of the main one (x = -4320) reads back as 4294962976."""
    n = int(v)
    return n - (1 << 32) if n >= (1 << 31) else n


def saved_geometry() -> Optional[tuple]:
    """The monitor pinned under Settings > Set Cookie Browser Monitor, as
    (x, y, w, h), or None."""
    raw = [app_prefs.value(k) for k in MONITOR_KEYS]
    if any(v is None for v in raw):
        return None
    try:
        x, y, w, h = (_signed(v) for v in raw)
    except (TypeError, ValueError):
        return None
    return (x, y, w, h) if w > 0 and h > 0 else None


def _monitors() -> list:
    """Each monitor's (left, top, right, bottom)."""
    import win32api
    return [tuple(win32api.GetMonitorInfo(m[0])["Monitor"]) for m in win32api.EnumDisplayMonitors()]


def pinned_monitor(geometry) -> Optional[tuple]:
    """The connected monitor a saved pin means, or None (the main one is used).

    Up to 9.4.1 the pin was saved with its POSITION multiplied by the display
    scaling, which is right for the size only: a monitor at (-1920, 641) was
    kept as (-4320, 1443), where there is none. Such a pin is recognised."""
    if not geometry:
        return None
    x, y = geometry[0], geometry[1]
    found = _monitors()
    for m in found:
        if (x, y) == m[:2]:
            return m
    for m in found:
        left, top = m[:2]
        if (left, top) == (0, 0):
            continue
        scale = x / left if left else y / top
        if 1.0 < scale <= 5.0 and abs(left * scale - x) <= 3 and abs(top * scale - y) <= 3:
            return m
    return None


def monitor_of(hwnd: int) -> Optional[tuple]:
    """(x, y, w, h) of the monitor a window is on, for the pin."""
    import win32api
    with _real_pixels():
        left, top, right, bottom = win32api.GetMonitorInfo(
            win32api.MonitorFromWindow(int(hwnd), 2))["Monitor"]
    return (left, top, right - left, bottom - top)


# ── the Firefox on the Zacks profile ──────────────────────────────────────

def _is_ours(proc, target: tuple) -> bool:
    """Was this process started on the Zacks profile? Its path must be on the
    command line; anything else, the owner's own Firefox included, is not."""
    try:
        if (proc.name() or "").lower() != "firefox.exe":
            return False
        line = " ".join(str(a) for a in (proc.cmdline() or [])).lower()
        return any(t in line for t in target)
    except Exception:                                    # noqa: BLE001 - it ended
        return False


def _target(profile) -> tuple:
    return (str(profile).lower(), str(Path(profile).resolve()).lower())


def _profile_processes(profile) -> list:
    import psutil
    target = _target(profile)
    return [p for p in psutil.process_iter() if _is_ours(p, target)]


def running(profile) -> bool:
    return bool(_profile_processes(profile))


def _mozilla_windows() -> dict:
    """`{window handle: process id}` of the visible Firefox windows."""
    return {hwnd: pid for hwnd, pid, _title, cls in zs._enum_visible_windows()
            if cls == WINDOW_CLASS}


@contextlib.contextmanager
def _real_pixels():
    """Window positions in real pixels, as the pinned monitor is saved. Outside
    the app (a background run, the command line) Windows otherwise scales them
    for this process, and the window came up on the wrong monitor."""
    old = None
    try:
        import ctypes
        fn = ctypes.windll.user32.SetThreadDpiAwarenessContext
        fn.restype, fn.argtypes = ctypes.c_void_p, [ctypes.c_void_p]
        old = fn(ctypes.c_void_p(-4))                    # per monitor, v2
    except Exception as exc:                             # noqa: BLE001 - an old Windows
        log.debug("no per-monitor pixels: %s", exc)
    try:
        yield
    finally:
        if old:
            fn(ctypes.c_void_p(old))


def _show_command(hwnd: int, command: str) -> None:
    """ShowWindowAsync: the plain call waits for Firefox, which is busy starting."""
    import ctypes
    import win32con
    ctypes.windll.user32.ShowWindowAsync(int(hwnd), int(getattr(win32con, command)))


def _is_minimised(hwnd: int) -> bool:
    import win32gui
    return bool(win32gui.IsIconic(hwnd))


def _desktop() -> tuple:
    """(left, top, right, bottom) of all monitors together."""
    import win32api
    import win32con as c
    x, y = win32api.GetSystemMetrics(c.SM_XVIRTUALSCREEN), win32api.GetSystemMetrics(c.SM_YVIRTUALSCREEN)
    return (x, y, x + win32api.GetSystemMetrics(c.SM_CXVIRTUALSCREEN),
            y + win32api.GetSystemMetrics(c.SM_CYVIRTUALSCREEN))


def _on_screen(hwnd: int) -> bool:
    import win32gui
    left, top, right, bottom = win32gui.GetWindowRect(hwnd)
    dl, dt, dr, db = _desktop()
    return left < dr and right > dl and top < db and bottom > dt


def _move(hwnd: int, x: int, y: int) -> None:
    import win32con as c
    import win32gui
    win32gui.SetWindowPos(hwnd, 0, int(x), int(y), 0, 0, c.SWP_NOSIZE | c.SWP_NOZORDER
                          | c.SWP_NOACTIVATE | c.SWP_ASYNCWINDOWPOS)


def park_new_window(profile, before: set, *,
                    should_stop: Callable[[], bool] = lambda: False) -> bool:
    """Put the window the Firefox just started on `profile` opens beyond the
    edge of the desktop, without the keyboard. Returns whether it is there.

    Not minimised: Firefox holds back a minimised page, and zacks.com's check
    then never finishes (measured: no cookies in 25 s minimised, 4-6 s once
    the window was up). Firefox ignores a request to start hidden, takes the
    focus, and shows its window up to three times while it starts; so it is
    moved and minimised - which hands the focus to the window that had it -
    until it stays down, and then shown again where it was put, without being
    activated. About half a second of it can be seen."""
    import psutil
    target = _target(profile)
    others, ours = set(before), None
    deadline = time.monotonic() + WINDOW_WAIT_SEC
    down_since = None
    while time.monotonic() < deadline and not should_stop():
        for hwnd, pid in _mozilla_windows().items():
            if hwnd in others or hwnd == ours:
                continue
            try:
                mine = _is_ours(psutil.Process(pid), target)
            except Exception:                            # noqa: BLE001 - it ended
                mine = False
            if mine:
                ours, down_since = hwnd, None
            else:
                others.add(hwnd)                         # the owner opened one now
        if ours is not None:
            if not _is_minimised(ours):
                _park(ours)
                _show_command(ours, "SW_MINIMIZE")
                down_since = None
            elif down_since is None:
                down_since = time.monotonic()
            elif time.monotonic() - down_since >= HOLD_SEC:
                for _ in range(20):
                    _show_command(ours, "SW_SHOWNOACTIVATE")
                    _park(ours)
                    time.sleep(0.05)
                    if not _is_minimised(ours) and not _on_screen(ours):
                        return True
                return False
        time.sleep(0.01)
    return False


def _park(hwnd: int) -> None:
    _move(hwnd, _desktop()[2] + PARK_GAP, _desktop()[1])


def show_window(profile, geometry=None) -> bool:
    """Bring the window up for its user: on the pinned monitor, maximised as
    the app always showed it, or on the main one."""
    try:
        import win32con as c
        import win32gui
        pids = {p.pid for p in _profile_processes(profile)}
        hwnds = [h for h, pid in _mozilla_windows().items() if pid in pids]
        monitor = pinned_monitor(geometry)
        for hwnd in hwnds:
            if _is_minimised(hwnd):
                win32gui.ShowWindow(hwnd, c.SW_RESTORE)
            if monitor:
                zs._move_and_maximize_windows([hwnd], geometry=(
                    monitor[0], monitor[1], monitor[2] - monitor[0], monitor[3] - monitor[1]))
            else:
                win32gui.SetWindowPos(hwnd, 0, 80, 80, 0, 0, c.SWP_NOSIZE | c.SWP_SHOWWINDOW)
            # Above the others even where Windows won't give a background
            # process's window the focus.
            for order in (c.HWND_TOPMOST, c.HWND_NOTOPMOST):
                win32gui.SetWindowPos(hwnd, order, 0, 0, 0, 0,
                                      c.SWP_NOSIZE | c.SWP_NOMOVE | c.SWP_SHOWWINDOW)
            with contextlib.suppress(Exception):
                win32gui.SetForegroundWindow(hwnd)
        return bool(hwnds)
    except Exception as exc:                             # noqa: BLE001
        log.warning("could not bring up the Zacks Firefox window: %s", exc)
        return False


def _ask_windows_to_close(pids: set) -> int:
    n = 0
    try:
        import win32con
        import win32gui
        for hwnd, pid in _mozilla_windows().items():
            if pid in pids:
                win32gui.PostMessage(hwnd, win32con.WM_CLOSE, 0, 0)
                n += 1
    except Exception as exc:                             # noqa: BLE001
        log.debug("could not ask the Zacks Firefox window to close: %s", exc)
    return n


def close_firefox(profile, *, wait_sec: Optional[float] = None) -> bool:
    """Close the Firefox on the Zacks profile: its window politely (it saves
    its cookies on the way out), then the process if that didn't work. With
    `wait_sec=0` it is asked and not waited for. Returns whether it is gone."""
    wait_sec = CLOSE_WAIT_SEC if wait_sec is None else wait_sec

    def gone_within(seconds: float) -> bool:
        deadline = time.monotonic() + seconds
        while True:
            if not running(profile):
                return True
            if time.monotonic() >= deadline:
                return False
            time.sleep(0.25)
    try:
        procs = _profile_processes(profile)
        if not procs:
            return True
        _ask_windows_to_close({p.pid for p in procs})
        if wait_sec <= 0:
            return False
        if gone_within(wait_sec):
            return True
        for p in _profile_processes(profile):
            try:
                p.terminate()
            except Exception:                            # noqa: BLE001 - it ended
                continue
        return gone_within(5.0)
    except Exception as exc:                             # noqa: BLE001
        log.warning("closing the Zacks Firefox window failed: %s", exc)
        return False


# ── the cookies ───────────────────────────────────────────────────────────

def try_cookies(cookies: str) -> Optional[bool]:
    """Do these cookies get a page? True / False, or None when the trial says
    nothing about them (no connection, zacks.com itself failing)."""
    with zs.ZacksSession(cookies=cookies, timeout_sec=10.0) as session:
        rows = session.fetch(TRIAL_TICKER)
        kind = session.last_failure_kind
        detail = session.last_failure_detail
    log.info("Zacks cookies tried: %s", "they work" if rows else f"{kind} ({detail})")
    if rows or kind in (None, zs.FAIL_PARSE_ERROR):      # a real page either way
        return True
    return None if kind in zs.TRANSIENT_FAIL_KINDS else False


class _Trials:
    """Remembers what was tried, so that a set of cookies costs one request."""

    def __init__(self, refused: str):
        # The saved cookies are the ones that were just refused (or that the
        # user asked to replace): not worth a try until the last moment.
        self.refused = {refused} if refused else set()
        self.unclear: dict = {}
        self.waiting = False     # new cookies are there, their trial got no answer yet

    def good(self, cookies: str, *, again: bool = False) -> bool:
        self.waiting = False
        if not zs._has_complete_imperva_tokens(cookies):
            return False
        sig = zs._cookie_signature(cookies)
        if sig in self.refused and not again:
            return False
        ok = try_cookies(cookies)
        if ok is None:
            if sig in self.refused:
                return False                             # nothing says they changed
            self.unclear[sig] = self.unclear.get(sig, 0) + 1
            if self.unclear[sig] < TRIES_UNCLEAR:
                self.waiting = True
                return False
            log.info("Zacks: the new cookies could not be tried (no answer); using them")
            return True
        (self.refused.discard if ok else self.refused.add)(sig)
        return ok


def capturing() -> bool:
    """Is a capture under way in this process?"""
    return CAPTURE_LOCK.locked()


def renew_cookies(*, attended: bool = False, geometry: Optional[tuple] = None,
                  should_stop: Optional[Callable[[], bool]] = None,
                  say: Optional[Callable[[str], None]] = None,
                  quiet_only: bool = False) -> Renewal:
    """Get new Zacks cookies from Firefox and save them (see the module's
    text). `attended`: somebody is at the app, so a window that had to come up
    waits for them. `quiet_only` (9.7.2): never bring the window up - when the
    out-of-sight tries fail, give up (the fill's block handling still can).
    Never raises."""
    stop = should_stop or (lambda: False)
    tell = say or (lambda msg: log.info("%s", msg))
    t0 = time.monotonic()
    saved = zs._cookie_signature(zs.get_zacks_cookies() or "")
    while not CAPTURE_LOCK.acquire(timeout=POLL_SEC):
        if stop():
            return Renewal(False, "stopped", stopped=True)
        if time.monotonic() - t0 > UNATTENDED_SEC:
            return Renewal(False, "another cookie refresh is still open")
    try:
        now = zs.get_zacks_cookies() or ""
        if zs._cookie_signature(now) != saved:           # the other one got them
            return Renewal(True, new=True, cookies=_count(now),
                           seconds=time.monotonic() - t0)
        res = _renew(stop, tell, attended, geometry, saved, quiet_only=quiet_only)
    except Exception as exc:                             # noqa: BLE001
        log.exception("the Zacks cookie refresh failed")
        res = Renewal(False, f"{type(exc).__name__}: {exc}")
    finally:
        CAPTURE_LOCK.release()
    res.seconds = time.monotonic() - t0
    return res


def _count(cookies: str) -> int:
    return len([c for c in cookies.split(";") if c.strip()])


def _open_out_of_sight(profile, stop) -> Optional[float]:
    """Start Firefox with its window out of sight. When, or None."""
    before = set(_mozilla_windows())
    if zs.launch_firefox_for_zacks_cookies() is None:
        return None
    opened = time.monotonic()
    with _real_pixels():
        park_new_window(profile, before, should_stop=stop)
    return opened


def _renew(stop, tell, attended: bool, geometry, saved: str, *,
           quiet_only: bool = False) -> Renewal:
    profile = zs.get_zacks_profile_dir()
    if running(profile):
        # Left open by an earlier version of the app, or by hand. Firefox
        # would answer a second start with "already running", not the page.
        tell("Zacks: closing a Firefox window that was still open on the Zacks profile")
        if not close_firefox(profile):
            return Renewal(False, "a Firefox window on the Zacks profile would not close")
    tell("Zacks: getting new cookies from Firefox in the background")
    opened = _open_out_of_sight(profile, stop)
    if opened is None:
        return Renewal(False, "Firefox is not installed or did not start", no_browser=True)

    trials, got, stopped, reloaded = _Trials(saved), "", False, False
    shown_at = tried_at = None
    limit = ATTENDED_SEC if attended else UNATTENDED_SEC
    try:
        while True:
            if stop():
                stopped = True
                return Renewal(False, "stopped", stopped=True, shown=shown_at is not None)
            now = time.monotonic()
            # The same cookies again: before a reload and before the window comes up (the saved
            # ones may be fine after all), and now and then while it is up.
            again = (shown_at is None and now - opened >= QUIET_SEC) or (
                shown_at is not None and now - tried_at >= RETRY_SEC
                and now - shown_at < RETRY_FOR_SEC)
            if again:
                tried_at = now
            cookies = zs.read_cookies_from_firefox_profile(profile)
            if trials.good(cookies, again=again):
                got = cookies
                break
            if now - opened >= START_GRACE_SEC and not running(profile):
                break                                    # its user closed it
            if shown_at is None and now - opened >= QUIET_SEC and not trials.waiting:
                if not reloaded:
                    reloaded = True
                    tell("Zacks: no cookies that work yet - loading the page once more")
                    close_firefox(profile)
                    opened = _open_out_of_sight(profile, stop)
                    if opened is None:
                        break
                    continue
                if quiet_only:
                    break                                # 9.7.2: never shown
                shown_at = now
                tell("Zacks: still no cookies that work - bringing up the Firefox window. "
                     "Answer what the page asks, or reload it (F5) if it says 'Pardon Our "
                     "Interruption'; it closes by itself")
                with _real_pixels():
                    show_window(profile, geometry)
            elif shown_at is not None and now - shown_at >= limit:
                break
            time.sleep(POLL_SEC)
    finally:
        # Stopping must not wait for Firefox (the app may be closing).
        if not close_firefox(profile, wait_sec=0 if stopped else None) and not stopped:
            log.warning("the Zacks Firefox window is still open; the next cookie refresh "
                        "closes it")
    shown = shown_at is not None
    if not got:
        # Closed, Firefox has written everything it held: one last look.
        got = zs.read_cookies_from_firefox_profile(profile)
        if not trials.good(got, again=True):
            return Renewal(False, "zacks.com gave no cookies that work (it may be asking for "
                                  "a CAPTCHA)", shown=shown)
    if not zs.set_zacks_cookies(got):
        return Renewal(False, "the cookie file could not be written", shown=shown)
    return Renewal(True, new=zs._cookie_signature(got) != saved, cookies=_count(got),
                   shown=shown)


# ── is it a block? (10.0.0) ───────────────────────────────────────────────

def really_blocked(session) -> bool:
    """Ask the fill's own session about a company Zacks is sure to know. It
    answers: the refused tickers are the reason, not this PC (BUG-9.7.2-02).
    One request; no answer at all counts as blocked, as before."""
    if session is None:
        return True
    try:
        rows = session.fetch(TRIAL_TICKER)
        kind = session.last_failure_kind
    except Exception as exc:                             # noqa: BLE001
        log.debug("Zacks: the check with %s failed: %s", TRIAL_TICKER, exc)
        return True
    fine = bool(rows) or kind is None
    log.info("Zacks: asked for %s to tell a block from refused tickers: %s", TRIAL_TICKER,
             "answered, so no block" if fine else f"refused too ({kind})")
    return not fine


# ── a fill in a background refresh ────────────────────────────────────────

class BlockHandler:
    """The `on_block_callback` of a Zacks fill in a background refresh: get new
    cookies and carry on, or say why not. One per fill.

    10.0.0: first a well-known company is asked for (`really_blocked`). When it
    is answered, the fill goes on without the refused tickers ("skip").

    It gives up when the fill is blocked again where it was blocked before -
    the new cookies got no ticker past the check - and after `MAX_PER_RUN`
    sets, so a run can't sit opening Firefox all night."""

    def __init__(self, *, should_stop: Callable[[], bool], say: Callable[[str], None]):
        self._stop, self._say = should_stop, say
        self.stopped = False         # the run was stopped, not Zacks
        self.total = 0
        self.done = 0                # the fill's count, through `progress`
        self.renewed = 0
        self.gave_up = ""            # why Zacks was stopped, or ""
        self.left = 0                # tickers it never got an answer for
        self.refused = 0             # tickers refused while others were answered
        self._blocked_at = -1

    def progress(self, cb: Callable) -> Callable:
        def counted(done, total):
            self.done, self.total = int(done), int(total)
            cb(done, total)
        return counted

    def _give_up(self, why: str, count: int) -> str:
        self.gave_up = why
        self.left = max(0, self.total - self.done) + int(count)
        return "stop"

    def __call__(self, count: int, session) -> str:
        if self._stop():
            self.stopped = True
            return "stop"
        if not really_blocked(session):
            self.refused += int(count)
            self._say(f"Zacks: {count} ticker(s) in a row were refused while {TRIAL_TICKER} "
                      f"was answered - going on without them")
            return "skip"
        if self.done <= self._blocked_at:
            return self._give_up("new cookies did not help", count)
        if self.renewed >= MAX_PER_RUN:
            return self._give_up(f"{MAX_PER_RUN} sets of new cookies were used up", count)
        self._blocked_at = self.done
        self._say(f"Zacks: {count} ticker(s) in a row were blocked - the cookies need renewing")
        res = renew_cookies(geometry=saved_geometry(), should_stop=self._stop, say=self._say)
        if res.stopped:
            self.stopped = True
            return "stop"
        if not res.ok:
            return self._give_up(res.reason, count)
        self.renewed += 1
        if session is not None:
            session.refresh_cookies()
        self._say(f"Zacks: {'new cookies' if res.new else 'the saved cookies work again'} "
                  f"after {res.seconds:.0f} s - carrying on")
        return "continue"


# ── before the first request, and when Zacks stops answering (9.7.2) ──────

def renew_if_stale(*, max_age_sec: Optional[float] = None,
                   should_stop: Optional[Callable[[], bool]] = None,
                   say: Optional[Callable[[str], None]] = None) -> Optional[Renewal]:
    """New cookies before a fill's first request when the saved ones are older
    than `config.ZACKS_COOKIES_FRESH_SEC` (BUG-9.7.1-03). Zacks's token lasts
    about 20 minutes, so every fill, in the app and in a scheduled run alike,
    used to open with 5 blocked requests - the kind of traffic bot protection
    counts against a visitor. Out of sight only: when that fails the fill goes
    ahead, and its block handling renews them the usual way. None when the
    saved cookies are fresh (or there are none). Never raises."""
    try:
        from . import config
        age = zs.zacks_cookies_age_sec()
        limit = config.ZACKS_COOKIES_FRESH_SEC if max_age_sec is None else float(max_age_sec)
        if age is None or age < limit:
            return None
        tell = say or (lambda msg: log.info("%s", msg))
        tell(f"Zacks: the saved cookies are {age / 60:.0f} min old - getting new ones "
             f"before the first request")
        res = renew_cookies(should_stop=should_stop, say=say, quiet_only=True)
        if not res.ok and not res.stopped:
            tell(f"Zacks: no new cookies yet ({res.reason}) - starting with the saved ones")
        return res
    except Exception as exc:                             # noqa: BLE001
        log.warning("Zacks: the cookie check before the fill failed: %s", exc)
        return None


class SilentHandler:
    """The `on_silent_callback` of a Zacks fill (BUG-9.7.1-03): Zacks stopped
    answering, `config.ZACKS_SILENT_LIMIT` tickers in a row timed out. A timeout
    is not a block, so the fill used to go on waiting 20 s for every ticker left
    (78 of them, 30 minutes, on 2026-12-20) and called it done.

    A new connection is tried; when no ticker gets an answer after that either,
    the fill stops, and those left are due again at the next refresh. One per
    fill; the app's fill and a background refresh share it. `progress` wraps the
    fill's progress callback, so it knows how far the fill got."""

    MAX_TRIES = 10               # new connections in one fill, whatever happens

    def __init__(self, *, should_stop: Callable[[], bool], say: Callable[[str], None]):
        self._stop, self._say = should_stop, say
        self.done = 0
        self.total = 0
        self.tries = 0
        self.gave_up = False
        self.left = 0            # tickers without an answer when it stopped
        self._tried_at = -1

    def progress(self, cb: Optional[Callable] = None) -> Callable:
        def counted(done, total):
            self.done, self.total = int(done), int(total)
            if cb is not None:
                cb(done, total)
        return counted

    def __call__(self, count: int, session) -> str:
        if self._stop():
            return "stop"
        if self.done <= self._tried_at or self.tries >= self.MAX_TRIES:
            self.gave_up = True
            self.left = max(0, self.total - self.done) + int(count)
            self._say(f"Zacks: still no answer on a new connection - stopped; "
                      f"{self.left:,} ticker(s) are asked again next time")
            return "stop"
        self._tried_at = self.done
        self.tries += 1
        self._say(f"Zacks: {count} ticker(s) in a row got no answer - trying a new connection")
        if session is not None:
            try:
                session.reconnect()
            except Exception as exc:                     # noqa: BLE001
                log.warning("Zacks: a new connection could not be opened: %s", exc)
        return "continue"
