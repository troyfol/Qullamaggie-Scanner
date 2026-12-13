"""v9.5.0: new Zacks cookies by themselves, in the app and in a background
refresh (`zacks_browser`).

A scheduled refresh used to stop Zacks at the first bot check; the app opened
Firefox maximised and left it for its user to close. No test here starts a
browser or reaches zacks.com: the conftest seals both.
"""
from __future__ import annotations

import sqlite3
import time
import types
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest

from trade_scanner_fh import app_prefs
from trade_scanner_fh import zacks_browser as zb
from trade_scanner_fh import zacks_scraper as zs

REAL_TRY = zb.try_cookies        # before the conftest seals it
OLD = "reese84=old; visid_incap_1=v"
NEW = "reese84=new; visid_incap_1=v"
NEWER = "reese84=newer; visid_incap_1=v"


class Clock:
    """`time` for zacks_browser: sleeping is what moves it."""

    def __init__(self):
        self.t = 1000.0

    def monotonic(self):
        return self.t

    def sleep(self, s):
        self.t += max(s, 0.001)


class Browser:
    """Firefox and zacks.com. `plan` is [(from second, the profile's cookies)];
    `works` the cookies zacks.com accepts (a set, or a function of the age)."""

    def __init__(self, monkeypatch, *, saved=OLD, plan=(), works=(), starts=True):
        self.clock = Clock()
        self.saved, self.plan, self.works, self.starts = saved, list(plan), works, starts
        self.open_at = None
        self.held = False            # a window left open earlier
        self.closes_at = None        # its user closes it at this age
        self.events, self.tried, self.lines = [], [], []
        m = monkeypatch
        m.setattr(zb, "time", self.clock)
        m.setattr(zs, "get_zacks_cookies", lambda: self.saved)
        m.setattr(zs, "set_zacks_cookies", self._save)
        m.setattr(zs, "read_cookies_from_firefox_profile", lambda p: self.cookies())
        m.setattr(zs, "launch_firefox_for_zacks_cookies", self._launch)
        m.setattr(zb, "running", lambda p: self.is_open())
        m.setattr(zb, "_mozilla_windows", lambda: {})
        m.setattr(zb, "park_new_window", lambda *a, **k: self.events.append("parked"))
        m.setattr(zb, "show_window", lambda p, g=None: self.events.append(("shown", g)))
        m.setattr(zb, "close_firefox", self._close)
        m.setattr(zb, "try_cookies", self._try)

    def age(self):
        return self.clock.t - self.open_at if self.open_at is not None else -1.0

    def is_open(self):
        if self.held:
            return True
        if self.open_at is None:
            return False
        return self.closes_at is None or self.age() < self.closes_at

    def cookies(self):
        out = ""
        for at, ck in self.plan:
            if self.open_at is None and at <= 0 or self.open_at is not None and self.age() >= at:
                out = ck
        return out

    def _launch(self, **k):
        assert not self.held, "Firefox would answer 'already running'"
        self.events.append("launched")
        if not self.starts:
            return None
        self.open_at = self.clock.t
        return 4242

    def _close(self, profile, *, wait_sec=None):
        self.events.append(("closed", wait_sec))
        self.held = False
        return True

    def _save(self, cookies):
        self.events.append("saved")
        self.saved = cookies
        return True

    def _try(self, cookies):
        self.tried.append((round(self.age()), cookies))
        ok = self.works(cookies, self.age()) if callable(self.works) else cookies in self.works
        return ok

    def renew(self, **k):
        return zb.renew_cookies(say=self.lines.append, **k)


# ── the step itself ───────────────────────────────────────────────────────

def test_new_cookies_are_tried_saved_and_firefox_closed_unseen(monkeypatch):
    b = Browser(monkeypatch, plan=[(0, OLD), (4, NEW)], works={NEW})
    res = b.renew()
    assert (res.ok, res.new, res.shown, res.cookies) == (True, True, False, 2)
    assert b.saved == NEW
    assert b.events == ["launched", "parked", ("closed", None), "saved"]
    # One request: the saved cookies, just refused, are not tried again.
    assert [c for _age, c in b.tried] == [NEW]
    assert 4 <= res.seconds < 10


def test_cookies_that_look_complete_but_are_refused_are_not_saved(monkeypatch):
    """zacks.com hands out a token with a CAPTCHA page too. A hidden window
    that closed on it would go round for ever."""
    b = Browser(monkeypatch, plan=[(0, OLD), (4, NEW), (60, NEWER)], works={NEWER})
    res = b.renew(geometry=(-10, 0, 800, 600))
    assert res.ok and res.shown and b.saved == NEWER
    assert ("shown", (-10, 0, 800, 600)) in b.events
    assert b.events.index(("shown", (-10, 0, 800, 600))) < b.events.index("saved")
    shown_after = [a for a, c in b.tried if c == NEWER][0]
    assert shown_after >= zb.QUIET_SEC
    assert any("bringing up the Firefox window" in x for x in b.lines)


def test_the_page_is_loaded_once_more_before_the_window_comes_up(monkeypatch):
    """"Pardon Our Interruption" has nothing to answer: it asks for a reload."""
    b = Browser(monkeypatch, plan=[(0, OLD), (4, NEW)], works=lambda c, age: False)

    def second(cookies, age):
        return cookies == NEW and b.events.count("launched") == 2
    b.works = second
    res = b.renew()
    assert res.ok and b.saved == NEW
    assert not res.shown                             # nobody was bothered
    assert b.events == ["launched", "parked", ("closed", None), "launched", "parked",
                        ("closed", None), "saved"]
    assert res.seconds <= 2 * zb.QUIET_SEC
    # Once more, not again and again.
    b = Browser(monkeypatch, plan=[(0, OLD)], works=set())
    b.renew()
    assert b.events.count("launched") == 2
    assert any("F5" in x for x in b.lines)


def test_cookies_the_profile_already_carried_are_tried_like_any(monkeypatch):
    """A window left open renews its cookies after the app took a copy, so the
    profile's can differ from the saved ones and still be stale."""
    b = Browser(monkeypatch, plan=[(0, NEW), (6, NEWER)], works={NEWER})
    res = b.renew()
    assert res.ok and b.saved == NEWER and not res.shown


def test_the_saved_cookies_may_still_be_fine(monkeypatch):
    """The menu action with working cookies: the page gives no new ones."""
    b = Browser(monkeypatch, plan=[(0, OLD)], works={OLD})
    res = b.renew(attended=True)
    assert res.ok and not res.new and not res.shown
    assert b.tried == [(round(zb.QUIET_SEC), OLD)]


def test_a_background_refresh_gives_up_and_leaves_the_saved_cookies(monkeypatch):
    b = Browser(monkeypatch, plan=[(0, OLD)], works=set())
    res = b.renew()
    assert not res.ok and "CAPTCHA" in res.reason and res.shown
    assert b.saved == OLD and "saved" not in b.events
    assert b.events[-1] == ("closed", None)
    assert zb.UNATTENDED_SEC <= res.seconds < zb.UNATTENDED_SEC + 2 * zb.QUIET_SEC + 30
    # While the window is up the same cookies are tried now and then, not
    # every second.
    assert len(b.tried) <= 3 + zb.RETRY_FOR_SEC / zb.RETRY_SEC


def test_in_the_app_the_window_waits_for_its_user(monkeypatch):
    late = zb.UNATTENDED_SEC * 4
    b = Browser(monkeypatch, plan=[(0, OLD), (late, NEW)], works={NEW})
    res = b.renew(attended=True)
    assert res.ok and b.saved == NEW and res.seconds >= late


def test_an_answered_captcha_need_not_change_the_cookies(monkeypatch):
    b = Browser(monkeypatch, plan=[(0, OLD), (4, NEW)],
                works=lambda c, age: c == NEW and age > 70)
    res = b.renew()
    assert res.ok and res.shown and b.saved == NEW
    assert res.seconds < zb.QUIET_SEC + 70 + 2 * zb.RETRY_SEC


def test_a_window_its_user_closes_ends_the_wait(monkeypatch):
    b = Browser(monkeypatch, plan=[(0, OLD)], works=set())
    b.closes_at = 40
    res = b.renew(attended=True)
    assert not res.ok and res.seconds < zb.QUIET_SEC + 60
    # ... with one last look at what Firefox wrote on the way out.
    b = Browser(monkeypatch, works={NEW})
    b.closes_at = 40
    # (closed once for the reload, once at the end)
    b.cookies = lambda: NEW if b.events.count(("closed", None)) == 2 else OLD
    assert b.renew(attended=True).ok and b.saved == NEW


def test_stop_asks_firefox_to_close_and_does_not_wait(monkeypatch):
    b = Browser(monkeypatch, plan=[(0, OLD)], works=set())
    res = b.renew(should_stop=lambda: b.age() > 8)
    assert res.stopped and not res.ok and res.reason == "stopped"
    assert b.events[-1] == ("closed", 0) and b.saved == OLD


def test_a_trial_without_an_answer_says_nothing(monkeypatch):
    # No connection: after a few tries the new cookies are used as they are.
    b = Browser(monkeypatch, plan=[(0, OLD), (4, NEW)], works=lambda c, age: None)
    res = b.renew()
    assert res.ok and b.saved == NEW and not res.shown
    assert len(b.tried) == zb.TRIES_UNCLEAR
    # The ones that were refused stay refused: "no answer" is not "they work".
    b = Browser(monkeypatch, plan=[(0, OLD)], works=lambda c, age: None)
    assert not b.renew().ok


def test_the_window_stays_down_while_a_trial_waits_for_the_network(monkeypatch):
    def slow(cookies, age):
        b.clock.t += 12                              # each trial times out
        return None if len(b.tried) < 3 else True
    # The second trial starts after QUIET_SEC, with the first one unanswered.
    b = Browser(monkeypatch, plan=[(0, OLD), (14, NEW)], works=slow)
    res = b.renew()
    assert res.ok and not res.shown and res.seconds > zb.QUIET_SEC
    assert b.events.count("launched") == 1           # nor loaded again


def test_no_firefox(monkeypatch):
    b = Browser(monkeypatch, starts=False)
    res = b.renew()
    assert not res.ok and res.no_browser and "Firefox" in res.reason
    assert b.events == ["launched"]


def test_a_window_left_open_is_closed_first(monkeypatch):
    b = Browser(monkeypatch, plan=[(0, OLD), (4, NEW)], works={NEW})
    b.held = True
    assert b.renew().ok
    assert b.events[:2] == [("closed", None), "launched"]


def test_an_error_is_reported_and_frees_the_lock(monkeypatch):
    b = Browser(monkeypatch)
    monkeypatch.setattr(zb, "running", lambda p: 1 / 0)
    res = b.renew()
    assert not res.ok and "ZeroDivisionError" in res.reason
    assert not zb.capturing()


def test_cookies_another_capture_just_got_are_used(monkeypatch):
    b = Browser(monkeypatch, plan=[(0, OLD)])
    real = zb.CAPTURE_LOCK

    class Lock:
        def acquire(self, timeout=None):
            b.saved = NEW                            # the app's own capture ended
            return real.acquire(timeout=timeout)

        def release(self):
            real.release()
    monkeypatch.setattr(zb, "CAPTURE_LOCK", Lock())
    res = b.renew()
    assert res.ok and res.new and b.events == []


def test_the_trial_is_one_real_request(monkeypatch):
    made = {}

    class Session:
        last_failure_detail = "d"

        def __init__(self, *, cookies=None, timeout_sec=None):
            made["cookies"] = cookies

        def __enter__(self):
            return self

        def __exit__(self, *a):
            pass

        def fetch(self, t):
            made["ticker"] = t
            return made["rows"]

        @property
        def last_failure_kind(self):
            return made["kind"]
    monkeypatch.setattr(zs, "ZacksSession", Session)
    for rows, kind, want in (([{"q": 1}], None, True), (None, zs.FAIL_BLOCKED, False),
                             (None, zs.FAIL_NETWORK, None), (None, zs.FAIL_HTTP_5XX, None),
                             (None, zs.FAIL_HTTP_4XX, False), (None, zs.FAIL_PARSE_ERROR, True),
                             (None, zs.FAIL_NOT_FOUND, False)):
        made.update(rows=rows, kind=kind)
        assert REAL_TRY(NEW) is want, kind
    assert made["cookies"] == NEW and made["ticker"] == "AAPL"


def test_a_session_can_use_given_cookies(monkeypatch):
    monkeypatch.setattr(zs, "get_zacks_cookies", lambda: OLD)
    with zs.ZacksSession(cookies=NEW) as s:
        assert s._session.cookies.get("reese84") == "new"
    with zs.ZacksSession() as s:
        assert s._session.cookies.get("reese84") == "old"


# ── the window ────────────────────────────────────────────────────────────

def _proc(name, *cmdline):
    return types.SimpleNamespace(name=lambda: name, cmdline=lambda: list(cmdline), pid=7)


def test_only_firefox_on_the_zacks_profile_is_ours(tmp_path, monkeypatch):
    profile = tmp_path / "firefox_zacks_profile"
    target = zb._target(profile)
    assert zb._is_ours(_proc("firefox.exe", "firefox.exe", "-profile", str(profile)), target)
    assert not zb._is_ours(_proc("firefox.exe", "firefox.exe"), target)
    assert not zb._is_ours(_proc("firefox.exe", "firefox.exe", "-profile", "C:\\Own"), target)
    assert not zb._is_ours(_proc("chrome.exe", "chrome.exe", str(profile)), target)

    def gone():
        raise OSError("it ended")
    assert not zb._is_ours(types.SimpleNamespace(name=gone, cmdline=gone), target)


def test_the_window_is_put_out_of_sight_until_it_stays_there(tmp_path, monkeypatch):
    """Firefox shows its window up to three times while it starts. It ends up
    beyond the desktop, NOT minimised: a minimised page is held back and the
    check never finishes."""
    import psutil
    clock = Clock()
    monkeypatch.setattr(zb, "time", clock)
    monkeypatch.setattr(zb, "_desktop", lambda: (-4320, -170, 5280, 2740))
    profile = tmp_path / "firefox_zacks_profile"
    procs = {1: _proc("firefox.exe", "firefox.exe"),
             2: _proc("firefox.exe", "firefox.exe", "-profile", str(profile))}
    monkeypatch.setattr(psutil, "Process", lambda pid: procs[pid])
    t0 = clock.t
    # 10 = open before; 11 = the owner opens one now; 20 = ours, after 0.3 s.
    monkeypatch.setattr(zb, "_mozilla_windows", lambda: (
        {10: 1, 11: 1, 20: 2} if clock.t > t0 + 0.3 else {10: 1, 11: 1}))
    down, calls, comebacks = {"v": False}, [], [t0 + 1.0, t0 + 1.4]

    def minimised(h):
        if comebacks and clock.t >= comebacks[0]:
            comebacks.pop(0)
            down["v"] = False
        return down["v"]

    def command(h, c):
        calls.append((h, c))
        down["v"] = c == "SW_MINIMIZE"
    monkeypatch.setattr(zb, "_is_minimised", minimised)
    monkeypatch.setattr(zb, "_show_command", command)
    monkeypatch.setattr(zb, "_move", lambda h, x, y: calls.append((h, x, y)))
    monkeypatch.setattr(zb, "_on_screen", lambda h: False)
    assert zb.park_new_window(profile, {10}) is True
    away = (20, 5280 + zb.PARK_GAP, -170)
    assert calls == [away, (20, "SW_MINIMIZE")] * 3 + [(20, "SW_SHOWNOACTIVATE"), away]
    assert down["v"] is False
    assert clock.t - t0 >= 1.4 + zb.HOLD_SEC


def test_positions_are_real_pixels_only_while_asked():
    """In a background run Windows scales positions for a process that didn't
    ask for real ones, and the pinned monitor was missed."""
    import ctypes
    u = ctypes.windll.user32
    u.GetThreadDpiAwarenessContext.restype = ctypes.c_void_p
    u.GetAwarenessFromDpiAwarenessContext.argtypes = [ctypes.c_void_p]

    def awareness():
        return u.GetAwarenessFromDpiAwarenessContext(u.GetThreadDpiAwarenessContext())
    before = awareness()
    with zb._real_pixels():
        assert awareness() == 2                      # per monitor
    assert awareness() == before


def test_the_window_is_moved_in_real_pixels(monkeypatch):
    b = Browser(monkeypatch, plan=[(0, OLD)], works=set())
    import contextlib
    inside = {"v": False, "seen": []}

    @contextlib.contextmanager
    def pixels():
        inside["v"] = True
        yield
        inside["v"] = False
    monkeypatch.setattr(zb, "_real_pixels", pixels)
    monkeypatch.setattr(zb, "park_new_window", lambda *a, **k: inside["seen"].append(inside["v"]))
    monkeypatch.setattr(zb, "show_window", lambda *a, **k: inside["seen"].append(inside["v"]))
    b.renew()
    assert inside["seen"] == [True, True, True]      # opened, loaded once more, shown


def test_a_window_out_of_sight_is_not_on_screen(monkeypatch):
    import win32gui
    monkeypatch.setattr(zb, "_desktop", lambda: (-4320, -170, 5280, 2740))
    for rect, want in (((7280, -170, 9216, 876), False), ((-1926, 635, -377, 1472), True),
                       ((5000, 0, 6000, 900), True), ((0, 2740, 800, 3500), False)):
        monkeypatch.setattr(win32gui, "GetWindowRect", lambda h, r=rect: r)
        assert zb._on_screen(1) is want


def test_the_profile_lets_a_covered_window_work(tmp_path, monkeypatch):
    assert 'user_pref("widget.windows.window_occlusion_tracking.enabled", false);' in \
        zs._USER_JS_CONTENT


def test_no_window_appears(tmp_path, monkeypatch):
    clock = Clock()
    monkeypatch.setattr(zb, "time", clock)
    monkeypatch.setattr(zb, "_mozilla_windows", lambda: {10: 1})
    assert zb.park_new_window(tmp_path, {10}) is False
    assert clock.t - 1000.0 >= zb.WINDOW_WAIT_SEC


def test_closing_is_polite_first(tmp_path, monkeypatch):
    clock, state = Clock(), {"polite": True, "up": True}

    class P:
        pid = 7

        def terminate(self):
            state["killed"] = True
            state["up"] = False

    def ask(pids):
        state["asked"] = pids
        if state["polite"]:
            state["gone_at"] = clock.t + 3           # it saves its cookies first
        return 1

    def processes(p):
        if clock.t >= state.get("gone_at", 1e9):
            state["up"] = False
        return [P()] if state["up"] else []
    monkeypatch.setattr(zb, "time", clock)
    monkeypatch.setattr(zb, "_profile_processes", processes)
    monkeypatch.setattr(zb, "_ask_windows_to_close", ask)
    assert zb.close_firefox(tmp_path) is True
    assert state["asked"] == {7} and "killed" not in state
    state.update(polite=False, up=True, gone_at=1e9)
    assert zb.close_firefox(tmp_path, wait_sec=0) is False and "killed" not in state
    assert zb.close_firefox(tmp_path) is True and state["killed"]


def test_the_pinned_monitor_left_of_the_main_one(monkeypatch):
    """QSettings stores x = -4320 as an unsigned 32-bit value."""
    keys = dict(zip(zb.MONITOR_KEYS, (4294962976, 1443, 2304, 1296)))
    monkeypatch.setattr(app_prefs, "_BACKEND", keys)
    assert zb.saved_geometry() == (-4320, 1443, 2304, 1296)
    monkeypatch.setattr(app_prefs, "_BACKEND", {})
    assert zb.saved_geometry() is None
    monkeypatch.setattr(app_prefs, "_BACKEND", dict(keys, **{zb.MONITOR_KEYS[2]: 0}))
    assert zb.saved_geometry() is None


def test_the_pin_finds_its_monitor(monkeypatch):
    left, main, right = (-1920, 641, 0, 1721), (0, 0, 3840, 2160), (3840, -170, 5280, 2390)
    monkeypatch.setattr(zb, "_monitors", lambda: [left, main, right])
    assert zb.pinned_monitor((-1920, 641, 1920, 1080)) == left
    assert zb.pinned_monitor((0, 0, 3840, 2160)) == main
    assert zb.pinned_monitor((3840, -170, 1440, 2560)) == right
    # Saved up to 9.4.1: the position times the display scaling (2.25, 1.5).
    assert zb.pinned_monitor((-4320, 1443, 2304, 1296)) == left
    assert zb.pinned_monitor((5760, -255, 2160, 3840)) == right
    # A monitor that is gone, and no pin: the main one is used.
    assert zb.pinned_monitor((-1920, 2000, 1920, 1080)) is None
    assert zb.pinned_monitor((9000, 10, 100, 100)) is None
    assert zb.pinned_monitor(None) is None


def test_the_pin_is_saved_in_real_pixels(_qapp):
    """What is saved is a connected monitor's own rectangle."""
    from PyQt6.QtWidgets import QWidget
    from trade_scanner_fh.gui.main_window import MainWindow
    import win32gui
    w = QWidget()
    w.winId = lambda: win32gui.GetDesktopWindow()
    got = MainWindow._resolve_current_monitor_geometry(w)
    with zb._real_pixels():
        rects = [(m[0], m[1], m[2] - m[0], m[3] - m[1]) for m in zb._monitors()]
    assert got in rects
    assert zb.pinned_monitor(got) is not None


def test_expired_cookies_are_dropped_in_either_unit(tmp_path):
    """Firefox now stores `expiry` in milliseconds; read as seconds, nothing
    ever looked expired."""
    now = time.time()
    db = tmp_path / "cookies.sqlite"
    con = sqlite3.connect(str(db))
    con.execute("CREATE TABLE moz_cookies (name, value, host, expiry)")
    con.executemany("INSERT INTO moz_cookies VALUES (?,?,'.zacks.com',?)", [
        ("reese84", "fresh-ms", int((now + 900) * 1000)),
        ("visid_incap_1", "old-ms", int((now - 900) * 1000)),
        ("visid_incap_2", "fresh-s", int(now + 900)),
        ("visid_incap_3", "old-s", int(now - 900)), ("nlbi_1", "session", 0)])
    con.commit()
    con.close()
    assert zs.read_cookies_from_firefox_profile(tmp_path) == \
        "reese84=fresh-ms; visid_incap_2=fresh-s; nlbi_1=session"


# ── a fill in a background refresh ────────────────────────────────────────

class Zacks:
    """zacks.com for a whole fill: answers while its cookies are good, for
    `lasts` tickers per set of cookies."""

    def __init__(self, monkeypatch, *, lasts, renewals=()):
        from trade_scanner_fh import earnings_history as eh
        self.left, self.lasts = 0, lasts
        self.renewals = list(renewals)
        self.fetched, self.calls = [], 0
        zk = self

        class Session:
            last_failure_detail = None

            def __init__(self, **k):
                self.last_failure_kind = None
                self.last_merge_stats = {}

            def __enter__(self):
                return self

            def __exit__(self, *a):
                pass

            def refresh_cookies(self):
                zk.left = zk.lasts
                return 3

            def fetch(self, sym, years=5):
                if zk.left <= 0:
                    self.last_failure_kind = zs.FAIL_BLOCKED
                    return None
                zk.left -= 1
                zk.fetched.append(sym)
                self.last_failure_kind = None
                return [{"period_ending": pd.Timestamp("2026-09-30"),
                         "report_date": pd.Timestamp("2026-11-01"), "report_time": "Close",
                         "estimated_eps": 2.0, "reported_eps": 2.1, "surprise_eps": 0.1,
                         "surprise_eps_pct": 5.0, "estimated_rev": 100.0,
                         "reported_rev": 105.0, "surprise_rev": 5.0, "surprise_rev_pct": 5.0}]

        def renew(**k):
            zk.calls += 1
            zk.kwargs = k
            return zk.renewals.pop(0) if zk.renewals else zb.Renewal(True, new=True)
        monkeypatch.setattr(eh, "ZacksSession", Session)
        monkeypatch.setattr(eh.time, "sleep", lambda s: None)
        from trade_scanner_fh import fill_framework
        monkeypatch.setattr(fill_framework.time, "sleep", lambda s: None)
        monkeypatch.setattr(zb, "renew_cookies", renew)
        monkeypatch.setattr(zs, "has_zacks_cookies", lambda: True)


def _fill(symbols, **opts):
    from trade_scanner_fh import refresh as R
    run = R.Run("zacks", R.Options(**opts))
    out = R._source_fill(run, "zacks", list(symbols), set(), mode="targeted")
    return run, out


TEN = [f"T{i:02d}" for i in range(10)]


def test_a_background_fill_renews_the_cookies_and_loses_no_ticker(tmp_parquets, monkeypatch):
    zk = Zacks(monkeypatch, lasts=100)
    run, out = _fill(TEN)
    assert out["filled"] == 10 and out["errors"] == 0 and out["cookies_renewed"] == 1
    assert zk.fetched == TEN and zk.calls == 1
    assert not run.warnings and "blocked" not in out
    assert any("carrying on" in x for x in run.lines)
    # A background refresh never waits for hours (that is the app's).
    assert not zk.kwargs.get("attended")


def test_cookies_that_run_out_again_are_renewed_again(tmp_parquets, monkeypatch):
    zk = Zacks(monkeypatch, lasts=4)
    run, out = _fill([f"U{i:02d}" for i in range(18)])
    assert out["filled"] == 18 and zk.calls == out["cookies_renewed"] >= 4
    assert not run.warnings


def test_a_short_list_gets_new_cookies_too(tmp_parquets, monkeypatch):
    """Three tickers due with stale cookies used to fail one by one: five
    blocks in a row never came together."""
    zk = Zacks(monkeypatch, lasts=100)
    _run, out = _fill(["AAA", "BBB", "CCC"])
    assert out["filled"] == 3 and out["errors"] == 0 and zk.calls == 1
    # ... and when they don't help, that is said as well.
    zk = Zacks(monkeypatch, lasts=0)
    run, out = _fill(["DDD", "EEE"])
    assert zk.calls == 1 and out["not_asked"] == 2 and "2 ticker(s) left" in run.warnings[0]


def test_new_cookies_that_do_not_help_end_zacks(tmp_parquets, monkeypatch):
    zk = Zacks(monkeypatch, lasts=0)
    run, out = _fill(TEN)
    assert zk.calls == 1                             # not again and again
    assert out["filled"] == 0 and out["blocked"] and out["not_asked"] == 10
    assert len(run.warnings) == 1 and "10 ticker(s) left" in run.warnings[0]
    assert "did not help" in run.warnings[0]


def test_a_failed_renewal_is_reported_with_what_is_left(tmp_parquets, monkeypatch):
    Zacks(monkeypatch, lasts=6, renewals=[zb.Renewal(True, new=True),
                                          zb.Renewal(False, "zacks.com wants a CAPTCHA")])
    run, out = _fill([f"V{i:02d}" for i in range(20)])
    assert out["filled"] == 6 and out["not_asked"] == 14 and out["blocked"]
    assert "CAPTCHA" in run.warnings[0] and "14 ticker(s)" in run.warnings[0]


def test_stopping_while_waiting_is_not_a_block(tmp_parquets, monkeypatch):
    Zacks(monkeypatch, lasts=0, renewals=[zb.Renewal(False, "stopped", stopped=True)])
    run, out = _fill(TEN)
    assert "blocked" not in out and not run.warnings


def test_a_source_that_answered_nothing_is_not_ok(tmp_parquets, monkeypatch):
    """Zacks timing out on every ticker used to end as "ok, 0 filled"."""
    from trade_scanner_fh import earnings_history as eh
    from trade_scanner_fh import refresh as R
    monkeypatch.setattr(zs, "has_zacks_cookies", lambda: True)
    kinds = {}

    def fill(syms, black, **k):
        for s in syms:
            k["failed_cb"](s, kinds.get(s, zs.FAIL_NETWORK), "Timeout")
        return kinds.get("filled", 0), len(syms)
    monkeypatch.setattr(eh, "targeted_fill_zacks", fill)
    rep = R.run("zacks", R.Options(tickers=("AAA", "BBB", "CCC")))
    assert rep["steps"][-1]["status"] == "warning"
    assert "none of 3 ticker(s) (3 x network)" in rep["warnings"][0]
    # Not covered by Zacks is an answer; so is one filled ticker.
    kinds.update(AAA=zs.FAIL_NOT_FOUND, BBB=zs.FAIL_NOT_FOUND, CCC=zs.FAIL_NOT_FOUND)
    assert not R.run("zacks", R.Options(tickers=("AAA", "BBB", "CCC")))["warnings"]
    kinds.clear()
    kinds["filled"] = 1
    assert not R.run("zacks", R.Options(tickers=("AAA", "BBB", "CCC")))["warnings"]


def test_a_run_uses_a_limited_number_of_cookies(monkeypatch):
    monkeypatch.setattr(zb, "renew_cookies", lambda **k: zb.Renewal(True, new=True))
    h = zb.BlockHandler(should_stop=lambda: False, say=lambda m: None)
    count = h.progress(lambda d, t: None)
    for i in range(zb.MAX_PER_RUN):
        count(i + 5, 1000)
        assert h(5, None) == "continue"
    count(500, 1000)
    assert h(5, None) == "stop" and "used up" in h.gave_up and h.left == 505


# ── the app ───────────────────────────────────────────────────────────────

def test_the_app_worker_uses_the_same_step(monkeypatch):
    from trade_scanner_fh.gui.workers import FirefoxCookieWaitWorker
    seen = {}

    def renew(**k):
        seen.update(k)
        k["say"]("a line")
        return zb.Renewal(True, new=True, cookies=3, reason="")
    monkeypatch.setattr(zb, "renew_cookies", renew)
    w = FirefoxCookieWaitWorker(geometry=(1, 2, 3, 4))
    got, lines = [], []
    w.finished.connect(lambda *a: got.append(a))
    w.log_msg.connect(lines.append)
    w.run()
    assert got == [(True, 3, True, "")] and lines == ["a line"]
    assert seen["attended"] is True and seen["geometry"] == (1, 2, 3, 4)
    assert seen["should_stop"]() is False
    w.request_stop()
    assert seen["should_stop"]() is True


def _window(paused=True):
    from trade_scanner_fh.gui.main_window import MainWindow
    win = MainWindow.__new__(MainWindow)
    win.log_panel = MagicMock()
    win.act_zacks_open_cookie_browser = MagicMock()
    win._cookie_wait_worker = MagicMock()
    win._zacks_worker = MagicMock()
    win._zacks_worker.isRunning.return_value = True
    win._zacks_worker_awaiting_resume = win._zacks_worker if paused else None
    return win, MainWindow


def test_the_paused_fill_resumes_or_ends_with_the_verdict(_qapp):
    for new in (True, False):
        win, MW = _window()
        MW._on_cookie_wait_done(win, True, 3, new, "")
        win._zacks_worker.resume_after_block.assert_called_once()
        assert win._cookie_wait_worker is None
        win.act_zacks_open_cookie_browser.setEnabled.assert_called_with(True)

    win, MW = _window()
    MW._on_cookie_wait_done(win, False, 0, False, "stopped")
    win._zacks_worker.cancel_after_block.assert_called_once()

    win, MW = _window()
    with patch.object(MW, "_fallback_to_paste_dialog_or_cancel") as fallback:
        MW._on_cookie_wait_done(win, False, 0, False, "no Firefox")
    fallback.assert_called_once_with(win._zacks_worker)
    assert "no Firefox" in win.log_panel.write_line.call_args[0][0]

    # The menu action: nothing is paused, nothing is resumed.
    win, MW = _window(paused=False)
    with patch.object(MW, "_fallback_to_paste_dialog_or_cancel") as fallback:
        MW._on_cookie_wait_done(win, False, 0, False, "no Firefox")
        MW._on_cookie_wait_done(win, True, 3, True, "")
    fallback.assert_not_called()
    win._zacks_worker.resume_after_block.assert_not_called()


def test_stopping_the_fill_stops_the_cookie_wait(_qapp):
    win, MW = _window()
    MW._stop_zacks_fill(win)
    win._zacks_worker.request_stop.assert_called_once()
    win._cookie_wait_worker.request_stop.assert_called_once()
    # The user's own menu action is not the fill's: it goes on.
    win, MW = _window(paused=False)
    MW._stop_zacks_fill(win)
    win._cookie_wait_worker.request_stop.assert_not_called()


def test_the_menu_waits_for_a_refresh_that_is_getting_cookies(_qapp):
    from PyQt6.QtWidgets import QMessageBox
    win, MW = _window(paused=False)
    win._cookie_wait_worker = None
    with zb.CAPTURE_LOCK, patch.object(QMessageBox, "information") as info, \
            patch.object(MW, "_launch_cookie_browser_and_wait") as launch:
        MW._refresh_zacks_cookies_action(win)
    info.assert_called_once()
    launch.assert_not_called()


def test_the_app_asks_once_for_the_last_few_of_a_fill(_qapp):
    """The app's handler keeps no count of its own: a list ending in a short
    run of blocks must not open Firefox over and over."""
    from trade_scanner_fh.gui.workers import ZacksFillWorker
    w = ZacksFillWorker(["AAA", "BBB"], set(), mode="targeted")
    asked = []
    w.imperva_block_detected.connect(lambda n: (asked.append(n), w.resume_after_block()))
    assert w._on_imperva_block(2, None) == "continue"
    assert w._on_imperva_block(2, None) == "stop"
    assert asked == [2]
    assert w._on_imperva_block(5, None) == "continue"     # a full run of blocks: as before


def test_the_command_line_exe_carries_what_it_needs():
    from pathlib import Path
    spec = (Path(__file__).resolve().parents[2] / "Trade_Scanner_FH.spec").read_text(
        encoding="utf-8-sig")
    cli = spec.split("['launch_cli.py']")[1]
    for name in ("trade_scanner_fh.zacks_browser", "win32gui", "win32process", "psutil"):
        assert f"'{name}'" in cli, name


def test_no_test_starts_a_browser():
    """The seal in conftest: nothing to start, and no trial request."""
    assert zs.launch_firefox_for_zacks_cookies() is None
    with pytest.raises(AssertionError):
        zb.try_cookies(NEW)
