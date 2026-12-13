"""Tests for the manual cookie-refresh flow (May 2026 rewrite).

Covers:
  - `_has_imperva_signature` / `_cookie_signature` semantics
  - `ensure_zacks_profile_dir` writes user.js with the prefs that
    suppress Firefox first-run dialogs
  - `read_cookies_from_firefox_profile` reads cookies.sqlite via
    stdlib sqlite3 (no browser_cookie3 dep)
  - `launch_firefox_for_zacks_cookies` spawns Firefox with
    -no-remote / -profile / URL
  - The Imperva-fill bulk-threshold guard in main_window
  - The MainWindow cookie-browser monitor preference (set / clear)
  - The MainWindow.act_zacks_open_cookie_browser launches the new
    flow with the saved geometry

What happens once Firefox runs (9.5.0: out of sight, the cookies tried, closed by
itself) is in test_v95_zacks_cookies.py.
"""
from __future__ import annotations

import sqlite3
import time
from datetime import date
from pathlib import Path
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest

from trade_scanner_fh import zacks_scraper as zs


@pytest.fixture
def tmp_data_dir(tmp_path, monkeypatch):
    """Redirect config.DATA_DIR to a tmp path. The persistent profile
    + cookies file land under here per scanner_data convention."""
    from trade_scanner_fh import config as cfg
    monkeypatch.setattr(cfg, "DATA_DIR", tmp_path)
    return tmp_path


# ──────────────────────────────────────────────────────────────────────
# _has_imperva_signature / _cookie_signature
# ──────────────────────────────────────────────────────────────────────

def test_imperva_signature_requires_real_token():
    assert zs._has_imperva_signature("reese84=foo")
    assert zs._has_imperva_signature("visid_incap_xxx=bar")
    assert not zs._has_imperva_signature("cookie_disclosure=Y")
    assert not zs._has_imperva_signature("")


def test_complete_imperva_tokens_requires_both_cookies():
    """The mid-flight capture path's gate: visid_incap is set early in
    the JS challenge, reese84 only lands when the challenge completes.
    Capturing on visid_incap alone would grab cookies mid-flight."""
    # Both present (in either order, with arbitrary visid_incap suffix).
    assert zs._has_complete_imperva_tokens(
        "reese84=A; visid_incap_2944342=B")
    assert zs._has_complete_imperva_tokens(
        "visid_incap_999=Y; foo=bar; reese84=Z")
    # Only one present — challenge in flight, NOT safe to capture.
    assert not zs._has_complete_imperva_tokens("reese84=A")
    assert not zs._has_complete_imperva_tokens("visid_incap_1=B")
    # Neither — empty / stale-only profile.
    assert not zs._has_complete_imperva_tokens("")
    assert not zs._has_complete_imperva_tokens(
        "cookie_disclosure=Y; nr_data=foo")


def test_cookie_signature_changes_when_reese84_changes():
    a = "reese84=AAAAA; visid_incap_1=foo"
    b = "reese84=BBBBB; visid_incap_1=foo"
    assert zs._cookie_signature(a) != zs._cookie_signature(b)


def test_cookie_signature_ignores_irrelevant_keys():
    a = "reese84=X; visid_incap_1=Y"
    b = "reese84=X; visid_incap_1=Y; nr_data=junk; cookie_disclosure=Y"
    assert zs._cookie_signature(a) == zs._cookie_signature(b)


def test_cookie_signature_empty_for_blank():
    assert zs._cookie_signature("") == ""


# ──────────────────────────────────────────────────────────────────────
# ensure_zacks_profile_dir + user.js content
# ──────────────────────────────────────────────────────────────────────

def test_profile_dir_lives_under_data_dir(tmp_data_dir):
    expected = tmp_data_dir / "firefox_zacks_profile"
    assert zs.get_zacks_profile_dir() == expected


def test_ensure_profile_creates_dir_and_writes_user_js(tmp_data_dir):
    profile = zs.ensure_zacks_profile_dir()
    assert profile.exists()
    assert profile.is_dir()
    user_js = profile / "user.js"
    assert user_js.exists()
    content = user_js.read_text(encoding="utf-8")
    # Each of these dialogs would block JS on a fresh profile if the
    # corresponding pref were missing — these are what makes the
    # persistent profile usable on first launch.
    must_have = [
        ("browser.aboutwelcome.enabled", "false"),
        ("browser.shell.checkDefaultBrowser", "false"),
        ("datareporting.policy.dataSubmissionPolicyAcceptedVersion", "2"),
        ("app.update.enabled", "false"),
        ("browser.tabs.warnOnClose", "false"),
        ("identity.fxaccounts.toolbar.enabled", "false"),
        # Issue #3 fix: Firefox must launch CLEAN — ignore the saved
        # sessionstore data and the configured homepage so the cmdline
        # URL is the only page the browser loads. Without these, a
        # profile with prior tabs would restore them and silently drop
        # our AAPL earnings-calendar URL.
        ("browser.startup.page", "0"),
        ("browser.startup.homepage", '"about:blank"'),
        ("browser.sessionstore.resume_session_once", "false"),
        ("browser.sessionstore.resume_from_crash", "false"),
    ]
    for pref, val in must_have:
        line = f'user_pref("{pref}", {val});'
        assert line in content, f"missing critical pref: {line}"


def test_ensure_profile_is_idempotent(tmp_data_dir):
    p1 = zs.ensure_zacks_profile_dir()
    p2 = zs.ensure_zacks_profile_dir()
    assert p1 == p2
    assert (p1 / "user.js").exists()


# ──────────────────────────────────────────────────────────────────────
# read_cookies_from_firefox_profile (stdlib sqlite3)
# ──────────────────────────────────────────────────────────────────────

def _make_cookies_sqlite(profile_dir: Path, rows: list[tuple]):
    """Build a cookies.sqlite that mirrors Firefox's moz_cookies schema
    just enough for the read function to work. Each row is
    (name, value, host, expiry)."""
    profile_dir.mkdir(parents=True, exist_ok=True)
    db = profile_dir / "cookies.sqlite"
    if db.exists():
        db.unlink()
    conn = sqlite3.connect(str(db))
    conn.execute(
        """
        CREATE TABLE moz_cookies (
            id INTEGER PRIMARY KEY,
            originAttributes TEXT NOT NULL DEFAULT '',
            name TEXT,
            value TEXT,
            host TEXT,
            path TEXT,
            expiry INTEGER,
            lastAccessed INTEGER,
            creationTime INTEGER,
            isSecure INTEGER,
            isHttpOnly INTEGER,
            inBrowserElement INTEGER DEFAULT 0,
            sameSite INTEGER DEFAULT 0,
            rawSameSite INTEGER DEFAULT 0,
            schemeMap INTEGER DEFAULT 0
        )
        """
    )
    for (name, value, host, expiry) in rows:
        conn.execute(
            """
            INSERT INTO moz_cookies
              (name, value, host, path, expiry, lastAccessed,
               creationTime, isSecure, isHttpOnly)
            VALUES (?, ?, ?, '/', ?, 0, 0, 0, 0)
            """,
            (name, value, host, expiry),
        )
    conn.commit()
    conn.close()
    return db


def test_read_cookies_returns_zacks_subset(tmp_data_dir):
    profile = tmp_data_dir / "firefox_zacks_profile"
    future = int(time.time()) + 3600
    _make_cookies_sqlite(profile, [
        ("reese84", "abc123", ".zacks.com", future),
        ("visid_incap_2944342", "xyz", ".zacks.com", future),
        ("foreign", "x", ".other.com", future),
    ])
    cookie_str = zs.read_cookies_from_firefox_profile(profile)
    assert "reese84=abc123" in cookie_str
    assert "visid_incap_2944342=xyz" in cookie_str
    assert "foreign" not in cookie_str
    assert "other.com" not in cookie_str


def test_read_cookies_filters_expired(tmp_data_dir):
    profile = tmp_data_dir / "firefox_zacks_profile"
    past = int(time.time()) - 3600
    future = int(time.time()) + 3600
    _make_cookies_sqlite(profile, [
        ("reese84", "fresh", ".zacks.com", future),
        ("expired_token", "stale", ".zacks.com", past),
    ])
    cookie_str = zs.read_cookies_from_firefox_profile(profile)
    assert "reese84=fresh" in cookie_str
    assert "expired_token" not in cookie_str


def test_read_cookies_keeps_session_cookies(tmp_data_dir):
    """Firefox stores session cookies with expiry=0; we keep them
    since Imperva sometimes hands out short-lived tokens that way.

    Uses an Imperva cookie name because the SELECT is name-scoped since audit
    2026-08-12 (SEC-7) — the expiry=0 behaviour under test is unchanged.
    """
    profile = tmp_data_dir / "firefox_zacks_profile"
    future = int(time.time()) + 3600
    _make_cookies_sqlite(profile, [
        ("reese84", "abc", ".zacks.com", future),
        ("incap_ses_99_1", "live", ".zacks.com", 0),
    ])
    cookie_str = zs.read_cookies_from_firefox_profile(profile)
    assert "incap_ses_99_1=live" in cookie_str


def test_read_cookies_only_takes_imperva_cookies(tmp_data_dir):
    """Audit 2026-08-12 (SEC-7): the SELECT took EVERY %zacks.com% cookie and
    persisted all of them — 8,647 bytes for what should be ~2. If the user
    ever logs into a Zacks account in this profile, that swept up the account
    session cookie too. Only the cookies the Imperva challenge needs are
    captured now."""
    profile = tmp_data_dir / "firefox_zacks_profile"
    future = int(time.time()) + 3600
    _make_cookies_sqlite(profile, [
        ("reese84", "needed", ".zacks.com", future),
        ("visid_incap_12345", "needed", ".zacks.com", future),
        ("nlbi_12345", "needed", ".zacks.com", future),
        ("user_session", "SECRET", ".zacks.com", future),
        ("remember_me_token", "SECRET", ".zacks.com", future),
    ])
    cookie_str = zs.read_cookies_from_firefox_profile(profile)
    assert "reese84=needed" in cookie_str
    assert "visid_incap_12345=needed" in cookie_str
    assert "SECRET" not in cookie_str
    assert "user_session" not in cookie_str
    assert "remember_me_token" not in cookie_str


def test_read_cookies_returns_empty_when_db_missing(tmp_data_dir):
    profile = tmp_data_dir / "firefox_zacks_profile"
    # No cookies.sqlite created.
    profile.mkdir(parents=True, exist_ok=True)
    assert zs.read_cookies_from_firefox_profile(profile) == ""


def test_read_cookies_strips_quote_wrapping(tmp_data_dir):
    profile = tmp_data_dir / "firefox_zacks_profile"
    future = int(time.time()) + 3600
    _make_cookies_sqlite(profile, [
        ("reese84", '"quoted-value"', ".zacks.com", future),
    ])
    cookie_str = zs.read_cookies_from_firefox_profile(profile)
    assert cookie_str == "reese84=quoted-value"


# ──────────────────────────────────────────────────────────────────────
# launch_firefox_for_zacks_cookies (subprocess + flags)
# ──────────────────────────────────────────────────────────────────────

def test_launch_returns_none_when_firefox_not_installed(
    tmp_data_dir, monkeypatch, caplog,
):
    monkeypatch.setattr(zs, "_firefox_executable", lambda: None)
    with caplog.at_level("WARNING", logger="scanner.zacks"):
        pid = zs.launch_firefox_for_zacks_cookies()
    assert pid is None
    assert "Firefox not found" in caplog.text


def test_launch_passes_no_remote_profile_url(
    tmp_data_dir, monkeypatch,
):
    captured = {}

    def fake_popen(args, **kwargs):
        captured["args"] = list(args)
        m = MagicMock()
        m.pid = 12345
        return m

    monkeypatch.setattr(
        zs, "_firefox_executable",
        lambda: Path(r"C:\fake\firefox.exe"),
    )
    monkeypatch.setattr("subprocess.Popen", fake_popen)

    pid = zs.launch_firefox_for_zacks_cookies()
    assert pid == 12345
    args = captured["args"]
    assert "-no-remote" in args
    # 9.5.0: it works out of sight; it must not ask for the foreground.
    assert "-foreground" not in args
    # Profile arg points at the persistent dir under DATA_DIR
    profile_idx = args.index("-profile")
    assert args[profile_idx + 1].endswith("firefox_zacks_profile")
    # `-new-window <url>` must be present and pair with the URL.
    # Without `-new-window`, Firefox treats a trailing positional URL
    # as secondary to any saved sessionstore tabs and may drop it.
    nw_idx = args.index("-new-window")
    assert args[nw_idx + 1] == zs._ZACKS_REFRESH_URL
    # URL is the canonical AAPL earnings page
    assert args[-1] == zs._ZACKS_REFRESH_URL


def test_launch_uses_custom_url_when_supplied(tmp_data_dir, monkeypatch):
    captured = {}

    def fake_popen(args, **kwargs):
        captured["args"] = list(args)
        m = MagicMock()
        m.pid = 1
        return m

    monkeypatch.setattr(zs, "_firefox_executable",
                        lambda: Path(r"C:\fake\firefox.exe"))
    monkeypatch.setattr("subprocess.Popen", fake_popen)

    zs.launch_firefox_for_zacks_cookies(url="https://example.com/probe")
    assert captured["args"][-1] == "https://example.com/probe"


def test_launch_seeds_user_js_before_popen(tmp_data_dir, monkeypatch):
    """The audit fix: user.js must exist on disk BEFORE Firefox
    launches, so first-run dialogs are suppressed."""
    captured = {}

    def fake_popen(args, **kwargs):
        i = args.index("-profile")
        profile = Path(args[i + 1])
        captured["user_js_present_at_spawn"] = (profile / "user.js").exists()
        m = MagicMock()
        m.pid = 1
        return m

    monkeypatch.setattr(zs, "_firefox_executable",
                        lambda: Path(r"C:\fake\firefox.exe"))
    monkeypatch.setattr("subprocess.Popen", fake_popen)

    zs.launch_firefox_for_zacks_cookies()
    assert captured["user_js_present_at_spawn"] is True


# ──────────────────────────────────────────────────────────────────────
# MainWindow cookie-browser monitor preference (Settings menu)
# ──────────────────────────────────────────────────────────────────────

def test_set_cookie_monitor_persists_geom(_qapp, tmp_data_dir):
    from trade_scanner_fh.gui.main_window import MainWindow

    parent = MainWindow.__new__(MainWindow)
    parent._cookie_monitor_geom = None
    parent.log_panel = MagicMock()
    parent._resolve_current_monitor_geometry = lambda: (100, 200, 1920, 1080)
    saved = {}
    parent._save_cookie_monitor_pref = (
        lambda g: saved.update({"geom": g})
    )

    import types
    bound = types.MethodType(
        MainWindow._set_cookie_browser_monitor_action, parent,
    )
    bound()
    assert parent._cookie_monitor_geom == (100, 200, 1920, 1080)
    assert saved["geom"] == (100, 200, 1920, 1080)


def test_clear_cookie_monitor_wipes_geom(_qapp, tmp_data_dir):
    from trade_scanner_fh.gui.main_window import MainWindow

    parent = MainWindow.__new__(MainWindow)
    parent._cookie_monitor_geom = (1, 2, 3, 4)
    parent.log_panel = MagicMock()
    saved = {"geom": "untouched"}
    parent._save_cookie_monitor_pref = (
        lambda g: saved.update({"geom": g})
    )

    import types
    bound = types.MethodType(
        MainWindow._clear_cookie_browser_monitor_action, parent,
    )
    bound()
    assert parent._cookie_monitor_geom is None
    assert saved["geom"] is None


def test_set_cookie_monitor_warns_when_geometry_unresolvable(
    _qapp, tmp_data_dir,
):
    from PyQt6.QtWidgets import QMessageBox
    from trade_scanner_fh.gui.main_window import MainWindow

    parent = MainWindow.__new__(MainWindow)
    parent._cookie_monitor_geom = None
    parent.log_panel = MagicMock()
    parent._resolve_current_monitor_geometry = lambda: None
    parent._save_cookie_monitor_pref = MagicMock()

    with patch.object(QMessageBox, "warning") as warn:
        import types
        bound = types.MethodType(
            MainWindow._set_cookie_browser_monitor_action, parent,
        )
        bound()
    warn.assert_called_once()
    assert parent._cookie_monitor_geom is None


# ──────────────────────────────────────────────────────────────────────
# MainWindow refresh-cookies action launches new flow + worker
# ──────────────────────────────────────────────────────────────────────

def test_refresh_action_launches_firefox_with_saved_geometry(
    _qapp, tmp_data_dir,
):
    from trade_scanner_fh.gui.main_window import MainWindow

    parent = MainWindow.__new__(MainWindow)
    parent._cookie_monitor_geom = (50, 60, 1280, 720)
    parent._cookie_wait_worker = None
    parent._zacks_worker_awaiting_resume = None
    parent.log_panel = MagicMock()
    parent.act_zacks_open_cookie_browser = MagicMock()

    captured = {}

    class FakeWorker:
        def __init__(self, *, geometry=None):
            captured["geometry"] = geometry
            self.log_msg = MagicMock()
            self.finished = MagicMock()
        def isRunning(self):
            return False
        def start(self):
            captured["started"] = True

    with patch(
        "trade_scanner_fh.gui.workers.FirefoxCookieWaitWorker",
        FakeWorker,
    ):
        import types
        bound = types.MethodType(
            MainWindow._refresh_zacks_cookies_action, parent,
        )
        bound()

    assert captured == {"geometry": (50, 60, 1280, 720), "started": True}
    parent.act_zacks_open_cookie_browser.setEnabled.assert_called_with(False)


def test_refresh_action_blocks_double_launch(_qapp, tmp_data_dir):
    """A second click while a wait-worker is already running must
    show an info message instead of spawning another Firefox."""
    from PyQt6.QtWidgets import QMessageBox
    from trade_scanner_fh.gui.main_window import MainWindow

    parent = MainWindow.__new__(MainWindow)
    parent._cookie_monitor_geom = None
    parent.log_panel = MagicMock()
    fake_worker = MagicMock()
    fake_worker.isRunning.return_value = True
    parent._cookie_wait_worker = fake_worker

    with patch.object(QMessageBox, "information") as info, patch(
        "trade_scanner_fh.zacks_scraper."
        "launch_firefox_for_zacks_cookies",
        side_effect=AssertionError(
            "must not relaunch while a wait is in flight",
        ),
    ):
        import types
        bound = types.MethodType(
            MainWindow._refresh_zacks_cookies_action, parent,
        )
        bound()
    info.assert_called_once()


# ──────────────────────────────────────────────────────────────────────
# Bulk-fill threshold guard on the live smart-refresh path
# ──────────────────────────────────────────────────────────────────────
# v9.0.0: these four drove the dormant Zacks-only
# `_kick_off_zacks_smart_refresh`, removed as dead code. The guard they
# protect lives on the launch-time multi-source refresh
# (`EarningsRefreshCoordinator._kick_off_smart_refresh`, through MainWindow's
# delegate), so that is what they exercise now.


def _live_refresh_window(monkeypatch, candidates, threshold):
    from trade_scanner_fh import config as cfg
    from trade_scanner_fh.gui.main_window import MainWindow

    monkeypatch.setattr(cfg, "ZACKS_SMART_REFRESH_BULK_THRESHOLD", threshold)
    monkeypatch.setattr(
        "trade_scanner_fh.earnings_history.find_smart_refresh_candidates",
        lambda u, b: list(candidates),
    )
    parent = MainWindow.__new__(MainWindow)
    parent._universe_df = pd.DataFrame({"symbol": list(candidates)})
    parent._symbols = list(candidates)
    parent._get_universe_symbols = lambda: list(candidates)
    parent._etf_adr_auto_skip_set = lambda: set()
    parent._blacklist = set()
    parent._zacks_blacklist = set()
    parent._finviz_blacklist = set()
    parent._finnhub_blacklist = set()
    parent._earnings_auto_refresh_ref = [True]
    parent.log_panel = MagicMock()
    launches = []
    parent._launch_smart_refresh_workers = (
        lambda c, **kw: launches.append((list(c), kw)))
    return parent, launches


def test_bulk_threshold_prompt_yes_launches_the_refresh(
    _qapp, tmp_data_dir, monkeypatch,
):
    from PyQt6.QtWidgets import QMessageBox
    bulk = [f"T{i:04d}" for i in range(50)]
    parent, launches = _live_refresh_window(monkeypatch, bulk, 10)
    with patch.object(QMessageBox, "question",
                      return_value=QMessageBox.StandardButton.Yes):
        parent._kick_off_smart_refresh()
    assert len(launches) == 1
    assert launches[0][0] == bulk
    assert launches[0][1]["due"] is True


def test_bulk_threshold_prompt_no_skips_run(
    _qapp, tmp_data_dir, monkeypatch,
):
    from PyQt6.QtWidgets import QMessageBox
    bulk = [f"T{i:04d}" for i in range(50)]
    parent, launches = _live_refresh_window(monkeypatch, bulk, 10)
    with patch.object(QMessageBox, "question",
                      return_value=QMessageBox.StandardButton.No):
        parent._kick_off_smart_refresh()
    assert launches == []
    assert parent._earnings_auto_refresh_ref[0] is True


def test_bulk_threshold_prompt_cancel_disables_auto_refresh(
    _qapp, tmp_data_dir, monkeypatch,
):
    from PyQt6.QtWidgets import QMessageBox
    bulk = [f"T{i:04d}" for i in range(50)]
    parent, launches = _live_refresh_window(monkeypatch, bulk, 10)
    with patch.object(QMessageBox, "question",
                      return_value=QMessageBox.StandardButton.Cancel):
        parent._kick_off_smart_refresh()
    assert launches == []
    assert parent._earnings_auto_refresh_ref[0] is False


def test_under_threshold_skips_prompt_and_starts_directly(
    _qapp, tmp_data_dir, monkeypatch,
):
    from PyQt6.QtWidgets import QMessageBox
    small = ["AAPL", "MSFT", "PLUG"]
    parent, launches = _live_refresh_window(monkeypatch, small, 100)
    with patch.object(QMessageBox, "question",
                      side_effect=AssertionError("prompt should not appear")):
        parent._kick_off_smart_refresh()
    assert len(launches) == 1
    assert launches[0][0] == small
