"""9.7.2: the fixes found by the 2026-12-20 weekly audit (BUG-9.7.1-01 .. -06).

-01 a price file that starts too late is completed from Yahoo;
-02 Nasdaq stopped answering the 2020 Chrome 83 User-Agent the calendar sent;
-03 a Zacks fill that stops getting answers went on silently (and every fill
    opened with 5 blocked requests, named two browsers at once, and kept a
    979 MB page cache in its Firefox profile);
-04 the ticker list missed its weekly refresh by 8 seconds;
-05 finviz "not found" attribute entries were never asked again;
-06 holes hid behind SPY's shorter file.
No test here reaches Yahoo, Nasdaq, Zacks or finviz.
"""
from __future__ import annotations

import os
import time
from datetime import date, datetime, timedelta
from types import SimpleNamespace

import pandas as pd
import pytest

from trade_scanner_fh import config, data_engine, nasdaq_fill
from trade_scanner_fh import finviz_snapshot as FS
from trade_scanner_fh import ohlcv_update as OU
from trade_scanner_fh import refresh as R
from trade_scanner_fh import zacks_browser as zb
from trade_scanner_fh import zacks_scraper as zs
from trade_scanner_fh.data_engine import ScrapeResult
from trade_scanner_fh.skiplists import BlacklistManager

from .test_v801_ohlcv_health import TZ, _frame, store  # noqa: F401  (fixture)


# ======================================================================
# BUG-9.7.1-02 - the Nasdaq calendar names one browser
# ======================================================================

def test_the_calendar_request_sends_no_user_agent_of_its_own(monkeypatch):
    from curl_cffi import requests as cr
    seen = {}

    class Reply:
        status_code = 200

        def json(self):
            return {"data": None}

    def get(url, **kw):
        seen.update(kw, url=url)
        return Reply()
    monkeypatch.setattr(cr, "get", get)
    assert nasdaq_fill.fetch_calendar_day(date(2026, 12, 18)) is None
    assert seen["impersonate"] == config.BROWSER_IMPERSONATE
    headers = {k.lower(): v for k, v in seen["headers"].items()}
    assert "user-agent" not in headers                   # the profile's own one goes
    assert headers["origin"] == "https://www.nasdaq.com"
    assert seen["timeout"] == nasdaq_fill.FETCH_TIMEOUT_SEC


def test_the_old_library_headers_are_not_used(monkeypatch):
    import finance_calendars.finance_calendars as fc
    assert "83.0" in fc.headers["user-agent"]           # what Nasdaq stopped answering
    assert all("83.0" not in str(v) for v in nasdaq_fill._HEADERS.values())


@pytest.mark.parametrize("text, words", [
    ("Timeout: Failed to perform, curl: (28) Operation timed out after 30001 ms",
     "Nasdaq took the requests and sent nothing back"),
    ("ReadTimeout: HTTPSConnectionPool(host='api.nasdaq.com'): Read timed out.",
     "Nasdaq took the requests and sent nothing back"),
    ("HTTP 403", "Nasdaq refused the requests (HTTP 403)"),
    ("", "Nasdaq didn't answer"),
    ("ConnectionError: reset", "Nasdaq didn't answer (ConnectionError: reset)"),
])
def test_the_give_up_says_how_nasdaq_failed(text, words):
    assert nasdaq_fill.describe_failure(text) == words


def test_a_sweep_remembers_why_its_days_failed(monkeypatch):
    from trade_scanner_fh import earnings_cache, earnings_raw
    monkeypatch.setattr(nasdaq_fill.time, "sleep", lambda s: None)
    monkeypatch.setattr(earnings_cache, "_merge_and_save", lambda *a, **k: None)
    monkeypatch.setattr(earnings_raw, "append_nasdaq_rows", lambda *a: None)

    def silent(day, timeout):
        raise TimeoutError("Operation timed out after 30001 milliseconds with 0 bytes received")
    monkeypatch.setattr(nasdaq_fill, "_request_day", silent)
    gave = []
    nasdaq_fill.bulk_fill_nasdaq(["AAA"], set(), delay=0,
                                 on_give_up=lambda a, u: gave.append((a, u)))
    assert gave and "TimeoutError" in nasdaq_fill.last_failure
    assert "sent nothing back" in nasdaq_fill.describe_failure(nasdaq_fill.last_failure)
    # A later sweep starts clean.
    monkeypatch.setattr(nasdaq_fill, "_request_day", lambda d, t: {"data": None})
    nasdaq_fill.bulk_fill_nasdaq(["AAA"], set(), delay=0)
    assert nasdaq_fill.last_failure == ""


def test_the_refresh_warning_says_nasdaq_sent_nothing(tmp_parquets, monkeypatch):
    pd.DataFrame({"symbol": ["AAA"], "etf": False, "adr": False}).to_csv(config.TICKER_CSV, index=False)

    def fill(syms, black, progress_cb=None, stop_flag=None, on_give_up=None):
        nasdaq_fill.last_failure = "Timeout: Operation timed out after 30001 ms"
        progress_cb(5, 129)
        on_give_up(5, 124)
        return 0, 129
    monkeypatch.setattr(nasdaq_fill, "bulk_fill_nasdaq", fill)
    rep = R.run("nasdaq", R.Options(force=True))
    assert "Nasdaq took the requests and sent nothing back" in rep["warnings"][0]
    # A stale reason from an earlier sweep is never reused.
    nasdaq_fill.last_failure = "HTTP 500"
    monkeypatch.setattr(nasdaq_fill, "bulk_fill_nasdaq",
                        lambda syms, black, progress_cb=None, stop_flag=None, on_give_up=None:
                        (on_give_up(5, 124), (0, 129))[1])
    rep = R.run("nasdaq", R.Options(force=True))
    assert "Nasdaq didn't answer" in rep["warnings"][0] and "HTTP 500" not in rep["warnings"][0]


# ======================================================================
# BUG-9.7.1-03 - a Zacks fill that stops getting answers
# ======================================================================

ROW = [{"period_ending": pd.Timestamp("2026-09-30"), "report_date": pd.Timestamp("2026-11-01"),
        "report_time": "Close", "estimated_eps": 2.0, "reported_eps": 2.1, "surprise_eps": 0.1,
        "surprise_eps_pct": 5.0, "estimated_rev": 100.0, "reported_rev": 105.0,
        "surprise_rev": 5.0, "surprise_rev_pct": 5.0}]


class Zacks:
    """zacks.com for a fill, by a script of answers: "ok", "net" (a timeout),
    "block". After the script, `then` (default "ok")."""

    def __init__(self, monkeypatch, script, *, then="ok", fresh_after_renewal=False):
        from trade_scanner_fh import earnings_history as eh
        from trade_scanner_fh import fill_framework
        self.script, self.then = list(script), then
        self.fetched, self.reconnects, self.renewals = [], 0, 0
        zk = self

        class Session:
            last_failure_detail = None

            def __init__(self, **k):
                self.last_failure_kind = None
                self.last_merge_stats = {}

            def __enter__(self):
                if fresh_after_renewal and zk.renewals:
                    zk.script = [x for x in zk.script if x != "block"]
                return self

            def __exit__(self, *a):
                pass

            def refresh_cookies(self):
                return 3

            def reconnect(self):
                zk.reconnects += 1
                return 3

            def fetch(self, sym, years=5):
                what = zk.script.pop(0) if zk.script else zk.then
                zk.fetched.append((sym, what))
                if what == "ok":
                    self.last_failure_kind = None
                    return ROW
                self.last_failure_kind = zs.FAIL_NETWORK if what == "net" else zs.FAIL_BLOCKED
                self.last_failure_detail = "Timeout" if what == "net" else "Imperva interstitial"
                return None

        def renew(**k):
            zk.renewals += 1
            zk.renew_kwargs = k
            if fresh_after_renewal:
                zk.script = [x for x in zk.script if x != "block"]
            return zb.Renewal(True, new=True, cookies=3)
        monkeypatch.setattr(eh, "ZacksSession", Session)
        monkeypatch.setattr(eh.time, "sleep", lambda s: None)
        monkeypatch.setattr(fill_framework.time, "sleep", lambda s: None)
        monkeypatch.setattr(zb, "renew_cookies", renew)
        monkeypatch.setattr(zs, "has_zacks_cookies", lambda: True)


def _fill(symbols, **opts):
    run = R.Run("zacks", R.Options(**opts))
    out = R._source_fill(run, "zacks", list(symbols), set(), mode="targeted")
    return run, out


TWENTY = [f"T{i:02d}" for i in range(20)]


def test_a_silent_zacks_gets_one_new_connection_then_the_fill_stops(tmp_parquets, monkeypatch):
    """2026-12-20: 78 timeouts of 20 s each, and the step said "ok"."""
    zk = Zacks(monkeypatch, [], then="net")
    run, out = _fill(TWENTY)
    assert len(zk.fetched) == 10                         # 5, a new connection, 5 more
    assert zk.reconnects == 1 and zk.renewals == 0       # a timeout is not a block
    assert out["silent"] and out["filled"] == 0 and out["not_asked"] == 20
    assert len(run.warnings) == 1
    assert "stopped answering after 0 ticker(s)" in run.warnings[0]
    assert "20 ticker(s) got no answer" in run.warnings[0]
    assert any("trying a new connection" in x for x in run.lines)


def test_a_new_connection_that_helps_loses_no_ticker(tmp_parquets, monkeypatch):
    zk = Zacks(monkeypatch, ["ok"] * 3 + ["net"] * 5)
    run, out = _fill(TWENTY)
    assert out["filled"] == 20 and out["errors"] == 0 and zk.reconnects == 1
    assert not run.warnings and "silent" not in out
    assert [s for s, _w in zk.fetched].count("T03") == 2  # asked again, then answered
    assert not out.get("failures")                       # nothing left in the report


def test_answers_or_blocks_break_the_no_answer_streak(tmp_parquets, monkeypatch):
    zk = Zacks(monkeypatch, ["net"] * 4 + ["ok"] + ["net"] * 4 + ["ok"] + ["net"] * 4, then="ok")
    run, out = _fill(TWENTY)
    # 10.0.0: the 12 one-off timeouts are asked again at the end of the list.
    assert zk.reconnects == 0 and out["filled"] == 20 and out["errors"] == 0
    assert len(zk.fetched) == 32 and not out.get("failures")
    zk = Zacks(monkeypatch, ["net"] * 4 + ["block"] + ["net"] * 4, then="ok")
    _run, out = _fill(TWENTY)
    assert zk.reconnects == 0 and zk.renewals == 0


def test_silence_after_answers_is_tried_again_each_time(tmp_parquets, monkeypatch):
    zk = Zacks(monkeypatch, ["net"] * 5 + ["ok"] * 2 + ["net"] * 5, then="ok")
    run, out = _fill(TWENTY)
    assert zk.reconnects == 2 and out["filled"] == 20 and not run.warnings


def test_the_handler_gives_up_after_its_tries_whatever_happens():
    said = []
    h = zb.SilentHandler(should_stop=lambda: False, say=said.append)
    count = h.progress()
    for i in range(zb.SilentHandler.MAX_TRIES):
        count(10 * (i + 1), 1000)
        assert h(5, None) == "continue"
    count(5000, 1000)
    assert h(5, None) == "stop" and h.gave_up
    stopped = zb.SilentHandler(should_stop=lambda: True, say=said.append)
    assert stopped(5, None) == "stop" and not stopped.gave_up


def test_a_new_connection_is_a_new_session_with_the_same_cookies(tmp_parquets):
    with zs.ZacksSession(cookies="reese84=r; visid_incap_1=v") as s:
        first = s._session
        assert s.reconnect() == 2
        assert s._session is not first and s._session.cookies.get("reese84") == "r"


@pytest.mark.parametrize("filled, kinds, warns", [
    (16, {"network": 78}, True),                         # 2026-12-20
    (54, {"not_found": 8}, False),                       # a normal night
    (46, {"network": 4}, False),                         # fewer than 5
    (10, {"network": 4}, False),                         # 29%, but fewer than 5
    (54, {"network": 6}, False),                         # 10% of 60
    (47, {"network": 13}, True),                         # 22% of 60
    (47, {"parse_error": 13}, False),                    # not "no answer"
    (40, {"http_5xx": 6, "http_429": 4, "blocked": 3}, True),
])
def test_a_fill_that_answered_for_few_says_so(tmp_parquets, monkeypatch, filled, kinds, warns):
    from trade_scanner_fh import earnings_history as eh
    monkeypatch.setattr(zs, "has_zacks_cookies", lambda: True)
    syms = [f"S{i:03d}" for i in range(filled + sum(kinds.values()))]

    def fill(tickers, black, **k):
        i = filled
        for kind, n in kinds.items():
            for _ in range(n):
                k["failed_cb"](tickers[i], kind, "x")
                i += 1
        return filled, len(tickers) - filled
    monkeypatch.setattr(eh, "targeted_fill_zacks", fill)
    rep = R.run("zacks", R.Options(tickers=tuple(syms)))
    assert bool(rep["warnings"]) is warns, rep["warnings"]
    if warns:
        assert f"answered for only {filled} of {len(syms)} ticker(s)" in rep["warnings"][0]
        assert rep["steps"][-1]["status"] == "warning"


def test_stale_cookies_are_renewed_before_the_first_request(tmp_parquets, monkeypatch):
    """Every fill used to open with 5 blocked requests."""
    zk = Zacks(monkeypatch, ["block"] * 30, fresh_after_renewal=True)
    assert zs.set_zacks_cookies("reese84=old; visid_incap_1=v")
    old = time.time() - config.ZACKS_COOKIES_FRESH_SEC - 60
    os.utime(zs._cookies_path(), (old, old))
    run, out = _fill(TWENTY)
    assert zk.renewals == 1 and zk.renew_kwargs["quiet_only"] is True
    assert all(w == "ok" for _s, w in zk.fetched) and out["filled"] == 20
    assert out["cookies_renewed"] == 1 and not run.warnings
    assert any("min old - getting new ones before the first request" in x for x in run.lines)


def test_fresh_cookies_are_used_as_they_are(tmp_parquets, monkeypatch, caplog):
    import logging
    caplog.set_level(logging.WARNING, logger="scanner")
    called = []
    monkeypatch.setattr(zb, "renew_cookies", lambda **k: called.append(k))
    assert zs.set_zacks_cookies("reese84=r; visid_incap_1=v")
    assert zb.renew_if_stale() is None and not called
    zs.set_zacks_cookies("")
    assert zs.zacks_cookies_age_sec() is None and zb.renew_if_stale() is None and not called
    assert not [r for r in caplog.records if r.levelno >= logging.WARNING]   # no cookies: nothing to do


def test_a_quiet_renewal_never_brings_the_window_up(monkeypatch):
    from .test_v95_zacks_cookies import NEWER, OLD, Browser
    b = Browser(monkeypatch, plan=[(0, OLD), (60, NEWER)], works={NEWER})
    res = b.renew(quiet_only=True)
    assert not res.ok and not res.shown and b.saved == OLD
    assert not [e for e in b.events if isinstance(e, tuple) and e[0] == "shown"]
    assert b.events.count("launched") == 2               # out of sight, reloaded once
    assert not any("bringing up the Firefox window" in x for x in b.lines)


def test_zacks_requests_add_no_headers_to_the_browser_profile():
    """They said Chrome 127 on Windows over a Chrome 131 on macOS handshake."""
    assert zs._DEFAULT_HEADERS == {} and zs._IMPERSONATE_PROFILE == config.BROWSER_IMPERSONATE
    with zs.ZacksSession(cookies="") as s:
        assert "user-agent" not in {k.lower() for k in s._session.headers}


def test_the_profile_keeps_no_page_cache_on_disk(tmp_path, monkeypatch):
    assert 'user_pref("browser.cache.disk.enable", false);' in zs._USER_JS_CONTENT
    cache = tmp_path / "cache2" / "entries"
    cache.mkdir(parents=True)
    for i in range(3):
        (cache / f"e{i}").write_bytes(b"x")
    assert zs.clear_profile_cache(tmp_path) == 3 and not (tmp_path / "cache2").exists()
    assert zs.clear_profile_cache(tmp_path) == 0


def test_firefox_starts_on_an_emptied_cache(tmp_parquets, monkeypatch):
    import subprocess
    monkeypatch.setattr(zs, "_firefox_executable", lambda: tmp_parquets / "firefox.exe")
    order = []
    monkeypatch.setattr(zs, "clear_profile_cache", lambda p: order.append("clear") or 0)
    monkeypatch.setattr(subprocess, "Popen",
                        lambda args, **k: order.append("start") or SimpleNamespace(pid=7))
    assert zs.launch_firefox_for_zacks_cookies() == 7 and order == ["clear", "start"]


def test_the_app_worker_has_the_same_handler(_qapp, monkeypatch):
    from trade_scanner_fh import earnings_history as eh
    from trade_scanner_fh.gui.workers import ZacksFillWorker
    monkeypatch.setattr("trade_scanner_fh.zacks_scraper.has_zacks_cookies", lambda: True)
    checked, seen = [], {}
    monkeypatch.setattr(zb, "renew_if_stale", lambda **k: checked.append(k))

    def fill(tickers, black, **k):
        seen.update(k)
        k["progress_cb"](5, 20)
        s = SimpleNamespace(reconnect=lambda: seen.setdefault("reconnected", True))
        seen["first"] = k["on_silent_callback"](5, s)
        seen["second"] = k["on_silent_callback"](5, s)
        return 0, 10
    monkeypatch.setattr(eh, "targeted_fill_zacks", fill)
    w, said = ZacksFillWorker(["AAA", "BBB"], set(), mode="targeted"), []
    w.log_msg.connect(said.append)
    w.run()
    assert len(checked) == 1 and seen["first"] == "continue" and seen["second"] == "stop"
    assert seen["reconnected"] and any("still no answer" in x for x in said)


# ======================================================================
# BUG-9.7.1-04 - the ticker list counts calendar days
# ======================================================================

def _age(path, when: datetime):
    os.utime(path, (when.timestamp(), when.timestamp()))


def test_the_list_age_is_in_calendar_days(tmp_path):
    p = tmp_path / "universe.csv"
    p.write_text("symbol\nAAA\n")
    today = date(2026, 12, 19)
    from trade_scanner_fh.ticker_universe import universe_age_days
    _age(p, datetime(2026, 12, 12, 23, 59, 16))
    assert universe_age_days(p, today=today) == 7      # 6 days 23:59:52 by the clock
    _age(p, datetime(2026, 12, 19, 0, 0, 1))
    assert universe_age_days(p, today=today) == 0
    assert universe_age_days(tmp_path / "none.csv") is None


def test_a_list_from_last_week_is_refreshed_whatever_the_hour(tmp_parquets, monkeypatch):
    from trade_scanner_fh import ticker_universe as TU
    pd.DataFrame({"symbol": ["AAA"]}).to_csv(config.TICKER_CSV, index=False)
    # Late on the day a week ago: under 7 x 24 hours by the clock.
    week_ago = datetime.combine(date.today() - timedelta(days=7),
                                datetime.max.time().replace(microsecond=0))
    _age(config.TICKER_CSV, week_ago)

    class Refreshing(Exception):
        pass

    def reached(*a, **k):
        raise Refreshing
    monkeypatch.setattr(TU, "_load_previous_universe", reached)
    with pytest.raises(Refreshing):
        TU.refresh_universe()
    _age(config.TICKER_CSV, datetime.now() - timedelta(days=6))
    assert list(TU.refresh_universe()["symbol"]) == ["AAA"]


# ======================================================================
# BUG-9.7.1-05 - finviz "not found" entries are asked again
# ======================================================================

OLD_DAY = date.today() - timedelta(days=config.SKIP_RECHECK_DAYS + 1)


def _skips(entries):
    BlacklistManager(config.FINVIZ_SNAPSHOT_BLACKLIST_FILE).save_entries(entries)


def _entries():
    return BlacklistManager(config.FINVIZ_SNAPSHOT_BLACKLIST_FILE).load_entries()


def test_only_old_not_found_entries_of_listed_trading_tickers_are_asked(tmp_parquets, monkeypatch):
    young = date.today() - timedelta(days=10)
    _skips({"DDC": (OLD_DAY - timedelta(days=3), "not_found"),
            "OLD": (OLD_DAY, "not_found"),
            "DEAD": (OLD_DAY, "not_found"),
            "YOUNG": (young, "not_found"),
            "ETFX": (OLD_DAY, "empty"),
            "MINE": (OLD_DAY, "manual"),
            "GONE": (OLD_DAY, "not_found")})
    monkeypatch.setattr(data_engine, "still_trading",
                        lambda syms, **k: set(syms) - {"DEAD"})
    uni = ["DDC", "OLD", "DEAD", "YOUNG", "ETFX", "MINE"]
    assert FS.not_found_rechecks(uni) == ["DDC", "OLD"]      # oldest first
    assert FS.not_found_rechecks(uni, cap=1) == ["DDC"]
    monkeypatch.setattr(config, "FINVIZ_NOT_FOUND_RECHECK_MAX", 0)
    assert FS.not_found_rechecks(uni) == []


def test_tickers_without_an_exchange_are_left_out():
    df = pd.DataFrame({"symbol": ["DDC", "AAUAF", "SITC", "AAPL"],
                       "exchange": ["A", None, "", "Q"]})
    assert FS.listed_symbols(df) == ["DDC", "AAPL"]
    assert FS.listed_symbols(None) == [] and FS.listed_symbols(pd.DataFrame()) == []


def test_after_the_sweep_found_ones_leave_and_missing_ones_wait_again(tmp_parquets, monkeypatch):
    since = pd.Timestamp.now(tz="UTC")
    _skips({"DDC": (OLD_DAY, "not_found"), "SITC": (OLD_DAY, "not_found"),
            "NEVER": (OLD_DAY, "not_found"), "OTHER": (OLD_DAY, "not_found")})
    monkeypatch.setattr(FS, "load_store", lambda: pd.DataFrame({
        "symbol": ["DDC", "NEVER"],
        "fetched_at": [since + pd.Timedelta(minutes=5), since - pd.Timedelta(days=30)]}))
    served, missing = FS.settle_not_found_rechecks(["DDC", "SITC", "NEVER"], {"SITC"}, since=since)
    assert served == ["DDC"] and missing == ["SITC"]
    got = _entries()
    assert "DDC" not in got and got["SITC"] == (date.today(), "not_found")
    assert got["NEVER"] == (OLD_DAY, "not_found") and got["OTHER"] == (OLD_DAY, "not_found")


def test_the_weekly_refresh_asks_them_again(tmp_parquets, monkeypatch):
    from trade_scanner_fh import finviz_snapshot_fill as FF
    from trade_scanner_fh import sector_industry as SI
    pd.DataFrame({"symbol": ["AAA", "DDC", "SITC"], "exchange": ["Q", "A", "N"],
                  "etf": False, "adr": False}).to_csv(config.TICKER_CSV, index=False)
    _skips({"DDC": (OLD_DAY, "not_found"), "SITC": (OLD_DAY, "not_found")})
    monkeypatch.setattr(data_engine, "still_trading", lambda syms, **k: set(syms))
    monkeypatch.setattr(FS, "stale_symbols", lambda u, skip=None: [s for s in ["AAA"] if s not in skip])
    monkeypatch.setattr(SI, "missing_symbols", lambda u, skip=None: [])
    seen = {}

    def sweep(syms, skip=None, on_not_found=None, progress=None, should_stop=None, **k):
        seen.update(syms=list(syms), skip=set(skip))
        on_not_found("SITC")
        return {"requested": len(syms), "ok": 2, "not_found": 1}
    monkeypatch.setattr(FF, "run_sweep", sweep)
    monkeypatch.setattr(FS, "load_store", lambda: pd.DataFrame({
        "symbol": ["AAA", "DDC"], "fetched_at": [pd.Timestamp.now(tz="UTC") + pd.Timedelta(seconds=5)] * 2}))
    rep = R.run("attributes", R.Options(force=True))
    assert seen["syms"] == ["AAA", "DDC", "SITC"] and not {"DDC", "SITC"} & seen["skip"]
    st = rep["steps"][-1]
    assert st["counts"]["rechecked"] == 2 and st["counts"]["back_on_finviz"] == 1
    got = _entries()
    assert "DDC" not in got and got["SITC"] == (date.today(), "not_found")


def test_a_gap_fill_asks_nobody_again(tmp_parquets, monkeypatch):
    from trade_scanner_fh import finviz_snapshot_fill as FF
    pd.DataFrame({"symbol": ["DDC"], "exchange": ["A"], "etf": False,
                  "adr": False}).to_csv(config.TICKER_CSV, index=False)
    _skips({"DDC": (OLD_DAY, "not_found")})
    monkeypatch.setattr(data_engine, "still_trading", lambda syms, **k: set(syms))
    asked = []
    monkeypatch.setattr(FF, "run_sweep", lambda syms, **k: asked.extend(syms) or {})
    R.run("attributes", R.Options(mode="gap"))
    assert "DDC" not in asked


def test_the_app_asks_them_again_too(monkeypatch):
    from unittest.mock import MagicMock
    from trade_scanner_fh.gui import main_window as mw
    win = mw.MainWindow.__new__(mw.MainWindow)
    win.status, win.log_panel = MagicMock(), MagicMock()
    win._universe_df = pd.DataFrame({"symbol": ["A", "DDC"], "exchange": ["Q", "A"]})
    win._finviz_snapshot_blacklist = {"DDC", "SITC", "X"}
    win._stamp_finviz_sweep_done = lambda: None
    win._save_finviz_snapshot_blacklist = lambda: None
    win._blacklist = win._finviz_blacklist = set()
    from trade_scanner_fh.finviz_snapshot_fill import Due
    started = {}

    class Worker:
        def __init__(self, symbols, skip=None, **k):
            started.update(symbols=list(symbols), skip=set(skip))
            self.progress = self.finished_sweep = self.not_found = self.covered = MagicMock()

        def start(self):
            pass
    monkeypatch.setattr(mw, "FinvizSnapshotSweepWorker", Worker)
    monkeypatch.setattr(FS, "not_found_rechecks", lambda universe, **k: ["DDC", "SITC"])
    win._start_finviz_sweep(Due(["A"], set()), {"DDC", "SITC", "X"})
    assert started["symbols"] == ["A", "DDC", "SITC"] and started["skip"] == {"X"}
    win._on_fv_sweep_not_found("SITC")
    settled = {}

    def settle(asked, missing, *, since):
        settled.update(asked=set(asked), missing=set(missing))
        return ["DDC"], ["SITC"]
    monkeypatch.setattr(FS, "settle_not_found_rechecks", settle)
    win._on_fv_sweep_done({})
    assert settled == {"asked": {"DDC", "SITC"}, "missing": {"SITC"}}
    assert win._finviz_snapshot_blacklist == {"SITC", "X"} and win._fv_rechecks is None
    # A gap fill asks nobody again.
    win._start_finviz_sweep(Due(["A"], set()), {"DDC", "X"}, kind="gap")
    assert started["symbols"] == ["A"] and win._fv_rechecks is None


def test_still_trading_means_a_price_in_the_last_sessions():
    sess = pd.DatetimeIndex(pd.bdate_range("2026-12-01", "2026-12-18"))
    spans = {"NOW": (sess[0], sess[-1], 14), "WEEK": (sess[0], sess[-5], 10),
             "OLD": (sess[0], sess[-6], 9), "NONE": None}
    got = data_engine.still_trading(list(spans), sessions=sess, spans=spans)
    assert got == {"NOW", "WEEK"}
    assert data_engine.still_trading(["NOW"], sessions=pd.DatetimeIndex([]), spans=spans) == set()


# ======================================================================
# BUG-9.7.1-06 - holes hidden behind SPY's shorter file
# ======================================================================

SPY_DAYS = list(pd.bdate_range("2022-01-03", "2022-03-31"))


def _write(tmp_path, sym, days):
    _frame(days)[data_engine._STORED_COLUMNS].to_parquet(tmp_path / f"{sym}.parquet")


def test_a_file_older_than_the_reference_shows_its_holes(store, tmp_path):
    """CBSH: from 2021, one day missing in SPY's window - the old count saw none."""
    sess = pd.DatetimeIndex(SPY_DAYS)
    early = list(pd.bdate_range("2021-11-01", "2021-12-31"))
    _write(tmp_path, "OLDER", early + [d for d in SPY_DAYS if d != SPY_DAYS[10]])
    _write(tmp_path, "CLEAN", early + SPY_DAYS)
    _write(tmp_path, "INSIDE", [d for d in SPY_DAYS[5:] if d not in (SPY_DAYS[20], SPY_DAYS[21])])
    _write(tmp_path, "BEFORE", early)
    spans = data_engine.cached_spans(["OLDER", "CLEAN", "INSIDE", "BEFORE"])
    lo, hi, rows = spans["OLDER"]
    assert int(sess.searchsorted(hi, "right") - sess.searchsorted(lo, "left")) - rows < 0  # the old blind spot
    gaps = data_engine.find_interior_gaps(["OLDER", "CLEAN", "INSIDE", "BEFORE"], sessions=sess, spans=spans)
    assert gaps == {"OLDER": 1, "INSIDE": 2}
    assert data_engine.find_interior_gaps(["OLDER"], sessions=sess) == {"OLDER": 1}  # footers read
    # The update reuses spans read before it wrote tonight's bar: that bar
    # must not offset the missing day.
    _write(tmp_path, "OLDER", early + [d for d in SPY_DAYS if d != SPY_DAYS[10]] + [SPY_DAYS[-1] + pd.Timedelta(days=3)])
    assert data_engine.find_interior_gaps(["OLDER"], sessions=sess, spans=spans) == {"OLDER": 1}


# ======================================================================
# BUG-9.7.1-01 - a history that starts too late is completed
# ======================================================================

REF = list(pd.bdate_range("2025-01-02", "2026-12-18"))


def _spy_and(tmp_path, **files):
    _write(tmp_path, "SPY", REF)
    for sym, days in files.items():
        _write(tmp_path, sym, days)


def test_late_starters_are_trading_tickers_that_begin_well_after_the_reference(store, tmp_path):
    _spy_and(tmp_path, SHORT=REF[-20:], EARLY=REF[10:], DEAD=REF[-40:-10], FULL=REF)
    late = data_engine.find_late_starts(["SHORT", "EARLY", "DEAD", "FULL"])
    assert late == {"SHORT": REF[-20]}


def test_the_ipo_date_only_explains_a_start_right_after_it(monkeypatch):
    late = {"NEW": pd.Timestamp("2026-11-20"), "SONN": pd.Timestamp("2026-11-20"),
            "NONE": pd.Timestamp("2026-11-20")}
    monkeypatch.setattr(FS, "load_store", lambda: pd.DataFrame({
        "symbol": ["NEW", "SONN", "NONE"],
        "ipo_date": [pd.Timestamp("2026-11-19"), pd.Timestamp("2025-01-01"), pd.NaT]}))
    assert data_engine.ipo_explained(late) == {"NEW"}


def test_the_checks_go_liquid_and_unexplained_first_and_rest_90_days(tmp_parquets):
    late = {"ILLIQ": pd.Timestamp("2026-12-01"), "LIQ_EXPL": pd.Timestamp("2026-10-01"),
            "LIQ_SHORT": pd.Timestamp("2026-12-10"), "LIQ_LONG": pd.Timestamp("2026-06-01"),
            "ASKED": pd.Timestamp("2026-12-01")}
    data_engine.record_gap_attempts(["ASKED"], path=data_engine._head_checks_path(),
                                    today=date.today() - timedelta(days=10))
    liq = {"ILLIQ": 10.0, "LIQ_EXPL": 5e6, "LIQ_SHORT": 5e6, "LIQ_LONG": 5e6, "ASKED": 5e6}
    got = data_engine.select_head_checks(late, liquidity=liq.get, explained={"LIQ_EXPL"})
    assert got == ["LIQ_SHORT", "LIQ_LONG", "LIQ_EXPL", "ILLIQ"]
    assert data_engine.select_head_checks(late, liquidity=liq.get, limit=2) == ["LIQ_SHORT", "LIQ_EXPL"]
    data_engine.record_gap_attempts(["ASKED"], path=data_engine._head_checks_path(),
                                    today=date.today() - timedelta(days=config.OHLCV_HEAD_RECHECK_DAYS + 1))
    assert "ASKED" in data_engine.select_head_checks(late, liquidity=liq.get)
    assert not data_engine._gap_attempts_path().exists()      # a ledger of its own


def test_only_days_before_the_first_one_count(monkeypatch):
    """Yahoo can send the end day (and later ones) too."""
    before = pd.Timestamp("2026-12-01")
    days = list(pd.bdate_range("2026-11-24", "2026-12-04"))
    monkeypatch.setattr(data_engine, "_download_raw", lambda s, start, end: _frame(days))
    assert data_engine.head_days_available("T", before=before, since=pd.Timestamp("2026-01-02")) == 5


def test_a_rebuild_is_kept_only_when_no_priced_day_went_missing():
    days = list(pd.bdate_range("2026-11-02", "2026-12-18"))
    old = _frame(days)
    more = _frame(list(pd.bdate_range("2026-06-01", "2026-10-30")) + days)
    accept = data_engine.keeps_every_day(5)
    assert accept(old, more) is None
    assert "lacks 1 of the cached days" in accept(old, more.drop(more.index[-3]))
    three_more = _frame(list(pd.bdate_range("2026-10-28", "2026-10-30")) + days)
    assert "not longer" in accept(old, three_more)


def test_a_refused_rebuild_puts_the_old_file_back(store, tmp_path, monkeypatch, caplog):
    import logging
    caplog.set_level(logging.INFO, logger="scanner")
    days = list(pd.bdate_range("2026-11-02", "2026-12-18"))
    store(dates=days)
    before = (tmp_path / "T.parquet").read_bytes()
    monkeypatch.setattr(data_engine, "_download_raw",
                        lambda s, start, end: _frame([d for d in days if d != days[5]]))
    res = data_engine.rebuild_ticker("T", accept=data_engine.keeps_every_day(5))
    assert res.status == "no_data" and "the cached file was kept" in res.error_msg
    assert (tmp_path / "T.parquet").read_bytes() == before
    assert not list(tmp_path.glob("*.rebuild_bak")) and "Rebuild of T:" in caplog.text


def _late_update(tmp_path, monkeypatch, yahoo):
    monkeypatch.setattr(config, "DATA_DIR", tmp_path)
    monkeypatch.setattr(config, "OHLCV_HEAD_CHECK_ENABLED", True)
    monkeypatch.setattr(data_engine, "_download_raw", yahoo)
    monkeypatch.setattr(OU, "median_dollar_volume", lambda s, bars=None: 5e6)
    monkeypatch.setattr(OU, "ipo_explained", lambda late: set())
    lines = []
    upd = OU.OhlcvUpdate(["SPY", "SONN", "IPO"], on_log=lines.append)
    upd._through = date(2026, 12, 18)
    return upd, lines


def test_the_update_completes_a_renamed_tickers_history(store, tmp_path, monkeypatch):
    """SONN, 2026-12-19: 13 days stored, Yahoo had years. GAPPY: Yahoo has
    its years but lacks one stored day - not kept. IPO: nothing before."""
    _spy_and(tmp_path, SONN=REF[-13:], IPO=REF[-13:], GAPPY=REF[-13:])
    asked = []

    def yahoo(symbol, start, end):
        asked.append((symbol, start, end))
        days = {"SONN": REF, "IPO": REF[-13:], "GAPPY": [d for d in REF if d != REF[-5]]}[symbol]
        return _frame([d for d in days if pd.Timestamp(start) <= d < pd.Timestamp(end)])
    upd, lines = _late_update(tmp_path, monkeypatch, yahoo)
    upd.symbols = ["SPY", "SONN", "IPO", "GAPPY"]
    assert upd._complete_late_starts() == 1
    got = pd.read_parquet(tmp_path / "SONN.parquet")
    assert len(got) == len(REF) and len(pd.read_parquet(tmp_path / "IPO.parquet")) == 13
    assert len(pd.read_parquet(tmp_path / "GAPPY.parquet")) == 13
    assert ("IPO", REF[0].date().isoformat(), REF[-13].date().isoformat()) in asked
    assert [a for a in asked if a[0] == "IPO"] == [("IPO", REF[0].date().isoformat(),
                                                    REF[-13].date().isoformat())]  # no rebuild
    assert any("3 asked, 1 completed (SONN)" in x for x in lines)
    # Both are rested for 90 days: a second update asks nobody.
    asked.clear()
    assert upd._complete_late_starts() == 0 and not asked


def test_yahoo_failing_in_a_row_ends_the_check_without_recording(store, tmp_path, monkeypatch):
    syms = {f"N{i}": REF[-13:] for i in range(8)}
    _spy_and(tmp_path, **syms)

    calls = []

    def down(symbol, start, end):
        calls.append(symbol)
        raise RuntimeError("Too Many Requests")
    upd, _lines = _late_update(tmp_path, monkeypatch, down)
    upd.symbols = ["SPY"] + list(syms)
    assert upd._complete_late_starts() == 0 and len(calls) == OU.OhlcvUpdater.HEAD_FAILS_IN_A_ROW
    assert data_engine.load_gap_attempts(data_engine._head_checks_path()) == {}


def test_the_check_is_part_of_every_update_end(monkeypatch):
    import inspect
    src = inspect.getsource(OU.OhlcvUpdater._finish)
    assert src.index("_repair_interior_gaps") < src.index("_complete_late_starts")
    assert config.OHLCV_HEAD_MAX_CHECKS_PER_RUN == 200 and config.OHLCV_HEAD_MIN_DAYS == 5
