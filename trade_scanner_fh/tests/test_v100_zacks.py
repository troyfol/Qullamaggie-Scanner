"""10.0.0: what zacks.com really answers (BUG-9.7.2-01 .. -03, -05).

Measured on 2026-12-23: a symbol Zacks doesn't know is sent on to its search
page, and that page is behind the bot check; the scraper followed and called it
a block. No test here reaches zacks.com or starts Firefox.
"""
from __future__ import annotations

import json
from datetime import date, timedelta
from types import SimpleNamespace

import pandas as pd
import pytest

from trade_scanner_fh import asks, config
from trade_scanner_fh import earnings_history as eh
from trade_scanner_fh import fill_framework, net
from trade_scanner_fh import refresh as R
from trade_scanner_fh import zacks_browser as zb
from trade_scanner_fh import zacks_scraper as zs
from trade_scanner_fh.skiplists import BlacklistManager

from .test_v972_fixes import Zacks, _fill
from .test_v94_refresh_engine import FakeUpdate, _steps, world  # noqa: F401  (fixture)

TODAY = pd.Timestamp.today().normalize()
CHALLENGE = ('<html>\n<head>\n<META NAME="robots" CONTENT="noindex,nofollow">\n<script src='
             '"/_Incapsula_Resource?SWJIYLWA=5074a744,719d34d3">\n</script>\n<body>\n</body></html>\n')
PARDON = "<html><head><title>Pardon Our Interruption</title></head></html>" + "x" * 900
HEAVY = "<!-- _Incapsula_Resource -->" + " " * 30_000        # every real page carries the script


def _page(report="2026-12-10"):
    d = pd.Timestamp(report)
    day = f"{d.month}/{d.day}/{d:%y}"
    return HEAVY + "<script>document.obj_data = " + json.dumps({
        zs._EPS_KEY: [[day, "9/2026", "$1.00", "$1.10", "+0.10", "+10.00%", "Close"]],
        zs._REV_KEY: [[day, "9/2026", "$100.00", "$105.00", "+5.00", "+5.00%", "Close"]]}) + ";</script>"


EMPTY = HEAVY + "<script>document.obj_data = " + json.dumps({zs._EPS_KEY: [], zs._REV_KEY: []}) + ";</script>"


class Reply:
    def __init__(self, text="", status=200, to=None):
        self.text, self.status_code = text, status
        self.headers = {"Location": to} if to else {}


class Site:
    """zacks.com below the scraper: `answers[ticker]` is a Reply or a function
    of the request's number; every other ticker is a company with a quarter."""

    def __init__(self, monkeypatch, answers=None):
        self.answers, self.urls, self.renewals = dict(answers or {}), [], 0
        site = self

        class Session:
            def __init__(self, **k):
                self.headers, self.cookies = {}, SimpleNamespace(set=lambda *a, **k: None,
                                                                 clear=lambda: None)

            def close(self):
                pass

            def get(self, url, timeout=None, allow_redirects=True):
                site.urls.append(url)
                assert allow_redirects is False, "redirects are the scraper's to judge"
                if "/search.php" in url:
                    return Reply(PARDON)
                sym = url.split("/research/")[1].split("/")[0]
                what = site.answers.get(sym, Reply(_page()))
                return what(len(site.urls)) if callable(what) else what

        def renew(**k):
            site.renewals += 1
            return zb.Renewal(True, new=True, cookies=3)
        monkeypatch.setattr(zs.requests, "Session", Session)
        monkeypatch.setattr(zs, "get_zacks_cookies", lambda: "")
        monkeypatch.setattr(zs, "has_zacks_cookies", lambda: True)
        monkeypatch.setattr(zb, "renew_if_stale", lambda **k: None)
        monkeypatch.setattr(zb, "renew_cookies", renew)
        monkeypatch.setattr(fill_framework.time, "sleep", lambda s: None)
        monkeypatch.setattr(net, "online", lambda *a, **k: True)

    def asked(self):
        return [u.split("/research/")[1].split("/")[0] for u in self.urls if "/research/" in u]


def unknown(sym):
    return Reply(status=302, to=f"/search.php?t={sym}")


def _ask(monkeypatch, reply, sym="XYZ"):
    site = Site(monkeypatch, {sym: reply})
    with zs.ZacksSession() as s:
        rows = s.fetch(sym)
        return site, rows, s.last_failure_kind, s.last_failure_detail


# ── reading one answer ─────────────────────────────────────────────────

def test_an_unknown_symbol_is_not_a_block(monkeypatch):
    site, rows, kind, detail = _ask(monkeypatch, unknown("XYZ"))
    assert rows is None and (kind, detail) == (zs.FAIL_NOT_FOUND, zs.UNKNOWN_SYMBOL)
    assert len(site.urls) == 1, "the search page itself is never asked for"


@pytest.mark.parametrize("reply, kind", [
    (Reply(CHALLENGE), zs.FAIL_BLOCKED),                   # 219 characters, 2026-12-23
    (Reply(PARDON), zs.FAIL_BLOCKED),
    (Reply(CHALLENGE, status=403), zs.FAIL_BLOCKED),
    (Reply("<html>Forbidden</html>", status=403), zs.FAIL_HTTP_4XX),
    (Reply(EMPTY), zs.FAIL_NOT_FOUND),
    (Reply(""), zs.FAIL_NETWORK),                          # nothing at all: no answer
    (Reply("<html>a page of some kind</html>"), zs.FAIL_PARSE_ERROR),
    (Reply(HEAVY), zs.FAIL_PARSE_ERROR),                   # a real page's size, no data on it
    (Reply(status=302, to="https://evil.example/x"), zs.FAIL_HTTP_ERROR),
    (Reply(status=302, to="http://www.zacks.com/x"), zs.FAIL_HTTP_ERROR),
    (Reply(status=302, to="https://zacks.com.evil.example/search.php"), zs.FAIL_HTTP_ERROR),
    (Reply(status=302), zs.FAIL_HTTP_ERROR),               # round in circles
])
def test_every_answer_has_its_own_name(monkeypatch, reply, kind):
    _site, rows, got, _detail = _ask(monkeypatch, reply)
    assert rows is None and got == kind


def test_a_redirect_within_zacks_is_followed(monkeypatch):
    site = Site(monkeypatch, {"BRK.B": Reply(status=301, to="/stock/research/BRKB/earnings-calendar")})
    with zs.ZacksSession() as s:
        assert len(s.fetch("BRK.B")) == 1
    assert site.asked() == ["BRK.B", "BRKB"]


# ── a night's list ─────────────────────────────────────────────────────

def test_unknown_symbols_in_a_row_do_not_end_the_run(tmp_parquets, monkeypatch):
    """2026-12-21 and -22: five preferreds and foreign shares in a row, and
    Zacks was stopped with 60 tickers left."""
    names = [f"U{i}" for i in range(12)] + [f"C{i}" for i in range(8)]
    site = Site(monkeypatch, {n: unknown(n) for n in names if n[0] == "U"})
    run, out = _fill(names)
    assert out["filled"] == 8 and site.renewals == 0 and not run.warnings
    assert site.asked() == names, "each asked once, none of them again"
    assert run.skip("zacks") == {n for n in names if n[0] == "U"}


def test_refused_tickers_are_left_when_a_company_is_answered(tmp_parquets, monkeypatch):
    names = [f"B{i}" for i in range(5)] + [f"C{i}" for i in range(4)]
    site = Site(monkeypatch, {n: Reply(CHALLENGE) for n in names if n[0] == "B"})
    run, out = _fill(names)
    assert out["filled"] == 4 and site.renewals == 0
    assert site.asked() == names[:5] + ["AAPL"] + names[5:]
    assert any("5 ticker(s) in a row were refused while AAPL was answered" in x for x in run.lines)
    assert run.skip("zacks") == set() and set(asks.owed("zacks")) == set(names[:5])


def test_a_real_block_still_gets_new_cookies(tmp_parquets, monkeypatch):
    blocked = {"on": True}

    def reply(_n):
        return Reply(CHALLENGE) if blocked["on"] else Reply(_page())
    names = [f"C{i}" for i in range(8)]
    site = Site(monkeypatch, {n: reply for n in names + ["AAPL"]})

    def renew(**k):
        site.renewals += 1
        blocked["on"] = False
        return zb.Renewal(True, new=True, cookies=3)
    monkeypatch.setattr(zb, "renew_cookies", renew)
    run, out = _fill(names)
    assert out["filled"] == 8 and site.renewals == 1 and out["cookies_renewed"] == 1
    assert not run.warnings and asks.owed("zacks") == []


@pytest.mark.parametrize("answer, blocked", [
    ("ok", False), ("block", True), ("net", True), (None, True)])
def test_the_question_that_tells_a_block_apart(monkeypatch, answer, blocked):
    if answer is None:
        assert zb.really_blocked(None) is True
        return
    zk = Zacks(monkeypatch, [answer])
    with eh.ZacksSession() as s:
        assert zb.really_blocked(s) is blocked
    assert zk.fetched == [("AAPL", answer)]


# ── the browser ────────────────────────────────────────────────────────

def test_the_browser_loads_zacks_content_only(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "DATA_DIR", tmp_path)
    js = (zs.ensure_zacks_profile_dir() / "user.js").read_text(encoding="utf-8")
    assert 'user_pref("network.proxy.type", 2);' in js
    line = next(x for x in js.splitlines() if "autoconfig_url" in x)
    assert line.count('"') == 4, "a quote inside the rule would end the preference early"
    assert "h=='zacks.com'||dnsDomainIs(h,'.zacks.com')" in line
    assert "dnsDomainIs(h,'.hcaptcha.com')" in line, "its user must be able to answer a captcha"
    assert "'PROXY 127.0.0.1:9'" in line and "doubleclick" not in line
    for name in ("failover_direct", "allow_bypass"):
        assert f'user_pref("network.proxy.{name}", false);' in js


# ── what Zacks owes, and when it is asked again ────────────────────────

def _history(rows):
    df = pd.DataFrame([{**dict.fromkeys(eh.COLUMNS), "ticker": t, "source": s,
                        "period_ending": pd.Timestamp(r) - pd.Timedelta(days=30),
                        "report_date": pd.Timestamp(r), "reported_eps": 1.0,
                        "updated_at": pd.Timestamp(r)} for t, s, r in rows])
    config.EARNINGS_HISTORY_PARQUET.parent.mkdir(parents=True, exist_ok=True)
    df.to_parquet(config.EARNINGS_HISTORY_PARQUET)


RECENT = TODAY - pd.Timedelta(days=20)


def test_a_company_that_reports_is_never_skip_listed(tmp_parquets):
    _history([("NKE", "finviz", RECENT), ("OLD", "finviz", TODAY - pd.Timedelta(days=201))])
    day = date.today()
    for _ in range(8):
        assert asks.empty_answer("zacks", "NKE", today=day) is False
        assert "NKE" in asks.waiting("zacks", today=day)
        day += timedelta(days=14)
    assert asks.settle("zacks", ["OLD", "FUND"]) == {"OLD", "FUND"}


def test_what_a_run_did_not_reach_is_asked_first_next_time(tmp_parquets, monkeypatch):
    names = [f"C{i}" for i in range(12)]
    Zacks(monkeypatch, ["ok"] * 2, then="net")            # it stops answering
    _run, out = _fill(names)
    assert out["silent"] and asks.owed("zacks") == sorted(names[2:])
    _history([("KNOWN", "zacks", RECENT)])
    got = asks.ask_list("zacks", ["NEW", "KNOWN", "SKIPPED"], skip={"SKIPPED", "C2"},
                        universe=names + ["NEW", "KNOWN", "SKIPPED"])
    assert got == ["KNOWN"] + sorted(names[3:]) + ["NEW"], "companies it has first, no skipped one"
    Zacks(monkeypatch, [])
    _fill(names[2:])
    assert asks.owed("zacks") == []


def test_what_is_owed_runs_out(tmp_parquets):
    then = date.today() - timedelta(days=config.OWED_KEEP_DAYS + 1)
    asks.after_fill("zacks", answered_for=[], owing=["A", "B"], today=then)
    asks.after_fill("zacks", answered_for=[], owing=["B", "C"])   # B keeps its first date
    assert asks.owed("zacks") == ["C"]
    asks.after_fill("finviz", answered_for=["C"])
    assert asks.owed("zacks") == ["C"], "each source has its own list"


@pytest.mark.parametrize("text", ["", "[]", "{", '{"zacks": {"A": 5, "B": "x"}}'])
def test_a_damaged_list_starts_over(tmp_parquets, text):
    asks.owed_path().write_text(text, encoding="utf-8")
    assert asks.owed("zacks") == []


def test_a_stopped_or_bulk_run_owes_nothing(tmp_parquets, monkeypatch):
    names = [f"C{i}" for i in range(10)]
    stop = [False]
    Zacks(monkeypatch, [])
    eh.targeted_fill_zacks(names, set(), stop_flag=stop, delay_sec=0,
                           progress_cb=lambda d, t: stop.__setitem__(0, d >= 3))
    assert asks.owed("zacks") == [], "the user ended it"
    Zacks(monkeypatch, ["block"] * 30, then="block")
    eh.bulk_fill_zacks(names, set(), delay_sec=0, on_block_callback=lambda *a: "stop")
    assert asks.owed("zacks") == [], "a bulk run keeps its own place"


def test_the_wait_and_the_ones_whose_wait_is_over(tmp_parquets):
    _history([("NKE", "finviz", RECENT), ("GIS", "finviz", RECENT)])
    asks.empty_answer("zacks", "NKE")
    asks.empty_answer("zacks", "GIS", today=date.today() - timedelta(days=1))
    assert asks.ask_list("zacks", ["NKE", "AAA"], universe=["NKE", "GIS", "AAA"]) == ["AAA", "GIS"]


def test_doubtful_entries_of_the_skip_list(tmp_parquets, monkeypatch):
    from trade_scanner_fh import data_engine
    names = ["LIQ", "ILL", "MINE", "NEWER", "FUND", "GONE"]
    _history([(t, "finviz", RECENT) for t in names if t != "FUND"])
    old, new = date.today() - timedelta(days=40), date.today() - timedelta(days=5)
    path = config.DATA_DIR / "zacks_blacklist.txt"
    BlacklistManager(path, label="x").save_entries({
        t: (new if t == "NEWER" else old, "manual" if t == "MINE" else "unknown") for t in names})
    monkeypatch.setattr(data_engine, "still_trading", lambda syms, **k: set(syms) - {"GONE"})
    monkeypatch.setattr(data_engine, "median_dollar_volume",
                        lambda s, bars=None: {"LIQ": 9e6, "ILL": 1.0}.get(s))
    assert set(asks.doubtful("zacks", path, "x", universe=names, cap=9)) == {"LIQ", "ILL"}
    assert asks.doubtful("zacks", path, "x", universe=names, cap=1) == ["LIQ"]
    assert asks.doubtful("zacks", path, "x", universe=["ILL"], cap=9) == ["ILL"]


# ── the refresh ────────────────────────────────────────────────────────

@pytest.fixture
def night(world, monkeypatch):  # noqa: F811
    """The refresh with a real Zacks fill over `Site`, Finviz faked."""
    world["order"] = []
    from trade_scanner_fh import finviz_fill
    uni = pd.DataFrame({"symbol": ["AAA", "BBB", "CCC", "DDD", "EEE", "ETF1"],
                        "etf": [False] * 5 + [True], "adr": False})
    uni.to_csv(config.TICKER_CSV, index=False)
    from trade_scanner_fh import ticker_universe
    monkeypatch.setattr(ticker_universe, "refresh_universe", lambda **k: uni)
    monkeypatch.setattr(finviz_fill, "gap_fill_finviz",
                        lambda syms, black, **k: (world["order"].append(("finviz", list(syms))),
                                                  (len(syms), 0))[1])
    # The names `world` faked: the real ones.
    monkeypatch.setattr(eh, "targeted_fill_zacks", REAL_TARGETED)
    monkeypatch.setattr(asks, "doubtful", lambda *a, **k: world.get("doubts", []))
    return world


REAL_TARGETED = eh.targeted_fill_zacks


def test_zacks_follows_finviz_and_hears_about_its_own_list(night, monkeypatch):
    site = Site(monkeypatch, {"AAA": unknown("AAA"), "EEE": Reply(EMPTY)})
    asks.after_fill("zacks", answered_for=[], owing=["CCC"])
    _history([("EEE", "finviz", RECENT)])
    BlacklistManager(config.DATA_DIR / "zacks_blacklist.txt", label="x").save_entries(
        {"DDD": (date(2026, 9, 1), "unknown"), "EEE": (date(2026, 9, 1), "unknown")})
    night["doubts"] = ["DDD", "EEE"]
    rep = R.run("daily", R.Options(sweeps=False))
    assert night["order"] == [("finviz", ["AAA", "BBB"])]
    assert site.asked() == ["CCC", "AAA", "BBB", "DDD", "EEE"]
    zk = BlacklistManager(config.DATA_DIR / "zacks_blacklist.txt", label="x").load_entries()
    assert set(zk) == {"AAA", "EEE"}, "DDD had data and left the list"
    assert zk["EEE"] == (date.today(), "unknown"), "asked again, so it waits another round"
    st = next(s for s in rep["steps"] if s["name"] == "earnings")
    assert st["status"] == "ok" and st["counts"]["sources"]["zacks"]["filled"] == 3
    assert asks.owed("zacks") == [] and not rep["warnings"]


def test_empty_tables_at_many_companies_are_reported(night, monkeypatch):
    names = [f"E{i:02d}" for i in range(16)]
    Site(monkeypatch, {n: Reply(EMPTY) for n in names})
    _history([(n, "finviz", RECENT) for n in names])
    run, out = _fill(names + ["C1", "C2"])
    assert out["filled"] == 2 and "Zacks had empty tables for 16 companies" in run.warnings[0]
    assert run.skip("zacks") == set() and asks.asked_before("zacks") == set(names)
    run, _out = _fill([f"C{i}" for i in range(60)] + names)
    assert not run.warnings, "a fifth of the list is an ordinary night"


@pytest.fixture
def clock(monkeypatch):
    c = SimpleNamespace(t=1000.0, waits=[])
    monkeypatch.setattr(R, "time", SimpleNamespace(monotonic=lambda: c.t))
    made = R.Run.__init__

    def init(self, *a, **k):
        made(self, *a, **k)
        real = self.stop_event

        def wait(timeout=None):
            c.waits.append(timeout)
            c.t += timeout
            return real.is_set()
        self.stop_event = SimpleNamespace(set=real.set, is_set=real.is_set, wait=wait)
    monkeypatch.setattr(R.Run, "__init__", init)
    return c


def test_a_blocked_zacks_is_asked_once_more_at_the_end(night, clock, monkeypatch):
    def reply(_n):
        return Reply(CHALLENGE) if clock.t < 1500 else Reply(_page())
    site = Site(monkeypatch, {n: reply for n in ("AAA", "BBB", "AAPL")})
    rep = R.run("daily")
    names = [n for n, _ in _steps(rep)]
    assert names[-2:] == ["attributes", "zacks-again"], "after the sweep, not in its way"
    assert clock.waits == [config.ZACKS_SECOND_TRY_AFTER_SEC]
    step = rep["steps"][-1]
    assert step["status"] == "ok" and step["summary"] == "2 asked again, 2 filled, 2 with a new quarter"
    assert rep["warnings"] == [] and dict(_steps(rep))["earnings"] == "ok"
    assert site.renewals == 1 and asks.owed("zacks") == []
    assert "Zacks again done" in R.toast_text(rep)


def test_still_blocked_waits_for_the_next_night(night, clock, monkeypatch):
    Site(monkeypatch, {n: Reply(CHALLENGE) for n in ("AAA", "BBB", "AAPL")})
    rep = R.run("daily", R.Options(sweeps=False))
    d = dict(_steps(rep))
    assert d["earnings"] == "warning" and d["zacks-again"] == "warning"
    assert asks.owed("zacks") == ["AAA", "BBB"] and "new cookies did not help" in rep["warnings"][0]


def test_an_ordinary_night_has_no_second_try(night, monkeypatch):
    Site(monkeypatch)
    assert "zacks-again" not in dict(_steps(R.run("daily")))


def test_one_empty_answer_of_finviz_is_not_the_skip_list(world, monkeypatch):  # noqa: F811
    _history([("BBB", "zacks", RECENT)])                 # `world`'s finviz has nothing for BBB
    R.run("daily", R.Options(sweeps=False))
    assert not BlacklistManager(config.FINVIZ_BLACKLIST_FILE).load_entries()
    assert asks.asked_before("finviz") == {"BBB"}


# ── the prices' place in it ────────────────────────────────────────────

@pytest.mark.parametrize("ready, first", [(True, "ohlcv"), (None, "ohlcv"), (False, "nasdaq")])
def test_prices_that_are_not_there_yet_go_after_the_rest(world, monkeypatch, ready, first):  # noqa: F811
    from trade_scanner_fh import ohlcv_update
    monkeypatch.setattr(ohlcv_update, "newest_session_ready", lambda **k: ready)
    names = [n for n, _ in _steps(R.run("daily"))]
    assert min(("ohlcv", "nasdaq"), key=names.index) == first
    assert names.index("splits") == names.index("ohlcv") + 1
    assert names.index("attributes") > max(names.index("ohlcv"), names.index("earnings"))


def test_the_test_is_not_made_when_the_prices_are_current(world, monkeypatch):  # noqa: F811
    from trade_scanner_fh import ohlcv_update
    R.run("daily", R.Options(sweeps=False))
    monkeypatch.setattr(ohlcv_update, "newest_session_ready",
                        lambda **k: pytest.fail("Yahoo was asked for nothing"))
    assert dict(_steps(R.run("daily", R.Options(sweeps=False))))["ohlcv"] == "skipped"


class Unfinished(FakeUpdate):
    """An update Yahoo had no bars of the newest session for; `again` tries."""
    needs = 1

    def __init__(self, *a, **k):
        super().__init__(*a, **k)
        self.tries, self.empty_day, self.empty_left = 0, None, []

    @property
    def work_left(self):
        return 40 if self.tries < self.needs else 0

    def run(self):
        res = super().run()
        res.incomplete = "Yahoo had no 2026-12-22 bar for 40 of 60 ticker(s)"
        return res

    def try_again(self):
        self.tries += 1


@pytest.mark.parametrize("needs, stamped", [(1, True), (99, False)])
def test_an_incomplete_update_is_not_done_until_it_is(world, monkeypatch, needs, stamped):  # noqa: F811
    from trade_scanner_fh import ohlcv_update, refresh_state as RS
    monkeypatch.setattr(Unfinished, "needs", needs)
    monkeypatch.setattr(ohlcv_update, "OhlcvUpdate", Unfinished)
    rep = R.run("daily", R.Options(sweeps=False))
    assert bool(RS.get_stamp(RS.OHLCV)) is stamped
    assert dict(_steps(rep))["ohlcv"] == ("ok" if stamped else "warning")
    assert bool(rep["warnings"]) is not stamped
    if not stamped:
        assert len(rep["warnings"]) == 1 and " updated (not complete)" in R.toast_text(rep)


def test_a_single_target_that_misses_a_few_tickers_is_not_an_update(world, monkeypatch):  # noqa: F811
    from trade_scanner_fh import ohlcv_update, refresh_state as RS
    monkeypatch.setattr(ohlcv_update, "OhlcvUpdate", Unfinished)
    R.run("ohlcv", R.Options(tickers=("AAA",)))
    assert RS.get_stamp(RS.OHLCV) is None


# ── smaller ────────────────────────────────────────────────────────────

@pytest.mark.parametrize("last, now, due", [
    ("2026-12-19T00:12:00", "2026-12-19T09:00:00", False),
    ("2026-12-19T00:12:00", "2026-12-19T23:58:00", True),    # a weekend night: every other one was skipped
    ("2026-12-19T09:00:00", "2026-12-19T23:58:00", False),
    ("2026-12-18T23:59:00", "2026-12-19T00:05:00", True),
])
def test_the_calendar_step_is_due_every_night(tmp_parquets, last, now, due):
    from datetime import datetime
    from trade_scanner_fh import refresh_state as RS
    RS.set_stamp(RS.NASDAQ, last)
    with pytest.MonkeyPatch.context() as m:
        m.setattr(RS, "stamp_age_days", lambda key, legacy=None, **k: (
            datetime.fromisoformat(now).date() - datetime.fromisoformat(last).date()).days)
        assert RS.daily_due(RS.NASDAQ, 1, now=datetime.fromisoformat(now)) is due


def test_a_wait_for_the_internet_is_shown_and_unsaved_rows_are_named(world, monkeypatch):  # noqa: F811
    from trade_scanner_fh import safe_store, yahoo_fill
    monkeypatch.setattr(net, "online", lambda *a, **k: True)

    def fill(*a, **k):
        assert net._listener is not None
        net._listener("No internet connection: waiting")
        return 1, 0
    monkeypatch.setattr(yahoo_fill, "targeted_fill_yahoo", fill)
    monkeypatch.setattr(safe_store, "held_rows", lambda: {"earnings_raw.parquet": 12})
    lines = []
    rep = R.run("daily", R.Options(sweeps=False), on_line=lines.append)
    assert "No internet connection: waiting" in lines and net._listener is None
    assert "12 row(s) were not saved: earnings_raw.parquet" in rep["warnings"][-1]
