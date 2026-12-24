"""10.0.1: who gets an earnings update. Finviz is asked about ADRs
(BUG-10.0.0-03), companies no calendar follows are asked about again
(BUG-10.0.0-04), and a refresh says how many tickers got a new quarter, not only
how many a source had data for (BUG-10.0.0-05). No test reaches a site.
"""
from __future__ import annotations

from types import SimpleNamespace

import pandas as pd
import pytest

from trade_scanner_fh import asks, config, data_engine, earnings_history as eh
from trade_scanner_fh import fill_framework as FF, finviz_fill as F, job_report as jr
from trade_scanner_fh import finviz_snapshot_fill as FSF, notify, refresh as R
from trade_scanner_fh.gui import earnings_coordinator as ec
from trade_scanner_fh.gui.main_window import MainWindow

from .test_v100_finviz_sweep import _month, _row, fv  # noqa: F401  (fixture)
from .test_v94_refresh_engine import world  # noqa: F401  (fixture)

NOW = pd.Timestamp.today().normalize()
DAY = pd.Timedelta(days=1)
LONG_AGO = NOW - 60 * DAY


def _company(t, last, *, every=3, n=6, fetched=LONG_AGO, source="zacks", eps=1.0):
    """`n` reports, the newest `last` days ago, one every `every` months."""
    newest = (NOW - last * DAY)
    out = []
    for i in range(n):
        report = newest - pd.DateOffset(months=every * i)
        out.append({**dict.fromkeys(eh.COLUMNS), "ticker": t, "source": source,
                    "period_ending": (report - 40 * DAY).replace(day=1), "report_date": report,
                    "reported_eps": eps, "updated_at": fetched, "report_date_proxy": False})
    return out


def _store(*companies):
    eh.save_earnings_history(pd.DataFrame([r for c in companies for r in c]))


def _quiet(t="X", *, dates=None, **k):
    hist = pd.DataFrame(_company(t, **k))
    return eh.find_quiet_reporters([t], set(), today=NOW, history_df=hist, dates_df=dates) == [t]


# ── A company no calendar follows ──────────────────────────────────────────

def test_it_is_due_once_its_next_report_is_overdue(tmp_parquets):
    """The settings as shipped: a quarter and two weeks after the last report."""
    assert (config.EARNINGS_QUIET_OVERDUE_DAYS, config.EARNINGS_QUIET_AGAIN_DAYS,
            config.EARNINGS_QUIET_MAX_PER_RUN) == (14, 14, 50)
    assert _quiet(last=110) and not _quiet(last=95)


def test_the_rule_by_report_dates_never_saw_it(tmp_parquets):
    """What was wrong: its own newest report is the newest date anybody knows."""
    hist = pd.DataFrame(_company("X", last=140))
    dates = pd.DataFrame([{"ticker": "X", "last_earnings": NOW - 140 * DAY,
                           "next_earnings": pd.NaT, "source": "zacks_derived"}])
    assert eh.find_smart_refresh_candidates(["X"], set(), today=NOW, history_df=hist,
                                            dates_df=dates, source_dates_df=dates) == []
    assert eh.find_quiet_reporters(["X"], set(), today=NOW, history_df=hist, dates_df=dates) == ["X"]


@pytest.mark.parametrize("every, last, due", [
    (6, 150, False), (6, 190, False), (6, 205, True), (12, 300, False), (12, 390, True),
    (1, 85, False), (1, 100, True)])
def test_a_half_yearly_reporter_is_not_overdue_after_a_quarter(tmp_parquets, every, last, due):
    assert _quiet(last=last, every=every) is due


def test_who_is_left_alone(tmp_parquets):
    assert not _quiet(last=140, fetched=NOW - 14 * DAY), "asked two weeks ago"
    assert _quiet(last=140, fetched=NOW - 15 * DAY)
    assert not _quiet(last=401), "it has stopped reporting"
    assert _quiet(last=399)
    assert not _quiet(last=140, n=2), "two reports are no rhythm"
    assert _quiet(last=140, n=3)
    assert not _quiet(last=140, eps=None), "nothing reported"

    def coming(days):
        return pd.DataFrame([{"ticker": "X", "last_earnings": pd.NaT,
                              "next_earnings": NOW + days * DAY}])
    assert not _quiet(last=140, dates=coming(30)), "a calendar has its report coming up"
    assert _quiet(last=140, dates=coming(31)), "that one is the report after the missing one"
    hist = pd.DataFrame(_company("X", last=140))
    assert eh.find_quiet_reporters(["X"], {"X"}, today=NOW, history_df=hist, dates_df=None) == []
    assert eh.find_quiet_reporters(["Y"], set(), today=NOW, history_df=hist, dates_df=None) == []


def test_a_placeholder_of_a_coming_report_does_not_hide_it(tmp_parquets):
    rows = _company("X", last=140)
    rows.append({**rows[0], "period_ending": NOW.replace(day=1), "report_date": NOW + 20 * DAY,
                 "source": "finnhub"})
    assert eh.find_quiet_reporters(["X"], set(), today=NOW, history_df=pd.DataFrame(rows),
                                   dates_df=None) == ["X"]


@pytest.fixture
def quiet_world(tmp_parquets, monkeypatch):
    names = ["BIG", "MID", "SMALL", "GONE", "FRESH"]
    _store(*[_company(t, last=20 if t == "FRESH" else 140) for t in names])
    volume = {"BIG": 9e6, "MID": 1e6, "SMALL": 1e3, "GONE": 5e9, "FRESH": 9e9}
    monkeypatch.setattr(data_engine, "median_dollar_volume", lambda t, **k: volume[t])
    monkeypatch.setattr(data_engine, "still_trading", lambda syms, **k: set(syms) - {"GONE"})
    return names


def test_a_night_takes_the_most_traded_that_still_trade(quiet_world, monkeypatch):
    none = {"finviz": set(), "zacks": set()}
    assert sorted(asks.quiet(quiet_world, none)) == ["BIG", "MID", "SMALL"]
    monkeypatch.setattr(config, "EARNINGS_QUIET_MAX_PER_RUN", 2)
    assert asks.quiet(quiet_world, none) == ["BIG", "MID"]
    assert asks.quiet(quiet_world, none, due=["BIG"]) == ["MID", "SMALL"], "due anyway"
    monkeypatch.setattr(config, "EARNINGS_QUIET_MAX_PER_RUN", 0)
    assert asks.quiet(quiet_world, none) == []


def test_no_place_for_one_nobody_would_be_asked_about(quiet_world, monkeypatch):
    """Else the same 50, skipped by every source, would take every night."""
    monkeypatch.setattr(config, "EARNINGS_QUIET_MAX_PER_RUN", 1)
    assert asks.quiet(quiet_world, {"finviz": {"BIG"}, "zacks": set()}) == ["BIG"], "Zacks is"
    assert asks.quiet(quiet_world, {"finviz": {"BIG"}, "zacks": {"BIG"}}) == ["MID"]
    asks.settle("zacks", ["BIG"])                     # empty: it has a turn of its own
    assert "BIG" in asks.asked_before("zacks")
    assert asks.quiet(quiet_world, {"finviz": {"BIG"}, "zacks": set()}) == ["MID"]
    assert asks.quiet(quiet_world, {"finviz": set(), "zacks": set()}) == ["BIG"]


# ── In a refresh ───────────────────────────────────────────────────────────

def _universe(**flags):
    """AAA, BBB: companies; ADR1, ADR2: ADRs; ETF1: a fund; ETF2: both flags."""
    pd.DataFrame({"symbol": ["AAA", "BBB", "ADR1", "ADR2", "ETF1", "ETF2"],
                  "etf": [False, False, False, False, True, True],
                  "adr": [False, False, True, True, False, True]}).to_csv(config.TICKER_CSV, index=False)


@pytest.fixture
def night(world, monkeypatch):  # noqa: F811
    """The refresh engine with everybody due who isn't left out, and a `fill`
    that says which tickers each source was asked about."""
    _universe()
    asked: dict = {}
    monkeypatch.setattr(eh, "find_smart_refresh_candidates",
                        lambda uni, skip, **k: sorted(set(uni) - set(skip)))
    monkeypatch.setattr(R, "_quiet", lambda run, sources, due: [])

    def fill(name, n=1):
        def f(syms, skip, **k):
            asked[name] = [s for s in syms if s not in skip]
            FF._newer[name] = asked[name][:n]
            return len(asked[name]), 0
        return f
    monkeypatch.setattr(F, "gap_fill_finviz", fill("finviz", 2))
    monkeypatch.setattr(eh, "targeted_fill_zacks", fill("zacks"))
    return asked


def _step(rep, name="earnings"):
    return next(s for s in rep["steps"] if s["name"] == name)


def test_finviz_is_asked_about_adrs_and_zacks_is_not(night):
    assert config.EARNINGS_ADR_SOURCES == ("finviz",)
    rep = R.run("earnings")
    assert night == {"finviz": ["AAA", "ADR1", "ADR2", "BBB"], "zacks": ["AAA", "BBB"]}
    assert _step(rep)["counts"]["due"] == 4


def test_an_adr_finviz_does_not_cover_is_not_due(night):
    config.FINVIZ_BLACKLIST_FILE.write_text("ADR2\t2026-12-01\tempty\n", encoding="utf-8")
    rep = R.run("earnings")
    assert night["finviz"] == ["AAA", "ADR1", "BBB"] and _step(rep)["counts"]["due"] == 3


def test_a_refresh_of_zacks_alone_has_no_adr_due(night):
    lines = []
    rep = R.run("zacks", R.Options(mode="smart"), on_line=lines.append)
    assert night == {"zacks": ["AAA", "BBB"]}
    assert not any("no-history" in ln for ln in lines), "nor are they reported as given up on"
    assert _step(rep, rep["steps"][-1]["name"])["counts"]["due"] == 2


def test_the_weekly_sweep_keeps_the_quarters_of_adrs(world):  # noqa: F811
    _universe()
    R.run("daily", R.Options(sweeps=True))
    off = world["attrs"][0][1]["no_quarters"]
    assert "ETF1" in off and "ETF2" in off and "ADR1" not in off


def test_the_companies_without_a_date_are_asked_about_too(night, monkeypatch):
    monkeypatch.setattr(eh, "find_smart_refresh_candidates", lambda uni, skip, **k: ["AAA"])
    seen = {}

    def quiet(uni, skips, *, due):
        seen.update(skips=skips, due=due)
        return ["BBB"]
    monkeypatch.setattr(R, "_quiet", REAL_QUIET)
    monkeypatch.setattr(asks, "quiet", quiet)
    rep = R.run("earnings")
    assert sorted(night["finviz"]) == ["AAA", "BBB"] and sorted(night["zacks"]) == ["AAA", "BBB"]
    assert seen["due"] == ["AAA"] and set(seen["skips"]) == {"finviz", "zacks"}
    assert "ADR1" in seen["skips"]["zacks"] and "ADR1" not in seen["skips"]["finviz"]
    st = _step(rep)
    assert st["counts"]["due"] == 1 and st["counts"]["quiet"] == 1
    assert st["summary"].startswith("1 due and 1 overdue without a report date; ")

    monkeypatch.setattr(asks, "quiet", lambda *a, **k: 1 / 0)
    assert _step(R.run("earnings"))["status"] == "ok", "it never costs the refresh"


REAL_QUIET = R._quiet


def test_only_companies_without_a_date_is_a_refresh_as_well(night, monkeypatch):
    monkeypatch.setattr(eh, "find_smart_refresh_candidates", lambda uni, skip, **k: [])
    monkeypatch.setattr(R, "_quiet", lambda run, sources, due: ["BBB"])
    rep = R.run("earnings")
    assert night["finviz"] == ["BBB"]
    assert "earnings 0 due, 1 with a new quarter" in R.toast_text(rep)


# ── What a fill brought ────────────────────────────────────────────────────

def _fetch(monkeypatch, pages):
    monkeypatch.setattr(F, "_fetch_one_ticker", lambda sym, **k: F._FetchResult(rows=pages[sym]))
    monkeypatch.setattr(FF.time, "sleep", lambda s: None)


def test_a_fill_knows_who_got_a_new_quarter(tmp_parquets, monkeypatch):
    eh.save_earnings_history(pd.DataFrame(
        [_row("SAME", 5), _row("NEWER", 5), _row("OTHER", 5), {**_row("REV", 2), "reported_eps": None}]))
    _fetch(monkeypatch, {
        "SAME": [_row("SAME", 5)], "NEWER": [_row("NEWER", 5), _row("NEWER", 2)],
        "OTHER": [_row("OTHER", 5), _row("OTHER", 4)],       # the same quarter, a month apart
        "FIRST": [_row("FIRST", 8)],                          # nothing on file before
        "REV": [_row("REV", 2)]})                             # its EPS was missing
    names = ["SAME", "NEWER", "OTHER", "FIRST", "REV"]
    assert F.gap_fill_finviz(names, set()) == (5, 0)
    assert FF.take_newer("finviz") == ["FIRST", "NEWER", "REV"]
    assert FF.take_newer("finviz") is None, "handed out once"


def test_an_old_quarter_added_later_is_no_new_one(tmp_parquets, monkeypatch):
    eh.save_earnings_history(pd.DataFrame([_row("X", 2)]))
    _fetch(monkeypatch, {"X": [_row("X", 2), _row("X", 14)]})
    F.gap_fill_finviz(["X"], set())
    assert FF.take_newer("finviz") == []


def test_an_unreadable_store_says_nothing(tmp_parquets, monkeypatch):
    _fetch(monkeypatch, {"X": [_row("X", 2)]})
    with monkeypatch.context() as m:
        m.setattr(eh, "load_earnings_history", lambda: None)
        m.setattr(eh, "history_read_failed", lambda: True)
        assert FF.newest_quarters(["X"]) is None
        F.gap_fill_finviz(["X"], set())
    assert FF.take_newer("finviz") is None


def test_the_summary_says_what_was_new(night):
    rep = R.run("earnings")
    st = _step(rep)
    assert st["counts"]["newer"] == 2, "AAA at both counts once"
    assert st["summary"] == ("4 due; 2 got a new quarter (finviz 2, zacks 1); "
                             "data for 4 of 4 at finviz, 2 of 2 at zacks")
    assert "earnings 4 due, 2 with a new quarter" in notify.summary_for("refresh", "D", rep, 0)[0]
    lines = "\n".join(jr._step_lines(st))
    assert "finviz: new quarter: AAA, ADR1" in lines and "zacks: new quarter: AAA" in lines


def test_a_source_that_did_not_run_is_no_reason_to_say_less(night, monkeypatch):
    from trade_scanner_fh import zacks_scraper
    monkeypatch.setattr(zacks_scraper, "has_zacks_cookies", lambda: False)
    assert _step(R.run("earnings"))["summary"] == (
        "4 due; 2 got a new quarter (finviz 2); data for 4 of 4 at finviz, 0 of 2 at zacks")


def test_an_earlier_fills_quarters_are_not_counted(night, monkeypatch):
    FF._newer["finviz"] = ["LEFTOVER"]
    monkeypatch.setattr(F, "gap_fill_finviz", lambda syms, skip, **k: (3, 0))
    monkeypatch.setattr(eh, "targeted_fill_zacks", lambda syms, skip, **k: (1, 0))
    st = _step(R.run("earnings"))
    assert "newer" not in st["counts"] and st["summary"] == "4 due; finviz 3 filled, zacks 1 filled"


def test_one_source_and_the_second_try_say_it_too(night):
    st = _step(R.run("finviz", R.Options(tickers=("AAA", "BBB"))), "finviz")
    assert "2 filled, 2 with a new quarter, 0 errors" in st["summary"], st["summary"]


@pytest.mark.parametrize("n, tail", [(15, "T14"), (16, "T14 and 1 more"), (1200, "T14 and 1,185 more")])
def test_a_long_list_is_cut(n, tail):
    assert jr._newer_text([f"T{i}" for i in range(n)]).endswith(tail)
    assert jr._newer_text([]) == jr._newer_text(None) == jr._newer_text(3) == ""


def test_the_weekly_sweep_tells_new_quarters_from_corrections(fv):  # noqa: F811
    eh.save_earnings_history(pd.DataFrame([_row("NEW", 5), _row("FIX", 2), _row("GAP", 2)]))
    fv(NEW=FSF.Page(FSF.OK, [_row("NEW", 5), _row("NEW", 2)]),
       FIX=FSF.Page(FSF.OK, [_row("FIX", 2, eps=3.0)]),
       GAP=FSF.Page(FSF.OK, [_row("GAP", 2), _row("GAP", 5)]),
       ADR=FSF.Page(FSF.OK, [_row("ADR", 2)]))
    s = FSF.run_sweep(["NEW", "FIX", "GAP", "ADR"], no_quarters=set())
    assert s["quarters"] == 4 and s["newer_quarters"] == 2 and s["newer"] == ["ADR", "NEW"]
    run, st = R.Run("finviz-attributes", R.Options()), R.Step("attributes", "Finviz sweep")
    R._sweep_result(run, st, s, 4, "menu")
    assert "with new or corrected quarters 4" in st.summary and "with a newer quarter 2" in st.summary
    assert "[" not in st.summary
    assert any("new quarter: ADR, NEW" in ln for ln in jr._step_lines(st.__dict__))


def test_an_impossible_period_is_no_newer_quarter():
    k = FSF.KnownQuarters()
    assert not k.newer("X", [{**_row("X"), "report_date": _month(3)}])
    assert not k.newer("X", [{**_row("X"), "reported_eps": None}]) and k.newer("X", [_row("X")])


# ── The app's own refresh ──────────────────────────────────────────────────

@pytest.fixture
def app(_qapp, tmp_parquets, monkeypatch):
    w = MainWindow.__new__(MainWindow)
    _universe()
    w._universe_df = pd.read_csv(config.TICKER_CSV)
    w._symbols = list(w._universe_df["symbol"])
    w._get_universe_symbols = lambda: list(w._symbols)
    w.lines, w.launched, w.skipped = [], [], []
    w.log_panel = SimpleNamespace(write_line=w.lines.append)
    w.status = SimpleNamespace(showMessage=lambda s: None)
    w._blacklist, w._finviz_blacklist, w._zacks_blacklist = {"BBB"}, {"ADR2"}, set()
    w._finnhub_blacklist = set()
    w._earn_threads_active = lambda: False
    w._launch_smart_refresh_workers = lambda c, **k: w.launched.append(list(c))
    monkeypatch.setattr(ec.skip_sync, "take_over_all", lambda win: None)
    monkeypatch.setattr(eh, "find_smart_refresh_candidates",
                        lambda uni, skip, **k: sorted(set(uni) - set(skip)))
    w.quiet = []
    monkeypatch.setattr(asks, "quiet", lambda uni, skips, *, due: w.skipped.append(skips) or w.quiet)
    return w


def test_the_app_follows_the_same_rules(app):
    app.quiet = ["QQQ"]
    app._kick_off_smart_refresh()
    assert app.launched == [["AAA", "ADR1", "QQQ"]], "not the ADR on the finviz list, nor a fund"
    assert app.skipped[0]["finviz"] == {"BBB", "ETF1", "ETF2", "ADR2"}
    assert app.skipped[0]["zacks"] == {"BBB", "ETF1", "ETF2", "ADR1", "ADR2"}
    assert any("1 more whose next report is overdue" in ln for ln in app.lines)
    app._run_earnings_smart_refresh_now()
    assert app.launched[1] == app.launched[0] and set(app.skipped[1]) == {"finviz", "zacks", "finnhub"}


def test_companies_without_a_date_alone_start_it(app, monkeypatch):
    monkeypatch.setattr(eh, "find_smart_refresh_candidates", lambda uni, skip, **k: [])
    app._kick_off_smart_refresh()
    assert app.launched == []
    app.quiet = ["QQQ"]
    app._kick_off_smart_refresh()
    assert app.launched == [["QQQ"]]
    monkeypatch.setattr(asks, "quiet", lambda *a, **k: 1 / 0)
    app._kick_off_smart_refresh()
    assert len(app.launched) == 1, "a failed look costs nothing"


def test_what_each_source_leaves_out_in_the_app(app):
    assert app._auto_skip_set("finviz") == {"ETF1", "ETF2"}
    assert app._auto_skip_set("zacks") == app._auto_skip_set("finnhub") == {
        "ETF1", "ETF2", "ADR1", "ADR2"}
    app._log_etf_adr_preskip("Finviz gap fill", app._symbols, "finviz")
    app._log_etf_adr_preskip("Zacks gap fill", app._symbols)
    assert "pre-skipping 2 ETF ticker(s)" in app.lines[0] and "ADR" not in app.lines[0]
    assert "pre-skipping 4 ETF/ADR ticker(s)" in app.lines[1]


def test_the_progress_panel_and_the_log_say_what_was_new(_qapp, tmp_parquets):
    from PyQt6.QtWidgets import QVBoxLayout, QWidget
    w = MainWindow.__new__(MainWindow)
    w.lines = []
    w.log_panel = SimpleNamespace(write_line=w.lines.append)
    w.status = SimpleNamespace(showMessage=lambda s: None)
    w._finviz_worker = w._zacks_worker = w._finnhub_worker = None
    w._auto_added_finviz_skips = 0
    host = QWidget()
    QVBoxLayout(host)
    w._build_earnings_progress_panel(host.layout())
    FF._newer["finviz"] = ["DDS", "GSHD"]
    w._earn_prog_begin("finviz", "x")
    w._on_finviz_done(70, 8)
    assert "New quarter: DDS, GSHD" in w.lines
    assert "Finviz fill done: 70 filled (2 with a new quarter), 8 errors." in w.lines
    bar = w._earn_prog_bars["finviz"]
    assert bar.format() == "done — 70 filled, 2 new, 8 err" and "New quarters: 2" in bar.toolTip()
    w._earn_prog_begin("finviz", "x")
    w._on_finviz_done(3, 0)                          # it can't be told this time
    assert "Finviz fill done: 3 filled, 0 errors." in w.lines
    assert bar.format() == "done — 3 filled, 0 err" and "New quarters" not in bar.toolTip()
    FF._newer["finviz"] = ["DDS"]
    w._earn_prog_begin("finviz", "x")
    w._on_finviz_done(1, 0)
    w._earn_prog_begin("finviz", "x")
    w._earn_prog_finish("finviz", 0, 0)              # ended without a word about it
    assert bar.format() == "done — 0 filled, 0 err", "not the last run's"
