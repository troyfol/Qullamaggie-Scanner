"""10.0.1 (BUG-10.0.1-01): a report date Nasdaq moved on is not a report.

Nasdaq lists an estimated date; when it passes without a report, a later one
takes its place. The passed one stayed in the store as the last report (BHP
"reported" on 2026-12-22), so scans showed it and the ticker was asked for its
numbers every night. The rule goes by what Nasdaq itself took back: 735 such
dates in the sweeps of 2026-08 to 2026-12, 22 of them real reports.
No test here reaches Nasdaq.
"""
from __future__ import annotations

from datetime import date, timedelta

import pandas as pd
import pytest

from trade_scanner_fh import config, earnings_cache as ec, earnings_reconcile, nasdaq_fill
from trade_scanner_fh import earnings_history as eh

from .test_nasdaq_fill import tmp_world  # noqa: F401  (fixture)


def _weekday(days: int) -> date:
    """About `days` from today, on a weekday (the sweep skips weekends)."""
    d = date.today() + timedelta(days=days)
    while d.weekday() >= 5:
        d += timedelta(days=1 if days > 0 else -1)
    return d


PASSED, NEW, OLDER = _weekday(-3), _weekday(4), _weekday(-60)


@pytest.fixture
def sweep(tmp_world, monkeypatch):                            # noqa: F811
    """`sweep({day: [tickers]})`: one Nasdaq sweep with that calendar. Every
    other day names a company of its own, as a real calendar does."""
    monkeypatch.setattr(config, "EARNINGS_HISTORY_PARQUET", tmp_world / "earnings_history.parquet")

    def go(calendar, *, empty=(), fails=(), **kw):
        def day(d, **_k):
            if d in fails:
                raise nasdaq_fill.CalendarFetchError("HTTP 500")
            names = [] if d in empty else calendar.get(d, []) + ["OTHER"]
            return pd.DataFrame({"x": [None] * len(names)}, index=pd.Index(names, name="symbol"))
        monkeypatch.setattr(nasdaq_fill, "fetch_calendar_day", day)
        return nasdaq_fill.bulk_fill_nasdaq(["BHP", "AIV", "DDS"], set(), delay=0, **kw)
    return go


def _dates(ticker):
    """(last, next) as the scans read them."""
    last, nxt = ec.get_earnings_dates(ticker, ec.load_earnings_cache())
    return last and last.date(), nxt and nxt.date()


def _history(ticker, reported: date):
    eh.save_earnings_history(pd.DataFrame([{
        "ticker": ticker, "period_ending": pd.Timestamp(reported) - pd.Timedelta(days=30),
        "report_date": pd.Timestamp(reported), "reported_eps": 1.0, "source": "finviz",
        "updated_at": pd.Timestamp.now(), "report_date_proxy": False}]))


def test_a_date_that_moved_on_is_no_report(sweep, caplog):
    _history("BHP", OLDER)
    sweep({PASSED: ["BHP"]})
    assert _dates("BHP") == (PASSED, None), "not known yet: it may have reported"
    caplog.set_level("INFO")
    sweep({NEW: ["BHP"]})
    assert _dates("BHP") == (OLDER, NEW)
    assert "1 passed report date(s) moved on by Nasdaq" in caplog.text and "BHP" in caplog.text


def test_without_an_older_report_there_is_no_last_one(sweep):
    sweep({PASSED: ["BHP"]})
    sweep({NEW: ["BHP"]})
    assert _dates("BHP") == (None, NEW)


def test_a_date_withdrawn_without_a_new_one_stays(sweep):
    """Nasdaq loses real reports too (DDS, GSHD): 7 in 10 of these were real."""
    sweep({PASSED: ["DDS"]})
    sweep({})
    assert _dates("DDS")[0] == PASSED


def test_a_report_with_the_next_quarter_scheduled_stays(sweep):
    sweep({PASSED: ["DDS"]})
    sweep({_weekday(80): ["DDS"]})
    assert _dates("DDS") == (PASSED, _weekday(80))


@pytest.mark.parametrize("apart, moved", [(30, True), (31, False)])
def test_how_far_a_moved_date_goes(tmp_world, apart, moved):   # noqa: F811
    today = date(2026, 12, 24)
    last = date(2026, 12, 1)
    ec.record_source_dates([{"ticker": "BHP", "last_earnings": last}], "nasdaq")
    got = nasdaq_fill._moved_on({"BHP": [last + timedelta(days=apart)]}, {last}, today)
    assert got == ({"BHP": pd.Timestamp(last)} if moved else {})


@pytest.mark.parametrize("listed, moved", [
    ([5], True), ([5, 88], True),            # the nearest new date decides
    ([88], False), ([], False),
    ([-10, 5], False),                       # still listed: not taken back
    ([-3], False)])                          # replaced by one that passed too
def test_what_counts_as_moved(tmp_world, listed, moved):      # noqa: F811
    today = date(2026, 12, 24)
    last = today - timedelta(days=10)
    ec.record_source_dates([{"ticker": "BHP", "last_earnings": last}], "nasdaq")
    got = nasdaq_fill._moved_on({"BHP": [today + timedelta(days=n) for n in listed]}, {last}, today)
    assert got == ({"BHP": pd.Timestamp(last)} if moved else {})


def test_both_dates_listed_is_a_report_and_a_guess(sweep):
    """A passed date Nasdaq still lists beside a new one was nearly always real."""
    sweep({PASSED: ["BHP"]})
    sweep({PASSED: ["BHP"], NEW: ["BHP"]})
    assert _dates("BHP") == (PASSED, NEW)


@pytest.mark.parametrize("how", ["fails", "empty"])
def test_a_day_that_was_not_read_proves_nothing(sweep, how):
    sweep({PASSED: ["BHP"]})
    sweep({NEW: ["BHP"]}, **{how: (PASSED,)})
    assert _dates("BHP") == (PASSED, NEW)


def test_a_day_outside_the_sweep_proves_nothing(sweep):
    sweep({PASSED: ["BHP"]})
    sweep({NEW: ["BHP"]}, days_back=1)
    assert _dates("BHP") == (PASSED, NEW)


def test_a_captured_report_keeps_its_date(sweep):
    """The 3 in 100 that did report on the withdrawn date: their numbers say so."""
    _history("AIV", PASSED)
    sweep({PASSED: ["AIV"]})
    sweep({NEW: ["AIV"]})
    assert _dates("AIV") == (PASSED, NEW)


def test_only_nasdaqs_own_date_goes(sweep):
    ec.record_source_dates([{"ticker": "BHP", "last_earnings": PASSED}], "yahoo")
    sweep({PASSED: ["BHP"]})
    sweep({NEW: ["BHP"]})
    src = ec.load_source_dates().set_index(["ticker", "source"])["last_earnings"]
    assert pd.isna(src[("BHP", "nasdaq")]) and src[("BHP", "yahoo")] == pd.Timestamp(PASSED)
    assert _dates("BHP") == (PASSED, NEW), "Yahoo still says so"


def test_a_newer_stored_date_is_not_dropped(sweep):
    """`withdrawn` names the date it means: anything written since stays."""
    ec.record_source_dates([{"ticker": "BHP", "last_earnings": PASSED},
                            {"ticker": "AIV", "last_earnings": PASSED}], "nasdaq")
    ec.record_source_dates([{"ticker": "BHP", "next_earnings": NEW}], "nasdaq",
                           {"BHP": pd.Timestamp(OLDER)})
    src = ec.load_source_dates().set_index("ticker")
    assert (src["last_earnings"] == pd.Timestamp(PASSED)).all()
    assert src.loc["BHP", "next_earnings"] == pd.Timestamp(NEW)


def test_the_ticker_is_not_due_for_it_any_more(sweep):
    _history("BHP", OLDER)

    def due():
        return "BHP" in eh.find_smart_refresh_candidates(
            ["BHP"], set(), history_df=eh.load_earnings_history(),
            dates_df=ec.load_earnings_cache(), source_dates_df=ec.load_source_dates())
    sweep({PASSED: ["BHP"]})
    assert due(), "it may have reported"
    sweep({NEW: ["BHP"]})
    assert not due()


def test_the_date_drops_out_of_the_scans_columns(sweep):
    """What Days Since ER and the current quarter are taken from."""
    from trade_scanner_fh.scanner import _resolve_report_dates_as_of
    _history("BHP", OLDER)
    sweep({PASSED: ["BHP"]})
    sweep({NEW: ["BHP"]})
    last, nxt = ec.get_earnings_dates("BHP", ec.load_earnings_cache())
    got = _resolve_report_dates_as_of(last, nxt, pd.Timestamp(date.today()),
                                      eh.load_earnings_history())
    assert got == (pd.Timestamp(OLDER), pd.Timestamp(NEW))


def test_a_passed_date_that_moves_twice(sweep):
    """BHP's went 12-15, 12-22, 12-29: each one passes, then goes."""
    _history("BHP", OLDER)
    first = _weekday(-8)
    sweep({first: ["BHP"]})
    sweep({PASSED: ["BHP"]})                    # moved on, and that one has passed too
    assert _dates("BHP") == (PASSED, None)
    sweep({NEW: ["BHP"]})
    assert _dates("BHP") == (OLDER, NEW)


def test_the_reconcile_alone_keeps_it_that_way(sweep):
    _history("BHP", OLDER)
    sweep({PASSED: ["BHP"]})
    sweep({NEW: ["BHP"]})
    for _ in range(2):
        earnings_reconcile.reconcile_earnings_dates()
    assert _dates("BHP") == (OLDER, NEW)
