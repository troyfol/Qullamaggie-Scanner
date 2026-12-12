"""9.4.0 (BUG-9.3.0-02, was V-01): Days Since ER and the quarter's data must
describe the same report.

The calendar used to win the last report outright, so where it and the
history disagreed, Days Since ER counted from one report while the
current-quarter columns showed another. Measured on the 2026-12-06 store:
89 tickers carry the same report 1-3 days apart (CG: Nasdaq 11-04, released
11-05 before the open), 130 have a newer quarter the calendar never picked
up. Now the newest REAL history report known at End decides when it is the
same report (within CALENDAR_SAME_REPORT_DAYS, after its quarter ended) or a
newer quarter; otherwise the calendar stands.
"""
from __future__ import annotations

import pandas as pd
import pytest

from trade_scanner_fh import config
from trade_scanner_fh.scanner import _resolve_report_dates_as_of as resolve

T = pd.Timestamp


def hist(*rows, proxy=False):
    """rows: (report_date, report_time, period_ending)."""
    return pd.DataFrame({
        "report_date": pd.to_datetime([r[0] for r in rows]),
        "report_time": [r[1] for r in rows],
        "period_ending": pd.to_datetime([r[2] for r in rows]),
        "report_date_proxy": proxy,
    })


# CG-like: Q2 on 08-05; Q3 released 11-05 before the open; Nasdaq says 11-04.
CG = hist(("2026-08-05", "Open", "2026-06-01"), ("2026-11-05", "Open", "2026-09-01"))


def test_same_report_a_day_apart_uses_the_history_date_live():
    last, nxt = resolve(T("2026-11-04"), T("2027-02-04"), T("2026-11-06"), CG)
    assert last == T("2026-11-05") and nxt == T("2027-02-04")


def test_same_report_on_its_own_day_backdated_open_is_known():
    # Backdated End 11-05 (a bar after it): the 11-05 "Open" row is known at the
    # close, so Days Since = 0 from the history's date — before 9.4.0 it was 1.
    last, _ = resolve(T("2026-11-04"), None, T("2026-11-05"), CG, after_close_cutoff=True)
    assert last == T("2026-11-05")


def test_the_day_before_is_unchanged():
    # End 11-04 backdated: the release is not known yet; the calendar date on End
    # has no "Open" row of that date, so it is the NEXT report (9.3.0 rule).
    last, nxt = resolve(T("2026-11-04"), None, T("2026-11-04"), CG, after_close_cutoff=True)
    assert last == T("2026-08-05") and nxt == T("2026-11-04")


def test_calendar_a_day_later_is_not_an_upcoming_report():
    # CXAI-like: released 11-04 after the close; Nasdaq lists 11-05. Live at End
    # 11-04 the calendar's 11-05 used to show as the NEXT report (Days Until 1)
    # for a report that had already happened.
    h = hist(("2026-08-06", "Close", "2026-06-01"), ("2026-11-04", "Close", "2026-09-01"))
    last, nxt = resolve(T("2026-11-05"), None, T("2026-11-04"), h)
    assert last == T("2026-11-04") and nxt is None


def test_a_newer_quarter_beats_a_stale_calendar():
    # Calendar still on the Q2 report; the history holds Q3.
    h = hist(("2026-08-07", "Unknown", "2026-06-01"), ("2026-11-10", "Unknown", "2026-09-01"))
    last, _ = resolve(T("2026-08-07"), None, T("2026-12-04"), h)
    assert last == T("2026-11-10")


def test_same_quarter_weeks_later_keeps_the_calendar():
    # KAPA-like: Nasdaq 11-13 (Q3), finviz dated the same quarter 12-02 12:00.
    h = hist(("2026-08-14", "Unknown", "2026-06-01"), ("2026-12-02", "Unknown", "2026-09-01"))
    last, _ = resolve(T("2026-11-13"), None, T("2026-12-04"), h)
    assert last == T("2026-11-13")


def test_a_newer_calendar_is_unchanged():
    # The history hasn't captured the newest report (issue-13 class).
    h = hist(("2026-08-06", "Open", "2026-06-01"))
    last, _ = resolve(T("2026-11-05"), None, T("2026-12-04"), h)
    assert last == T("2026-11-05")


def test_a_proxy_never_overrides_the_calendar():
    h = hist(("2026-11-06", "Unknown", "2026-09-01"), proxy=True)
    last, _ = resolve(T("2026-11-04"), None, T("2026-12-04"), h)
    assert last == T("2026-11-04")


def test_a_calendar_date_inside_the_quarter_is_not_that_quarters_report():
    # The calendar's 09-29 can't be the report of a quarter ending 09-30: it is
    # the PREVIOUS quarter's (a late Q2 filer). The history's Q3 row of 10-01 is
    # then a newer quarter — and the calendar date stays a past date, never
    # dropped as "the same report".
    h = hist(("2026-06-30", "Unknown", "2026-03-01"), ("2026-10-01", "Open", "2026-09-01"))
    last, nxt = resolve(T("2026-09-29"), None, T("2026-10-01"), h, after_close_cutoff=True)
    assert last == T("2026-10-01") and nxt is None
    # One day before the Q3 release the calendar's 09-29 is the last report.
    last, nxt = resolve(T("2026-09-29"), None, T("2026-09-30"), h, after_close_cutoff=True)
    assert last == T("2026-09-29") and nxt == T("2026-10-01")


def test_the_same_report_rule_needs_the_quarter_to_have_ended():
    h = hist(("2026-09-28", "Unknown", "2026-06-01"))    # Q2 reported 09-28
    last, _ = resolve(T("2026-09-29"), None, T("2026-12-04"), h)
    assert last == T("2026-09-28")


def test_the_window_is_the_config_value(monkeypatch):
    h = hist(("2026-08-05", "Open", "2026-06-01"), ("2026-11-08", "Open", "2026-09-01"))
    assert resolve(T("2026-11-05"), None, T("2026-12-04"), h)[0] == T("2026-11-08")
    monkeypatch.setattr(config, "CALENDAR_SAME_REPORT_DAYS", 2)
    # 3 days apart, same quarter, beyond the window: the calendar stands.
    assert resolve(T("2026-11-05"), None, T("2026-12-04"), h)[0] == T("2026-11-05")


def test_two_quarters_on_one_date_use_the_later_quarter():
    h = hist(("2026-11-10", "Unknown", "2026-06-01"), ("2026-11-10", "Unknown", "2026-09-01"))
    # Calendar 08-14 (old); the history reported two quarters on 11-10.
    assert resolve(T("2026-08-14"), None, T("2026-12-04"), h)[0] == T("2026-11-10")


def test_no_period_column_keeps_the_9_3_0_behaviour():
    h = hist(("2026-08-05", "Open", "2026-06-01"), ("2026-11-05", "Open", "2026-09-01"))
    h = h.drop(columns=["period_ending"])
    assert resolve(T("2026-11-04"), None, T("2026-11-06"), h)[0] == T("2026-11-04")


@pytest.mark.parametrize("end,cutoff,expect_last", [
    ("2026-11-03", True, "2026-08-05"),
    ("2026-11-05", True, "2026-11-05"),
    ("2026-11-05", False, "2026-11-05"),
    ("2026-11-20", True, "2026-11-05"),
])
def test_point_in_time_across_the_release(end, cutoff, expect_last):
    assert resolve(T("2026-11-04"), None, T(end), CG, after_close_cutoff=cutoff)[0] == T(expect_last)
