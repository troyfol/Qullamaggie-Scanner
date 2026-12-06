"""9.3.0 (BUG-9.2.0-04): a report dated End after the close was not public at
End's close.

Every earnings read clamped on the date alone (`report_date <= End`), so on a
backdated scan or a backtest date a company that reported AFTER THE CLOSE on
End was scanned with that quarter's actual, surprise, streak, SUE, YoY and
Days Since ER = 0 — and the backtest "bought" at the pre-announcement close.
Now, when the store has a bar after End (End is in the past), a report dated
End counts only when it came before the open ("Open"); Close / Market /
Unknown count from the next session. A LIVE scan (End = the newest bar) still
reads every stored report (owner's choice, 2026-12-05).
"""
from __future__ import annotations

import shutil
from pathlib import Path

import pandas as pd
import pytest

from trade_scanner_fh.filters.earnings_reaction import real_reports_as_of
from trade_scanner_fh.scanner import _resolve_report_dates_as_of as resolve, known_mask
from .test_v9_backtest import (  # noqa: F401  (fixtures + helpers)
    DAYS, EARN, _revisions_on_this_store, _scan, _Swap, _truncate, _variant, _wide, store,
)

END = pd.Timestamp("2025-05-02")
DATES = pd.to_datetime(["2025-02-03", "2025-05-02", "2025-05-02", "2025-05-02", "2025-05-05"])
TIMES = ["Close", "Open", "Close", "Unknown", "Close"]


# ── the rule ─────────────────────────────────────────────────────────────

def test_known_at_the_close_of_a_past_end():
    assert list(known_mask(DATES, TIMES, END, after_close_cutoff=True)) == [
        True, True, False, False, False]


def test_a_live_end_reads_every_stored_report():
    assert list(known_mask(DATES, TIMES, END, after_close_cutoff=False)) == [
        True, True, True, True, False]


def test_no_time_column_counts_as_unknown():
    assert list(known_mask(DATES, None, END, after_close_cutoff=True)) == [
        True, False, False, False, False]
    assert not known_mask(DATES, ["market"] * 5, END, after_close_cutoff=True)[1]


def test_days_since_and_until_around_an_after_close_report_on_end():
    hist = pd.DataFrame({"report_date": pd.to_datetime(["2025-02-03", "2025-05-02"]),
                         "report_time": ["Close", "Close"], "report_date_proxy": False})
    # Backdated: the End report is the NEXT one (Days Until 0), the last is February's.
    last, nxt = resolve(END, None, END, hist, after_close_cutoff=True)
    assert last == pd.Timestamp("2025-02-03") and nxt == END
    # Live: the End report is the last one, as before 9.3.0.
    last, nxt = resolve(END, None, END, hist, after_close_cutoff=False)
    assert last == END and nxt is None
    # Before the open: known at the close either way.
    hist.loc[1, "report_time"] = "Open"
    assert resolve(END, None, END, hist, after_close_cutoff=True)[0] == END
    # A calendar date on End with no history row of that date: no time, not known.
    last, nxt = resolve(END, None, END, hist.iloc[:1], after_close_cutoff=True)
    assert last == pd.Timestamp("2025-02-03") and nxt == END


def test_the_reaction_skips_an_after_close_report_on_a_past_end():
    hist = pd.DataFrame({"report_date": pd.to_datetime(["2025-02-03", "2025-05-02"]),
                         "report_time": ["Close", "Close"]})
    assert [d for d, _t in real_reports_as_of(hist, END, after_close_cutoff=True)] == [
        pd.Timestamp("2025-02-03")]
    assert len(real_reports_as_of(hist, END)) == 2


# ── a real scan: the canary at a date with an after-close report ─────────

def _report_day() -> pd.Timestamp:
    """A session on which T00 reported after the close, with sessions after it."""
    from .test_v9_backtest import _earnings
    eh = _earnings()
    days = set(DAYS[:-20])
    for rd in eh.loc[eh["ticker"] == EARN[0], "report_date"]:
        if rd in days and rd >= DAYS[300]:
            return rd
    raise AssertionError("no T00 report on a session")


def _truncate_at_close(src: Path, dst: Path, d) -> None:
    """The world as of d's CLOSE: `_truncate` (nothing after d), minus the
    reports dated d that came after the open, and a calendar that cannot
    name d as a past report."""
    _truncate(src, dst, d)
    D = pd.Timestamp(d)
    eh = pd.read_parquet(dst / "earnings_history.parquet")
    late = (eh["report_date"] == D) & (eh["report_time"].astype(str).str.lower() != "open")
    eh[~late].to_parquet(dst / "earnings_history.parquet", index=False)
    cal = pd.read_parquet(dst / "earnings_dates.parquet")
    for c in ("last_earnings", "next_earnings"):
        cal.loc[cal[c] == D, c] = pd.NaT
    cal.to_parquet(dst / "earnings_dates.parquet", index=False)


def test_a_past_end_on_an_after_close_report_needs_nothing_after_the_close(store, tmp_path):
    d = _report_day().date()
    spec = _wide()
    full = _scan(_variant(spec), d)
    t00 = full.loc[full["symbol"] == EARN[0]]
    assert len(t00) == 1
    assert t00["days_since_er"].iloc[0] > 0, "the report after the close is not counted"
    with _Swap(tmp_path / "close") as root:
        _truncate_at_close(store, root, d)
        cut = _scan(_variant(spec), d)
    pd.testing.assert_frame_equal(full, cut, check_dtype=False)


def test_a_live_end_counts_tonights_report(store, tmp_path):
    """The store ends at d (no bar after it): End is the newest bar, so the
    report filed after tonight's close is already counted."""
    d = _report_day().date()
    with _Swap(tmp_path / "live") as root:
        _truncate(store, root, d)
        live = _scan(_variant(_wide()), d)
    t00 = live.loc[live["symbol"] == EARN[0]]
    assert len(t00) == 1 and t00["days_since_er"].iloc[0] == 0
