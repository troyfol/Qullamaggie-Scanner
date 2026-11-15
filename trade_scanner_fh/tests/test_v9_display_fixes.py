"""v9.0.0 Phase 2c — two display fixes that change scan output:

* README open issue 13: when the calendar's last report (as of End) is a
  whole quarter newer than every captured quarter, Last Report Date shows the
  calendar's date and the current-quarter values are blank — in the row, so
  the funnel and the Display Only flags agree with the table.
* RS vs Sector in Display Only: the scan now loads the sector map for it (it
  checked only the Filter toggle, so the column was always empty).
"""
from __future__ import annotations

import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

_PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
if str(_PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT))

from trade_scanner_fh import config, data_engine  # noqa: E402
from trade_scanner_fh import scanner as S  # noqa: E402
from trade_scanner_fh.gui import widgets as W  # noqa: E402

T = pd.Timestamp
HIST = pd.DataFrame({
    "period_ending": pd.to_datetime(["2026-03-01", "2025-12-01", "2025-09-01"]),
    "report_date": pd.to_datetime(["2026-05-05", "2026-02-10", "2025-11-04"]),
    "reported_eps": [1.0, 0.9, 0.8], "surprise_eps": 0.1, "surprise_eps_pct": 5.0,
    "yoy_eps_pct": [40.0, 30.0, 20.0], "reported_rev": 100.0, "surprise_rev": 1.0,
    "surprise_rev_pct": 1.0, "yoy_rev_pct": np.nan,
})
CURRENT = ("reported_eps", "surprise_eps_pct", "yoy_eps_pct", "reported_rev")


def _row(tmp_path, monkeypatch, calendar, end="2026-09-18", **kw):
    days = pd.bdate_range("2026-01-02", "2026-09-18")
    ohlcv = pd.DataFrame({"Open": 10.0, "High": 10.5, "Low": 9.5,
                          "Close": 10.0, "Volume": 1e6}, index=days)
    ohlcv.index.name = "Date"
    monkeypatch.setattr(data_engine.config, "PARQUET_DIR", tmp_path)
    data_engine.clear_ohlcv_cache()
    ohlcv.to_parquet(tmp_path / "TKR.parquet")
    p = _only(S.ScanParams(start_date=(T(end) - pd.Timedelta(days=21)).date(),
                           end_date=T(end).date(), **kw), kw)
    return S._compute_ticker("TKR", p, earnings_history_lookup={"TKR": HIST},
                             earnings_lookup={"TKR": calendar})


def _only(p, kw):
    """Turn off every family the defaults enable, except those in `kw`."""
    for f in S.ScanParams.__dataclass_fields__:
        if f.endswith("_enabled") and getattr(p, f) and f not in kw:
            setattr(p, f, False)
    return p


DISPLAY = {f"{k}_display_only": True for k in CURRENT}


def test_a_reported_but_uncaptured_quarter_blanks_the_current_columns(tmp_path, monkeypatch):
    """Calendar: reported 2026-08-06; newest captured quarter: 2026-05-05."""
    row = _row(tmp_path, monkeypatch, (T("2026-08-06"), T("2026-11-05")), **DISPLAY)
    assert row["last_report_date"] == T("2026-08-06")
    for k in CURRENT:
        assert pd.isna(row[k]), k
    assert row["_last_report_uncaptured"] is True
    assert row["_last_period_ending"] is None
    tip = W.cell_tooltip("reported_eps", row)
    assert "2026-08-06" in tip and "no source" in tip


def test_the_same_report_dated_a_few_days_apart_is_not_a_missing_quarter(tmp_path, monkeypatch):
    row = _row(tmp_path, monkeypatch, (T("2026-05-08"), T("2026-08-06")),
               end="2026-07-31", **DISPLAY)
    assert row["last_report_date"] == T("2026-05-05")
    assert row["reported_eps"] == 1.0
    assert "_last_report_uncaptured" not in row


def test_the_calendar_is_clamped_to_end(tmp_path, monkeypatch):
    """A report after End has not happened yet as of the scan."""
    row = _row(tmp_path, monkeypatch, (T("2026-08-06"), T("2026-11-05")),
               end="2026-07-31", **DISPLAY)
    assert row["last_report_date"] == T("2026-05-05")
    assert row["reported_eps"] == 1.0


def test_threshold_is_the_documented_one():
    assert config.CALENDAR_FALLBACK_MIN_DAYS == 30


def test_the_funnel_sees_the_blank_too(tmp_path, monkeypatch):
    """Filter mode reads the same row values: invariant 6 holds."""
    row = _row(tmp_path, monkeypatch, (T("2026-08-06"), T("2026-11-05")),
               reported_eps_enabled=True, reported_eps_min=0.5)
    assert pd.isna(row["reported_eps"])
    p = S.ScanParams(reported_eps_enabled=True, reported_eps_min=0.5)
    flagged = S._compute_display_only_fails(
        S.ScanParams(reported_eps_display_only=True, reported_eps_min=0.5), row)
    stage = dict(S._build_filter_stages(p))
    one = pd.DataFrame([row])
    passed = bool(stage[next(n for n in stage if "EPS" in n)](one).iloc[0])
    assert passed == ("reported_eps" not in flagged)


def test_current_quarter_families_now_load_the_calendar():
    assert S._needs_earnings_dates([S.ScanParams(reported_eps_display_only=True)])
    assert S._needs_earnings_dates([S.ScanParams(surprise_rev_pct_enabled=True)])
    assert not S._needs_earnings_dates([S.ScanParams()])


# ── RS vs Sector in Display Only ──────────────────────────────────────────

def test_display_only_rs_sector_loads_the_sector_map():
    assert S._needs_sector([S.ScanParams(rs_sector_display_only=True)])
    assert S._needs_sector([S.ScanParams(rs_sector_enabled=True)])
    assert not S._needs_sector([S.ScanParams()])


def test_display_only_rs_sector_gets_a_value_end_to_end(tmp_path, monkeypatch):
    """Through build_scan_context, which is where the gate was."""
    monkeypatch.setattr(config, "DATA_DIR", tmp_path)
    monkeypatch.setattr(config, "PARQUET_DIR", tmp_path / "ohlcv")
    monkeypatch.setattr(config, "SECTOR_MAP_PARQUET", tmp_path / "sector_map.parquet")
    (tmp_path / "ohlcv").mkdir()
    data_engine.clear_ohlcv_cache()
    days = pd.bdate_range("2025-06-02", "2026-09-18")
    for sym, drift in (("TKR", 0.002), ("XLK", 0.001), ("SPY", 0.0005), ("ONEQ", 0.0005)):
        close = 50 * np.cumprod(np.full(len(days), 1 + drift))
        df = pd.DataFrame({"Open": close, "High": close, "Low": close,
                           "Close": close, "Volume": 1e6}, index=days)
        df.index.name = "Date"
        df.to_parquet(tmp_path / "ohlcv" / f"{sym}.parquet")
    pd.DataFrame({"ticker": ["TKR"], "sector": ["Technology"],
                  "sector_etf": ["XLK"]}).to_parquet(config.SECTOR_MAP_PARQUET)
    p = _only(S.ScanParams(start_date=T("2026-08-03").date(),
                           end_date=T("2026-09-18").date(),
                           rs_sector_display_only=True), {})
    ctx = S.build_scan_context([p])
    assert ctx.sector_lookup.get("TKR") == "XLK"
    res = S.run_scan(["TKR"], p, context=ctx)
    val = res.results_df.set_index("symbol")
    assert pd.notna(val.loc["TKR", "rs_sector"]) and val.loc["TKR", "rs_sector"] > 1.0
