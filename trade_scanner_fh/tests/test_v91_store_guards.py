"""9.1.0 store guards (both signed off by the owner, 2026-12-04).

1. earnings_history: a row whose quarter ENDS after the day it was reported
   is refused on every save (any source), refused at Finnhub ingest, and the
   ones already stored are removed once at launch - after a dedicated backup
   and with a CSV of every row removed.
2. OHLCV: an incoming bar with a close at or below zero is not written.
   Incoming only: a cached file is never shrunk. No upper bound (a serial
   reverse-splitter's adjusted history is legitimately enormous).
"""
from __future__ import annotations

import logging
from datetime import datetime, timezone

import numpy as np
import pandas as pd
import pytest

from trade_scanner_fh import config, data_engine, earnings_history as eh, finnhub_fill
from trade_scanner_fh.data_engine import clear_ohlcv_cache

from .test_deep_refresh import _seed_existing_parquet
from .test_earnings_history import _row
from .test_finnhub_fill import _hist_record


# ═════════════════════════════════════════════════════════════════════════
# 1. earnings_history
# ═════════════════════════════════════════════════════════════════════════

def _impossible_frame():
    rows = [
        _row("STE", "2026-09-01", "2026-11-04", source="finviz", eps_rep=2.94),
        _row("STE", "2027-06-01", "2026-11-05", source="finnhub", eps_rep=2.94),   # bad
        _row("STLA", "2025-03-01", "2017-10-23", source="finviz", eps_rep=0.28),  # bad
        _row("AAA", "2026-11-01", "2026-11-12", source="zacks"),   # same month: fine
        _row("PRX", "2026-06-01", "2026-06-01", source="finnhub"),  # proxy: equal
        _row("NAT", "2026-06-01", "2026-08-01", source="zacks"),
    ]
    df = pd.DataFrame(rows)
    df.loc[df["ticker"] == "PRX", "report_date_proxy"] = True
    df.loc[df["ticker"] == "NAT", "report_date"] = pd.NaT             # not judged
    return df


def test_the_mask_finds_only_quarters_that_end_after_their_report():
    df = _impossible_frame()
    assert list(eh.impossible_period_mask(df)) == [False, True, True, False, False, False]
    assert not eh.impossible_period_mask(pd.DataFrame()).any()
    assert not eh.impossible_period_mask(df.drop(columns=["report_date"])).any()


def test_every_save_refuses_them(tmp_parquets, caplog):
    with caplog.at_level(logging.INFO, logger="scanner.earnings_history"):
        eh.save_earnings_history(_impossible_frame(), sort=False, dedup=False)
    out = eh.load_earnings_history()
    kept = set(zip(out["ticker"], out["period_ending"].dt.strftime("%Y-%m")))
    assert ("STE", "2027-06") not in kept and ("STLA", "2025-03") not in kept
    assert {("STE", "2026-09"), ("AAA", "2026-11"), ("PRX", "2026-06"),
            ("NAT", "2026-06")} <= kept
    assert "refused 2 row(s)" in caplog.text and "STE 2027-06-01 (reported 2026-11-05)" \
        in caplog.text
    # The canonical (sorted, deduped) save refuses them too.
    eh.save_earnings_history(_impossible_frame(), sort=True, dedup=True)
    assert not eh.impossible_period_mask(eh.load_earnings_history()).any()


def _write_raw(df):
    """Put rows on disk WITHOUT the save guard (a store written by 9.0.0)."""
    config.atomic_write_parquet(df, config.EARNINGS_HISTORY_PARQUET,
                                engine="pyarrow", index=False)


def test_the_one_time_pass_backs_up_lists_removes_and_stamps(tmp_parquets, caplog):
    df = _impossible_frame()
    df["yoy_eps_pct"] = np.nan
    df["yoy_rev_pct"] = np.nan
    _write_raw(df)
    before = config.EARNINGS_HISTORY_PARQUET.read_bytes()
    with caplog.at_level(logging.INFO, logger="scanner.earnings_history"):
        assert eh.migrate_drop_impossible_periods() == 2
    backup = config.DATA_DIR / eh.IMPOSSIBLE_PERIODS_BACKUP_NAME
    assert backup.read_bytes() == before, "the backup is the store as it was"
    listed = pd.read_csv(config.DATA_DIR / eh.IMPOSSIBLE_PERIODS_CSV_NAME)
    assert sorted(listed["ticker"]) == ["STE", "STLA"]
    assert sorted(listed["source"]) == ["finnhub", "finviz"]
    out = eh.load_earnings_history()
    assert len(out) == len(df) - 2 and not eh.impossible_period_mask(out).any()
    assert eh._impossible_periods_flag_path().exists()
    assert "removed 2 row(s)" in caplog.text and "finnhub 1, finviz 1" in caplog.text
    # Stamped: never again, and the backup is never overwritten.
    _write_raw(df)
    assert eh.migrate_drop_impossible_periods() == 0
    assert backup.read_bytes() == before
    assert eh.migrate_drop_impossible_periods(force=True) == 2
    assert backup.read_bytes() == before


def test_the_pass_recomputes_yoy_around_a_removed_row(tmp_parquets):
    rows = [_row("Q", "2025-09-01", "2025-11-01", eps_rep=1.0),
            _row("Q", "2026-09-01", "2026-11-01", eps_rep=2.0),
            _row("Q", "2027-09-01", "2026-11-02", eps_rep=9.0, source="finnhub")]
    _write_raw(eh.compute_yoy_columns(pd.DataFrame(rows)))
    eh.migrate_drop_impossible_periods()
    out = eh.load_earnings_history().sort_values("period_ending")
    assert list(out["period_ending"].dt.year) == [2025, 2026]
    assert out["yoy_eps_pct"].iloc[-1] == pytest.approx(100.0)


def test_the_pass_leaves_other_tickers_yoy_alone(tmp_parquets):
    """Stored YoY can be stale (scans recompute it); the pass must not
    rewrite it for tickers it did not touch."""
    rows = [_row("Q", "2025-09-01", "2025-11-01", eps_rep=1.0),
            _row("Q", "2026-09-01", "2026-11-01", eps_rep=2.0),
            _row("Q", "2027-09-01", "2026-11-02", eps_rep=9.0, source="finnhub"),
            _row("Z", "2025-09-01", "2025-11-01", eps_rep=1.0),
            _row("Z", "2026-09-01", "2026-11-01", eps_rep=3.0)]
    df = eh.compute_yoy_columns(pd.DataFrame(rows))
    df.loc[df["ticker"] == "Z", "yoy_eps_pct"] = 12345.0          # stale on disk
    _write_raw(df)
    eh.migrate_drop_impossible_periods()
    out = eh.load_earnings_history()
    assert (out.loc[out["ticker"] == "Z", "yoy_eps_pct"] == 12345.0).all()


def test_nothing_to_remove_stamps_without_a_backup(tmp_parquets):
    _write_raw(pd.DataFrame([_row("A", "2026-06-01", "2026-08-01")]))
    assert eh.migrate_drop_impossible_periods() == 0
    assert eh._impossible_periods_flag_path().exists()
    assert not (config.DATA_DIR / eh.IMPOSSIBLE_PERIODS_BACKUP_NAME).exists()


def test_no_readable_history_is_not_stamped(tmp_parquets):
    assert eh.migrate_drop_impossible_periods() == 0
    assert not eh._impossible_periods_flag_path().exists()


def test_the_app_runs_the_pass_at_launch():
    import inspect
    from trade_scanner_fh import startup_passes
    from trade_scanner_fh.gui import main_window as mw
    # 9.4.0: the passes live in startup_passes (the daily refresh runs them
    # too); main() calls them after taking the one-copy guard.
    src = inspect.getsource(mw.main)
    assert src.index("single_instance.acquire") < src.index("startup_passes.post_schema_passes")
    passes = inspect.getsource(startup_passes.post_schema_passes)
    assert "migrate_drop_impossible_periods" in passes
    assert passes.index("migrate_drop_impossible_periods") < \
        passes.index("migrate_sanitize_absurd_eps()")


# ── Finnhub ingest ────────────────────────────────────────────────────────

def _to_row(rec, cal, now=None):
    now = now or datetime(2026, 12, 4, 12, 0)
    return finnhub_fill._record_to_history_dict(
        rec, queried_symbol="STE", calendar_lookup=cal,
        cutoff=pd.Timestamp("2020-01-01"), now=now)


def test_finnhub_refuses_a_quarter_that_ends_after_its_announcement():
    cal = {(2027, 2): pd.Timestamp("2026-11-05")}
    bad = _hist_record("2027-06-30", year=2027, quarter=2, actual=2.94, symbol="STE")
    assert _to_row(bad, cal) is None
    fixed = _hist_record("2026-09-30", year=2027, quarter=2, actual=2.94, symbol="STE")
    row = _to_row(fixed, cal)
    assert row["period_ending"] == pd.Timestamp("2026-09-01")
    assert row["report_date"] == pd.Timestamp("2026-11-05")
    # The live DDS case: the period's month has begun (so it is not in the
    # future), but it still ends after the announcement - only the
    # announcement rule can refuse it.
    dds = _hist_record("2026-12-31", year=2026, quarter=4, actual=8.41, symbol="DDS")
    assert _to_row(dds, {(2026, 4): pd.Timestamp("2026-11-12")},
                   now=datetime(2026, 12, 4, 12, 0)) is None


def test_finnhub_without_a_date_refuses_a_future_quarter_and_keeps_a_past_one():
    future = _hist_record("2027-03-31", year=2027, quarter=1, actual=0.5, symbol="STE")
    assert _to_row(future, {}) is None
    past = _hist_record("2026-06-30", year=2026, quarter=2, actual=0.5, symbol="STE")
    row = _to_row(past, {})
    assert row["report_date_proxy"] is True
    aware = datetime(2026, 12, 4, 12, 0, tzinfo=timezone.utc)
    assert _to_row(past, {}, now=aware) is not None
    assert _to_row(future, {}, now=aware) is None


# ═════════════════════════════════════════════════════════════════════════
# 2. OHLCV: closes at or below zero
# ═════════════════════════════════════════════════════════════════════════

def _bars(idx, closes):
    closes = list(closes)
    return pd.DataFrame({"Open": closes, "High": closes, "Low": closes, "Close": closes,
                         "Volume": [1_000_000] * len(closes),
                         "Stock Splits": [0.0] * len(closes)}, index=idx)


def test_a_full_pull_never_writes_a_close_at_or_below_zero(tmp_path, monkeypatch):
    monkeypatch.setattr(data_engine.config, "PARQUET_DIR", tmp_path)
    clear_ohlcv_cache()
    idx = pd.date_range("2025-01-01", periods=6, freq="B")
    monkeypatch.setattr(data_engine, "_download_raw",
                        lambda s, a, b: _bars(idx, [5.0, -3.0, 0.0, np.nan, 4e15, 6.0]))
    res = data_engine.download_one("JUNK")
    assert res.status == "ok" and res.nonpositive_bars_refused == 2
    out = pd.read_parquet(tmp_path / "JUNK.parquet")
    assert len(out) == 4
    assert out["Close"].isna().sum() == 1, "a null close is not judged here"
    assert (out["Close"].dropna() > 0).all()
    assert out["Close"].max() == pytest.approx(4e15, rel=1e-6), "no upper bound"


def test_an_all_nonpositive_full_pull_is_no_data(tmp_path, monkeypatch):
    monkeypatch.setattr(data_engine.config, "PARQUET_DIR", tmp_path)
    clear_ohlcv_cache()
    idx = pd.date_range("2025-01-01", periods=3, freq="B")
    monkeypatch.setattr(data_engine, "_download_raw",
                        lambda s, a, b: _bars(idx, [-1.0, 0.0, -2.0]))
    res = data_engine.download_one("NEG")
    assert res.status == "no_data" and not (tmp_path / "NEG.parquet").exists()


def test_an_update_drops_new_bad_bars_but_never_shrinks_the_file(tmp_path, monkeypatch):
    monkeypatch.setattr(data_engine.config, "PARQUET_DIR", tmp_path)
    clear_ohlcv_cache()
    seeded = _seed_existing_parquet(tmp_path, "OLD", n=40)
    seeded.iloc[10, seeded.columns.get_loc("Close")] = -7.0      # already on disk
    seeded.to_parquet(tmp_path / "OLD.parquet")
    clear_ohlcv_cache()
    new_idx = pd.date_range(seeded.index[-1] + pd.offsets.BDay(1), periods=3, freq="B")
    monkeypatch.setattr(data_engine, "_download_raw",
                        lambda s, a, b: _bars(new_idx, [101.0, -1.0, 102.0]))
    res = data_engine.download_one("OLD")
    assert res.status == "ok" and res.nonpositive_bars_refused == 1
    out = pd.read_parquet(tmp_path / "OLD.parquet")
    assert len(out) == 42, "40 cached + 2 new; the -1 bar not written"
    assert (out["Close"] == -7.0).sum() == 1, "a cached bar is never removed by this"


def test_the_update_message_reports_them():
    from trade_scanner_fh.gui import workers as W
    w = W.UpdateWorker(["A", "B"])
    w._results = [data_engine.ScrapeResult("A", nonpositive_bars_refused=3),
                  data_engine.ScrapeResult("B")]
    lines = []
    w.log_msg.connect(lines.append)
    w._repair_interior_gaps = lambda: 0
    w._report_last_bar_health = lambda: None
    w._update_suspect_sessions = lambda h: None
    w._finish(2, 0)
    assert any("3 bar(s) with a close <= 0 not written (1 ticker(s))" in ln for ln in lines)
