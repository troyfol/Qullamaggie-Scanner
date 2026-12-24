"""9.7.1: price history is never thrown away, and a weekly sweep is a full one.

BUG-9.7.0-01: once a ticker stops trading or changes its symbol, Yahoo serves
only its last day or so. The gap repair and the re-download after a split or
dividend wrote that over years of prices (OGN: 1,255 days -> 1).
BUG-9.7.0-02: a sweep is due by the calendar day but took only tickers older
than 7 x 24 hours, so one that began at the same hour as the week before found
its own rows too young, fetched next to nothing, and counted as done.
"""
from __future__ import annotations

import os
import time
import types
from datetime import date, datetime, timedelta

import numpy as np
import pandas as pd
import pytest

from trade_scanner_fh import config, data_engine
from trade_scanner_fh import finviz_snapshot as FS
from trade_scanner_fh import ohlcv_update as OU
from trade_scanner_fh import refresh as R
from trade_scanner_fh import refresh_state as RST
from trade_scanner_fh import revisions_store as RVS
from trade_scanner_fh import revisions_sweep as RSW
from trade_scanner_fh.data_engine import ScrapeResult
from trade_scanner_fh.gui import main_window as mw_mod

from .test_v801_ohlcv_health import TZ, _frame, _read, store  # noqa: F401  (fixture)
from .test_v802_ticker_input import _scripted_dialog, win  # noqa: F401  (fixture)

D14, D15, D17 = date(2026, 12, 14), date(2026, 12, 15), date(2026, 12, 17)
YEAR = list(pd.bdate_range("2025-12-01", "2026-12-14"))


def _bytes(tmp_path, sym="T"):
    return (tmp_path / f"{sym}.parquet").read_bytes()


def _yahoo(monkeypatch, *, days, close=100.0, splits=(), dividends=(), tail_days=None, nulls=()):
    """`days` is what a FULL request gets; `tail_days` what the update's own
    short request gets (default: the same days). Returns the starts asked for."""
    asked = []

    def fake(symbol, start, end):
        asked.append(start)
        full = pd.Timestamp(start) < pd.Timestamp("2023-01-01")
        use = days if full or tail_days is None else tail_days
        sel = [d for d in use if pd.Timestamp(d) >= pd.Timestamp(start)]
        df = _frame(sel, close=close, nulls=[n for n in nulls if n in sel]) if sel else pd.DataFrame()
        for col, events in (("Stock Splits", splits), ("Dividends", dividends)):
            for day, value in events:
                if len(df) and pd.Timestamp(day) in [pd.Timestamp(d) for d in sel]:
                    df.loc[pd.Timestamp(day).tz_localize(TZ), col] = value
        return df
    monkeypatch.setattr(data_engine, "_download_raw", fake)
    return asked


# ======================================================================
# The gap repair / a manual rebuild
# ======================================================================

def test_a_one_day_answer_does_not_replace_the_history(store, monkeypatch, tmp_path, caplog):
    """OGN, 2026-12-15: 1,255 cached days, Yahoo sent the last one."""
    store(dates=YEAR)
    before = _bytes(tmp_path)
    _yahoo(monkeypatch, days=[pd.Timestamp(D14)])
    res = data_engine.rebuild_ticker("T")
    assert res.history_kept and res.status == "no_data" and res.rows_received == 0
    assert _bytes(tmp_path) == before
    assert not list(tmp_path.glob("*.rebuild_bak"))
    assert f"Yahoo sent 1 of the {len(YEAR)} cached days" in res.error_msg
    assert "Yahoo sent 1 of" in caplog.text


@pytest.mark.parametrize("answer, kept", [
    (YEAR, False),                                       # the whole history again
    (YEAR[:200] + YEAR[210:], False),                    # a few days fewer: a normal repair
    (YEAR[-8:], True),                                   # starts late (CIMG: 1,319 -> 8)
    (YEAR[:1] + YEAR[-40:], True),                       # starts right, the middle missing
    (YEAR[:30], True),                                   # stops early
    ([d + pd.Timedelta(days=385) for d in YEAR], True),  # as many days, all after the cache
])
def test_how_much_may_be_missing(store, monkeypatch, tmp_path, answer, kept):
    store(dates=YEAR)
    _yahoo(monkeypatch, days=answer, close=103.0)
    res = data_engine.rebuild_ticker("T")
    assert res.history_kept is kept and (res.status == "ok") is not kept
    assert _read(tmp_path)["Close"].iloc[-1] == (100.0 if kept else 103.0)


def test_empty_prices_do_not_count_as_history(store, monkeypatch, tmp_path):
    """A bad spell at Yahoo: every day is there, most without a price."""
    store(dates=YEAR)
    _yahoo(monkeypatch, days=YEAR, nulls=YEAR[10:])
    assert data_engine.rebuild_ticker("T").history_kept
    assert _read(tmp_path)["Close"].notna().all()


def test_days_with_impossible_prices_are_no_history(store, monkeypatch, tmp_path):
    """NFE, 2026-12-14: 326 cached closes were negative (a fault at Yahoo). The
    repair dropped them and got the rest right; that must stay possible."""
    store(dates=YEAR)
    p = tmp_path / "T.parquet"
    df = pd.read_parquet(p)
    df.iloc[:80, df.columns.get_loc("Close")] = -18.0
    df.to_parquet(p)
    _yahoo(monkeypatch, days=YEAR[80:], close=103.0)
    res = data_engine.rebuild_ticker("T")
    assert res.status == "ok" and not res.history_kept
    assert len(_read(tmp_path)) == len(YEAR) - 80 and (_read(tmp_path)["Close"] > 0).all()


def test_the_trim_to_the_history_window_is_not_a_loss(store, monkeypatch, tmp_path):
    """A cache older than the window (1,332 days) shrinks to it at a full pull."""
    monkeypatch.setattr(config, "OHLCV_HISTORY_YEARS", 1)
    today = pd.Timestamp(datetime.now().date())
    cached = list(pd.bdate_range(today - pd.Timedelta(days=900), today - pd.Timedelta(days=1)))
    window = [d for d in cached if d >= today - pd.Timedelta(days=365)]
    store(dates=cached)
    monkeypatch.setattr(data_engine, "_download_raw", lambda s, a, b: _frame(window, close=103.0))
    res = data_engine.rebuild_ticker("T")
    assert res.status == "ok" and not res.history_kept
    assert len(_read(tmp_path)) == len(window)


def test_a_few_days_old_listing_is_still_replaced(store, monkeypatch, tmp_path):
    store(dates=YEAR[-4:])
    _yahoo(monkeypatch, days=YEAR[-1:], close=103.0)
    assert data_engine.rebuild_ticker("T").status == "ok"
    assert len(_read(tmp_path)) == 1


def test_an_unreadable_cache_can_still_be_rebuilt(monkeypatch, tmp_path):
    monkeypatch.setattr(config, "PARQUET_DIR", tmp_path)
    (tmp_path / "T.parquet").write_bytes(b"not a parquet file")
    _yahoo(monkeypatch, days=YEAR[-3:])
    assert data_engine.rebuild_ticker("T").status == "ok"
    assert len(_read(tmp_path)) == 3


# ======================================================================
# A split or dividend (the update's own full re-download)
# ======================================================================

NEXT = [pd.Timestamp(D15), pd.Timestamp("2026-12-16"), pd.Timestamp(D17)]


def test_a_split_keeps_the_history_on_the_new_price_basis(store, monkeypatch, tmp_path):
    """FULC, 2026-12-15: 1,314 days -> 2. The days both answers have give the
    factor, so the series is continuous and nothing is lost."""
    store(dates=YEAR, close=100.0)
    _yahoo(monkeypatch, days=YEAR[-1:] + NEXT, close=50.0, splits=[(D15, 2.0)])
    res = data_engine.download_one("T")
    out = _read(tmp_path)
    assert res.status == "ok" and res.history_kept
    assert len(out) == len(YEAR) + 3 and (out["Close"] == 50.0).all()
    assert out["High"].iloc[0] == pytest.approx(50.5) and out["Low"].iloc[0] == pytest.approx(49.5)
    assert out["Volume"].iloc[0] == 2_000_000.0, "twice the shares at half the price"
    assert out["Volume"].iloc[-1] == 1_000_000.0
    assert out.loc[pd.Timestamp(D15), "Stock Splits"] == 2.0


def test_a_reverse_split_and_a_dividend(store, monkeypatch, tmp_path):
    store("REV", dates=YEAR, close=2.0)
    _yahoo(monkeypatch, days=YEAR[-1:] + NEXT, close=20.0, splits=[(D15, 0.1)])
    assert data_engine.download_one("REV").history_kept
    out = _read(tmp_path, "REV")
    assert out["Close"].iloc[0] == pytest.approx(20.0) and out["Volume"].iloc[0] == 100_000.0
    store("DIV", dates=YEAR, close=100.0)
    _yahoo(monkeypatch, days=YEAR[-2:] + NEXT, close=98.0, dividends=[(D15, 2.0)])
    assert data_engine.download_one("DIV").history_kept
    out = _read(tmp_path, "DIV")
    assert out["Close"].iloc[0] == pytest.approx(98.0)
    assert out["Volume"].iloc[0] == 1_000_000.0, "a dividend doesn't change the share count"


@pytest.mark.parametrize("tail, close", [
    (NEXT, 50.0),                      # no day in common
    (YEAR[-1:] + NEXT, 93.0),          # the common day doesn't fit a 2-for-1 split
    (YEAR[-1:] + NEXT, 12.0),
])
def test_without_a_sure_factor_nothing_is_written(store, monkeypatch, tmp_path, tail, close):
    store(dates=YEAR, close=100.0)
    before = _bytes(tmp_path)
    _yahoo(monkeypatch, days=tail, close=close, splits=[(D15, 2.0)])
    res = data_engine.download_one("T")
    assert res.history_kept and res.status == "no_data" and "cached days" in res.error_msg
    assert _bytes(tmp_path) == before


def test_days_that_disagree_give_no_factor():
    old, new = _frame(YEAR[-3:], close=100.0), _frame(YEAR[-3:], close=50.0)
    assert data_engine._rescale_to(old, new, 2.0)["Close"].iloc[0] == 50.0
    new.iloc[0, new.columns.get_loc("Close")] = 60.0
    assert data_engine._rescale_to(old, new, 2.0) is None
    new["Close"] = np.nan
    assert data_engine._rescale_to(old, new, 2.0) is None


def test_a_normal_split_still_takes_yahoos_own_history(store, monkeypatch, tmp_path):
    store(dates=YEAR, close=100.0)
    _yahoo(monkeypatch, days=YEAR + NEXT, close=51.0, splits=[(D15, 2.0)])
    res = data_engine.download_one("T")
    assert res.status == "ok" and not res.history_kept and not res.was_incremental
    assert (_read(tmp_path)["Close"] == 51.0).all()


# ======================================================================
# What the update and the app say
# ======================================================================

def _update(monkeypatch, tmp_path, results, *, gaps=()):
    monkeypatch.setattr(config, "DATA_DIR", tmp_path)
    monkeypatch.setattr(config, "OHLCV_GAP_CHECK_ENABLED", bool(gaps))
    monkeypatch.setattr(OU, "write_anomaly_report", lambda r: 0)
    monkeypatch.setattr(OU, "target_session", lambda now=None: D15)
    monkeypatch.setattr(OU, "cached_spans", lambda symbols, **k: {
        s: (pd.Timestamp("2026-12-01"), pd.Timestamp("2026-12-12"), 9) for s in symbols})
    monkeypatch.setattr(OU, "reference_sessions", lambda: pd.DatetimeIndex([pd.Timestamp(D15)]))
    monkeypatch.setattr(OU, "find_interior_gaps", lambda *a, **k: {g: 1 for g in gaps})
    monkeypatch.setattr(OU, "select_gap_rebuilds", lambda g, liquidity=None: list(g))
    tried = []
    monkeypatch.setattr(OU, "record_gap_attempts", tried.extend)
    monkeypatch.setattr(OU, "rebuild_ticker", lambda s, through=None: ScrapeResult(
        s, status="no_data", history_kept=True, error_msg="Yahoo sent 1 of the 900 cached days"))

    def many(batch, progress_cb=None, **kw):
        out = [results[s] for s in batch]
        for r in out:
            progress_cb(r)
        return out
    monkeypatch.setattr(OU, "download_many", many)
    lines = []
    upd = OU.OhlcvUpdate(list(results), on_log=lines.append)
    return upd, lines, tried


def test_a_kept_history_is_reported_and_is_no_error(monkeypatch, tmp_path):
    upd, lines, tried = _update(monkeypatch, tmp_path, {
        "GOOD": ScrapeResult("GOOD"),
        "SPLIT": ScrapeResult("SPLIT", history_kept=True),
        "NOBASIS": ScrapeResult("NOBASIS", status="no_data", history_kept=True),
        "DEAD": ScrapeResult("DEAD", status="no_data")}, gaps=["GONE"])
    res = upd.run()
    done = next(ln for ln in lines if ln.startswith("OHLCV update complete"))
    assert "2 updated, 1 errors" in done
    assert "3 ticker(s) kept their price history" in done and "GONE, NOBASIS, SPLIT" in done
    assert upd._failed_tickers == ["DEAD"] and "gap-repaired" not in done
    assert tried == ["GONE"], "not tried again every night"
    assert res is not None


def test_nothing_kept_says_nothing(monkeypatch, tmp_path):
    upd, lines, _ = _update(monkeypatch, tmp_path, {"GOOD": ScrapeResult("GOOD")})
    upd.run()
    assert not any("kept their price history" in ln for ln in lines)


def test_the_manual_rebuild_says_it_left_the_ticker_alone(win, monkeypatch):
    _scripted_dialog(monkeypatch, "AMC")
    said = []
    win.status = types.SimpleNamespace(showMessage=said.append)
    win._ipo_row_count_cache = {}
    monkeypatch.setattr(mw_mod, "rebuild_ticker", lambda s: ScrapeResult(
        s, status="no_data", history_kept=True, error_msg="Yahoo sent 1 of the 900 cached days"))
    win._rebuild_tickers_dialog()
    assert any("AMC: NOT rebuilt" in ln and "1 of the 900" in ln for ln in win._log)
    assert said == ["Rebuild complete: 0 ok, 0 errors, 1 left as they were (Yahoo has less history)"]


# ======================================================================
# The weekly sweeps
# ======================================================================

def test_the_refetch_age_leaves_room_for_the_sweep_itself():
    for every, take in ((config.FINVIZ_SNAPSHOT_STALE_DAYS, config.FINVIZ_SNAPSHOT_REFETCH_DAYS),
                        (config.ESTIMATE_REVISIONS_STALE_DAYS, config.ESTIMATE_REVISIONS_REFETCH_DAYS)):
        assert 1 <= take <= every - 2, "a full round takes most of a day"


def test_a_sweep_at_the_same_hour_a_week_later_takes_everything(monkeypatch, tmp_path):
    """The 2026-12-19 night: the sweep would begin 6 d 23 h 50 min after the
    first row of the one before, which ran for 18 hours."""
    monkeypatch.setattr(config, "FINVIZ_SNAPSHOT_PARQUET", tmp_path / "fv.parquet")
    syms = [f"S{i:02d}" for i in range(19)]
    first = pd.Timestamp.now(tz="UTC") - pd.Timedelta(days=7) + pd.Timedelta(minutes=10)
    FS.merge_rows([{FS.SYMBOL_COL: s, FS.FETCHED_COL: first + pd.Timedelta(hours=i), "pe": 1.0}
                   for i, s in enumerate(syms)])
    FS.merge_rows([{FS.SYMBOL_COL: "SCAV", FS.FETCHED_COL: pd.Timestamp.now(tz="UTC")
                    - pd.Timedelta(days=2), "pe": 1.0}])
    assert FS.stale_symbols(syms + ["SCAV"]) == syms, "and not what the earnings fills just fetched"


def test_the_revisions_sweeps_too(monkeypatch, tmp_path):
    monkeypatch.setattr(config, "DATA_DIR", tmp_path)
    monkeypatch.setattr(config, "ESTIMATE_REVISIONS_DIR", tmp_path / "rev")
    now = time.time()
    for sym, days in (("A", 6.99), ("B", 6.3), ("C", 5.5), ("FRESH", 2)):
        RVS.save(sym, None)
        os.utime(RVS.path_for(sym), (now - days * 86400,) * 2)
    monkeypatch.setattr(RSW, "covered_symbols", lambda: {"A", "B", "C", "FRESH", "GONE"})
    monkeypatch.setattr(R.Run, "universe_symbols", lambda self: ["A", "B", "C", "FRESH"])
    RST.set_stamp(RST.REVISIONS_SWEEP, (datetime.now() - timedelta(days=7)).isoformat())
    took = []
    monkeypatch.setattr(RSW, "run_refresh", lambda syms, **k: took.extend(syms) or {"ok": len(syms)})
    rep = R.run("revisions")
    assert rep["ok"] and took == ["A", "B", "C"], rep

    from trade_scanner_fh.gui import revisions_refresh as RR
    shell = types.SimpleNamespace(_combined_finviz_skip_set=lambda: set(),
                                  _finviz_universe_symbols=lambda: ["A", "B", "C", "FRESH"])
    assert RR.sweep_candidates(shell)[0] == ["A", "B", "C"], "the app takes the same ones"


# ======================================================================
# BUG-9.7.0-03: a stopped refresh
# ======================================================================

def test_a_stopped_refresh_does_not_claim_no_earnings_were_due():
    step = {"name": "earnings", "title": "Earnings smart refresh", "status": "stopped",
            "summary": "not started (stop requested)", "counts": {}}
    assert R._short_step(step) == "earnings stopped"
    assert R._short_step({**step, "status": "ok", "summary": "none due"}) == "earnings none due"
    assert R._short_step({**step, "counts": {"due": 5}}) == "earnings 5 due, 0 filled"
