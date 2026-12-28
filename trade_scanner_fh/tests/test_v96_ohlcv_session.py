"""9.6.0: the null-bar check and what the OHLCV update writes (BUG-9.5.0-01).

* 2026-12-15: the nightly update (00:00-02:03 ET on 12-16) saved 12-15 with no
  prices for 99% of the store, and the check stayed silent: it judged the
  NEWEST date of the run, and five tickers going ex-dividend on 12-16 had come
  back with a price-less row dated 12-16 ("5 of 5", under the 100 minimum).
  Now it judges the session the update aimed for, and the update does not
  write rows dated after it (they also made those tickers look current).
* The check's healthy line was only logged at INFO, which a refresh silences;
  it is emitted now, so the refresh log carries it.
* The re-sent bar guard's volume test kept a null-priced cached bar against a
  priced re-send whose (settled) volume was >10% lower: 89 tickers' 12-15 bars
  stuck. It now protects only a cached bar that has a Close.
"""
from __future__ import annotations

from datetime import date, datetime
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd
import pytest

from trade_scanner_fh import config, data_engine
from trade_scanner_fh import ohlcv_update as OU
from trade_scanner_fh import refresh as R
from trade_scanner_fh.data_engine import ScrapeResult, summarize_last_bar_health

from .test_v801_ohlcv_health import TZ, _frame, _read, store  # noqa: F401  (fixture)
from .test_v94_refresh_engine import FakeUpdate, world  # noqa: F401  (fixture)

ET = ZoneInfo("America/New_York")
D15, D16, D17 = date(2026, 12, 15), date(2026, 12, 16), date(2026, 12, 17)


def _provider(monkeypatch, *, days, close=103.0, volume=1_000_000.0, nulls=(),
              dividend_on=None, split_on=None):
    """Stub `_download_raw`: the given days from the requested start, `nulls`
    with null prices, an action column filled on its day."""
    calls = []

    def fake(symbol, start, end):
        calls.append((symbol, start))
        sel = [d for d in days if pd.Timestamp(d) >= pd.Timestamp(start)]
        df = _frame(sel, close=close, volume=volume, nulls=nulls)
        for col, day in (("Dividends", dividend_on), ("Stock Splits", split_on)):
            if day is not None:
                df.loc[pd.Timestamp(day).tz_localize(TZ), col] = 0.41 if col == "Dividends" else 2.0
        return df
    monkeypatch.setattr(data_engine, "_download_raw", fake)
    return calls


# ======================================================================
# The re-sent bar guard: a null cached bar is repaired whatever the volume
# ======================================================================

def test_a_null_cached_bar_loses_to_a_priced_resend_with_lower_volume(store, monkeypatch, tmp_path):
    """The 89 stuck 2026-12-15 bars: cached prices empty, volume 1,000,000;
    the settled re-send is priced but its volume is >10% lower."""
    days = list(pd.bdate_range("2026-12-01", "2026-12-16"))
    store(dates=list(pd.bdate_range("2026-12-01", "2026-12-15")), nulls=["2026-12-15"])
    _provider(monkeypatch, days=days, close=103.0, volume=500_000.0)
    res = data_engine.download_one("T")
    assert res.status == "ok"
    bar = _read(tmp_path).loc[pd.Timestamp(D15)]
    assert bar["Close"] == 103.0 and bar["Volume"] == 500_000.0


def test_a_priced_cached_bar_still_beats_a_lower_volume_resend(store, monkeypatch, tmp_path):
    """The guard's own reason stays: settled volume is revised up, not down."""
    days = list(pd.bdate_range("2026-12-01", "2026-12-16"))
    store(dates=list(pd.bdate_range("2026-12-01", "2026-12-15")))
    _provider(monkeypatch, days=days, close=100.05, volume=500_000.0)
    data_engine.download_one("T")
    bar = _read(tmp_path).loc[pd.Timestamp(D15)]
    assert bar["Close"] == 100.0 and bar["Volume"] == 1_000_000.0


def test_the_guard_function_directly():
    idx = pd.DatetimeIndex([pd.Timestamp("2026-12-15", tz=TZ)])
    old = pd.DataFrame({"Close": [np.nan], "Volume": [1_000_000.0]}, index=idx)
    new = pd.DataFrame({"Close": [103.0], "Volume": [100.0]}, index=idx)
    assert len(data_engine._reject_conflicting_bars("T", old, new)) == 1
    old2 = old.assign(Close=[100.0])
    assert len(data_engine._reject_conflicting_bars("T", old2, new)) == 0


# ======================================================================
# Nothing written after the session the update aimed for
# ======================================================================

def test_a_stray_next_day_row_is_not_written(store, monkeypatch, tmp_path):
    """TDS-PU on 2026-12-16 at 01:59: a dividend row for the day that had not
    traded yet. Its split/dividend check still re-anchors the whole history."""
    store(dates=list(pd.bdate_range("2026-12-01", "2026-12-14")))
    days = list(pd.bdate_range("2026-12-01", "2026-12-16"))
    calls = _provider(monkeypatch, days=days, nulls=["2026-12-16"], dividend_on="2026-12-16")
    res = data_engine.download_one("T", through=D15)
    assert res.status == "ok" and res.future_bars_dropped == 1
    df = _read(tmp_path)
    assert df.index.max() == pd.Timestamp(D15)
    assert res.last_bar_date == pd.Timestamp(D15) and not res.last_bar_nan
    assert len(calls) == 2, "the dividend still triggers the full re-download"


def test_a_split_on_the_next_day_still_re_anchors(store, monkeypatch, tmp_path):
    """MEGL on 2026-12-17 at 00:56."""
    store(dates=list(pd.bdate_range("2026-12-01", "2026-12-15")))
    days = list(pd.bdate_range("2026-12-01", "2026-12-17"))
    calls = _provider(monkeypatch, days=days, nulls=["2026-12-17"], split_on="2026-12-17")
    res = data_engine.download_one("T", through=D16)
    assert len(calls) == 2 and res.future_bars_dropped == 1
    assert _read(tmp_path).index.max() == pd.Timestamp(D16)


def test_without_through_the_row_is_written_as_before(store, monkeypatch, tmp_path):
    """A plain call (and the deep refresh) keeps what the provider sent."""
    store(dates=list(pd.bdate_range("2026-12-01", "2026-12-14")))
    _provider(monkeypatch, days=list(pd.bdate_range("2026-12-01", "2026-12-16")),
              nulls=["2026-12-16"])
    res = data_engine.download_one("T")
    assert res.future_bars_dropped == 0
    assert _read(tmp_path).index.max() == pd.Timestamp(D16)


def test_a_full_pull_is_capped_too(monkeypatch, tmp_path):
    monkeypatch.setattr(config, "PARQUET_DIR", tmp_path)
    data_engine.clear_ohlcv_cache()
    _provider(monkeypatch, days=list(pd.bdate_range("2026-12-01", "2026-12-16")),
              nulls=["2026-12-16"])
    res = data_engine.download_one("NEW", through=D15)
    assert res.status == "ok" and res.future_bars_dropped == 1
    assert _read(tmp_path, "NEW").index.max() == pd.Timestamp(D15)


def test_a_cache_that_vanished_mid_update_is_capped_too(monkeypatch, tmp_path):
    """The re-pull when the file disappeared between the date read and the
    merge (a concurrent rebuild, antivirus)."""
    monkeypatch.setattr(config, "PARQUET_DIR", tmp_path)
    data_engine.clear_ohlcv_cache()
    monkeypatch.setattr(data_engine, "_last_cached_date", lambda sym: pd.Timestamp("2026-12-12"))
    _provider(monkeypatch, days=list(pd.bdate_range("2026-12-01", "2026-12-16")),
              nulls=["2026-12-16"])
    res = data_engine.download_one("GONE", through=D15)
    assert res.status == "ok" and res.future_bars_dropped == 1
    assert _read(tmp_path, "GONE").index.max() == pd.Timestamp(D15)


def test_only_a_stray_row_leaves_the_file_as_it_was(store, monkeypatch, tmp_path):
    """BNT: nothing from the provider but the dividend's empty row."""
    store(dates=list(pd.bdate_range("2026-12-01", "2026-12-15")))
    before = _read(tmp_path)
    _provider(monkeypatch, days=[pd.Timestamp("2026-12-16")], nulls=["2026-12-16"])
    res = data_engine.download_one("T", through=D15)
    assert res.status == "ok" and res.future_bars_dropped == 1
    pd.testing.assert_frame_equal(_read(tmp_path), before)


def test_rows_already_on_disk_are_never_removed(store, monkeypatch, tmp_path):
    """The never-shrink rule: the cap is on what comes in."""
    store(dates=list(pd.bdate_range("2026-12-01", "2026-12-17")), nulls=["2026-12-17"])
    _provider(monkeypatch, days=list(pd.bdate_range("2026-12-01", "2026-12-16")), close=100.0)
    res = data_engine.download_one("T", through=D16)
    assert res.status == "ok"
    assert _read(tmp_path).index.max() == pd.Timestamp(D17)


def test_rebuild_and_download_many_forward_through(monkeypatch, tmp_path):
    monkeypatch.setattr(config, "PARQUET_DIR", tmp_path)   # rebuild moves files aside
    seen = []

    def fake(sym, **kw):
        seen.append(kw.get("through"))
        return ScrapeResult(symbol=sym, status="no_data")
    monkeypatch.setattr(data_engine, "download_one", fake)
    data_engine.download_many(["A", "B"], min_interval_sec=0, through=D15)
    data_engine.rebuild_ticker("C", through=D16)
    assert seen == [D15, D15, D16]


# ======================================================================
# Which session the check judges
# ======================================================================

def _results(day, nulls, priced, *, start=0):
    out = []
    for i in range(nulls + priced):
        r = ScrapeResult(symbol=f"T{start + i:05d}")
        r.last_bar_date = pd.Timestamp(day)
        r.last_bar_nan = i < nulls
        out.append(r)
    return out


def test_the_2026_12_15_night_is_caught():
    """12,411 of 12,529 null on 12-15, five stray null rows dated 12-16."""
    results = _results(D15, 1241, 12) + _results(D16, 5, 0, start=90_000)
    old = summarize_last_bar_health(results)
    assert old.session == pd.Timestamp(D16) and not old.is_suspect(), "the 9.5.0 verdict"
    new = summarize_last_bar_health(results, through=D15)
    assert new.session == pd.Timestamp(D15) and new.total == 1253 and new.is_suspect()


def test_a_healthy_night_with_strays_judges_the_right_session():
    """2026-12-17: MEGL and SPG-PJ dated 12-17, 12-16 was healthy."""
    results = _results(D16, 30, 1300) + _results(D17, 2, 0, start=90_000)
    h = summarize_last_bar_health(results, through=D16)
    assert h.session == pd.Timestamp(D16) and h.null_count == 30 and not h.is_suspect()


def test_nothing_on_or_before_the_session_judges_nothing():
    h = summarize_last_bar_health(_results(D17, 2, 0), through=D16)
    assert h.session is None and h.total == 0


def test_an_explicit_session_still_wins():
    results = _results(D15, 200, 0) + _results(D16, 0, 200, start=1000)
    assert summarize_last_bar_health(results, session=D16, through=D15).null_count == 0


@pytest.mark.parametrize("now,expect", [
    (datetime(2026, 12, 17, 0, 56, tzinfo=ET), D16),       # a nightly run after midnight
    (datetime(2026, 12, 16, 23, 59, tzinfo=ET), D16),
    (datetime(2026, 12, 17, 16, 59, tzinfo=ET), D16),      # before the 5 PM buffer
    (datetime(2026, 12, 17, 17, 0, tzinfo=ET), D17),
    (datetime(2026, 12, 19, 10, 0, tzinfo=ET), date(2026, 12, 18)),   # Saturday
    (datetime(2026, 12, 25, 18, 0, tzinfo=ET), date(2026, 12, 24)),   # Christmas
])
def test_target_session(now, expect):
    assert OU.target_session(now) == expect


# ======================================================================
# The update end to end (downloads faked)
# ======================================================================

@pytest.fixture
def quiet(monkeypatch, tmp_path):
    monkeypatch.setattr(config, "DATA_DIR", tmp_path)
    monkeypatch.setattr(OU, "write_anomaly_report", lambda results: 0)
    monkeypatch.setattr(config, "OHLCV_GAP_CHECK_ENABLED", False)
    monkeypatch.setattr(OU, "load_suspect_sessions", lambda: {})
    saved = []
    monkeypatch.setattr(OU, "save_suspect_sessions", saved.append)
    monkeypatch.setattr(OU, "target_session", lambda now=None: D15)
    syms = [f"T{i:05d}" for i in range(1253)] + [f"S{i}" for i in range(5)]
    monkeypatch.setattr(OU, "cached_spans",
                        lambda symbols, **k: {s: (pd.Timestamp("2026-12-01"), pd.Timestamp("2026-12-12"), 9)
                                         for s in symbols})
    return syms, saved


def _fake_many(results_by_sym, seen):
    def many(batch, progress_cb=None, **kw):
        seen.append(kw)
        out = [results_by_sym[s] for s in batch]
        for r in out:
            if progress_cb:
                progress_cb(r)
        return out
    return many


def test_the_update_warns_on_the_2026_12_15_night(quiet, monkeypatch):
    syms, saved = quiet
    res = {r.symbol: r for r in _results(D15, 1241, 12)}
    for i in range(5):
        r = ScrapeResult(symbol=f"S{i}")
        r.last_bar_date, r.last_bar_nan = pd.Timestamp(D16), True
        res[r.symbol] = r
    seen = []
    monkeypatch.setattr(OU, "download_many", _fake_many(res, seen))
    upd = OU.OhlcvUpdate(syms)
    out = upd.run()
    assert all(kw["through"] == D15 for kw in seen)
    assert any(ln.startswith("WARNING - SUSPECT OHLCV REFRESH") for ln in out.lines), out.lines
    assert "2026-12-15" in next(ln for ln in out.lines if ln.startswith("WARNING"))
    assert upd.health.session == pd.Timestamp(D15)
    assert saved and "2026-12-15" in saved[-1], "the session goes on the watch list"
    assert "latest session 2026-12-15" in out.lines[0]


def test_a_healthy_update_says_so_in_its_emitted_lines(quiet, monkeypatch):
    """The refresh log is built from these lines (cli.py silences INFO)."""
    syms, _ = quiet
    res = {r.symbol: r for r in _results(D15, 3, 1250)}
    for i in range(5):
        res[f"S{i}"] = ScrapeResult(symbol=f"S{i}")
    monkeypatch.setattr(OU, "download_many", _fake_many(res, []))
    out = OU.OhlcvUpdate(syms).run()
    line = next(ln for ln in out.lines if ln.startswith("Last-bar health:"))
    assert "3/1,253" in line and "2026-12-15" in line


def test_the_summary_counts_rows_not_written(quiet, monkeypatch):
    syms, _ = quiet
    res = {s: ScrapeResult(symbol=s) for s in syms}
    res["S0"].future_bars_dropped = 1
    res["S1"].future_bars_dropped = 1
    monkeypatch.setattr(OU, "download_many", _fake_many(res, []))
    out = OU.OhlcvUpdate(syms).run()
    assert any("2 bar(s) dated after 2026-12-15 not written (2 ticker(s))" in ln
               for ln in out.lines), out.lines


def test_a_deep_refresh_writes_uncapped_but_judges_the_last_session(quiet, monkeypatch):
    syms, _ = quiet
    monkeypatch.setattr(OU, "reference_sessions", lambda: None)
    monkeypatch.setattr(OU, "trading_days_back", lambda n, sessions=None: None)
    res = {r.symbol: r for r in _results(D15, 1241, 12)}
    for i in range(5):
        r = ScrapeResult(symbol=f"S{i}")
        r.last_bar_date, r.last_bar_nan = pd.Timestamp(D16), True
        res[r.symbol] = r
    seen = []
    monkeypatch.setattr(OU, "download_many", _fake_many(res, seen))
    upd = OU.OhlcvUpdate(syms, force_days_back=5, overwrite=True)
    out = upd.run()
    # The whole window is asked for uncapped; 9.7.0's second try at the bars
    # that came back empty is capped and never overwrites.
    first = [kw for kw in seen if kw["force_start"] is not None]
    again = [kw for kw in seen if kw["force_start"] is None]
    assert first and all(kw["through"] is None and kw["overwrite"] for kw in first), \
        "Deep is left as it was"
    assert again and all(kw["through"] == D15 and kw["overwrite"] is False for kw in again)
    assert upd.health.session == pd.Timestamp(D15)
    assert any(ln.startswith("WARNING - SUSPECT OHLCV REFRESH") for ln in out.lines)


def test_the_rate_limit_probe_is_capped_too(quiet, monkeypatch):
    """After a rate-limited batch one ticker is tried on its own: same cap."""
    syms, _ = quiet
    got = {}

    def many(batch, progress_cb=None, **kw):
        return [ScrapeResult(s, status="error") for s in batch]

    def one(sym, **kw):
        got[sym] = kw.get("through")
        return ScrapeResult(sym, status="ok")
    monkeypatch.setattr(OU, "download_many", many)
    monkeypatch.setattr(OU, "download_one", one)
    upd = OU.OhlcvUpdate(syms, backoff_threshold=1, backoff_wait=0, max_retries=1)
    upd.run()
    assert got and set(got.values()) == {D15}


def test_the_gap_repair_is_capped(quiet, monkeypatch):
    syms, _ = quiet
    monkeypatch.setattr(config, "OHLCV_GAP_CHECK_ENABLED", True)
    monkeypatch.setattr(OU, "reference_sessions", lambda: pd.DatetimeIndex([pd.Timestamp(D15)]))
    monkeypatch.setattr(OU, "find_interior_gaps", lambda *a, **k: {"GAP": 1})
    monkeypatch.setattr(OU, "select_gap_rebuilds", lambda gaps, liquidity=None: ["GAP"])
    monkeypatch.setattr(OU, "record_gap_attempts", lambda a: None)
    monkeypatch.setattr(OU, "clear_ohlcv_cache", lambda: None)
    got = []
    monkeypatch.setattr(OU, "rebuild_ticker",
                        lambda sym, through=None: got.append(through) or ScrapeResult(sym))
    monkeypatch.setattr(OU, "download_many", _fake_many({s: ScrapeResult(s) for s in syms}, []))
    OU.OhlcvUpdate(syms).run()
    assert got == [D15]


# ======================================================================
# The refresh step carries the verdict
# ======================================================================

def test_last_bar_counts():
    h = summarize_last_bar_health(_results(D15, 1241, 12), through=D15)
    assert R.last_bar_counts(h) == {"session": "2026-12-15", "null": 1241,
                                    "on_session": 1253, "pct": 99.0}
    assert R.last_bar_counts(None) is None
    assert R.last_bar_counts(summarize_last_bar_health([])) is None


def test_the_ohlcv_step_reports_the_check(world, monkeypatch):
    class Judged(FakeUpdate):
        def run(self):
            out = super().run()
            self.health = summarize_last_bar_health(_results(D15, 3, 1250), through=D15)
            return out
    monkeypatch.setattr(OU, "OhlcvUpdate", Judged)
    rep = R.run("ohlcv", R.Options(force=True))
    step = next(s for s in rep["steps"] if s["name"] == "ohlcv")
    assert step["counts"]["last_bar"] == {"session": "2026-12-15", "null": 3,
                                          "on_session": 1253, "pct": 0.2}
