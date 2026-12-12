"""v9.0.0 Phase 2c — README open issue 7: liquid names' OHLCV holes are
repaired before illiquid names' "holes" (mostly no-trade days)."""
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


@pytest.fixture(autouse=True)
def _no_attempt_ledger(monkeypatch, tmp_path):
    monkeypatch.setattr(config, "DATA_DIR", tmp_path)


DVOL = {"LIQ1": 5e6, "LIQ2": 2e6, "THIN": 3e4, "OTC": 0.0, "UNK": None}
GAPS = {"THIN": 600, "OTC": 300, "LIQ1": 1, "LIQ2": 2, "UNK": 50}


def test_liquid_names_come_first_worst_first_within_each_tier():
    picked = data_engine.select_gap_rebuilds(GAPS, liquidity=DVOL.get, limit=10)
    assert picked == ["LIQ2", "LIQ1", "THIN", "OTC", "UNK"]


def test_the_cap_now_reaches_the_liquid_names():
    """The bug: worst-first by count spent the whole budget on THIN / OTC."""
    old = data_engine.select_gap_rebuilds(GAPS, limit=2)
    new = data_engine.select_gap_rebuilds(GAPS, liquidity=DVOL.get, limit=2)
    assert old == ["THIN", "OTC"]
    assert new == ["LIQ2", "LIQ1"]


def test_the_threshold_is_inclusive_and_configurable(monkeypatch):
    monkeypatch.setattr(config, "OHLCV_GAP_LIQUID_DOLLAR_VOL", 2e6)
    picked = data_engine.select_gap_rebuilds(GAPS, liquidity=DVOL.get, limit=1)
    assert picked == ["LIQ2"] or picked == ["LIQ1"]
    tiers = data_engine.select_gap_rebuilds(GAPS, liquidity=DVOL.get, limit=10)
    assert tiers[:2] == ["LIQ2", "LIQ1"]       # both at/above $2M


def test_a_liquidity_error_ranks_as_illiquid():
    def flaky(sym):
        if sym == "LIQ1":
            raise OSError("locked")
        return DVOL[sym]
    picked = data_engine.select_gap_rebuilds(GAPS, liquidity=flaky, limit=10)
    assert picked == ["LIQ2", "THIN", "OTC", "UNK", "LIQ1"]


def test_without_a_liquidity_function_the_order_is_unchanged():
    assert data_engine.select_gap_rebuilds(GAPS, limit=10) == \
        ["THIN", "OTC", "UNK", "LIQ2", "LIQ1"]


def test_median_dollar_volume_reads_the_last_bars(monkeypatch, tmp_path):
    monkeypatch.setattr(config, "PARQUET_DIR", tmp_path)
    idx = pd.date_range("2026-01-01", periods=100, freq="B", tz="America/New_York")
    close = np.r_[np.full(40, 1.0), np.full(60, 10.0)].astype("float32")
    vol = np.full(100, 1000, dtype="int64")
    pd.DataFrame({"Open": close, "High": close, "Low": close, "Close": close,
                  "Volume": vol}, index=idx).to_parquet(tmp_path / "ZZT.parquet")
    assert data_engine.median_dollar_volume("ZZT") == pytest.approx(10_000.0)
    assert data_engine.median_dollar_volume("ZZT", bars=100) == pytest.approx(10_000.0)
    assert data_engine.median_dollar_volume("NOPE") is None


def test_the_launch_gap_sweep_passes_the_liquidity_ranking():
    import inspect
    from trade_scanner_fh import ohlcv_update
    from trade_scanner_fh.gui import workers
    # 9.4.0: the body moved to the Qt-free OhlcvUpdater; the app's worker is it.
    assert issubclass(workers.UpdateWorker, ohlcv_update.OhlcvUpdater)
    src = inspect.getsource(ohlcv_update.OhlcvUpdater)
    assert "select_gap_rebuilds(gaps, liquidity=median_dollar_volume)" in src
