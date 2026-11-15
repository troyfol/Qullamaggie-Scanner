"""v9.0.0 Phase 2c — README open issue 6: a bounded Yahoo dates refresh
chained after the daily Nasdaq sweep (owner's choice: chained, not prompted).
"""
from __future__ import annotations

import sys
import types
from pathlib import Path
from unittest.mock import MagicMock

import pandas as pd
import pytest

_PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
if str(_PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT))

from trade_scanner_fh import config, earnings_cache as ec, yahoo_fill  # noqa: E402

TODAY = pd.Timestamp("2026-11-14")


def _stores(monkeypatch, rows):
    """rows: (ticker, last_source, next_source, yahoo_updated, yahoo_next)."""
    dates = pd.DataFrame([{
        "ticker": t, "last_earnings": pd.Timestamp("2026-08-01"),
        "next_earnings": pd.NaT, "updated_at": pd.Timestamp("2026-08-17"),
        "source": "x", "last_source": ls, "next_source": ns,
    } for t, ls, ns, _u, _n in rows])
    by_src = pd.DataFrame([{
        "ticker": t, "source": "yahoo", "last_earnings": pd.Timestamp("2026-08-01"),
        "next_earnings": n, "updated_at": u,
    } for t, _ls, _ns, u, n in rows if u is not None])
    monkeypatch.setattr(ec, "load_earnings_cache", lambda: dates)
    monkeypatch.setattr(ec, "load_source_dates", lambda: by_src)


OLD = pd.Timestamp("2026-08-17 09:12")
FRESH = pd.Timestamp("2026-11-12 09:00")


def test_selects_yahoo_dated_names_that_are_old_or_whose_date_arrived(monkeypatch):
    _stores(monkeypatch, [
        ("OLDY", "yahoo", None, OLD, pd.NaT),                      # stale by age
        ("ARRV", None, "yahoo", FRESH, pd.Timestamp("2026-11-10")),  # next date arrived
        ("FRSH", "yahoo", "yahoo", FRESH, pd.Timestamp("2026-12-01")),  # fresh, future
        ("NSDQ", "nasdaq", "nasdaq", OLD, pd.NaT),                 # not Yahoo-dated
        ("GONE", "yahoo", None, OLD, pd.NaT),                      # not in universe
        ("SKIP", "yahoo", None, OLD, pd.NaT),                      # blacklisted
    ])
    out = yahoo_fill.find_stale_yahoo_dated_tickers(
        ["OLDY", "ARRV", "FRSH", "NSDQ", "SKIP"], {"SKIP"}, today=TODAY)
    assert out == ["ARRV", "OLDY"], "arrived next dates first, then the oldest rows"


def test_respects_the_cap_and_ranks_oldest_first(monkeypatch):
    rows = [(f"T{i}", "yahoo", None, OLD + pd.Timedelta(days=i), pd.NaT) for i in range(10)]
    _stores(monkeypatch, rows)
    out = yahoo_fill.find_stale_yahoo_dated_tickers(
        [r[0] for r in rows], set(), today=TODAY, cap=3)
    assert out == ["T0", "T1", "T2"]


def test_a_cap_of_zero_turns_the_refresh_off(monkeypatch):
    _stores(monkeypatch, [("OLDY", "yahoo", None, OLD, pd.NaT)])
    assert yahoo_fill.find_stale_yahoo_dated_tickers(["OLDY"], set(), today=TODAY, cap=0) == []


def test_a_yahoo_dated_name_with_no_yahoo_row_is_due(monkeypatch):
    _stores(monkeypatch, [("NOROW", "yahoo", None, None, None)])
    assert yahoo_fill.find_stale_yahoo_dated_tickers(["NOROW"], set(), today=TODAY) == ["NOROW"]


def test_the_defaults_are_the_documented_ones():
    assert config.YAHOO_DATES_REFRESH_CAP == 150
    assert config.YAHOO_DATES_STALE_DAYS == 7


# ── the chain ─────────────────────────────────────────────────────────────

def _coord(monkeypatch, candidates):
    from trade_scanner_fh.gui import earnings_coordinator as ecoord
    from trade_scanner_fh.gui import main_window as mw
    spawned = []

    class FakeWorker:
        def __init__(self, syms, blk, mode):
            spawned.append((list(syms), mode))
            self.log_msg = MagicMock()
            self.progress = MagicMock()
            self.finished = MagicMock()

        def isRunning(self):
            return False

        def start(self):
            spawned.append("started")

    monkeypatch.setattr(mw, "EarningsFillWorker", FakeWorker)
    monkeypatch.setattr(yahoo_fill, "find_stale_yahoo_dated_tickers",
                        lambda syms, blk, **k: list(candidates))
    win = types.SimpleNamespace(
        _stamp_nasdaq_run_now=MagicMock(), status=MagicMock(),
        log_panel=MagicMock(), _earnings_auto_refresh_ref=[True],
        _kick_off_smart_refresh=MagicMock(), _earnings_worker=None,
        _get_universe_symbols=lambda: ["AAA", "BBB"], _blacklist=set(),
        _on_yahoo_dates_chain_done=MagicMock(),
    )
    coord = ecoord.EarningsRefreshCoordinator(win)
    coord._pending_smart_refresh = True
    return coord, win, spawned


def test_the_sweep_chains_the_yahoo_slice_and_the_smart_refresh_waits(monkeypatch):
    coord, win, spawned = _coord(monkeypatch, ["AAA"])
    coord._on_nasdaq_auto_refresh_done(10, 0)
    assert spawned == [(["AAA"], "yahoo_refresh"), "started"]
    win._kick_off_smart_refresh.assert_not_called()      # deferred to the slice
    coord._on_yahoo_dates_chain_done(1, 0)
    win._kick_off_smart_refresh.assert_called_once()


def test_nothing_due_goes_straight_to_the_smart_refresh(monkeypatch):
    coord, win, spawned = _coord(monkeypatch, [])
    coord._on_nasdaq_auto_refresh_done(10, 0)
    assert spawned == []
    win._kick_off_smart_refresh.assert_called_once()


def test_cap_zero_skips_the_slice(monkeypatch):
    coord, win, spawned = _coord(monkeypatch, ["AAA"])
    monkeypatch.setattr(config, "YAHOO_DATES_REFRESH_CAP", 0)
    coord._on_nasdaq_auto_refresh_done(10, 0)
    assert spawned == []
    win._kick_off_smart_refresh.assert_called_once()


def test_a_selector_error_never_breaks_the_chain(monkeypatch):
    coord, win, spawned = _coord(monkeypatch, ["AAA"])

    def boom(*a, **k):
        raise OSError("dates store locked")
    monkeypatch.setattr(yahoo_fill, "find_stale_yahoo_dated_tickers", boom)
    coord._on_nasdaq_auto_refresh_done(10, 0)
    assert spawned == []
    win._kick_off_smart_refresh.assert_called_once()


def test_the_worker_refreshes_exactly_the_given_list(_qapp, monkeypatch):
    """Unlike the menu's "targeted" mode, which skips any ticker that already
    has a dates row — the very names a refresh exists for."""
    from trade_scanner_fh.gui.workers import EarningsFillWorker
    seen = {}

    def fill(tickers, blacklist, *, progress_cb, stop_flag):
        seen["tickers"] = list(tickers)
        return len(tickers), 0
    monkeypatch.setattr(yahoo_fill, "targeted_fill_yahoo", fill)
    monkeypatch.setattr(ec, "load_earnings_cache", lambda: pd.DataFrame(
        {"ticker": ["AAA"], "last_earnings": [pd.Timestamp("2026-08-01")]}))
    w = EarningsFillWorker(["AAA", "BBB"], set(), mode="yahoo_refresh")
    w.run()
    assert seen["tickers"] == ["AAA", "BBB"]
