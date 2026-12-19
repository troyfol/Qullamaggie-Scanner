"""v9.0.0 Phase 2c — README open issues 1 and 2 (launch-time earnings work).

Issue 1: a failed Nasdaq sweep was stamped as done, and two sweeps ran at
once. The second was two app instances launched in the same second; the fix
is a single-instance guard (single_instance.py) checked before main() touches
the store. Issue 2 (re-verified, already fixed in code): a cache-current
launch still runs the Nasdaq due-check and the earnings smart refresh.
"""
from __future__ import annotations

import subprocess
import sys
import types
from pathlib import Path
from unittest.mock import MagicMock

import pytest

_PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
if str(_PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT))

from trade_scanner_fh import config  # noqa: E402
from trade_scanner_fh.gui import main_window as _mw_at_import  # noqa: E402

# The autouse conftest fixture stubs `_load_universe_and_update` on the class
# for every test (it would start a real OHLCV refresh). Keep the real one,
# captured at import — before any fixture runs.
_REAL_LOAD_UNIVERSE_AND_UPDATE = _mw_at_import.MainWindow._load_universe_and_update


# ── Issue 1a: the daily stamp follows the sweep's real outcome ─────────────

def _coord():
    from trade_scanner_fh.gui.earnings_coordinator import EarningsRefreshCoordinator
    win = types.SimpleNamespace(
        _stamp_nasdaq_run_now=MagicMock(),
        log_panel=types.SimpleNamespace(lines=[]),
        status=MagicMock(),
        _earnings_auto_refresh_ref=[True],
        _kick_off_smart_refresh=MagicMock(),
    )
    win.log_panel.write_line = win.log_panel.lines.append
    return EarningsRefreshCoordinator(win), win


def _done(coord, outcome, filled, errors):
    if outcome is not None:
        coord._record_nasdaq_outcome(outcome)
    coord._on_nasdaq_auto_refresh_done(filled, errors)


def test_a_sweep_that_failed_every_day_is_not_stamped():
    """The 2026-10-18 case: 0 updated, 130 of 130 day fetches failed."""
    coord, win = _coord()
    _done(coord, {"total": 130, "errors": 130, "filled": 0, "crashed": False}, 0, 130)
    win._stamp_nasdaq_run_now.assert_not_called()
    assert any("runs again on the next launch" in ln for ln in win.log_panel.lines)


def test_a_crashed_sweep_is_not_stamped():
    """A crash emits finished(0, 0) — indistinguishable from an empty sweep
    without the outcome report."""
    coord, win = _coord()
    _done(coord, {"total": 12, "errors": 0, "filled": 0, "crashed": True}, 0, 0)
    win._stamp_nasdaq_run_now.assert_not_called()


def test_a_sweep_that_fetched_nothing_is_not_stamped():
    coord, win = _coord()
    _done(coord, {"total": 0, "errors": 0, "filled": 0, "crashed": False}, 0, 0)
    win._stamp_nasdaq_run_now.assert_not_called()


@pytest.mark.parametrize("errors,stamped", [(0, True), (13, True), (14, False)])
def test_the_failure_share_threshold(errors, stamped):
    """10% of 130 days = 13 failures allowed; the 14th leaves it due."""
    assert config.NASDAQ_SWEEP_MAX_FAIL_FRACTION == pytest.approx(0.10)
    coord, win = _coord()
    _done(coord, {"total": 130, "errors": errors, "filled": 900, "crashed": False},
          900, errors)
    assert win._stamp_nasdaq_run_now.called is stamped


def test_the_chained_smart_refresh_still_runs_after_a_failed_sweep():
    """The earnings refresh does not depend on the calendar having worked."""
    coord, win = _coord()
    coord._pending_smart_refresh = True
    _done(coord, {"total": 130, "errors": 130, "filled": 0, "crashed": False}, 0, 130)
    win._kick_off_smart_refresh.assert_called_once()


def test_without_an_outcome_report_only_an_error_free_result_counts():
    coord, win = _coord()
    _done(coord, None, 42, 0)
    win._stamp_nasdaq_run_now.assert_called_once()
    coord, win = _coord()
    _done(coord, None, 0, 5)
    win._stamp_nasdaq_run_now.assert_not_called()


def _run_worker(monkeypatch, fake_fill):
    from trade_scanner_fh import nasdaq_fill
    from trade_scanner_fh.gui.workers import EarningsFillWorker
    monkeypatch.setattr(nasdaq_fill, "bulk_fill_nasdaq", fake_fill)
    w = EarningsFillWorker(["AAA"], set(), mode="bulk")
    seen = []
    w.outcome.connect(lambda o: seen.append(("outcome", o)))
    w.finished.connect(lambda f, e: seen.append(("finished", (f, e))))
    w.run()                     # synchronously: signals are direct
    return seen


def test_worker_reports_the_outcome_before_finished(_qapp, monkeypatch):
    def fill(syms, skip, *, progress_cb, stop_flag, on_give_up=None):
        for i in range(130):
            progress_cb(i + 1, 130)
        return 0, 130
    seen = _run_worker(monkeypatch, fill)
    assert [k for k, _ in seen] == ["outcome", "finished"]
    out = seen[0][1]
    assert (out["total"], out["errors"], out["crashed"]) == (130, 130, False)


def test_worker_reports_a_crash(_qapp, monkeypatch):
    def fill(syms, skip, *, progress_cb, stop_flag, on_give_up=None):
        progress_cb(1, 130)
        raise RuntimeError("calendar exploded")
    seen = _run_worker(monkeypatch, fill)
    assert seen[0][0] == "outcome" and seen[0][1]["crashed"] is True
    assert seen[1] == ("finished", (0, 0))


def test_the_manual_sweep_does_not_stamp_a_failure(_qapp, monkeypatch):
    from trade_scanner_fh.gui import main_window as mw

    class FakeWorker:
        def __init__(self, *a, **k):
            self.log_msg = MagicMock()
            self.progress = MagicMock()
            self._outcome_slots, self._done_slots = [], []
            self.outcome = types.SimpleNamespace(connect=self._outcome_slots.append)
            self.finished = types.SimpleNamespace(connect=self._done_slots.append)

        def isRunning(self):
            return False

        def start(self):
            for s in self._outcome_slots:
                s({"total": 130, "errors": 130, "filled": 0, "crashed": False})
            for s in self._done_slots:
                s(0, 130)

    monkeypatch.setattr(mw, "EarningsFillWorker", FakeWorker)
    win = mw.MainWindow.__new__(mw.MainWindow)
    win._earnings_worker = None
    win._blacklist = set()
    win._get_universe_symbols = lambda: ["AAA"]
    lines = []
    win.log_panel = types.SimpleNamespace(write_line=lines.append)
    win.status = MagicMock()
    win._stamp_nasdaq_run_now = MagicMock()
    win._bulk_fill_earnings()
    win._stamp_nasdaq_run_now.assert_not_called()
    assert any("still due" in ln for ln in lines)


# ── Issue 1b: one app per data folder ─────────────────────────────────────

_HOLDER = (
    "import sys; sys.path.insert(0, sys.argv[1]);"
    "from trade_scanner_fh import single_instance as s;"
    "print('held' if s.acquire(sys.argv[2]) else 'refused', flush=True);"
    "sys.stdin.readline()"
)


@pytest.mark.skipif(sys.platform != "win32", reason="Windows named mutex")
def test_a_second_process_on_the_same_data_folder_is_refused(tmp_path):
    from trade_scanner_fh import single_instance
    other = subprocess.Popen(
        [sys.executable, "-I", "-c", _HOLDER, str(_PROJECT_ROOT), str(tmp_path)],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
    try:
        assert other.stdout.readline().strip() == "held"
        assert single_instance.acquire(tmp_path) is False
        # A different data folder is a different app: never blocked.
        assert single_instance.acquire(tmp_path / "elsewhere") is True
    finally:
        other.stdin.write("\n")
        other.stdin.flush()
        other.wait(10)
        single_instance.release(tmp_path / "elsewhere")
    # Once the other copy exits, the folder is free again.
    assert single_instance.acquire(tmp_path) is True
    single_instance.release(tmp_path)


def test_mutex_name_is_per_data_folder_and_case_insensitive(tmp_path):
    from trade_scanner_fh import single_instance as s
    assert s.mutex_name(tmp_path) == s.mutex_name(str(tmp_path).upper())
    assert s.mutex_name(tmp_path) != s.mutex_name(tmp_path / "x")
    assert s.mutex_name(tmp_path).startswith("Local\\TradeScannerFH-")


def test_main_stops_before_touching_the_store_when_another_copy_runs(
        _qapp, monkeypatch):
    from trade_scanner_fh import single_instance
    from trade_scanner_fh.gui import main_window as mw
    monkeypatch.setattr(single_instance, "acquire", lambda d: False)

    def must_not_run(*a, **k):
        raise AssertionError("main() touched the store with another copy running")
    monkeypatch.setattr(config, "ensure_dirs", must_not_run)
    monkeypatch.setattr(config, "harden_data_dir_acl", must_not_run)
    monkeypatch.setattr(mw, "MainWindow", must_not_run)
    warned = []
    monkeypatch.setattr(mw.QMessageBox, "warning",
                        lambda _p, title, text, *a, **k: warned.append(text))
    assert mw.main() is None
    assert warned and "already running" in warned[0]


# ── Issue 2 (re-verified): a cache-current launch still does earnings work ──

def test_cache_current_launch_still_arms_the_earnings_refresh(_qapp, monkeypatch):
    import pandas as pd
    from trade_scanner_fh.gui import main_window as mw
    monkeypatch.setattr(mw, "load_universe",
                        lambda: pd.DataFrame({"symbol": ["AAA", "BBB"]}))
    monkeypatch.setattr(mw, "cached_symbols", lambda: {"AAA", "BBB"})
    win = mw.MainWindow.__new__(mw.MainWindow)
    win.status = MagicMock()
    win.log_panel = MagicMock()
    win._update_label = MagicMock()
    win._report_suspect_sessions = MagicMock()
    win._mark_update_label_suspects = MagicMock()
    win._maybe_start_ohlcv_prefetch = MagicMock()
    win._is_ohlcv_due = lambda: False
    win._earnings_auto_refresh_ref = [True]
    win._arm_or_run_smart_refresh = MagicMock()
    _REAL_LOAD_UNIVERSE_AND_UPDATE(win)
    win._arm_or_run_smart_refresh.assert_called_once_with(want_smart=True)
    win._maybe_start_ohlcv_prefetch.assert_called_once()   # OHLCV path unchanged
