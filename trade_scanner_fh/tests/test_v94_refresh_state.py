"""9.4.0: per-data-folder refresh state, and the app's preferences read
without Qt. The command line's refresh and the app share one clock per data
folder (refresh_state.json); the app also keeps writing its registry value
and reads the newer of the two."""
from __future__ import annotations

from datetime import datetime, timedelta

import pytest

from trade_scanner_fh import app_prefs, config, refresh_state as RS


@pytest.fixture
def store(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "DATA_DIR", tmp_path)
    return tmp_path


def test_stamps_round_trip_per_data_folder(store):
    assert RS.get_stamp(RS.NASDAQ) is None
    v = RS.set_stamp(RS.NASDAQ, "2026-12-11T18:05:00")
    assert v == RS.get_stamp(RS.NASDAQ) == "2026-12-11T18:05:00"
    assert (store / RS.STATE_FILE).exists()
    with pytest.raises(ValueError):
        RS.set_stamp("nope")


def test_newest_wins_aware_or_naive():
    aware_old = "2026-12-10T19:00:00-05:00"
    naive_new = (datetime.now() - timedelta(minutes=5)).isoformat(timespec="seconds")
    assert RS.newest(aware_old, naive_new) == naive_new
    assert RS.newest(None, aware_old) == aware_old
    assert RS.newest("garbage", aware_old) == aware_old
    assert RS.newest("garbage") == "garbage"
    assert RS.newest(None, "") is None


def test_effective_stamp_prefers_the_newer_source(store):
    RS.set_stamp(RS.OHLCV, "2026-12-11T18:00:00-05:00")
    assert RS.effective_stamp(RS.OHLCV, "2026-12-05T19:21:17-05:00") == "2026-12-11T18:00:00-05:00"
    assert RS.effective_stamp(RS.OHLCV, "2026-12-12T09:00:00-05:00") == "2026-12-12T09:00:00-05:00"


def test_ohlcv_due_rule():
    close = datetime.fromisoformat("2026-12-11T16:00:00-05:00")
    assert RS.ohlcv_due(None, close)[0] is True
    assert RS.ohlcv_due("junk", close)[:2] == (True, None)
    due, last, _ = RS.ohlcv_due("2026-12-11T17:30:00-05:00", close)
    assert due is False and last is not None
    assert RS.ohlcv_due("2026-12-11T15:30:00-05:00", close)[0] is True


def test_calendar_day_cadence(store):
    assert RS.calendar_days_due(RS.FINVIZ_SWEEP, 7) is True            # never ran
    RS.set_stamp(RS.FINVIZ_SWEEP, (datetime.now() - timedelta(days=3)).isoformat())
    assert RS.calendar_days_due(RS.FINVIZ_SWEEP, 7) is False
    assert RS.calendar_days_due(RS.FINVIZ_SWEEP, 3) is True
    RS.set_stamp(RS.NASDAQ, datetime.now().replace(hour=0, minute=1).isoformat())
    assert RS.calendar_days_due(RS.NASDAQ, 1) is False                  # ran today


def test_status_counts_only_while_another_process_holds_the_guard(store, monkeypatch):
    from trade_scanner_fh import single_instance
    RS.write_status(target="daily", title="Daily refresh", step="OHLCV update",
                    done=8200, total=14776, started="2026-12-11T17:30:00")
    monkeypatch.setattr(single_instance, "held_elsewhere", lambda d: False)
    assert RS.running_status() is None                   # a dead run's leftover
    monkeypatch.setattr(single_instance, "held_elsewhere", lambda d: True)
    st = RS.running_status()
    assert st["step"] == "OHLCV update"
    assert RS.describe(st) == "Daily refresh - OHLCV update 8,200 of 14,776 (started 17:30)"
    RS.write_status(finished=True)
    assert RS.running_status() is None
    RS.clear_status()
    assert RS.read_status() == {}


def test_stop_request(store):
    assert not RS.stop_requested()
    RS.request_stop()
    assert RS.stop_requested()
    RS.clear_stop()
    assert not RS.stop_requested()


def test_hand_off_requests_are_taken_once(store):
    p = RS.write_request(["refresh", "daily"], job="Daily refresh")
    assert RS.pending_requests() == [p]
    req = RS.take_request(p)
    assert req["argv"] == ["refresh", "daily"] and req["job"] == "Daily refresh"
    assert RS.pending_requests() == [] and RS.take_request(p) is None
    bad = RS.requests_dir() / "x.json"
    bad.write_text("{not json", encoding="utf-8")
    assert RS.take_request(bad) is None and not bad.exists()


def test_the_app_reads_a_stamp_the_command_line_wrote(store, _qapp):
    """A refresh run from the command line marks the Nasdaq sweep done; the
    app's launch check sees it although its registry value is a month old."""
    from trade_scanner_fh.gui.main_window import MainWindow

    class _S:
        def __init__(self, v):
            self.v, self.set = v, {}

        def value(self, k, default=None):
            return self.v

        def setValue(self, k, v):
            self.set[k] = v
    w = MainWindow.__new__(MainWindow)
    s = _S("2026-11-08T03:29:22")
    w._qsettings = lambda: s
    from trade_scanner_fh.gui.earnings_coordinator import EarningsRefreshCoordinator
    coord = EarningsRefreshCoordinator.__new__(EarningsRefreshCoordinator)
    coord.win = w
    assert coord._is_nasdaq_refresh_due() is True
    RS.set_stamp(RS.NASDAQ)
    assert coord._is_nasdaq_refresh_due() is False
    # Stamping from the app writes both places (the file first removed, so a
    # stamp written in the same second above can't stand in for it).
    (store / RS.STATE_FILE).unlink()
    coord._stamp_nasdaq_run_now()
    assert RS.get_stamp(RS.NASDAQ) is not None
    assert s.set[coord._NASDAQ_LAST_RUN_KEY] == RS.get_stamp(RS.NASDAQ)


def test_the_app_ohlcv_gate_reads_a_command_line_stamp(store, _qapp):
    """After a scheduled refresh updated the prices, the app's launch skips
    the update although its registry knows nothing of it."""
    from trade_scanner_fh.gui.main_window import MainWindow

    class _S:
        def __init__(self):
            self.set = {}

        def value(self, k, default=None):
            return self.set.get(k)

        def setValue(self, k, v):
            self.set[k] = v

    class _L:
        def __init__(self):
            self.lines = []

        def write_line(self, s):
            self.lines.append(s)
    w = MainWindow.__new__(MainWindow)
    s, w.log_panel = _S(), _L()
    w._qsettings = lambda: s
    assert w._is_ohlcv_due() is True
    RS.set_stamp(RS.OHLCV, datetime.now().astimezone().isoformat(timespec="seconds"))
    assert w._is_ohlcv_due() is False
    RS.clear_status()
    (store / RS.STATE_FILE).unlink()
    w._stamp_ohlcv_run_now()
    assert RS.get_stamp(RS.OHLCV) == s.set[w._OHLCV_LAST_RUN_KEY]


def test_app_prefs_read_and_coerce(monkeypatch):
    monkeypatch.setattr(app_prefs, "_BACKEND", {app_prefs.NASDAQ_AUTO_REFRESH: "false",
                                                 app_prefs.BACKOFF_ENABLED: "true",
                                                 "weird": "maybe"})
    assert app_prefs.flag(app_prefs.NASDAQ_AUTO_REFRESH, True) is False
    assert app_prefs.flag(app_prefs.BACKOFF_ENABLED, False) is True
    assert app_prefs.flag("weird", True) is True and app_prefs.flag("missing", False) is False
    assert app_prefs.coerce_bool(0, default=True) is False


def test_app_prefs_registry_path(monkeypatch):
    """The registry layout QSettings uses: group = subkey, name = value."""
    seen = {}

    def fake(key):
        seen["key"] = key
        return "true"
    monkeypatch.setattr(app_prefs, "_BACKEND", None)
    monkeypatch.setattr(app_prefs, "_read_registry", fake)
    monkeypatch.setattr(app_prefs.sys, "platform", "win32")
    assert app_prefs.flag("menu/nasdaq_auto_refresh", False) is True
    assert seen["key"] == "menu/nasdaq_auto_refresh"
