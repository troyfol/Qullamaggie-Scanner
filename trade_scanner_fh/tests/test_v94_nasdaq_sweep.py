"""9.4.0 (BUG-9.3.0-01): the daily Nasdaq sweep was never marked done.

Nasdaq publishes its earnings calendar about eight weeks ahead and answers
`"data": null` for later dates. finance-calendars raised a TypeError on that,
the sweep counted ~25 of its ~130 days as failed, the 10% success limit
tripped, and the sweep re-ran at every launch. Measured 2026-12-11: 25 of 129
days null (every day from +56), 2 connection timeouts.
"""
from __future__ import annotations

from datetime import date, timedelta

import pandas as pd
import pytest
from curl_cffi import requests  # 9.7.2: the calendar goes out through curl_cffi

from trade_scanner_fh import config, earnings_cache, nasdaq_fill


def _reply(rows=None, *, null_data=False):
    if null_data:
        return {"data": None, "message": None, "status": {"rCode": 200}}
    return {"data": {"headers": {"symbol": "Symbol", "time": "Time", "name": "Company"},
                     "rows": rows}}


@pytest.fixture(autouse=True)
def _no_sleep(monkeypatch):
    monkeypatch.setattr(nasdaq_fill.time, "sleep", lambda *_: None)


def test_null_calendar_is_unpublished_not_an_error(monkeypatch):
    monkeypatch.setattr(nasdaq_fill, "_request_day", lambda d, t: _reply(null_data=True))
    assert nasdaq_fill.fetch_calendar_day(date(2027, 3, 1)) is None


def test_null_rows_is_unpublished(monkeypatch):
    monkeypatch.setattr(nasdaq_fill, "_request_day", lambda d, t: _reply(None))
    assert nasdaq_fill.fetch_calendar_day(date(2027, 3, 1)) is None


def test_rows_become_a_symbol_indexed_frame_with_the_time_column(monkeypatch):
    rows = [{"symbol": "AAPL", "time": "time-after-hours", "name": "Apple"},
            {"symbol": "CG", "time": "time-pre-market", "name": "Carlyle"}]
    monkeypatch.setattr(nasdaq_fill, "_request_day", lambda d, t: _reply(rows))
    df = nasdaq_fill.fetch_calendar_day(date(2026, 11, 5))
    assert list(df.index) == ["AAPL", "CG"]
    assert df.loc["CG", "time"] == "time-pre-market"


def test_an_empty_published_day_is_an_empty_frame(monkeypatch):
    monkeypatch.setattr(nasdaq_fill, "_request_day", lambda d, t: _reply([]))
    df = nasdaq_fill.fetch_calendar_day(date(2026, 11, 26))
    assert df is not None and df.empty


def test_http_error_raises(monkeypatch):
    class R:
        status_code = 503

        def json(self):
            return {}
    monkeypatch.setattr(requests, "get", lambda *a, **k: R())
    with pytest.raises(nasdaq_fill.CalendarFetchError, match="HTTP 503"):
        nasdaq_fill.fetch_calendar_day(date(2026, 11, 5))


def test_request_carries_a_timeout(monkeypatch):
    seen = {}

    class R:
        status_code = 200

        def json(self):
            return _reply([])

    def fake_get(url, **kw):
        seen.update(kw, url=url)
        return R()
    monkeypatch.setattr(requests, "get", fake_get)
    nasdaq_fill.fetch_calendar_day(date(2026, 11, 5))
    assert seen["timeout"] == nasdaq_fill.FETCH_TIMEOUT_SEC
    assert seen["params"] == {"date": "2026-11-05"}
    assert seen["url"] == nasdaq_fill.CALENDAR_URL


def test_network_error_is_retried_once_then_raises(monkeypatch):
    calls = []

    def flaky(d, t):
        calls.append(d)
        raise requests.exceptions.ConnectTimeout("connect timed out")
    monkeypatch.setattr(nasdaq_fill, "_request_day", flaky)
    with pytest.raises(nasdaq_fill.CalendarFetchError, match="ConnectTimeout"):
        nasdaq_fill.fetch_calendar_day(date(2026, 12, 2))
    assert len(calls) == 2


def test_network_error_then_success(monkeypatch):
    state = {"n": 0}

    def flaky(d, t):
        state["n"] += 1
        if state["n"] == 1:
            raise requests.exceptions.ConnectionError("reset")
        return _reply([{"symbol": "AAPL", "time": "time-not-supplied", "name": "Apple"}])
    monkeypatch.setattr(nasdaq_fill, "_request_day", flaky)
    df = nasdaq_fill.fetch_calendar_day(date(2026, 12, 2))
    assert list(df.index) == ["AAPL"]


@pytest.fixture
def tmp_world(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "DATA_DIR", tmp_path)
    monkeypatch.setattr(earnings_cache.config, "EARNINGS_PARQUET", tmp_path / "earnings.parquet")
    raw_root = tmp_path / "earnings_raw"
    monkeypatch.setattr(config, "RAW_EARNINGS_DIR", raw_root)
    raw_root.mkdir()
    for src in config.RAW_SOURCES:
        (raw_root / src).mkdir()
    return tmp_path


def test_sweep_with_unpublished_future_days_has_no_errors_and_passes_the_check(tmp_world, monkeypatch):
    """The live shape: rows up to +55 days, null from +56. 0 errors, and the
    app's success check (10% limit) passes, so the day is marked done."""
    today = date.today()

    def fake(d, **_):
        if (d - today).days > 55:
            return None
        return pd.DataFrame({"time": ["time-pre-market"]}, index=pd.Index(["AAPL"], name="symbol"))
    monkeypatch.setattr(nasdaq_fill, "fetch_calendar_day", fake)
    seen_total = {}
    filled, errors = nasdaq_fill.bulk_fill_nasdaq(
        ["AAPL"], set(), delay=0, progress_cb=lambda d, t: seen_total.update(t=t))
    assert filled == 1 and errors == 0
    from trade_scanner_fh.gui.earnings_coordinator import EarningsRefreshCoordinator
    ok, why = EarningsRefreshCoordinator._nasdaq_sweep_ok(
        {"total": seen_total["t"], "errors": errors}, errors)
    assert ok, why


def test_real_failures_still_count(tmp_world, monkeypatch):
    def fake(d, **_):
        raise nasdaq_fill.CalendarFetchError("HTTP 500")
    monkeypatch.setattr(nasdaq_fill, "fetch_calendar_day", fake)
    filled, errors = nasdaq_fill.bulk_fill_nasdaq(["AAPL"], set(), days_back=3,
                                                  days_forward=3, delay=0)
    assert filled == 0
    assert errors == len([1 for i in range(-3, 4)
                          if (date.today() + timedelta(days=i)).weekday() < 5])
