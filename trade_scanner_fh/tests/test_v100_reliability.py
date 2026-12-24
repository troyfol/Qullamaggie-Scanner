"""10.0.0: a refresh outlives a source that hangs, a lost connection in the
calendar / report-date / sector loops, the PC's sleep timer and a restart in
the middle of a rebuild; every source that stays silent is said to
(BUG-9.7.2-09, -14)."""
from __future__ import annotations

import logging
import threading
import time
from datetime import date, datetime, timedelta

import pandas as pd
import pytest

from trade_scanner_fh import awake, config, data_engine, net, refresh, startup_passes
from trade_scanner_fh import fill_framework as ff
from trade_scanner_fh import nasdaq_fill, refresh_state, sector_map, yahoo_fill


@pytest.fixture
def quick(monkeypatch):
    """A step may be silent for a third of a second."""
    monkeypatch.setattr(config, "STEP_SILENT_LIMIT_MIN", 0.35 / 60)
    monkeypatch.setattr(refresh, "STEP_LOOK_SEC", 0.05)


def _run():
    return refresh.Run("daily", refresh.Options())


# ── a step that hangs ─────────────────────────────────────────────────────

def test_a_step_that_hangs_does_not_end_the_night(tmp_parquets, quick):
    run, wake, seen = _run(), threading.Event(), {}
    first_stop, first_flag = run.stop_event, run.stop_flag

    def hangs(r, st):
        wake.wait(10)
        seen["stopped"] = r.stopped()
        r.progress(5, 10)
        seen["over"] = True
    t0 = time.monotonic()
    assert run.step("nasdaq", "Nasdaq calendar", hangs) is None
    assert time.monotonic() - t0 < 3
    assert run.steps[0].status == "failed" and "no sign of life" in run.steps[0].summary
    assert "Nasdaq calendar: no sign of life" in run.warnings[0]
    # What it was given says stop; the refresh itself goes on.
    assert first_stop.is_set() and first_flag == [True]
    assert not run.stopped() and run.stop_flag == [False]
    assert run.step("next", "Next", lambda r, st: "done") == "done"
    # Should it wake up, it stops, and doesn't count for the others.
    wake.set()
    for _ in range(200):
        if seen.get("over"):
            break
        time.sleep(0.01)
    assert seen == {"stopped": True, "over": True}


@pytest.mark.parametrize("sign", ["line", "count", "log", "wait"])
def test_a_slow_step_that_gives_a_sign_is_left_alone(tmp_parquets, quick, sign):
    run = _run()
    pulse = refresh._Pulse(run)
    logger = logging.getLogger("scanner")
    level = logger.level
    logger.setLevel(logging.INFO)
    logger.addHandler(pulse)
    net.listen(run.say, run.beat)
    try:
        def slow(r, st):
            for i in range(14):
                {"line": lambda: r.say("x"), "count": lambda: r.progress(i, 14),
                 "log": lambda: logging.getLogger("scanner.nasdaq_fill").info("x"),
                 "wait": lambda: ff.pause(0.01, r.stopped)}[sign]()
                time.sleep(0.05)
            return "done"
        assert run.step("s", "S", slow) == "done" and not run.warnings
    finally:
        net.listen(None)
        logger.removeHandler(pulse)
        logger.setLevel(level)


def test_a_pc_that_slept_is_not_a_step_that_hangs(tmp_parquets, quick, monkeypatch):
    run, real, jump = _run(), time.monotonic, [0.0]

    class Clock:
        monotonic = staticmethod(lambda: real() + jump[0])
        sleep, time = staticmethod(time.sleep), staticmethod(time.time)
    monkeypatch.setattr(refresh, "time", Clock)

    def step(r, st):
        time.sleep(0.1)
        jump[0] += 8 * 3600                     # the lid was closed overnight
        time.sleep(0.15)
        return "done"
    assert run.step("s", "S", step) == "done" and not run.warnings


def test_errors_still_come_through(tmp_parquets):
    run = _run()

    def boom(r, st):
        raise ValueError("bad")
    assert run.step("s", "S", boom) is None and run.steps[0].summary == "ValueError: bad"

    def refused(r, st):
        raise refresh.RefreshError("no", 4)
    with pytest.raises(refresh.RefreshError):
        run.step("s", "S", refused)


def test_the_waits_planned_are_shorter_than_the_limit():
    limit = config.STEP_SILENT_LIMIT_MIN * 60
    assert limit >= 2 * config.ZACKS_SECOND_TRY_AFTER_SEC
    assert limit >= 2 * config.OHLCV_EMPTY_RETRY_EVERY_MIN * 60


# ── staying awake ─────────────────────────────────────────────────────────

def test_the_pc_stays_awake_for_the_refresh_only(tmp_parquets, monkeypatch):
    calls = []
    monkeypatch.setattr(awake, "_set", lambda flags: calls.append(
        (flags, threading.get_ident())) or True)
    monkeypatch.setitem(refresh._SINGLE, "reconcile",
                        ("Reconcile dates", lambda r, st: calls.append("step"), {}))
    monkeypatch.setattr(refresh, "_schema", lambda r, st: None)
    refresh.run("reconcile")
    me = threading.get_ident()
    assert calls == [(awake.ES_CONTINUOUS | awake.ES_SYSTEM_REQUIRED, me), "step",
                     (awake.ES_CONTINUOUS, me)]
    calls.clear()
    monkeypatch.setitem(refresh._SINGLE, "reconcile", ("R", lambda r, st: 1 / 0, {}))
    refresh.run("reconcile")
    assert calls[-1] == (awake.ES_CONTINUOUS, me), "also when a step fails"


# ── a lost connection ─────────────────────────────────────────────────────

class Line:
    """An internet connection that goes at a given request and comes back when
    somebody waits for it."""

    def __init__(self, monkeypatch, *, goes_at, stays_away=False):
        self.n, self.up, self.goes_at, self.waits = 0, True, goes_at, 0
        self.stays_away = stays_away
        monkeypatch.setattr(net, "online", lambda timeout=None: self.up)
        monkeypatch.setattr(net, "wait_online", self.wait)
        monkeypatch.setattr(config, "FILL_NET_CHECK_AFTER", 3)

    def ask(self, what):
        self.n += 1
        if self.n == self.goes_at:
            self.up = False
        return self.up

    def wait(self, *, pause, say=None, max_hours=None):
        self.waits += 1
        if self.stays_away:
            return False
        self.up = True
        return True


def _calendar(monkeypatch, line):
    asked = []

    def day(d, **k):
        asked.append(d)
        if not line.ask(d):
            raise nasdaq_fill.CalendarFetchError("ConnectionError: no route")
        return pd.DataFrame({"eps": [1.0]}, index=pd.Index(["AAPL"], name="symbol"))
    monkeypatch.setattr(nasdaq_fill, "fetch_calendar_day", day)
    monkeypatch.setattr(nasdaq_fill.earnings_raw, "append_nasdaq_rows", lambda rows, rid: None)
    return asked


def _weekdays(back, forward):
    today = date.today()
    days = [today + timedelta(days=i) for i in range(-back, forward + 1)]
    return [d for d in days if d.weekday() < 5]


def test_the_calendar_goes_on_where_the_connection_went(tmp_parquets, monkeypatch):
    line = Line(monkeypatch, goes_at=5)
    asked, gave_up = _calendar(monkeypatch, line), []
    filled, errors = nasdaq_fill.bulk_fill_nasdaq(
        ["AAPL"], set(), days_back=14, days_forward=14, delay=0,
        on_give_up=lambda *a: gave_up.append(a))
    days = _weekdays(14, 14)
    assert (filled, errors, gave_up, line.waits) == (1, 0, [], 1)
    assert asked == days[:7] + days[4:], "the three days that got no answer are asked again"


def test_the_calendar_without_a_connection_for_hours(tmp_parquets, monkeypatch):
    line = Line(monkeypatch, goes_at=5, stays_away=True)
    asked, gave_up = _calendar(monkeypatch, line), []
    _f, errors = nasdaq_fill.bulk_fill_nasdaq(
        ["AAPL"], set(), days_back=14, days_forward=14, delay=0,
        on_give_up=lambda *a: gave_up.append(a))
    days = _weekdays(14, 14)
    assert len(asked) == 7 and errors == len(days) - 4, "it can't pass for a finished sweep"
    assert gave_up and gave_up[0][1] == len(days) - 7


def test_yahoo_dates_go_on_where_the_connection_went(tmp_parquets, monkeypatch):
    line = Line(monkeypatch, goes_at=4)
    asked, saved = [], []

    def one(sym, today, now):
        asked.append(sym)
        if not line.ask(sym):
            return None, None
        return {"ticker": sym, "last_earnings": pd.NaT, "next_earnings": pd.NaT,
                "updated_at": now, "source": "yahoo"}, None
    monkeypatch.setattr(yahoo_fill, "_fetch_one", one)
    monkeypatch.setattr(yahoo_fill.ec, "_merge_and_save",
                        lambda rows, df, source: saved.extend(r["ticker"] for r in rows))
    names = [f"T{i}" for i in range(9)]
    assert yahoo_fill.targeted_fill_yahoo(names, set(), delay=0) == (9, 0)
    assert asked == names[:6] + names[3:] and sorted(saved) == names and line.waits == 1
    line = Line(monkeypatch, goes_at=4, stays_away=True)
    assert yahoo_fill.targeted_fill_yahoo(names, set(), delay=0) == (3, 6)


def test_the_sector_map_goes_on_where_the_connection_went(tmp_parquets, monkeypatch):
    import yfinance as yf
    from trade_scanner_fh import finnhub_client
    line, saved, asked = Line(monkeypatch, goes_at=2), [], []

    class T:
        def __init__(self, sym):
            self.sym = sym

        @property
        def info(self):
            asked.append(self.sym)
            if not line.ask(self.sym):
                raise ConnectionError("no route")
            return {"sector": "Technology"}
    monkeypatch.setattr(yf, "Ticker", T)
    monkeypatch.setattr(finnhub_client, "is_configured", lambda: False)
    monkeypatch.setattr(sector_map, "_flush_sector_rows",
                        lambda rows: saved.extend(r["ticker"] for r in rows) or True)
    names = [f"T{i}" for i in range(6)]
    assert sector_map.targeted_fill_sectors(names, set(), delay=0) == (6, 0)
    assert sorted(saved) == names and asked == names[:4] + names[1:]
    line = Line(monkeypatch, goes_at=2, stays_away=True)
    assert sector_map.targeted_fill_sectors(names, set(), delay=0) == (1, 5)


def test_tickers_yahoo_has_nothing_for_cost_no_wait(tmp_parquets, monkeypatch):
    line = Line(monkeypatch, goes_at=999)
    monkeypatch.setattr(yahoo_fill, "_fetch_one", lambda *a: (None, None))
    assert yahoo_fill.targeted_fill_yahoo([f"T{i}" for i in range(9)], set(), delay=0) == (0, 9)
    assert line.waits == 0


def test_a_wait_for_the_connection_is_a_sign_of_life(monkeypatch):
    beats, said, up = [], [], iter([False, False, False, True])
    monkeypatch.setattr(net, "online", lambda timeout=None: next(up))
    net.listen(said.append, lambda: beats.append(1))
    try:
        assert net.wait_online(pause=lambda s: False) is True
    finally:
        net.listen(None)
    assert len(beats) == 3 and len(said) == 2
    net.still_waiting()
    assert len(beats) == 3, "nobody listens any more"


# ── a source that says nothing ────────────────────────────────────────────

@pytest.mark.parametrize("failed,filled,errors,says", [
    ({"network": 12}, 0, 12, "answered for none of 12 ticker(s) (12 x network)"),
    ({"empty": 12}, 0, 12, None),
    ({"not_found": 12}, 0, 12, None),
    ({"parse_error": 9, "empty": 3}, 0, 12, "answered for none of 12 ticker(s) (9 x parse error)"),
    ({"rate_limited": 6, "empty": 2}, 12, 8, "answered for only 12 of 20"),
    ({"server_error": 4}, 12, 4, None), ({"blocked": 6}, 60, 6, None)])
def test_every_source_that_does_not_answer_is_said_to(tmp_parquets, failed, filled, errors, says):
    run, out, n = _run(), {}, iter(range(99))
    rows = {f"T{next(n)}": (k, "") for k, c in failed.items() for _ in range(c)}
    refresh._warn_unanswered(run, "Finnhub", rows, filled, errors, out)
    assert (run.warnings == []) is (says is None) and bool(out.get("no_answer")) is bool(says)
    if says:
        assert run.warnings[0].startswith(f"Finnhub {says}")


def test_finnhub_is_warned_about_through_the_engine(tmp_parquets, monkeypatch):
    from trade_scanner_fh import finnhub_fill

    def fill(symbols, skip, *, failed_cb, **k):
        for s in symbols:
            failed_cb(s, "network")
        return 0, len(symbols)
    monkeypatch.setattr(finnhub_fill, "gap_fill_finnhub", fill)
    run = _run()
    out = refresh._source_fill(run, "finnhub", ["A", "B"], set(), mode="gap")
    assert out["no_answer"] is True and "Finnhub answered for none of 2" in run.warnings[0]


def test_yahoo_dates_that_all_fail_are_said_to(tmp_parquets, monkeypatch):
    names = [f"T{i}" for i in range(12)]
    monkeypatch.setattr(yahoo_fill, "find_stale_yahoo_dated_tickers", lambda *a, **k: names)
    monkeypatch.setattr(yahoo_fill, "targeted_fill_yahoo", lambda c, b, **k: (0, len(c)))
    run = _run()
    run.step("yahoo-dates", "Yahoo dates", refresh._yahoo)
    assert run.steps[0].status == "warning" and "any of 12" in run.warnings[0]
    monkeypatch.setattr(yahoo_fill, "targeted_fill_yahoo", lambda c, b, **k: (1, len(c) - 1))
    run = _run()
    run.step("yahoo-dates", "Yahoo dates", refresh._yahoo)
    assert run.steps[0].status == "ok" and not run.warnings


# ── a rebuild that was interrupted ────────────────────────────────────────

def _prices(path, days, *, price=10.0):
    idx = pd.bdate_range(end=datetime.now().date(), periods=days)
    pd.DataFrame({"Open": price, "High": price, "Low": price, "Close": price, "Volume": 100},
                 index=pd.Index(idx, name="Date")).to_parquet(path)


def test_an_interrupted_rebuild_is_put_back(tmp_parquets):
    folder = config.PARQUET_DIR
    folder.mkdir(parents=True, exist_ok=True)

    def bak(name):
        return folder / f"{name}.parquet.rebuild_bak"
    _prices(bak("GONE"), 300, price=1)                    # nothing came
    _prices(bak("DONE"), 300, price=1), _prices(folder / "DONE.parquet", 305, price=2)
    _prices(bak("SHORT"), 300, price=1), _prices(folder / "SHORT.parquet", 2, price=2)
    _prices(bak("BROKEN"), 300, price=1)
    (folder / "BROKEN.parquet").write_bytes(b"half a file")
    bak("BADBAK").write_bytes(b"x"), _prices(folder / "BADBAK.parquet", 5, price=2)
    startup_passes.post_schema_passes()                   # what every start runs

    def close(name):
        df = pd.read_parquet(folder / f"{name}.parquet")
        return len(df), float(df["Close"].iloc[-1])
    assert close("GONE") == (300, 1.0) and close("SHORT") == (300, 1.0)
    assert close("BROKEN") == (300, 1.0)
    assert close("DONE") == (305, 2.0) and close("BADBAK") == (5, 2.0)
    assert not list(folder.glob("*.rebuild_bak"))
    assert data_engine.restore_rebuild_backups() == []


def test_refresh_state_is_untouched_by_a_hung_step(tmp_parquets, quick):
    """A step that was given up has no stamp: it runs again the next time."""
    run = _run()
    run.step("nasdaq", "Nasdaq calendar", lambda r, st: r.stop_event.wait(5))
    assert refresh_state.get_stamp(refresh_state.NASDAQ) is None


def test_the_prices_are_asked_again_after_another_step_hung(tmp_parquets, quick):
    """Giving a step up sets the stop signal the price update was started with;
    its second try, later the same night, has to listen to the new one."""
    run = _run()
    seen = []

    class Prices:
        empty_day, empty_left, work_left = None, [], 3
        _stop = run.stop_event

        def try_again(self):
            seen.append(self._stop.is_set())
            self.work_left = 0
    run.prices = Prices()
    run.step("nasdaq", "Nasdaq calendar", lambda r, st: time.sleep(3))
    assert Prices._stop.is_set() and not run.stop_event.is_set()
    refresh._retry_empty_prices(run)
    assert seen == [False] and run.steps[-1].status == "ok"


@pytest.mark.parametrize("counts, short", [
    ({"filled": 3, "errors": 1}, False), ({"silent": True}, True), ({"blocked": True}, True),
    ({"skipped": "no cookies"}, True), ({"no_answer": True}, True), ({"silent": False}, False)])
def test_when_a_source_fell_short(counts, short):
    assert refresh._fell_short(counts) is short
