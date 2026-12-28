"""10.0.0: a price update that arrives, or says it didn't.

Found by the 2026-12-23 audit: with the internet cut off, a test update of 8
tickers reported "8 updated, 0 errors" (yfinance returns the same empty frame
for "no data" and "no answer"); the update gave up after three minutes without
a connection; a bar without a price older than five days was never asked for
again; and on 2026-12-22 Yahoo's daily history had no prices all night while
its quote service and its hourly bars had them.
"""
from __future__ import annotations

from datetime import date, datetime
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd
import pytest

from trade_scanner_fh import config, data_engine as DE, net, price_fill as PF
from trade_scanner_fh import ohlcv_update as OU
from trade_scanner_fh.data_engine import ScrapeResult

ET = ZoneInfo("America/New_York")
D21, D22 = pd.Timestamp("2026-12-21"), pd.Timestamp("2026-12-22")
DAYS = pd.bdate_range("2026-11-02", "2026-12-22")


def frame(days, close=100.0, *, nulls=(), volume=1000, splits=None, dividends=None):
    idx = pd.DatetimeIndex(days).tz_localize("America/New_York")
    idx.name = "Date"
    c = pd.Series(close, index=idx, dtype=float)
    df = pd.DataFrame({"Open": c, "High": c + 1, "Low": c - 1, "Close": c,
                       "Volume": volume, "Stock Splits": 0.0, "Dividends": 0.0}, index=idx)
    for d in nulls:
        df.loc[pd.Timestamp(d).tz_localize("America/New_York"), ["Open", "High", "Low", "Close"]] = np.nan
    for col, events in (("Stock Splits", splits), ("Dividends", dividends)):
        for d, v in (events or {}).items():
            df.loc[pd.Timestamp(d).tz_localize("America/New_York"), col] = v
    return df


def save(sym, df):
    df.drop(columns=["Dividends"]).to_parquet(DE._parquet_path(sym))


def read(sym):
    df = pd.read_parquet(DE._parquet_path(sym))
    df.index = df.index.tz_localize(None)
    return df


@pytest.fixture
def world(monkeypatch, tmp_path):
    monkeypatch.setattr(config, "DATA_DIR", tmp_path)
    monkeypatch.setattr(config, "PARQUET_DIR", tmp_path / "ohlcv")
    (tmp_path / "ohlcv").mkdir()
    monkeypatch.setattr(config, "YFINANCE_PAUSE_SEC", 0)
    monkeypatch.setattr(OU, "target_session", lambda now=None: D22.date())
    monkeypatch.setattr(OU, "write_anomaly_report", lambda results: 0)
    monkeypatch.setattr(config, "OHLCV_GAP_CHECK_ENABLED", False)
    return tmp_path


class Yahoo:
    """`yf.Ticker`, with the errors yfinance 0.2.65 raises."""

    def __init__(self, monkeypatch, answers):
        self.answers, self.asked = answers, []
        monkeypatch.setattr(DE.yf, "Ticker", self.ticker)

    def ticker(self, sym):
        def history(start=None, end=None, raise_errors=False, **kw):
            self.asked.append((sym, start))
            a = self.answers(sym) if callable(self.answers) else self.answers[sym]
            if isinstance(a, BaseException):
                if not raise_errors:
                    return pd.DataFrame()              # what yfinance does by default
                raise a
            days = a.index.tz_localize(None)
            return a.loc[(days >= pd.Timestamp(start)) & (days < pd.Timestamp(end))]
        return SimpleNamespace(history=history, _data=SimpleNamespace(get=self.lookup))

    lookup_answer: object = {"chart": {"result": None, "error": {
        "code": "Not Found", "description": "No data found, symbol may be delisted"}}}

    def lookup(self, url, params, timeout):
        if isinstance(self.lookup_answer, BaseException):
            raise self.lookup_answer
        return SimpleNamespace(json=lambda: self.lookup_answer)


class ConnectionError_(OSError):
    pass


ConnectionError_.__name__ = "ConnectionError"          # as curl_cffi's


def offline():
    return ConnectionError_("Failed to perform, curl: (6) Could not resolve host")


# ── "No data" and "no answer" ──────────────────────────────────────────

def test_a_request_that_fails_is_an_error_not_an_update(world, monkeypatch):
    save("AAA", frame(DAYS[:-1]))
    before = DE._parquet_path("AAA").read_bytes()
    Yahoo(monkeypatch, {"AAA": offline()})
    r = DE.download_one("AAA")
    assert (r.status, r.no_answer, r.no_connection) == ("error", True, True)
    assert DE._parquet_path("AAA").read_bytes() == before


@pytest.mark.parametrize("info, status, quiet", [
    (" (1d 2026-12-18 -> 2026-12-24)", "ok", True),
    (' (1d a -> b) (Yahoo error = "No data found, symbol may be delisted")', "ok", True),
    (' (1d a -> b) (Yahoo error = "Data doesn\'t exist for startDate = 1")', "ok", True),
    (' (1d a -> b) (Yahoo error = "Internal server error")', "error", False),
    (" (1d a -> b)(Yahoo status_code = 502)", "error", False),
])
def test_yahoo_having_nothing_is_an_answer(world, monkeypatch, info, status, quiet):
    from yfinance.exceptions import YFPricesMissingError
    save("AAA", frame(DAYS[:-1]))
    Yahoo(monkeypatch, {"AAA": YFPricesMissingError("AAA", info)})
    r = DE.download_one("AAA")
    assert (r.status, r.nothing_new, r.no_answer) == (status, quiet, status == "error")
    assert not r.no_connection


def test_an_unknown_ticker_is_told_from_a_failed_lookup(world, monkeypatch):
    from yfinance.exceptions import YFTzMissingError
    y = Yahoo(monkeypatch, {"NEW": YFTzMissingError("NEW")})
    r = DE.download_one("NEW")
    assert (r.status, r.no_answer) == ("no_data", False)
    y.lookup_answer = offline()
    r = DE.download_one("NEW")
    assert (r.status, r.no_answer, r.no_connection) == ("error", True, True)
    y.lookup_answer = {"chart": {"result": [{"meta": {"exchangeTimezoneName": "x"}}], "error": None}}
    assert DE.download_one("NEW").no_answer, "Yahoo knows it: the lookup had failed"
    y.lookup_answer = {"finance": {"error": {"code": "Unauthorized"}}}
    assert DE.download_one("NEW").no_answer


def test_a_rate_limit_is_an_error_without_being_offline(world, monkeypatch):
    from yfinance.exceptions import YFRateLimitError
    save("AAA", frame(DAYS[:-1]))
    Yahoo(monkeypatch, {"AAA": YFRateLimitError()})
    r = DE.download_one("AAA")
    assert (r.status, r.no_answer, r.no_connection) == ("error", True, False)


# ── The pass: waiting, second try, giving up ───────────────────────────

class Line:
    """The internet connection, and what Yahoo answers over it."""

    def __init__(self, monkeypatch, syms):
        self.up, self.waits, self.asked, self.bad = True, 0, [], {}
        self.full = {s: frame(DAYS) for s in syms}
        self.back_after = 10 ** 9
        Yahoo(monkeypatch, self.answer)
        monkeypatch.setattr(net, "online", lambda timeout=None: self.up)

    def answer(self, sym):
        self.asked.append(sym)
        if not self.up:
            return offline()
        n = self.bad.get(sym, 0)
        if n:
            self.bad[sym] = n - 1
            return offline()
        return self.full[sym]


def run(syms, *, wait=lambda s: False, **kw):
    upd = OU.OhlcvUpdate(syms, **kw)
    upd._stop.wait = lambda timeout=None: wait(timeout) or upd._stop.is_set()
    return upd, upd.run()


def test_the_8_tickers_without_internet(world, monkeypatch):
    """The audit's test: it said "8 updated, 0 errors"."""
    monkeypatch.setattr(config, "NET_WAIT_MAX_HOURS", 0.0)
    syms = [f"T{i}" for i in range(8)]
    for s in syms:
        save(s, frame(DAYS[:-1]))
    line = Line(monkeypatch, syms)
    line.up = False
    upd, res = run(syms)
    assert res.updated == 0 and res.unanswered == 8 and res.incomplete


def test_a_lost_connection_is_waited_for_and_every_ticker_arrives(world, monkeypatch):
    syms = [f"T{i:03d}" for i in range(60)]
    for s in syms:
        save(s, frame(DAYS[:-1]))
    line = Line(monkeypatch, syms)
    real = line.answer

    def answer(sym):
        if len(line.asked) == 20 and not line.waits:
            line.up = False
        return real(sym)
    Yahoo(monkeypatch, answer)

    def wait(seconds):
        line.waits += 1
        if line.waits >= 5:
            line.up = True
        return False
    upd, res = run(syms, wait=wait)
    assert line.waits == 5, "tested every NET_WAIT_EVERY_SEC until it was back"
    assert (res.updated, res.errors, res.unanswered, res.incomplete) == (60, 0, 0, "")
    assert all(read(s).index[-1] == D22 for s in syms)
    assert any("No internet connection: waiting" in ln for ln in res.lines)
    assert any("connection is back" in ln for ln in res.lines)
    lost = len(line.asked) - 60
    assert 0 < lost < 35, "the batch ended after a few failures instead of asking all"


def test_still_gone_after_the_limit_is_not_a_finished_update(world, monkeypatch):
    monkeypatch.setattr(config, "NET_WAIT_MAX_HOURS", 0.0)
    syms = [f"T{i:03d}" for i in range(40)]
    for s in syms:
        save(s, frame(DAYS[:-1]))
    line = Line(monkeypatch, syms)
    line.up = False
    upd, res = run(syms)
    assert res.gave_up and res.incomplete and res.updated == 0
    assert sorted(upd.unanswered) == syms and res.failed_tickers == [], \
        "nothing to blacklist: they were not answered for"
    assert any("NOT complete" in ln for ln in res.lines)
    line.up = True
    assert upd.work_left == 40 and upd.try_again() and upd.work_left == 0
    assert all(read(s).index[-1] == D22 for s in syms) and not upd.incomplete


def test_a_few_failures_are_asked_once_more_the_same_night(world, monkeypatch):
    syms = [f"T{i:03d}" for i in range(30)]
    for s in syms:
        save(s, frame(DAYS[:-1]))
    line = Line(monkeypatch, syms)
    line.bad = {"T003": 1, "T017": 1, "T020": 9}
    upd, res = run(syms)
    assert (res.updated, res.errors, res.unanswered) == (29, 1, 1)
    assert upd.unanswered == ["T020"] and line.asked.count("T003") == 2
    assert res.incomplete == "", "one ticker is not a failed update"


def test_too_many_unanswered_is_not_finished(world, monkeypatch):
    monkeypatch.setattr(config, "OHLCV_FAILED_MAX", 3)
    syms = [f"T{i:03d}" for i in range(30)]
    for s in syms:
        save(s, frame(DAYS[:-1]))
    line = Line(monkeypatch, syms)
    line.bad = {s: 9 for s in syms[::7]}
    upd, res = run(syms)
    assert res.unanswered == 5 and res.incomplete == "5 of 30 ticker(s) got no answer"


def test_a_rate_limit_ends_the_batch_and_backs_off(world, monkeypatch):
    """429s are answers of a kind: no waiting for a connection, but the batch
    stops at once instead of sending 200 requests into it."""
    from yfinance.exceptions import YFRateLimitError
    syms = [f"T{i:03d}" for i in range(120)]
    for s in syms:
        save(s, frame(DAYS[:-1]))
    full = frame(DAYS)
    state = SimpleNamespace(limited=False, asked=0, waits=[])

    def answer(sym):
        state.asked += 1
        if state.asked == 31:
            state.limited = True
        return YFRateLimitError() if state.limited else full
    Yahoo(monkeypatch, answer)

    def wait(seconds):
        state.waits.append(seconds)
        if len(state.waits) == 2:
            state.limited = False
        return False
    upd, res = run(syms, wait=wait)
    assert state.waits[:2] == [30, 60] and res.updated == 120 and not res.gave_up
    assert state.asked < 120 + 30


def test_every_ticker_answers_but_the_session_is_not_there_yet(world, monkeypatch):
    """Judged by the newest bar it got, such a night looked healthy."""
    syms = [f"T{i:03d}" for i in range(120)]
    for s in syms:
        save(s, frame(DAYS[:-2]))
    line = Line(monkeypatch, syms)
    line.full = {s: frame(DAYS[:-1]) for s in syms}
    upd, res = run(syms)
    assert "no 2026-12-22 bar for 120 of 120" in res.incomplete and upd.work_left == 120
    monkeypatch.setattr(config, "REFERENCE_TICKERS", ["T000", "T001"])
    assert not upd.try_again() and upd.work_left == 120
    line.full = {s: frame(DAYS) for s in syms}
    assert upd.try_again() and upd.work_left == 0 and read("T100").index[-1] == D22


def test_a_quiet_ticker_is_not_an_update(world, monkeypatch):
    from yfinance.exceptions import YFPricesMissingError
    for s in ("A", "B"):
        save(s, frame(DAYS[:-1]))
    Yahoo(monkeypatch, {"A": frame(DAYS), "B": YFPricesMissingError("B", " (1d a -> b)")})
    upd, res = run(["A", "B"])
    assert res.lines[-1].startswith("OHLCV update complete: 1 updated, 0 errors, 1 with nothing") \
        or any(ln.startswith("OHLCV update complete: 1 updated, 0 errors, 1 with nothing new")
               for ln in res.lines)
    assert res.updated == 1


def test_the_test_before_the_download(world, monkeypatch):
    monkeypatch.setattr(config, "REFERENCE_TICKERS", ["A", "B", "C"])
    good, empty = frame(DAYS), frame(DAYS, nulls=[D22])
    ans = {"A": good, "B": good, "C": empty}
    Yahoo(monkeypatch, ans)
    assert OU.newest_session_ready() is True
    ans.update(A=empty, B=frame(DAYS[:-1]))
    assert OU.newest_session_ready() is False
    ans.update(A=offline(), B=offline(), C=offline())
    assert OU.newest_session_ready() is None


# ── Empty bars: quotes, hourly bars, and Yahoo's own later ─────────────

def quote(sym, close=101.0, at=datetime(2026, 12, 22, 16, 0, tzinfo=ET), **kw):
    return {"symbol": sym, "regularMarketTime": int(at.timestamp()), "marketState": "CLOSED",
            "regularMarketOpen": 100.0, "regularMarketDayHigh": 102.0, "regularMarketDayLow": 99.0,
            "regularMarketPrice": close, "regularMarketVolume": 5000, **kw}


def test_the_2026_12_22_night_ends_with_prices(world, monkeypatch):
    syms = [f"T{i:03d}" for i in range(250)]
    for s in syms:
        save(s, frame(DAYS[:-1]))
    line = Line(monkeypatch, syms)
    line.full = {s: frame(DAYS, nulls=[D22]) for s in syms}
    pages = []
    monkeypatch.setattr(PF, "_quote_page", lambda part: pages.append(len(part)) or [
        quote(s) for s in part if s != "T007"])
    upd, res = run(syms)
    assert pages == [200, 50]
    row = read("T001").loc[D22]
    assert tuple(row[["Open", "High", "Low", "Close", "Volume"]]) == (100, 102, 99, 101, 5000)
    assert upd.health.null_count == 1 and not upd.waiting_for_prices and not res.incomplete
    assert not any("SUSPECT" in ln for ln in res.lines)
    assert pd.isna(read("T007").loc[D22, "Close"])
    led = PF.load_ledger()["filled"]["2026-12-22"]
    assert len(led) == 249 and led["T001"] == "quote"


@pytest.mark.parametrize("q", [
    quote("A", at=datetime(2026, 12, 21, 16, 0, tzinfo=ET)),        # another session
    quote("A", marketState="REGULAR"),                              # not over yet
    quote("A", close=None), quote("A", close=0), quote("A", regularMarketDayLow=150.0),
    quote("A", regularMarketTime=None),
])
def test_a_quote_that_is_not_the_sessions_bar_is_refused(q):
    assert PF.quote_bar(q, D22) is None


def test_a_priced_bar_is_never_touched_and_no_row_is_added(world):
    save("A", frame(DAYS[:-1], nulls=["2026-12-18"]))
    bar = {"Open": 1, "High": 1, "Low": 1, "Close": 1, "Volume": 1}
    assert PF.write_bars("A", {D21: bar, D22: bar}) == []
    assert PF.write_bars("A", {"2026-12-18": bar}) == [pd.Timestamp("2026-12-18")]
    df = read("A")
    assert df.index[-1] == D21 and df.loc[D21, "Close"] == 100 and len(df) == len(DAYS) - 1
    assert df.loc["2026-12-18", "Volume"] == 1000, "volume is only revised up"


@pytest.mark.parametrize("change", [{"Close": 0}, {"Close": float("nan")}, {"High": 0.5},
                                    {"Low": 1.5}, {"Open": None}])
def test_a_bar_that_makes_no_sense_is_not_written(world, change):
    save("A", frame(DAYS[:-1], nulls=["2026-12-18"]))
    bar = {"Open": 1, "High": 1, "Low": 1, "Close": 1, "Volume": 1, **change}
    assert PF.write_bars("A", {"2026-12-18": bar}) == []
    assert pd.isna(read("A").loc["2026-12-18", "Close"])


def test_yahoos_own_bar_replaces_a_filled_one_and_closes_it(world, monkeypatch):
    """Its volume is a tenth of the filled one, which normally means the older
    bar is kept; and it is older than the refetch overlap."""
    old = pd.Timestamp("2026-12-08")
    save("A", frame(DAYS[:-1], volume=50000))
    PF.update_ledger(filled=[("A", old, "hourly")])
    real = frame(DAYS, volume=5000)
    real.iloc[real.index.tz_localize(None).get_loc(old), 3] = 100.5
    y = Yahoo(monkeypatch, {"A": real})
    monkeypatch.setattr(PF, "date", SimpleNamespace(today=lambda: D22.date(),
                                                    fromisoformat=date.fromisoformat))
    upd, res = run(["A"])
    assert y.asked == [("A", "2026-12-08")], "one request, reaching back to that day"
    df = read("A")
    assert df.loc[old, "Close"] == 100.5 and df.loc[old, "Volume"] == 5000
    assert df.loc["2026-12-18", "Volume"] == 50000, "the usual rule for the others"
    assert PF.load_ledger()["filled"] == {}
    assert any("1 filled bar(s) replaced by Yahoo's daily one" in ln for ln in res.lines)


def test_a_dividend_on_a_filled_day_still_re_anchors(world, monkeypatch):
    save("A", frame(DAYS[:-1]))
    PF.update_ledger(filled=[("A", D21, "quote")])
    real = frame(DAYS, 98.0, dividends={D21: 2.0})
    y = Yahoo(monkeypatch, {"A": real})
    r = DE.download_one("A", ask_again=[D21], filled_days=[D21])
    assert len(y.asked) == 2 and not r.was_incremental, "the full history was asked for"
    assert (read("A")["Close"] == 98.0).all() and r.settled_days == [D21]
    # On a day Yahoo itself had priced it is old news only once the older prices
    # have it (10.0.2, BUG-10.0.1-04: it used to be skipped either way).
    save("B", frame(DAYS[:-1]))
    y.answers["B"] = real
    assert not DE.download_one("B").was_incremental and (read("B")["Close"] == 98.0).all()
    assert DE.download_one("B").was_incremental


def hourly(days, close=100.0, *, factor=1.0):
    rows = []
    for d in days:
        for h in range(7):
            t = pd.Timestamp(d) + pd.Timedelta(hours=9.5 + h)
            rows.append((t.tz_localize("America/New_York"), close - 1 + h * 0.2))
    idx = pd.DatetimeIndex([t for t, _ in rows])
    c = np.array([c for _, c in rows]) * factor
    return pd.DataFrame({"Open": c, "High": c + .5, "Low": c - .5, "Close": c, "Volume": 100}, index=idx)


def test_an_older_empty_day_is_asked_again_then_filled_hour_by_hour(world, monkeypatch):
    old = pd.Timestamp("2026-12-08")
    for s in ("A", "B"):
        save(s, frame(DAYS[:-1], close=100.2, nulls=[old]))
    y = Yahoo(monkeypatch, {"A": frame(DAYS, 100.2), "B": frame(DAYS, 100.2, nulls=[old])})
    asked = []
    # split since then, or dividends: the hourly prices are twice the file's
    monkeypatch.setattr(PF, "_hourly", lambda s, a, b: asked.append((s, a, b)) or hourly(
        [d for d in DAYS if a <= d.date() < b], factor=2.0))
    upd, res = run(["A", "B"])
    assert {start for _s, start in y.asked} == {"2026-12-08"}
    assert read("A").loc[old, "Close"] == 100.2 and [s for s, *_ in asked] == ["B"], \
        "A came with the daily bar"
    b = read("B").loc[old]
    assert b["Close"] == pytest.approx(100.2) and b["Open"] == pytest.approx(99.0)
    assert b["High"] == pytest.approx(100.45) and b["Volume"] == 1000
    assert any("1 earlier empty day(s) of 1 ticker(s) filled" in ln for ln in res.lines)


def test_a_day_without_trades_is_asked_three_times_not_for_ever(world, monkeypatch):
    old = pd.Timestamp("2026-12-08")
    save("A", frame(DAYS, nulls=[old]))
    upd = OU.OhlcvUpdate(["A"])
    for _ in range(config.PRICE_FILL_MAX_TRIES):
        upd._find_earlier_days({"A"}, D22)
        assert upd._ask_again == {"A": [old]}
        assert PF.fill_from_hourly("A", [old]) == []
    upd._find_earlier_days({"A"}, D22)
    assert upd._ask_again == {}


def test_hourly_bars_on_another_basis_are_refused(world):
    cached = frame(DAYS)
    cached.iloc[:20, 3] = 50.0
    daily = PF.daily_from_hourly(hourly(DAYS))
    assert PF.bars_on_cached_basis(daily, cached, [D22]) == {}


def test_the_ledger_forgets_after_a_month_and_survives_a_broken_file(world):
    PF.update_ledger(filled=[("A", "2020-01-02", "quote"), ("A", date.today(), "quote")])
    assert list(PF.load_ledger()["filled"]) == [date.today().isoformat()]
    PF.ledger_path().write_text("{broken", encoding="utf-8")
    assert PF.load_ledger() == {"filled": {}, "tried": {}}


# ── The connection test ────────────────────────────────────────────────

def test_which_failures_are_the_connection():
    from curl_cffi.requests import exceptions as ce
    import requests
    assert net.is_connection_error(ce.ConnectionError("x")) and net.is_connection_error(ce.Timeout("x"))
    assert net.is_connection_error(ce.DNSError("x")) and net.is_connection_error(TimeoutError())
    assert net.is_connection_error(requests.exceptions.ConnectTimeout())
    assert not net.is_connection_error(ce.HTTPError("404")) and not net.is_connection_error(ValueError())


def test_waiting_ends_when_it_is_back_or_stopped(monkeypatch):
    states = iter([False, False, True])
    monkeypatch.setattr(net, "online", lambda timeout=None: next(states))
    said = []
    assert net.wait_online(pause=lambda s: False, say=said.append) and len(said) == 2
    monkeypatch.setattr(net, "online", lambda timeout=None: False)
    assert not net.wait_online(pause=lambda s: True)


def test_waiting_ends_after_the_longest_wait(monkeypatch):
    clock = [0.0]

    def pause(sec):
        clock[0] += sec
        assert clock[0] < 10 * 3600, "it waits for ever"
        return False
    monkeypatch.setattr(net, "time", SimpleNamespace(monotonic=lambda: clock[0]))
    monkeypatch.setattr(net, "online", lambda timeout=None: False)
    said = []
    assert not net.wait_online(pause=pause, say=said.append, max_hours=2)
    assert 2 * 3600 <= clock[0] <= 2 * 3600 + config.NET_WAIT_EVERY_SEC
    assert "Still no internet" in said[-1]
