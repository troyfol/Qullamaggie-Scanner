"""9.7.0 (BUG-9.6.0-02): newest bars that came back without a price.

2026-12-18, 00:00-02:03: 53% of the 12-17 bars had none. Yahoo had them from
about 01:25 on, but nothing asked again: a bar was "current" by its date
alone, so they stayed empty until the night after the next session. Now an
update treats an empty newest bar as missing, tries those tickers once more at
its end, and a background job goes on trying for a while (owner, 2026-12-19).
"""
from __future__ import annotations

from datetime import date
from types import SimpleNamespace

import pandas as pd
import pytest

from trade_scanner_fh import config, data_engine
from trade_scanner_fh import ohlcv_update as OU
from trade_scanner_fh import refresh as R
from trade_scanner_fh import refresh_state as RS
from trade_scanner_fh.data_engine import ScrapeResult, load_suspect_sessions, save_suspect_sessions

from .test_v801_ohlcv_health import _frame, store  # noqa: F401  (fixture)
from .test_v94_refresh_engine import FakeUpdate, _steps, world  # noqa: F401  (fixture)

D16, D17 = date(2026, 12, 16), date(2026, 12, 17)
T17 = pd.Timestamp(D17)
SYMS = [f"T{i:04d}" for i in range(600)]
_REAL_UPDATE = OU.OhlcvUpdate                    # `world` puts a fake in its place


# ======================================================================
# Which tickers are empty
# ======================================================================

def test_the_footer_names_the_files_to_look_at(store):
    days = list(pd.bdate_range("2026-12-01", "2026-12-17"))
    store("OK", dates=days)
    store("EMPTY", dates=days, nulls=["2026-12-17"])
    store("OLDHOLE", dates=days, nulls=["2026-12-10"])
    store("BEHIND", dates=days[:-1], nulls=["2026-12-16"])
    syms, holed = ["OK", "EMPTY", "OLDHOLE", "BEHIND", "GONE"], set()
    spans = data_engine.cached_spans(syms, empty_close=holed)
    assert holed == {"EMPTY", "OLDHOLE", "BEHIND"} and spans["GONE"] is None
    assert spans == data_engine.cached_spans(syms), "the spans are what they were"
    assert data_engine.empty_newest_bars(syms, D17, spans, holed) == ["EMPTY"]


# ======================================================================
# The update
# ======================================================================

class Yahoo:
    """The provider: which tickers have a price on 12-17 right now."""

    def __init__(self, monkeypatch, *, priced=True):
        self.priced, self.asked, self.kw = priced, [], []
        self.fail: set = set()
        monkeypatch.setattr(OU, "download_many", self.many)

    def has(self, sym):
        return self.priced(sym, len(self.asked)) if callable(self.priced) else self.priced

    def many(self, batch, progress_cb=None, **kw):
        out = []
        for s in batch:
            r = ScrapeResult(symbol=s)
            if s in self.fail:
                r.status = "error"
            else:
                r.status, r.last_bar_date, r.last_bar_nan = "ok", T17, not self.has(s)
            self.asked.append(s)
            self.kw.append(kw)
            out.append(r)
            if progress_cb:
                progress_cb(r)
        return out


@pytest.fixture
def night(monkeypatch, tmp_path):
    """600 tickers; the session is 12-17; the higher the number, the more traded."""
    monkeypatch.setattr(config, "DATA_DIR", tmp_path)
    monkeypatch.setattr(OU, "write_anomaly_report", lambda results: 0)
    monkeypatch.setattr(config, "OHLCV_GAP_CHECK_ENABLED", False)
    monkeypatch.setattr(OU, "target_session", lambda now=None: D17)
    monkeypatch.setattr(OU, "median_dollar_volume", lambda s: float(s[1:]))
    w = SimpleNamespace(last=D16, empty=[])
    monkeypatch.setattr(OU, "cached_spans", lambda syms, **k: {
        s: (pd.Timestamp("2026-01-02"), pd.Timestamp(w.last), 200) for s in syms})
    monkeypatch.setattr(OU, "empty_newest_bars", lambda syms, day, spans, holed:
                        [s for s in syms if s in set(w.empty)] if w.last == D17 else [])
    return w


def _flag(n):
    save_suspect_sessions({"2026-12-17": {
        "flagged_by": "scheduled refresh", "tickers_on_session": 600, "null_at_flag": n,
        "pct_at_flag": 50.0, "still_null": SYMS[:n]}})


def test_the_second_try_repairs_the_2026_12_17_night(night, monkeypatch):
    """Empty through most of the pass, priced by its end."""
    y = Yahoo(monkeypatch, priced=lambda s, n: n >= 480)
    y.fail = {"T0003"}
    upd = OU.OhlcvUpdate(SYMS)
    res = upd.run()
    assert len(y.asked) == 600 + 479, "only the empty ones are asked again"
    assert y.asked[600] == "T0479" and y.asked[601] == "T0478", "the most traded first"
    assert all(kw["through"] == D17 for kw in y.kw)
    assert upd.health.null_count == 0 and upd.health.total == 599
    assert not any("SUSPECT" in ln for ln in res.lines) and load_suspect_sessions() == {}
    assert res.updated == 599 and res.errors == 1 and res.failed_tickers == ["T0003"]
    assert any("479 of 479 empty bar(s) priced by a second fetch" in ln for ln in res.lines), res.lines
    assert upd.waiting_for_prices is False


def test_yahoo_still_empty_costs_a_handful_of_requests(night, monkeypatch):
    y = Yahoo(monkeypatch, priced=False)
    upd = OU.OhlcvUpdate(SYMS)
    res = upd.run()
    assert len(y.asked) == 600 + config.OHLCV_EMPTY_RETRY_PROBE
    assert any(ln.startswith("WARNING - SUSPECT OHLCV REFRESH") for ln in res.lines)
    assert upd.waiting_for_prices and len(upd.empty_left) == 600 and upd.empty_left[0] == "T0599"
    assert upd.empty_day == D17
    assert len(load_suspect_sessions()["2026-12-17"]["still_null"]) == 600
    # Later, as the scheduled refresh does:
    assert upd.try_empty_again() is False and upd.waiting_for_prices
    y.priced = True
    assert upd.try_empty_again() is True
    assert upd.waiting_for_prices is False and upd.empty_left == []
    assert load_suspect_sessions() == {}, "the flag clears itself"


def test_a_few_dead_names_do_not_keep_it_waiting(night, monkeypatch):
    Yahoo(monkeypatch, priced=lambda s, n: n >= 600 and s not in ("T0001", "T0002"))
    upd = OU.OhlcvUpdate(SYMS)
    upd.run()
    assert upd.empty_left == ["T0002", "T0001"] and upd.waiting_for_prices is False


def test_yahoo_turning_empty_again_mid_way_keeps_it_waiting(night, monkeypatch):
    Yahoo(monkeypatch, priced=lambda s, n: 600 <= n < 700)
    upd = OU.OhlcvUpdate(SYMS)
    upd.run()
    assert upd.waiting_for_prices and len(upd.empty_left) == 500


def test_an_ordinary_night_asks_nothing_twice(night, monkeypatch):
    y = Yahoo(monkeypatch, priced=lambda s, n: s not in ("T0001", "T0002"))
    OU.OhlcvUpdate(SYMS).run()
    assert len(y.asked) == 600


def test_a_stopped_or_rate_limited_pass_is_not_tried_again(night, monkeypatch):
    y = Yahoo(monkeypatch, priced=False)
    upd = OU.OhlcvUpdate(SYMS)
    upd.gave_up = True
    upd._judge_through = D17
    upd._results = y.many(SYMS)
    upd._finish(600, 0)
    assert len(y.asked) == 600
    upd.gave_up = False
    upd._stop.set()
    upd._finish(600, 0)
    assert len(y.asked) == 600 and upd.waiting_for_prices is False
    assert not any("testing whether Yahoo" in ln for ln in upd.result.lines)


def test_a_failed_second_fetch_keeps_the_first_result(night, monkeypatch):
    y = Yahoo(monkeypatch, priced=lambda s, n: n >= 600)
    real = y.many

    def many(batch, **kw):
        if len(y.asked) >= 608:
            y.fail = {"T0100"}
        return real(batch, **kw)
    monkeypatch.setattr(OU, "download_many", many)
    upd = OU.OhlcvUpdate(SYMS)
    res = upd.run()
    assert upd.empty_left == ["T0100"] and upd.health.total == 600 and upd.health.null_count == 1
    assert res.failed_tickers == [], "the update itself had no errors"


def test_a_broken_second_try_never_breaks_the_update(night, monkeypatch):
    Yahoo(monkeypatch, priced=False)
    monkeypatch.setattr(OU, "median_dollar_volume", lambda s: (_ for _ in ()).throw(OSError("x")))
    res = OU.OhlcvUpdate(SYMS).run()
    assert res.updated == 600 and res.crashed is False
    assert any("SUSPECT" in ln for ln in res.lines)


def test_the_next_update_fetches_only_the_empty_ones(night, monkeypatch):
    """Opening the app in the morning: every file is at 12-17, 300 without a price."""
    night.last, night.empty = D17, SYMS[:300]
    _flag(300)
    y = Yahoo(monkeypatch, priced=True)
    res = OU.OhlcvUpdate(SYMS).run()
    assert sorted(y.asked) == SYMS[:300] and y.asked[0] == "T0299"
    assert res.updated == 300 and load_suspect_sessions() == {}
    # ... and when Yahoo still has none, it says so and leaves them flagged.
    _flag(300)
    y2 = Yahoo(monkeypatch, priced=False)
    upd2 = OU.OhlcvUpdate(SYMS)
    res2 = upd2.run()
    assert len(y2.asked) == 8 and res2.updated == 0 and upd2.waiting_for_prices
    assert any("Yahoo still has no 2026-12-17 prices (0 of 8 tested)" in ln for ln in res2.lines)
    assert len(load_suspect_sessions()["2026-12-17"]["still_null"]) == 300


def test_a_few_empty_ones_are_just_fetched(night, monkeypatch):
    night.last, night.empty = D17, SYMS[:12]
    y = Yahoo(monkeypatch, priced=False)
    res = OU.OhlcvUpdate(SYMS).run()
    assert y.asked == SYMS[:12] and not any("SUSPECT" in ln for ln in res.lines)


def test_a_missing_ticker_does_not_switch_the_quick_path_off(night, monkeypatch):
    """10.0.0 (BUG-9.7.2-10): a few tickers are always missing, so with them in
    the way the test-first path never ran in the live store."""
    night.last, night.empty = D17, SYMS[:200]
    monkeypatch.setattr(OU, "cached_spans", lambda syms, **k: {
        s: None if s == "NEW" else (pd.Timestamp("2026-01-02"), T17, 200) for s in syms})
    monkeypatch.setattr(OU, "_last_cached_date", lambda s: None)
    y = Yahoo(monkeypatch, priced=True)
    res = OU.OhlcvUpdate(SYMS + ["NEW"]).run()
    assert y.asked == ["NEW"] + SYMS[:200][::-1], "the missing one, then the most traded first"
    assert any("200 have no price on it" in ln and "1 missing" in ln for ln in res.lines)
    assert res.updated == 201


def test_a_few_empty_ones_join_an_update_that_has_other_work(night, monkeypatch):
    night.last, night.empty = D17, SYMS[:12]
    monkeypatch.setattr(OU, "cached_spans", lambda syms, **k: {
        s: None if s == "NEW" else (pd.Timestamp("2026-01-02"), T17, 200) for s in syms})
    monkeypatch.setattr(OU, "_last_cached_date", lambda s: None)
    y = Yahoo(monkeypatch, priced=True)
    res = OU.OhlcvUpdate(SYMS + ["NEW"]).run()
    assert y.asked == ["NEW"] + SYMS[:12]
    assert any("0 stale, 1 missing, 12 without a price on 2026-12-17" in ln for ln in res.lines)


def test_nothing_empty_is_up_to_date(night, monkeypatch):
    night.last = D17
    y = Yahoo(monkeypatch)
    res = OU.OhlcvUpdate(SYMS).run()
    assert y.asked == [] and "OHLCV data is up to date." in res.lines


def test_the_real_file_gets_its_price(store, monkeypatch, tmp_path):
    """End to end on a parquet: staleness, the fetch, the merge, the cap."""
    days = list(pd.bdate_range("2026-12-01", "2026-12-17"))
    store("T", dates=days, nulls=["2026-12-17"])
    store("U", dates=days)
    monkeypatch.setattr(config, "DATA_DIR", tmp_path)
    monkeypatch.setattr(config, "OHLCV_GAP_CHECK_ENABLED", False)
    monkeypatch.setattr(OU, "target_session", lambda now=None: D17)
    asked = []

    def raw(symbol, start, end):
        asked.append(symbol)
        return _frame(list(pd.bdate_range(start, "2026-12-18")), close=100.05)
    monkeypatch.setattr(data_engine, "_download_raw", raw)
    OU.OhlcvUpdate(["T", "U"]).run()
    df = pd.read_parquet(tmp_path / "T.parquet")
    assert asked == ["T"] and df["Close"].iloc[-1] == 100.05
    assert df.index[-1].date() == D17, "nothing after the session"


# ======================================================================
# The launch gates: no new close, but empty bars to fetch
# ======================================================================

def test_the_daily_refresh_gate_opens_for_flagged_bars(world):
    R.run("daily", R.Options(sweeps=False))
    assert len(FakeUpdate.calls) == 1
    save_suspect_sessions({OU.target_session().isoformat(): {
        "tickers_on_session": 600, "null_at_flag": 300, "still_null": ["AAA", "BBB"]}})
    assert OU.empty_bars_waiting() == 2
    rep = R.run("daily", R.Options(sweeps=False))
    assert dict(_steps(rep))["ohlcv"] == "ok" and len(FakeUpdate.calls) == 2
    save_suspect_sessions({"2020-01-02": {"still_null": ["AAA"]}})   # an old session: no
    assert OU.empty_bars_waiting() == 0
    assert dict(_steps(R.run("daily", R.Options(sweeps=False))))["ohlcv"] == "skipped"


def test_the_app_gate_opens_too(monkeypatch):
    from trade_scanner_fh.gui import main_window as mw
    said = []
    w = SimpleNamespace(
        _qsettings=lambda: SimpleNamespace(value=lambda k: None), _OHLCV_LAST_RUN_KEY="k",
        log_panel=SimpleNamespace(write_line=said.append))
    monkeypatch.setattr(mw.refresh_state, "effective_stamp", lambda *a: "2099-01-01T00:00:00")
    monkeypatch.setattr(mw, "empty_bars_waiting", lambda: 7093)
    assert mw.MainWindow._is_ohlcv_due(w) is True
    assert "7,093 ticker(s) still have no price" in said[-1]
    monkeypatch.setattr(mw, "empty_bars_waiting", lambda: 0)
    assert mw.MainWindow._is_ohlcv_due(w) is False and "current" in said[-1]


# ======================================================================
# The scheduled refresh keeps trying
# ======================================================================

class WaitingUpdate(FakeUpdate):
    """An update that ended with 300 empty bars; Yahoo has them at try `ready_at`."""
    ready_at = 3
    made: list = []

    def __init__(self, *a, **k):
        super().__init__(*a, **k)
        self.tries, self.empty_left, self.waiting_for_prices = 0, SYMS[:300], False
        self.empty_day = D17
        self.health = SimpleNamespace(total=600, session=T17, null_count=300, pct=50.0)
        WaitingUpdate.made.append(self)

    @property
    def work_left(self):
        return len(self.empty_left) if self.waiting_for_prices else 0

    def run(self):
        res = super().run()
        res.lines.append("WARNING - SUSPECT OHLCV REFRESH: 300/600")
        self.waiting_for_prices = True
        return res

    def try_again(self):
        self.tries += 1
        if self.tries < self.ready_at:
            return False
        self.empty_left, self.waiting_for_prices = ["T0001"], False
        self.health = SimpleNamespace(total=600, session=T17, null_count=1, pct=0.2)
        return True


@pytest.fixture
def waiting(world, monkeypatch):
    """`world` with that update, and a clock the 15-minute waits move on."""
    monkeypatch.setattr(OU, "OhlcvUpdate", WaitingUpdate)
    WaitingUpdate.made, WaitingUpdate.ready_at = [], 3
    clock = SimpleNamespace(t=1000.0, waits=[], stop_at=None)
    monkeypatch.setattr(R, "time", SimpleNamespace(monotonic=lambda: clock.t))
    made = R.Run.__init__

    def init(self, *a, **k):
        made(self, *a, **k)
        real = self.stop_event

        def wait(timeout=None):
            clock.waits.append(timeout)
            clock.t += timeout
            if clock.stop_at == len(clock.waits):
                real.set()
            return real.is_set()
        self.stop_event = SimpleNamespace(set=real.set, is_set=real.is_set, wait=wait)
    monkeypatch.setattr(R.Run, "__init__", init)
    world["clock"] = clock
    return world


def test_a_job_tries_again_every_15_minutes_until_yahoo_has_them(waiting):
    rep = R.run("daily", job="Daily refresh")
    assert waiting["clock"].waits == [900.0, 900.0]
    names = [n for n, _ in _steps(rep)]
    assert names.index("earnings") < names.index("empty-prices") < names.index("attributes")
    step = next(s for s in rep["steps"] if s["name"] == "empty-prices")
    assert step["status"] == "ok" and step["counts"]["repaired"] == 299 and step["counts"]["tries"] == 3
    assert step["counts"]["last_bar"]["null"] == 1
    assert rep["warnings"] == [], "what the warning was about is put right"
    assert dict(_steps(rep))["ohlcv"] == "ok"
    assert len(waiting["splits"]) == 2, "the split artifacts are rebuilt on the new prices"
    assert "299 empty prices filled" in R.toast_text(rep)


def test_it_gives_up_after_three_hours_and_says_what_comes_next(waiting):
    WaitingUpdate.ready_at = 999
    rep = R.run("daily", job="Daily refresh")
    assert sum(waiting["clock"].waits) == 3 * 3600 and WaitingUpdate.made[0].tries == 13
    assert dict(_steps(rep))["empty-prices"] == "warning" and dict(_steps(rep))["ohlcv"] == "warning"
    assert len(waiting["splits"]) == 1, "nothing new to rebuild them on"
    assert len(rep["warnings"]) == 1, rep["warnings"]
    w = rep["warnings"][0]
    assert "300 ticker(s) have no 2026-12-17 price" in w and "Opening the app" in w
    assert "300 still empty" in R.toast_text(rep)
    assert RS.get_stamp(RS.OHLCV), "the update itself is done; the flag reopens the gate"


def test_the_progress_window_shows_what_is_missing_not_the_last_test(waiting):
    seen = []
    tracker = SimpleNamespace(
        plan=lambda t: None, begin=lambda t: None, end=lambda *a: None, line=lambda t: None,
        stop_requested=lambda: False, count=lambda d, t, detail=None: seen.append((d, t, detail)))
    run = R.Run("daily", R.Options(sweeps=False), job="Daily refresh", tracker=tracker)
    R.run("daily", job="Daily refresh", run_obj=run)
    waits = [s for s in seen if s[2] and "next test at" in s[2]]
    assert [w[:2] for w in waits] == [(0, 300), (0, 300)]
    after = [seen[seen.index(w) + 1] for w in waits]
    assert all(a[2] == "" for a in after), "the note goes when the waiting does"


def test_a_typed_refresh_tries_once_and_does_not_wait(waiting):
    rep = R.run("daily")
    assert waiting["clock"].waits == [] and WaitingUpdate.made[0].tries == 1
    assert "after 1 more try." in rep["warnings"][0]


def test_stop_ends_the_waiting(waiting):
    WaitingUpdate.ready_at = 999
    waiting["clock"].stop_at = 2
    rep = R.run("daily", job="Daily refresh")
    assert rep["stopped"] is True and len(waiting["clock"].waits) == 2
    assert WaitingUpdate.made[0].tries == 2, "no further request after Stop"
    assert dict(_steps(rep))["empty-prices"] == "stopped"
    assert dict(_steps(rep))["attributes"] == "stopped"


def test_stop_in_the_middle_of_the_repair_lets_go_at_once(waiting, monkeypatch):
    real = WaitingUpdate.try_again

    def partly(self):
        real(self)
        self.empty_left = SYMS[:100]
        self.stop_event.set()
        return True
    monkeypatch.setattr(WaitingUpdate, "try_again", partly)
    WaitingUpdate.ready_at = 1
    rep = R.run("daily", job="Daily refresh")
    step = next(s for s in rep["steps"] if s["name"] == "empty-prices")
    assert step["status"] == "stopped" and step["counts"]["repaired"] == 200
    assert len(waiting["splits"]) == 1, "no minute-long rebuild after Stop; the next launch does it"


def test_refresh_ohlcv_on_its_own_does_it_too(waiting):
    rep = R.run("ohlcv", job="Prices")
    assert [n for n, _ in _steps(rep)] == ["schema", "ohlcv", "empty-prices"]


def test_an_ordinary_night_has_no_such_step(world):
    assert "empty-prices" not in dict(_steps(R.run("daily")))


def test_the_real_updater_inside_the_real_refresh(world, night, monkeypatch):
    """Nothing between them faked: Yahoo is empty for the update, its second
    try and the first later one, then has everything but two dead names."""
    from trade_scanner_fh import ticker_universe
    monkeypatch.setattr(OU, "OhlcvUpdate", _REAL_UPDATE)
    uni = pd.DataFrame({"symbol": SYMS, "etf": False, "adr": False})
    uni.to_csv(config.TICKER_CSV, index=False)
    monkeypatch.setattr(ticker_universe, "refresh_universe", lambda **k: uni)
    monkeypatch.setattr(config, "REFERENCE_TICKERS", [])
    monkeypatch.setattr(config, "OHLCV_EMPTY_RETRY_EVERY_MIN", 0.0)      # floored to 1 s
    y = Yahoo(monkeypatch, priced=lambda s, n: n >= 616 and s not in ("T0001", "T0002"))
    rep = R.run("daily", R.Options(sweeps=False), job="Daily refresh")
    step = next(s for s in rep["steps"] if s["name"] == "empty-prices")
    assert step["counts"] == {"session": "2026-12-17", "repaired": 598, "left": 2, "tries": 2,
                              "last_bar": {"session": "2026-12-17", "null": 2, "on_session": 600,
                                           "pct": 0.3}}
    assert len(y.asked) == 600 + 8 + 8 + 600 and rep["warnings"] == [] and rep["ok"]
    assert load_suspect_sessions() == {} and OU.empty_bars_waiting() == 0
    # The next run the same night has nothing to do.
    assert dict(_steps(R.run("daily", R.Options(sweeps=False))))["ohlcv"] == "skipped"
