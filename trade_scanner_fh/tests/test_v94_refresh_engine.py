"""9.4.0: data refreshes without the app window (`refresh`).

Every network-facing function is faked; the store is a temp folder. The
daily refresh must follow the app's launch sequence, mark what it did in the
data folder's refresh_state.json, and apply the unattended rules where the
app would ask.
"""
from __future__ import annotations

import pandas as pd
import pytest

from trade_scanner_fh import app_prefs, config, ohlcv_update, refresh as R, refresh_state as RS
from trade_scanner_fh.skiplists import BlacklistManager


class FakeUpdate:
    calls: list = []
    stop_next = False
    work_left, empty_left, empty_day = 0, (), None

    def __init__(self, symbols, *, on_log=None, on_progress=None, stop_event=None, **kw):
        self.symbols, self.kw, self.stop_event = list(symbols), kw, stop_event
        FakeUpdate.calls.append(self)

    def run(self):
        res = ohlcv_update.UpdateResult(updated=len(self.symbols), errors=0)
        if FakeUpdate.stop_next:
            res.stopped = True
        return res


@pytest.fixture
def world(tmp_parquets, monkeypatch):
    """A temp store with a 5-ticker universe and every source faked."""
    from trade_scanner_fh import data_engine, earnings_history, finviz_fill, nasdaq_fill
    from trade_scanner_fh import finviz_snapshot, finviz_snapshot_fill, revisions_sweep
    from trade_scanner_fh import sector_industry, startup_passes, ticker_universe, yahoo_fill
    from trade_scanner_fh import zacks_scraper
    uni = pd.DataFrame({"symbol": ["AAA", "BBB", "CCC", "DDD", "ETF1"],
                        "etf": [False, False, False, False, True], "adr": False})
    uni.to_csv(config.TICKER_CSV, index=False)
    FakeUpdate.calls, FakeUpdate.stop_next = [], False
    calls: dict = {}

    def rec(name, ret=None):
        def f(*a, **k):
            calls.setdefault(name, []).append((a, k))
            return ret(*a, **k) if callable(ret) else ret
        return f
    monkeypatch.setattr(ohlcv_update, "OhlcvUpdate", FakeUpdate)
    monkeypatch.setattr(ohlcv_update, "newest_session_ready", lambda **k: True)
    monkeypatch.setattr(startup_passes, "pre_schema_passes", rec("pre"))
    monkeypatch.setattr(startup_passes, "post_schema_passes", rec("post"))
    monkeypatch.setattr(data_engine, "check_schema_version",
                        rec("schema", lambda: (data_engine.SCHEMA_OK, 1, 1)))
    monkeypatch.setattr(ticker_universe, "refresh_universe", rec("universe", lambda **k: uni))
    monkeypatch.setattr(data_engine, "rebuild_split_artifacts",
                        rec("splits", lambda: {"anchors": 2, "seam_tickers": 1}))

    def nasdaq(syms, black, progress_cb=None, stop_flag=None, on_give_up=None):
        progress_cb(130, 130)
        return 4, 0
    monkeypatch.setattr(nasdaq_fill, "bulk_fill_nasdaq", rec("nasdaq", nasdaq))
    monkeypatch.setattr(yahoo_fill, "find_stale_yahoo_dated_tickers", rec("ycand", lambda *a, **k: ["DDD"]))
    monkeypatch.setattr(yahoo_fill, "targeted_fill_yahoo", rec("yahoo", lambda *a, **k: (1, 0)))
    monkeypatch.setattr(earnings_history, "find_smart_refresh_candidates",
                        rec("cands", lambda *a, **k: ["AAA", "BBB"]))

    def finviz(syms, black, **k):
        k["on_empty_identified"]("BBB")
        return 1, 0
    monkeypatch.setattr(finviz_fill, "gap_fill_finviz", rec("finviz", finviz))
    monkeypatch.setattr(zacks_scraper, "has_zacks_cookies", lambda: True)

    def zacks(syms, black, **k):
        k["failed_cb"]("CCC", zacks_scraper.FAIL_NOT_FOUND)
        return 1, 1
    monkeypatch.setattr(earnings_history, "targeted_fill_zacks", rec("zacks", zacks))
    monkeypatch.setattr(finviz_snapshot, "stale_symbols", rec("fvstale", lambda u, skip=None: ["AAA"]))
    monkeypatch.setattr(finviz_snapshot, "missing_symbols", rec("fvmiss", lambda u, skip=None: ["DDD"]))
    monkeypatch.setattr(sector_industry, "missing_symbols", lambda u, skip=None: [])

    def sweep(syms, skip=None, on_not_found=None, progress=None, should_stop=None, **k):
        on_not_found("ZZZ")
        return {"fetched": len(syms), "finished": True}
    monkeypatch.setattr(finviz_snapshot_fill, "run_sweep", rec("attrs", sweep))
    monkeypatch.setattr(revisions_sweep, "covered_symbols", lambda: {"AAA", "BBB"})
    monkeypatch.setattr(revisions_sweep, "stale_symbols", lambda s, **k: ["AAA"])
    monkeypatch.setattr(revisions_sweep, "run_refresh", rec("revs", lambda syms, **k: {"fetched": 1}))
    return calls


def _steps(report):
    return [(s["name"], s["status"]) for s in report["steps"]]


def test_daily_follows_the_launch_sequence_then_the_due_sweeps(world):
    rep = R.run("daily")
    assert rep["ok"] and rep["exit_code"] == 0, rep
    assert [n for n, _ in _steps(rep)] == ["passes", "universe", "ohlcv", "splits", "nasdaq",
                                            "yahoo-dates", "earnings", "attributes"]
    # One finviz sweep brings the revisions along (10.0.0).
    sweep = world["attrs"][0]
    assert sweep[0][0] == ["AAA"] and sweep[1]["revisions_due"] == {"AAA"}
    assert "ETF1" in sweep[1]["no_quarters"] and "revs" not in world
    assert all(s in ("ok",) for _, s in _steps(rep)), _steps(rep)
    # The launch update: the universe minus the blacklist, plus the benchmarks.
    syms = FakeUpdate.calls[0].symbols
    assert {"AAA", "BBB", "CCC", "DDD", "ETF1"} <= set(syms)
    assert set(config.REFERENCE_TICKERS) <= set(syms)
    # Each step marked done in THIS data folder.
    for key in RS.STAMPS:
        if key == RS.ZACKS_SHARE_CLASSES:     # set when Zacks was asked about one
            continue
        assert bool(RS.get_stamp(key)) is (key != RS.SWEEP_BEGUN), key
    # Tickers a source doesn't cover land on its skip list with a reason.
    assert BlacklistManager(config.FINVIZ_BLACKLIST_FILE).load_entries()["BBB"][1] == "empty"
    zk = BlacklistManager(config.DATA_DIR / "zacks_blacklist.txt").load_entries()
    assert zk["CCC"][1] == "not_found"
    assert BlacklistManager(config.FINVIZ_SNAPSHOT_BLACKLIST_FILE).load_entries()["ZZZ"][1] == "not_found"
    # ETFs never reach the earnings fills; the snapshot sweep includes them.
    finviz_skip = world["finviz"][0][0][1]
    assert "ETF1" in finviz_skip
    assert "Daily refresh finished" in R.summary_line(rep)
    st = RS.read_status()
    assert st["finished"] is True and st["ok"] is True


def test_a_second_run_the_same_day_skips_what_is_done(world):
    R.run("daily")
    rep = R.run("daily")
    d = dict(_steps(rep))
    assert d["ohlcv"] == "skipped" and d["nasdaq"] == "skipped"
    assert "yahoo-dates" not in d                      # the slice rides on the sweep
    assert d["attributes"] == "skipped"
    assert d["earnings"] == "ok"                       # the smart refresh still runs
    assert len(FakeUpdate.calls) == 1


def test_no_sweeps_leaves_the_long_sweeps_out(world):
    rep = R.run("daily", R.Options(sweeps=False))
    assert "attributes" not in dict(_steps(rep))


def test_a_stopped_ohlcv_update_suppresses_the_earnings_refresh(world):
    FakeUpdate.stop_next = True
    rep = R.run("daily")
    d = dict(_steps(rep))
    assert d["ohlcv"] == "stopped" and d["earnings"] == "skipped"
    assert RS.get_stamp(RS.OHLCV) is None             # a stopped run is not marked done


def test_bulk_sized_earnings_are_skipped_unattended(world, monkeypatch):
    monkeypatch.setattr(config, "ZACKS_SMART_REFRESH_BULK_THRESHOLD", 1)
    rep = R.run("earnings")
    st = [s for s in rep["steps"] if s["name"] == "earnings"][0]
    assert st["status"] == "warning" and "limit" in st["summary"]
    assert "finviz" not in world and rep["warnings"]
    rep = R.run("earnings", R.Options(allow_bulk=True))
    assert "finviz" in world


def test_a_zacks_block_stops_zacks_only(world, monkeypatch):
    """When new cookies can't be had (9.5.0: they are tried for first; see
    test_v95_zacks_cookies.py)."""
    from trade_scanner_fh import earnings_history, zacks_browser
    monkeypatch.setattr(zacks_browser, "renew_cookies",
                        lambda **k: zacks_browser.Renewal(False, "no Firefox"))

    def blocked(syms, black, **k):
        k["progress_cb"](3, 3)
        assert k["on_block_callback"](3, None) == "stop"
        return 0, 5
    monkeypatch.setattr(earnings_history, "targeted_fill_zacks", blocked)
    rep = R.run("earnings")
    st = [s for s in rep["steps"] if s["name"] == "earnings"][0]
    assert st["status"] == "warning"
    assert any("Zacks blocked" in w for w in rep["warnings"])
    assert "finviz" in world                            # finviz still ran


def test_no_zacks_cookies_skips_zacks(world, monkeypatch):
    from trade_scanner_fh import zacks_scraper
    monkeypatch.setattr(zacks_scraper, "has_zacks_cookies", lambda: False)
    rep = R.run("earnings")
    assert any("no Zacks cookies" in w for w in rep["warnings"])
    assert "zacks" not in world


def test_the_nasdaq_switch_in_the_app_is_honoured(world, monkeypatch):
    monkeypatch.setattr(app_prefs, "_BACKEND", {app_prefs.NASDAQ_AUTO_REFRESH: "false"})
    rep = R.run("daily")
    assert dict(_steps(rep))["nasdaq"] == "skipped" and "nasdaq" not in world
    # Asked for by name, it runs.
    R.run("nasdaq")
    assert "nasdaq" in world


def test_a_registry_stamp_from_the_app_counts(world, monkeypatch):
    """Before the app has written refresh_state.json (first 9.4.0 run), the
    app's registry value still tells the refresh what was done."""
    from datetime import datetime
    monkeypatch.setattr(app_prefs, "_BACKEND", {
        RS.LEGACY_KEYS[RS.NASDAQ]: datetime.now().isoformat(timespec="seconds")})
    rep = R.run("daily")
    assert dict(_steps(rep))["nasdaq"] == "skipped"


def test_a_schema_mismatch_is_refused(world, monkeypatch):
    from trade_scanner_fh import data_engine
    monkeypatch.setattr(data_engine, "check_schema_version",
                        lambda: (data_engine.SCHEMA_NEWER, 9, 1))
    rep = R.run("daily")
    assert rep["exit_code"] == R.EXIT_STORE and "schema" in rep["refused"]
    assert not FakeUpdate.calls
    rep = R.run("ohlcv")
    assert rep["exit_code"] == R.EXIT_STORE


def test_a_stop_request_stops_the_chain(world, monkeypatch):
    from trade_scanner_fh import data_engine

    def stop_then(*a, **k):
        RS.request_stop()
        return {"anchors": 0, "seam_tickers": 0}
    monkeypatch.setattr(data_engine, "rebuild_split_artifacts", stop_then)
    rep = R.run("daily")
    d = dict(_steps(rep))
    assert d["nasdaq"] == "stopped" and d["earnings"] == "stopped"
    assert rep["stopped"] and "stopped" in R.summary_line(rep)
    assert not RS.stop_requested()                       # cleared at the end


def test_a_new_run_does_not_inherit_the_last_runs_finished_status(world, monkeypatch):
    """Found in the 2026-12-12 smoke: the status file merged, so a running
    refresh still said "finished" from the run before it and `refresh status`,
    `refresh stop` and the app's stop-and-open saw nothing running."""
    from trade_scanner_fh import data_engine
    R.run("universe")
    assert RS.read_status().get("finished") is True
    seen = {}

    def during(*a, **k):
        seen.update(RS.read_status())
        return {"anchors": 0, "seam_tickers": 0}
    monkeypatch.setattr(data_engine, "rebuild_split_artifacts", during)
    R.run("splits")
    assert seen.get("target") == "splits" and not seen.get("finished")
    assert seen.get("step") == "Split artifacts"
    assert RS.read_status().get("finished") is True


@pytest.mark.parametrize("opts,expect", [
    (R.Options(missing_only=True), {"AAA", "BBB", "CCC", "DDD", "ETF1"}),
    (R.Options(tickers=("aaa", "bbb")), {"AAA", "BBB"}),
])
def test_ohlcv_variants_pick_their_tickers(world, monkeypatch, opts, expect):
    from trade_scanner_fh import data_engine
    monkeypatch.setattr(data_engine, "cached_symbols", lambda: set())
    R.run("ohlcv", opts)
    assert set(FakeUpdate.calls[0].symbols) == expect


def test_only_a_full_update_marks_the_prices_current(world, monkeypatch):
    """Found in the 2026-12-12 smoke: `refresh ohlcv --tickers SPY,AAPL,MSFT`
    stamped the OHLCV clock, so the app's next launch would have skipped its
    update for every other ticker."""
    from trade_scanner_fh import data_engine
    monkeypatch.setattr(data_engine, "cached_symbols", lambda: set())
    R.run("ohlcv", R.Options(tickers=("SPY",)))
    assert RS.get_stamp(RS.OHLCV) is None
    R.run("ohlcv", R.Options(missing_only=True))
    assert RS.get_stamp(RS.OHLCV) is None
    R.run("ohlcv", R.Options(force=True))
    assert RS.get_stamp(RS.OHLCV) is not None


def test_deep_refresh_takes_every_cached_ticker(world, monkeypatch):
    from trade_scanner_fh import data_engine
    monkeypatch.setattr(data_engine, "cached_symbols", lambda: {"AAA", "SPY"})
    R.run("ohlcv", R.Options(deep_days=5, overwrite=False))
    up = FakeUpdate.calls[0]
    assert up.symbols == ["AAA", "SPY"]
    assert up.kw["force_days_back"] == 5 and up.kw["overwrite"] is False
    assert up.kw["run_label"] == "Deep OHLCV Refresh"


def test_a_source_gap_fill_and_spot_fill(world, monkeypatch):
    from trade_scanner_fh import finviz_fill
    monkeypatch.setattr(finviz_fill, "find_finviz_gap_tickers", lambda u, s: ["CCC"])
    R.run("finviz", R.Options(mode="gap"))
    assert world["finviz"][-1][0][0] == ["CCC"]
    R.run("finviz", R.Options(tickers=("ddd",)))
    a = world["finviz"][-1][0]
    assert a[0] == ["DDD"] and a[1] == set()             # a spot fill ignores skip lists


def test_unknown_target_is_refused():
    with pytest.raises(R.RefreshError) as e:
        R.run("everything")
    assert e.value.code == R.EXIT_REFUSED


def test_shared_rules():
    assert R.nasdaq_sweep_ok({"total": 129, "errors": 2}, 2) == (True, "")
    assert R.nasdaq_sweep_ok({"total": 129, "errors": 25}, 25)[0] is False
    assert R.nasdaq_sweep_ok({"crashed": True}, 0) == (False, "the sweep crashed")
    assert R.nasdaq_sweep_ok(None, 0) == (True, "")
    kept, n = R.trim_all_blocked(["A", "B", "C"], [{"A", "B"}, {"B"}])
    assert kept == ["A", "C"] and n == 1
    assert R.trim_all_blocked(["A"], []) == (["A"], 0)
