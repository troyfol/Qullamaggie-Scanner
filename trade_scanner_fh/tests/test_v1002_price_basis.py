"""10.0.2 — prices that stayed on the wrong basis.

BUG-10.0.1-04: a split or dividend that Yahoo sends late falls on a day the
file already has, so the update never converted the older prices (DPU 1-for-50,
ETHA 1-for-3, EWT's dividend of 2026-12-10). BUG-10.0.1-06: one that Yahoo takes
back leaves them converted (JZ 1-for-15). `_basis_moved` sees both from the days
the update asks for again anyway.

BUG-10.0.1-05: the check that holds such files out of scans knew only the
other direction, and judged nothing when the ex-date's own bar was empty.
"""
from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from trade_scanner_fh import config, data_engine as de

NAN = float("nan")


def _frame(rows, *, splits=None, dividends=None, volume=1_000):
    """`rows` = {date: close}."""
    days = pd.DatetimeIndex(pd.to_datetime(list(rows)), name="Date")
    close = np.array(list(rows.values()), dtype=float)
    splits, dividends = splits or {}, dividends or {}
    return pd.DataFrame(
        {"Open": close, "High": close * 1.01, "Low": close * 0.99, "Close": close,
         "Volume": [volume] * len(days),
         "Stock Splits": [splits.get(d, 0.0) for d in rows],
         "Dividends": [dividends.get(d, 0.0) for d in rows]}, index=days)


@pytest.fixture
def store(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "PARQUET_DIR", tmp_path)
    de.clear_ohlcv_cache()

    def put(rows, **kw):
        _frame(rows, **kw)[de._STORED_COLUMNS].to_parquet(tmp_path / "T.parquet")

    def closes():
        d = pd.read_parquet(tmp_path / "T.parquet")
        return {str(i.date()): round(float(c), 4) for i, c in d["Close"].items()}
    put.closes = closes
    put.read = lambda: pd.read_parquet(tmp_path / "T.parquet")
    return put


@pytest.fixture
def yahoo(monkeypatch):
    """Yahoo's answers in order; `calls` holds the start dates asked for."""
    calls = []

    def answers(*frames):
        def fake(symbol, start, end):
            calls.append(start)
            return frames[min(len(calls), len(frames)) - 1].copy()
        monkeypatch.setattr(de, "_download_raw", fake)
        return calls
    return answers


OLD = {"2026-12-11": 0.60, "2026-12-14": 0.554, "2026-12-15": 0.433, "2026-12-16": 0.38}
NEW = {d: c * 50 for d, c in OLD.items()}


# ── the update ──────────────────────────────────────────────────────────

def test_a_split_that_comes_a_day_late_converts_the_older_prices(store, yahoo):
    """DPU: the split's day was stored empty, and the split came the next night."""
    store({**OLD, "2026-12-17": NAN})
    now = _frame({**NEW, "2026-12-17": 18.5, "2026-12-18": 19.0}, splits={"2026-12-17": 0.02})
    calls = yahoo(now, now)
    res = de.download_one("T")
    assert res.status == "ok" and len(calls) == 2, "no full download"
    assert store.closes() == {**{d: round(c, 4) for d, c in NEW.items()},
                              "2026-12-17": 18.5, "2026-12-18": 19.0}
    assert store.read().loc["2026-12-17", "Stock Splits"] == 0.02


def test_a_forward_split_too(store, yahoo):
    store({"2026-08-19": 680.0, "2026-08-20": 690.0, "2026-08-21": 685.04, "2026-08-24": NAN})
    now = _frame({"2026-08-19": 340.0, "2026-08-20": 345.0, "2026-08-21": 342.52,
                  "2026-08-24": 324.12, "2026-08-25": 325.0}, splits={"2026-08-24": 2.0})
    calls = yahoo(now, now)
    de.download_one("T")
    assert len(calls) == 2 and store.closes()["2026-08-21"] == 342.52


@pytest.mark.parametrize("factor", [0.9965, 0.98, 0.64])
def test_a_dividend_that_comes_a_day_late(store, yahoo, factor):
    """From a monthly fund's 0.35% to a 36% distribution."""
    old = {"2026-12-07": 50.0, "2026-12-08": 51.0, "2026-12-09": 52.0}
    store({**old, "2026-12-10": NAN})
    now = _frame({**{d: c * factor for d, c in old.items()}, "2026-12-10": 50.0,
                  "2026-12-11": 50.5}, dividends={"2026-12-10": 52.0 * (1 - factor)})
    calls = yahoo(now, now)
    de.download_one("T")
    assert len(calls) == 2
    assert store.closes()["2026-12-07"] == round(50.0 * factor, 4)


def test_a_split_yahoo_took_back_is_undone(store, yahoo):
    """JZ: converted for a 1-for-15 that disappeared the next night."""
    store({"2026-12-17": 20.70, "2026-12-18": 19.95, "2026-12-21": 20.85, "2026-12-23": 1.14})
    now = _frame({"2026-12-17": 1.38, "2026-12-18": 1.33, "2026-12-21": 1.39, "2026-12-24": 1.215})
    calls = yahoo(now, now)
    de.download_one("T")
    assert len(calls) == 2
    assert store.closes() == {"2026-12-17": 1.38, "2026-12-18": 1.33, "2026-12-21": 1.39,
                              "2026-12-24": 1.215}


def test_an_event_older_than_the_days_asked_again(store, yahoo):
    """Nothing in the answer says why, and every day differs by the same factor."""
    store({**OLD, "2026-12-17": 0.37})
    now = _frame({**NEW, "2026-12-17": 18.5, "2026-12-18": 19.0})
    calls = yahoo(now, now)
    de.download_one("T")
    assert len(calls) == 2 and store.closes()["2026-12-11"] == 30.0


def test_the_next_night_does_not_download_it_all_again(store, yahoo):
    store({**OLD, "2026-12-17": NAN})
    now = _frame({**NEW, "2026-12-17": 18.5, "2026-12-18": 19.0}, splits={"2026-12-17": 0.02})
    calls = yahoo(now, now, now)
    de.download_one("T")
    de.download_one("T")
    assert len(calls) == 3


@pytest.mark.parametrize("again", [
    {"2026-12-14": 10.0, "2026-12-15": 10.2, "2026-12-16": 10.1},        # the same
    {"2026-12-14": 10.0, "2026-12-15": 10.2, "2026-12-16": 12.9},        # the last bar was provisional
    {"2026-12-14": 10.0005, "2026-12-15": 10.2005, "2026-12-16": 10.1},  # a rounding
    {"2026-12-14": 10.4, "2026-12-15": 10.2, "2026-12-16": 10.1},        # one corrected print
    {"2026-12-14": 10.4, "2026-12-15": 9.7, "2026-12-16": 10.1},         # two that don't agree
])
def test_ordinary_corrections_are_no_other_basis(store, yahoo, again):
    store({"2026-12-14": 10.0, "2026-12-15": 10.2, "2026-12-16": 10.1})
    calls = yahoo(_frame({**again, "2026-12-17": 10.3}))
    assert de.download_one("T").status == "ok"
    assert len(calls) == 1 and "2026-12-17" in store.closes()


@pytest.mark.parametrize("kw, n", [
    (dict(splits={"2026-12-15": 0.1}), 2),
    (dict(dividends={"2026-12-15": 90.0}), 1),      # would move it x0.53, not x10
    (dict(splits={"2026-12-15": 0.5}), 1),          # x2, not x10
    (dict(splits={"2026-12-14": 0.1}), 1),          # on the day itself: not before it
    (dict(), 1),
])
def test_one_day_alone_needs_a_reason(store, yahoo, kw, n):
    store({"2026-12-14": 10.0, "2026-12-15": NAN})
    now = _frame({"2026-12-14": 100.0, "2026-12-15": 101.0, "2026-12-16": 102.0}, **kw)
    calls = yahoo(now, now)
    de.download_one("T")
    assert len(calls) == n


def test_days_another_source_filled_do_not_count():
    old = _frame({"2026-12-14": 10.05, "2026-12-15": 10.25, "2026-12-16": 10.1, "2026-12-17": 10.0})
    new = _frame({"2026-12-14": 10.0, "2026-12-15": 10.2, "2026-12-16": 10.1, "2026-12-17": 10.0})
    last = pd.Timestamp("2026-12-17")
    assert de._basis_moved(old, new, last) is not None
    filled = [pd.Timestamp("2026-12-14"), pd.Timestamp("2026-12-15")]
    assert de._basis_moved(old, new, last, filled) is None


def test_time_zones_may_differ():
    old = _frame({**OLD, "2026-12-17": NAN})
    new = _frame({**NEW, "2026-12-17": 18.5}).tz_localize("America/New_York")
    move = de._basis_moved(old, new, pd.Timestamp("2026-12-17", tz="America/New_York"))
    assert (round(move.factor, 6), move.until, move.days) == (50.0, pd.Timestamp("2026-12-16"), 4)


@pytest.mark.parametrize("old, new", [(None, _frame(NEW)), (_frame(OLD), _frame({})),
                                      (_frame({}), _frame(NEW)),
                                      (_frame({"2026-12-14": -1.0, "2026-12-15": 0.0}), _frame(NEW))])
def test_nothing_to_compare(old, new):
    assert de._basis_moved(old, new, pd.Timestamp("2026-12-17")) is None


def test_a_deep_refresh_does_not_leave_a_jump_at_its_first_day(store, yahoo):
    store({**OLD, "2026-12-17": 18.5})
    now = _frame({"2026-12-15": 21.65, "2026-12-16": 19.0, "2026-12-17": 18.5},
                 splits={"2026-12-17": 0.02})
    full = _frame({**NEW, "2026-12-17": 18.5}, splits={"2026-12-17": 0.02})
    yahoo(now, full)
    de.download_one("T", force_start=pd.Timestamp("2026-12-15").date(), overwrite=True)
    assert store.closes()["2026-12-11"] == 30.0


# ── Yahoo no longer has the history: the file's own is converted ────────

@pytest.fixture
def long_file(store, monkeypatch):
    days = pd.bdate_range("2026-03-02", "2026-12-16")
    monkeypatch.setattr(config, "OHLCV_HISTORY_KEEP_MIN_DAYS", 5)
    return {str(d.date()): 0.5 for d in days}


def test_a_cut_history_is_converted_up_to_the_event(store, yahoo, long_file):
    store({**long_file, "2026-12-17": 25.5})
    now = _frame({"2026-12-14": 25.0, "2026-12-15": 25.0, "2026-12-16": 25.0, "2026-12-17": 25.5,
                  "2026-12-18": 26.0}, splits={"2026-12-17": 0.02}, volume=20)
    yahoo(now, now)
    res = de.download_one("T")
    d = store.read()
    assert res.history_kept and res.status == "ok" and len(d) == len(long_file) + 2
    assert d["Close"].loc[:"2026-12-16"].round(6).eq(25.0).all(), "older prices not converted"
    assert d["Close"].loc["2026-12-17":].tolist() == [25.5, 26.0], "newer prices were touched"
    assert d["Volume"].iloc[0] == 20 and d["Volume"].dtype == np.int64


def test_a_dividend_leaves_the_volume_alone(store, yahoo, long_file):
    store({**long_file, "2026-12-17": 0.49})
    now = _frame({"2026-12-14": 0.49, "2026-12-15": 0.49, "2026-12-16": 0.49, "2026-12-17": 0.49,
                  "2026-12-18": 0.48}, dividends={"2026-12-17": 0.01})
    yahoo(now, now)
    assert de.download_one("T").history_kept
    d = store.read()
    assert round(float(d["Close"].iloc[0]), 6) == 0.49 and d["Volume"].iloc[0] == 1_000


# ── the check that holds a file out of scans ────────────────────────────

def _series(before, after, ratio, *, empty=False, n=40):
    days = pd.bdate_range("2026-06-01", periods=2 * n)
    wob = 1 + 0.01 * np.sin(np.arange(2 * n))
    close = np.concatenate([np.full(n, before), np.full(n, after)]) * wob
    splits = np.zeros(2 * n)
    splits[n] = ratio
    if empty:
        close[n] = NAN
    return pd.DataFrame({"Close": close, "Stock Splits": splits}, index=days)


def _verdict(df):
    return [f.verdict for f in de.find_seams_in_frame("T", df)]


@pytest.mark.parametrize("empty", [False, True])
@pytest.mark.parametrize("before, after, ratio", [
    (1.31, 14.0, 0.1),        # never converted (DAMD)
    (78.6, 18.9, 4.0),        # never converted, forward (EMBJ)
    (0.38, 18.5, 0.02),       # DPU
    (14.0, 1.31, 0.1),        # converted twice: known since 6.1.0
    (20.0, 80.0, 4.0),
])
def test_both_directions_are_wrong_files(before, after, ratio, empty):
    assert _verdict(_series(before, after, ratio, empty=empty)) == ["UNADJUSTED"]


@pytest.mark.parametrize("empty", [False, True])
@pytest.mark.parametrize("ratio", [0.1, 4.0, 0.02, 2.0])
def test_a_converted_file_stays_in_the_scans(ratio, empty):
    assert _verdict(_series(14.0, 14.6, ratio, empty=empty)) == ["adjusted"]


def test_a_small_split_can_be_too_close_to_call():
    """x0.7 across a 2-for-1: a missed split and a bad day look alike."""
    assert de._seam_verdict(0.7, 2.0) == de._seam_verdict(1.43, 0.5) == "ambiguous"
    assert de._seam_verdict(0.5, 2.0) == de._seam_verdict(2.0, 0.5) == "UNADJUSTED"


@pytest.mark.parametrize("bars", [1, 2, 7, 10])
def test_a_basis_that_changes_before_the_ex_date(bars):
    """NBIZ, VEEA, CURX: a refresh of the last days converted only those."""
    df = _series(6.5, 22.0, 0.25)
    df["Stock Splits"] = 0.0
    df.iloc[40 + bars, 1] = 0.25
    assert _verdict(df) == ["UNADJUSTED"]


def test_a_price_that_falls_on_after_the_early_step():
    """VEEA: x20 for its 1-for-20, then down a third within the week."""
    df = _series(0.10, 1.35, 0.05)
    df.iloc[40, 0] = 2.0
    df["Stock Splits"] = 0.0
    df.iloc[41, 1] = 0.05
    assert _verdict(df) == ["UNADJUSTED"]


@pytest.mark.parametrize("change", ["far", "small", "back", "wild", "down"])
def test_an_early_step_needs_more(change):
    df = _series(6.5, 22.0, 0.25)
    df["Stock Splits"] = 0.0
    df.iloc[42, 1] = 0.25
    if change == "far":                                    # weeks before the ex-date
        df["Stock Splits"] = 0.0
        df.iloc[55, 1] = 0.25
    elif change == "small":                                # x2 before a 1-for-2
        df["Close"] = _series(11.0, 22.0, 0.5)["Close"]
        df.iloc[42, 1] = 0.5
    elif change == "back":                                 # one bad bar, and back again
        df["Close"] = _series(6.5, 6.6, 0.25)["Close"]
        df.iloc[40, 0] = 24.0
    elif change == "wild":                                 # it does that all the time
        df["Close"] *= np.where(np.arange(len(df)) % 2, 2.5, 1.0)
    elif change == "down":                                 # not what a missed 1-for-4 does
        df["Close"] = _series(22.0, 6.5, 0.25)["Close"]
    assert "UNADJUSTED" not in _verdict(df)


def test_an_ordinary_day_of_a_wild_ticker_is_no_missed_split():
    """x2 is what a 1-for-2 leaves behind, and what this one does every week."""
    df = _series(1.0, 2.0, 0.5)
    df["Close"] *= np.where(np.arange(len(df)) % 2, 1.6, 1.0)
    assert "UNADJUSTED" not in _verdict(df)


def test_a_week_without_prices_is_not_judged():
    df = _series(1.31, 14.0, 0.1)
    df.iloc[36:46, 0] = NAN
    assert _verdict(df) == ["bad_price"]


def test_it_reaches_the_list_the_scans_read(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "PARQUET_DIR", tmp_path)
    monkeypatch.setattr(config, "SPLIT_SEAM_SKIP_FILE", tmp_path / "split_seam_skip.txt")
    _series(78.6, 18.9, 4.0, empty=True).to_parquet(tmp_path / "EMBJ.parquet")
    _series(14.0, 14.6, 0.1).to_parquet(tmp_path / "FINE.parquet")
    assert de.rebuild_split_seam_skip(["EMBJ", "FINE"]) == (1, 1)
    assert set(de.load_split_seam_quarantine()) == {"EMBJ"}


@pytest.mark.parametrize("volume, moved", [(249_600, True), (16_900, False), (0, False)])
def test_a_single_day_counts_when_its_volume_moved_by_the_inverse_factor(volume, moved):
    """JZ, 2026-12-24: Yahoo withdrew a 1-for-15 and the two days before it, so one
    day was left to compare and no split in the answer to explain it."""
    old = pd.DataFrame({"Close": [20.85, 16.65, 1.14, 1.215], "Volume": [16_723, 30_896, 363_756, 35_700]},
                       index=pd.to_datetime(["2026-12-21", "2026-12-22", "2026-12-23", "2026-12-24"]))
    new = pd.DataFrame({"Close": [1.39, 1.215], "Volume": [volume, 35_700], "Stock Splits": 0.0},
                       index=pd.to_datetime(["2026-12-21", "2026-12-24"]))
    move = de._basis_moved(old, new, pd.Timestamp("2026-12-24"))
    assert (move is not None) is moved
    if moved:
        assert move.factor == pytest.approx(1 / 15, rel=0.01) and move.days == 1


def test_a_small_factor_needs_more_than_a_volume():
    old = pd.DataFrame({"Close": [100.0, 101.0], "Volume": [1_000, 1_000]},
                       index=pd.to_datetime(["2026-12-21", "2026-12-24"]))
    new = pd.DataFrame({"Close": [80.0, 101.0], "Volume": [1_250, 1_000]}, index=old.index)
    assert de._basis_moved(old, new, pd.Timestamp("2026-12-24")) is None


def test_a_single_day_counts_when_a_late_dividend_explains_it():
    old = pd.DataFrame({"Close": [100.0, 98.5]}, index=pd.to_datetime(["2026-12-22", "2026-12-24"]))
    new = pd.DataFrame({"Close": [98.0, 98.5], "Dividends": [0.0, 2.0]}, index=old.index)
    move = de._basis_moved(old, new, pd.Timestamp("2026-12-24"))
    assert move.factor == pytest.approx(0.98) and move.days == 1
    new["Dividends"] = 0.0
    assert de._basis_moved(old, new, pd.Timestamp("2026-12-24")) is None


def test_the_last_stored_bar_proves_nothing():
    """It is provisional: a second day with the factor must come from before it."""
    old = pd.DataFrame({"Close": [100.0, 100.0]}, index=pd.to_datetime(["2026-12-23", "2026-12-24"]))
    new = pd.DataFrame({"Close": [98.0, 98.0]}, index=old.index)
    assert de._basis_moved(old, new, pd.Timestamp("2026-12-24")) is None
