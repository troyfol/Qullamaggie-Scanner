"""v9.0.0 Phase 3 — the eight new OHLCV families.

Range %, Range Stair, Position in Base, BBW Percentile, ADX, Up / Down
Volume, RS Line near High and Earnings Reaction. Each value is checked
against a hand computation written here in plain Python (loops, `statistics`)
on a synthetic frame — independent of the numpy code under test — including
the N/A cases; then the funnel and the Display Only flags are checked to agree
row by row; then a back-dated scan proves no bar after the End date is read.
"""
from __future__ import annotations

import math
import statistics
import sys
from datetime import date
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

_PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
if str(_PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT))

from trade_scanner_fh import config, data_engine  # noqa: E402
from trade_scanner_fh import indicators as I  # noqa: E402
from trade_scanner_fh import scanner as S  # noqa: E402
from trade_scanner_fh.filters import earnings_reaction as ER  # noqa: E402
from trade_scanner_fh.filters import registry as R  # noqa: E402
from trade_scanner_fh.filters.spec import BuildContext  # noqa: E402
from trade_scanner_fh.gui import widgets as W  # noqa: E402

NEW = ("adx", "range_pct", "range_stair", "base_pos", "bbw_pct", "ud_vol",
       "rs_line_high", "er_reaction")
T = pd.Timestamp


# ── synthetic frames ─────────────────────────────────────────────────────

def _frame(close, high=None, low=None, volume=None, start="2024-01-02"):
    close = np.asarray(close, dtype=float)
    idx = pd.bdate_range(start, periods=len(close))
    df = pd.DataFrame({
        "Open": close,
        "High": close + 1.0 if high is None else np.asarray(high, dtype=float),
        "Low": close - 1.0 if low is None else np.asarray(low, dtype=float),
        # float32, like the store
        "Close": close.astype("float32"),
        "Volume": 1000.0 if volume is None else np.asarray(volume, dtype=float),
    }, index=idx)
    df.index.name = "Date"
    return df


def _walk(n, seed=7, start=50.0):
    rng = np.random.default_rng(seed)
    c = start + np.cumsum(rng.normal(0, 1.0, n))
    c = np.maximum(c, 1.0)
    h = c + rng.uniform(0.1, 2.0, n)
    lo = c - rng.uniform(0.1, 2.0, n)
    v = rng.uniform(1e5, 1e6, n).round()
    return _frame(c, h, lo, v)


def _vals(df, col):
    return [float(x) for x in df[col].tolist()]


def _ok(x):
    return x is not None and not (isinstance(x, float) and math.isnan(x))


# ── hand references ──────────────────────────────────────────────────────

def ref_range_pct(df, n):
    if len(df) < n:
        return math.nan
    hi = max(x for x in _vals(df, "High")[-n:] if _ok(x))
    lo = min(x for x in _vals(df, "Low")[-n:] if _ok(x))
    last = _vals(df, "Close")[-1]
    return (hi - lo) / last * 100.0


def ref_base_pos(df, n):
    hi = max(_vals(df, "High")[-n:])
    lo = min(_vals(df, "Low")[-n:])
    if hi == lo:
        return math.nan
    return (_vals(df, "Close")[-1] - lo) / (hi - lo) * 100.0


def ref_ud(df, n, cap=10.0):
    c, v = _vals(df, "Close")[-(n + 1):], _vals(df, "Volume")[-(n + 1):]
    up = sum(v[i] for i in range(1, len(c)) if c[i] > c[i - 1])
    down = sum(v[i] for i in range(1, len(c)) if c[i] < c[i - 1])
    if down == 0:
        return cap if up > 0 else math.nan
    return min(up / down, cap)


def ref_bbw_pct(df, period, k, window):
    c = _vals(df, "Close")
    bbw = []
    for i in range(len(c)):
        w = c[i - period + 1:i + 1] if i >= period - 1 else []
        if len(w) == period and all(_ok(x) for x in w):
            mid = statistics.fmean(w)
            bbw.append(2 * k * statistics.stdev(w) / mid)
        else:
            bbw.append(math.nan)
    tail = [x for x in bbw[-window:] if _ok(x)]
    cur, prior = tail[-1], tail[:-1]
    return sum(1 for x in prior if x < cur) / len(prior) * 100.0


def ref_adx(df, n):
    """Wilder's ADX over the WHOLE frame, as a plain loop."""
    h, lo, c = _vals(df, "High"), _vals(df, "Low"), _vals(df, "Close")
    tr, pdm, mdm = [], [], []
    for i in range(1, len(c)):
        up, dn = h[i] - h[i - 1], lo[i - 1] - lo[i]
        pdm.append(up if (up > dn and up > 0) else 0.0)
        mdm.append(dn if (dn > up and dn > 0) else 0.0)
        tr.append(max(h[i] - lo[i], abs(h[i] - c[i - 1]), abs(lo[i] - c[i - 1])))

    def wilder(xs):
        y = sum(xs[:n]) / n
        out = [y]
        for x in xs[n:]:
            y = y + (x - y) / n
            out.append(y)
        return out
    a, p, m = wilder(tr), wilder(pdm), wilder(mdm)
    dx = []
    for at, pp, mm in zip(a, p, m):
        pdi = 100 * pp / at if at > 0 else 0.0
        mdi = 100 * mm / at if at > 0 else 0.0
        dx.append(100 * abs(pdi - mdi) / (pdi + mdi) if pdi + mdi > 0 else 0.0)
    return wilder(dx)[-1]


def ref_rs_line(stock, bench, window):
    b = dict(zip(bench.index, _vals(bench, "Close")))
    line = []
    for d, s in zip(stock.index[-window:], _vals(stock, "Close")[-window:]):
        if d in b and _ok(s) and _ok(b[d]) and s > 0 and b[d] > 0:
            line.append(s / b[d])
    hi = max(line)
    return (hi - line[-1]) / hi * 100.0


# ── values against the references ────────────────────────────────────────

def test_range_pct_matches_the_hand_computation():
    df = _walk(120)
    for n in (5, 20, 60, 120):
        assert I.range_pct(df, lookback=n) == pytest.approx(ref_range_pct(df, n), rel=1e-12)


def test_range_pct_na_cases():
    df = _walk(30)
    assert math.isnan(I.range_pct(df, lookback=31))           # too few bars
    bad = df.copy()
    bad.iloc[-1, bad.columns.get_loc("Close")] = np.nan
    assert math.isnan(I.range_pct(bad, lookback=10))          # no last close
    bad.iloc[-1, bad.columns.get_loc("Close")] = 0.0
    assert math.isnan(I.range_pct(bad, lookback=10))          # non-positive close
    holed = df.copy()
    holed.iloc[-5, holed.columns.get_loc("High")] = np.nan   # an unpriced high is skipped
    assert I.range_pct(holed, lookback=10) == pytest.approx(ref_range_pct(holed, 10))


def test_range_stair_steps_down_and_needs_all_three():
    # Ranges contract toward today: wide 60 bars ago, tight lately.
    c = np.r_[np.linspace(50, 80, 20), np.linspace(80, 60, 20), np.full(20, 70.0)]
    df = _frame(c, c + 0.5, c - 0.5)
    s, m, lng, stair = I.range_stair(df, short=20, mid=40, long=60)
    assert (s, m, lng) == pytest.approx(
        (ref_range_pct(df, 20), ref_range_pct(df, 40), ref_range_pct(df, 60)))
    assert stair is True and s < m < lng
    # Flat history: equal ranges are not a stair.
    flat = _frame(np.full(60, 10.0))
    assert I.range_stair(flat, short=20, mid=40, long=60)[3] is False
    # Any N/A makes the stair N/A.
    assert I.range_stair(_frame(np.full(50, 10.0)), short=20, mid=40, long=60)[3] is None


def test_base_position_matches_and_is_na_on_a_zero_range():
    df = _walk(90)
    for n in (10, 60):
        assert I.base_position(df, lookback=n) == pytest.approx(ref_base_pos(df, n), rel=1e-12)
    flat = _frame(np.full(70, 10.0), np.full(70, 10.0), np.full(70, 10.0))
    assert math.isnan(I.base_position(flat, lookback=60))
    assert math.isnan(I.base_position(df, lookback=91))


def test_up_down_volume_matches_and_caps():
    df = _walk(80)
    for n in (5, 50, 79):
        assert I.up_down_volume_ratio(df, lookback=n) == pytest.approx(ref_ud(df, n), rel=1e-12)
    rising = _frame(np.arange(1, 61, dtype=float))
    assert I.up_down_volume_ratio(rising, lookback=50) == 10.0           # no down volume
    flat = _frame(np.full(60, 5.0))
    assert math.isnan(I.up_down_volume_ratio(flat, lookback=50))          # nothing moved
    assert math.isnan(I.up_down_volume_ratio(df, lookback=80))            # needs N + 1 closes
    # A big up day is capped at 10.
    c = np.r_[np.full(10, 10.0), 11.0, 10.5]
    v = np.r_[np.full(10, 1.0), 1000.0, 1.0]
    assert I.up_down_volume_ratio(_frame(c, volume=v), lookback=11) == 10.0


def test_bbw_percentile_matches_hv_percentiles_definition():
    df = _walk(300, seed=11)
    for period, k, window in ((20, 2.0, 126), (10, 1.5, 60), (20, 2.0, 252)):
        got = I.bbw_percentile(df, period=period, num_std=k, window=window)
        assert got == pytest.approx(ref_bbw_pct(df, period, k, window), abs=1e-9)
    # The last value of the BBW series is bollinger_band_width's (which
    # works on the float32 store values, hence the float32 tolerance).
    c = I._a64(df["Close"])
    assert I._bbw_windows(c, 20, 2.0)[-1] == pytest.approx(
        I.bollinger_band_width(df, period=20, num_std=2.0), rel=1e-5)
    assert math.isnan(I.bbw_percentile(_walk(20), period=20, window=126))


def test_bbw_percentile_counts_strictly_below():
    """A flat final window ties every width at exactly 0: none is BELOW
    today's, so the percentile is 0 (hv_percentile's rule), not 100."""
    df = _frame(np.r_[_vals(_walk(100, seed=2), "Close"), np.full(160, 42.0)])
    assert I.bbw_percentile(df, period=20, window=126) == 0.0
    assert ref_bbw_pct(df, 20, 2.0, 126) == 0.0


def test_bbw_percentile_treats_reordered_windows_as_ties():
    """Every 20-bar window of a 4-price cycle holds the same prices, so every
    width ties today's exactly — but summed in a different order the
    computed widths differ in the last bit. Ties are not "below": 0."""
    cycle = [0.0012, 0.0008, 0.00092, 0.00125, 0.0006]   # a sub-penny name
    c = np.array(cycle * 80, dtype=float)
    df = _frame(c, high=c * 1.01, low=c * 0.99)
    # (the computed widths do differ: a strict float `<` counts 25 of them)
    w = np.lib.stride_tricks.sliding_window_view(I._a64(df["Close"]), 20)
    widths = w.std(axis=1, ddof=1) / w.mean(axis=1)
    assert (widths[-126:-1] < widths[-1]).sum() > 0
    assert I.bbw_percentile(df, period=20, window=126) == 0.0


def test_adx_on_a_span_with_no_range_is_zero():
    """An untraded stretch (no range for the whole span) reads "no trend",
    whatever trading came before it."""
    active = _walk(400, seed=4)
    flat = _frame(np.full(400, 3.0), np.full(400, 3.0), np.full(400, 3.0))
    flat.index = pd.bdate_range(active.index[-1] + pd.tseries.offsets.BDay(1), periods=400)
    both = pd.concat([active, flat])
    assert I.adx(both, period=14) == 0.0
    assert ref_adx(both, 14) > 0          # a full-history ADX still remembers


def test_adx_matches_wilder_and_the_bounded_span_is_converged():
    short = _walk(200, seed=3)                       # under the 308-bar span: exact
    assert I.adx(short, period=14) == pytest.approx(ref_adx(short, 14), abs=1e-9)
    long = _walk(1500, seed=5)                       # over it: a full-history loop agrees
    assert I.adx(long, period=14) == pytest.approx(ref_adx(long, 14), abs=1e-6)
    assert I.adx(long, period=30) == pytest.approx(ref_adx(long, 30), abs=1e-6)
    assert I.adx_span(14) == 308
    assert math.isnan(I.adx(_walk(27), period=14))   # fewer than 2n bars
    flat = _frame(np.full(60, 10.0), np.full(60, 10.0), np.full(60, 10.0))
    assert I.adx(flat, period=14) == 0.0             # no range at all: no trend


def test_adx_skips_unpriced_bars():
    df = _walk(200, seed=9)
    holed = df.copy()
    holed.iloc[100, holed.columns.get_loc("Close")] = np.nan
    assert I.adx(holed, period=14) == pytest.approx(
        ref_adx(holed.drop(holed.index[100]), 14), abs=1e-9)


def test_rs_line_matches_by_date_not_position():
    stock = _walk(300, seed=21)
    bench = _walk(300, seed=22, start=400.0)
    # Remove a benchmark session and a stock session: matching is by date.
    bench = bench.drop(bench.index[290])
    stock = stock.drop(stock.index[280])
    for window in (60, 252):
        assert I.rs_line_pct_below_high(stock, bench, window=window) == pytest.approx(
            ref_rs_line(stock, bench, window), rel=1e-12)
    assert math.isnan(I.rs_line_pct_below_high(stock, bench, window=400))


def test_rs_line_pairs_a_halted_last_session_by_date():
    """The stock has no bar on the benchmark's last session, when the
    benchmark halved. By date, the RS line ends at 1.0 (16.7% off its 1.2
    high); paired by position it would read 100 / 50 = a new high."""
    up_down = np.r_[np.full(100, 100.0), np.full(50, 120.0), np.full(150, 100.0)]
    stock = _frame(up_down)
    bench = _frame(np.r_[np.full(300, 100.0), 50.0])          # one session more
    got = I.rs_line_pct_below_high(stock, bench, window=252)
    assert got == pytest.approx((1.2 - 1.0) / 1.2 * 100)
    assert got == pytest.approx(ref_rs_line(stock, bench, 252))


def test_rs_line_at_a_new_high_is_zero():
    up = _frame(np.linspace(10, 30, 260))
    bench = _frame(np.full(260, 100.0))
    assert I.rs_line_pct_below_high(up, bench, window=252) == 0.0


# ── earnings reaction ────────────────────────────────────────────────────

def _er_frame():
    # 2026-03-02 (Mon) .. ; closes 100, 101, 102, ... one per session
    idx = pd.bdate_range("2026-03-02", periods=30)
    c = 100.0 + np.arange(30, dtype=float)
    return pd.DataFrame({"Open": c, "High": c, "Low": c, "Close": c.astype("float32"),
                         "Volume": 1e6}, index=idx)


def test_before_the_open_counts_the_report_day_as_session_one():
    df = _er_frame()                         # 2026-03-11 (Wed) is the 8th session -> 107
    pct, k = I.earnings_reaction_one(df, T("2026-03-11"), "Open", sessions=3)
    # pre = Tue 03-10 close 106; day 3 = Fri 03-13 close 109
    assert k == 3 and pct == pytest.approx((109 / 106 - 1) * 100)


@pytest.mark.parametrize("when", ["Close", "Unknown", "Market", None])
def test_after_the_close_starts_the_next_session(when):
    df = _er_frame()
    pct, k = I.earnings_reaction_one(df, T("2026-03-11"), when, sessions=3)
    # pre = Wed 03-11 close 107; day 3 = Mon 03-16 close 110
    assert k == 3 and pct == pytest.approx((110 / 107 - 1) * 100)


def test_a_weekend_report_uses_the_sessions_around_it():
    df = _er_frame()
    # Saturday 03-14: pre = Fri 03-13 (109) either way; day 1 = Mon 03-16 (110)
    for when in ("Open", "Close"):
        pct, _k = I.earnings_reaction_one(df, T("2026-03-14"), when, sessions=1)
        assert pct == pytest.approx((110 / 109 - 1) * 100)


def test_fewer_completed_sessions_measure_to_the_end():
    df = _er_frame().loc[:"2026-03-12"]       # ends Thu 03-12 (close 108)
    pct, k = I.earnings_reaction_one(df, T("2026-03-11"), "Close", sessions=3)
    assert k == 1 and pct == pytest.approx((108 / 107 - 1) * 100)


def test_a_report_whose_first_session_has_not_closed_is_pending():
    df = _er_frame().loc[:"2026-03-11"]
    assert I.earnings_reaction_one(df, T("2026-03-11"), "Close", sessions=3) == ("pending", 0)
    # ...and Last report mode is N/A, naming the pending report (owner decision).
    out = I.earnings_reaction(df, [(T("2026-03-11"), "Close"), (T("2026-03-04"), "Open")],
                              mode="last")
    assert math.isnan(out["value"]) and out["pending"] == T("2026-03-11")
    # A before-the-open report on the End date has its first session: measured.
    pct, k = I.earnings_reaction_one(df, T("2026-03-11"), "Open", sessions=3)
    assert k == 1 and pct == pytest.approx((107 / 106 - 1) * 100)


def test_worst_and_average_use_the_last_n_reports_that_have_a_reaction():
    df = _er_frame().loc[:"2026-03-20"]
    reports = [(T("2026-03-20"), "Close"),     # pending: skipped
               (T("2026-03-16"), "Close"),     # pre 110 -> day 2 = 03-18 (112)
               (T("2026-03-09"), "Open"),      # pre 104 (03-06) -> 03-10 (106)
               (T("2026-03-03"), "Close")]     # pre 101 -> 03-05 (103)
    want = [(112 / 110 - 1) * 100, (106 / 104 - 1) * 100]
    worst = I.earnings_reaction(df, reports, sessions=2, mode="worst", n=2)
    avg = I.earnings_reaction(df, reports, sessions=2, mode="average", n=2)
    assert worst["value"] == pytest.approx(min(want))
    assert avg["value"] == pytest.approx(sum(want) / 2)
    assert avg["dates"] == [T("2026-03-16"), T("2026-03-09")]
    three = I.earnings_reaction(df, reports, sessions=2, mode="average", n=3)
    assert three["value"] == pytest.approx(
        (sum(want) + (103 / 101 - 1) * 100) / 3)


def test_trimming_the_closes_never_changes_a_reaction():
    """`earnings_reaction` reads only the closes it needs; a long run of
    unpriced bars before a report falls back to every bar."""
    df = _er_frame()
    # Two bars, then a 200-day hole, then the rest; the 2nd bar is unpriced,
    # so the pre-report close of a before-the-open report on the first bar
    # after the hole is the FIRST bar — 200 days back, outside the margin.
    long = pd.concat([df.iloc[:2], df.iloc[2:].set_axis(df.index[2:] + pd.Timedelta(days=200))])
    long.iloc[1:2, long.columns.get_loc("Close")] = np.nan
    rd = long.index[2]
    full = I.earnings_reaction_one(long, rd, "Open", sessions=2)
    assert full[0] == pytest.approx((103 / 100 - 1) * 100)
    for mode in ("last", "worst", "average"):
        fast = I.earnings_reaction(long, [(rd, "Open")], sessions=2, mode=mode, n=1)
        assert fast["value"] == pytest.approx(full[0]), mode


def test_only_real_reports_on_or_before_end_count():
    hist = pd.DataFrame({
        "report_date": pd.to_datetime(["2026-08-05", "2026-05-06", "2026-03-31",
                                       "2026-02-04", "2026-02-04", None]),
        "report_time": ["Close", "Open", "Unknown", "Open", "Close", "Close"],
        "report_date_proxy": [False, False, True, False, False, False],
    })
    got = ER.real_reports_as_of(hist, T("2026-06-30"))
    # after End dropped; the proxy dropped; one entry per date (first row wins)
    assert got == [(T("2026-05-06"), "Open"), (T("2026-02-04"), "Open")]
    assert ER.real_reports_as_of(hist.iloc[:0], T("2026-06-30")) == []
    no_time = hist.drop(columns="report_time")
    assert ER.real_reports_as_of(no_time, T("2026-06-30"))[0] == (T("2026-05-06"), None)


def test_the_tooltip_names_the_report_measured():
    row = {"_er_reaction_basis": ("last", 4, 3), "_er_reaction_dates": ["2026-10-28"],
           "_er_reaction_sessions": 2, "_er_reaction_time": "Close"}
    tip = W.cell_tooltip("er_reaction", row)
    assert "2026-10-28" in tip and "after the close" in tip and "2 of 3" in tip
    pend = {"_er_reaction_basis": ("last", 4, 3), "_er_reaction_pending": "2026-11-06",
            "_er_reaction_time": "Close"}
    assert "not closed yet" in W.cell_tooltip("er_reaction", pend)
    avg = {"_er_reaction_basis": ("average", 4, 3),
           "_er_reaction_dates": ["2026-10-28", "2026-07-29", "2026-04-29"]}
    assert "Average of the last 3" in W.cell_tooltip("er_reaction", avg)
    assert W.cell_tooltip("rs_line_high", {"_rs_line_bench": "XLK"}) == "RS line vs XLK"


# ── funnel and Display Only agree, row by row ────────────────────────────

def _params(**kw):
    p = S.ScanParams(start_date=date(2026, 1, 2), end_date=date(2026, 11, 6))
    for k, v in kw.items():
        setattr(p, k, v)
    return p


_ROWS = {
    "range_pct": [{"range_pct": v} for v in (5.0, 20.0, 20.01, 80.0, np.nan)],
    "base_pos": [{"base_pos": v} for v in (0.0, 59.9, 60.0, 100.0, np.nan)],
    "bbw_pct": [{"bbw_pct": v} for v in (0.0, 20.0, 20.5, 99.0, np.nan)],
    "ud_vol": [{"ud_vol": v} for v in (0.5, 1.19, 1.2, 10.0, np.nan)],
    "adx": [{"adx": v} for v in (0.0, 12.0, 20.0, 20.1, 55.0, np.nan)],
    "rs_line_high": [{"rs_line_high": v} for v in (0.0, 10.0, 10.5, 60.0, np.nan)],
    "er_reaction": [{"er_reaction": v} for v in (-30.0, -5.01, -5.0, 0.0, 12.0, np.nan)],
    "range_stair": [
        {"range_stair": True, "range_stair_short_pct": 8.0},
        {"range_stair": True, "range_stair_short_pct": 12.0},
        {"range_stair": True, "range_stair_short_pct": 12.5},
        {"range_stair": False, "range_stair_short_pct": 5.0},
        {"range_stair": False, "range_stair_short_pct": 30.0},
        {"range_stair": None, "range_stair_short_pct": np.nan},
    ],
}


def _missing(row, key):
    v = row.get("range_stair" if key == "range_stair" else key)
    return v is None or (isinstance(v, float) and math.isnan(v))


@pytest.mark.parametrize("key", NEW)
def test_display_only_flags_exactly_the_rows_the_filter_drops(key):
    spec = R.get(key)
    rows = _ROWS[key]
    df = pd.DataFrame(rows)
    p_filter = _params(**{spec.enabled_attr: True})
    p_display = _params(**{spec.enabled_attr: True, spec.display_attr: True})
    stages = R.family_stages(key, p_filter, BuildContext())
    assert len(stages) == 1
    mask = stages[0][1](df)
    assert R.family_stages(key, p_display, BuildContext()) == []    # Display Only: no stage
    for i, row in enumerate(rows):
        fails: dict = {}
        R.family_flags(key, p_display, row, fails)
        if _missing(row, key):
            assert not bool(mask.iloc[i]), "N/A must fail the filter (fail closed)"
            assert not fails, "N/A shows N/A, not red"
        else:
            assert bool(fails) == (not bool(mask.iloc[i])), (key, row, fails)
        # Off: nothing at all
        off: dict = {}
        R.family_flags(key, _params(), row, off)
        assert not off


@pytest.mark.parametrize("key", NEW)
def test_a_filter_whose_column_is_missing_drops_every_row(key):
    stages = R.family_stages(key, _params(**{R.get(key).enabled_attr: True}), BuildContext())
    mask = stages[0][1](pd.DataFrame({"symbol": ["A", "B"]}))
    assert not mask.any()


@pytest.mark.parametrize("key", NEW)
def test_every_new_family_is_off_by_default_and_three_state(key):
    spec = R.get(key)
    p = S.ScanParams()
    assert getattr(p, spec.enabled_attr) is False
    assert getattr(p, spec.display_attr) is False
    assert spec.display_only_supported
    assert all(c.tooltip for c in spec.columns), "every column has a header tooltip"
    assert spec.point_in_time


def test_trailing_reach_counts_only_when_live():
    p = _params()
    base = p.max_trailing_bars()
    assert base < I.adx_span(p.adx_period), "an OFF family must not widen the reach"
    p.adx_display_only = True
    assert p.max_trailing_bars() == max(base, I.adx_span(p.adx_period))
    p = _params(er_reaction_enabled=True, er_reaction_mode="average", er_reaction_n=4)
    assert p.max_trailing_bars() >= 4 * ER.SESSIONS_PER_REPORT


def test_benchmarks_load_for_a_display_only_rs_line():
    """The v8.0.0 Beta / RS trap: Display Only must load the benchmarks."""
    assert S._needs_benchmarks(_params(rs_line_high_display_only=True))
    assert S._needs_sector([_params(rs_line_high_display_only=True)])
    assert not S._needs_benchmarks(_params(**{f"{k}_enabled": False
                                              for k in ("rs_market", "rs_nasdaq",
                                                        "rs_sector", "beta_calc")}))


# ── a back-dated scan reads nothing after End ────────────────────────────

END = date(2026, 6, 30)


def _store(tmp_path, monkeypatch, poison: bool):
    """TKR + the reference tickers, 2024-01 .. 2026-11. `poison` multiplies
    every value after END by 50 (and zeroes volume after it), so any read past
    End would change a result."""
    days = pd.bdate_range("2024-01-02", "2026-11-06")
    out = tmp_path / ("poison" if poison else "clean")
    out.mkdir()
    for i, sym in enumerate(["TKR"] + list(config.REFERENCE_TICKERS)):
        rng = np.random.default_rng(100 + i)
        c = 50.0 + np.cumsum(rng.normal(0, 0.8, len(days)))
        c = np.maximum(c, 5.0)
        df = pd.DataFrame({"Open": c, "High": c + rng.uniform(0.1, 1.5, len(days)),
                           "Low": c - rng.uniform(0.1, 1.5, len(days)),
                           "Close": c.astype("float32"),
                           "Volume": rng.uniform(1e5, 1e6, len(days)).round()},
                          index=days)
        df.index.name = "Date"
        if poison:
            after = df.index > pd.Timestamp(END)
            for col in ("Open", "High", "Low", "Close"):
                df.loc[after, col] = (df.loc[after, col] * 50).astype(df[col].dtype)
            df.loc[after, "Volume"] = 0.0
        df.to_parquet(out / f"{sym}.parquet")
    monkeypatch.setattr(data_engine.config, "PARQUET_DIR", out)
    data_engine.clear_ohlcv_cache()


def _context(poison: bool):
    rd = ["2026-05-06", "2026-02-04", "2025-11-05", "2025-08-06", "2025-05-07"]
    times = ["Close", "Open", "Close", "Open", "Close"]
    if poison:                       # a report after End, too
        rd, times = ["2026-08-05"] + rd, ["Open"] + times
    hist = pd.DataFrame({"report_date": pd.to_datetime(rd), "report_time": times,
                         "report_date_proxy": False, "period_ending": pd.to_datetime(rd)})
    ctx = S.ScanContext()
    ctx.earnings_history_lookup = {"TKR": hist}
    ctx.sector_lookup = {"TKR": "XLK"}
    return ctx


def _scan_params(**kw):
    p = S.ScanParams(start_date=date(2026, 6, 1), end_date=END)
    for f in S.ScanParams.__dataclass_fields__:
        if f.endswith("_enabled"):
            setattr(p, f, False)
    for key in NEW:
        spec = R.get(key)
        setattr(p, spec.enabled_attr, True)
        setattr(p, spec.display_attr, True)
    for k, v in kw.items():
        setattr(p, k, v)
    return p


COLS = ("adx", "range_pct", "range_stair_short_pct", "range_stair_mid_pct",
        "range_stair_long_pct", "range_stair", "base_pos", "bbw_pct", "ud_vol",
        "rs_line_high", "er_reaction")


@pytest.mark.parametrize("extra", [{}, {"rs_line_high_benchmark": "sector",
                                        "er_reaction_mode": "worst"},
                                   {"rs_line_high_benchmark": "oneq",
                                    "er_reaction_mode": "average"}])
def test_a_back_dated_scan_reads_no_bar_after_end(tmp_path, monkeypatch, extra):
    rows = {}
    for poison in (False, True):
        _store(tmp_path, monkeypatch, poison)
        res = S.run_scan(["TKR"], _scan_params(**extra), context=_context(poison))
        assert not res.errors, res.errors
        rows[poison] = res.results_df.set_index("symbol").loc["TKR"]
    for c in COLS:
        a, b = rows[False][c], rows[True][c]
        assert _ok(a) or a in (True, False), f"{c} should have a value on this frame"
        assert a == b or (pd.isna(a) and pd.isna(b)), (c, a, b)
    # The row says which benchmark and which report it measured (tooltips).
    want_bench = {"sector": "XLK", "oneq": "ONEQ"}.get(
        extra.get("rs_line_high_benchmark"), "SPY")
    assert rows[False]["_rs_line_bench"] == want_bench
    assert list(rows[False]["_er_reaction_dates"])[0] == "2026-05-06"
    # ...and the values are the ones the frame up to End gives by hand.
    full = pd.read_parquet(tmp_path / "clean" / "TKR.parquet").loc[:pd.Timestamp(END)]
    assert rows[False]["range_pct"] == pytest.approx(ref_range_pct(full, 60))
    assert rows[False]["adx"] == pytest.approx(ref_adx(full, 14), abs=1e-6)
    assert rows[False]["ud_vol"] == pytest.approx(ref_ud(full, 50))


# ── the panel: rows, controls, presets ───────────────────────────────────

def test_panel_rows_drive_scanparams(_qapp):
    from trade_scanner_fh.gui.widgets import IndicatorPanel
    panel = IndicatorPanel()
    for key in NEW:
        assert key in panel.rows and panel.rows[key].display_only is not None
    rl = panel.rows["rs_line_high"]
    rl.set_enabled(True)
    rl.set_value("benchmark", "sector")
    rl.set_value("window", 126)
    er = panel.rows["er_reaction"]
    er.set_value("display_only", True)
    er.set_value("mode", "worst")
    er.set_value("n", 6)
    st = panel.rows["range_stair"]
    st.set_enabled(True)
    st.set_value("short", 15)
    p = panel.build_scan_params(date(2026, 1, 2), date(2026, 11, 6))
    assert (p.rs_line_high_enabled, p.rs_line_high_benchmark, p.rs_line_high_window) == \
        (True, "sector", 126)
    assert (p.er_reaction_display_only, p.er_reaction_mode, p.er_reaction_n) == (True, "worst", 6)
    assert (p.range_stair_enabled, p.range_stair_short_days) == (True, 15)
    assert p.adx_enabled is False and p.adx_display_only is False


def test_a_v820_preset_leaves_every_new_family_off(_qapp):
    """Preset parity (invariant 71): a preset saved before these rows existed
    has no entry for them, so loading it turns them OFF — even after the
    session had them on."""
    from trade_scanner_fh.gui.widgets import IndicatorPanel
    panel = IndicatorPanel()
    saved_v820 = {k: v for k, v in panel.to_dict().items() if k not in NEW}
    for key in NEW:
        panel.rows[key].set_enabled(True)
    panel.from_dict(saved_v820)
    p = panel.build_scan_params(date(2026, 1, 2), date(2026, 11, 6))
    for key in NEW:
        spec = R.get(key)
        assert getattr(p, spec.enabled_attr) is False, key
        assert getattr(p, spec.display_attr) is False, key
    # ...and a preset that does carry them round-trips.
    panel.rows["bbw_pct"].set_value("display_only", True)
    panel.rows["bbw_pct"].set_value("window", 200)
    again = IndicatorPanel()
    again.from_dict(panel.to_dict())
    q = again.build_scan_params(date(2026, 1, 2), date(2026, 11, 6))
    assert (q.bbw_pct_display_only, q.bbw_pct_window) == (True, 200)


def test_every_filters_module_is_a_hidden_import_of_the_build():
    """The frozen build lists the registry's modules by name; a new family
    module missing there would only fail in the exe."""
    spec_text = (_PROJECT_ROOT / "Trade_Scanner_FH.spec").read_text(encoding="utf-8")
    pkg = _PROJECT_ROOT / "trade_scanner_fh" / "filters"
    for mod in sorted(p.stem for p in pkg.glob("*.py") if p.stem != "__init__"):
        assert f"'trade_scanner_fh.filters.{mod}'" in spec_text, mod
