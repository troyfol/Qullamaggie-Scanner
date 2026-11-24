"""v9.0.0 Phase 4 — earnings-derived metrics.

EPS / revenue - price divergence, SUE (Analyst and Time-series), Beat N of the
last M, and the analyst-estimate display columns. Every value is checked
against a hand computation written here in plain Python on a hand-built
history — the fiscal grid by plain month subtraction, `statistics.stdev`,
loops — independent of the numpy code under test. The histories cover holes,
negative and tiny bases, late filings (report order and fiscal order out of
step), proxy rows, too few quarters and a back-dated scan. Then the funnel and
the Display Only flags are checked to agree, and the Hide Q Columns types and
the Quarter view for the estimates.

Also here: the two Phase 4 fixes to existing rows — the Earnings Dates
Display Only "row has data" test now reads the funnel's eight columns, and
HV Percentile no longer counts a float-noise tie as below.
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

from trade_scanner_fh import data_engine  # noqa: E402
from trade_scanner_fh import earnings_series as ES  # noqa: E402
from trade_scanner_fh import indicators as I  # noqa: E402
from trade_scanner_fh import scanner as S  # noqa: E402
from trade_scanner_fh.filters import earnings_block as EB  # noqa: E402
from trade_scanner_fh.filters import earnings_dates as ED  # noqa: E402
from trade_scanner_fh.filters import earnings_metrics as EM  # noqa: E402
from trade_scanner_fh.filters import registry as R  # noqa: E402
from trade_scanner_fh.filters.spec import BuildContext, ComputeContext  # noqa: E402
from trade_scanner_fh.gui import widgets as W  # noqa: E402

NEW = ("eps_price_div", "rev_price_div", "sue_eps", "sue_rev", "beats_nm_eps",
       "beats_nm_rev")
T = pd.Timestamp
END = T("2026-11-06")


# ── hand-built histories ─────────────────────────────────────────────────

def _month_back(period: str, quarters: int) -> str:
    """Plain month subtraction: the fiscal quarter `quarters` before."""
    y, m = int(period[:4]), int(period[5:7])
    k = y * 12 + (m - 1) - 3 * quarters
    return f"{k // 12:04d}-{k % 12 + 1:02d}"


def _q(period, report, *, eps=np.nan, rev=np.nan, s_eps=np.nan, s_eps_pct=np.nan,
       s_rev=np.nan, s_rev_pct=np.nan, est_eps=np.nan, est_rev=np.nan,
       proxy=False, time="Close"):
    return {"period_ending": T(period + "-01"), "report_date": T(report),
            "report_time": time, "reported_eps": eps, "estimated_eps": est_eps,
            "surprise_eps": s_eps, "surprise_eps_pct": s_eps_pct,
            "reported_rev": rev, "estimated_rev": est_rev, "surprise_rev": s_rev,
            "surprise_rev_pct": s_rev_pct, "report_date_proxy": proxy,
            "yoy_eps_pct": np.nan, "yoy_rev_pct": np.nan}


def _report_of(period: str) -> str:
    """A report ~8 weeks after the quarter's last month starts."""
    return (T(period + "-01") + pd.Timedelta(days=56)).date().isoformat()


def _regular(n=12, newest="2026-07", **series):
    """`n` consecutive fiscal quarters, newest first. Each keyword is a list,
    newest first, of one field's values (`eps=[...]`)."""
    rows = []
    for k in range(n):
        per = _month_back(newest, k)
        kw = {name: vals[k] for name, vals in series.items() if k < len(vals)}
        rows.append(_q(per, _report_of(per), **kw))
    return _hist(rows)


def _hist(rows):
    df = pd.DataFrame(rows)
    # The store's report_date DESC order is not assumed: shuffle it.
    return df.sample(frac=1.0, random_state=3).reset_index(drop=True)


def _bars(start="2023-01-02", end="2026-11-06", seed=11):
    days = pd.bdate_range(start, end)
    rng = np.random.default_rng(seed)
    c = np.maximum(40.0 + np.cumsum(rng.normal(0, 0.7, len(days))), 5.0)
    df = pd.DataFrame({"Open": c, "High": c + 0.5, "Low": c - 0.5,
                       "Close": c.astype("float32"), "Volume": 1e6}, index=days)
    df.index.name = "Date"
    return df


BARS = _bars()


def _params(*keys, display=True, **kw):
    p = S.ScanParams(start_date=date(2026, 10, 1), end_date=END.date())
    for key in keys:
        spec = R.get(key)
        setattr(p, spec.enabled_attr, True)
        setattr(p, spec.display_attr, display)
    for k, v in kw.items():
        setattr(p, k, v)
    return p


def _row(hist, params, *, bars=BARS, end=END, calendar=None):
    """One ticker through the real earnings_history group hook (the block
    that builds `past_pref` and calls `earnings_metrics.populate`)."""
    end = T(end)
    full = bars.loc[:end]
    row = {"symbol": "TKR"}
    ctx = ComputeContext(symbol="TKR", params=params, window=full.iloc[-20:],
                         full=full, end_ts=end, close=float(full["Close"].iloc[-1]),
                         row=row, history_lookup={"TKR": hist},
                         earnings_lookup=calendar)
    EB.compute_group(ctx)
    return row


def _nan(x):
    return x is None or (isinstance(x, float) and math.isnan(x))


# ── hand references ──────────────────────────────────────────────────────

def ref_slice(hist, end):
    """report_date <= end, real rows over proxies (keep-if-orphan), newest
    report of a period kept: {period 'YYYY-MM': row dict}."""
    rows = [r for r in hist.to_dict("records") if r["report_date"] <= T(end)]
    real = [r for r in rows if not r["report_date_proxy"]]
    rows = real or rows
    rows.sort(key=lambda r: r["report_date"], reverse=True)
    out = {}
    for r in rows:
        out.setdefault(r["period_ending"].strftime("%Y-%m"), r)
    return out


def ref_slots(hist, end, n):
    """Slots 0..n-1 by plain month subtraction from the newest period."""
    sl = ref_slice(hist, end)
    if not sl:
        return [None] * n
    newest = max(sl)
    return [sl.get(_month_back(newest, k)) for k in range(n)]


def _v(r, col):
    if r is None:
        return math.nan
    v = r[col]
    return math.nan if v is None or (isinstance(v, float) and math.isnan(v)) else float(v)


def ref_ttm(hist, end, col, base=None):
    v = [_v(r, col) for r in ref_slots(hist, end, 8)]
    if any(math.isnan(x) for x in v):
        return math.nan
    now, prior = v[0] + v[1] + v[2] + v[3], v[4] + v[5] + v[6] + v[7]
    if base is None and not prior > 0:
        return math.nan
    if base is not None and (prior < base or prior == 0):
        return math.nan
    return (now - prior) / abs(prior) * 100.0


def ref_close_on_or_before(bars, day):
    best = None
    for ts, c in zip(bars.index, bars["Close"]):
        if ts.normalize() <= T(day) and not math.isnan(float(c)):
            best = float(c)
    return best


def ref_price_chg(bars, end, day):
    full = bars.loc[:T(end)]
    a = ref_close_on_or_before(full, day)
    last = [float(c) for c in full["Close"] if not math.isnan(float(c))][-1]
    return math.nan if a is None else (last / a - 1.0) * 100.0


def ref_sue_analyst(hist, end, side, lookback, min_q):
    w = [_v(r, f"surprise_{side}") for r in ref_slots(hist, end, lookback)]
    x = [a for a in w if not math.isnan(a)]
    if math.isnan(w[0]) or len(x) < max(2, min_q):
        return math.nan
    sd = statistics.stdev(x)
    return math.nan if sd == 0 else w[0] / sd


def ref_sue_ts(hist, end, side, lookback, min_q):
    v = [_v(r, f"reported_{side}") for r in ref_slots(hist, end, lookback + 4)]
    d = [v[k] - v[k + 4] for k in range(lookback)]
    x = [a for a in d if not math.isnan(a)]
    if math.isnan(d[0]) or len(x) < max(2, min_q):
        return math.nan
    sd = statistics.stdev(x)
    return math.nan if sd == 0 else d[0] / sd


def ref_beats(hist, end, side, m, thr):
    n = 0
    for r in ref_slots(hist, end, m):
        x = _v(r, f"surprise_{side}_pct")
        if not math.isnan(x) and x > thr:
            n += 1
    return n


EPS12 = [0.62, 0.55, 0.51, 0.48, 0.44, 0.40, 0.41, 0.37, 0.30, 0.33, 0.29, 0.25]
REV12 = [910.0, 880.0, 850.0, 845.0, 800.0, 770.0, 760.0, 720.0, 700.0, 690.0,
         650.0, 640.0]
SEPS12 = [0.05, 0.02, -0.01, 0.03, 0.04, 0.00, 0.06, -0.02, 0.01, 0.03, 0.02, 0.05]
SEPS_PCT12 = [8.8, 3.8, -1.9, 6.6, 10.0, 0.0, 17.1, -5.1, 3.4, 10.0, 7.4, 25.0]
SREV12 = [12.0, -4.0, 6.5, 3.0, 9.0, 1.5, -2.0, 4.0, 5.0, 2.5, 1.0, 3.5]
SREV_PCT12 = [1.3, -0.5, 0.8, 0.4, 1.1, 0.2, -0.3, 0.6, 0.7, 0.4, 0.2, 0.5]
EST_EPS12 = [round(a - b, 4) for a, b in zip(EPS12, SEPS12)]
EST_REV12 = [round(a - b, 4) for a, b in zip(REV12, SREV12)]


def _full_hist(**over):
    series = dict(eps=EPS12, rev=REV12, s_eps=SEPS12, s_eps_pct=SEPS_PCT12,
                  s_rev=SREV12, s_rev_pct=SREV_PCT12, est_eps=EST_EPS12,
                  est_rev=EST_REV12)
    series.update(over)
    return _regular(12, **series)


# ── the fiscal grid ──────────────────────────────────────────────────────

def test_the_grid_places_quarters_by_fiscal_period_and_leaves_holes_empty():
    rows = [_q(p, _report_of(p), eps=i) for i, p in enumerate(
        ["2026-07", "2026-04", "2025-10", "2025-07"])]          # 2026-01 absent
    g = ES.FiscalGrid(_hist(rows).sort_values("report_date", ascending=False), 6)
    v = g.values("reported_eps")
    assert v[:2].tolist() == [0.0, 1.0]
    assert math.isnan(v[2]), "the missing 2026-01 quarter is an empty slot"
    assert v[3:5].tolist() == [2.0, 3.0] and math.isnan(v[5])
    assert g.row_at(2) is None and g.row_at(3)["reported_eps"] == 2.0


def test_a_fiscal_year_change_steps_one_quarter_by_rounding():
    # 2026-04 -> 2026-08 is four months (a fiscal-year change): one quarter.
    rows = [_q("2026-08", "2026-10-01", eps=1.0), _q("2026-04", "2026-06-01", eps=2.0),
            _q("2026-01", "2026-03-01", eps=3.0)]
    g = ES.FiscalGrid(_hist(rows).sort_values("report_date", ascending=False), 4)
    assert g.values("reported_eps")[:3].tolist() == [1.0, 2.0, 3.0]


def test_a_period_reported_twice_keeps_its_newest_report():
    rows = [_q("2026-07", "2026-09-01", eps=9.0), _q("2026-07", "2026-08-20", eps=1.0),
            _q("2026-04", "2026-05-20", eps=2.0)]
    g = ES.FiscalGrid(_hist(rows).sort_values("report_date", ascending=False), 3)
    assert g.values("reported_eps")[:2].tolist() == [9.0, 2.0]


# ── TTM divergence ───────────────────────────────────────────────────────

def test_ttm_growth_and_divergence_match_the_hand_computation():
    hist = _full_hist()
    row = _row(hist, _params("eps_price_div", "rev_price_div"))
    g_eps = ref_ttm(hist, END, "reported_eps", base=0.20)
    g_rev = ref_ttm(hist, END, "reported_rev")
    assert row["eps_ttm_growth"] == pytest.approx(g_eps, rel=1e-12)
    assert row["rev_ttm_growth"] == pytest.approx(g_rev, rel=1e-12)
    # Report-aligned: the close on quarter 5's report date.
    q5 = ref_slots(hist, END, 8)[4]
    chg = ref_price_chg(BARS, END, q5["report_date"])
    assert row["eps_price_chg"] == pytest.approx(chg, rel=1e-12)
    assert row["rev_price_chg"] == pytest.approx(chg, rel=1e-12)
    assert row["eps_price_div"] == pytest.approx(g_eps - chg, rel=1e-12)
    assert row["rev_price_div"] == pytest.approx(g_rev - chg, rel=1e-12)
    assert row["_eps_price_div_basis"] == (
        "report", q5["report_date"].date().isoformat(), "2026-07", "2025-07")


def test_252_bars_measures_from_252_priced_bars_back():
    bars = BARS.copy()
    bars.iloc[-10, bars.columns.get_loc("Close")] = np.nan     # an unpriced bar
    hist = _full_hist()
    row = _row(hist, _params("eps_price_div", eps_price_div_basis="bars252"), bars=bars)
    priced = [float(c) for c in bars["Close"] if not math.isnan(float(c))]
    want = (priced[-1] / priced[-253] - 1.0) * 100.0
    assert row["eps_price_chg"] == pytest.approx(want, rel=1e-12)
    short = _row(hist, _params("eps_price_div", eps_price_div_basis="bars252"),
                 bars=bars.iloc[-252:])
    assert _nan(short["eps_price_chg"]) and _nan(short["eps_price_div"])


def test_a_weekend_report_date_reads_the_session_before_it():
    df = BARS.loc[:"2026-03-31"]
    sat = T("2026-03-07")
    assert sat.dayofweek == 5
    chg, anchor = I.price_change_pct(df, since=sat)
    assert anchor == T("2026-03-06")
    want = (float(df["Close"].iloc[-1]) / float(df.loc["2026-03-06", "Close"]) - 1) * 100
    assert chg == pytest.approx(want, rel=1e-12)
    assert _nan(I.price_change_pct(df, since=T("2022-12-30"))[0]), \
        "an anchor before the first bar is N/A"


@pytest.mark.parametrize("drop", [1, 3, 7])
def test_any_hole_in_the_eight_quarters_is_na(drop):
    hist = _full_hist()
    per = _month_back("2026-07", drop)
    holed = hist.loc[hist["period_ending"] != T(per + "-01")]
    row = _row(holed, _params("eps_price_div", "rev_price_div"))
    assert _nan(row["eps_ttm_growth"]) and _nan(row["eps_price_div"])
    assert _nan(row["rev_ttm_growth"]) and _nan(row["rev_price_div"])


@pytest.mark.parametrize("k", [0, 3, 7])
def test_a_present_quarter_with_no_value_is_a_hole(k):
    """Including the newest: a quarter reported without EPS never lets the
    TTM 'now' skip it and silently read an older four."""
    nan_eps = list(EPS12)
    nan_eps[k] = np.nan
    row = _row(_full_hist(eps=nan_eps), _params("eps_price_div"))
    assert _nan(row["eps_ttm_growth"])


def test_dropping_the_newest_quarter_just_ends_the_slice_earlier():
    hist = _full_hist()
    older = hist.loc[hist["period_ending"] != T("2026-07-01")]
    row = _row(older, _params("eps_price_div"))
    assert row["eps_ttm_growth"] == pytest.approx(
        ref_ttm(older, END, "reported_eps", 0.20), rel=1e-12)
    assert row["_eps_price_div_basis"][2] == "2026-04"


def test_a_hole_older_than_the_eight_quarters_does_not_matter():
    hist = _full_hist()
    holed = hist.loc[hist["period_ending"] != T(_month_back("2026-07", 9) + "-01")]
    row = _row(holed, _params("eps_price_div"))
    assert row["eps_ttm_growth"] == pytest.approx(ref_ttm(hist, END, "reported_eps", 0.20))


@pytest.mark.parametrize("prior, base, na", [
    ([0.03, 0.02, 0.02, 0.02], 0.20, True),        # tiny base: 0.09 < 0.20
    ([-0.5, -0.2, 0.1, -0.1], 0.20, True),         # negative base
    ([0.05, 0.05, 0.05, 0.05], 0.20, False),       # exactly at the base
    ([-0.5, -0.2, 0.1, -0.1], -1.0, False),        # base lowered: |prior| used
    ([0.0, 0.0, 0.0, 0.0], -1.0, True),            # zero prior is always N/A
])
def test_the_eps_base_rule(prior, base, na):
    eps = [0.3, 0.2, 0.2, 0.1] + prior + [0.1] * 4
    hist = _full_hist(eps=eps)
    row = _row(hist, _params("eps_price_div", eps_price_div_base=base))
    want = ref_ttm(hist, END, "reported_eps", base=base)
    assert _nan(row["eps_ttm_growth"]) == na
    if not na:
        assert row["eps_ttm_growth"] == pytest.approx(want, rel=1e-12)
        assert math.isfinite(row["eps_price_div"])


def test_revenue_needs_only_a_positive_prior():
    rev = [50.0, 40.0, 30.0, 20.0, 5.0, 3.0, 1.0, 0.5] + [1.0] * 4
    row = _row(_full_hist(rev=rev), _params("rev_price_div"))
    assert row["rev_ttm_growth"] == pytest.approx((140.0 - 9.5) / 9.5 * 100, rel=1e-12)
    rev0 = [5.0, 4.0, 3.0, 2.0, 0.0, 0.0, 0.0, 0.0] + [1.0] * 4
    assert _nan(_row(_full_hist(rev=rev0), _params("rev_price_div"))["rev_ttm_growth"])


def test_a_late_filing_is_a_hole_until_it_is_reported():
    """Q4 (fiscal 2026-01) is announced AFTER Q1 (fiscal 2026-04). Between
    the two reports the slice holds Q1 but not Q4: a hole, so N/A — never Q1
    read as the quarter after Q3. Once both are out, fiscal order rules."""
    hist = _full_hist()
    late = hist["period_ending"] == T("2026-01-01")
    hist.loc[late, "report_date"] = T("2026-06-20")             # after Q1's
    q1 = T(_report_of("2026-04"))
    assert q1 < T("2026-06-20")
    mid = T("2026-06-10")                                       # Q1 out, Q4 not
    p = _params("eps_price_div", "sue_eps", "beats_nm_eps", sue_eps_min_quarters=2)
    row = _row(hist, p, end=mid)
    assert _nan(row["eps_ttm_growth"]), "the unreported Q4 is a hole"
    assert row["beats_nm_eps"] == ref_beats(hist, mid, "eps", 4, 0.0)
    assert row["sue_eps"] == pytest.approx(ref_sue_analyst(hist, mid, "eps", 8, 2))
    after = T("2026-07-15")
    row = _row(hist, p, end=after)
    assert row["eps_ttm_growth"] == pytest.approx(
        ref_ttm(hist, after, "reported_eps", base=0.20), rel=1e-12)
    # The newest fiscal quarter is Q1 (2026-04), not the later-reported Q4.
    assert row["_eps_price_div_basis"][2] == "2026-04"


def test_proxy_rows_never_count_beside_real_ones():
    hist = _full_hist()
    proxy = _q("2026-10", "2026-10-31", eps=99.0, s_eps=5.0, s_eps_pct=50.0,
               proxy=True)
    with_proxy = pd.concat([hist, pd.DataFrame([proxy])], ignore_index=True)
    p = _params(*NEW, sue_eps_min_quarters=2)
    a, b = _row(hist, p), _row(with_proxy, p)
    for key in ("eps_ttm_growth", "eps_price_div", "sue_eps", "beats_nm_eps"):
        assert a[key] == pytest.approx(b[key]), key


def test_a_proxy_only_ticker_has_no_report_aligned_anchor():
    """Finnhub proxies carry real EPS actuals but a stamped date (period
    ending + 30 days): the TTM figures count, the date is never used."""
    hist = _full_hist()
    hist["report_date_proxy"] = True
    hist["report_date"] = hist["period_ending"] + pd.Timedelta(days=30)
    row = _row(hist, _params("eps_price_div"))
    assert row["eps_ttm_growth"] == pytest.approx(
        ref_ttm(hist, END, "reported_eps", base=0.20), rel=1e-12)
    assert _nan(row["eps_price_chg"]) and _nan(row["eps_price_div"])
    bars_row = _row(hist, _params("eps_price_div", eps_price_div_basis="bars252"))
    assert math.isfinite(bars_row["eps_price_div"])


def test_fewer_than_eight_quarters_is_na():
    row = _row(_regular(7, eps=EPS12, rev=REV12), _params("eps_price_div", "rev_price_div"))
    assert _nan(row["eps_ttm_growth"]) and _nan(row["rev_ttm_growth"])
    # The report-aligned price still has its anchor (quarter 5 exists).
    assert math.isfinite(row["eps_price_chg"])


# ── SUE ──────────────────────────────────────────────────────────────────

@pytest.mark.parametrize("lookback, min_q", [(8, 6), (4, 3), (12, 12)])
def test_analyst_sue_matches_the_hand_computation(lookback, min_q):
    hist = _full_hist()
    p = _params("sue_eps", "sue_rev", sue_eps_lookback=lookback,
                sue_eps_min_quarters=min_q, sue_rev_lookback=lookback,
                sue_rev_min_quarters=min_q)
    row = _row(hist, p)
    assert row["sue_eps"] == pytest.approx(
        ref_sue_analyst(hist, END, "eps", lookback, min_q), rel=1e-12)
    assert row["sue_rev"] == pytest.approx(
        ref_sue_analyst(hist, END, "rev", lookback, min_q), rel=1e-12)
    assert row["_sue_eps_basis"] == ("analyst", lookback, lookback)


@pytest.mark.parametrize("lookback, min_q", [(8, 6), (5, 2), (8, 8)])
def test_time_series_sue_matches_the_hand_computation(lookback, min_q):
    hist = _full_hist(s_eps=[np.nan] * 12)     # needs no estimates at all
    p = _params("sue_eps", "sue_rev", sue_eps_method="time_series",
                sue_rev_method="time_series", sue_eps_lookback=lookback,
                sue_eps_min_quarters=min_q, sue_rev_lookback=lookback,
                sue_rev_min_quarters=min_q)
    row = _row(hist, p)
    assert row["sue_eps"] == pytest.approx(
        ref_sue_ts(hist, END, "eps", lookback, min_q), rel=1e-12)
    assert row["sue_rev"] == pytest.approx(
        ref_sue_ts(hist, END, "rev", lookback, min_q), rel=1e-12)
    assert math.isfinite(row["sue_eps"])


def test_time_series_compares_with_exactly_four_fiscal_quarters_earlier():
    hist = _full_hist()
    # Remove the quarter four before the newest: the newest difference is
    # gone, so SUE is N/A however many other differences there are.
    holed = hist.loc[hist["period_ending"] != T(_month_back("2026-07", 4) + "-01")]
    p = _params("sue_eps", sue_eps_method="time_series", sue_eps_min_quarters=2)
    assert _nan(_row(holed, p)["sue_eps"])
    assert math.isfinite(_row(hist, p)["sue_eps"])


def test_sue_na_cases():
    p = _params("sue_eps")
    # The newest quarter has no surprise (a zacks row): N/A.
    s = list(SEPS12)
    s[0] = np.nan
    assert _nan(_row(_full_hist(s_eps=s), p)["sue_eps"])
    # Fewer than Min Q of the last Lookback quarters have one.
    s = [0.05, 0.02, np.nan, np.nan, np.nan, 0.03, 0.01, 0.02] + [0.1] * 4
    row = _row(_full_hist(s_eps=s), p)
    assert _nan(row["sue_eps"]) and row["_sue_eps_basis"][1] == 5
    # A hole in the window counts against Min Q the same way.
    hist = _full_hist()
    holed = hist.loc[~hist["period_ending"].isin(
        [T(_month_back("2026-07", k) + "-01") for k in (2, 5, 6)])]
    assert _nan(_row(holed, p)["sue_eps"])
    assert math.isfinite(_row(holed, _params("sue_eps", sue_eps_min_quarters=5))["sue_eps"])
    # Fewer quarters than the window at all.
    assert _nan(_row(_regular(5, eps=EPS12, s_eps=SEPS12), p)["sue_eps"])


@pytest.mark.parametrize("value, lookback, noisy", [
    (0.1, 6, True), (0.3, 10, True), (0.1, 8, False), (0.0, 8, False)])
def test_zero_deviation_is_na_even_through_float_noise(value, lookback, noisy):
    """Identical surprises: the two-pass mean can leave ~1e-17 (six 0.1s,
    ten 0.3s — eight average exactly), which a bare `sd > 0` would turn into
    an enormous SUE."""
    assert (np.std(np.full(lookback, value), ddof=1) > 0) == noisy, \
        "precondition: the window does / does not carry float noise"
    row = _row(_full_hist(s_eps=[value] * 12),
               _params("sue_eps", sue_eps_lookback=lookback, sue_eps_min_quarters=6))
    assert _nan(row["sue_eps"])


# ── Beat N of the last M ─────────────────────────────────────────────────

@pytest.mark.parametrize("m, thr", [(4, 0.0), (8, 0.0), (4, 5.0), (12, -1.0)])
def test_beats_count_matches_the_hand_computation(m, thr):
    hist = _full_hist()
    p = _params("beats_nm_eps", "beats_nm_rev", beats_nm_eps_m=m,
                beats_nm_eps_threshold_pct=thr, beats_nm_rev_m=m,
                beats_nm_rev_threshold_pct=thr)
    row = _row(hist, p)
    assert row["beats_nm_eps"] == ref_beats(hist, END, "eps", m, thr)
    assert row["beats_nm_rev"] == ref_beats(hist, END, "rev", m, thr)
    assert row["_beats_nm_eps_basis"] == (m, thr)


def test_beats_is_strict_and_null_or_missing_is_a_miss():
    pct = [5.0, 0.0, np.nan, 2.0] + [9.0] * 8      # 0.0 is not a beat (strict)
    hist = _full_hist(s_eps_pct=pct)
    row = _row(hist, _params("beats_nm_eps"))
    assert row["beats_nm_eps"] == 2
    # Q-3 (fiscal 2026-01, no surprise) missing as a row: still a miss in its
    # fiscal slot — counting the last four ROWS would reach Q-5 (a beat) = 3.
    holed = hist.loc[hist["period_ending"] != T("2026-01-01")]
    assert _row(holed, _params("beats_nm_eps"))["beats_nm_eps"] == 2, \
        "a missing quarter is a miss, not a reach further back"
    assert W.cell_tooltip("beats_nm_eps", row) == \
        "2 of the last 4 fiscal quarters beat by more than 0%"


# ── the estimate columns ─────────────────────────────────────────────────

def test_curr_estimates_follow_their_side_and_the_calendar_rule():
    hist = _full_hist()
    row = _row(hist, _params("reported_eps"))
    assert row["estimated_eps"] == pytest.approx(EST_EPS12[0])
    assert "estimated_rev" not in row, "no revenue family is live"
    row = _row(hist, _params("reported_eps", "surprise_rev_pct"))
    assert row["estimated_rev"] == pytest.approx(EST_REV12[0])
    # README open issue 13: a calendar report newer than every captured
    # quarter blanks the Curr cells — the estimate with them.
    cal = {"TKR": (T("2026-11-04"), None)}
    row = _row(hist, _params("reported_eps"), calendar=cal)
    assert row.get("_last_report_uncaptured") and _nan(row["estimated_eps"])


def test_the_q_blocks_carry_the_estimates():
    hist = _full_hist()
    row = _row(hist, _params("consec_eps_beats", "consec_rev_growth"))
    for k in (1, 2, 5):
        assert row[f"q{k}_estimated_eps"] == pytest.approx(EST_EPS12[k - 1])
        assert row[f"q{k}_estimated_rev"] == pytest.approx(EST_REV12[k - 1])


def _block_frame():
    row = {"symbol": "AAA", "close": 1.0, "pct_gain": 1.0, "reported_eps": 1.0,
           "estimated_eps": 0.9, "consec_eps_beats": 2,
           "last_report_date": T("2026-08-26")}
    for k in (1, 2):
        row.update({f"q{k}_report_date_eps": T("2026-08-26") - pd.Timedelta(days=91 * (k - 1)),
                    f"q{k}_reported_eps": 1.0, f"q{k}_estimated_eps": 0.9,
                    f"q{k}_surprise_eps_dollar": 0.1, f"q{k}_surprise_eps_pct": 11.1,
                    f"q{k}_yoy_eps_pct": 5.0,
                    f"_q{k}_period_ending": T("2026-07-01") - pd.DateOffset(months=3 * (k - 1))})
    return pd.DataFrame([row])


def test_estimate_columns_sit_beside_reported_and_are_hidden_by_default():
    df = _block_frame()
    full = [k for _h, k, _f in W._build_dynamic_columns(df)[0]]
    i = full.index("q2_reported_eps")
    assert full[i + 1] == "q2_estimated_eps"
    assert full[full.index("reported_eps") + 1] == "estimated_eps"
    shown = [k for _h, k, _f in W._build_dynamic_columns(
        df, hidden_types=W.DEFAULT_HIDDEN_EARNINGS_TYPES)[0]]
    assert shown == [k for k in full
                     if "estimated" not in k and k != "last_report_date"]
    assert W.earnings_column_types_of("q3_estimated_rev") == ("q_estimated_rev",)
    assert W.earnings_column_types_of("estimated_eps") == ("curr_estimated_eps",)
    labels = W.EARNINGS_COLUMN_TYPE_LABELS
    assert labels["q_estimated_eps"] == "Q-X Est EPS"
    assert labels["curr_estimated_rev"] == "Curr Est Rev"
    assert W.ESTIMATE_EARNINGS_TYPES <= W.DEFAULT_HIDDEN_EARNINGS_TYPES
    headers = dict((k, h) for h, k, _f in W._build_dynamic_columns(df)[0])
    assert headers["q2_estimated_eps"] == "Q-2 Est EPS"
    assert headers["estimated_eps"] == "Curr Est EPS"


def test_estimate_cells_have_the_quarter_tooltip_and_the_date_anchor():
    rec = _block_frame().iloc[0].to_dict()
    assert W.cell_tooltip("q2_estimated_eps", rec).startswith("Q-2 · reported 2026-05-27")
    assert W.cell_tooltip("estimated_eps", rec).startswith("Most recent quarter")
    assert W._anchor_date_value("q2_estimated_eps", rec) == rec["q2_report_date_eps"]
    assert W._anchor_date_value("estimated_eps", rec) == rec["last_report_date"]


def test_the_quarter_view_shows_estimates_only_when_their_type_is_shown(_qapp):
    from trade_scanner_fh.gui.quarter_view import build_quarter_view
    rec = _block_frame().iloc[0].to_dict()
    hidden = W.DEFAULT_HIDDEN_EARNINGS_TYPES
    labels = [r.label for r in build_quarter_view(rec, hidden_types=hidden).rows]
    assert "Est EPS" not in labels and "Reported EPS" in labels
    labels = [r.label for r in build_quarter_view(rec, hidden_types=set()).rows]
    assert labels[labels.index("Reported EPS") + 1] == "Est EPS"
    # No Q-X blocks: the Current rows, which follow the Curr Est type.
    cur = {k: v for k, v in rec.items() if not k.startswith(("q", "_q"))}
    labels = [r.label for r in build_quarter_view(cur, hidden_types=hidden).rows]
    assert labels == ["Reported EPS"]
    labels = [r.label for r in build_quarter_view(cur, hidden_types=set()).rows]
    assert labels == ["Reported EPS", "Est EPS"]


def test_colour_rules_offer_the_q_x_estimate_type():
    q_types = [t for t, _l in W.EARNINGS_COLUMN_TYPES if t.startswith("q_")]
    assert "q_estimated_eps" in q_types and "q_estimated_rev" in q_types
    assert not any(t.startswith("q_") for t in ("curr_estimated_eps",))


# ── funnel and Display Only agree, row by row ────────────────────────────

_ROWS = {
    "eps_price_div": [{"eps_price_div": v} for v in (-40.0, 24.99, 25.0, 300.0, np.nan)],
    "rev_price_div": [{"rev_price_div": v} for v in (-40.0, 24.99, 25.0, 300.0, np.nan)],
    "sue_eps": [{"sue_eps": v} for v in (-3.0, 1.49, 1.5, 4.0, np.nan)],
    "sue_rev": [{"sue_rev": v} for v in (-3.0, 1.49, 1.5, 4.0, np.nan)],
    "beats_nm_eps": [{"beats_nm_eps": v} for v in (0, 2, 3, 4, np.nan)],
    "beats_nm_rev": [{"beats_nm_rev": v} for v in (0, 2, 3, 4, np.nan)],
}


@pytest.mark.parametrize("key", NEW)
def test_display_only_flags_exactly_the_rows_the_filter_drops(key):
    spec = R.get(key)
    rows = _ROWS[key]
    df = pd.DataFrame(rows)
    p_filter = _params(key, display=False)
    p_display = _params(key, display=True)
    stages = R.family_stages(key, p_filter, BuildContext())
    assert len(stages) == 1
    mask = stages[0][1](df)
    assert R.family_stages(key, p_display, BuildContext()) == []
    for i, row in enumerate(rows):
        fails: dict = {}
        R.family_flags(key, p_display, row, fails)
        if _nan(row[key]):
            assert not bool(mask.iloc[i]), "N/A must fail the filter (fail closed)"
            assert not fails, "N/A shows N/A, not red"
        else:
            assert bool(fails) == (not bool(mask.iloc[i])), (key, row, fails)
        off: dict = {}
        R.family_flags(key, _params(), row, off)
        assert not off
    assert spec.columns and all(c.tooltip for c in spec.columns)


@pytest.mark.parametrize("key", NEW)
def test_a_filter_whose_column_is_missing_drops_every_row(key):
    stages = R.family_stages(key, _params(key, display=False), BuildContext())
    assert not stages[0][1](pd.DataFrame({"symbol": ["A", "B"]})).any()


@pytest.mark.parametrize("key", NEW)
def test_every_new_family_is_off_by_default_and_three_state(key):
    spec = R.get(key)
    p = S.ScanParams()
    assert getattr(p, spec.enabled_attr) is False
    assert getattr(p, spec.display_attr) is False
    assert spec.display_only_supported and spec.point_in_time


def test_the_defaults_are_the_briefs():
    p = S.ScanParams()
    assert (p.eps_price_div_base, p.eps_price_div_basis, p.eps_price_div_min) == \
        (0.20, "report", 25.0)
    assert (p.rev_price_div_basis, p.rev_price_div_min) == ("report", 25.0)
    for side in ("eps", "rev"):
        assert (getattr(p, f"sue_{side}_method"), getattr(p, f"sue_{side}_lookback"),
                getattr(p, f"sue_{side}_min_quarters"), getattr(p, f"sue_{side}_min")) == \
            ("analyst", 8, 6, 1.5)
        assert (getattr(p, f"beats_nm_{side}_m"),
                getattr(p, f"beats_nm_{side}_threshold_pct"),
                getattr(p, f"beats_nm_{side}_min")) == (4, 0.0, 3)


def test_trailing_reach_counts_only_when_live():
    base = _params().max_trailing_bars()
    assert base < EM.PRICE_BARS + 1
    p = _params("eps_price_div")
    assert p.max_trailing_bars() == max(base, 5 * EM.SESSIONS_PER_REPORT + 1)
    p = _params("rev_price_div", rev_price_div_basis="bars252")
    assert p.max_trailing_bars() == max(base, EM.PRICE_BARS + 1)
    assert _params("sue_eps", "beats_nm_rev").max_trailing_bars() == base


def test_the_tooltips_name_the_quarters_and_the_anchor():
    hist = _full_hist()
    row = _row(hist, _params("eps_price_div", "sue_rev"))
    q5 = ref_slots(hist, END, 8)[4]["report_date"].date().isoformat()
    assert W.cell_tooltip("eps_price_chg", row) == (
        f"From the close on {q5} (report of fiscal quarter 2025-07) to the scan End")
    assert W.cell_tooltip("eps_ttm_growth", row).startswith("TTM to fiscal quarter 2026-07")
    assert W.cell_tooltip("sue_rev", row) == "Analyst SUE over 8 of the last 8 fiscal quarters"
    hist["report_date_proxy"] = True
    row = _row(hist, _params("eps_price_div"))
    assert W.cell_tooltip("eps_price_div", row).startswith("No anchor close")


# ── a back-dated scan reads nothing after End ────────────────────────────

BACK = date(2026, 6, 30)


def _store(tmp_path, monkeypatch, poison: bool):
    out = tmp_path / ("poison" if poison else "clean")
    out.mkdir()
    df = _bars(seed=5)
    if poison:
        after = df.index > pd.Timestamp(BACK)
        for col in ("Open", "High", "Low", "Close"):
            df.loc[after, col] = (df.loc[after, col] * 50).astype(df[col].dtype)
    df.to_parquet(out / "TKR.parquet")
    monkeypatch.setattr(data_engine.config, "PARQUET_DIR", out)
    data_engine.clear_ohlcv_cache()


def _context(poison: bool):
    hist = _full_hist()
    hist = hist.loc[hist["report_date"] <= T(BACK)] if not poison else pd.concat(
        [hist, pd.DataFrame([_q("2026-10", "2026-10-20", eps=50.0, rev=9e5,
                                s_eps=40.0, s_eps_pct=900.0, s_rev=8e5,
                                s_rev_pct=900.0, est_eps=10.0, est_rev=1e5)])],
        ignore_index=True)
    ctx = S.ScanContext()
    ctx.earnings_history_lookup = {"TKR": hist}
    return ctx


@pytest.mark.parametrize("extra", [{}, {"eps_price_div_basis": "bars252",
                                        "sue_eps_method": "time_series",
                                        "beats_nm_rev_m": 8}])
def test_a_back_dated_scan_reads_nothing_after_end(tmp_path, monkeypatch, extra):
    rows = {}
    for poison in (False, True):
        _store(tmp_path, monkeypatch, poison)
        p = S.ScanParams(start_date=date(2026, 6, 1), end_date=BACK)
        for f in S.ScanParams.__dataclass_fields__:
            if f.endswith("_enabled"):
                setattr(p, f, False)
        for key in NEW + ("reported_eps", "consec_eps_beats"):
            spec = R.get(key)
            setattr(p, spec.enabled_attr, True)
            setattr(p, spec.display_attr, True)
        for k, v in extra.items():
            setattr(p, k, v)
        res = S.run_scan(["TKR"], p, context=_context(poison))
        assert not res.errors, res.errors
        rows[poison] = res.results_df.set_index("symbol").loc["TKR"]
    cols = ("eps_ttm_growth", "eps_price_chg", "eps_price_div", "rev_ttm_growth",
            "rev_price_chg", "rev_price_div", "sue_eps", "sue_rev", "beats_nm_eps",
            "beats_nm_rev", "estimated_eps", "q1_estimated_eps")
    for c in cols:
        a, b = rows[False][c], rows[True][c]
        assert not _nan(a), f"{c} should have a value on this history"
        assert a == pytest.approx(b), (c, a, b)
    # ...and they are the hand values as of End.
    hist = _full_hist()
    assert rows[False]["eps_ttm_growth"] == pytest.approx(
        ref_ttm(hist, BACK, "reported_eps", base=0.20), rel=1e-12)
    bars = pd.read_parquet(tmp_path / "clean" / "TKR.parquet")
    if not extra:
        q5 = ref_slots(hist, BACK, 8)[4]["report_date"]
        assert rows[False]["eps_price_chg"] == pytest.approx(
            ref_price_chg(bars, BACK, q5), rel=1e-12)
        assert rows[False]["sue_eps"] == pytest.approx(
            ref_sue_analyst(hist, BACK, "eps", 8, 6), rel=1e-12)
    else:
        assert rows[False]["sue_eps"] == pytest.approx(
            ref_sue_ts(hist, BACK, "eps", 8, 6), rel=1e-12)
        assert rows[False]["beats_nm_rev"] == ref_beats(hist, BACK, "rev", 8, 0.0)


# ── the panel: rows, controls, presets ───────────────────────────────────

def test_panel_rows_drive_scanparams(_qapp):
    from trade_scanner_fh.gui.widgets import IndicatorPanel
    panel = IndicatorPanel()
    for key in NEW:
        assert key in panel.rows and panel.rows[key].display_only is not None
    d = panel.rows["eps_price_div"]
    d.set_enabled(True)
    d.set_value("basis", "bars252")
    d.set_value("base", 0.5)
    s = panel.rows["sue_rev"]
    s.set_value("display_only", True)
    s.set_value("method", "time_series")
    s.set_value("lookback", 10)
    b = panel.rows["beats_nm_eps"]
    b.set_enabled(True)
    b.set_value("m", 6)
    p = panel.build_scan_params(date(2026, 1, 2), date(2026, 11, 6))
    assert (p.eps_price_div_enabled, p.eps_price_div_basis, p.eps_price_div_base) == \
        (True, "bars252", 0.5)
    assert (p.sue_rev_display_only, p.sue_rev_method, p.sue_rev_lookback) == \
        (True, "time_series", 10)
    assert (p.beats_nm_eps_enabled, p.beats_nm_eps_m) == (True, 6)
    assert p.rev_price_div_enabled is False and p.sue_eps_display_only is False


def test_a_v820_preset_leaves_every_new_family_off(_qapp):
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


def test_the_panel_places_the_new_rows_in_their_sections():
    layout = R.panel_layout()
    section, where = None, {}
    for item in layout:
        if item[0] == "section":
            section = item[1]
        elif item[0] == "row":
            where[item[1].key] = section
    for key in ("eps_price_div", "rev_price_div", "sue_eps", "sue_rev"):
        assert where[key] == "Earnings Filters"
    for key in ("beats_nm_eps", "beats_nm_rev"):
        assert where[key] == "Per-Quarter Earnings (Zacks)"


# ── Phase 4 fix: Earnings Dates Display Only reads the funnel's columns ──

@pytest.mark.parametrize("col", ED.DATA_COVERAGE_COLS)
def test_dates_display_only_counts_the_same_data_columns_as_the_funnel(col):
    """A row with NO date but one most-recent-quarter data value is kept by
    the funnel (Dates >= Data, invariant 25) — v8.2.0's flag left YoY out of
    its "has data" test and painted such a row red."""
    row = {"days_since_er": np.nan, "days_until_er": np.nan, col: 12.0}
    for key in ("days_since_er", "days_until_er", "days_until_er_max"):
        spec = R.get(key)
        p = _params(earnings_dates_only=True)
        setattr(p, spec.enabled_attr, True)
        stages = R.family_stages(key, p, BuildContext())
        assert bool(stages[0][1](pd.DataFrame([row])).iloc[0]), (key, col)
        setattr(p, spec.display_attr, True)
        fails: dict = {}
        R.family_flags(key, p, row, fails)
        assert not fails, (key, col)
    bare = {"days_since_er": np.nan}
    p = _params("days_since_er", earnings_dates_only=True)
    fails = {}
    R.family_flags("days_since_er", p, bare, fails)
    assert fails == {"days_since_er": True}, "no data and no date is still red"


# ── Phase 4 fix: HV Percentile does not count a float-noise tie as below ─

def test_hv_percentile_treats_a_float_noise_tie_as_a_tie():
    """A sub-penny name trading at four prices: windows holding the same
    returns in a different order are exact ties, which the rolling std
    breaks in its last bits (8 of 14,637 tickers on the 2026-11-06 store)."""
    rng = np.random.default_rng(502)
    close = np.array([0.0105, 0.011, 0.0115, 0.012])[rng.integers(0, 4, 300)]
    df = pd.DataFrame({"Close": close.astype("float32")},
                      index=pd.bdate_range("2024-01-02", periods=300))
    hv = I._rolling_hv_series(df["Close"], 20).iloc[-252:].dropna()
    cur, prior = hv.iloc[-1], hv.iloc[:-1]
    strict = int((prior < cur).sum())
    ties = prior[(prior < cur) & (prior >= cur * (1 - 1e-9))]
    assert len(ties) > 0 and (cur - ties).abs().max() < 1e-12 * cur, \
        "precondition: this frame has float-noise ties"
    got = I.hv_percentile(df, lookback=20, window=252)
    assert got == pytest.approx((strict - len(ties)) / prior.size * 100.0)
    assert got < strict / prior.size * 100.0


def test_hv_percentile_still_counts_a_real_difference():
    rng = np.random.default_rng(1)
    c = 50.0 * np.exp(np.cumsum(rng.normal(0, 0.02, 400)))
    df = pd.DataFrame({"Close": c.astype("float32")},
                      index=pd.bdate_range("2024-01-02", periods=400))
    hv = I._rolling_hv_series(df["Close"], 20).iloc[-252:].dropna()
    cur, prior = hv.iloc[-1], hv.iloc[:-1]
    assert I.hv_percentile(df) == pytest.approx(float((prior < cur).sum()) / prior.size * 100)
