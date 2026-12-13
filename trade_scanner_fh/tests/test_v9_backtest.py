"""v9.0.0 Phase 9 — the backtest harness (`backtest.py`, `cli backtest`).

A synthetic store (module-scoped, in a temp dir) carries a planted ticker
whose outcomes are known by construction, a ticker whose bars end early, an
ETF, quarterly earnings for ten tickers and FY estimate-revision series for
five. Every expected number is computed here from the arrays that were
written, never from the module under test.

The brief's development smoke tests map onto: planted outcomes (1), the
truncation canary (2), future poison (3), independent recomputation (4),
edge of data (5), scan parity with the CLI (6), determinism and resume (7)
and the placebo (8); the mutation checks (9) run from the work dir.
"""
import hashlib
import io
import json
import shutil
import subprocess
import sys
from datetime import date
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from trade_scanner_fh import backtest as B
from trade_scanner_fh import config, data_engine, runspec, scoring
from trade_scanner_fh import revisions_metrics as RM
from trade_scanner_fh import revisions_store as RS

DAYS = pd.bdate_range("2024-01-02", "2025-12-31")
TICKS = [f"T{i:02d}" for i in range(30)]
SYMS = TICKS + ["PLNT", "ENDS", "PRXY", "LATE", "ETF1"]
I0 = next(i for i in range(300, 320) if DAYS[i].weekday() == 4)
D0 = DAYS[I0].date()
ENDS_LAST = I0 + 10                     # ENDS has bars through DAYS[I0 + 10]
EARN = TICKS[:10]
REVS = TICKS[:5]
FETCHED = "2026-01-05T00:00:00Z"

OFF = {k: {"mode": "off"} for k in ("sma1", "sma2", "sti", "dist_high", "pct_gain", "adr")}
GATES = {"min_price": {"mode": "filter"}, "avg_vol": {"mode": "filter"},
         "dollar_vol": {"mode": "filter"}}
A_IND = {**OFF, **GATES, "hv_pct": {"mode": "filter", "max_pct": 60},
         "atr_ratio": {"mode": "filter", "max_ratio": 1.3}}
S_IND = {**OFF, **GATES, "hv_pct": {"mode": "display"}}
S_SCORE = {"enabled": True, "factors": [{"column": "hv_pct", "direction": "lower"}]}
N_IND = {k: {"mode": "off"} for k in ("sma1", "sma2", "sti", "dist_high", "pct_gain",
                                      "adr", "min_price", "avg_vol", "dollar_vol")}


def _spec(ind, score=None, **window):
    s = {"spec_version": 1, "window": {"timeframes": ["1M"], **window}, "indicators": ind}
    if score:
        s["score"] = score
    return s


def _cfg(variants, **over):
    c = {"backtest_version": 1, "variants": variants,
         "dates": {"start": D0.isoformat(), "cadence": {"sessions": 10}},
         "horizons": [20, 60], "cooldown": 20, "bootstrap": {"reps": 200}, "seed": 1}
    for k, v in over.items():
        if isinstance(v, dict) and isinstance(c.get(k), dict):
            c[k] = {**c[k], **v}
        else:
            c[k] = v
    return c


A = {"name": "A", "spec": _spec(A_IND), "description": "gates + hv_pct + atr_ratio"}
P = {"name": "P", "spec": _spec({**OFF, **GATES}), "score": "random"}
S = {"name": "S", "spec": _spec(S_IND, S_SCORE)}


# ═════════════════════════════════════════════════════════════════════════
# the synthetic store
# ═════════════════════════════════════════════════════════════════════════

def _frame(c, rng, *, vol=2e6, idx=DAYS):
    n = len(c)
    o = c * (1 + rng.normal(0, 0.004, n))
    hi = np.maximum(o, c) * (1 + rng.uniform(0.001, 0.012, n))
    lo = np.minimum(o, c) * (1 - rng.uniform(0.001, 0.012, n))
    df = pd.DataFrame({"Open": o, "High": hi, "Low": lo, "Close": c.astype("float32"),
                       "Volume": vol * (1 + 0.5 * rng.random(n)), "Stock Splits": 0.0},
                      index=idx[:n])
    df.index.name = "Date"
    return df


def _walk(seed):
    rng = np.random.default_rng(seed)
    mu = (-0.001, 0.0, 0.001, 0.002)[seed % 4]
    c = 30.0 * np.exp(np.cumsum(rng.normal(mu, 0.02, len(DAYS))))
    return _frame(np.maximum(c, 12.0), rng)


def _planted():
    """Exactly 20.00 through D0 (High 20.50, and 20.75 on D0 itself — the
    base includes the as-of bar), then +0.45 a session: 20.45 on the first
    session after D0 (below the base), 20.90 on the second (a new high),
    24.05 on the ninth (the first close >= +20%), 29.00 on the twentieth
    (+45%)."""
    rng = np.random.default_rng(99)
    i = np.arange(len(DAYS))
    c = np.full(len(DAYS), 20.0)
    c[I0 + 1:] = 20.0 + 0.45 * (i[I0 + 1:] - I0)
    df = _frame(c, rng)
    after = i > I0
    df["Open"] = c
    df.loc[after, "High"] = c[after] + 0.2
    df.loc[after, "Low"] = c[after] - 0.2
    df.loc[~after, "High"] = 20.5
    df.loc[~after, "Low"] = 19.5
    df.iloc[I0, df.columns.get_loc("High")] = 20.75
    return df


def _spy():
    rng = np.random.default_rng(7)
    i = np.arange(len(DAYS))
    c = 400 + 0.4 * i + 4 * np.sin(i / 9.0)
    return _frame(c, rng, vol=8e7)


def _earnings():
    rows = []
    q_ends = pd.date_range("2023-03-31", "2025-12-31", freq="QE")
    for k, sym in enumerate(EARN):
        for j, pe in enumerate(q_ends):
            eps = 0.5 + 0.04 * j * (1 + k % 3) + 0.02 * k
            rev = 100.0 + 6 * j + k
            rows.append({"ticker": sym, "period_ending": pe,
                         "report_date": pe + pd.Timedelta(days=30 + k),
                         "report_time": "Close", "estimated_eps": eps - 0.03,
                         "reported_eps": eps, "surprise_eps": 0.03,
                         "surprise_eps_pct": 0.03 / abs(eps - 0.03) * 100,
                         "estimated_rev": rev - 1, "reported_rev": rev,
                         "surprise_rev": 1.0, "surprise_rev_pct": 100 / (rev - 1),
                         "source": "finviz", "updated_at": pd.Timestamp("2026-01-05"),
                         "report_date_proxy": False, "yoy_eps_pct": np.nan,
                         "yoy_rev_pct": np.nan, "eps_source": "finviz",
                         "rev_source": "finviz", "eps_flag": ""})
    # PRXY: only finnhub calendar proxies (quarter-end + 30 d) until one real
    # report late in 2025 — at an earlier End the proxies are all there is.
    for pe in pd.date_range("2023-12-01", "2025-06-01", freq="3MS"):
        rows.append(_erow("PRXY", pe, pe + pd.Timedelta(days=30), eps=0.3, proxy=True,
                          source="finnhub"))
    rows.append(_erow("PRXY", pd.Timestamp("2025-09-01"), pd.Timestamp("2025-11-14"),
                      eps=0.4))
    # LATE: its 2024-03 quarter was back-filled with a report date after the
    # 2025-03 report that takes its YoY from it (the GLXY class).
    for pe, rd, eps, rev in (("2023-12-31", "2024-02-10", 0.20, 80.0),
                             ("2024-03-31", "2025-12-10", 0.25, 90.0),
                             ("2024-12-31", "2025-02-12", 0.30, 95.0),
                             ("2025-03-31", "2025-05-13", 0.35, 120.0)):
        rows.append(_erow("LATE", pd.Timestamp(pe), pd.Timestamp(rd), eps=eps, rev=rev))
    return pd.DataFrame(rows)


def _erow(sym, pe, rd, *, eps, rev=np.nan, proxy=False, source="finviz"):
    return {"ticker": sym, "period_ending": pe, "report_date": rd, "report_time": "Close",
            "estimated_eps": np.nan if proxy else eps - 0.02, "reported_eps": eps,
            "surprise_eps": np.nan, "surprise_eps_pct": np.nan,
            "estimated_rev": np.nan, "reported_rev": rev, "surprise_rev": np.nan,
            "surprise_rev_pct": np.nan, "source": source,
            "updated_at": pd.Timestamp("2026-01-05"), "report_date_proxy": proxy,
            "yoy_eps_pct": np.nan, "yoy_rev_pct": np.nan, "eps_source": source,
            "rev_source": None if np.isnan(rev) else source, "eps_flag": ""}


def _calendar():
    """Today's calendar: every last report is after the store's end, as a
    calendar fetched after the bars would be."""
    syms = EARN + ["PRXY", "LATE"]
    return pd.DataFrame({"ticker": syms,
                         "last_earnings": pd.to_datetime(["2026-01-20"] * len(syms)),
                         "next_earnings": pd.to_datetime([None] * len(syms)),
                         "updated_at": pd.Timestamp("2026-01-21"), "source": "nasdaq",
                         "last_source": "nasdaq", "next_source": None})


def _rev_records(k):
    recs = []
    for fy, rel_of in (("2024FY", lambda d: 1 if d.year == 2024 else 0),
                       ("2025FY", lambda d: 2 if d.year == 2024 else 1),
                       ("2026FY", lambda d: 3 if d.year == 2024 else 2)):
        for j, d in enumerate(pd.date_range("2023-08-04", "2025-12-26", freq="7D")):
            rel = rel_of(d)
            if rel <= 0:
                continue
            mean = 1.0 + (0.004 if k % 2 == 0 else -0.003) * j
            for typ, m in (("E", mean), ("S", 1000 * mean)):
                recs.append({"ticker": None, "fiscalPeriod": fy, "estimateType": typ,
                             "estimateDate": f"{d.date()}T00:00:00",
                             "relativeFiscalPeriod": rel, "estimates": 5,
                             "upRevisions": 1, "downRevisions": 0, "mean": m,
                             "high": m, "low": m, "price": 30.0})
    return recs


def _redirect(mp, root: Path):
    mp.setattr(config, "DATA_DIR", root)
    for name, rel in config.DATA_DIR_PATHS.items():
        mp.setattr(config, name, root / rel)
    mp.setattr(config, "PARQUET_DIR", root / "ohlcv")
    mp.setattr(config, "SECTOR_MAP_PARQUET", root / "sector_map.parquet")
    data_engine.clear_ohlcv_cache()
    RM.clear_cache()


def _build(root: Path):
    (root / "ohlcv").mkdir(parents=True)
    for k, sym in enumerate(TICKS):
        _walk(k + 1).to_parquet(root / "ohlcv" / f"{sym}.parquet")
    _planted().to_parquet(root / "ohlcv" / "PLNT.parquet")
    _walk(77).iloc[:ENDS_LAST + 1].to_parquet(root / "ohlcv" / "ENDS.parquet")
    _walk(55).to_parquet(root / "ohlcv" / "ETF1.parquet")
    _walk(91).to_parquet(root / "ohlcv" / "PRXY.parquet")
    _walk(92).to_parquet(root / "ohlcv" / "LATE.parquet")
    _spy().to_parquet(root / "ohlcv" / "SPY.parquet")
    pd.DataFrame({"symbol": SYMS, "etf": [s == "ETF1" for s in SYMS],
                  "adr": [False] * len(SYMS)}).to_csv(root / "universe.csv", index=False)
    (root / "presets").mkdir()
    from trade_scanner_fh.earnings_history import save_earnings_history
    save_earnings_history(_earnings(), sort=True, dedup=False)
    _calendar().to_parquet(root / "earnings_dates.parquet", index=False)
    for k, sym in enumerate(REVS):
        RS.save(sym, RS.normalize_page(_rev_records(k), fetched_at=FETCHED))


@pytest.fixture(scope="module")
def store(tmp_path_factory):
    mp = pytest.MonkeyPatch()
    root = tmp_path_factory.mktemp("bt_store") / "scanner_data"
    root.mkdir()
    _redirect(mp, root)
    _build(root)
    data_engine.clear_ohlcv_cache()
    yield root
    data_engine.clear_ohlcv_cache()
    RM.clear_cache()
    mp.undo()


@pytest.fixture(autouse=True)
def _revisions_on_this_store(store, monkeypatch, _isolate_main_window):
    """conftest's autouse fixture points ESTIMATE_REVISIONS_DIR at an empty
    per-test folder (so a stray fetch never writes the dev store); every test
    here reads this module's store, revisions included."""
    monkeypatch.setattr(config, "ESTIMATE_REVISIONS_DIR", store / "estimate_revisions")
    RM.clear_cache()


@pytest.fixture(scope="module")
def run(store, tmp_path_factory):
    """One shared run: A, P (random score over the hard gates) and S (scored)."""
    out = tmp_path_factory.mktemp("bt_run")
    return B.run_backtest(_cfg([A, P, S]), out_dir=out)


class _Swap:
    """Point the app at another store for a block, then back."""

    def __init__(self, root):
        self.root, self.mp = root, pytest.MonkeyPatch()

    def __enter__(self):
        _redirect(self.mp, self.root)
        return self.root

    def __exit__(self, *exc):
        self.mp.undo()
        data_engine.clear_ohlcv_cache()
        RM.clear_cache()


def _store_hash(root: Path) -> str:
    h = hashlib.sha256()
    for p in sorted(root.rglob("*")):
        if p.is_file():
            h.update(p.relative_to(root).as_posix().encode() + p.read_bytes())
    return h.hexdigest()


def _norm(df: pd.DataFrame) -> pd.DataFrame:
    """A scan frame as the cache keeps it (output columns, parquet types),
    sorted by symbol."""
    buf = io.BytesIO()
    B._cache_frame(df).to_parquet(buf, index=False)
    buf.seek(0)
    out = pd.read_parquet(buf)
    return out.sort_values("symbol").reset_index(drop=True) if len(out) else out


# ═════════════════════════════════════════════════════════════════════════
# config validation
# ═════════════════════════════════════════════════════════════════════════

def test_a_minimal_config_is_valid():
    assert B.validate_config(_cfg([A])) == []


def test_config_problems_name_the_key_and_what_is_valid():
    errs = "\n".join(B.validate_config({
        "backtest_version": 2, "variantz": [], "dates": {"strat": "2024-01-01"},
        "horizons": [20, 20, 0], "breakouts": {"new_high": {"base": 1}},
        "cooldown": -1, "hard_gates": ["min_prices"], "bootstrap": {"reps": "x"},
        "allow_non_pit": "yes", "seed": 1.5}))
    for frag in ("backtest_version: 2 is not supported",
                 'variantz: unknown key (did you mean "variants"?)',
                 "variants: must be a non-empty list",
                 'dates.strat: unknown key (did you mean "start"?)',
                 "dates.start: missing", "horizons[2]: 0 is outside 1..252",
                 "horizons: lists a horizon twice",
                 "breakouts.new_high.base: 1 is outside 2..504",
                 "cooldown: -1 is outside 0..504",
                 'hard_gates[0]: "min_prices" is not a family (did you mean "min_price"?)',
                 "bootstrap.reps: must be a whole number", "allow_non_pit: must be true or false",
                 "seed: must be a whole number"):
        assert frag in errs, frag


def test_variant_problems_name_the_variant():
    bad = [{"name": "A", "spec": {"spec_version": 1, "indicators": {"hv_pct": {"mode": "x"}}}},
           {"name": "A", "spec": _spec(A_IND), "score": "best", "baseline": "Z"},
           {"spec": _spec(A_IND), "spec_file": "x.json"}]
    errs = "\n".join(B.validate_config(_cfg(bad)))
    assert "variants[0].spec: indicators.hv_pct.mode" in errs
    assert 'variants[1].name: "A" is used twice' in errs
    assert 'variants[1].score: "best"' in errs
    assert 'variants[1].baseline: "Z"' in errs and '"hard_gates"' in errs
    assert "variants[2].name: must be a non-empty name" in errs
    assert 'variants[2]: give "spec" or "spec_file", not both' in errs


@pytest.mark.parametrize("variant, needle", [
    ({"spec": {"spec_version": 1, "window": {"sequenced": {
        "start": "2025-01-01", "end": "2025-06-01", "n": 1, "unit": "months"}},
        "indicators": GATES}}, "a Sequenced Run cannot be backtested"),
    ({"spec": _spec(GATES, timeframes=["1M", "3M"])}, "needs exactly one window"),
    ({"spec": {"spec_version": 1, "window": {"custom_range": True, "start": "2025-01-01"},
               "indicators": GATES}}, "needs exactly one window"),
    ({"spec": {**_spec(GATES), "universe": {"tickers": ["T01"]}}}, "a Lookup"),
    ({"spec": {**_spec(GATES), "universe": {"ipo_max_days": 30}}}, "ipo_max_days"),
    ({"spec": {**_spec(GATES), "refresh": {"revisions": "passers"}}}, "never writes"),
    ({"spec": _spec(S_IND, S_SCORE), "score": "random"}, "switch the spec's score off"),
    ({"spec": _spec({**GATES, "fv_pe": {"mode": "display"}})}, "allow_non_pit"),
    ({"spec": _spec({**GATES, "days_until_er": {"mode": "display"}})},
     "the report that actually came next"),
])
def test_variants_the_harness_cannot_backtest_are_refused(store, variant, needle):
    with pytest.raises(B.ConfigError) as exc:
        B.run_backtest(_cfg([{"name": "X", **variant}]), out_dir=store.parent / "never",
                       write=False)
    assert needle in "\n".join(exc.value.errors)
    assert not (store.parent / "never").exists()


def test_output_inside_the_data_directory_is_refused(store):
    with pytest.raises(B.ConfigError, match="inside the data directory"):
        B.run_backtest(_cfg([A]), out_dir=store / "bt")
    assert not (store / "bt").exists()


# ═════════════════════════════════════════════════════════════════════════
# dates, cooldown, quintiles, statistics
# ═════════════════════════════════════════════════════════════════════════

def test_weekly_dates_are_each_weeks_last_session():
    sess = pd.bdate_range("2025-01-01", "2025-03-31")
    sess = sess.drop(pd.Timestamp("2025-01-17"))          # a Friday holiday
    got = B.as_of_dates(sess, start=date(2025, 1, 1), end=date(2025, 3, 26),
                        cadence="weekly", max_horizon=5)
    assert date(2025, 1, 16) in got                       # Thursday stands in
    assert date(2025, 1, 17) not in got
    assert all(d.weekday() == 4 for d in got if d != date(2025, 1, 16))
    assert got[-1] == date(2025, 3, 21)                    # the cut week is left out
    auto = B.as_of_dates(sess, start=date(2025, 1, 1), end="auto", cadence="weekly",
                         max_horizon=20)
    assert auto[-1] <= sess[len(sess) - 1 - 20].date()
    every = B.as_of_dates(sess, start=date(2025, 1, 6), end="latest",
                          cadence={"sessions": 7}, max_horizon=5)
    pos = [list(sess.date).index(d) for d in every]
    assert every[0] == date(2025, 1, 6) and set(np.diff(pos)) == {7}


def test_a_repeat_signal_inside_the_cooldown_counts_once():
    sess = pd.bdate_range("2025-01-01", periods=80)
    d = [sess[i].date() for i in (0, 5, 10, 20, 25, 45)]
    sig = pd.DataFrame({"date": d, "symbol": ["X"] * 6})
    keep = B.cooldown_keep(sig, sess, 20)
    # 0 counts; 5, 10 within 20 of 0; 20 counts (20 sessions on); 25 within
    # 20 of 20; 45 counts.
    assert keep.tolist() == [True, False, False, True, False, True]
    assert B.cooldown_keep(sig, sess, 0).all()


def test_quintiles_come_from_the_rank_per_date():
    sig = pd.DataFrame({"date": [date(2025, 1, 3)] * 10 + [date(2025, 1, 10)] * 3,
                        "symbol": list("ABCDEFGHIJ") + list("XYZ"),
                        scoring.RANK_COL: list(range(10, 0, -1)) + [2, 1, 3]})
    q = B._quintiles(sig)
    first = dict(zip(sig["symbol"][:10], q[:10]))
    assert first["J"] == first["I"] == "Q1" and first["A"] == first["B"] == "Q5"
    assert dict(zip("XYZ", q[10:])) == {"Y": "Q1", "X": "Q2", "Z": "Q4"}


def test_mean_stats_resample_whole_dates():
    vals = [0.1, 0.2, 0.3, 0.4, -0.1, 0.0]
    dts = ["a", "a", "b", "b", "c", "c"]
    st = B.mean_stats(vals, dts, reps=0, rng=None)
    assert st["mean"] == pytest.approx(np.mean(vals))
    assert st["se"] == pytest.approx(np.std(vals, ddof=1) / np.sqrt(6))
    b1 = B.mean_stats(vals, dts, reps=500, rng=B._rng(1, "x"))
    b2 = B.mean_stats(vals, dts, reps=500, rng=B._rng(1, "x"))
    assert b1 == b2 and b1["lo"] <= b1["mean"] <= b1["hi"]
    # every resample is a mean of whole dates: the extremes are date means
    assert b1["lo"] >= -0.05 - 1e-12 and b1["hi"] <= 0.35 + 1e-12
    d = B.diff_stats([1.0, 2.0], ["a", "b"], [0.5, 0.5], ["a", "b"], reps=100,
                     rng=B._rng(1, "y"))
    assert d["mean"] == pytest.approx(1.0)
    # Two dates that move together: 50 signals at 1.0, 50 at 0.0. Resampling
    # whole dates gives means of 0, 0.5 or 1 (a wide interval); resampling
    # signals would pretend 100 independent draws (about 0.5 +/- 0.1).
    st = B.mean_stats([1.0] * 50 + [0.0] * 50, ["a"] * 50 + ["b"] * 50, reps=1000,
                      rng=B._rng(1, "z"))
    assert st["mean"] == pytest.approx(0.5)
    assert st["lo"] == 0.0 and st["hi"] == 1.0 and st["se"] > 0.3


def test_random_scores_are_deterministic_and_uniform():
    a = [B.random_score(1, date(2025, 1, 3), f"S{i}") for i in range(2000)]
    assert a == [B.random_score(1, date(2025, 1, 3), f"S{i}") for i in range(2000)]
    assert 0 <= min(a) and max(a) < 100 and abs(np.mean(a) - 50) < 2.5
    assert B.random_score(2, date(2025, 1, 3), "S1") != a[1]


# ═════════════════════════════════════════════════════════════════════════
# 1 · planted outcomes, 5 · edge of data
# ═════════════════════════════════════════════════════════════════════════

def _sessions(store):
    return pd.DatetimeIndex(pd.read_parquet(store / "ohlcv" / "SPY.parquet").index)


def _hand(sym, d, store, rules):
    """The outcomes of (d, sym) computed here from the parquet arrays."""
    df = pd.read_parquet(store / "ohlcv" / f"{sym}.parquet")
    spy = pd.read_parquet(store / "ohlcv" / "SPY.parquet")
    sess = list(pd.DatetimeIndex(spy.index).date)
    c = df["Close"].astype("float32").astype("float64").to_numpy()
    h = df["High"].astype("float32").astype("float64").to_numpy()
    lo = df["Low"].astype("float32").astype("float64").to_numpy()
    sc = spy["Close"].astype("float32").astype("float64").to_numpy()
    idx = list(pd.DatetimeIndex(df.index).date)
    p, i = idx.index(d), sess.index(d)
    out = {"entry_close": c[p]}
    for n in rules.horizons:
        T = sess[i + n] if i + n < len(sess) else None
        if T is None or idx[-1] < T:
            out[f"ret_{n}"] = np.nan
            continue
        q = max(k for k, x in enumerate(idx) if x <= T)
        out[f"ret_{n}"] = c[q] / c[p] - 1
        out[f"bench_{n}"] = sc[i + n] / sc[i] - 1
        out[f"excess_{n}"] = out[f"ret_{n}"] - out[f"bench_{n}"]
        out[f"runup_{n}"] = h[p + 1:q + 1].max() / c[p] - 1
        out[f"drawdown_{n}"] = lo[p + 1:q + 1].min() / c[p] - 1
    T = sess[i + rules.high_within]
    q = max(k for k, x in enumerate(idx) if x <= T)
    base = h[p - rules.base + 1:p + 1].max()
    hit = [k for k in range(p + 1, q + 1) if c[k] > base]
    out["bo_base_high"] = base
    out["bo_high"] = 1.0 if hit else 0.0
    out["bo_high_day"] = float(sess.index(idx[hit[0]]) - i) if hit else np.nan
    T = sess[i + rules.pct_within]
    q = max(k for k, x in enumerate(idx) if x <= T)
    hit = [k for k in range(p + 1, q + 1) if c[k] >= c[p] * (1 + rules.min_pct / 100)]
    out["bo_pct"] = 1.0 if hit else 0.0
    out["bo_pct_day"] = float(sess.index(idx[hit[0]]) - i) if hit else np.nan
    return out


RULES = B.OutcomeRules(horizons=[20, 60])


def test_planted_outcomes_are_reproduced_exactly(store):
    pairs = pd.DataFrame({"date": [D0, D0, D0], "symbol": ["PLNT", "T03", "ENDS"]})
    got = B.compute_outcomes(pairs, sessions=_sessions(store), rules=RULES, seams={})
    plnt = got.iloc[0]
    want = _hand("PLNT", D0, store, RULES)
    for k, v in want.items():
        assert plnt[k] == pytest.approx(v, rel=0, abs=0), k
    # by construction: a new high on the 2nd session, +20% on the 9th, +45%
    assert plnt["entry_close"] == 20.0 and plnt["bo_base_high"] == 20.75
    assert plnt["bo_high"] == 1 and plnt["bo_high_day"] == 2
    assert plnt["bo_pct"] == 1 and plnt["bo_pct_day"] == 9
    assert plnt["ret_20"] == pytest.approx(0.45, rel=1e-12)
    assert plnt["ret_60"] == pytest.approx(27.0 / 20.0, rel=1e-6)
    t03 = got.iloc[1]
    for k, v in _hand("T03", D0, store, RULES).items():
        assert t03[k] == pytest.approx(v, rel=0, abs=0, nan_ok=True), k
    ends = got.iloc[2]                       # bars stop 10 sessions after D0
    assert ends["na_20"] == ends["na_60"] == B.NA_TICKER_ENDS
    assert ends["na_bo_high"] == ends["na_bo_pct"] == B.NA_TICKER_ENDS
    assert np.isnan(ends["ret_20"]) and np.isnan(ends["bo_high"])
    assert ends["entry_close"] > 0


def test_a_split_seam_inside_a_window_makes_it_na(store):
    sess = _sessions(store)
    seam = DAYS[I0 + 30].date()                      # inside 60, outside 20
    pairs = pd.DataFrame({"date": [D0, D0], "symbol": ["T05", "T06"]})
    got = B.compute_outcomes(pairs, sessions=sess, rules=RULES, seams={"T05": seam})
    t05, t06 = got.iloc[0], got.iloc[1]
    assert t05["na_20"] == "" and t05["na_60"] == B.NA_SEAM and np.isnan(t05["ret_60"])
    assert t05["na_bo_high"] == "" and t05["na_bo_pct"] == ""
    assert t06["na_60"] == ""
    undated = B.compute_outcomes(pairs, sessions=sess, rules=RULES, seams={"T05": None})
    assert (undated.iloc[0][["na_20", "na_60", "na_bo_high", "na_bo_pct"]]
            == B.NA_SEAM).all()


def test_no_bar_on_the_date_and_dates_past_the_store_are_na(store):
    sess = _sessions(store)
    last = sess[-1].date()
    late = sess[-15].date()                  # 14 sessions left: no 20 or 60
    pairs = pd.DataFrame({"date": [DAYS[ENDS_LAST + 5].date(), late, last],
                          "symbol": ["ENDS", "T01", "T01"]})
    got = B.compute_outcomes(pairs, sessions=sess, rules=RULES, seams={})
    assert (got.iloc[0][["na_20", "na_60", "na_bo_high", "na_bo_pct"]] == B.NA_NO_BAR).all()
    assert got.iloc[1]["na_20"] == B.NA_PAST_STORE == got.iloc[1]["na_60"]
    assert got.iloc[1]["na_bo_high"] == B.NA_PAST_STORE
    assert got.iloc[2]["na_20"] == B.NA_PAST_STORE
    assert got.iloc[1]["entry_close"] > 0          # the entry is known, the rest N/A


def test_a_halt_inside_the_window_and_a_short_base_are_na(store):
    """GAPP has no bar for 25 sessions after D0 (a halt); YOUNG listed 30
    sessions before D0 (less than the 60-session base)."""
    gap = _walk(5).drop(DAYS[I0 + 1:I0 + 26])
    young = _walk(6).iloc[I0 - 29:]
    frames = {"GAPP": gap, "YOUNG": young}

    def load(sym):
        if sym in frames:
            f = frames[sym].copy()
            for c in ("Open", "High", "Low", "Close"):
                f[c] = f[c].astype("float32")
            return f
        return data_engine.load_ohlcv(sym)
    pairs = pd.DataFrame({"date": [D0, D0], "symbol": ["GAPP", "YOUNG"]})
    got = B.compute_outcomes(pairs, sessions=_sessions(store), rules=RULES, seams={},
                             load=load)
    g, y = got.iloc[0], got.iloc[1]
    assert g["na_20"] == B.NA_NO_WINDOW_BARS and np.isnan(g["ret_20"])
    assert g["na_60"] == "" and np.isfinite(g["ret_60"])   # the bars came back
    assert g["na_bo_high"] == B.NA_NO_WINDOW_BARS == g["na_bo_pct"]
    assert y["na_bo_high"] == B.NA_SHORT_BASE and np.isnan(y["bo_high"])
    assert y["na_20"] == "" and y["na_bo_pct"] == ""


def test_planted_ticker_through_a_full_run(run, store):
    sig = run.signals
    row = sig[(sig["variant"] == "P") & (sig["date"] == D0) & (sig["symbol"] == "PLNT")]
    assert len(row) == 1
    want = _hand("PLNT", D0, store, RULES)
    for k, v in want.items():
        assert row.iloc[0][k] == pytest.approx(v, rel=0, abs=0), k
    assert "ETF1" not in set(sig["symbol"])          # universe filters apply


def test_edge_of_data_dates_are_counted_as_na(store, tmp_path):
    cfg = _cfg([{"name": "G", "spec": _spec({**OFF, **GATES})}],
               dates={"start": DAYS[-45].date().isoformat(), "end": "latest",
                      "cadence": {"sessions": 10}})
    res = B.run_backtest(cfg, out_dir=tmp_path / "o")
    sig = res.signals
    assert len(sig) and (sig["na_60"] == B.NA_PAST_STORE).all()
    late = sig[sig["date"] > DAYS[-21].date()]
    assert len(late) and (late["na_20"] == B.NA_PAST_STORE).all()
    raw = res.summary[(res.summary["signals_set"] == "raw") & (res.summary["group"] == "all")]
    assert int(raw["na_60"].iloc[0]) == len(sig)
    assert int(raw["na_20"].iloc[0]) == int((sig["na_20"] != "").sum())
    assert raw["ret_60_n"].iloc[0] == 0


# ═════════════════════════════════════════════════════════════════════════
# 2 · truncation canary, 3 · future poison
# ═════════════════════════════════════════════════════════════════════════

def _wide():
    """Every point-in-time family that can show, in Display Only, over the
    hard gates: the widest net for a look-ahead leak."""
    d = runspec.describe()
    fams = d["families"] if isinstance(d["families"], list) else list(d["families"].values())
    ind = {f["key"]: {"mode": "display"} for f in fams
           if f["point_in_time"] and "display" in f["modes"]
           and f["key"] not in B.HINDSIGHT_FAMILIES}
    ind.update(GATES)
    return _spec(ind)


def _variant(spec):
    res = runspec.resolve(spec, latest=DAYS[-1].date())
    return B.Variant(name="W", description="", spec=B._canonical(res.settings, res.rows),
                     score_mode="spec", baseline=B.HARD_GATES, scored=False,
                     timeframe="1M", include_etf=False, include_adr=True)


def _scan(v, d):
    universe, syms, _c = runspec.load_store()
    from trade_scanner_fh import periods
    symbols = periods.filtered_symbols(syms, universe, greylist=set(),
                                       include_etf=False, include_adr=True)
    df, _f = B.scan_at(v, d, latest=DAYS[-1].date(), symbols=symbols)
    return _norm(df)


def _truncate(src: Path, dst: Path, d: date) -> None:
    shutil.copytree(src, dst)
    D = pd.Timestamp(d)
    for p in (dst / "ohlcv").glob("*.parquet"):
        df = pd.read_parquet(p)
        df[df.index <= D].to_parquet(p)
    eh = pd.read_parquet(dst / "earnings_history.parquet")
    eh[eh["report_date"] <= D].to_parquet(dst / "earnings_history.parquet", index=False)
    cal = pd.read_parquet(dst / "earnings_dates.parquet")
    for c in ("last_earnings", "next_earnings"):
        cal.loc[cal[c] > D, c] = pd.NaT
    cal.to_parquet(dst / "earnings_dates.parquet", index=False)
    for p in (dst / "estimate_revisions").glob("*.parquet"):
        df = pd.read_parquet(p)
        df[df["estimate_date"] <= D].to_parquet(p, index=False)


def _poison(src: Path, dst: Path, d: date, seed: int) -> None:
    shutil.copytree(src, dst)
    D = pd.Timestamp(d)
    rng = np.random.default_rng(seed)
    for p in (dst / "ohlcv").glob("*.parquet"):
        df = pd.read_parquet(p)
        m = df.index > D
        k = rng.uniform(0.3, 3.0, int(m.sum()))
        for c in ("Open", "High", "Low", "Close"):
            df.loc[m, c] = (df.loc[m, c].astype("float64") * k).astype(df[c].dtype)
        df.loc[m, "Volume"] = df.loc[m, "Volume"] * rng.uniform(0.1, 10, int(m.sum()))
        df.to_parquet(p)
    eh = pd.read_parquet(dst / "earnings_history.parquet")
    junk = eh.groupby("ticker").head(1).copy()
    junk["period_ending"] = D + pd.Timedelta(days=5)
    junk["report_date"] = D + pd.Timedelta(days=12)
    for c in ("reported_eps", "estimated_eps", "reported_rev", "estimated_rev"):
        junk[c] = 1e9 * rng.choice([-1, 1], len(junk))
    pd.concat([eh, junk], ignore_index=True).to_parquet(
        dst / "earnings_history.parquet", index=False)
    for p in (dst / "estimate_revisions").glob("*.parquet"):
        df = pd.read_parquet(p)
        later = df[df["estimate_date"] > D].copy()
        later["mean"] = later["mean"] * 1000
        late = df[df["estimate_date"] <= D].tail(4).copy()
        late["estimate_date"] = D + pd.Timedelta(days=3)
        late["mean"] = -5e6
        out = pd.concat([df[df["estimate_date"] <= D], later, late], ignore_index=True)
        out.drop_duplicates(subset=list(RS.KEY), keep="last").to_parquet(p, index=False)


CANARY_DATES = [DAYS[I0].date(), DAYS[I0 + 40].date(), DAYS[I0 + 90].date()]


@pytest.mark.parametrize("d", CANARY_DATES)
def test_truncation_canary_signals_need_nothing_after_the_date(store, tmp_path, d):
    spec = _wide()
    full = _scan(_variant(spec), d)
    assert len(full) >= 10 and full.shape[1] > 60
    with _Swap(tmp_path / "trunc") as root:
        _truncate(store, root, d)
        cut = _scan(_variant(spec), d)
    pd.testing.assert_frame_equal(full, cut, check_dtype=False)


def test_the_last_report_is_decided_among_the_rows_known_at_end():
    """A real report AFTER End must not hide the proxies that were all there
    was at End (canary: BAESY / ORKT); the next report keeps its hindsight."""
    from trade_scanner_fh.scanner import _resolve_report_dates_as_of as resolve
    hist = pd.DataFrame({"report_date": pd.to_datetime(["2024-12-31", "2025-06-30",
                                                        "2025-11-14"]),
                         "report_date_proxy": [True, True, False]})
    last, nxt = resolve(pd.Timestamp("2026-01-20"), None, pd.Timestamp("2025-07-10"), hist)
    assert last == pd.Timestamp("2025-06-30") and nxt == pd.Timestamp("2025-11-14")
    last, _n = resolve(None, None, pd.Timestamp("2025-12-01"), hist)
    assert last == pd.Timestamp("2025-11-14")          # once real, the real one
    last, _n = resolve(None, None, pd.Timestamp("2024-06-01"), hist)
    assert last is None


def test_a_yoy_needs_its_prior_year_quarter_reported_by_end(store):
    """LATE's 2025-03 YoY divides by its 2024-03 quarter, which the store says
    was reported 2025-12-10 (canary: GLXY). The context holds the value and
    the prior quarter's report date; a scan before that date blanks it."""
    from trade_scanner_fh import scanner as S
    v = _variant(_spec({**OFF, **GATES, "yoy_eps_pct": {"mode": "display"},
                        "yoy_rev_pct": {"mode": "display"}}))
    res = runspec.resolve(B._spec_at(v, date(2025, 7, 10)), latest=DAYS[-1].date())
    ctx = S.build_scan_context([p for _l, p in res.params_list])
    h = ctx.earnings_history_lookup["LATE"]
    q = h[h["period_ending"] == pd.Timestamp("2025-03-31")].iloc[0]
    assert q[S.YOY_BASIS_COL] == pd.Timestamp("2025-12-10")
    assert q["yoy_eps_pct"] == pytest.approx((0.35 - 0.25) / 0.25 * 100)
    assert q["yoy_rev_pct"] == pytest.approx((120 - 90) / 90 * 100)
    before, _f = B.scan_at(v, date(2025, 7, 10), latest=DAYS[-1].date(), symbols=["LATE"])
    assert before.iloc[0]["last_report_date"] == pd.Timestamp("2025-05-13") \
        if "last_report_date" in before.columns else True
    assert np.isnan(before.iloc[0]["yoy_eps_pct"]) and np.isnan(before.iloc[0]["yoy_rev_pct"])
    # T03's prior-year quarters were reported on time: its YoY stays
    ok, _f = B.scan_at(v, date(2025, 7, 10), latest=DAYS[-1].date(), symbols=["T03"])
    assert np.isfinite(ok.iloc[0]["yoy_eps_pct"])


def test_future_poison_changes_outcomes_never_signals(store, tmp_path):
    d = CANARY_DATES[1]
    spec = _wide()
    full = _scan(_variant(spec), d)
    pairs = pd.DataFrame({"date": [d] * len(full), "symbol": full["symbol"]})
    out_full = B.compute_outcomes(pairs, sessions=_sessions(store), rules=RULES, seams={})
    with _Swap(tmp_path / "poison") as root:
        _poison(store, root, d, seed=5)
        bad = _scan(_variant(spec), d)
        out_bad = B.compute_outcomes(pairs, sessions=_sessions(root), rules=RULES, seams={})
    pd.testing.assert_frame_equal(full, bad, check_dtype=False)
    assert (out_full["entry_close"] == out_bad["entry_close"]).all()
    assert not np.allclose(out_full["ret_20"], out_bad["ret_20"], equal_nan=True)


# ═════════════════════════════════════════════════════════════════════════
# 4 · independent recomputation, 6 · scan parity
# ═════════════════════════════════════════════════════════════════════════

def test_ten_random_signals_recomputed_from_the_parquet_files(run, store):
    sig = run.signals[run.signals["variant"] == "A"]
    assert len(sig) >= 10
    pick = sig.sample(10, random_state=4)
    for _i, r in pick.iterrows():
        want = _hand(r["symbol"], r["date"], store, RULES)
        for k, v in want.items():
            if isinstance(v, float) and np.isnan(v):
                assert np.isnan(r[k]), (r["symbol"], r["date"], k)
            else:
                assert r[k] == v, (r["symbol"], r["date"], k)


@pytest.mark.parametrize("variant", ["A", "S"])
def test_signals_equal_a_cli_scan_with_that_end(run, variant):
    spec = {"A": A, "S": S}[variant]["spec"]
    sig = run.signals[run.signals["variant"] == variant]
    for d in run.dates[:3]:
        cli = runspec.run_spec({**spec, "window": {**spec["window"], "end": d.isoformat()}})
        frame = _norm(cli.frames[cli.period_order[0]])
        mine = sig[sig["date"] == d]
        assert sorted(mine["symbol"]) == sorted(frame["symbol"])
        mine = mine.set_index("symbol").loc[frame["symbol"]].reset_index()
        for col in frame.columns:
            _same(frame[col], mine[col], (d, col))


def _same(a: pd.Series, b: pd.Series, where) -> None:
    """Equal values: exact for numbers (NaN == NaN), by instant for dates,
    as text otherwise (None == NaN)."""
    if pd.api.types.is_datetime64_any_dtype(a):
        x, y = pd.to_datetime(a), pd.to_datetime(b)
        assert ((x == y) | (x.isna() & y.isna())).all(), where
    elif pd.api.types.is_numeric_dtype(a) or pd.api.types.is_bool_dtype(a):
        assert np.allclose(a.astype(float), b.astype(float), rtol=0, atol=0,
                           equal_nan=True), where
    else:
        def txt(s):
            return [None if (v is None or (isinstance(v, float) and np.isnan(v)))
                    else str(v) for v in s]
        assert txt(a) == txt(b), where


# ═════════════════════════════════════════════════════════════════════════
# 7 · determinism and resume
# ═════════════════════════════════════════════════════════════════════════

def _outputs(folder: Path):
    return ((folder / "signals.csv").read_bytes(), (folder / "summary.md").read_bytes(),
            {s: pd.read_excel(folder / "summary.xlsx", sheet_name=s).to_csv()
             for s in ("Summary", "Baseline by date", "Variants", "Settings", "Limits")})


SMALL = dict(dates={"start": D0.isoformat(), "end": DAYS[I0 + 50].date().isoformat(),
                    "cadence": {"sessions": 10}})


def test_two_runs_are_identical(store, tmp_path):
    a = B.run_backtest(_cfg([A, P], **SMALL), out_dir=tmp_path / "a")
    b = B.run_backtest(_cfg([A, P], **SMALL), out_dir=tmp_path / "b")
    assert a.run["scans"]["new"] == b.run["scans"]["new"] > 0
    assert _outputs(tmp_path / "a") == _outputs(tmp_path / "b")


def test_a_stopped_run_resumes_to_the_same_result(store, tmp_path):
    whole = B.run_backtest(_cfg([A, P], **SMALL), out_dir=tmp_path / "whole")
    n = whole.run["scans"]["new"]
    calls = {"n": 0}

    def stop_after_3():
        return calls["n"] >= 3

    from trade_scanner_fh import periods
    real = periods.run_periods

    def counting(*a, **k):
        calls["n"] += 1
        return real(*a, **k)

    mp = pytest.MonkeyPatch()
    mp.setattr(periods, "run_periods", counting)
    try:
        with pytest.raises(B.Stopped):
            B.run_backtest(_cfg([A, P], **SMALL), out_dir=tmp_path / "part",
                           should_stop=stop_after_3)
    finally:
        mp.undo()
    cached = list((tmp_path / "part" / "cache").rglob("*.json"))
    assert 0 < len(cached) < n
    assert not (tmp_path / "part" / "signals.csv").exists()
    again = B.run_backtest(_cfg([A, P], **SMALL), out_dir=tmp_path / "part")
    assert again.run["scans"]["new"] == n - len(cached)
    assert _outputs(tmp_path / "part") == _outputs(tmp_path / "whole")


def test_progress_counts_the_new_scans_and_names_the_stages(store, tmp_path):
    """9.5.0: what a background job's progress window shows, and Stop between
    the scans and the statistics."""
    seen = []

    class Progress:
        plan = staticmethod(lambda titles: seen.append(("plan", list(titles))))
        begin = staticmethod(lambda title: seen.append(("begin", title)))

        def __call__(self, done, total, text):
            seen.append((done, total))
    full = B.run_backtest(_cfg([A], **SMALL), out_dir=tmp_path / "p", progress=Progress())
    n = full.run["scans"]["new"]
    assert n > 1
    assert seen == [("plan", ["Scans", "Outcomes and statistics"]), ("begin", "Scans"),
                    *[(i, n) for i in range(n + 1)], ("begin", "Outcomes and statistics")]
    # Everything cached: nothing to count, straight to the statistics.
    seen.clear()
    B.run_backtest(_cfg([A], **SMALL), out_dir=tmp_path / "p", progress=Progress())
    assert [s for s in seen if isinstance(s[0], int)] == []
    (tmp_path / "p" / "signals.csv").unlink()
    with pytest.raises(B.Stopped):                  # asked when only the statistics are left
        B.run_backtest(_cfg([A], **SMALL), out_dir=tmp_path / "p", should_stop=lambda: True)
    assert not (tmp_path / "p" / "signals.csv").exists()


def test_a_crash_mid_run_resumes_to_the_same_result(store, tmp_path):
    whole = B.run_backtest(_cfg([A], **SMALL), out_dir=tmp_path / "whole")
    from trade_scanner_fh import periods
    real, calls = periods.run_periods, {"n": 0}

    def flaky(*a, **k):
        calls["n"] += 1
        if calls["n"] == 4:
            raise MemoryError("killed")
        return real(*a, **k)

    mp = pytest.MonkeyPatch()
    mp.setattr(periods, "run_periods", flaky)
    try:
        with pytest.raises(MemoryError):
            B.run_backtest(_cfg([A], **SMALL), out_dir=tmp_path / "part")
    finally:
        mp.undo()
    # a torn cache entry (parquet without its marker) and an unreadable one
    # are both rescanned
    first, second = sorted((tmp_path / "part" / "cache").rglob("*.parquet"))[:2]
    first.with_suffix(".json").unlink()
    second.write_bytes(b"not a parquet file")
    again = B.run_backtest(_cfg([A], **SMALL), out_dir=tmp_path / "part")
    assert _outputs(tmp_path / "part") == _outputs(tmp_path / "whole")
    assert whole.run["scans"]["new"] > 0
    assert again.run["scans"]["new"] == whole.run["scans"]["new"] - 3 + 2


def test_each_scan_builds_its_context_once_per_run(store, tmp_path, monkeypatch):
    from trade_scanner_fh import scanner
    real, calls = scanner.build_scan_context, {"n": 0}

    def counting(*a, **k):
        calls["n"] += 1
        return real(*a, **k)
    monkeypatch.setattr(scanner, "build_scan_context", counting)
    from trade_scanner_fh import periods
    monkeypatch.setattr(periods, "build_scan_context", counting)
    res = B.run_backtest(_cfg([A], **SMALL), out_dir=tmp_path / "o")
    assert len(res.dates) > 2
    assert calls["n"] == res.run["scans"]["distinct"] == 2       # A and its gates


def test_the_cache_key_follows_the_store_and_the_spec(store, tmp_path):
    cfg = _cfg([A], dates={"start": D0.isoformat(),
                           "end": DAYS[I0 + 10].date().isoformat()})
    first = B.run_backtest(cfg, out_dir=tmp_path / "o")
    assert first.run["scans"]["new"] == 2 * len(first.dates)
    assert B.run_backtest(cfg, out_dir=tmp_path / "o").run["scans"]["new"] == 0
    other = _cfg([{**A, "spec": _spec({**A_IND, "atr_ratio": {"mode": "filter",
                                                             "max_ratio": 1.1}})}],
                 dates=cfg["dates"])
    assert B.run_backtest(other, out_dir=tmp_path / "o").run["scans"]["new"] == len(first.dates)
    p = store / "ohlcv" / "T09.parquet"
    before = B.store_key()
    try:
        p.write_bytes(p.read_bytes())                    # same bytes, new mtime
        assert B.store_key() != before
        assert B.run_backtest(cfg, out_dir=tmp_path / "o").run["scans"]["new"] == \
            2 * len(first.dates)
    finally:
        data_engine.clear_ohlcv_cache()


# ═════════════════════════════════════════════════════════════════════════
# 8 · placebo; baselines and lift
# ═════════════════════════════════════════════════════════════════════════

def _row(summary, variant, group="all", subset="raw"):
    s = summary
    return s[(s["variant"] == variant) & (s["group"] == group)
             & (s["signals_set"] == subset)].iloc[0]


def test_a_random_score_shows_no_quintile_spread(run):
    spread = _row(run.summary, "P", B.SPREAD)
    for m in ("ret_20", "ret_60", "excess_20", "bo_high", "bo_pct"):
        assert spread[f"{m}_lo"] <= 0 <= spread[f"{m}_hi"], m
    q = [_row(run.summary, "P", g)["signals"] for g in B.QUINTILES]
    assert max(q) - min(q) <= len(run.dates)            # equal fifths per date
    sig = run.signals[run.signals["variant"] == "P"]
    for _d, g in sig.groupby("date"):                   # rank 1 = the highest score
        top = g.loc[g[scoring.SCORE_COL].idxmax()]
        assert top[scoring.RANK_COL] == 1 and top["quintile"] == "Q1"
        assert g.loc[g[scoring.SCORE_COL].idxmin(), "quintile"] == "Q5"


def test_no_filters_matches_the_equal_weight_universe_average(store, tmp_path):
    res = B.run_backtest(_cfg([{"name": "N", "spec": _spec(N_IND)}], **SMALL),
                         out_dir=tmp_path / "n")
    sig = res.signals
    universe = [s for s in SYMS if s != "ETF1"]
    trading = {d: [s for s in universe if s != "ENDS" or d <= DAYS[ENDS_LAST].date()]
               for d in res.dates}
    for d in res.dates:             # every ticker with a bar that day is a signal
        assert set(trading[d]) <= set(sig[sig["date"] == d]["symbol"])
        assert set(sig[sig["date"] == d]["symbol"]) <= set(universe)
    # the equal-weight average of every universe ticker trading on each date
    # (one whose bars stopped earlier has no outcome either way)
    vals = [_hand(s, d, store, RULES)["ret_20"] for d in res.dates for s in trading[d]]
    want = np.nanmean(vals)
    assert _row(res.summary, "N")["ret_20_n"] == int(np.isfinite(vals).sum())
    assert _row(res.summary, "N")["ret_20_mean"] == pytest.approx(want, rel=1e-12)


def test_lift_is_the_signal_less_its_dates_baseline_mean(run):
    sig = run.signals[run.signals["variant"] == "A"]
    base = run.signals[run.signals["variant"] == "P"]          # P = the same gates
    for d in run.dates[:4]:
        m = base[base["date"] == d]["ret_20"].mean()
        a = sig[sig["date"] == d]
        assert np.allclose(a["base_ret_20"], m, rtol=1e-12)
        assert np.allclose(a["lift_ret_20"], a["ret_20"] - m, rtol=1e-12, equal_nan=True)
    v = {x.name: x for x in run.variants}
    assert run.baselines["A"].key == v["P"].key                # one shared scan
    assert run.run["scans"]["distinct"] == 3


def test_a_named_baseline_variant(store, tmp_path):
    res = B.run_backtest(_cfg([{**A, "baseline": "S"}, S], **SMALL), out_dir=tmp_path / "o")
    sig = res.signals
    a, s = sig[sig["variant"] == "A"], sig[sig["variant"] == "S"]
    d = res.dates[1]
    assert np.allclose(a[a["date"] == d]["base_ret_20"],
                       s[s["date"] == d]["ret_20"].mean(), rtol=1e-12)
    assert res.baselines["A"].name == "S"


def test_scored_variant_quintiles_follow_the_rank(run):
    s = run.signals[run.signals["variant"] == "S"]
    assert s["quintile"].notna().all()
    for _d, g in s.groupby("date"):
        top = g.sort_values(scoring.RANK_COL).iloc[0]
        assert top["quintile"] == "Q1"
    assert set(_row(run.summary, "S", "Q1").index) >= {"ret_20_mean", "lift_ret_20_mean"}


def test_dedup_rows_report_the_counted_signals(run):
    sig = run.signals[run.signals["variant"] == "P"]
    raw, ded = _row(run.summary, "P"), _row(run.summary, "P", subset="dedup")
    assert raw["signals"] == len(sig)
    assert ded["signals"] == int(sig["counted"].sum()) < len(sig)


# ═════════════════════════════════════════════════════════════════════════
# outputs, read-only, the CLI, no Qt, build wiring
# ═════════════════════════════════════════════════════════════════════════

def test_the_outputs_and_the_limits_header(run):
    files = run.files
    for k in ("signals", "summary", "markdown", "run"):
        assert Path(files[k]).is_file(), k
    md = Path(files["markdown"]).read_text(encoding="utf-8")
    for frag in ("survivorship", "July 2023", "five years", "Split-seam quarantine",
                 "final consensus", "a split up to a year after the date", "back-adjusted"):
        assert frag in md, frag
    assert "NOT POINT-IN-TIME" not in md
    sheets = pd.read_excel(files["summary"], sheet_name=None)
    assert set(sheets) == {"Scorecard", "Summary", "Baseline by date", "Limits", "Variants",
                           "Settings"}                 # + Scorecard (v9 Phase 11)
    csv = pd.read_csv(files["signals"])
    assert list(csv.columns[:3]) == ["variant", "date", "symbol"]
    assert {"ret_20", "excess_60", "bo_high", "bo_pct", "lift_ret_20"} <= set(csv.columns)
    meta = json.loads(Path(files["run"]).read_text(encoding="utf-8"))
    assert meta["peak_memory_mb"] and meta["scans"]["distinct"] == 3


def test_non_point_in_time_is_flagged_on_every_table(store, tmp_path):
    v = {"name": "F", "spec": _spec({**OFF, **GATES, "fv_pe": {"mode": "display"}})}
    res = B.run_backtest(_cfg([v], **SMALL, allow_non_pit=True), out_dir=tmp_path / "o")
    md = Path(res.files["markdown"]).read_text(encoding="utf-8")
    assert md.count("NOT POINT-IN-TIME") >= 2
    for name, df in pd.read_excel(res.files["summary"], sheet_name=None).items():
        if name in ("Summary", "Baseline by date", "Variants"):
            assert (df["non_point_in_time"] == "fv_pe").all(), name


def test_a_backtest_never_writes_the_store(store, tmp_path):
    before = _store_hash(store)
    B.run_backtest(_cfg([A, P], **SMALL), out_dir=tmp_path / "o")
    assert _store_hash(store) == before


def test_the_cli_backtest_command(store, tmp_path, capsys):
    from trade_scanner_fh.cli import main
    cfg = tmp_path / "bt.json"
    cfg.write_text(json.dumps(_cfg([A], **SMALL, output="out")), encoding="utf-8")
    assert main(["backtest", "--config", str(cfg), "--quiet"]) == 0
    got = json.loads(capsys.readouterr().out)
    assert got["ok"] and got["signals"]["A"] > 0
    assert (tmp_path / "out" / "summary.md").is_file()          # beside the config
    cfg.write_text(json.dumps({"backtest_version": 1}), encoding="utf-8")
    assert main(["backtest", "--config", str(cfg), "--quiet"]) == runspec.EXIT_INVALID
    got = json.loads(capsys.readouterr().out)
    assert not got["ok"] and any("variants" in e for e in got["errors"])


def test_the_backtest_imports_no_qt():
    code = ("import sys; from trade_scanner_fh import backtest; "
            "backtest.validate_config({'backtest_version': 1}); "
            "print(any(m.startswith('PyQt6') for m in sys.modules))")
    root = Path(__file__).resolve().parents[2]
    out = subprocess.run([sys.executable, "-c", code], cwd=root, capture_output=True,
                         text=True, timeout=120)
    assert out.stdout.strip() == "False", out.stderr


def test_the_build_ships_the_backtest_in_the_cli():
    spec = (Path(__file__).resolve().parents[2] / "Trade_Scanner_FH.spec").read_text(
        encoding="utf-8")
    gui = spec[spec.index("a = Analysis("):spec.index("pyz = PYZ(a.pure)")]
    cli = spec[spec.index("b = Analysis("):spec.index("pyz_cli = PYZ(b.pure)")]
    assert "'trade_scanner_fh.backtest'" in gui
    assert "'trade_scanner_fh.backtest'" in cli          # the CLI exe runs it
