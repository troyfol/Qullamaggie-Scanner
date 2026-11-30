"""v9.0.0 Phase 7: the composite score.

Both methods against hand computation; ties; missing values; zero variance;
weights; direction; winsorization at the threshold; min factors; Keep top N
(ties at the cut, unscored rows); inactive factors; the scan integration
(survivors only, a funnel stage, per period, Omit earlier-period hits);
Lookup (N/A + the report note); the config's JSON round trip and lenient
reading; the dialog round trip; the preset round trip and a v7 preset loading
with scoring off; re-scoring on screen; Score / Rank placement; tooltips;
Excel export and Color Rules reading the Score column.
"""
from __future__ import annotations

import json
import math
import sys
from datetime import date
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

TESTS = Path(__file__).resolve().parent
sys.path.insert(0, str(TESTS.parent.parent))

from trade_scanner_fh import data_engine  # noqa: E402
from trade_scanner_fh import scanner as S  # noqa: E402
from trade_scanner_fh import scoring as SC  # noqa: E402
from trade_scanner_fh.filters import registry as R  # noqa: E402

NAN = np.nan


def _cfg(*factors, **kw):
    fs = []
    for f in factors:
        if isinstance(f, SC.Factor):
            fs.append(f)
        else:
            fs.append(SC.Factor(*f))
    return SC.ScoreConfig(enabled=True, factors=fs, **kw)


def _score(df, cfg):
    out, info = SC.score_frame(df, cfg)
    return out, info


# ═════════════════════════════════════════════════════════════════════════
# rank_avg
# ═════════════════════════════════════════════════════════════════════════

def test_rank_avg_matches_hand_computation_with_ties_missing_weights_direction():
    df = pd.DataFrame({"symbol": list("ABCDE"),
                       "a": [1, 2, 2, 4, NAN],          # ties at 2, E missing
                       "b": [10, NAN, 30, 20, 40]})     # lower is better
    out, info = _score(df, _cfg(("a", "higher"), ("b", "lower", 2.0)))
    # a: ranks 1, 2.5, 2.5, 4 over n = 4 -> (r-1)/3*100 = 0, 50, 50, 100
    # b: ranks 1, 3, 2, 4 -> 0, 66.67, 33.33, 100 -> flipped 100, 33.33, 66.67, 0
    a = [0.0, 50.0, 50.0, 100.0, 50.0]              # E missing -> 50
    b = [100.0, 50.0, 100 / 3, 200 / 3, 0.0]        # B missing -> 50
    want = [(x + 2 * y) / 3 for x, y in zip(a, b)]
    assert out["score"].tolist() == pytest.approx(want)
    assert out[SC.pts_col("a")].tolist()[:4] == pytest.approx(a[:4])
    assert math.isnan(out[SC.pts_col("a")].iloc[4])        # missing stays NaN
    assert out["score_rank"].tolist() == [2, 3, 4, 1, 5]
    assert out[SC.COUNT_COL].tolist() == [2, 1, 2, 2, 1]
    assert info.scored == 5 and info.min_factors == 1
    assert [f.column for f in info.active] == ["a", "b"] and not info.inactive


def test_rank_avg_runs_exactly_0_to_100_and_a_single_value_is_50():
    df = pd.DataFrame({"x": [5.0, 1.0, 3.0]})
    out, _ = _score(df, _cfg(("x", "higher")))
    assert out["score"].tolist() == pytest.approx([100.0, 0.0, 50.0])
    one = pd.DataFrame({"x": [NAN, 7.0, NAN]})
    out, _ = _score(one, _cfg(("x", "higher")))
    assert out["score"].iloc[1] == 50.0          # the lone value: the middle
    assert out["score"].iloc[[0, 2]].isna().all()  # no value: below min factors
    # Lower is better flips it.
    out, _ = _score(df, _cfg(("x", "lower")))
    assert out["score"].tolist() == pytest.approx([0.0, 100.0, 50.0])


def test_rank_avg_zero_variance_scores_everyone_50():
    df = pd.DataFrame({"x": [3.0, 3.0, 3.0, NAN], "y": [1.0, 2.0, 3.0, 4.0]})
    out, _ = _score(df, _cfg(("x", "higher"), ("y", "higher")))
    assert out[SC.pts_col("x")].tolist()[:3] == pytest.approx([50.0] * 3)
    y = [0.0, 100 / 3, 200 / 3, 100.0]
    assert out["score"].tolist() == pytest.approx([(50 + v) / 2 for v in y])


def test_text_dates_and_infinities_are_missing():
    df = pd.DataFrame({"x": ["n/a", 2.0, np.inf, 4.0],
                       "d": pd.to_datetime(["2026-01-01"] * 4)})
    out, info = _score(df, _cfg(("x", "higher"), ("d", "higher")))
    assert out[SC.COUNT_COL].tolist() == [0, 1, 0, 1]
    assert out[SC.pts_col("x")].tolist()[1] == 0.0
    assert out[SC.pts_col("x")].tolist()[3] == 100.0
    assert out[SC.pts_col("d")].isna().all()


# ═════════════════════════════════════════════════════════════════════════
# z_sum
# ═════════════════════════════════════════════════════════════════════════

def test_z_sum_matches_hand_computation_population_sd():
    vals = [1.0, 2.0, 3.0, 4.0, 10.0]
    df = pd.DataFrame({"x": vals})
    out, _ = _score(df, _cfg(("x", "higher"), method=SC.Z_SUM, winsor=5.0))
    mu = sum(vals) / 5                                      # 4
    sd = math.sqrt(sum((v - mu) ** 2 for v in vals) / 5)    # sqrt(10), ddof 0
    assert out["score"].tolist() == pytest.approx([(v - mu) / sd for v in vals])


def test_z_sum_winsorizes_at_the_threshold_and_not_before():
    df = pd.DataFrame({"x": [0.0, 0.0, 0.0, 0.0, 5.0]})    # mean 1, sd 2 -> z(5) = 2.0
    at, _ = _score(df, _cfg(("x", "higher"), method=SC.Z_SUM, winsor=2.0))
    assert at["score"].iloc[4] == pytest.approx(2.0)        # exactly at: kept
    assert at["score"].iloc[0] == pytest.approx(-0.5)
    below, _ = _score(df, _cfg(("x", "higher"), method=SC.Z_SUM, winsor=1.5))
    assert below["score"].iloc[4] == pytest.approx(1.5)     # beyond: capped
    assert below["score"].iloc[0] == pytest.approx(-0.5)    # inside: untouched
    flipped, _ = _score(df, _cfg(("x", "lower"), method=SC.Z_SUM, winsor=1.5))
    assert flipped["score"].iloc[4] == pytest.approx(-1.5)
    assert flipped["score"].iloc[0] == pytest.approx(0.5)


def test_z_sum_missing_is_0_and_zero_variance_contributes_0():
    df = pd.DataFrame({"x": [1.0, NAN, 3.0], "flat": [7.0, 7.0, NAN]})
    out, _ = _score(df, _cfg(("x", "higher"), ("flat", "higher", 3.0),
                             method=SC.Z_SUM))
    # x: mean 2, sd 1 -> z -1, (missing 0), +1; flat: 0 for every row.
    assert out["score"].tolist() == pytest.approx([-1 / 4, 0.0, 1 / 4])
    assert out[SC.pts_col("flat")].tolist()[:2] == [0.0, 0.0]


def test_weights_are_a_weighted_mean():
    df = pd.DataFrame({"x": [1.0, 2.0], "y": [2.0, 1.0]})
    out, _ = _score(df, _cfg(("x", "higher", 3.0), ("y", "higher", 1.0)))
    assert out["score"].tolist() == pytest.approx([25.0, 75.0])


# ═════════════════════════════════════════════════════════════════════════
# min factors, ranks, keep top N, inactive factors
# ═════════════════════════════════════════════════════════════════════════

def test_min_factors_auto_is_half_the_active_rounded_up():
    df = pd.DataFrame({"a": [1.0, 2.0, NAN], "b": [1.0, NAN, NAN],
                       "c": [1.0, 2.0, 3.0]})
    out, info = _score(df, _cfg(("a", "higher"), ("b", "higher"), ("c", "higher")))
    assert info.min_factors == 2                             # ceil(3 / 2)
    assert out[SC.COUNT_COL].tolist() == [3, 2, 1]
    assert math.isnan(out["score"].iloc[2]) and math.isnan(out["score_rank"].iloc[2])
    assert out["score"].iloc[:2].notna().all() and info.scored == 2


def test_min_factors_explicit_and_more_than_active_scores_nobody():
    df = pd.DataFrame({"a": [1.0, 2.0], "b": [1.0, NAN]})
    out, info = _score(df, _cfg(("a", "higher"), ("b", "higher"), min_factors=1))
    assert info.scored == 2
    out, info = _score(df, _cfg(("a", "higher"), ("b", "higher"), min_factors=3))
    assert info.scored == 0 and out["score"].isna().all()


def test_ranks_share_the_better_number_on_ties():
    df = pd.DataFrame({"x": [3.0, 1.0, 3.0, 2.0, NAN]})
    out, _ = _score(df, _cfg(("x", "higher"), min_factors=1))
    assert out["score_rank"].tolist()[:4] == [1, 4, 1, 3]
    assert math.isnan(out["score_rank"].iloc[4])           # no value, no rank


def test_keep_top_keeps_exactly_n_breaking_ties_by_gain_then_ticker():
    df = pd.DataFrame({"symbol": list("ABCDE"), "x": [5.0, 4.0, 4.0, 1.0, NAN],
                       "pct_gain": [1.0, 2.0, 3.0, 4.0, 5.0]})
    out, _ = _score(df, _cfg(("x", "higher"), min_factors=1))
    assert out["score_rank"].tolist()[:4] == [1, 2, 2, 4]
    # B and C tie at rank 2: C has the higher % Gain. Rows keep their order.
    assert SC.keep_top(out, 2)["symbol"].tolist() == ["A", "C"]
    assert SC.cut_ties(out, SC.keep_top(out, 2)) == (2, 2, 1)
    assert SC.keep_top(out, 1)["symbol"].tolist() == ["A"]
    assert SC.cut_ties(out, SC.keep_top(out, 1)) is None
    assert SC.keep_top(out, 3)["symbol"].tolist() == ["A", "B", "C"]
    assert SC.cut_ties(out, SC.keep_top(out, 3)) is None
    # Never an unscored row, even when N asks for more.
    assert SC.keep_top(out, 10)["symbol"].tolist() == ["A", "B", "C", "D"]
    assert SC.keep_top(out, 0) is out                      # 0 = off
    # Equal % Gain too: the ticker decides (B before C).
    out["pct_gain"] = 1.0
    assert SC.keep_top(out, 2)["symbol"].tolist() == ["A", "B"]
    assert SC.sort_results(out)["symbol"].tolist() == ["A", "B", "C", "D", "E"]
    # ... whatever order the rows arrive in.
    rev = pd.DataFrame({"symbol": ["ZZ", "YY", "XX"], "x": [1.0] * 3,
                        "pct_gain": [0.0] * 3})
    rev, _ = _score(rev, _cfg(("x", "higher")))
    assert SC.keep_top(rev, 1)["symbol"].tolist() == ["XX"]
    assert SC.sort_results(rev)["symbol"].tolist() == ["XX", "YY", "ZZ"]


def test_an_untraded_row_is_left_out_of_the_scoring():
    df = pd.DataFrame({"symbol": list("ABCD"), "x": [1.0, 2.0, 0.0, 3.0],
                       SC.VOLUME_COL: [1e5, 2e5, 0.0, 3e5]})
    out, info = _score(df, _cfg(("x", "higher")))
    assert info.untraded == 1 and info.scored == 3
    assert "1 not scored (no trades in the window)" in info.log_line()
    c = out.set_index("symbol").loc["C"]
    assert math.isnan(c["score"]) and math.isnan(c["score_rank"])
    assert c[SC.COUNT_COL] == 0 and math.isnan(c[SC.pts_col("x")])
    # The others rank as if C were not there at all (C's 0.0 is the lowest).
    alone, _ = _score(df[df["symbol"] != "C"], _cfg(("x", "higher")))
    assert out.set_index("symbol").loc[["A", "B", "D"], "score"].tolist() == \
        alone["score"].tolist() == pytest.approx([0.0, 50.0, 100.0])
    # z-scores too: the population is the traded rows.
    z, _ = _score(df, _cfg(("x", "higher"), method=SC.Z_SUM))
    za, _ = _score(df[df["symbol"] != "C"], _cfg(("x", "higher"), method=SC.Z_SUM))
    assert z["score"].dropna().tolist() == pytest.approx(za["score"].tolist())
    # Never kept; a missing / unknown volume is treated as traded.
    assert "C" not in SC.keep_top(out, 4)["symbol"].tolist()
    df[SC.VOLUME_COL] = [1e5, NAN, 0.0, 3e5]
    out, info = _score(df, _cfg(("x", "higher")))
    assert info.untraded == 1 and out["score"].notna().sum() == 3
    from trade_scanner_fh.gui import widgets as W
    tip = W.cell_tooltip("score", out.set_index("symbol").loc["C"].to_dict())
    assert tip.startswith("No score: the ticker did not trade in the scan window")


def test_inactive_factors_are_not_errors_and_do_not_count():
    df = pd.DataFrame({"x": [1.0, 2.0]})
    out, info = _score(df, _cfg(("x", "higher"), ("absent", "higher")))
    assert [f.column for f in info.inactive] == ["absent"]
    assert info.min_factors == 1                           # half of ONE active
    assert out["score"].tolist() == pytest.approx([0.0, 100.0])
    assert "absent" in info.log_line()
    # Auto min factors counts the ACTIVE ones: 1 of 3 here, so 1 value is
    # enough (half of all three would demand 2 and score nobody).
    out, info = _score(df, _cfg(("x", "higher"), ("gone1", "higher"),
                                ("gone2", "higher")))
    assert info.min_factors == 1 and info.scored == 2
    # A switched-off factor is ignored entirely.
    cfg = _cfg(("x", "higher"), SC.Factor("y", "higher", 1.0, False))
    out, info = _score(pd.DataFrame({"x": [1.0, 2.0], "y": [9.0, 1.0]}), cfg)
    assert out["score"].tolist() == pytest.approx([0.0, 100.0]) and not info.inactive


def test_no_active_factor_scores_nobody():
    out, info = _score(pd.DataFrame({"x": [1.0]}), _cfg(("absent", "higher")))
    assert info.scored == 0 and out["score"].isna().all()


def test_scoring_is_pure_and_rescoring_replaces_old_columns():
    df = pd.DataFrame({"x": [1.0, 2.0], "y": [2.0, 1.0]})
    before = df.copy()
    first, _ = _score(df, _cfg(("x", "higher"), ("y", "higher")))
    pd.testing.assert_frame_equal(df, before)
    again, _ = _score(first, _cfg(("x", "higher")))
    assert SC.pts_col("y") not in again.columns
    assert again["score"].tolist() == pytest.approx([0.0, 100.0])
    assert list(SC.drop_score_columns(again).columns) == ["x", "y"]


def test_sort_results_is_the_v820_order_unscored_and_rank_order_scored():
    df = pd.DataFrame({"symbol": list("ABCD"), "pct_gain": [1.0, 4.0, 3.0, 2.0]})
    plain = SC.sort_results(df)
    old = df.sort_values("pct_gain", ascending=False).reset_index(drop=True)
    pd.testing.assert_frame_equal(plain, old)
    df["score_rank"] = [1.0, 2.0, 2.0, NAN]
    assert SC.sort_results(df)["symbol"].tolist() == ["A", "B", "C", "D"]
    df["score_rank"] = [2.0, 2.0, 1.0, NAN]
    # Tied ranks stay in % Gain order (B 4% before A 1%); unscored last.
    assert SC.sort_results(df)["symbol"].tolist() == ["C", "B", "A", "D"]


# ═════════════════════════════════════════════════════════════════════════
# the config
# ═════════════════════════════════════════════════════════════════════════

def test_config_json_round_trip_and_defaults():
    cfg = SC.ScoreConfig(enabled=True, method=SC.Z_SUM, winsor=2.5, min_factors=3,
                         keep_top_n=30, factors=[SC.Factor("hv_pct", "lower", 2.0),
                                                 SC.Factor("rvol", "higher", 1.0, False)])
    data = json.loads(json.dumps(cfg.to_json()))
    assert SC.ScoreConfig.from_json(data) == cfg
    assert list(data) == ["enabled", "method", "winsor", "min_factors",
                          "keep_top_n", "factors"]
    off = SC.ScoreConfig()
    assert (off.enabled, off.method, off.winsor, off.min_factors, off.keep_top_n,
            off.factors) == (False, "rank_avg", 3.0, None, 0, [])
    assert SC.ScoreConfig.from_json(None) == off            # invariant 80
    assert SC.ScoreConfig.from_json("garbage") == off


def test_config_reading_is_lenient():
    cfg = SC.ScoreConfig.from_json({
        "enabled": 1, "method": "bogus", "winsor": 99, "min_factors": "x",
        "keep_top_n": -5,
        "factors": [{"column": "hv_pct"},                     # registry direction
                    {"column": "hv_pct", "direction": "higher"},   # duplicate
                    {"column": "custom", "direction": "sideways", "weight": 0},
                    {"weight": 2}, "nonsense", {"column": "  "}],
    })
    assert cfg.enabled and cfg.method == SC.RANK_AVG
    assert cfg.winsor == SC.WINSOR_MAX and cfg.min_factors is None
    assert cfg.keep_top_n == 0
    assert [(f.column, f.direction, f.weight) for f in cfg.factors] == [
        ("hv_pct", "lower", 1.0), ("custom", "higher", SC.WEIGHT_MIN)]
    assert SC.ScoreConfig.from_json({"winsor": float("nan")}).winsor == 3.0


def test_default_directions_come_from_the_registry():
    assert SC.default_direction("hv_pct") == "lower"
    assert SC.default_direction("pct_gain") == "higher"
    assert SC.default_direction("fwd_pe_ratio") == "lower"
    assert SC.default_direction("fcf_ni_proxy") == "higher"
    assert SC.default_direction("pe") is None                 # finviz: no default
    assert SC.default_direction("eps_ttm_growth") is None     # not the checked column
    assert SC.default_direction("reported_eps") == "higher"   # a family's only column
    assert SC.default_direction("days_since_er") is None      # not scorable
    for spec in R.ALL_SPECS:
        for chk in spec.checks:
            col = chk.col(S.ScanParams())
            if spec.score in ("higher", "lower"):
                assert SC.default_direction(col) == spec.score, spec.key


def test_scanparams_carry_the_config_and_default_to_off():
    p = S.ScanParams()
    assert p.score_config == {} and not SC.config_of(p).enabled
    assert S.ScanParams().score_config is not p.score_config
    v820 = json.loads((TESTS / "fixtures" / "scanparams_v820.json").read_text())
    assert "score_config" not in {f[0] for f in v820}
    assert R.scanparams_fields()[-1][0] == "score_config"     # appended last


def test_summary_caption():
    assert SC.ScoreConfig().summary() == "off"
    cfg = _cfg(("a", "higher"), ("b", "lower"), keep_top_n=30)
    assert cfg.summary() == "Rank avg · 2 factors · top 30"
    assert _cfg(("a", "higher"), method=SC.Z_SUM).summary() == "Z avg · 1 factor"


# ═════════════════════════════════════════════════════════════════════════
# in the scan
# ═════════════════════════════════════════════════════════════════════════

UNIVERSE = ["AAA", "BBB", "CCC", "DDD", "EEE", "FFF"]


def _bars(level=40.0, start="2025-06-02", end="2026-11-06", seed=7):
    days = pd.bdate_range(start, end)
    rng = np.random.default_rng(seed)
    c = np.maximum(level + np.cumsum(rng.normal(0, 0.6, len(days))), 1.0)
    df = pd.DataFrame({"Open": c, "High": c + 0.5, "Low": c - 0.5,
                       "Close": c.astype("float32"), "Volume": 1e6 + seed * 1e4,
                       "Stock Splits": 0.0}, index=days)
    df.index.name = "Date"
    return df


@pytest.fixture
def scan_store(fake_scan_cache):
    data_engine.clear_ohlcv_cache()
    for i, sym in enumerate(UNIVERSE):
        _bars(seed=i + 1).to_parquet(fake_scan_cache / "ohlcv" / f"{sym}.parquet")
    yield fake_scan_cache
    data_engine.clear_ohlcv_cache()


def _params(score=None, **kw):
    p = S.ScanParams(start_date=date(2026, 8, 6), end_date=date(2026, 11, 6))
    for f in S.ScanParams.__dataclass_fields__:
        if f.endswith("_enabled"):
            setattr(p, f, False)
    p.atr_ratio_display_only = True               # a family factor column
    p.score_config = score.to_json() if score is not None else {}
    for k, v in kw.items():
        setattr(p, k, v)
    return p


SCORE = _cfg(("pct_gain", "higher"), ("atr_ratio", "lower"))


def test_scoring_off_leaves_the_scan_untouched(scan_store):
    plain = S.run_scan(UNIVERSE, _params())
    assert not plain.errors, plain.errors
    assert not {"score", "score_rank"} & set(plain.results_df.columns)
    disabled = S.run_scan(UNIVERSE, _params(SC.ScoreConfig(
        enabled=False, factors=SCORE.factors, keep_top_n=2)))
    pd.testing.assert_frame_equal(plain.results_df, disabled.results_df)
    assert [f.name for f in plain.funnel] == [f.name for f in disabled.funnel]


def test_the_scan_scores_its_survivors_and_adds_only_score_columns(scan_store):
    plain = S.run_scan(UNIVERSE, _params()).results_df
    scored = S.run_scan(UNIVERSE, _params(SCORE)).results_df
    assert len(scored) == len(plain) == 6
    pd.testing.assert_frame_equal(SC.drop_score_columns(scored), plain)
    want, _ = SC.score_frame(plain, SCORE)
    assert scored["score"].tolist() == pytest.approx(want["score"].tolist())
    assert scored["score_rank"].tolist() == want["score_rank"].tolist()


def test_keep_top_n_is_a_funnel_stage_after_every_filter(scan_store):
    cfg = _cfg(("pct_gain", "higher"), ("atr_ratio", "lower"), keep_top_n=3)
    res = S.run_scan(UNIVERSE, _params(cfg))
    names = [f.name for f in res.funnel]
    assert names[-2:] == ["Score: keep top 3", "Final"]
    stage = res.funnel[-2]
    assert (stage.total_before, stage.passed) == (6, 3)
    assert sorted(res.results_df["score_rank"]) == [1, 2, 3]
    # The pool keeps every scored survivor for the on-screen re-score.
    assert len(res.score_pool) == 6 and res.score_pool["score"].notna().all()


def test_keep_top_n_runs_after_a_filter_and_ranks_only_its_survivors(scan_store):
    base = S.run_scan(UNIVERSE, _params()).results_df
    floor = float(base["pct_gain"].median())
    cfg = _cfg(("pct_gain", "higher"), keep_top_n=1)
    res = S.run_scan(UNIVERSE, _params(cfg, pct_gain_enabled=True,
                                       pct_gain_min=floor))
    survivors = base[base["pct_gain"] >= floor]
    assert res.funnel[-2].total_before == len(survivors)
    assert res.results_df["symbol"].tolist() == [
        survivors.sort_values("pct_gain").iloc[-1]["symbol"]]
    # 0 .. 100 over the SURVIVORS: the worst survivor scores 0.
    assert res.score_pool["score"].min() == pytest.approx(0.0)


def test_every_scan_row_carries_its_window_volume_and_untraded_rows_are_unscored(
        scan_store):
    flat = _bars(seed=99)
    win = flat.loc["2026-08-06":"2026-11-06"].index
    flat.loc[win, ["Open", "High", "Low"]] = 12.5
    flat.loc[win, "Close"] = np.float32(12.5)
    flat.loc[win, "Volume"] = 0.0                       # no trades in the window
    flat.to_parquet(scan_store / "ohlcv" / "ZZZ.parquet")
    data_engine.clear_ohlcv_cache()
    syms = UNIVERSE + ["ZZZ"]
    plain = S.run_scan(syms, _params()).results_df.set_index("symbol")
    assert plain.loc["ZZZ", SC.VOLUME_COL] == 0.0
    for sym in UNIVERSE:
        bars = _bars(seed=UNIVERSE.index(sym) + 1).loc["2026-08-06":"2026-11-06"]
        assert plain.loc[sym, SC.VOLUME_COL] == pytest.approx(bars["Volume"].sum())
    cfg = _cfg(("pct_gain", "higher"), ("atr_ratio", "lower"), keep_top_n=7)
    res = S.run_scan(syms, _params(cfg))
    d = res.score_pool.set_index("symbol") if res.score_pool is not None \
        else res.results_df.set_index("symbol")
    assert math.isnan(d.loc["ZZZ", "score"]) and math.isnan(d.loc["ZZZ", "score_rank"])
    assert "ZZZ" not in set(res.results_df["symbol"])     # never kept
    assert len(res.results_df) == 6 and res.funnel[-2].passed == 6


def test_keep_top_n_with_no_active_factor_is_skipped_with_a_note(scan_store):
    cfg = _cfg(("not_a_column", "higher"), keep_top_n=2)
    res = S.run_scan(UNIVERSE, _params(cfg))
    assert len(res.results_df) == 6
    assert not any(f.name.startswith("Score") for f in res.funnel)
    assert any("keep top 2 skipped" in n for n in res.notes)
    assert res.results_df["score"].isna().all()


def test_a_lookup_shows_score_na_and_says_so(scan_store):
    cfg = _cfg(("pct_gain", "higher"), keep_top_n=1)
    lp, notes = S.lookup_params(_params(cfg), display_only=False)
    assert any("Score and Rank not computed" in n for n in notes)
    res = S.run_scan(["AAA", "BBB", "CCC"], lp, lookup=True)
    df = res.results_df
    assert sorted(df["symbol"]) == ["AAA", "BBB", "CCC"]     # nothing cut
    assert df["score"].isna().all() and df["score_rank"].isna().all()
    assert not any(f.name.startswith("Score") for f in res.funnel)
    assert all(b == SC.LOOKUP_BASIS for b in df[SC.BASIS_COL])
    # No note when scoring is off.
    _lp, notes = S.lookup_params(_params(), display_only=True)
    assert not any("Score" in n for n in notes)


def _worker_run(params_list, omit):
    from trade_scanner_fh.gui.workers import ScanWorker
    w = ScanWorker(list(UNIVERSE), params_list, omit_intra_run=omit)
    got = []
    w.finished.connect(got.append)
    w.run()                                   # synchronous on this thread
    return got[0]


def test_each_period_is_scored_on_its_own_survivors_under_omit_intra_run(
        scan_store, _qapp):
    # Lower % Gain is better here, so Rank order is NOT the % Gain order.
    cfg = _cfg(("pct_gain", "lower"), keep_top_n=2)
    plist = [("P1", _params(cfg)), ("P2", _params(cfg))]
    res = _worker_run(plist, omit=True)
    p1, p2 = res.period_results["P1"], res.period_results["P2"]
    order = (S.run_scan(UNIVERSE, _params()).results_df
             .sort_values("pct_gain", ascending=True)["symbol"].tolist())
    assert p1["symbol"].tolist() == order[:2]                # sorted by Rank
    assert p1["score_rank"].tolist() == [1, 2]
    # P2 never sees what P1 KEPT, and ranks the rest from 1 again.
    assert p2["symbol"].tolist() == order[2:4]
    assert p2["score_rank"].tolist() == [1, 2]
    assert set(res.period_pools) == {"P1", "P2"}
    assert len(res.period_pools["P1"]) == 6 and len(res.period_pools["P2"]) == 4
    assert res.period_pools["P1"]["symbol"].tolist() == order   # rank order
    # Without Omit, P2 scans everything and keeps the same two as P1.
    res = _worker_run(plist, omit=False)
    assert res.period_results["P2"]["symbol"].tolist() == order[:2]


def test_the_new_modules_are_in_the_frozen_build():
    spec = (TESTS.parent.parent / "Trade_Scanner_FH.spec").read_text("utf-8")
    for mod in ("trade_scanner_fh.scoring", "trade_scanner_fh.gui.score_dialog"):
        assert f"'{mod}'" in spec, mod


def test_the_revisions_prepass_runs_without_the_score():
    from trade_scanner_fh.gui import revisions_refresh as RR
    p = _params(_cfg(("pct_gain", "higher"), keep_top_n=5))
    assert SC.config_of(p).enabled
    assert RR.without_revisions(p).score_config == {}
    assert SC.config_of(p).enabled                           # the original kept


# ═════════════════════════════════════════════════════════════════════════
# table columns, tooltips, column order
# ═════════════════════════════════════════════════════════════════════════

def test_rank_and_score_sit_right_after_ticker():
    from trade_scanner_fh.gui import widgets as W
    keys = [k for _h, k, _f in W.RESULT_COLUMNS]
    assert keys[:3] == ["symbol", "score_rank", "score"]
    heads = {k: h for h, k, _f in W.RESULT_COLUMNS}
    assert (heads["score_rank"], heads["score"]) == ("Rank", "Score")
    assert "Score…" in W.header_tooltip("score")
    assert "1 = best" in W.header_tooltip("score_rank")


def test_new_score_columns_join_a_layout_after_ticker_not_at_the_right():
    from trade_scanner_fh.gui.columns import merge_new_columns_right
    base = ["symbol", "close", "pct_gain", "hv_pct"]
    canon = ["symbol", "score_rank", "score", "close", "pct_gain", "hv_pct", "rvol"]
    assert merge_new_columns_right(base, canon) == [
        "symbol", "score_rank", "score", "close", "pct_gain", "hv_pct", "rvol"]
    # A user who dragged Score elsewhere keeps it there.
    base = ["symbol", "close", "score", "pct_gain"]
    assert merge_new_columns_right(base, canon) == [
        "symbol", "score_rank", "close", "score", "pct_gain", "hv_pct", "rvol"]
    # Scoring switched off: both drop out.
    assert merge_new_columns_right(
        ["symbol", "score_rank", "score", "close"], ["symbol", "close"]) == [
        "symbol", "close"]
    # No layout yet (the first scan): the canonical order, Ticker first.
    assert merge_new_columns_right([], canon) == canon


def test_cell_tooltips_explain_the_score():
    from trade_scanner_fh.gui import widgets as W
    df = pd.DataFrame({"symbol": list("ABC"), "hv_pct": [10.0, 50.0, NAN],
                       "rvol": [1.0, 3.0, 2.0]})
    cfg = _cfg(("hv_pct", "lower"), ("rvol", "higher", 2.0), ("absent", "higher"),
               min_factors=2)
    out, _ = _score(df, cfg)
    a = out.iloc[0].to_dict()
    tip = W.cell_tooltip("score", a)
    assert tip.splitlines()[0] == "Average of percentile ranks over 2 factor(s)"
    assert "HV Pctl" in tip or "HV" in tip
    assert "→ 100.0 (lower is better)" in tip
    assert "→ 0.0 (higher is better, ×2)" in tip
    assert f"Score {a['score']:.2f}" in tip
    assert "Inactive (not in this scan): absent" in tip
    c = out.iloc[2].to_dict()                     # one value, needs two
    tip_c = W.cell_tooltip("score", c)
    assert "no value → 50 (neutral)" in tip_c
    assert "No score: 1 factor value(s), needs 2" in tip_c
    assert W.cell_tooltip("score_rank", c) is None
    assert W.cell_tooltip("score_rank", a) == "Rank 2 of 2 scored row(s) in this period"
    lk = SC.mark_lookup(df).iloc[0].to_dict()
    assert W.cell_tooltip("score", lk).startswith("N/A in a lookup")


def test_score_cells_format():
    from trade_scanner_fh.gui import widgets as W
    fmt = {k: f for _h, k, f in W.RESULT_COLUMNS}
    assert fmt["score"](73.456) == "73.46" and fmt["score_rank"](3.0) == "3"


# ═════════════════════════════════════════════════════════════════════════
# the window: button, presets, re-score on screen, exports, colour rules
# ═════════════════════════════════════════════════════════════════════════

@pytest.fixture
def window(_qapp, tmp_parquets, monkeypatch):
    from trade_scanner_fh.gui import main_window as mw_mod
    monkeypatch.setattr(mw_mod, "PRESETS_DIR", tmp_parquets / "presets")
    (tmp_parquets / "presets").mkdir(exist_ok=True)
    w = mw_mod.MainWindow()
    yield w
    w.close()
    w.deleteLater()


def _frame(n=5):
    syms = ["AAA", "BBB", "CCC", "DDD", "EEE", "FFF"][:n]
    return pd.DataFrame({"symbol": syms, "close": [10.0 + i for i in range(n)],
                         "pct_gain": [5.0, 4.0, 3.0, 2.0, 1.0, 0.5][:n],
                         "hv_pct": [50.0, 10.0, 30.0, 20.0, 40.0, 60.0][:n]})


def _load(w, periods: dict):
    w._period_results = dict(periods)
    w._period_order = list(periods)
    w._period_pools = {}
    w._results_lookup = False
    w._active_period = w._period_order[0]
    w.combo_timeframe.blockSignals(True)
    w.combo_timeframe.clear()
    for label in w._period_order:
        w.combo_timeframe.addItem(label, userData=label)
    w.combo_timeframe.setCurrentIndex(0)
    w.combo_timeframe.blockSignals(False)
    w._on_timeframe_changed(0)


def _active_keys(w):
    return [k for _h, k, _f in w.results_table.active_columns]


def test_the_button_sits_beside_color_rules_and_shows_the_state(window):
    assert window.btn_score.text() == "Score…"
    assert window.lbl_score_state.text() == "off"
    window._apply_score_config(_cfg(("hv_pct", "lower"), keep_top_n=30),
                               rescore=False)
    assert window.lbl_score_state.text() == "Rank avg · 1 factor · top 30"
    # Same toolbar row as Color Rules.
    assert window.btn_score.parentWidget().parentWidget() is \
        window.btn_color_rules.parentWidget()


def test_scan_params_carry_the_session_config(window):
    cfg = _cfg(("hv_pct", "lower"), keep_top_n=7)
    window._apply_score_config(cfg, rescore=False)
    plist = window._scan_params_list([("1M", date(2026, 10, 6), date(2026, 11, 6))])
    assert SC.config_of(plist[0][1]) == cfg


def test_preset_round_trip_and_a_v7_preset_loads_with_scoring_off(window, tmp_parquets):
    cfg = _cfg(("hv_pct", "lower", 2.0), ("rvol", "higher"), method=SC.Z_SUM,
               winsor=2.5, keep_top_n=30, min_factors=1)
    window._apply_score_config(cfg, rescore=False)
    window.preset_combo.addItem("scored")
    window.preset_combo.setCurrentText("scored")
    window._save_preset()
    data = json.loads((tmp_parquets / "presets" / "scored.json").read_text("utf-8"))
    assert data["_preset_version"] == 8
    assert data["score_config"] == cfg.to_json()
    window._apply_score_config(SC.ScoreConfig(), rescore=False)
    assert window._load_preset() is True
    assert window._score_cfg() == cfg
    # A v7 preset (no score_config) loads with scoring off — even after a
    # scored one — and scans as it always did.
    v7 = {k: v for k, v in data.items() if k != "score_config"}
    v7["_preset_version"] = 7
    (tmp_parquets / "presets" / "old.json").write_text(json.dumps(v7), "utf-8")
    window.preset_combo.addItem("old")
    window.preset_combo.setCurrentText("old")
    assert window._load_preset() is True
    assert window._score_cfg() == SC.ScoreConfig()
    assert window.lbl_score_state.text() == "off"
    plist = window._scan_params_list([("1M", date(2026, 10, 6), date(2026, 11, 6))])
    assert plist[0][1].score_config == SC.ScoreConfig().to_json()
    assert not SC.config_of(plist[0][1]).enabled


def test_apply_rescores_on_screen_and_brings_cut_rows_back(window):
    _load(window, {"1M": _frame(), "6M": _frame(4)})
    window._apply_score_config(_cfg(("hv_pct", "lower"), keep_top_n=2))
    one = window._period_results["1M"]
    assert one["symbol"].tolist() == ["BBB", "DDD"]          # hv 10, 20
    assert one["score_rank"].tolist() == [1, 2]
    assert window._period_results["6M"]["symbol"].tolist() == ["BBB", "DDD"]
    keys = _active_keys(window)
    assert keys[:3] == ["symbol", "score_rank", "score"]
    assert window.combo_timeframe.itemText(0).startswith("1M  —  2 results")
    # A bigger N brings rows back from the pool — no re-scan.
    window._apply_score_config(_cfg(("hv_pct", "lower"), keep_top_n=4))
    assert window._period_results["1M"]["symbol"].tolist() == [
        "BBB", "DDD", "CCC", "EEE"]
    # Scoring off: every survivor, no score columns, % Gain order.
    window._apply_score_config(SC.ScoreConfig())
    back = window._period_results["1M"]
    assert back["symbol"].tolist() == ["AAA", "BBB", "CCC", "DDD", "EEE"]
    assert not {"score", "score_rank"} & set(back.columns)
    assert "score" not in _active_keys(window)


def test_apply_folds_score_into_a_saved_layout_after_ticker(window):
    window._results_column_order = ["symbol", "close", "pct_gain", "hv_pct"]
    _load(window, {"1M": _frame()})
    window._apply_score_config(_cfg(("hv_pct", "lower")))
    assert _active_keys(window)[:3] == ["symbol", "score_rank", "score"]
    assert window._results_column_order[:3] == ["symbol", "score_rank", "score"]
    assert _visual_keys(window)[:3] == ["symbol", "score_rank", "score"]


def _visual_keys(w):
    """Column keys in the order the header SHOWS them (sections can be
    moved by a saved layout; `active_columns` is the model's order)."""
    rt = w.results_table
    hdr = rt.horizontalHeader()
    keys = [k for _h, k, _f in rt.active_columns]
    return [keys[hdr.logicalIndex(v)] for v in range(len(keys))]


def test_a_first_scored_scan_shows_and_exports_ticker_rank_score(window):
    """Through the real scan-completion path (column reconcile with no
    saved layout and no previous results)."""
    from trade_scanner_fh.gui.workers import WorkerScanResult
    df, _ = _score(_frame(), _cfg(("hv_pct", "lower")))
    window._results_column_order = []
    window._last_results_df = None
    window._on_scan_done_impl(WorkerScanResult(
        period_results={"1M": SC.sort_results(df)}, period_order=["1M"]))
    assert window._results_column_order[:3] == ["symbol", "score_rank", "score"]
    assert _visual_keys(window)[:3] == ["symbol", "score_rank", "score"]
    keys = [k for _h, k, _f in window._ordered_active_columns_for_export()]
    assert keys[:3] == ["symbol", "score_rank", "score"]


def test_apply_with_no_active_factor_keeps_every_row(window):
    _load(window, {"1M": _frame()})
    window._apply_score_config(_cfg(("not_a_column", "higher"), keep_top_n=1))
    df = window._period_results["1M"]
    assert len(df) == 5 and df["score"].isna().all()


def test_apply_never_scores_a_lookup(window):
    _load(window, {"1M": SC.mark_lookup(_frame())})
    window._results_lookup = True
    window._apply_score_config(_cfg(("hv_pct", "lower"), keep_top_n=1))
    assert len(window._period_results["1M"]) == 5
    assert window._period_results["1M"]["score"].isna().all()


def test_the_pool_keeps_the_new_marks(window):
    df = _frame()
    df["chg"] = ["NEW", "", "", "", ""]
    _load(window, {"1M": df})
    pool, _ = _score(_frame(), _cfg(("hv_pct", "lower")))
    window._period_pools = {"1M": pool}
    window._carry_chg_into_pools()
    assert window._period_pools["1M"].set_index("symbol").loc["AAA", "chg"] == "NEW"


def test_excel_export_and_color_rules_read_the_score_column(window, tmp_path):
    from trade_scanner_fh.gui import coloring as C
    _load(window, {"1M": _frame()})
    window._apply_score_config(_cfg(("hv_pct", "lower")))
    keys = [k for _h, k, _f in window._ordered_active_columns_for_export()]
    assert keys[:3] == ["symbol", "score_rank", "score"]
    xlsx = tmp_path / "x.xlsx"
    window._write_xlsx_multi_sheet(str(xlsx), ["1M"], keys, False,
                                   apply_colors=True)
    sheet = list(pd.read_excel(xlsx, sheet_name=None).values())[0]
    assert {"Rank", "Score"} <= set(sheet.columns)
    assert sheet["Rank"].tolist() == [1, 2, 3, 4, 5]
    assert not any(str(c).startswith("_score") for c in sheet.columns)
    # Color Rules: the column is offered and a rule on it evaluates.
    assert ("Score", "score", "num") in window._color_rule_column_choices()
    rule = C.Rule(name="top half", conditions=[
        C.Condition(kind="value", column="score", op=">=", value=50)],
        target="row", style=C.Style(bold=True))
    report: dict = {}
    df = window._period_results["1M"]
    C.evaluate(df, [rule], list(df.columns), report=report)
    assert report[rule.id]["rows"] == int((df["score"] >= 50).sum()) == 3


# ═════════════════════════════════════════════════════════════════════════
# the dialog
# ═════════════════════════════════════════════════════════════════════════

COLUMNS = [("HV Pctl", "hv_pct"), ("RVOL", "rvol"), ("P/E", "pe"),
           ("% Gain", "pct_gain")]


def test_dialog_round_trip(_qapp):
    from trade_scanner_fh.gui.score_dialog import ScoreDialog
    cfg = _cfg(("hv_pct", "lower", 2.5), SC.Factor("rvol", "higher", 0.5, False),
               method=SC.Z_SUM, winsor=2.25, keep_top_n=30, min_factors=2)
    dlg = ScoreDialog(cfg, COLUMNS)
    assert dlg.config() == cfg
    dlg.set_config(SC.ScoreConfig())
    assert dlg.config() == SC.ScoreConfig()
    assert not dlg.spin_winsor.isEnabled()                   # rank avg
    dlg.deleteLater()


def test_dialog_edits_and_apply(_qapp):
    from trade_scanner_fh.gui.score_dialog import COL_ON, ScoreDialog
    dlg = ScoreDialog(SC.ScoreConfig(), COLUMNS)
    got = []
    dlg.config_applied.connect(got.append)
    dlg.chk_enabled.setChecked(True)
    assert dlg.add_factor("hv_pct") and not dlg.add_factor("hv_pct")
    assert dlg.add_factor("pe")
    assert [(f.column, f.direction) for f in dlg.config().factors] == [
        ("hv_pct", "lower"), ("pe", "higher")]               # registry default
    dlg.table.selectRow(1)
    dlg.move_selected(-1)
    assert [f.column for f in dlg.config().factors] == ["pe", "hv_pct"]
    dlg.table.item(0, COL_ON).setCheckState(
        __import__("PyQt6.QtCore", fromlist=["Qt"]).Qt.CheckState.Unchecked)
    assert dlg.config().factors[0].enabled is False
    dlg.table.cellWidget(1, 2).setCurrentIndex(0)            # hv_pct -> Higher
    assert dlg.config().factors[1].direction == "higher"
    dlg.reset_directions()
    assert dlg.config().factors[1].direction == "lower"
    dlg.table.cellWidget(1, 3).setValue(3.5)
    assert dlg.config().factors[1].weight == 3.5
    dlg.spin_keep.setValue(25)
    dlg.radio_z.setChecked(True)
    assert dlg.spin_winsor.isEnabled()
    dlg.apply()
    assert got and got[-1] == dlg.config() and got[-1].keep_top_n == 25
    dlg.table.selectRow(0)
    dlg.remove_selected()
    assert [f.column for f in dlg.config().factors] == ["hv_pct"]
    # Typed search text resolves to a column.
    dlg.combo_add.setEditText("rvol")
    dlg._add_clicked()
    assert [f.column for f in dlg.config().factors] == ["hv_pct", "rvol"]
    dlg.deleteLater()


def test_dialog_status_says_needs_and_current_value(window):
    from trade_scanner_fh.gui.score_dialog import COL_STATUS, ScoreDialog
    df = _frame()
    df["pe"] = [10.0, NAN, 30.0, 40.0, 50.0]
    _load(window, {"1M": df})
    cfg = _cfg(("hv_pct", "lower"), ("pe", "lower"), ("rvol", "higher"),
               SC.Factor("adx", "higher", 1.0, False))
    dlg = ScoreDialog(cfg, window._score_column_choices(),
                      status_fn=window._score_status)
    status = [dlg.table.item(i, COL_STATUS).text() for i in range(4)]
    assert status[0] == "5 of 5 rows"
    assert status[1] == "4 of 5 rows · current value"
    assert status[2].startswith("needs ") and R.get("rvol").label in status[2]
    assert status[3] == "off"
    assert "on 2 of 3 factor(s) (1 need a panel row switched on)" in dlg.status.text()
    dlg.deleteLater()
    # Without a scan on screen the settings apply to the next one.
    _load(window, {"1M": _frame()})
    window._period_results, window._period_order, window._active_period = {}, [], None
    dlg = ScoreDialog(cfg, [], status_fn=window._score_status)
    assert "No scan on screen" in dlg.status.text()
    assert dlg.table.item(0, COL_STATUS).text() == "—"
    dlg.deleteLater()


def test_dialog_warns_when_min_factors_exceeds_the_factors(_qapp):
    from trade_scanner_fh.gui.score_dialog import ScoreDialog
    dlg = ScoreDialog(_cfg(("hv_pct", "lower"), min_factors=3), COLUMNS)
    assert "no row will get a score" in dlg.status.text()
    dlg.deleteLater()


def test_the_window_opens_one_dialog_and_applies_through_it(window):
    _load(window, {"1M": _frame()})
    window._open_score_dialog()
    dlg = window._score_dialog
    assert dlg is not None and not dlg.isModal()
    window._open_score_dialog()
    assert window._score_dialog is dlg
    dlg.set_config(_cfg(("hv_pct", "lower"), keep_top_n=1))
    dlg.apply()
    assert window._period_results["1M"]["symbol"].tolist() == ["BBB"]
    assert window._score_cfg().keep_top_n == 1
    dlg.reject()
    assert window._score_dialog is None


def test_the_score_choices_are_numeric_columns_only(window):
    df = _frame()
    df["ipo_date"] = pd.Timestamp("2020-01-01")
    _load(window, {"1M": df})
    keys = [k for _lbl, k in window._score_column_choices()]
    assert {"hv_pct", "pct_gain", "close", "pe", "fcf_ni_proxy"} <= set(keys)
    assert not {"symbol", "chg", "ipo_date", "score", "score_rank"} & set(keys)
    assert not any("{k}" in k for k in keys)
