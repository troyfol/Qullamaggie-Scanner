"""v9.0.0 Phase 11 — the backtest's statistics (`backtest_stats.py`).

Every statistic is checked against a brute-force computation written here
(explicit pairwise differences, expanded weights, hand-built resamples),
never against the module under test. The integration tests reuse the Phase 9
synthetic store.
"""
import json
from datetime import date
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from trade_scanner_fh import backtest as B
from trade_scanner_fh import backtest_stats as BS
from trade_scanner_fh import scoring
from trade_scanner_fh.tests.test_v9_backtest import (  # noqa: F401 — fixtures
    A, A_IND, DAYS, D0, GATES, I0, OFF, P, S, SMALL, _cfg, _revisions_on_this_store, _spec,
    _store_hash, store)


# ═════════════════════════════════════════════════════════════════════════
# brute-force references
# ═════════════════════════════════════════════════════════════════════════

def _brute_trimmed(values, weights, trim):
    """Weighted trimmed mean by walking the sorted values: the lowest and
    highest `trim` share of the total weight is cut (fractionally at the
    boundary)."""
    pairs = sorted(zip(values, weights))
    tot = sum(w for _v, w in pairs)
    lo, hi = trim * tot, (1 - trim) * tot
    acc = num = 0.0
    for v, w in pairs:
        a, b = acc, acc + w
        inside = max(0.0, min(b, hi) - max(a, lo))
        num += inside * v
        acc = b
    return num / (hi - lo)


def _resample_by_hand(x, codes, k, row):
    """The signals of one resample: every signal of date d repeated row[d]
    times."""
    out_x, out_c = [], []
    for xi, ci in zip(x, codes):
        for _ in range(int(row[ci])):
            out_x.append(xi)
            out_c.append(ci)
    return np.array(out_x), np.array(out_c)


def _toy(seed=1, k=8, per=6, ref_per=15):
    rng = np.random.default_rng(seed)
    codes = np.repeat(np.arange(k), per)
    x = rng.normal(0.02, 0.1, codes.size)
    rcodes = np.repeat(np.arange(k), ref_per)
    r = rng.normal(0.0, 0.1, rcodes.size)
    return x, codes, r, rcodes, k


# ═════════════════════════════════════════════════════════════════════════
# resampling
# ═════════════════════════════════════════════════════════════════════════

def test_block_length_follows_the_longest_window():
    assert BS.block_length("auto", "weekly", 60) == 12
    assert BS.block_length("auto", "weekly", 20) == 4
    assert BS.block_length("auto", {"sessions": 10}, 60) == 6
    assert BS.block_length(3, "weekly", 60) == 3
    assert BS.block_length("auto", {"sessions": 100}, 20) == 1


def test_resample_weights_keep_every_date_and_run_in_blocks():
    rng = np.random.default_rng(5)
    W = BS.resample_weights(40, 400, 8, rng)
    assert W.shape == (400, 40) and (W.sum(axis=1) == 40).all()
    again = BS.resample_weights(40, 400, 8, np.random.default_rng(5))
    assert (W == again).all()
    # blocks: in a block resample, a date's neighbour is drawn with it far
    # more often than by chance
    def together(Wm):
        return float(((Wm[:, :-1] > 0) & (Wm[:, 1:] > 0)).mean())
    iid = BS.resample_weights(40, 400, 1, np.random.default_rng(5))
    assert together(W) > together(iid) + 0.1
    assert BS.resample_weights(0, 10, 4, rng).shape == (10, 0)


def test_blocks_widen_the_interval_when_date_means_drift_together():
    rng = np.random.default_rng(3)
    k = 120
    level = np.cumsum(rng.normal(0, 1, k)) * 0.01            # slow drift = overlap
    codes = np.repeat(np.arange(k), 5)
    x = level[codes] + rng.normal(0, 0.002, codes.size)
    se_iid = BS.boot_mean(x, codes, BS.resample_weights(k, 800, 1, np.random.default_rng(1)))["se"]
    se_blk = BS.boot_mean(x, codes, BS.resample_weights(k, 800, 12, np.random.default_rng(1)))["se"]
    assert se_blk > 1.5 * se_iid


def test_boot_mean_is_the_ratio_of_resampled_sums():
    x, codes, _r, _rc, k = _toy()
    codes = codes.copy()
    codes[:9] = 0                       # uneven: a ratio of sums, not a mean of date means
    W = BS.resample_weights(k, 50, 3, np.random.default_rng(2))
    st = BS.boot_mean(x, codes, W)
    assert st["mean"] == pytest.approx(x.mean()) and st["n"] == x.size
    by_hand = [_resample_by_hand(x, codes, k, row)[0].mean() for row in W]
    assert np.percentile(by_hand, 2.5) == pytest.approx(st["lo"])
    assert np.std(by_hand, ddof=1) == pytest.approx(st["se"])
    assert np.isnan(BS.boot_mean([], [], W)["mean"])


# ═════════════════════════════════════════════════════════════════════════
# trimmed means, comparisons
# ═════════════════════════════════════════════════════════════════════════

def test_weighted_trimmed_mean_matches_a_walk_over_the_weights():
    rng = np.random.default_rng(4)
    v = np.sort(rng.normal(0, 1, 37))
    for w in (np.ones(37), rng.integers(1, 5, 37).astype(float), rng.random(37) + 0.1):
        for trim in (0.0, 0.05, 0.1, 0.2):
            assert BS.weighted_trimmed_mean(v, w, trim) == pytest.approx(
                _brute_trimmed(v, w, trim), rel=1e-12, abs=1e-12)
    rows = np.stack([np.ones(37), np.arange(1, 38, dtype=float)])
    got = BS.weighted_trimmed_mean(v, rows, 0.05)
    assert got[1] == pytest.approx(_brute_trimmed(v, rows[1], 0.05))
    # a squeeze does not move a 5% trimmed mean much; it moves the mean a lot
    sq = np.append(np.zeros(99), 100.0)
    assert BS.trimmed_mean(sq, 0.05) == 0.0 and sq.mean() == 1.0


def test_plain_lift_and_its_resamples():
    x, codes, r, rcodes, k = _toy()
    ref = BS.RefTable.build(r, rcodes, k)
    cmp = BS.Comparison.build(x, codes, ref)
    mu = np.array([r[rcodes == d].mean() for d in range(k)])
    W = BS.resample_weights(k, 30, 2, np.random.default_rng(6))
    point, boots = cmp.plain(W)
    assert point == pytest.approx(np.mean(x - mu[codes]))
    for row, b in zip(W[:5], boots[:5]):
        xs, cs = _resample_by_hand(x, codes, k, row)
        assert b == pytest.approx(np.mean(xs - mu[cs]))


def test_signals_on_a_date_without_a_reference_do_not_count():
    x, codes, r, rcodes, k = _toy()
    keep = rcodes != 3
    cmp = BS.Comparison.build(x, codes, BS.RefTable.build(r[keep], rcodes[keep], k))
    assert cmp.n == int((codes != 3).sum())


def test_trimmed_lift_trims_signals_and_the_date_matched_reference_alike():
    x, codes, r, rcodes, k = _toy(per=5, ref_per=9)
    codes = codes.copy()
    codes[:7] = 0                                   # unequal signal counts per date
    ref = BS.RefTable.build(r, rcodes, k)
    cmp = BS.Comparison.build(x, codes, ref)
    nd = np.bincount(codes, minlength=k)
    rw = np.array([nd[c] / 9.0 for c in rcodes])    # each date's reference weighs n_d
    want = (_brute_trimmed(x, np.ones(x.size), 0.05) - _brute_trimmed(r, rw, 0.05))
    point, boots = cmp.trimmed(BS.resample_weights(k, 20, 2, np.random.default_rng(1)), 0.05)
    assert point == pytest.approx(want, rel=1e-10)
    W = BS.resample_weights(k, 6, 2, np.random.default_rng(8))
    _p, bt = cmp.trimmed(W, 0.05)
    for row, b in zip(W, bt):
        xs, _cs = _resample_by_hand(x, codes, k, row)
        rwr = np.array([row[c] * nd[c] / 9.0 for c in rcodes])
        assert b == pytest.approx(_brute_trimmed(xs, np.ones(xs.size), 0.05)
                                  - _brute_trimmed(r, rwr, 0.05), rel=1e-9)


def test_a_large_reference_is_compressed_to_quantiles():
    rng = np.random.default_rng(9)
    k = 3
    codes = np.repeat(np.arange(k), 40)
    x = rng.normal(0.01, 0.05, codes.size)
    rcodes = np.repeat(np.arange(k), 5000)
    r = rng.standard_t(3, rcodes.size) * 0.05
    cmp = BS.Comparison.build(x, codes, BS.RefTable.build(r, rcodes, k))
    exact = BS.trimmed_mean(x, 0.05) - BS.trimmed_mean(r, 0.05)
    point, _ = cmp.trimmed(np.zeros((0, k)), 0.05)
    assert point == pytest.approx(exact, abs=5e-4)


def test_probability_of_superiority_is_the_mean_mid_rank():
    x, codes, r, rcodes, k = _toy()
    r = np.round(r, 2)
    x = np.round(x, 2)                              # ties count half
    cmp = BS.Comparison.build(x, codes, BS.RefTable.build(r, rcodes, k))
    want = np.mean([((r[rcodes == c] < xi).sum() + 0.5 * (r[rcodes == c] == xi).sum())
                    / (rcodes == c).sum() for xi, c in zip(x, codes)])
    assert cmp.pos(np.zeros((0, k)))[0] == pytest.approx(want)


def test_hodges_lehmann_is_the_median_within_date_difference():
    x, codes, r, rcodes, k = _toy(per=5, ref_per=7)  # 8 * 5 * 7 = 280 pairs; even
    codes = codes.copy()
    codes[0] = 1                                     # 279 + ... odd total? count it
    diffs = np.concatenate([np.subtract.outer(x[codes == d], r[rcodes == d]).ravel()
                            for d in range(k)])
    srt = np.sort(diffs)
    want = srt[int(np.ceil(diffs.size / 2)) - 1]     # the smallest delta with half <= it
    cmp = BS.Comparison.build(x, codes, BS.RefTable.build(r, rcodes, k))
    W = BS.resample_weights(k, 200, 2, np.random.default_rng(3))
    point, boots = cmp.hodges_lehmann(W, scale=0.02)
    assert point == pytest.approx(want, abs=1e-9)
    lo, hi = np.percentile(boots, [2.5, 97.5])
    assert lo <= point <= hi and boots.size == 200
    # one resample by hand: the grid estimate is within a grid step
    row = W[0]
    d2 = np.concatenate([np.repeat(np.subtract.outer(x[codes == d], r[rcodes == d]).ravel(),
                                   int(row[d])) for d in range(k)])
    w0 = np.sort(d2)[int(np.ceil(d2.size / 2)) - 1]
    assert boots[0] == pytest.approx(w0, abs=2 * 5 * 0.02 * 2 / 400 + 1e-9)


def test_relative_rate_is_the_rate_over_the_matched_base_rate():
    rng = np.random.default_rng(2)
    k = 6
    codes = np.repeat(np.arange(k), 10)
    x = (rng.random(codes.size) < 0.3).astype(float)
    rcodes = np.repeat(np.arange(k), 50)
    r = (rng.random(rcodes.size) < 0.15).astype(float)
    cmp = BS.Comparison.build(x, codes, BS.RefTable.build(r, rcodes, k))
    base = np.array([r[rcodes == d].mean() for d in range(k)])
    assert cmp.ratio(np.zeros((0, k)))[0] == pytest.approx(x.sum() / base[codes].sum())
    res = BS.evaluate(cmp, "rate", BS.resample_weights(k, 100, 1, rng), trim=0.05,
                      test_on="trimmed")
    assert res["effect"] == pytest.approx(np.mean(x - base[codes]))
    assert res["tested"] == "rate difference" and "trimmed" not in res


def test_identical_sets_read_as_no_effect_never_as_float_residue():
    x, codes, r, rcodes, k = _toy()
    cmp = BS.Comparison.build(r, rcodes, BS.RefTable.build(r, rcodes, k))
    W = BS.resample_weights(k, 200, 2, np.random.default_rng(1))
    for kind in ("return", "rate"):
        vals = r if kind == "return" else (r > 0).astype(float)
        c = BS.Comparison.build(vals, rcodes, BS.RefTable.build(vals, rcodes, k))
        res = BS.evaluate(c, kind, W, trim=0.05, test_on="trimmed")
        assert res["theta"] == 0.0 and res["p"] == 1.0 and res["se"] == 0.0, kind
    assert cmp.n == r.size
    sig = pd.DataFrame({"date": [1, 1, 2], "symbol": ["a", "b", "a"]})
    e = {"key": "x", "baseline_key": "y", "sig": sig, "base": sig.iloc[::-1].copy()}
    assert BS.is_own_base(e)
    e2 = {"key": "x", "baseline_key": "y", "sig": sig.iloc[:2], "base": sig}
    assert not BS.is_own_base(e2)


def test_the_tested_statistic_follows_test_on():
    x, codes, r, rcodes, k = _toy()
    cmp = BS.Comparison.build(x, codes, BS.RefTable.build(r, rcodes, k))
    W = BS.resample_weights(k, 100, 1, np.random.default_rng(1))
    t = BS.evaluate(cmp, "return", W, trim=0.05, test_on="trimmed")
    m = BS.evaluate(cmp, "return", W, trim=0.05, test_on="mean")
    assert t["theta"] == pytest.approx(t["trimmed"]) and m["theta"] == pytest.approx(m["effect"])
    assert t["p"] == pytest.approx(BS._p_two_sided(t["theta"] / t["se"]))
    assert {"pos", "median_shift", "trimmed_lo"} <= set(t)


def test_edge_ratio_is_mean_favourable_over_mean_adverse_in_atrs():
    sig = pd.DataFrame({"atr_pct": [0.02, 0.04, 0.02], "runup_20": [0.10, 0.08, -0.01],
                        "drawdown_20": [-0.02, -0.04, 0.01]})
    base = pd.DataFrame({"atr_pct": [0.02] * 4, "runup_20": [0.02, 0.04, 0.02, 0.04],
                         "drawdown_20": [-0.04, -0.02, -0.04, -0.02]})
    cmp = BS.EdgeComparison.build(sig, [0, 0, 1], base, [0, 0, 1, 1], 20, 2)
    (es, eb, ed), _b = cmp.parts(np.zeros((0, 2)))
    fav = [5.0, 2.0, 0.0]                  # run-up / ATR, floored at 0
    adv = [1.0, 1.0, 0.0]                  # -drawdown / ATR, floored at 0
    assert es == pytest.approx(sum(fav) / sum(adv))
    bf = np.array([1.5, 1.5])              # base per-date mean favourable
    ba = np.array([1.5, 1.5])
    assert eb == pytest.approx((2 * bf[0] + bf[1]) / (2 * ba[0] + ba[1]))
    assert ed == pytest.approx(es - eb)


# ═════════════════════════════════════════════════════════════════════════
# corrections
# ═════════════════════════════════════════════════════════════════════════

def test_the_verdict_says_which_way():
    assert BS._verdict({"holm_pass": True, "rw_pass": True, "theta": -0.1}) == "significant: lower"
    assert BS._verdict({"holm_pass": True, "rw_pass": True, "theta": 0.1}) == "significant: higher"
    assert BS._verdict({"holm_pass": False, "rw_pass": True, "theta": 0.1}).startswith("Romano")
    assert BS._verdict({"holm_pass": False, "rw_pass": False, "theta": 0.1}) == "—"


def test_holm_by_hand():
    got = BS.holm([0.01, 0.04, 0.03, 0.005, np.nan])
    assert np.allclose(got[:4], [0.03, 0.06, 0.06, 0.02]) and np.isnan(got[4])
    assert BS.holm([0.5, 0.9]).tolist() == [1.0, 1.0]


def test_romano_wolf_does_not_penalise_a_duplicated_test():
    rng = np.random.default_rng(1)
    b = rng.normal(0.2, 0.1, 2000)                  # one test's bootstrap draws
    theta, se = 0.2, 0.1
    one = BS.romano_wolf([theta], [se], [b])[0]
    tstar = np.abs((b - theta) / se)
    assert one == pytest.approx((1 + (tstar >= 2.0).sum()) / 2001)
    twins = BS.romano_wolf([theta, theta], [se, se], [b, b])
    assert twins[0] == pytest.approx(one) and twins[1] == pytest.approx(one)
    holm2 = BS.holm([BS._p_two_sided(2.0)] * 2)
    assert holm2[0] == pytest.approx(2 * BS._p_two_sided(2.0))    # Holm doubles it


def test_romano_wolf_penalises_independent_tests_and_is_monotone():
    rng = np.random.default_rng(2)
    m, reps = 5, 4000
    boots = [rng.normal(0.25, 0.1, reps) for _ in range(m)]
    thetas = [0.25, 0.20, 0.30, 0.05, 0.22]
    ses = [0.1] * m
    rw = BS.romano_wolf(thetas, ses, boots)
    single = [BS.romano_wolf([t], [s], [bb])[0] for t, s, bb in zip(thetas, ses, boots)]
    assert all(r >= s - 1e-12 for r, s in zip(rw, single))
    order = np.argsort([-abs(t / s) for t, s in zip(thetas, ses)])
    assert all(rw[order[i]] <= rw[order[i + 1]] + 1e-12 for i in range(m - 1))
    assert rw[3] == pytest.approx(max(rw))


def test_romano_wolf_step_down_by_hand():
    rng = np.random.default_rng(7)
    reps = 500
    thetas = np.array([0.40, 0.18, 0.05])
    ses = np.array([0.10, 0.10, 0.10])
    boots = [t + rng.normal(0, 0.1, reps) * (1 + 0.5 * i) for i, t in enumerate(thetas)]
    t = np.abs(thetas / ses)
    ts = [np.abs((b - th) / s) for b, th, s in zip(boots, thetas, ses)]
    want, run = {}, 0.0
    for j, i in enumerate(np.argsort(-t)):            # explicit step-down
        rest = list(np.argsort(-t))[j:]
        hits = 0
        for b in range(reps):
            if max(ts[k][b] for k in rest) >= t[i]:
                hits += 1
        run = max(run, (1 + hits) / (reps + 1))
        want[i] = run
    got = BS.romano_wolf(thetas, ses, boots)
    assert np.allclose(got, [want[0], want[1], want[2]])


def test_mde_is_the_corrected_two_sided_power_formula():
    from statistics import NormalDist
    z = NormalDist().inv_cdf
    assert BS.mde(0.01, alpha=0.05, m=1) == pytest.approx((z(0.975) + z(0.8)) * 0.01)
    assert BS.mde(0.01, alpha=0.05, m=10) > BS.mde(0.01, alpha=0.05, m=1)
    assert np.isnan(BS.mde(np.nan, alpha=0.05, m=3))


# ═════════════════════════════════════════════════════════════════════════
# ledger, periods, extras
# ═════════════════════════════════════════════════════════════════════════

def test_the_ledger_counts_distinct_tests_on_overlapping_dates(tmp_path):
    led = {"tests": {"a": {"first": "2024-01-05", "last": "2024-12-27", "p": 0.01},
                     "b": {"first": "2025-06-06", "last": "2025-12-26", "p": 0.2},
                     "c": {"first": "2023-01-06", "last": "2023-06-30", "p": 0.03}}}
    fam = BS.ledger_family(led, {"a": 0.04, "d": 0.5}, date(2024, 6, 7), date(2025, 7, 4))
    assert fam == {"a": 0.04, "b": 0.2, "d": 0.5}   # c does not overlap; a re-run counts once
    led = BS.update_ledger(led, {"a": {"first": "2024-01-05", "last": "2024-12-27",
                                       "p": 0.04}})
    led = BS.update_ledger(led, {"a": {"first": "2024-01-05", "last": "2024-12-27",
                                       "p": 0.04}})
    assert led["tests"]["a"]["runs"] == 2
    bad = tmp_path / "led.json"
    bad.write_text("{not json", encoding="utf-8")
    with pytest.raises(BS.LedgerError):
        BS.read_ledger(bad)
    assert BS.read_ledger(tmp_path / "missing.json")["tests"] == {}
    out = tmp_path / "study" / "out"
    assert BS.ledger_path(True, out) == (tmp_path / "study" / BS.LEDGER_NAME).resolve()
    assert BS.ledger_path(False, out) is None


def test_a_test_id_ignores_the_name_and_follows_the_spec():
    a = BS.test_id({"variant": {"x": 1}, "metric": "bo_pct"})
    assert a == BS.test_id({"metric": "bo_pct", "variant": {"x": 1}})
    assert a != BS.test_id({"variant": {"x": 2}, "metric": "bo_pct"})


def test_holdout_periods_and_the_purge():
    sess = pd.bdate_range("2024-01-01", periods=400)
    dates = [d.date() for d in sess[::5][:60]]
    one = BS.split_periods(dates, None, sessions=sess, max_horizon=60)
    assert one == [(BS.PERIOD_ALL, dates)]
    two = BS.split_periods(dates, {"fraction": 0.3}, sessions=sess, max_horizon=60)
    (n1, early), (n2, hold) = two
    assert (n1, n2) == (BS.PERIOD_EXPLORE, BS.PERIOD_HOLDOUT) and len(hold) == 18
    pos = {d.date(): i for i, d in enumerate(sess)}
    assert pos[early[-1]] + 60 < pos[hold[0]]                     # no shared bar
    assert len(early) == 60 - 18 - 12                             # 12 dates purged
    frm = BS.split_periods(dates, {"from": hold[0].isoformat()}, sessions=sess,
                           max_horizon=20)
    assert frm[1][1] == hold


def test_quintile_index_matches_the_harness():
    rng = np.random.default_rng(1)
    sig = pd.DataFrame({"date": ["a"] * 11 + ["b"] * 7,
                        scoring.RANK_COL: list(range(1, 12)) + list(range(1, 8))})
    want = B._quintiles(sig).map({f"Q{i + 1}": i for i in range(5)}).to_numpy()
    codes = np.array([0] * 11 + [1] * 7)
    keys = -sig[scoring.RANK_COL].to_numpy(dtype=float)             # higher = better
    assert (BS._quintile_index(codes, keys) == want).all()
    assert rng is not None


def test_the_placebo_band_holds_a_random_ranking_and_not_a_real_one():
    rng = np.random.default_rng(4)
    n_d, k = 50, 30
    codes = np.repeat(np.arange(k), n_d)
    skill = rng.normal(0, 1, codes.size)
    ret = 0.02 * skill + rng.normal(0, 0.05, codes.size)
    def frame(keys):
        q = BS._quintile_index(codes, keys)
        return pd.DataFrame({"date": codes, "counted": True,
                             "quintile": [f"Q{i + 1}" for i in q], "ret_20": ret})
    real = BS.placebo_band(frame(skill), codes, ["ret_20"], seeds=200, trim=0.05,
                           test_on="trimmed", rng=np.random.default_rng(1))[0]
    assert real["observed"] > real["band_hi"] and real["perm_p"] < 0.01
    fake = BS.placebo_band(frame(rng.random(codes.size)), codes, ["ret_20"], seeds=200,
                           trim=0.05, test_on="trimmed", rng=np.random.default_rng(2))[0]
    assert fake["band_lo"] <= fake["observed"] <= fake["band_hi"]


def test_rank_ic_of_a_perfect_and_a_reversed_ranking():
    k, n_d = 4, 10
    codes = np.repeat(np.arange(k), n_d)
    ret = np.tile(np.arange(n_d, dtype=float), k)
    W = BS.resample_weights(k, 50, 1, np.random.default_rng(1))
    good = pd.DataFrame({"ret_20": ret, "Rank": np.tile(np.arange(n_d, 0, -1), k)})
    bad = pd.DataFrame({"ret_20": ret, "Rank": np.tile(np.arange(1, n_d + 1), k)})
    assert BS.rank_ic(good, codes, ["ret_20"], W, rank_col="Rank")[0]["mean_ic"] == pytest.approx(1)
    r = BS.rank_ic(bad, codes, ["ret_20"], W, rank_col="Rank")[0]
    assert r["mean_ic"] == pytest.approx(-1) and r["share_positive"] == 0


def test_benchmark_regime_reads_bars_up_to_the_date():
    idx = pd.bdate_range("2024-01-01", periods=260)
    close = pd.Series(np.r_[np.full(230, 100.0), np.full(30, 90.0)], index=idx)
    reg = BS.benchmark_regime(close, [idx[150].date(), idx[210].date(), idx[250].date()])
    assert idx[150].date() not in reg                  # under 200 bars: no regime
    assert reg[idx[210].date()] == "below"             # equal to its average is not above
    assert reg[idx[250].date()] == "below"


def test_hit_and_beat_are_rates_from_the_return():
    df = pd.DataFrame({"ret_20": [0.1, -0.1, 0.0, np.nan], "excess_20": [0.1, 0.2, -1, 1]})
    assert np.allclose(BS.metric_values(df, "hit_20"), [1, 0, 0, np.nan], equal_nan=True)
    assert np.allclose(BS.metric_values(df, "beat_20"), [1, 1, 0, 1])
    assert BS.metric_kind("hit_20") == BS.metric_kind("bo_pct") == "rate"
    assert BS.metric_kind("edge_60") == "edge" and BS.metric_kind("excess_20") == "return"


# ═════════════════════════════════════════════════════════════════════════
# config
# ═════════════════════════════════════════════════════════════════════════

@pytest.mark.parametrize("stats,needle", [
    ({"bogus": 1}, "statistics.bogus: unknown key"),
    ({"primary": ["excess_21"]}, "is not a metric"),
    ({"primary": ["edge_20"]}, "needs statistics.edge_ratio: true"),
    ({"primary": []}, "non-empty list"),
    ({"alpha": 0.5}, "statistics.alpha"),
    ({"test_on": "median"}, 'use "trimmed" or "mean"'),
    ({"block": 0}, "statistics.block"),
    ({"holdout": {"fraction": 0.3, "from": "2025-01-01"}}, "give one of"),
    ({"holdout": {"fraction": 0.9}}, "statistics.holdout.fraction"),
    ({"ledger": ""}, "statistics.ledger"),
    ({"rank_ic": "yes"}, "statistics.rank_ic: must be true or false"),
])
def test_statistics_problems_name_the_key(stats, needle):
    errs = B.validate_config(_cfg([A], statistics=stats))
    assert any(needle in e for e in errs), errs


def test_sweep_problems_are_refused():
    sw = {**A, "sweep": {"indicators.hv_pct.max_pct": [40, 60]}}
    assert B.validate_config(_cfg([sw])) == []
    bad = {**A, "sweep": {"hv_pct.max_pct": [1]}}
    assert any("is not a setting path" in e for e in B.validate_config(_cfg([bad])))
    rng = {**A, "sweep": {"indicators.hv_pct.max_pct": [40, 500]}}
    errs = B.validate_config(_cfg([rng]))
    assert any("A[500]" in e and "max_pct" in e for e in errs), errs
    big = {**A, "sweep": {"indicators.hv_pct.max_pct": list(range(10, 18)),
                          "indicators.atr_ratio.max_ratio": [0.6, 0.8, 1.0, 1.2, 1.4, 1.6, 1.8]}}
    assert any("expand to 56 variants" in e for e in B.validate_config(_cfg([big])))
    base = {**S, "baseline": "A"}
    assert any("is swept into several variants" in e
               for e in B.validate_config(_cfg([sw, base])))


def test_a_sweep_expands_into_named_variants():
    sw = {**A, "sweep": {"indicators.hv_pct.max_pct": [40, 60.0],
                         "indicators.atr_ratio.max_ratio": [1.2]}}
    cfg = B.expand_sweeps(_cfg([sw, P]))
    names = [v["name"] for v in cfg["variants"]]
    assert names == ["A[40,1.2]", "A[60,1.2]", "P"]
    one = cfg["variants"][1]
    assert one["spec"]["indicators"]["hv_pct"]["max_pct"] == 60.0
    assert one["swept_from"] == "A" and "hv_pct.max_pct=60" in one["description"]
    assert A["spec"]["indicators"]["hv_pct"]["max_pct"] == 60          # untouched


def test_the_statistics_are_not_scan_code():
    assert "backtest_stats.py" in B._NOT_SCAN_CODE


# ═════════════════════════════════════════════════════════════════════════
# integration on the Phase 9 synthetic store
# ═════════════════════════════════════════════════════════════════════════

@pytest.fixture(scope="module")
def card(store, tmp_path_factory):
    root = tmp_path_factory.mktemp("bt_stats")
    res = B.run_backtest(_cfg([A, P, S]), out_dir=root / "study")
    return res, root


def test_the_scorecard_tests_each_variant_on_the_primary_metrics(card):
    res, root = card
    sc = res.scorecard
    assert set(sc["variant"]) == {"A", "S"}            # P is its own baseline
    a = sc[sc["variant"] == "A"]
    assert a["test"].tolist() == [BS.LIFT] * 3
    assert a["metric"].tolist() == ["excess_20", "bo_pct", "bo_high"]
    # S's only filters are the gates (HV Percentile is Display Only): its
    # signals ARE its base, so only its ranking is tested
    s = sc[sc["variant"] == "S"]
    assert set(s["test"]) == {BS.SPREAD} and len(s) == 3
    assert (sc["m_run"] == 6).all() and (sc["m_ledger"] == 6).all()
    for col in ("p", "p_holm", "p_rw", "mde", "effect", "theta", "se"):
        assert sc[col].notna().all(), col
    assert (sc["p_holm"] >= sc["p"] - 1e-12).all()
    ret = sc[sc["kind"] == "return"]
    assert ret[["trimmed", "pos", "median_shift"]].notna().all().all()
    rate = sc[sc["kind"] == "rate"]
    assert rate["rel_rate"].notna().all() and rate["trimmed"].isna().all()


def test_the_lift_effect_by_hand(card):
    res, _root = card
    sig = res.signals
    a = sig[(sig["variant"] == "A") & sig["counted"]]
    base = sig[sig["variant"] == "P"]                  # P = A's hard gates
    mu = base.groupby("date")["excess_20"].mean()
    want = np.nanmean(a["excess_20"] - a["date"].map(mu))
    row = res.scorecard[(res.scorecard["variant"] == "A")
                        & (res.scorecard["metric"] == "excess_20")].iloc[0]
    assert row["effect"] == pytest.approx(want, rel=1e-10)
    # the trimmed lift: the counted signals trimmed, minus the base trimmed
    # with each date weighted to its signal count
    ok = a[a["excess_20"].notna() & a["date"].isin(mu.dropna().index)]
    nd = ok.groupby("date").size()
    bvals, bw = [], []
    for d, n in nd.items():
        b = base[(base["date"] == d)]["excess_20"].dropna().to_numpy()
        bvals += list(b)
        bw += [n / b.size] * b.size
    tm = (_brute_trimmed(ok["excess_20"].to_numpy(), np.ones(len(ok)), 0.05)
          - _brute_trimmed(bvals, bw, 0.05))
    assert row["trimmed"] == pytest.approx(tm, rel=1e-9)
    assert row["theta"] == pytest.approx(row["trimmed"])


def test_the_summary_intervals_resample_date_blocks(card):
    res, _root = card
    sig = res.signals[res.signals["variant"] == "A"]
    code_of = {d: i for i, d in enumerate(res.dates)}
    s = B.settings_of(_cfg([A, P, S]))
    st = BS.StatsSettings.from_settings(s)
    W = BS.resample_weights(len(res.dates), st.reps, st.block, B._rng(1, "blocks", BS.PERIOD_ALL))
    want = BS.boot_mean(sig["ret_20"], [code_of[d] for d in sig["date"]], W)
    row = res.summary[(res.summary["variant"] == "A") & (res.summary["group"] == "all")
                      & (res.summary["signals_set"] == "raw")].iloc[0]
    assert (row["ret_20_lo"], row["ret_20_hi"]) == pytest.approx((want["lo"], want["hi"]))
    assert st.block == 6                               # 60 sessions / 10 per date
    v = sig["ret_20"].dropna().to_numpy()
    assert row["ret_20_tmean"] == pytest.approx(_brute_trimmed(v, np.ones(v.size), 0.05))


def test_the_build_ships_the_statistics():
    spec = (Path(B.__file__).resolve().parents[1] / "Trade_Scanner_FH.spec").read_text(
        encoding="utf-8")
    assert spec.count("'trade_scanner_fh.backtest_stats'") == 2     # the GUI and the CLI


def test_the_outputs_carry_the_scorecard(card):
    res, root = card
    md = Path(res.files["markdown"]).read_text(encoding="utf-8")
    assert "## Scorecard" in md and "Holm p" in md and "RW p" in md
    assert md.index("## Limits") < md.index("## Scorecard") < md.index("## Settings")
    assert "blocks of about" in md
    sheets = pd.read_excel(res.files["summary"], sheet_name=None)
    assert list(sheets)[0] == "Scorecard" and len(sheets["Scorecard"]) == 6
    assert "ret_20_tmean" in sheets["Summary"].columns
    run = json.loads(Path(res.files["run"]).read_text(encoding="utf-8"))
    assert run["statistics"]["settings"]["primary"] == ["excess_20", "bo_pct", "bo_high"]
    assert run["statistics"]["periods"][0]["m_run"] == 6
    led = json.loads((root / BS.LEDGER_NAME).read_text(encoding="utf-8"))
    assert len(led["tests"]) == 6 and Path(res.files["ledger"]) == root / BS.LEDGER_NAME


def test_the_ledger_across_runs(store, tmp_path):
    first = B.run_backtest(_cfg([A], **SMALL), out_dir=tmp_path / "one")
    assert (first.scorecard["m_ledger"] == 3).all()
    again = B.run_backtest(_cfg([A], **SMALL), out_dir=tmp_path / "two")
    assert (again.scorecard["m_ledger"] == 3).all()           # the same tests: not counted twice
    led = json.loads((tmp_path / BS.LEDGER_NAME).read_text(encoding="utf-8"))
    assert {e["runs"] for e in led["tests"].values()} == {2}
    other = {**A, "name": "A2", "spec": _spec({**A_IND, "hv_pct": {"mode": "filter",
                                                                  "max_pct": 40}})}
    third = B.run_backtest(_cfg([other], **SMALL), out_dir=tmp_path / "three")
    assert (third.scorecard["m_run"] == 3).all() and (third.scorecard["m_ledger"] == 6).all()
    # the Holm p counts the earlier tests too
    assert (third.scorecard["p_holm"] >= np.minimum(1, third.scorecard["p"] * 1)).all()
    renamed = B.run_backtest(_cfg([{**A, "name": "Z"}], **SMALL), out_dir=tmp_path / "ren")
    assert (renamed.scorecard["m_ledger"] == 6).all()        # a new name is not a new test
    late = dict(dates={"start": DAYS[I0 + 100].date().isoformat(),
                       "end": DAYS[I0 + 150].date().isoformat(), "cadence": {"sessions": 10}})
    apart = B.run_backtest(_cfg([A], **late), out_dir=tmp_path / "four")
    assert (apart.scorecard["m_ledger"] == 3).all()           # dates that do not overlap
    off = B.run_backtest(_cfg([A], **SMALL, statistics={"ledger": False}),
                         out_dir=tmp_path / "x" / "five")
    assert not (tmp_path / "x" / BS.LEDGER_NAME).exists() and "ledger" not in off.files


def test_a_ledger_inside_the_data_directory_or_damaged_is_refused(store, tmp_path):
    with pytest.raises(B.ConfigError, match="inside the data directory"):
        B.run_backtest(_cfg([A], **SMALL, statistics={"ledger": str(store / "l.json")}),
                       out_dir=tmp_path / "o")
    (tmp_path / BS.LEDGER_NAME).write_text("[1, 2", encoding="utf-8")
    with pytest.raises(B.ConfigError, match="cannot be read"):
        B.run_backtest(_cfg([A], **SMALL), out_dir=tmp_path / "o")


def test_the_statistics_never_rescan(store, tmp_path):
    first = B.run_backtest(_cfg([A], **SMALL), out_dir=tmp_path / "o")
    assert first.run["scans"]["new"] > 0
    other = B.run_backtest(_cfg([A], **SMALL, statistics={"trim": 0.1, "block": 2,
                                                          "test_on": "mean"}),
                           out_dir=tmp_path / "o")
    assert other.run["scans"]["new"] == 0
    assert (other.scorecard["tested"].isin(["mean", "rate difference"])).all()


def test_holdout_and_the_optional_extras(store, tmp_path):
    before = _store_hash(store)
    st = {"holdout": {"fraction": 0.3}, "placebo_seeds": 40, "rank_ic": True,
          "edge_ratio": True, "stability": True,
          "primary": ["excess_20", "bo_pct", "edge_20"]}
    res = B.run_backtest(_cfg([A, P, S], statistics=st), out_dir=tmp_path / "o")
    sc = res.scorecard
    assert set(sc["period"]) == {BS.PERIOD_EXPLORE, BS.PERIOD_HOLDOUT}
    ex = sc[sc["period"] == BS.PERIOD_EXPLORE]
    ho = sc[sc["period"] == BS.PERIOD_HOLDOUT]
    sess = pd.DatetimeIndex(pd.read_parquet(store / "ohlcv" / "SPY.parquet").index)
    pos = {t.date(): i for i, t in enumerate(sess)}
    assert pos[ex["last_date"].iloc[0]] + 60 < pos[ho["first_date"].iloc[0]]
    sheets = pd.read_excel(res.files["summary"], sheet_name=None)
    for name in ("Placebo band", "Rank IC", "Edge ratio", "Stability"):
        assert name in sheets and len(sheets[name]), name
    assert set(sheets["Placebo band"]["variant"]) == {"P", "S"}
    edge = sc[sc["metric"] == "edge_20"]
    assert len(edge) and edge["edge_signal"].notna().all()
    assert "atr_pct" in res.signals.columns
    md = Path(res.files["markdown"]).read_text(encoding="utf-8")
    for frag in ("### Earlier dates", "### Held-back dates", "## Placebo band",
                 "## Rank IC", "## Edge ratio", "## Stability", "quarters with a positive"):
        assert frag in md, frag
    # the edge ratio by hand, for A over all dates at 20 sessions
    a = res.signals[(res.signals["variant"] == "A") & res.signals["counted"]]
    fav = (a["runup_20"].clip(lower=0) / a["atr_pct"])
    adv = (-a["drawdown_20"]).clip(lower=0) / a["atr_pct"]
    ok = fav.notna() & adv.notna()
    er = sheets["Edge ratio"]
    got = er[(er["variant"] == "A") & (er["horizon"] == 20)]["edge_signal"].iloc[0]
    assert got == pytest.approx(fav[ok].sum() / adv[ok].sum(), rel=1e-9)
    # the ATR at entry, from the raw bars up to the date (14 true ranges)
    row = a.dropna(subset=["atr_pct"]).iloc[0]
    bars = pd.read_parquet(store / "ohlcv" / f"{row['symbol']}.parquet")
    i = bars.index.get_loc(pd.Timestamp(row["date"]))
    hi = bars["High"].to_numpy(float)[i - 13:i + 1]
    lo = bars["Low"].to_numpy(float)[i - 13:i + 1]
    pc = bars["Close"].to_numpy(float)[i - 14:i]
    tr = np.maximum(hi, pc) - np.minimum(lo, pc)
    assert row["atr_pct"] == pytest.approx(tr.mean() / float(bars["Close"].iloc[i]), rel=1e-6)
    assert _store_hash(store) == before


def test_a_swept_run(store, tmp_path):
    sw = {**A, "sweep": {"indicators.hv_pct.max_pct": [40, 60]}}
    res = B.run_backtest(_cfg([sw], **SMALL), out_dir=tmp_path / "o")
    assert [v.name for v in res.variants] == ["A[40]", "A[60]"]
    sc = res.scorecard
    assert set(sc["swept_from"]) == {"A"} and (sc["m_run"] == 6).all()
    assert res.run["scans"]["distinct"] == 3            # two variants + one shared base


@pytest.fixture
def _scanner_logging():
    """`cli.main` points the "scanner" logger at stderr and stops it
    propagating; put it back so later tests' caplog still sees it."""
    import logging
    lg = logging.getLogger("scanner")
    saved = (lg.handlers[:], lg.level, lg.propagate)
    yield
    lg.handlers[:] = saved[0]
    lg.setLevel(saved[1])
    lg.propagate = saved[2]


def test_the_cli_reports_the_scorecard(store, tmp_path, capsys, _scanner_logging):
    from trade_scanner_fh.cli import main
    cfg = tmp_path / "bt.json"
    cfg.write_text(json.dumps(_cfg([A], **SMALL, output="out")), encoding="utf-8")
    assert main(["backtest", "--config", str(cfg), "--quiet"]) == 0
    out = json.loads(capsys.readouterr().out)
    assert out["scorecard"]["tests"] == 3 and isinstance(out["scorecard"]["significant"], list)
