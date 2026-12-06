"""9.3.0 (logged gap c): custom lookback windows, for backtests above all.

A run spec's `window.lookback_days: N` is one more window: the N calendar days
ending at End, counted exactly as the fixed timeframes are (1M = 30 days),
labelled "ND". A backtest variant may use it instead of a timeframe, and its
window moves with each as-of date (point-in-time by construction). Sweeps can
vary it. In the window it shows as a Custom range of the same dates.
"""
from __future__ import annotations

from datetime import date

import pandas as pd
import pytest

from trade_scanner_fh import backtest as B, periods, runspec as R
from .test_v9_backtest import (  # noqa: F401  (fixtures + helpers)
    A_IND, DAYS, D0, _cfg, _revisions_on_this_store, store,
)

LATEST = date(2026, 11, 6)


def _spec(window, ind=None):
    return {"spec_version": 1, "window": window, "indicators": ind or A_IND}


# ── the spec ─────────────────────────────────────────────────────────────

@pytest.mark.parametrize("window,needle", [
    ({"lookback_days": 0}, "out of range"),
    ({"lookback_days": 1826}, "out of range"),
    ({"lookback_days": 4.5}, "whole number"),
    ({"lookback_days": 30, "custom_range": True}, "cannot be combined with window.custom_range"),
    ({"lookback_days": 30, "sequenced": {"start": "2026-01-01", "end": "latest", "n": 1,
                                         "unit": "months"}}, "cannot be combined with window.seq"),
])
def test_bad_lookbacks_are_named(window, needle):
    errors = R.validate({"spec_version": 1, "window": window})
    assert any(needle in e for e in errors), errors


def test_a_lookback_is_a_window_ending_at_end_counted_like_the_timeframes():
    res = R.resolve({"spec_version": 1, "window": {"lookback_days": 45,
                                                   "end": "2026-11-06"}}, latest=LATEST)
    assert res.labeled_tfs == [("45D", periods.window_start(date(2026, 11, 6), 45),
                                date(2026, 11, 6))]
    both = R.resolve({"spec_version": 1, "window": {"timeframes": ["1M"], "lookback_days": 30,
                                                    "end": "2026-11-06"}}, latest=LATEST)
    (l1, s1, e1), (l2, s2, e2) = both.labeled_tfs
    assert (l1, l2) == ("1M", "30D") and (s1, e1) == (s2, e2), "30 days = 1M exactly"
    # A backdated End far before the default Start is fine (the lookback's own start).
    old = R.resolve({"spec_version": 1, "window": {"lookback_days": 20, "end": "2024-03-01"}},
                    latest=LATEST)
    assert old.labeled_tfs[0][2] == date(2024, 3, 1)


def test_the_resolved_spec_round_trips_and_omits_it_when_unset():
    res = R.resolve({"spec_version": 1, "window": {"lookback_days": 45}}, latest=LATEST)
    spec = R.spec_from_state(res.settings, res.rows)
    assert spec["window"]["lookback_days"] == 45
    assert R.resolve(spec, latest=LATEST).labeled_tfs == res.labeled_tfs
    plain = R.resolve({"spec_version": 1}, latest=LATEST)
    assert "lookback_days" not in R.spec_from_state(plain.settings, plain.rows)["window"]


def test_a_lookback_replaces_a_base_presets_custom_range():
    from trade_scanner_fh import panel_state
    st, rows = R.RunSettings(custom_range=True), panel_state.new_rows()
    R.apply_spec(st, rows, {"spec_version": 1, "window": {"lookback_days": 10}},
                 latest=LATEST)
    assert st.lookback_days == 10 and not st.custom_range and not st.sequenced_run


def test_describe_lists_it():
    w = R.describe()["sections"]["window"]["lookback_days"]
    assert w["type"] == f"int {R.LOOKBACK_MIN}..{R.LOOKBACK_MAX} or null"


# ── the backtest ─────────────────────────────────────────────────────────

def test_a_variant_may_use_a_lookback_instead_of_a_timeframe(store):
    cfg = _cfg([{"name": "L", "spec": _spec({"timeframes": [], "lookback_days": 45})},
                {"name": "M", "spec": _spec({"timeframes": ["1M"]})}])
    variants, _b = B.prepare_variants(cfg, B.settings_of(cfg), latest=DAYS[-1].date())
    by = {v.name: v for v in variants}
    assert by["L"].timeframe == "45D" and by["M"].timeframe == "1M"
    assert by["L"].spec["window"]["lookback_days"] == 45


def test_a_variant_with_two_windows_is_refused(store):
    cfg = _cfg([{"name": "X", "spec": _spec({"timeframes": ["1M"], "lookback_days": 45})}])
    with pytest.raises(B.ConfigError, match="exactly one window"):
        B.prepare_variants(cfg, B.settings_of(cfg), latest=DAYS[-1].date())


def test_the_lookback_moves_with_each_date_and_never_looks_ahead(store):
    v = B.Variant(name="L", description="", spec=B._canonical(
        *_resolved({"timeframes": [], "lookback_days": 45})), score_mode="spec",
        baseline=B.HARD_GATES, scored=False, timeframe="45D", include_etf=False,
        include_adr=True)
    for d in (D0, DAYS[400].date()):
        res = R.resolve(B._spec_at(v, d), latest=DAYS[-1].date())
        assert res.labeled_tfs == [("45D", periods.window_start(d, 45), d)]


def _resolved(window):
    res = R.resolve(_spec(window), latest=DAYS[-1].date())
    return res.settings, res.rows


def test_a_30_day_lookback_backtests_exactly_like_1m(store, tmp_path_factory):
    out = tmp_path_factory.mktemp("lb")
    res = B.run_backtest(_cfg([{"name": "M", "spec": _spec({"timeframes": ["1M"]})},
                               {"name": "L", "spec": _spec({"timeframes": [],
                                                            "lookback_days": 30})}]),
                         out_dir=out)
    sig = res.signals
    m = sig[sig["variant"] == "M"].drop(columns=["variant"]).reset_index(drop=True)
    lb = sig[sig["variant"] == "L"].drop(columns=["variant"]).reset_index(drop=True)
    assert len(m) > 0
    pd.testing.assert_frame_equal(m, lb, check_exact=True)


def test_a_sweep_can_vary_the_lookback(store):
    cfg = _cfg([{"name": "L", "spec": _spec({"timeframes": [], "lookback_days": 20}),
                 "sweep": {"window.lookback_days": [20, 45]}}])
    assert B.validate_config(cfg) == []
    names = [v["name"] for v in B.expand_sweeps(cfg)["variants"]]
    assert names == ["L[20]", "L[45]"]
