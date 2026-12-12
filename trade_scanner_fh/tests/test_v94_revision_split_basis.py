"""9.4.0: EPS revisions across a whole-number FORWARD split are put on one
basis instead of being blanked (owner decision 2026-12-11).

finviz restates a series only partly after a split — from about a year before
the ex-date, with stray unrestated days (NFLX 2025FY: x0.1 on 2024-11-18,
then back and forth) — and its stored `price` is on today's basis for every
record, so the price can't say which basis a mean is on. The mean's own jump
can: a consecutive change within 3% of the split's ratio, inside the split's
window, is a basis flip. Reverse splits, 3-for-2s, spin-offs and the forward
P/E keep the guard.
"""
from __future__ import annotations

import time

import numpy as np
import pandas as pd
import pytest

from trade_scanner_fh import data_engine
from trade_scanner_fh import revisions_metrics as RM
from trade_scanner_fh import revisions_store as RS
from trade_scanner_fh import scanner as S
from trade_scanner_fh.filters import revisions as FR

from .test_v9_revisions import FETCHED, T, _bars, _day, _params, _rec, _tr

KW = dict(base=0.05, max_fetch_age=10 ** 6, max_record_age=45, per_share=True)
EX = "2025-11-17"
FWD10 = ((_day(EX), 10.0),)


def _nflx_like(stray=("2025-02-19", "2025-03-12"), boundary="2024-11-18"):
    """Daily FY records; true mean on today's basis 2.30 -> rising; finviz's
    stored value x10 before the restatement boundary and on stray days."""
    days = pd.date_range("2024-09-01", "2025-06-30", freq="D")
    recs, truth = [], {}
    for i, d in enumerate(days):
        true = 2.30 + 0.0005 * i
        stored = true * 10 if (d < T(boundary) or d.strftime("%Y-%m-%d") in stray) else true
        recs.append(_rec("2025FY", "E", d.strftime("%Y-%m-%d"), 1, round(stored, 6)))
        truth[_day(d)] = true
    return recs, truth


def _true_pct(truth, end, window):
    e, t = _day(end), _day(end) - window
    m1 = truth[max(k for k in truth if k <= e)]
    m0 = truth[max(k for k in truth if k <= t)]
    return (m1 - m0) / m0 * 100


def test_flips_are_undone_onto_the_newest_records_basis():
    recs, truth = _nflx_like()
    tr = RM.normalise_forward_splits(_tr(recs), FWD10)
    s = tr.of("E", True)[0]
    want = np.array([truth[int(d)] for d in s.days])
    assert np.allclose(s.mean, want, rtol=1e-6)
    assert len(s.ambiguous) == 0


@pytest.mark.parametrize("end", ["2024-12-15", "2025-03-01", "2025-03-20", "2025-06-01"])
def test_revision_across_the_boundary_is_the_true_one(end):
    recs, truth = _nflx_like()
    raw = _tr(recs)
    norm = RM.normalise_forward_splits(raw, FWD10)
    r = RM.revision(norm, "E", True, _day(end), 60, **KW)
    assert r.reason is None
    assert r.pct == pytest.approx(_true_pct(truth, end, 60), abs=1e-6)
    # Today's guard blanks it (the split lies within End + 372 days) ...
    assert RM.revision(raw, "E", True, _day(end), 60, split_days=np.array([_day(EX)]),
                       **KW).reason == RM.NA_SPLIT
    # ... and without the guard the raw series is wildly wrong somewhere.
    if end == "2024-12-15":
        assert RM.revision(raw, "E", True, _day(end), 60, **KW).pct < -80


def test_a_jump_near_but_not_on_the_ratio_is_ambiguous():
    recs = [_rec("2025FY", "E", "2024-10-01", 1, 23.0),
            _rec("2025FY", "E", "2024-11-18", 1, 2.09),     # x0.0909 = 1/10 x 0.91
            _rec("2025FY", "E", "2025-01-15", 1, 2.10)]
    tr = RM.normalise_forward_splits(_tr(recs), FWD10)
    s = tr.of("E", True)[0]
    assert list(s.ambiguous) == [_day("2024-11-18")]
    assert RM.revision(tr, "E", True, _day("2024-12-01"), 60, **KW).reason == RM.NA_SPLIT
    # A window after the jump is a value.
    assert RM.revision(tr, "E", True, _day("2025-01-20"), 30, **KW).reason is None


def test_a_jump_outside_the_window_is_left_alone():
    recs = [_rec("2024FY", "E", "2024-01-02", 1, 20.0), _rec("2024FY", "E", "2024-02-01", 1, 2.0)]
    tr = RM.normalise_forward_splits(_tr(recs), FWD10)      # ex 2025-11-17: > 400 days later
    assert list(tr.of("E", True)[0].mean) == [20.0, 2.0]


def test_a_real_revision_near_a_2_for_1_is_not_a_flip():
    # +35% is not within 3% of x2 / x0.5: kept as a real revision.
    recs = [_rec("2026FY", "E", "2026-08-01", 1, 2.0), _rec("2026FY", "E", "2026-09-01", 1, 2.7)]
    tr = RM.normalise_forward_splits(_tr(recs), ((_day("2026-09-15"), 2.0),))
    assert list(tr.of("E", True)[0].mean) == [2.0, 2.7]


def test_sales_and_tickers_without_forward_splits_are_untouched():
    recs, _ = _nflx_like()
    recs += [_rec("2025FY", "S", "2024-10-01", 1, 39000.0), _rec("2025FY", "S", "2024-11-18", 1, 3900.0)]
    tr = _tr(recs)
    norm = RM.normalise_forward_splits(tr, FWD10)
    assert norm.of("S", True)[0] is tr.of("S", True)[0]
    assert RM.normalise_forward_splits(tr, ()) is tr


def test_the_base_applies_on_todays_basis():
    # Pre-split 0.30 (x10 basis) -> restated 0.03: on today's basis the mean
    # then is 0.03, below the 0.05 base -> N/A, as for a never-split ticker.
    recs = [_rec("2025FY", "E", "2024-10-01", 1, 0.30), _rec("2025FY", "E", "2024-11-18", 1, 0.03),
            _rec("2025FY", "E", "2024-12-20", 1, 0.031)]
    tr = RM.normalise_forward_splits(_tr(recs), FWD10)
    assert RM.revision(tr, "E", True, _day("2024-12-20"), 60, **KW).reason == RM.NA_BASE


def test_split_basis_sorts_the_events(fake_scan_cache):
    events = (("2023-03-01", 0.1), ("2024-05-01", 1.5), ("2024-08-01", 1.327),
              ("2025-06-02", 2.0), ("2026-09-15", 10.0))
    _bars(splits=events).to_parquet(fake_scan_cache / "ohlcv" / "MIX.parquet")
    RM.clear_cache()
    b = RM.split_basis("MIX")
    assert b.forward == ((_day("2025-06-02"), 2.0), (_day("2026-09-15"), 10.0))
    assert list(b.guard_days) == [_day("2023-03-01"), _day("2024-05-01"), _day("2024-08-01")]
    assert data_engine.split_event_ratios("MIX")[1] == (T("2024-05-01"), 1.5)
    assert RM.split_basis("NOFILE").forward == ()


@pytest.fixture
def fwd_store(fake_scan_cache):
    RM.clear_cache()
    data_engine.clear_ohlcv_cache()
    flip = [_rec("2026FY", "E", "2026-08-01", 1, 4.0),     # unrestated (x2)
            _rec("2026FY", "E", "2026-09-10", 1, 2.0),     # restated: x0.5 flip
            _rec("2026FY", "E", "2026-11-03", 1, 2.2)]
    amb = [_rec("2026FY", "E", "2026-08-01", 1, 4.0),
           _rec("2026FY", "E", "2026-09-10", 1, 1.7),      # x0.425: near x0.5, not on it
           _rec("2026FY", "E", "2026-11-03", 1, 1.87)]
    for sym, splits, recs in (("FWD", (("2026-09-15", 2.0),), flip),
                              ("REV", (("2026-09-15", 0.5),), flip),
                              ("AMB", (("2026-09-15", 2.0),), amb)):
        _bars(splits=splits).to_parquet(fake_scan_cache / "ohlcv" / f"{sym}.parquet")
        RS.save(sym, RS.normalize_page(recs, fetched_at=FETCHED))
    yield fake_scan_cache
    RM.clear_cache()
    data_engine.clear_ohlcv_cache()


def test_a_scan_puts_a_forward_split_on_one_basis(fwd_store):
    d = S.run_scan(["FWD", "REV", "AMB"], _params("rev_eps_fy")).results_df.set_index("symbol")
    assert d.loc["FWD", "rev_eps_fy"] == pytest.approx(10.0)     # 2.0 -> 2.2 on today's basis
    assert d.loc["FWD", "_rev_eps_fy_basis"][-1] is None
    assert np.isnan(d.loc["REV", "rev_eps_fy"]) and d.loc["REV", "_rev_eps_fy_basis"][-1] == RM.NA_SPLIT
    assert np.isnan(d.loc["AMB", "rev_eps_fy"]) and d.loc["AMB", "_rev_eps_fy_basis"][-1] == RM.NA_SPLIT


def test_the_forward_pe_keeps_the_full_guard(fwd_store, monkeypatch):
    """The forward P/E still sees every corporate action, forward splits
    included (its price and mean don't share a basis rule); only EPS
    revisions drop the forward splits from their guard."""
    seen = {}
    real_fpe, real_rev = RM.forward_pe, RM.revision

    def spy_fpe(*a, **k):
        seen["fpe"] = k.get("split_days")
        return real_fpe(*a, **k)

    def spy_rev(*a, **k):
        seen["rev"] = k.get("split_days")
        return real_rev(*a, **k)
    monkeypatch.setattr(RM, "forward_pe", spy_fpe)
    monkeypatch.setattr(RM, "revision", spy_rev)
    S.run_scan(["FWD"], _params(FR.FWD_PE_KEY, "rev_eps_fy"))
    assert list(seen["fpe"]) == [_day("2026-09-15")]
    assert list(seen["rev"]) == []


def test_the_basis_follows_the_ohlcv_file(fwd_store):
    assert S.run_scan(["FWD"], _params("rev_eps_fy")).results_df["rev_eps_fy"].iloc[0] \
        == pytest.approx(10.0)
    time.sleep(0.02)
    # Now a 3-for-1 instead: the x0.5 step is no longer a flip (nor near one).
    _bars(splits=(("2026-09-15", 3.0),)).to_parquet(fwd_store / "ohlcv" / "FWD.parquet")
    data_engine.clear_ohlcv_cache()
    raw = S.run_scan(["FWD"], _params("rev_eps_fy")).results_df["rev_eps_fy"].iloc[0]
    assert raw == pytest.approx(-45.0)                              # 4.0 -> 2.2, no flip undone
