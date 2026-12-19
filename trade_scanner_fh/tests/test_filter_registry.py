"""The declarative filter registry (v9.0.0 Phase 1).

* drift guard — every family is in the registry and every registry entry is
  complete: a panel row, its columns in RESULT_COLUMNS, a funnel stage AND a
  display-only mirror (or a recorded reason it has none), and a test;
* invariant 7 by construction — for every family, a value the funnel stage
  would reject is exactly a value the display-only flag paints red;
* compatibility — every v8.2.0 `ScanParams` field still exists with the same
  type and default, and the generated pieces keep their v8.2.0 order.
"""
from __future__ import annotations

import dataclasses
import json
import math
import random
import zlib
import re
from datetime import date
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from trade_scanner_fh import scanner as S
from trade_scanner_fh.filters import registry as R
from trade_scanner_fh.filters.spec import Check

TESTS = Path(__file__).resolve().parent

# Families with no funnel stage of their own, and why.
NO_STAGE = {"top_pct": "population-level; applied by run_scan after every stage"}
# Families with a stage but no display-only mirror, and why.
NO_FLAG = {"min_price": "its value is `price`, always shown; no display-only form"}


# ─────────────────────────────────────────────────────────────────────────
# v8.2.0 ScanParams, frozen (name, type, default). A field may be ADDED by a
# later family; none of these may disappear or change.
# ─────────────────────────────────────────────────────────────────────────

V820_FIELDS = json.loads((TESTS / "fixtures" / "scanparams_v820.json").read_text())


def _field_sig(f) -> list:
    if f.default is not dataclasses.MISSING:
        dv = repr(f.default)
    else:
        dv = f"<factory {getattr(f.default_factory, '__name__', '?')}>"
    return [f.name, str(f.type), dv]


def test_every_v820_scanparams_field_survives_with_its_type_and_default():
    now = {f.name: _field_sig(f) for f in dataclasses.fields(S.ScanParams)}
    for name, typ, dv in V820_FIELDS:
        assert name in now, f"{name} disappeared from ScanParams"
        assert now[name] == [name, typ, dv], f"{name} changed: {now[name]}"


def test_v820_fields_keep_their_order():
    names = [f.name for f in dataclasses.fields(S.ScanParams)]
    v820 = [n for n, _t, _d in V820_FIELDS]
    assert [n for n in names if n in set(v820)] == v820


def test_scanparams_is_a_plain_importable_dataclass():
    import pickle
    p = S.ScanParams(sti_threshold=1.2)
    assert S.ScanParams.__module__ == "trade_scanner_fh.scanner"
    assert pickle.loads(pickle.dumps(p)) == p
    assert dataclasses.replace(p, sti_threshold=1.3).sti_threshold == 1.3
    assert S.ScanParams().end_date == date.today()
    assert S.ScanParams().finviz_filters == {}
    assert S.ScanParams().finviz_filters is not S.ScanParams().finviz_filters


# ─────────────────────────────────────────────────────────────────────────
# Drift guard
# ─────────────────────────────────────────────────────────────────────────

def _family_prefixes_in_scanparams() -> set:
    names = {f.name for f in dataclasses.fields(S.ScanParams)}
    out = set()
    for n in names:
        if n.endswith("_enabled") and "_period_" not in n:
            out.add(n[: -len("_enabled")])
    return out


def test_no_family_exists_outside_the_registry():
    assert _family_prefixes_in_scanparams() == {s.prefix for s in R.STANDARD_SPECS}


def test_every_registry_entry_has_a_panel_row_and_vice_versa(_qapp):
    from trade_scanner_fh.gui.widgets import IndicatorPanel
    panel = IndicatorPanel()
    assert set(panel.rows) == set(R.REGISTRY)
    # ...in the registry's panel order
    layout_rows = [it[1].key for it in R.panel_layout() if it[0] == "row"]
    assert list(panel.rows) == layout_rows


def test_every_declared_column_is_in_result_columns_and_vice_versa():
    from trade_scanner_fh.gui import widgets as W
    keys = [k for _h, k, _f in W.RESULT_COLUMNS]
    assert len(keys) == len(set(keys)), "duplicate RESULT_COLUMNS key"
    declared = set(R.declared_columns()) | {k for _h, k, _f in R.finviz.result_columns()}
    assert set(keys) == declared
    for spec in R.STANDARD_SPECS:
        for col in spec.columns:
            assert col.key in keys, (spec.key, col.key)


def test_every_family_has_a_stage_and_a_display_only_mirror():
    for spec in R.STANDARD_SPECS:
        has_stage = bool(spec.checks) or spec.stage_hook is not None
        if spec.key in NO_STAGE:
            assert not has_stage
            continue
        assert has_stage, f"{spec.key}: no funnel stage and no recorded reason"
        has_flag = (spec.flag_hook is not None
                    or any(c.flag for c in spec.checks))
        if spec.key in NO_FLAG:
            assert not has_flag
            continue
        assert has_flag, f"{spec.key}: stage without a display-only mirror"
        if spec.stage_hook is not None:
            assert spec.flag_hook is not None, f"{spec.key}: hooked stage, no hooked flag"


def test_every_family_is_exercised_by_some_test():
    corpus = "\n".join(p.read_text(encoding="utf-8", errors="ignore")
                       for p in TESTS.glob("test_*.py")
                       if p.name != Path(__file__).name)
    for spec in R.STANDARD_SPECS:
        assert (f"{spec.prefix}_enabled" in corpus
                or f'"{spec.key}"' in corpus
                or f"'{spec.key}'" in corpus), f"no test mentions {spec.key}"


def test_pinned_orders_name_only_registered_keys():
    keys = set(R.REGISTRY)
    for name, seq in (("PANEL_ORDER", R.PANEL_ORDER), ("COMPUTE_ORDER", R.COMPUTE_ORDER),
                      ("STAGE_ORDER", R.STAGE_ORDER)):
        for k in seq:
            assert k.startswith("@") or k in keys, f"{name}: {k} is not a family"
    for item in R.FIELD_LAYOUT:
        if isinstance(item, str):
            assert item in keys
    assert set(R.COLUMN_ORDER) <= set(R.declared_columns())
    # every stage-bearing family is placed exactly once
    stage_keys = [k for k in R.stage_order() if not k.startswith("@")]
    assert len(stage_keys) == len(set(stage_keys))


def test_compute_order_covers_every_computing_family_once():
    order = [k for k in R.compute_order() if not k.startswith("@")]
    computing = [s.key for s in R.STANDARD_SPECS if s.compute is not None]
    assert sorted(order) == sorted(computing)
    grouped = {"@" + s.compute_group for s in R.STANDARD_SPECS if s.compute_group}
    # v9.0.0 Phase 5: a LATE group runs in the funnel, not the per-ticker loop.
    late = set(R.LATE_COMPUTE)
    assert grouped - late <= set(R.compute_order())
    assert not late & set(R.compute_order())
    assert late <= grouped
    for g in late:
        assert {s.compute_group for s in R.late_specs(g)} == {g[1:]}
    assert set(R.GROUP_COMPUTE) == {k for k in R.compute_order() if k.startswith("@")}


def test_param_fields_and_panel_controls_agree_with_build_scan_params(_qapp):
    """Every Param with a field round-trips panel -> ScanParams unchanged."""
    from trade_scanner_fh.gui.widgets import IndicatorPanel
    panel = IndicatorPanel()
    p = panel.build_scan_params(date(2026, 1, 2), date(2026, 11, 6))
    for spec in R.STANDARD_SPECS:
        row = panel.rows[spec.key]
        assert getattr(p, spec.enabled_attr) == row.is_enabled()
        for prm in spec.params:
            if prm.field:
                assert getattr(p, prm.field) == prm.to_field(row.value(prm.name)), (
                    spec.key, prm.name)


def test_describe_lists_every_entry_and_is_json():
    d = R.describe()
    assert {e["key"] for e in d} == set(R.REGISTRY)
    json.dumps(d)
    fv = [e for e in d if e["kind"] == "finviz"]
    assert fv and all(e["point_in_time"] is False for e in fv)
    # v9.0.0 Phase 6: a family is NOT point-in-time exactly when it reads the
    # finviz snapshot (no history kept) — a future snapshot-backed family
    # cannot slip in flagged point-in-time, and no other family is flagged
    # current-only. Phases 8 and 9 rely on the flag.
    # v9.0.0 Phase 11: and the classification families, which hold TODAY's
    # sector / industry (finviz, the sector map, the owner's overrides).
    # v9.3.0 (BUG-9.2.0-03): and the hindsight families (days until the NEXT
    # report: right only at the latest End).
    from trade_scanner_fh.filters.spec import NEEDS_SNAPSHOT
    classification = {"sector", "industry"}
    hindsight = {"days_until_er", "days_until_er_max"}
    for e in d:
        assert (e["point_in_time"] is False) == (
            NEEDS_SNAPSHOT in e["needs"] or e["key"] in classification
            or e["key"] in hindsight), e["key"]
        assert e["hindsight"] == (e["key"] in hindsight), e["key"]
    assert sorted(e["key"] for e in d if e["kind"] == "standard"
                  and not e["point_in_time"]) == sorted(
        ["fcf_ni_proxy", "sector", "industry", "days_until_er", "days_until_er_max"])
    assert set(R.non_point_in_time_keys()) == {
        e["key"] for e in d if not e["point_in_time"]}


# ─────────────────────────────────────────────────────────────────────────
# Invariant 7, by construction: stage rejects  <=>  flag paints red
# ─────────────────────────────────────────────────────────────────────────

def _params_for(spec, *, display: bool, **over):
    p = S.ScanParams()
    for s2 in R.STANDARD_SPECS:        # everything off, so only `spec` acts
        setattr(p, s2.enabled_attr, False)
        if s2.display_only_supported:
            setattr(p, s2.display_attr, False)
    setattr(p, spec.enabled_attr, not display)
    if spec.display_only_supported:
        setattr(p, spec.display_attr, display)
    for k, v in over.items():
        setattr(p, k, v)
    return p


def _probe_columns(spec, p) -> list:
    if spec.key in ("sma1", "sma2"):
        return [f"sma{getattr(p, spec.prefix + '_period')}"]
    if spec.key == "days_since_er":
        return ["days_since_er"]
    if spec.key in ("days_until_er", "days_until_er_max"):
        return ["days_until_er"]
    if spec.key == "range_stair":        # v9.0.0: verdict + short range
        return ["range_stair", "range_stair_short_pct"]
    if spec.stage_hook is not None:      # current-quarter families
        return [spec.key]
    return [c.col(p) for c in spec.checks]


_HOOKED_OR_CHECKED = [s for s in R.STANDARD_SPECS
                      if s.key not in NO_STAGE and s.key not in NO_FLAG]


@pytest.mark.parametrize("spec", _HOOKED_OR_CHECKED, ids=lambda s: s.key)
def test_stage_and_display_flag_agree_on_every_value(spec):
    # A fixed seed: hash() is salted per run, and 1 salt in 60 drew no passing
    # value for days_until_er_max.
    rng = random.Random(zlib.crc32(spec.key.encode()))
    flagged_any = rejected_any = 0
    for trial in range(60):
        over = {}
        if spec.key in ("sector", "industry"):      # v9.0.0 Phase 11: a name list
            names = "sectors" if spec.key == "sector" else "industries"
            over = {f"{spec.key}_{names}": ("Technology", "Energy"),
                    f"{spec.key}_match": rng.choice(["include", "exclude"]),
                    f"{spec.key}_keep_unknown": rng.random() < 0.5}
        pf = _params_for(spec, display=False, **over)
        pd_ = _params_for(spec, display=True, **over)
        cols = _probe_columns(spec, pf)
        # values straddling every threshold the family reads
        row = {"symbol": "T", "close": 100.0, "price": 100.0}
        for c in cols:
            if spec.key in ("sma1", "sma2"):
                row[c] = rng.choice([50.0, 99.9, 100.0, 100.1, 150.0])
            elif c == "range_stair":
                row[c] = rng.choice([True, False])
            elif spec.key in ("sector", "industry"):
                row[c] = rng.choice(["Technology", "energy", "Utilities", None, ""])
            elif c == "range_stair_short_pct":
                row[c] = pf.range_stair_max_short + rng.choice([-10.0, -0.01, 0.0, 0.01, 10.0])
            else:
                base = [getattr(pf, f) for f in
                        {chk.lo for chk in spec.checks if chk.lo}
                        | {chk.hi for chk in spec.checks if chk.hi}] or [0.0, 5.0, 90.0]
                t = rng.choice(base)
                row[c] = float(t) + rng.choice([-10.0, -0.01, 0.0, 0.01, 10.0])
        df = pd.DataFrame([row])
        stages = R.build_stages(pf)
        assert stages, f"{spec.key}: Filter mode built no stage"
        keep = pd.Series(True, index=df.index)
        for _name, fn in stages:
            keep &= fn(df).fillna(False).astype(bool)
        rejected = not bool(keep.iloc[0])
        flags = R.display_only_fails(pd_, row)
        flagged = any(flags.get(c) for c in cols)
        assert rejected == flagged, (spec.key, row, stages[0][0], flags)
        flagged_any += flagged
        rejected_any += rejected
    assert flagged_any and rejected_any < 60, f"{spec.key}: probe never discriminated"


def test_a_display_only_family_builds_no_stage():
    for spec in R.STANDARD_SPECS:
        if not spec.display_only_supported:
            continue
        p = _params_for(spec, display=True)
        assert R.build_stages(p) == [], spec.key


def test_scanner_entry_points_delegate_to_the_registry():
    p = S.ScanParams(sti_enabled=True, adr_display_only=True)
    assert [n for n, _f in S._build_filter_stages(p)] == [n for n, _f in R.build_stages(p)]
    row = {"adr_pct": 1.0, "sti": 2.0}
    assert S._compute_display_only_fails(p, row) == R.display_only_fails(p, row)
    assert p.max_trailing_bars() == R.max_trailing_bars(p)


# ─────────────────────────────────────────────────────────────────────────
# v8.2.0 order, frozen: result columns, panel rows / sections, funnel stages
# ─────────────────────────────────────────────────────────────────────────

V820_LAYOUT = json.loads((TESTS / "fixtures" / "layout_v820.json").read_text())


def test_v820_result_columns_keep_their_headers_and_order():
    from trade_scanner_fh.gui import widgets as W
    now = [[h, k] for h, k, _f in W.RESULT_COLUMNS]
    v820 = V820_LAYOUT["result_columns"]
    keys = {k for _h, k in v820}
    assert [c for c in now if c[1] in keys] == v820


def test_v820_panel_rows_and_sections_keep_their_order(_qapp):
    from trade_scanner_fh.gui.widgets import IndicatorPanel
    panel = IndicatorPanel()
    v820 = V820_LAYOUT["panel_rows"]
    assert [k for k in panel.rows if k in set(v820)] == v820
    # v8.2.0 captions: the Filter / Display column header, then every section
    # label and collapsible button (button text carries the ▸ arrow).
    titles = [it[2].lstrip("▸ ").strip() for it in V820_LAYOUT["panel_layout"]
              if it[0] in ("label", "collapsible")]
    got = [it[1] for it in R.panel_layout() if it[0] in ("section", "collapsible")]
    # v9.0.0 Phase 5 added one collapsible sub-section (inside Earnings
    # Filters); every v8.2.0 caption keeps its order around it.
    v9_titles = {"Analyst Estimate Revisions",
                 "Sector / Industry"}                   # v9.0.0 Phase 11
    assert [t for t in titles if t not in ("Filter", "Display")] == [
        t for t in got if t not in v9_titles]
    assert v9_titles <= set(got)


def test_funnel_order_matches_v820_with_every_family_filtering():
    p = S.ScanParams()
    for spec in R.STANDARD_SPECS:
        setattr(p, spec.enabled_attr, True)
        if spec.display_only_supported:
            setattr(p, spec.display_attr, False)
    for spec in R.STANDARD_SPECS:     # beats would suppress the current-quarter stages
        if spec.key in ("consec_eps_beats", "consec_rev_beats"):
            setattr(p, spec.enabled_attr, False)
    names = [n for n, _f in R.build_stages(p)]
    expect_prefixes = [
        "Min Price", "Avg Volume", "Dollar Vol", "Above 200 SMA", "Above 50 SMA",
        "Stockbee TI", "Within", "% Gain", "Consec Gaps >=", "Consec Gaps Down",
        "Current Gap", "Max Gap >=", "Max Neg Gap", "Surge", "ADR%", "$ADR", "ATR $",
        "BBW", "ATR Ratio", "HV ", "Yang-Zhang", "ATR%", "HV Rank", "HV Pctile",
        "Price Z", "Beta (calc)", "Vol Dry-Up", "RVOL", "RS S&P", "RS NASDAQ",
        "RS Sector", "Days Since ER", "Days Until ER >=", "Days Until ER <=",
        "Reported EPS", "Surprise EPS $", "Surprise EPS %", "Reported Rev",
        "Surprise Rev $", "Surprise Rev %", "YoY EPS %", "YoY Rev %",
        "Consec YoY EPS Growth", "Consec YoY Rev Growth", "Accel EPS Surp",
        "Accel Rev Surp", "Accel YoY EPS", "Accel YoY Rev",
        # v9.0.0 Phase 3: after every v8.2.0 stage (before Period Avg / Max)
        "ADX(", "Range% (", "Range Stair ", "Base Pos (", "BBW Pctile (",
        "U/D Vol (", "RS Line within", "ER Reaction (",
        "EPS-Price Div (", "Rev-Price Div (", "SUE EPS (", "SUE Rev (",
        "EPS Beats >=", "Rev Beats >=",
        # v9.0.0 Phase 5
        "EPS Rev FY (", "EPS Rev NQ (", "Sales Rev FY (", "Sales Rev NQ (",
        "Fwd P/E ratio (",
        # v9.0.0 Phase 6
        "FCF/NI Proxy (current) >=",
    ]
    assert len(names) == len(expect_prefixes), names
    for got, want in zip(names, expect_prefixes):
        assert got.startswith(want), (got, want)


# ─────────────────────────────────────────────────────────────────────────
# v8.2.0 parity on seeded random configurations (fixture produced by the
# REAL v8.2.0 code: stage names, max_trailing_bars, display-only flags)
# ─────────────────────────────────────────────────────────────────────────

V820_FUNNEL = json.loads((TESTS / "fixtures" / "funnel_v820.json").read_text())


def _unclean(v):
    return float("nan") if v == "NaN" else v


@pytest.mark.parametrize("i", range(len(V820_FUNNEL)))
def test_funnel_trailing_bars_and_flags_match_v820(i):
    case = V820_FUNNEL[i]
    p = S.ScanParams(**case["overrides"])
    assert [n for n, _f in S._build_filter_stages(p)] == case["stages"]
    assert p.max_trailing_bars() == case["max_trailing_bars"]
    for r in case["rows"]:
        row = {k: _unclean(v) for k, v in r["row"].items()}
        assert sorted(S._compute_display_only_fails(p, row)) == r["fails"], row
