"""The filter registry: every family, the orderings v8.2.0 used, and the
generators the scanner and the GUI build themselves from.

Adding a family (v9.0.0 on): write one `FilterSpec` in the group module it
belongs to, one pure function in `indicators.py`, and tests. Nothing here
needs editing unless the new family must sit at a specific position: by
default a new family's panel row goes to the end of its section, its compute
step and funnel stage after every existing one (before the Period Avg / Max
stages), and its columns after every non-finviz column.

The pinned lists below exist because v8.2.0 used FIVE different orders —
panel, `ScanParams` field, per-ticker compute (which fixes the result frame's
column order), funnel, and results-table column — and a registry that
re-derived them would move things. They are data, kept in one place.
"""
from __future__ import annotations

import dataclasses
import logging
from datetime import date
from functools import lru_cache
from typing import Optional

from . import (
    earnings_block, earnings_current, earnings_dates, earnings_metrics,
    earnings_reaction, finviz, gaps, quality, quarter_series,
    relative_strength, revisions, sector, trend, volatility, volume,
)
from .formatting import _fmt_date
from .spec import BuildContext, Column, ComputeContext, ExtraField, FilterSpec

# ─────────────────────────────────────────────────────────────────────────
# The families
# ─────────────────────────────────────────────────────────────────────────

_GROUP_MODULES = (trend, gaps, volatility, volume, relative_strength,
                  earnings_dates, earnings_current, quarter_series,
                  earnings_reaction, earnings_metrics, revisions, quality,
                  sector)                                   # v9.0.0 Phase 11

STANDARD_SPECS: tuple = tuple(s for m in _GROUP_MODULES for s in m.SPECS)
FINVIZ_SPECS: tuple = finviz.field_specs()
ALL_SPECS: tuple = STANDARD_SPECS + FINVIZ_SPECS

REGISTRY: dict = {s.key: s for s in ALL_SPECS}
BY_PREFIX: dict = {s.prefix: s for s in STANDARD_SPECS}

if len(REGISTRY) != len(ALL_SPECS):                       # pragma: no cover
    raise RuntimeError("duplicate filter key in the registry")


def get(key: str) -> FilterSpec:
    return REGISTRY[key]


def specs(*, kind: Optional[str] = None, group: Optional[str] = None) -> list:
    return [s for s in ALL_SPECS
            if (kind is None or s.kind == kind) and (group is None or s.group == group)]


# ─────────────────────────────────────────────────────────────────────────
# Core columns and run-wide fields (no family owns them)
# ─────────────────────────────────────────────────────────────────────────

CORE_COLUMNS: tuple = (
    Column("symbol", "Ticker", str),
    # F2 watchlist diffing: "NEW" when absent from the previous run of the
    # same (preset, period) key.
    Column("chg", "Chg", lambda x: str(x) if x else ""),
    Column("close", "Close", lambda x: f"${x:.2f}"),
    Column("pct_gain", "% Gain", lambda x: f"{x:.1f}%"),
    Column("gain_start_date", "Gain Start", _fmt_date),
    # Post-split-anchored momentum: a DIFFERENT measurement, N/A unless a
    # split falls inside the scan window.
    Column("pct_gain_post_split", "% Gain P/S", lambda x: f"{x:.1f}%"),
    Column("post_split_start_date", "P/S Start", _fmt_date),
)

RUN_START = ExtraField("start_date", date, date(2025, 1, 1))
RUN_END = ExtraField("end_date", date, default_factory=date.today)
FINVIZ_FILTERS = ExtraField("finviz_filters", dict, default_factory=dict)
EARNINGS_DATES_ONLY = ExtraField("earnings_dates_only", bool, False)
EARNINGS_DATA_ONLY = ExtraField("earnings_data_only", bool, False)
MATCH_TOLERANCE = ExtraField("match_color_tolerance_days", int, 1)
# v9.0.0 (Phase 7): the composite score's settings (`scoring.ScoreConfig`
# as JSON). Empty = scoring off, so every v8.2.0 preset scans unchanged.
SCORE_CONFIG = ExtraField("score_config", dict, default_factory=dict)

_DEFERRED = object()     # FIELD_LAYOUT marker: every family's deferred tail

# ─────────────────────────────────────────────────────────────────────────
# Pinned v8.2.0 orderings
# ─────────────────────────────────────────────────────────────────────────

FIELD_LAYOUT: tuple = (
    RUN_START, RUN_END,
    "sma1", "sma2", "sti", "dist_high", "pct_gain", "top_pct", "consec_gaps",
    "current_gap", "consec_gaps_down", "max_gap", "max_neg_gap", "surge", "adr",
    "adr_dollar", "atr", "bbw", "atr_ratio", "hv", "yz", "atr_pct", "hv_rank",
    "hv_pct", "price_zscore", "beta_calc",
    FINVIZ_FILTERS,
    "vol_dryup", "min_price", "avg_vol", "dollar_vol", "rvol",
    "rs_market", "rs_nasdaq", "rs_sector",
    EARNINGS_DATES_ONLY, EARNINGS_DATA_ONLY, MATCH_TOLERANCE,
    "days_since_er", "days_until_er", "days_until_er_max",
    "reported_eps", "surprise_eps_dollar", "surprise_eps_pct", "reported_rev",
    "surprise_rev_dollar", "surprise_rev_pct", "yoy_eps_pct", "yoy_rev_pct",
    "consec_eps_beats", "consec_rev_beats", "consec_eps_growth",
    "consec_rev_growth", "accel_eps_surp", "accel_rev_surp", "accel_eps_yoy",
    "accel_rev_yoy",
    _DEFERRED,
    SCORE_CONFIG,
)

GROUP_EARNINGS_DATES = "@earnings_dates"
GROUP_EARNINGS_HISTORY = "@earnings_history"
# v9.0.0 (Phase 5): the estimate-revision families share one lazy per-ticker
# load, and it runs LATE: not in the per-ticker loop, but in the funnel, for
# the rows still alive when the first revision stage is reached (or for the
# final rows when the families are Display Only). Loading every covered
# ticker's history in the loop measured +15% on a breakout 3M scan; late it
# costs what the survivors cost (see `LATE_COMPUTE`).
GROUP_REVISIONS = "@revisions"
# v9.0.0 (Phase 6): the FCF/NI proxy reads two finviz snapshot fields the
# finviz join does not carry unless their rows are on; late for the same
# reason (only the survivors are looked up).
GROUP_QUALITY = "@quality"

COMPUTE_ORDER: tuple = (
    "sma1", "sma2", "sti", "dist_high", "consec_gaps", "consec_gaps_down",
    "current_gap", "max_gap", "max_neg_gap", "surge", "adr", "adr_dollar", "atr",
    "bbw", "hv", "yz", "atr_pct", "hv_rank", "hv_pct", "beta_calc",
    "price_zscore", "atr_ratio", "vol_dryup", "avg_vol", "dollar_vol", "rvol",
    "rs_market", "rs_nasdaq", "rs_sector",
    GROUP_EARNINGS_DATES, GROUP_EARNINGS_HISTORY,
)

STAGE_FINVIZ = "@finviz"
STAGE_PERIOD_STATS = "@period_stats"

STAGE_ORDER: tuple = (
    "min_price", "avg_vol", "dollar_vol", "sma1", "sma2", "sti", "dist_high",
    "pct_gain", "consec_gaps", "consec_gaps_down", "current_gap", "max_gap",
    "max_neg_gap", "surge", "adr", "adr_dollar", "atr", "bbw", "atr_ratio",
    STAGE_FINVIZ,
    "hv", "yz", "atr_pct", "hv_rank", "hv_pct", "price_zscore", "beta_calc",
    "vol_dryup", "rvol", "rs_market", "rs_nasdaq", "rs_sector",
    "days_since_er", "days_until_er", "days_until_er_max",
    "reported_eps", "surprise_eps_dollar", "surprise_eps_pct", "reported_rev",
    "surprise_rev_dollar", "surprise_rev_pct", "yoy_eps_pct", "yoy_rev_pct",
    "consec_eps_beats", "consec_rev_beats", "consec_eps_growth",
    "consec_rev_growth", "accel_eps_surp", "accel_rev_surp", "accel_eps_yoy",
    "accel_rev_yoy",
    STAGE_PERIOD_STATS,
)

COLUMN_ORDER: tuple = (
    "symbol",
    # v9.0.0 (Phase 7): Rank and Score straight after Ticker (owner
    # decision). Only a scored scan has them, so the v8.2.0 order is
    # unchanged.
    "score_rank", "score",
    "chg", "close", "pct_gain", "gain_start_date",
    "pct_gain_post_split", "post_split_start_date", "sti", "dist_high_pct",
    "adr_pct", "adr_dollar", "adr_stop", "atr", "atr_stop", "bbw", "atr_ratio",
    "hv", "yz_vol", "atr_pct", "hv_rank", "hv_pct", "price_zscore", "beta_calc",
    "consec_gaps", "up_gap_start_date", "consec_gaps_down",
    "down_gap_start_date", "current_gap_pct", "max_gap_pct", "max_gap_date",
    "max_neg_gap_pct", "min_gap_date", "surge_pct", "surge_start_date",
    "surge_window", "vol_dryup", "rvol", "avg_vol", "dollar_vol", "rs_market",
    "rs_market_post_split", "rs_nasdaq", "rs_sector", "days_since_er",
    "days_until_er",
    # v9.0.0: the Curr Est columns sit beside their Reported column (no
    # v8.2.0 frame has them, so the v8.2.0 order is unchanged).
    "reported_eps", "estimated_eps", "surprise_eps_dollar", "surprise_eps_pct",
    "yoy_eps_pct",
    "reported_rev", "estimated_rev", "surprise_rev_dollar", "surprise_rev_pct",
    "yoy_rev_pct",
    "last_report_date",
    *(f"consec_{side}_growth{suffix}" for side in ("eps", "rev")
      for suffix in ("", "_span", "_vals", "_start_date", "_end_date",
                     "_period_avg", "_period_max")),
    *(f"{p}{suffix}" for p in ("accel_eps_surp", "accel_rev_surp",
                               "accel_eps_yoy", "accel_rev_yoy")
      for suffix in ("_len", "_span", "_vals", "_start_date", "_end_date",
                     "_period_avg", "_period_max")),
)

SECTION_ORDER: tuple = (
    "Trend Filters", "Momentum / Prior Move", "Volatility Contraction",
    "Volume / Liquidity", "Volatility", "Earnings Filters",
    "Per-Quarter Earnings (Zacks)", "Consecutive YoY Growth",
    "Consecutive Accelerating Quarters", "Options", "Finviz Additional",
)

PANEL_ORDER: tuple = (
    "sma1", "sma2", "sti", "dist_high", "rs_market", "rs_nasdaq", "rs_sector",
    "pct_gain", "top_pct", "consec_gaps", "consec_gaps_down", "current_gap",
    "max_gap", "max_neg_gap", "surge", "adr", "adr_dollar", "atr",
    "bbw", "atr_ratio",
    "vol_dryup", "min_price", "avg_vol", "dollar_vol", "rvol",
    "hv", "yz", "atr_pct", "hv_rank", "hv_pct", "price_zscore",
    "days_since_er", "days_until_er", "days_until_er_max",
    "reported_eps", "surprise_eps_dollar", "surprise_eps_pct", "reported_rev",
    "surprise_rev_dollar", "surprise_rev_pct", "yoy_eps_pct", "yoy_rev_pct",
    "consec_eps_beats", "consec_rev_beats",
    "consec_eps_growth", "consec_rev_growth",
    "accel_eps_surp", "accel_rev_surp", "accel_eps_yoy", "accel_rev_yoy",
    "beta_calc",
)


def _ordered(pinned: tuple, extra: list) -> list:
    """`pinned` then any `extra` key not already in it, in declaration order."""
    seen = set(pinned)
    return list(pinned) + [k for k in extra if k not in seen]


# ─────────────────────────────────────────────────────────────────────────
# ScanParams
# ─────────────────────────────────────────────────────────────────────────

def scanparams_fields() -> list:
    """`[(name, annotation, default, default_factory)]` in v8.2.0 order."""
    layout = list(FIELD_LAYOUT)
    pinned = {x for x in layout if isinstance(x, str)}
    new = [s.key for s in STANDARD_SPECS if s.key not in pinned]
    i = layout.index(_DEFERRED)
    layout[i:i] = new
    out, seen = [], set()
    for item in layout:
        if isinstance(item, ExtraField):
            rows = [(item.name, item.annotation, item.default, item.default_factory)]
        elif item is _DEFERRED:
            rows = []
            for spec in STANDARD_SPECS:
                rows.extend(spec.deferred())
        else:
            rows = REGISTRY[item].own_fields()
        for name, ann, dflt, fac in rows:
            if name in seen:
                raise RuntimeError(f"ScanParams field {name!r} declared twice")
            seen.add(name)
            out.append((name, ann, dflt, fac))
    return out


def max_trailing_bars(p) -> int:
    """How many bars BEFORE start_date any indicator can read (see
    `ScanParams.max_trailing_bars`). The v8.2.0 classic lookbacks count
    unconditionally; every other family counts only when it will run."""
    bars = [1]
    for spec in STANDARD_SPECS:
        if spec.trailing is None:
            continue
        if spec.trailing_when_live and not spec.is_live(p):
            continue
        bars.append(spec.trailing(p))
    return max(bars)


# ─────────────────────────────────────────────────────────────────────────
# Per-ticker compute, funnel stages, display-only flags
# ─────────────────────────────────────────────────────────────────────────

def compute_family(key: str, ctx: ComputeContext) -> None:
    """Run one family's compute step if it is live (Filter or Display Only)."""
    spec = REGISTRY[key]
    if spec.compute is not None and spec.is_live(ctx.params):
        spec.compute(ctx)


GROUP_COMPUTE: dict = {
    GROUP_EARNINGS_DATES: earnings_dates.compute_group,
    GROUP_EARNINGS_HISTORY: earnings_block.compute_group,
}


def compute_group(name: str, ctx: ComputeContext) -> None:
    """Run a shared compute step (one block that serves several families)."""
    GROUP_COMPUTE[name](ctx)


# Shared groups computed after the per-ticker loop, on the funnel's survivors:
# name -> (hook, the families it fills). `scanner.run_scan` runs a live one
# right before the first of its stages, or after the last stage when its
# families are Display Only.
LATE_COMPUTE: dict = {
    GROUP_REVISIONS: (revisions.compute_group, revisions.SPECS),
    GROUP_QUALITY: (quality.compute_group, quality.SPECS),
}


def late_groups_live(params) -> list:
    return [name for name, (_hook, specs) in LATE_COMPUTE.items()
            if any(s.is_live(params) for s in specs)]


def late_specs(name: str) -> tuple:
    return LATE_COMPUTE[name][1]


def compute_late(name: str, ctx: ComputeContext) -> None:
    LATE_COMPUTE[name][0](ctx)


def late_stage_names(name: str, params) -> set:
    """The funnel stage names a late group's filtering families add."""
    bctx = BuildContext()
    return {n for s in late_specs(name) for n, _f in family_stages(s.key, params, bctx)}


@lru_cache(maxsize=1)
def compute_order() -> tuple:
    pinned = set(COMPUTE_ORDER)
    new = [s.key for s in STANDARD_SPECS
           if s.compute is not None and s.key not in pinned]
    out = list(COMPUTE_ORDER)
    i = out.index(GROUP_EARNINGS_DATES)
    out[i:i] = new
    return tuple(out)


def family_stages(key: str, params, bctx: BuildContext) -> list:
    """`[(stage name, mask fn)]` for one family (empty when it is not
    filtering)."""
    spec = REGISTRY[key]
    if spec.stage_hook is not None:
        return list(spec.stage_hook(params, bctx))
    if not spec.checks or not spec.is_filtering(params):
        return []
    return [(chk.label(params), chk.mask_fn(params)) for chk in spec.checks]


@lru_cache(maxsize=1)
def stage_order() -> tuple:
    pinned = set(STAGE_ORDER)
    new = [s.key for s in STANDARD_SPECS
           if (s.checks or s.stage_hook) and s.key not in pinned]
    # A late group's stages stay last (they read columns computed after the
    # funnel's other stages): a family added after them in the registry
    # (v9.0.0 Phase 11, Sector / Industry) goes before them.
    late = {s.key for name in LATE_COMPUTE for s in late_specs(name)}
    new = [k for k in new if k not in late] + [k for k in new if k in late]
    out = list(STAGE_ORDER)
    i = out.index(STAGE_PERIOD_STATS)
    out[i:i] = new
    return tuple(out)


def build_stages(params) -> list:
    """The whole funnel, in order."""
    bctx = BuildContext()
    stages = []
    for key in stage_order():
        if key == STAGE_FINVIZ:
            stages.extend(finviz.stages(params, bctx))
        elif key == STAGE_PERIOD_STATS:
            stages.extend(quarter_series.period_stats_stages(params, bctx))
        else:
            stages.extend(family_stages(key, params, bctx))
    return stages


def family_flags(key: str, params, row: dict, fails: dict) -> None:
    """Add one family's display-only fail flags for `row` to `fails`. The
    flag comes from the SAME declaration as the funnel stage."""
    spec = REGISTRY[key]
    if spec.flag_hook is not None:
        spec.flag_hook(params, row, fails)
        return
    for chk in spec.checks:
        chk.apply_flag(params, row, fails, spec.display_attr)


def display_only_fails(params, row: dict) -> dict:
    fails: dict = {}
    for spec in STANDARD_SPECS:
        family_flags(spec.key, params, row, fails)
    return fails


# ─────────────────────────────────────────────────────────────────────────
# Results-table columns, tooltips, hide types
# ─────────────────────────────────────────────────────────────────────────

def declared_columns() -> dict:
    from .. import scoring       # lazy: scoring imports filters.spec
    cols = {c.key: c for c in CORE_COLUMNS}
    for c in scoring.COLUMNS:
        cols[c.key] = c
    cols[earnings_current.LAST_REPORT_COLUMN.key] = earnings_current.LAST_REPORT_COLUMN
    for c in earnings_current.ESTIMATE_COLUMNS:
        cols[c.key] = c
    for spec in STANDARD_SPECS:
        for c in spec.columns:
            if c.key in cols:
                raise RuntimeError(f"column {c.key!r} declared twice")
            cols[c.key] = c
    return cols


def result_columns() -> list:
    """`[(header, key, formatter)]` — the table's static column list."""
    cols = declared_columns()
    keys = _ordered(COLUMN_ORDER, list(cols))
    out = [(cols[k].header, cols[k].key, cols[k].fmt) for k in keys]
    out.extend(finviz.result_columns())
    return out


def header_tooltips() -> dict:
    return {c.key: c.tooltip for c in declared_columns().values() if c.tooltip}


NOT_PIT_TIP = ("Current values, not point-in-time: a backdated scan sees today's "
               "values, and a backtest refuses this row unless allow_non_pit is set.")
# v9.3.0: the wording for a `hindsight` family (correct at the latest End).
HINDSIGHT_TIP = ("Hindsight, not point-in-time on a backdated scan: the next report "
                 "is the one that actually came next, which may not have been "
                 "announced by that End (correct at the latest End). A backtest "
                 "refuses this row unless allow_non_pit is set.")


def not_pit_tip(key) -> Optional[str]:
    """Why a family is not point-in-time, in one sentence (None when it is).
    `key` is a family key or its FilterSpec."""
    spec = key if isinstance(key, FilterSpec) else get(key)
    if spec.point_in_time:
        return None
    return HINDSIGHT_TIP if spec.hindsight else NOT_PIT_TIP


def row_tooltip(key: str, tips: Optional[dict] = None) -> str:
    """Hover help for a family's panel row (v9.0.0, Phase 12): what the
    family's first column with a header tooltip measures, then, for a family
    that is not point-in-time, why (`not_pit_tip`: today's values, or since
    v9.3.0 hindsight on a backdated scan). "" when there is
    nothing to add (the row's Filter and Display Only boxes keep their own)."""
    spec = get(key)
    tips = header_tooltips() if tips is None else tips
    parts = []
    for c in spec.columns:
        t = c.tooltip or tips.get(c.key)
        if t and t.strip():
            parts.append(t.strip())
            break
    if not spec.point_in_time and "not point-in-time" not in " ".join(parts):
        parts.append(not_pit_tip(key))
    return "\n\n".join(parts)


def export_headers() -> dict:
    """`{column key: export header}` for the columns whose export header
    differs from the table's (v9.0.0)."""
    return {c.key: c.export_header for c in declared_columns().values()
            if c.export_header}


def non_point_in_time_keys() -> list:
    """The families whose values are current, not as of the scan End (every
    snapshot-backed one). Phases 8 and 9 read this flag."""
    return [s.key for s in ALL_SPECS if not s.point_in_time]


def hindsight_keys() -> list:
    """v9.3.0: the families that are point-in-time only at the latest End
    (a subset of `non_point_in_time_keys`)."""
    return [s.key for s in ALL_SPECS if s.hindsight]


def family_of_column(key: str) -> Optional[str]:
    for spec in ALL_SPECS:
        if any(c.key == key for c in spec.columns):
            return spec.key
    return None


# ─────────────────────────────────────────────────────────────────────────
# Panel
# ─────────────────────────────────────────────────────────────────────────

def panel_layout() -> list:
    """`[("section", title) | ("row", spec, target_title or None) |
    ("collapsible", title)]` in panel order."""
    by_section: dict = {}
    for key in _ordered(PANEL_ORDER, [s.key for s in STANDARD_SPECS]):
        spec = REGISTRY[key]
        by_section.setdefault(spec.section, []).append(spec)
    for spec in FINVIZ_SPECS:
        by_section.setdefault(spec.section, []).append(spec)
    sections = _ordered(SECTION_ORDER, list(by_section))
    out = []
    for title in sections:
        out.append(("section", title))
        open_sub = None
        for spec in by_section.get(title, []):
            if spec.subsection != (open_sub or ""):
                if spec.subsection:
                    out.append(("collapsible", spec.subsection))
                open_sub = spec.subsection or None
            out.append(("row", spec, open_sub))
    return out


# ─────────────────────────────────────────────────────────────────────────
# Panel categories (v9.0.0, Phase 10)
# ─────────────────────────────────────────────────────────────────────────
#
# The panel's navigation. A family's category comes from its registry group
# (a family may name one outright in `FilterSpec.category`); the v8.2.0
# sections survive as sub-headers inside a category, and the finviz
# sub-sections stay collapsible. A new family lands in its group's category
# with no edit here.

log = logging.getLogger("scanner.registry")

FAVORITES = "Favorites"
CATEGORY_ORDER: tuple = (
    "Trend", "Gaps", "Range / Volatility", "Volume", "Relative Strength",
    "Sector / Industry",                                    # v9.0.0 Phase 11
    "Earnings Dates", "Earnings", "Quarter Series", "Revisions",
    "Quality / Finviz", "Options",
)
_GROUP_CATEGORY: dict = {
    "trend": "Trend", "gaps": "Gaps", "volatility": "Range / Volatility",
    "volume": "Volume", "relative_strength": "Relative Strength",
    "earnings_dates": "Earnings Dates", "earnings_reaction": "Earnings",
    "earnings_metrics": "Earnings", "earnings_current": "Earnings",
    "quarter_series": "Quarter Series", "revisions": "Revisions",
    "quality": "Quality / Finviz", finviz.GROUP: "Quality / Finviz",
    sector.GROUP: "Sector / Industry",
}
# The v8.2.0 "Options" section mixes a computed family (Beta) with finviz
# rows; it is a category of its own whatever the rows' groups.
_SECTION_CATEGORY: dict = {finviz.OPTIONS: "Options"}
_FALLBACK_CATEGORY = "Quality / Finviz"


def category_of(spec) -> str:
    if spec.category:
        return spec.category
    if spec.section in _SECTION_CATEGORY:
        return _SECTION_CATEGORY[spec.section]
    cat = _GROUP_CATEGORY.get(spec.group)
    if cat is None:                                       # pragma: no cover
        log.warning("%s: group %r has no panel category", spec.key, spec.group)
        return _FALLBACK_CATEGORY
    return cat


@lru_cache(maxsize=1)
def panel_categories() -> tuple:
    """`((category, (item, ...)), ...)` in `CATEGORY_ORDER`, items in panel
    order:

      ("sub", title)                a sub-header: the v8.2.0 section, shown
                                    when a category spans several (not for a
                                    section named after the category itself)
      ("collapsible", title)        a closed-by-default finviz sub-section
      ("row", spec, collapsible)    a row; `collapsible` is the title of the
                                    sub-section it sits in, or None

    A sub-section that holds a category's every row (the revisions) is the
    category itself, so it is neither collapsible nor a header."""
    by_cat: dict = {}
    section = None
    for item in panel_layout():
        if item[0] == "section":
            section = item[1]
        elif item[0] == "row":
            _kind, spec, sub = item
            by_cat.setdefault(category_of(spec), []).append((section, sub, spec))
    out = []
    for cat in _ordered(CATEGORY_ORDER, list(by_cat)):
        entries = by_cat.get(cat) or []
        if not entries:
            continue
        sections = []
        for sec, _sub, _spec in entries:
            if sec not in sections:
                sections.append(sec)
        subs = {sub for _sec, sub, _spec in entries}
        whole = len(subs) == 1
        items: list = []
        last_sec, open_sub = object(), None
        for sec, sub, spec in entries:
            if sec != last_sec:
                last_sec, open_sub = sec, None
                if len(sections) > 1 and not str(sec).startswith(cat):
                    items.append(("sub", sec))
            if sub and not whole:
                if sub != open_sub:
                    items.append(("collapsible", sub))
                    open_sub = sub
                items.append(("row", spec, sub))
            else:
                open_sub = None
                items.append(("row", spec, None))
        out.append((cat, tuple(items)))
    return tuple(out)


def category_keys() -> dict:
    """{category: [row key, ...]} in panel order."""
    return {cat: [it[1].key for it in items if it[0] == "row"]
            for cat, items in panel_categories()}


# Families with no funnel stage of their own: their chip text.
_CHIP_FALLBACK: dict = {
    "top_pct": lambda p: f"Top {p.top_pct_cutoff:g}% Gain",
}


def _live_finviz(params) -> dict:
    return {name: st for name, st in (params.finviz_filters or {}).items()
            if st.get("enabled") or st.get("display_only")}


def chip_texts(params) -> dict:
    """{row key: text} for every live row (Filter or Display Only).

    The text is the funnel's own stage label for the row ("ADR% >= 3.0%",
    "Dollar Vol >= $5,000,000"), so a chip reads exactly like the funnel line
    the row produces. A Display Only row shows the threshold its cells are
    coloured against: its label is built as if it were filtering. A row with
    no stage of its own gets a fallback (Top % Gain) or its label."""
    out: dict = {}
    bctx = BuildContext()
    for spec in STANDARD_SPECS:
        if not spec.is_live(params):
            continue
        kw = {spec.enabled_attr: True}
        if spec.display_only_supported:
            kw[spec.display_attr] = False
        names: list = []
        try:
            q = dataclasses.replace(params, **kw)
            names = [n for n, _fn in family_stages(spec.key, q, bctx)]
        except Exception as exc:                          # pragma: no cover
            log.debug("chip text for %s: %s", spec.key, exc)
        if not names and spec.key in _CHIP_FALLBACK:
            names = [_CHIP_FALLBACK[spec.key](params)]
        out[spec.key] = "; ".join(names) if names else spec.label
    try:
        from .. import finviz_snapshot as _fvs
        labels, bools = _fvs.FIELD_LABELS, set(_fvs.BOOL_FIELDS)
    except Exception:                                     # pragma: no cover
        labels, bools = {}, set()
    for name, st in sorted(_live_finviz(params).items()):
        label = labels.get(name, name)
        if name in bools and st.get("min") is not None:
            out[f"fv_{name}"] = f"{label}: {'yes' if st['min'] >= 0.5 else 'no'}"
            continue
        forced = dataclasses.replace(
            params, finviz_filters={name: dict(st, enabled=True, display_only=False)})
        names = [n for n, _fn in finviz.stages(forced, bctx)]
        out[f"fv_{name}"] = names[0] if names else label
    return out


def build_kwargs(rows: dict) -> dict:
    """`ScanParams` keyword arguments read off the panel's rows (everything
    except the run-wide start / end / toolbar settings)."""
    kwargs: dict = {}
    for spec in STANDARD_SPECS:
        family_kwargs(spec.key, rows, kwargs)
    kwargs["finviz_filters"] = finviz.scan_params(rows)
    return kwargs


def family_kwargs(key: str, rows: dict, kwargs: dict) -> dict:
    spec = REGISTRY[key]
    row = rows[key]
    kwargs[spec.enabled_attr] = row.is_enabled()
    if spec.display_only_supported:
        kwargs[spec.display_attr] = row.is_display_only()
    for prm in spec.params:
        if prm.field:
            kwargs[prm.field] = prm.to_field(row.value(prm.name))
    if spec.build_hook is not None:
        spec.build_hook(row, kwargs)
    return kwargs


# ─────────────────────────────────────────────────────────────────────────
# describe (Phase 8's CLI builds on this)
# ─────────────────────────────────────────────────────────────────────────

def describe() -> list:
    out = []
    for spec in ALL_SPECS:
        out.append({
            "key": spec.key, "prefix": spec.prefix, "kind": spec.kind,
            "label": spec.label, "section": spec.section,
            "subsection": spec.subsection, "group": spec.group,
            "display_only": spec.display_only_supported,
            "default_enabled": spec.default_enabled,
            "params": [{"name": p.name, "field": p.field, "label": p.label,
                        "type": p.kind, "default": p.default, "min": p.min,
                        "max": p.max, "step": p.step,
                        "choices": [c[0] for c in p.choices] or None}
                       for p in spec.params],
            "columns": [{"key": c.key, "header": c.header} for c in spec.columns],
            "needs": sorted(spec.needs), "point_in_time": spec.point_in_time,
            "hindsight": spec.hindsight,
            "lookup": spec.lookup, "score": spec.score, "notes": spec.notes,
        })
    return out
