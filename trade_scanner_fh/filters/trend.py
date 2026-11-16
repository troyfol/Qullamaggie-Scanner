"""Trend / momentum families: SMA x2, Stockbee TI, distance from high,
% gain, Top X percentile, surge detection."""
from __future__ import annotations

import pandas as pd

from .. import indicators
from .formatting import _fmt_date
from .spec import (
    HIGHER, LOOKUP_OFF, LOWER, NEEDS_FULL, NEEDS_WINDOW, Check, Column,
    ExtraField, FilterSpec, Param,
)

GROUP = "trend"
TREND = "Trend Filters"
MOMENTUM = "Momentum / Prior Move"


# ── Price > SMA (two rows) ───────────────────────────────────────────────
# The column key carries the period (`sma200`), so the stage and the flag
# are hooks rather than a `Check` on a fixed column.

def _sma_compute(n: int):
    def compute(ctx):
        period = getattr(ctx.params, f"sma{n}_period")
        sma = indicators.price_above_sma(ctx.full, period=period)
        ctx.row[f"sma{period}"] = sma["sma_value"]
    return compute


def _sma_stage(n: int):
    def stage(params, bctx):
        if not (getattr(params, f"sma{n}_enabled")
                and not getattr(params, f"sma{n}_display_only")):
            return []
        period = getattr(params, f"sma{n}_period")
        col = f"sma{period}"
        return [(f"Above {period} SMA", lambda df, c=col: df["close"] > df[c])]
    return stage


def _sma_flag(n: int):
    def flag(params, row, fails):
        if not getattr(params, f"sma{n}_display_only"):
            return
        sma_col = f"sma{getattr(params, f'sma{n}_period')}"
        sma_v = row.get(sma_col)
        close_v = row.get("close")
        if (sma_v is not None and not pd.isna(sma_v)
                and close_v is not None and not pd.isna(close_v)
                and close_v <= sma_v):
            fails[sma_col] = True
    return flag


def _sma_spec(n: int, label: str, default: int) -> FilterSpec:
    return FilterSpec(
        key=f"sma{n}", prefix=f"sma{n}", label=label, section=TREND,
        group=GROUP, default_enabled=True,
        params=(Param("period", "Period", "int", default, field=f"sma{n}_period",
                      min=1, max=500),),
        compute=_sma_compute(n), stage_hook=_sma_stage(n), flag_hook=_sma_flag(n),
        needs=frozenset({NEEDS_FULL}),
        trailing=lambda p, n=n: getattr(p, f"sma{n}_period"),
        trailing_when_live=False, score=HIGHER,
        notes="Close above the SMA; the SMA value column is keyed sma{period}.",
    )


SMA1 = _sma_spec(1, "Price > SMA (1st)", 200)
SMA2 = _sma_spec(2, "Price > SMA (2nd)", 50)


# ── Stockbee Trend Intensity ─────────────────────────────────────────────

def _sti_compute(ctx):
    p = ctx.params
    ctx.row["sti"] = indicators.stockbee_trend_intensity(
        ctx.full, short_lb=p.sti_short_lb, long_lb=p.sti_long_lb)


STI = FilterSpec(
    key="sti", prefix="sti", label="Stockbee Trend Intensity", section=TREND,
    group=GROUP, default_enabled=True,
    params=(
        Param("short_lb", "Short", "int", 7, field="sti_short_lb", min=1, max=200),
        Param("long_lb", "Long", "int", 65, field="sti_long_lb", min=1, max=500),
        Param("threshold", "Min", "float", 1.05, field="sti_threshold",
              min=0.5, max=3.0, step=0.01),
    ),
    columns=(Column("sti", "STI", lambda x: f"{x:.3f}"),),
    checks=(Check("sti", "ge", lambda p: f"Stockbee TI >= {p.sti_threshold}",
                  lo="sti_threshold"),),
    compute=_sti_compute, needs=frozenset({NEEDS_FULL}),
    trailing=lambda p: max(p.sti_short_lb, p.sti_long_lb), trailing_when_live=False,
    score=HIGHER,
)


# ── Distance from period high ────────────────────────────────────────────

DIST_HIGH = FilterSpec(
    key="dist_high", prefix="dist_high", label="Distance from High (%)",
    section=TREND, group=GROUP, default_enabled=True,
    params=(Param("max_pct", "Max %", "float", 5.0, field="dist_high_max_pct",
                  min=0.0, max=100.0, step=0.5),),
    columns=(Column("dist_high_pct", "Dist High %", lambda x: f"{x:.1f}%"),),
    checks=(Check("dist_high_pct", "le",
                  lambda p: f"Within {p.dist_high_max_pct}% of High",
                  hi="dist_high_max_pct"),),
    compute=lambda ctx: ctx.row.__setitem__(
        "dist_high_pct", indicators.distance_from_period_high(ctx.window)),
    needs=frozenset({NEEDS_WINDOW}), score=LOWER,
)


# ── % gain over the scan window (computed by the core for every ticker) ──

PCT_GAIN = FilterSpec(
    key="pct_gain", prefix="pct_gain", label="% Gain over Period",
    section=MOMENTUM, group=GROUP, default_enabled=True,
    params=(Param("min_gain", "Min %", "float", 20.0, field="pct_gain_min",
                  min=-999.0, max=9999.0, step=1.0),),
    checks=(Check("pct_gain", "ge", lambda p: f"% Gain >= {p.pct_gain_min}%",
                  lo="pct_gain_min"),),
    needs=frozenset({NEEDS_WINDOW}), score=HIGHER,
    notes="The value and its column are the core's (always computed).",
)


# ── Top X percentile of % gain (population-level; applied in run_scan) ──

TOP_PCT = FilterSpec(
    key="top_pct", prefix="top_pct", label="Top X Percentile (of Gain)",
    section=MOMENTUM, group=GROUP, display_only_supported=False,
    params=(Param("cutoff", "Top %", "float", 10.0, field="top_pct_cutoff",
                  min=0.1, max=100.0, step=1.0),),
    lookup=LOOKUP_OFF, score=None,
    notes="Ranks against the whole computed universe after every other stage.",
)


# ── Surge detection (four modes) ─────────────────────────────────────────

def _surge_compute(ctx):
    p, window = ctx.params, ctx.window
    if p.surge_mode == "trend":
        surge_pct, surge_start, surge_end = indicators.surge_trend_continuous(
            window, max_drawdown_pct=p.surge_max_drawdown_pct,
        )
    elif p.surge_mode == "ignition":
        surge_pct, surge_start, surge_end = indicators.surge_ignition(
            window,
            max_drawdown_pct=p.surge_max_drawdown_pct,
            vol_mult=p.surge_ignition_vol_mult,
            min_pct=p.surge_ignition_min_pct,
        )
    elif p.surge_mode == "high_low":
        surge_pct, surge_start, surge_end = indicators.surge_detection(
            window, surge_pct=p.surge_min_pct,
            surge_days=p.surge_days,
            use_high_low=True,
        )
    else:  # "close" (or unknown — fall back to legacy default)
        surge_pct, surge_start, surge_end = indicators.surge_detection(
            window, surge_pct=p.surge_min_pct,
            surge_days=p.surge_days,
            use_high_low=False,
        )
    row = ctx.row
    row["surge_pct"] = surge_pct
    row["surge_start_date"] = surge_start
    row["surge_end_date"] = surge_end
    row["surge_window"] = (
        f"{surge_start.strftime('%m/%d')}–{surge_end.strftime('%m/%d')}"
        if surge_start and surge_end else ""
    )


def _surge_label(p) -> str:
    if p.surge_mode == "trend":
        return (f"Surge >= {p.surge_min_pct}% "
                f"(trend-continuous, max DD {p.surge_max_drawdown_pct}%)")
    if p.surge_mode == "ignition":
        return (f"Surge >= {p.surge_min_pct}% "
                f"(ignition, max DD {p.surge_max_drawdown_pct}%, "
                f"vol >= {p.surge_ignition_vol_mult}x, "
                f"day >= {p.surge_ignition_min_pct}%)")
    if p.surge_mode == "high_low":
        return f"Surge >= {p.surge_min_pct}% in {p.surge_days}d (H/L)"
    return f"Surge >= {p.surge_min_pct}% in {p.surge_days}d (C/C)"


def _surge_build(row, kwargs):
    # Kept in sync with mode="high_low" so legacy callers reading the bool
    # still see consistent state.
    kwargs["surge_use_high_low"] = (row.value("mode") == "high_low")


SURGE = FilterSpec(
    key="surge", prefix="surge", label="Surge Detection", section=MOMENTUM,
    group=GROUP,
    params=(
        Param("min_pct", "Min %", "float", 40.0, field="surge_min_pct",
              min=1.0, max=9999.0, step=5.0, decimals=1),
        Param("mode", "Mode", "combo", "trend", field="surge_mode",
              read=lambda v: v or "trend", width=220,
              choices=(("trend", "Trend-Continuous"),
                       ("ignition", "Ignition (Trend + Catalyst Bar)"),
                       ("close", "Close-to-Close (N-day)"),
                       ("high_low", "Low→High (N-day)"))),
        Param("max_dd", "Max DD %", "float", 25.0, field="surge_max_drawdown_pct",
              min=1.0, max=95.0, step=1.0, decimals=1),
        Param("days", "Days", "int", 7, field="surge_days", read=int,
              min=1, max=252),
        Param("vol_mult", "Vol x", "float", 2.0, field="surge_ignition_vol_mult",
              read=lambda v: float(v or 2.0), min=1.0, max=50.0, step=0.25,
              decimals=2),
        Param("ig_min_pct", "Day %", "float", 5.0, field="surge_ignition_min_pct",
              read=lambda v: float(v or 5.0), min=0.5, max=100.0, step=0.5,
              decimals=1),
    ),
    extra_fields=(ExtraField("surge_use_high_low", bool, False),),
    field_order=("surge_enabled", "surge_display_only", "surge_min_pct",
                 "surge_days", "surge_mode", "surge_use_high_low",
                 "surge_max_drawdown_pct", "surge_ignition_vol_mult",
                 "surge_ignition_min_pct"),
    columns=(
        Column("surge_pct", "Surge%", lambda x: f"{x:.1f}%"),
        Column("surge_start_date", "Surge Start", _fmt_date),
        Column("surge_window", "Surge Window", lambda x: str(x) if x else ""),
    ),
    checks=(Check("surge_pct", "ge", _surge_label, lo="surge_min_pct"),),
    compute=_surge_compute, build_hook=_surge_build,
    panel_hook="_wire_surge_mode_dependent_fields",
    needs=frozenset({NEEDS_WINDOW}), score=HIGHER,
)

# ── ADX (v9.0.0) ─────────────────────────────────────────────────────────
# Trend STRENGTH, either direction; the default band (0-20) selects names
# with no trend, the state a base forms in. Fails closed like the v7 rows.

ADX = FilterSpec(
    key="adx", prefix="adx", label="ADX (trend strength)", section=TREND,
    group=GROUP,
    params=(
        Param("period", "Period", "int", 14, field="adx_period", read=int,
              min=2, max=100),
        Param("min_adx", "Min", "float", 0.0, field="adx_min",
              min=0.0, max=100.0, step=1.0),
        Param("max_adx", "Max", "float", 20.0, field="adx_max",
              min=0.0, max=100.0, step=1.0),
    ),
    columns=(Column(
        "adx", "ADX", lambda x: f"{x:.1f}",
        tooltip="ADX: Wilder's Average Directional Index, 0-100 — how strong "
                "the trend is, up or down. Under ~20 = no trend."),),
    checks=(Check("adx", "range",
                  lambda p: f"ADX({p.adx_period}) {p.adx_min:g} to {p.adx_max:g}",
                  lo="adx_min", hi="adx_max", missing="fail", numeric=True),),
    compute=lambda ctx: ctx.row.__setitem__(
        "adx", indicators.adx(ctx.full, period=ctx.params.adx_period)),
    needs=frozenset({NEEDS_FULL}),
    trailing=lambda p: indicators.adx_span(p.adx_period), score=None,
)

SPECS = (SMA1, SMA2, STI, DIST_HIGH, PCT_GAIN, TOP_PCT, SURGE, ADX)
