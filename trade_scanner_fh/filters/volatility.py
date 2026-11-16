"""Range / volatility families: ADR%, $ADR (+ ADR Stop), ATR (+ ATR Stop),
Bollinger width, ATR ratio, the realized-volatility set, price z-score and
the computed Beta."""
from __future__ import annotations

import numpy as np
import pandas as pd

from .. import indicators
from .spec import (
    HIGHER, LOWER, NEEDS_BENCHMARKS, NEEDS_FULL, NEEDS_WINDOW, Check, Column,
    FilterSpec, Param,
)

GROUP = "volatility"

# Default stop distances for the informational ATR Stop / ADR Stop columns
# (stop = Close − multiplier × ATR / $ADR). Column-only: no stage. The legacy
# names `scanner.ATR_STOP_MULTIPLIER` / `ADR_STOP_MULTIPLIER` re-export these.
ATR_STOP_MULTIPLIER = 2.0
ADR_STOP_MULTIPLIER = 1.0

MOMENTUM = "Momentum / Prior Move"
CONTRACTION = "Volatility Contraction"
VOLATILITY = "Volatility"
OPTIONS = "Options"


# ── ADR% / $ADR / ATR ────────────────────────────────────────────────────

ADR = FilterSpec(
    key="adr", prefix="adr", label="ADR% (Avg Daily Range)", section=MOMENTUM,
    group=GROUP, default_enabled=True,
    params=(
        Param("lookback", "Days", "int", 20, field="adr_lookback", min=1, max=200),
        Param("min_pct", "Min %", "float", 3.0, field="adr_min_pct",
              min=0.0, max=100.0, step=0.5),
    ),
    columns=(Column("adr_pct", "ADR%", lambda x: f"{x:.2f}%"),),
    checks=(Check("adr_pct", "ge", lambda p: f"ADR% >= {p.adr_min_pct}%",
                  lo="adr_min_pct"),),
    compute=lambda ctx: ctx.row.__setitem__(
        "adr_pct", indicators.adr_pct(ctx.full, lookback=ctx.params.adr_lookback)),
    needs=frozenset({NEEDS_FULL}),
    trailing=lambda p: p.adr_lookback, trailing_when_live=False, score=HIGHER,
)


def _adr_dollar_compute(ctx):
    """$ADR shares adr_lookback with ADR% and derives from the same masked
    ratio mean, so the two always agree. ADR Stop piggybacks on it exactly
    like ATR Stop does on ATR — an informational column, no stage."""
    p, row, close_val = ctx.params, ctx.row, ctx.close
    adr_d = indicators.adr_dollar(ctx.full, lookback=p.adr_lookback)
    row["adr_dollar"] = adr_d
    if (adr_d is not None and np.isfinite(adr_d)
            and close_val is not None and np.isfinite(close_val)):
        row["adr_stop"] = (
            float(close_val)
            - float(p.adr_stop_multiplier) * float(adr_d)
        )
    else:
        row["adr_stop"] = np.nan


ADR_DOLLAR = FilterSpec(
    key="adr_dollar", prefix="adr_dollar", label="$ADR (Avg Daily Range $)",
    section=MOMENTUM, group=GROUP,
    params=(
        Param("min_val", "Min $", "float", 0.50, field="adr_dollar_min",
              min=0.05, max=100.0, step=0.05),
        Param("stop_mult", "Stop col ×", "float", 1.0, field="adr_stop_multiplier",
              read=float, field_default=ADR_STOP_MULTIPLIER, min=0.1, max=10.0,
              step=0.1, decimals=1,
              tooltip="Multiplier for the ADR Stop results column only "
                      "(stop = Close − mult × $ADR). Does not affect the $ADR filter."),
    ),
    columns=(Column("adr_dollar", "$ADR", lambda x: f"${x:.2f}"),
             Column("adr_stop", "ADR Stop", lambda x: f"${x:.2f}")),
    checks=(Check("adr_dollar", "ge", lambda p: f"$ADR >= {p.adr_dollar_min:.2f}",
                  lo="adr_dollar_min"),),
    compute=_adr_dollar_compute, needs=frozenset({NEEDS_FULL}), score=HIGHER,
)


def _atr_compute(ctx):
    p, row, close_val = ctx.params, ctx.row, ctx.close
    atr_v = indicators.atr_value(ctx.full, period=p.atr_period)
    row["atr"] = atr_v
    if (atr_v is not None and np.isfinite(atr_v)
            and close_val is not None and np.isfinite(close_val)):
        row["atr_stop"] = (
            float(close_val)
            - float(p.atr_stop_multiplier) * float(atr_v)
        )
    else:
        row["atr_stop"] = np.nan


ATR = FilterSpec(
    key="atr", prefix="atr", label="ATR (Avg True Range $)", section=MOMENTUM,
    group=GROUP,
    params=(
        Param("period", "Period", "int", 14, field="atr_period", min=1, max=200),
        Param("min_val", "Min $", "float", 0.50, field="atr_min",
              min=0.0, max=9999.0, step=0.25),
        Param("max_val", "Max $", "float", 999.0, field="atr_max",
              min=0.0, max=9999.0, step=1.0),
        Param("stop_mult", "Stop col ×", "float", 2.0, field="atr_stop_multiplier",
              read=float, field_default=ATR_STOP_MULTIPLIER, min=0.1, max=10.0,
              step=0.1, decimals=1,
              tooltip="Multiplier for the ATR Stop results column only "
                      "(stop = Close − mult × ATR). Does not affect the ATR filter."),
    ),
    columns=(Column("atr", "ATR", lambda x: f"${x:.2f}"),
             Column("atr_stop", "ATR Stop", lambda x: f"${x:.2f}")),
    checks=(Check("atr", "range",
                  lambda p: f"ATR ${p.atr_min:.2f}–${p.atr_max:.2f}",
                  lo="atr_min", hi="atr_max", atr_flag=True),),
    compute=_atr_compute, needs=frozenset({NEEDS_FULL}),
    trailing=lambda p: p.atr_period, trailing_when_live=False, score=None,
)


# ── Contraction ──────────────────────────────────────────────────────────

BBW = FilterSpec(
    key="bbw", prefix="bbw", label="Bollinger Band Width", section=CONTRACTION,
    group=GROUP,
    params=(
        Param("period", "Period", "int", 20, field="bbw_period", min=1, max=200),
        Param("num_std", "Std", "float", 2.0, field="bbw_num_std",
              min=0.1, max=5.0, step=0.1),
        Param("max_bbw", "Max", "float", 0.10, field="bbw_max",
              min=0.0, max=5.0, step=0.01),
    ),
    columns=(Column("bbw", "BBW", lambda x: f"{x:.4f}"),),
    checks=(Check("bbw", "le", lambda p: f"BBW <= {p.bbw_max}", hi="bbw_max"),),
    compute=lambda ctx: ctx.row.__setitem__(
        "bbw", indicators.bollinger_band_width(
            ctx.full, period=ctx.params.bbw_period, num_std=ctx.params.bbw_num_std)),
    needs=frozenset({NEEDS_FULL}),
    trailing=lambda p: p.bbw_period, trailing_when_live=False, score=LOWER,
)

ATR_RATIO = FilterSpec(
    key="atr_ratio", prefix="atr_ratio", label="ATR Ratio (Short/Long)",
    section=CONTRACTION, group=GROUP,
    params=(
        Param("short", "Short", "int", 5, field="atr_short", min=1, max=100),
        Param("long", "Long", "int", 50, field="atr_long", min=1, max=500),
        Param("max_ratio", "Max", "float", 0.75, field="atr_max_ratio",
              min=0.0, max=5.0, step=0.05),
    ),
    columns=(Column("atr_ratio", "ATR Ratio", lambda x: f"{x:.3f}"),),
    checks=(Check("atr_ratio", "le", lambda p: f"ATR Ratio <= {p.atr_max_ratio}",
                  hi="atr_max_ratio"),),
    compute=lambda ctx: ctx.row.__setitem__(
        "atr_ratio", indicators.atr_ratio(
            ctx.full, short_period=ctx.params.atr_short,
            long_period=ctx.params.atr_long)),
    needs=frozenset({NEEDS_FULL}),
    trailing=lambda p: max(p.atr_short, p.atr_long), trailing_when_live=False,
    score=LOWER,
)


# ── Realized volatility (v7.0.0): range filters, fail closed ─────────────

def _range_check(prefix: str, col: str, label: str, unit: str, extra=None) -> Check:
    def lab(p, prefix=prefix, label=label, unit=unit, extra=extra):
        lo = getattr(p, f"{prefix}_min")
        hi = getattr(p, f"{prefix}_max")
        ext = extra(p) if extra else ""
        return f"{label}{ext} {lo:g}{unit} to {hi:g}{unit}"
    return Check(col, "range", lab, lo=f"{prefix}_min", hi=f"{prefix}_max",
                 missing="fail", numeric=True)


HV = FilterSpec(
    key="hv", prefix="hv", label="Historical Volatility (ann.)", section=VOLATILITY,
    group=GROUP,
    params=(
        Param("lookback", "Lookback", "int", 20, field="hv_lookback", read=int,
              min=2, max=504),
        Param("min_hv", "Min %", "float", 0.0, field="hv_min",
              min=0.0, max=300.0, step=5.0),
        Param("max_hv", "Max %", "float", 300.0, field="hv_max",
              min=0.0, max=300.0, step=5.0),
    ),
    columns=(Column("hv", "HV", lambda x: f"{x:.1f}%"),),
    checks=(_range_check("hv", "hv", "HV", "%"),),
    compute=lambda ctx: ctx.row.__setitem__(
        "hv", indicators.historical_volatility(
            ctx.full, lookback=ctx.params.hv_lookback)),
    needs=frozenset({NEEDS_FULL}), trailing=lambda p: p.hv_lookback + 1,
    score=LOWER,
)

YZ = FilterSpec(
    key="yz", prefix="yz", label="Yang-Zhang Volatility (ann.)", section=VOLATILITY,
    group=GROUP,
    params=(
        Param("lookback", "Lookback", "int", 20, field="yz_lookback", read=int,
              min=2, max=504),
        Param("min_yz", "Min %", "float", 0.0, field="yz_min",
              min=0.0, max=300.0, step=5.0),
        Param("max_yz", "Max %", "float", 300.0, field="yz_max",
              min=0.0, max=300.0, step=5.0),
    ),
    columns=(Column("yz_vol", "Yang-Zhang", lambda x: f"{x:.1f}%"),),
    checks=(_range_check("yz", "yz_vol", "Yang-Zhang", "%"),),
    compute=lambda ctx: ctx.row.__setitem__(
        "yz_vol", indicators.yang_zhang_volatility(
            ctx.full, lookback=ctx.params.yz_lookback)),
    needs=frozenset({NEEDS_FULL}), trailing=lambda p: p.yz_lookback + 1,
    score=LOWER,
)

ATR_PCT = FilterSpec(
    key="atr_pct", prefix="atr_pct", label="ATR % of Price", section=VOLATILITY,
    group=GROUP,
    params=(
        Param("period", "Period", "int", 14, field="atr_pct_period", read=int,
              min=2, max=200),
        Param("min_atr_pct", "Min %", "float", 0.0, field="atr_pct_min",
              min=0.0, max=50.0, step=0.5),
        Param("max_atr_pct", "Max %", "float", 50.0, field="atr_pct_max",
              min=0.0, max=50.0, step=0.5),
    ),
    columns=(Column("atr_pct", "ATR%", lambda x: f"{x:.2f}%"),),
    checks=(_range_check("atr_pct", "atr_pct", "ATR%", "%"),),
    compute=lambda ctx: ctx.row.__setitem__(
        "atr_pct", indicators.atr_pct(ctx.full, period=ctx.params.atr_pct_period)),
    needs=frozenset({NEEDS_FULL}), trailing=lambda p: p.atr_pct_period,
    score=LOWER,
)

HV_RANK = FilterSpec(
    key="hv_rank", prefix="hv_rank", label="HV Rank (0-100)", section=VOLATILITY,
    group=GROUP,
    params=(
        Param("lookback", "HV LB", "int", 20, field="hv_rank_lookback", read=int,
              min=2, max=504),
        Param("window", "Window", "int", 252, field="hv_rank_window", read=int,
              min=20, max=1260),
        Param("min_rank", "Min", "float", 0.0, field="hv_rank_min",
              min=0.0, max=100.0, step=5.0),
        Param("max_rank", "Max", "float", 100.0, field="hv_rank_max",
              min=0.0, max=100.0, step=5.0),
    ),
    columns=(Column("hv_rank", "HV Rank", lambda x: f"{x:.0f}"),),
    checks=(_range_check("hv_rank", "hv_rank", "HV Rank", ""),),
    compute=lambda ctx: ctx.row.__setitem__(
        "hv_rank", indicators.hv_rank(
            ctx.full, lookback=ctx.params.hv_rank_lookback,
            window=ctx.params.hv_rank_window)),
    needs=frozenset({NEEDS_FULL}),
    trailing=lambda p: p.hv_rank_window + p.hv_rank_lookback, score=LOWER,
)

HV_PCT = FilterSpec(
    key="hv_pct", prefix="hv_pct", label="HV Percentile (0-100)", section=VOLATILITY,
    group=GROUP,
    params=(
        Param("lookback", "HV LB", "int", 20, field="hv_pct_lookback", read=int,
              min=2, max=504),
        Param("window", "Window", "int", 252, field="hv_pct_window", read=int,
              min=20, max=1260),
        Param("min_pct", "Min", "float", 0.0, field="hv_pct_min",
              min=0.0, max=100.0, step=5.0),
        Param("max_pct", "Max", "float", 100.0, field="hv_pct_max",
              min=0.0, max=100.0, step=5.0),
    ),
    columns=(Column("hv_pct", "HV Pctile", lambda x: f"{x:.0f}"),),
    checks=(_range_check("hv_pct", "hv_pct", "HV Pctile", ""),),
    compute=lambda ctx: ctx.row.__setitem__(
        "hv_pct", indicators.hv_percentile(
            ctx.full, lookback=ctx.params.hv_pct_lookback,
            window=ctx.params.hv_pct_window)),
    needs=frozenset({NEEDS_FULL}),
    trailing=lambda p: p.hv_pct_window + p.hv_pct_lookback, score=LOWER,
)


def _zscore_compute(ctx):
    # The truncation flag rides on the row under an underscore key so the
    # scan can aggregate it into ONE period note rather than logging per
    # ticker.
    zres = indicators.price_zscore(
        ctx.full, ctx.window, period_key=ctx.params.price_zscore_period)
    ctx.row["price_zscore"] = zres.z
    ctx.row["_price_zscore_truncated"] = bool(zres.truncated)
    ctx.row["_price_zscore_bars"] = int(zres.bars_used)


PRICE_ZSCORE = FilterSpec(
    key="price_zscore", prefix="price_zscore", label="Price Std Devs from Mean",
    section=VOLATILITY, group=GROUP,
    params=(
        Param("period", "Period", "combo", "1y", field="price_zscore_period",
              width=140, choices=(("5y", "5Y"), ("1y", "1Y"), ("6m", "6M"),
                                  ("p", "P (scan period)"))),
        Param("min_z", "Min SD", "float", -5.0, field="price_zscore_min",
              min=-5.0, max=5.0, step=0.25),
        Param("max_z", "Max SD", "float", 5.0, field="price_zscore_max",
              min=-5.0, max=5.0, step=0.25),
    ),
    columns=(Column("price_zscore", "Price Z", lambda x: f"{x:+.2f}"),),
    checks=(_range_check("price_zscore", "price_zscore", "Price Z", "sd",
                         extra=lambda p: f" [{p.price_zscore_period.upper()}]"),),
    compute=_zscore_compute, needs=frozenset({NEEDS_FULL, NEEDS_WINDOW}),
    trailing=lambda p: {"5y": 5 * 252, "1y": 252, "6m": 126}.get(
        p.price_zscore_period, 0),
    score=None,
)


def _beta_compute(ctx):
    bench = ctx.benchmarks
    if not (bench and "SPY" in bench):
        return
    p = ctx.params
    ctx.row["beta_calc"] = indicators.beta_vs_benchmark(
        ctx.full, bench["SPY"], lookback=p.beta_calc_lookback,
        frequency=p.beta_calc_frequency)
    # The header reads this ("Beta calc 60M"); table-internal.
    ctx.row["_beta_calc_basis"] = indicators.beta_basis(
        p.beta_calc_frequency, p.beta_calc_lookback)


def _beta_trailing(p) -> int:
    # Beta regresses `lookback` RETURNS, so it reads one more close than
    # that. Weekly / monthly periods are converted at 5 and 23 sessions (plus
    # one partial period), over-stating like the rest of max_trailing_bars.
    return {
        "weekly": (p.beta_calc_lookback + 2) * 5,
        "monthly": (p.beta_calc_lookback + 2) * 23,
    }.get(p.beta_calc_frequency, p.beta_calc_lookback + 1)


BETA_CALC = FilterSpec(
    key="beta_calc", prefix="beta_calc", label="Beta (calc, vs SPY)",
    section=OPTIONS, group=GROUP,
    params=(
        Param("frequency", "Returns", "combo", "daily", field="beta_calc_frequency",
              read=lambda v: v or "daily", width=100,
              choices=(("daily", "Daily"), ("weekly", "Weekly"),
                       ("monthly", "Monthly"))),
        Param("lookback", "Lookback", "int", 252, field="beta_calc_lookback",
              read=int, min=12, max=1260),
        Param("min_beta", "Min", "float", -5.0, field="beta_calc_min",
              min=-5.0, max=10.0, step=0.1),
        Param("max_beta", "Max", "float", 10.0, field="beta_calc_max",
              min=-5.0, max=10.0, step=0.1),
    ),
    field_order=("beta_calc_enabled", "beta_calc_display_only",
                 "beta_calc_lookback", "beta_calc_frequency",
                 "beta_calc_min", "beta_calc_max"),
    columns=(Column("beta_calc", "Beta (calc)", lambda x: f"{x:.2f}"),),
    checks=(_range_check("beta_calc", "beta_calc", "Beta (calc)", ""),),
    compute=_beta_compute, panel_hook="_wire_beta_frequency",
    needs=frozenset({NEEDS_FULL, NEEDS_BENCHMARKS}), trailing=_beta_trailing,
    score=None,
)

# ── Base structure (v9.0.0) ──────────────────────────────────────────────
# Off by default; NaN fails the filter (fail closed) and shows N/A, not red,
# in Display Only — the v7 families' convention.

def _pct1(x) -> str:
    return f"{x:.1f}%"


RANGE_PCT = FilterSpec(
    key="range_pct", prefix="range_pct", label="Range % (base width)",
    section=CONTRACTION, group=GROUP,
    params=(
        Param("lookback", "Days", "int", 60, field="range_pct_lookback", read=int,
              min=2, max=504),
        Param("max_pct", "Max %", "float", 20.0, field="range_pct_max",
              min=0.0, max=500.0, step=1.0),
    ),
    columns=(Column(
        "range_pct", "Range%", _pct1,
        tooltip="Range %: (highest High - lowest Low) over the last N bars, "
                "as a % of the last Close. How wide the base is — lower is "
                "tighter."),),
    checks=(Check("range_pct", "le",
                  lambda p: f"Range% ({p.range_pct_lookback}d) <= {p.range_pct_max:g}%",
                  hi="range_pct_max", missing="fail", numeric=True),),
    compute=lambda ctx: ctx.row.__setitem__(
        "range_pct", indicators.range_pct(
            ctx.full, lookback=ctx.params.range_pct_lookback)),
    needs=frozenset({NEEDS_FULL}), trailing=lambda p: p.range_pct_lookback,
    score=LOWER,
)


def _stair_compute(ctx):
    p, row = ctx.params, ctx.row
    s, m, lng, stair = indicators.range_stair(
        ctx.full, short=p.range_stair_short_days, mid=p.range_stair_mid_days,
        long=p.range_stair_long_days)
    row["range_stair_short_pct"] = s
    row["range_stair_mid_pct"] = m
    row["range_stair_long_pct"] = lng
    row["range_stair"] = stair          # True / False / None (N/A)


def _stair_stage(params, bctx):
    """Passes when the ranges step down (short < mid < long) AND the short
    range is at most the Max. Fails closed: N/A, or the columns missing."""
    if not RANGE_STAIR.is_filtering(params):
        return []
    mx = params.range_stair_max_short

    def mask(df, mx=mx):
        if "range_stair" not in df.columns or "range_stair_short_pct" not in df.columns:
            return pd.Series([False] * len(df), index=df.index)
        short = pd.to_numeric(df["range_stair_short_pct"], errors="coerce")
        return df["range_stair"].eq(True) & (short <= mx)
    return [(f"Range Stair {params.range_stair_short_days}/"
             f"{params.range_stair_mid_days}/{params.range_stair_long_days}"
             f" (short <= {mx:g}%)", mask)]


def _stair_flag(params, row, fails):
    """Display Only mirror of `_stair_stage`. The Stair cell carries the
    family's verdict — red exactly when the filter would drop the row — and
    the short range is also red when it is the reason (over the Max). N/A
    stays N/A."""
    if not params.range_stair_display_only:
        return
    stair = row.get("range_stair")
    if stair is None or (isinstance(stair, float) and pd.isna(stair)):
        return
    short = row.get("range_stair_short_pct")
    short_known = short is not None and not pd.isna(short)
    over = short_known and float(short) > params.range_stair_max_short
    if not (stair == True and short_known and not over):  # noqa: E712 - as the stage's .eq(True)
        fails["range_stair"] = True
    if over:
        fails["range_stair_short_pct"] = True


_STAIR_TIP = ("Range Stair: the base's range % over the {} lookback. Passes "
              "when short < mid < long (the ranges contract toward today) and "
              "the short range is at most the Max.")

RANGE_STAIR = FilterSpec(
    key="range_stair", prefix="range_stair", label="Range Stair (contracting)",
    section=CONTRACTION, group=GROUP,
    params=(
        Param("short", "Short", "int", 20, field="range_stair_short_days", read=int,
              min=2, max=504),
        Param("mid", "Mid", "int", 40, field="range_stair_mid_days", read=int,
              min=2, max=504),
        Param("long", "Long", "int", 60, field="range_stair_long_days", read=int,
              min=2, max=504),
        Param("max_short", "Max short %", "float", 12.0, field="range_stair_max_short",
              min=0.0, max=500.0, step=1.0),
    ),
    columns=(
        Column("range_stair_short_pct", "Stair S%", _pct1, tooltip=_STAIR_TIP.format("short")),
        Column("range_stair_mid_pct", "Stair M%", _pct1, tooltip=_STAIR_TIP.format("mid")),
        Column("range_stair_long_pct", "Stair L%", _pct1, tooltip=_STAIR_TIP.format("long")),
        Column("range_stair", "Stair", lambda x: "Yes" if x else "No",
               tooltip="Range Stair: Yes when the short, mid and long ranges "
                       "step down toward today (short < mid < long)."),
    ),
    stage_hook=_stair_stage, flag_hook=_stair_flag, compute=_stair_compute,
    needs=frozenset({NEEDS_FULL}),
    trailing=lambda p: max(p.range_stair_short_days, p.range_stair_mid_days,
                           p.range_stair_long_days),
    score=None,
)

BASE_POS = FilterSpec(
    key="base_pos", prefix="base_pos", label="Position in Base (0-100)",
    section=CONTRACTION, group=GROUP,
    params=(
        Param("lookback", "Days", "int", 60, field="base_pos_lookback", read=int,
              min=2, max=504),
        Param("min_pct", "Min %", "float", 60.0, field="base_pos_min",
              min=0.0, max=100.0, step=5.0),
    ),
    columns=(Column(
        "base_pos", "Base Pos%", lambda x: f"{x:.0f}%",
        tooltip="Position in Base: where the last Close sits in the last N "
                "bars' High-Low range, 0-100. 100 = at the top of the base. "
                "N/A when the range is zero."),),
    checks=(Check("base_pos", "ge",
                  lambda p: f"Base Pos ({p.base_pos_lookback}d) >= {p.base_pos_min:g}%",
                  lo="base_pos_min", missing="fail", numeric=True),),
    compute=lambda ctx: ctx.row.__setitem__(
        "base_pos", indicators.base_position(
            ctx.full, lookback=ctx.params.base_pos_lookback)),
    needs=frozenset({NEEDS_FULL}), trailing=lambda p: p.base_pos_lookback,
    score=HIGHER,
)

BBW_PCT = FilterSpec(
    key="bbw_pct", prefix="bbw_pct", label="BBW Percentile (0-100)",
    section=CONTRACTION, group=GROUP,
    params=(
        Param("period", "Period", "int", 20, field="bbw_pct_period", read=int,
              min=2, max=200),
        Param("num_std", "Std", "float", 2.0, field="bbw_pct_num_std",
              min=0.1, max=5.0, step=0.1),
        Param("window", "Window", "int", 126, field="bbw_pct_window", read=int,
              min=20, max=1260),
        Param("max_pct", "Max", "float", 20.0, field="bbw_pct_max",
              min=0.0, max=100.0, step=5.0),
    ),
    columns=(Column(
        "bbw_pct", "BBW Pctile", lambda x: f"{x:.0f}",
        tooltip="BBW Percentile: share of the window's days whose Bollinger "
                "Band Width was below today's, 0-100 (as HV Percentile does "
                "for HV). Low = the bands are as tight as they have been."),),
    checks=(Check("bbw_pct", "le",
                  lambda p: f"BBW Pctile ({p.bbw_pct_window}d) <= {p.bbw_pct_max:g}",
                  hi="bbw_pct_max", missing="fail", numeric=True),),
    compute=lambda ctx: ctx.row.__setitem__(
        "bbw_pct", indicators.bbw_percentile(
            ctx.full, period=ctx.params.bbw_pct_period,
            num_std=ctx.params.bbw_pct_num_std, window=ctx.params.bbw_pct_window)),
    needs=frozenset({NEEDS_FULL}),
    trailing=lambda p: p.bbw_pct_window + p.bbw_pct_period, score=LOWER,
)

SPECS = (ADR, ADR_DOLLAR, ATR, BBW, ATR_RATIO, HV, YZ, ATR_PCT, HV_RANK, HV_PCT,
         PRICE_ZSCORE, BETA_CALC, RANGE_PCT, RANGE_STAIR, BASE_POS, BBW_PCT)
