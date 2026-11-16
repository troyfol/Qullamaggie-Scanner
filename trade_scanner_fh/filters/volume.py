"""Volume / liquidity families: volume dry-up, minimum price, average volume,
average dollar volume, relative volume."""
from __future__ import annotations

from .. import indicators
from .spec import (
    HIGHER, LOOKUP_OFF_WHEN_DISPLAY, LOWER, NEEDS_FULL, Check, Column, FilterSpec,
    Param,
)

GROUP = "volume"
SECTION = "Volume / Liquidity"

VOL_DRYUP = FilterSpec(
    key="vol_dryup", prefix="vol_dryup", label="Volume Dry-Up Ratio",
    section=SECTION, group=GROUP,
    params=(
        Param("recent", "Recent", "int", 10, field="vol_dryup_recent", min=1, max=200),
        Param("prior", "Prior", "int", 20, field="vol_dryup_prior", min=1, max=200),
        Param("max_ratio", "Max", "float", 0.70, field="vol_dryup_max_ratio",
              min=0.0, max=5.0, step=0.05),
    ),
    columns=(Column("vol_dryup", "VolDryUp", lambda x: f"{x:.3f}"),),
    checks=(Check("vol_dryup", "le",
                  lambda p: f"Vol Dry-Up <= {p.vol_dryup_max_ratio}",
                  hi="vol_dryup_max_ratio"),),
    compute=lambda ctx: ctx.row.__setitem__(
        "vol_dryup", indicators.volume_dryup_ratio(
            ctx.full, recent_n=ctx.params.vol_dryup_recent,
            prior_n=ctx.params.vol_dryup_prior)),
    needs=frozenset({NEEDS_FULL}),
    trailing=lambda p: p.vol_dryup_recent + p.vol_dryup_prior,
    trailing_when_live=False, score=LOWER,
)

# Min Price's value is `price`, which is always shown, so it has no
# display-only form; a lookup in display-only mode drops it instead.
MIN_PRICE = FilterSpec(
    key="min_price", prefix="min_price", label="Minimum Price", section=SECTION,
    group=GROUP, default_enabled=True, display_only_supported=False,
    params=(Param("floor", "$", "float", 10.0, field="min_price_floor",
                  min=0.0, max=99999.0, step=1.0),),
    checks=(Check("price", "ge", lambda p: f"Min Price (${p.min_price_floor:.0f})",
                  lo="min_price_floor", flag=False),),
    lookup=LOOKUP_OFF_WHEN_DISPLAY, score=None,
)

AVG_VOL = FilterSpec(
    key="avg_vol", prefix="avg_vol", label="Average Volume (shares)",
    section=SECTION, group=GROUP, default_enabled=True,
    params=(
        Param("lookback", "Days", "int", 20, field="avg_vol_lookback", min=1, max=200),
        Param("min_vol", "Min", "float", 200000.0, field="avg_vol_min",
              field_default=200_000, min=0.0, max=999999999.0, step=10000.0,
              decimals=0),
    ),
    columns=(Column("avg_vol", "Avg Vol", lambda x: f"{x:,.0f}"),),
    checks=(Check("avg_vol", "ge", lambda p: f"Avg Volume >= {p.avg_vol_min:,.0f}",
                  lo="avg_vol_min"),),
    compute=lambda ctx: ctx.row.__setitem__(
        "avg_vol", indicators.avg_volume(
            ctx.full, lookback=ctx.params.avg_vol_lookback)),
    needs=frozenset({NEEDS_FULL}),
    trailing=lambda p: p.avg_vol_lookback, trailing_when_live=False, score=HIGHER,
)

DOLLAR_VOL = FilterSpec(
    key="dollar_vol", prefix="dollar_vol", label="Average Dollar Volume",
    section=SECTION, group=GROUP, default_enabled=True,
    params=(
        Param("lookback", "Days", "int", 20, field="dollar_vol_lookback",
              min=1, max=200),
        Param("min_dv", "Min $", "float", 5000000.0, field="dollar_vol_min",
              field_default=5_000_000, min=0.0, max=999999999999.0,
              step=1000000.0, decimals=0),
    ),
    columns=(Column("dollar_vol", "$ Vol", lambda x: f"${x:,.0f}"),),
    checks=(Check("dollar_vol", "ge",
                  lambda p: f"Dollar Vol >= ${p.dollar_vol_min:,.0f}",
                  lo="dollar_vol_min"),),
    compute=lambda ctx: ctx.row.__setitem__(
        "dollar_vol", indicators.avg_dollar_volume(
            ctx.full, lookback=ctx.params.dollar_vol_lookback)),
    needs=frozenset({NEEDS_FULL}),
    trailing=lambda p: p.dollar_vol_lookback, trailing_when_live=False,
    score=HIGHER,
)

RVOL = FilterSpec(
    key="rvol", prefix="rvol", label="Relative Volume (RVOL)", section=SECTION,
    group=GROUP,
    params=(
        Param("lookback", "Days", "int", 20, field="rvol_lookback", read=int,
              min=1, max=200),
        Param("min_ratio", "Min", "float", 1.5, field="rvol_min",
              min=0.1, max=50.0, step=0.1),
    ),
    columns=(Column("rvol", "RVOL", lambda x: f"{x:.2f}"),),
    checks=(Check("rvol", "ge", lambda p: f"RVOL >= {p.rvol_min:.1f}", lo="rvol_min"),),
    compute=lambda ctx: ctx.row.__setitem__(
        "rvol", indicators.relative_volume(
            ctx.full, lookback=ctx.params.rvol_lookback)),
    needs=frozenset({NEEDS_FULL}),
    trailing=lambda p: p.rvol_lookback + 1, trailing_when_live=False, score=HIGHER,
)

# ── Up / down volume (v9.0.0) ────────────────────────────────────────────

UD_VOL = FilterSpec(
    key="ud_vol", prefix="ud_vol", label="Up / Down Volume Ratio",
    section=SECTION, group=GROUP,
    params=(
        Param("lookback", "Days", "int", 50, field="ud_vol_lookback", read=int,
              min=2, max=504),
        Param("min_ratio", "Min", "float", 1.2, field="ud_vol_min",
              min=0.0, max=indicators.UD_VOL_CAP, step=0.05),
    ),
    columns=(Column(
        "ud_vol", "U/D Vol", lambda x: f"{x:.2f}",
        tooltip="Up / Down Volume: volume on up-close days divided by volume "
                f"on down-close days over the last N sessions. Above 1 = "
                f"accumulation. Capped at {indicators.UD_VOL_CAP:g}."),),
    checks=(Check("ud_vol", "ge",
                  lambda p: f"U/D Vol ({p.ud_vol_lookback}d) >= {p.ud_vol_min:g}",
                  lo="ud_vol_min", missing="fail", numeric=True),),
    compute=lambda ctx: ctx.row.__setitem__(
        "ud_vol", indicators.up_down_volume_ratio(
            ctx.full, lookback=ctx.params.ud_vol_lookback)),
    needs=frozenset({NEEDS_FULL}), trailing=lambda p: p.ud_vol_lookback + 1,
    score=HIGHER,
)

SPECS = (VOL_DRYUP, MIN_PRICE, AVG_VOL, DOLLAR_VOL, RVOL, UD_VOL)
