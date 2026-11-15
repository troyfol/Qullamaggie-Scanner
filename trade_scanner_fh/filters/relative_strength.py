"""Relative-strength families: RS vs S&P 500 (SPY, plus the post-split
variant), RS vs NASDAQ (ONEQ), RS vs the ticker's sector ETF."""
from __future__ import annotations

from .. import indicators
from .spec import (
    HIGHER, NEEDS_BENCHMARKS, NEEDS_FULL, NEEDS_SECTOR, NEEDS_WINDOW, Check, Column,
    FilterSpec, Param,
)

GROUP = "relative_strength"
SECTION = "Trend Filters"


def _rs_span(ctx, prefix: str):
    """(frame, lookback) an RS row measures: the scan window itself when its
    Scan Window box is ticked, else the last `lookback` bars up to the End
    date. The window is already sliced to Start → End, so a lookback of its
    own length makes `relative_strength_ratio` measure exactly that span."""
    if getattr(ctx.params, f"{prefix}_scan_window", False):
        return ctx.window, len(ctx.window)
    return ctx.full, getattr(ctx.params, f"{prefix}_lookback")


def _rs_note(p, prefix: str) -> str:
    return " (scan window)" if getattr(p, f"{prefix}_scan_window", False) else ""


def _rs_params(prefix: str) -> tuple:
    return (
        Param("lookback", "Days", "int", 20, field=f"{prefix}_lookback",
              min=5, max=252),
        Param("scan_window", "Scan Window", "checkbox", False,
              field=f"{prefix}_scan_window", read=bool),
        Param("min_ratio", "Min", "float", 1.0, field=f"{prefix}_min",
              min=0.0, max=10.0, step=0.05),
    )


def _market(ctx):
    bench = ctx.benchmarks
    if not (bench and "SPY" in bench):
        return
    rs_df, rs_lb = _rs_span(ctx, "rs_market")
    ctx.row["rs_market"] = indicators.relative_strength_ratio(
        rs_df, bench["SPY"], lookback=rs_lb,
    )
    ctx.row["rs_market_post_split"] = indicators.relative_strength_post_split(
        rs_df, bench["SPY"], ctx.split_anchor, lookback=rs_lb,
    )


def _nasdaq(ctx):
    bench = ctx.benchmarks
    if not (bench and "ONEQ" in bench):
        return
    rs_df, rs_lb = _rs_span(ctx, "rs_nasdaq")
    ctx.row["rs_nasdaq"] = indicators.relative_strength_ratio(
        rs_df, bench["ONEQ"], lookback=rs_lb,
    )


def _sector(ctx):
    if not (ctx.sector_lookup and ctx.benchmarks):
        return
    etf = ctx.sector_lookup.get(ctx.symbol)
    if etf and etf in ctx.benchmarks:
        rs_df, rs_lb = _rs_span(ctx, "rs_sector")
        ctx.row["rs_sector"] = indicators.relative_strength_ratio(
            rs_df, ctx.benchmarks[etf], lookback=rs_lb,
        )


# RS S&P / RS NASDAQ fail CLOSED when the column is absent (the benchmark
# failed to load, so no ticker got a value): an enabled gate with no data must
# drop rows, not let the funnel's per-stage try/except pass them all.
RS_MARKET = FilterSpec(
    key="rs_market", prefix="rs_market", label="RS vs S&P 500 (SPY)",
    section=SECTION, group=GROUP, params=_rs_params("rs_market"),
    columns=(Column("rs_market", "RS S&P", lambda x: f"{x:.2f}"),
             Column("rs_market_post_split", "RS S&P P/S", lambda x: f"{x:.2f}")),
    checks=(Check("rs_market", "ge",
                  lambda p: f"RS S&P >= {p.rs_market_min}{_rs_note(p, 'rs_market')}",
                  lo="rs_market_min", missing="fail"),),
    compute=_market, panel_hook="_wire_rs_scan_window",
    needs=frozenset({NEEDS_FULL, NEEDS_WINDOW, NEEDS_BENCHMARKS}),
    trailing=lambda p: p.rs_market_lookback, trailing_when_live=False,
    score=HIGHER,
)

RS_NASDAQ = FilterSpec(
    key="rs_nasdaq", prefix="rs_nasdaq", label="RS vs NASDAQ (ONEQ)",
    section=SECTION, group=GROUP, params=_rs_params("rs_nasdaq"),
    columns=(Column("rs_nasdaq", "RS Nas", lambda x: f"{x:.2f}"),),
    checks=(Check("rs_nasdaq", "ge",
                  lambda p: f"RS NASDAQ >= {p.rs_nasdaq_min}{_rs_note(p, 'rs_nasdaq')}",
                  lo="rs_nasdaq_min", missing="fail"),),
    compute=_nasdaq, panel_hook="_wire_rs_scan_window",
    needs=frozenset({NEEDS_FULL, NEEDS_WINDOW, NEEDS_BENCHMARKS}),
    trailing=lambda p: p.rs_nasdaq_lookback, trailing_when_live=False,
    score=HIGHER,
)

# RS Sector deliberately lets a missing value pass (a ticker with no sector
# mapping is not a failure of this filter).
RS_SECTOR = FilterSpec(
    key="rs_sector", prefix="rs_sector", label="RS vs Sector ETF",
    section=SECTION, group=GROUP, params=_rs_params("rs_sector"),
    columns=(Column("rs_sector", "RS Sec", lambda x: f"{x:.2f}"),),
    checks=(Check("rs_sector", "ge",
                  lambda p: f"RS Sector >= {p.rs_sector_min}{_rs_note(p, 'rs_sector')}",
                  lo="rs_sector_min", nan_passes=True),),
    compute=_sector, panel_hook="_wire_rs_scan_window",
    needs=frozenset({NEEDS_FULL, NEEDS_WINDOW, NEEDS_BENCHMARKS, NEEDS_SECTOR}),
    trailing=lambda p: p.rs_sector_lookback, trailing_when_live=False,
    score=HIGHER,
)

SPECS = (RS_MARKET, RS_NASDAQ, RS_SECTOR)
