"""Earnings-derived metrics (v9.0.0, Phase 4): EPS / revenue - price
divergence, SUE, and Beat N of the last M quarters.

All of them read the quarter-series point-in-time slice — `past_pref` from the
earnings_history group hook (`filters/earnings_block.py`): report date on or
before the scan end, real announcements over finnhub calendar proxies — laid
on the FISCAL grid by period_ending (`earnings_series.FiscalGrid`). Slot 0 is
the newest fiscal quarter in the slice; a quarter the slice does not hold
leaves its slot empty. So a late filing (a Q1 announced before its Q4) is a
hole until the Q4 is reported, and a back-dated scan sees exactly the
quarters reported by its End. No change to `earnings_history.parquet`.

Fail closed, like every v9.0.0 family: N/A fails the funnel, and Display Only
leaves an N/A cell uncoloured.
"""
from __future__ import annotations

import numpy as np
import pandas as pd

from .. import earnings_series as es
from .. import indicators
from .spec import HIGHER, NEEDS_FULL, NEEDS_HISTORY, Check, Column, FilterSpec, Param

GROUP = "earnings_metrics"
SECTION = "Earnings Filters"
BEATS_SECTION = "Per-Quarter Earnings (Zacks)"

# Sessions between two reports, generously (a quarter is ~63) — the same
# allowance Earnings Reaction uses for its split-seam quarantine reach.
SESSIONS_PER_REPORT = 95

PRICE_BASES = (("report", "Report-aligned"), ("bars252", "252 bars"))
PRICE_BARS = 252

SUE_METHODS = ((es.SUE_ANALYST, "Analyst"), (es.SUE_TIME_SERIES, "Time-series"))

_SIDE_WORD = {"eps": "EPS", "rev": "Rev"}


def _pct1(x) -> str:
    return f"{x:+.1f}%"


def _pp1(x) -> str:
    return f"{x:+.1f}"


# ── EPS / Rev - price divergence ─────────────────────────────────────────

def _div_compute(side: str):
    key = f"{side}_price_div"

    def compute(ctx, grid):
        p, row = ctx.params, ctx.row
        base = getattr(p, f"{key}_base") if side == "eps" else None
        growth = es.ttm_growth(grid.values(f"reported_{side}"), base=base)
        anchor_row = None
        if getattr(p, f"{key}_basis") == "bars252":
            chg, anchor = indicators.price_change_pct(ctx.full, bars=PRICE_BARS)
        else:
            # Quarter 5's report date: the day the prior TTM became known.
            # Never a proxy date (owner decision, 2026-11-15: a finnhub proxy
            # is period_ending + 30 days, no event happened on it).
            anchor_row = grid.row_at(4)
            chg, anchor = float("nan"), None
            if anchor_row is not None and not _is_proxy(anchor_row):
                rd = anchor_row.get("report_date")
                if rd is not None and not pd.isna(rd):
                    chg, anchor = indicators.price_change_pct(ctx.full, since=rd)
        row[f"{side}_ttm_growth"] = growth
        row[f"{side}_price_chg"] = chg
        row[key] = (growth - chg if np.isfinite(growth) and np.isfinite(chg)
                    else float("nan"))
        # Table-internal, for the cell tooltips.
        newest = grid.row_at(0)
        row[f"_{key}_basis"] = (
            getattr(p, f"{key}_basis"),
            None if anchor is None else anchor.date().isoformat(),
            _iso_month(None if newest is None else newest.get("period_ending")),
            _iso_month(None if anchor_row is None
                       else anchor_row.get("period_ending")),
        )
    return compute


def _is_proxy(q) -> bool:
    v = q.get("report_date_proxy")
    return v is not None and not pd.isna(v) and bool(v)


def _iso_month(v):
    if v is None or pd.isna(v):
        return None
    return pd.Timestamp(v).strftime("%Y-%m")


def _div_trailing(key: str):
    def trailing(p) -> int:
        if getattr(p, f"{key}_basis") == "bars252":
            return PRICE_BARS + 1
        return 5 * SESSIONS_PER_REPORT + 1
    return trailing


def _div_label(side: str):
    key = f"{side}_price_div"

    def label(p) -> str:
        basis = dict(PRICE_BASES).get(getattr(p, f"{key}_basis"), "?").lower()
        return (f"{_SIDE_WORD[side]}-Price Div ({basis}) >= "
                f"{getattr(p, f'{key}_min'):+g}pp")
    return label


_DIV_GROWTH_TIP = {
    "eps": ("TTM EPS growth %: the last four fiscal quarters' EPS against the "
            "four before them, (now - prior) / |prior|. N/A when any of the "
            "eight quarters is missing or the prior TTM is below the row's "
            "Base."),
    "rev": ("TTM revenue growth %: the last four fiscal quarters' revenue "
            "against the four before them. N/A when any of the eight quarters "
            "is missing or the prior TTM revenue is not positive."),
}
_DIV_PRICE_TIP = ("Price change % to the scan End close, from the close on the "
                  "report date of the 5th-newest quarter (the day the prior "
                  "TTM became known; Report-aligned) or from 252 bars back.")


def _divergence(side: str) -> FilterSpec:
    key = f"{side}_price_div"
    word = _SIDE_WORD[side]
    params = []
    if side == "eps":
        params.append(Param(
            "base", "Base $", "float", 0.20, field=f"{key}_base",
            min=-9999.0, max=9999.0, step=0.05, decimals=2,
            tooltip="The prior TTM EPS must be at least this, or the growth "
                    "is N/A (negative and tiny bases)."))
    params += [
        Param("basis", "Price from", "combo", "report", field=f"{key}_basis",
              read=lambda v: v or "report", width=130, choices=PRICE_BASES),
        Param("min_pp", "Min pp", "float", 25.0, field=f"{key}_min",
              min=-9999.0, max=9999.0, step=5.0),
    ]
    return FilterSpec(
        key=key, prefix=key, section=SECTION, group=GROUP,
        label=f"{'EPS' if side == 'eps' else 'Revenue'}-Price Divergence (TTM)",
        params=tuple(params),
        columns=(
            Column(f"{side}_ttm_growth", f"TTM {word} Grw%", _pct1,
                   tooltip=_DIV_GROWTH_TIP[side]),
            Column(f"{side}_price_chg", f"Price Chg% ({word})", _pct1,
                   tooltip=_DIV_PRICE_TIP),
            Column(key, f"{word}-Price Div", _pp1,
                   tooltip=f"{word}-price divergence: TTM {word} growth % minus "
                           f"the price change %, in percentage points. High = "
                           f"the fundamentals have outrun the price."),
        ),
        checks=(Check(key, "ge", _div_label(side), lo=f"{key}_min",
                      missing="fail", numeric=True),),
        compute_group="earnings_history",
        needs=frozenset({NEEDS_FULL, NEEDS_HISTORY}),
        trailing=_div_trailing(key), score=HIGHER,
    )


EPS_PRICE_DIV = _divergence("eps")
REV_PRICE_DIV = _divergence("rev")


# ── SUE ──────────────────────────────────────────────────────────────────

def _sue_compute(side: str):
    key = f"sue_{side}"

    def compute(ctx, grid):
        p, row = ctx.params, ctx.row
        method = getattr(p, f"{key}_method")
        value, n = es.sue(grid, side, method=method,
                          lookback=getattr(p, f"{key}_lookback"),
                          min_quarters=getattr(p, f"{key}_min_quarters"))
        row[key] = value
        row[f"_{key}_basis"] = (method, int(n), int(getattr(p, f"{key}_lookback")))
    return compute


def _sue_label(side: str):
    key = f"sue_{side}"

    def label(p) -> str:
        method = dict(SUE_METHODS).get(getattr(p, f"{key}_method"), "?").lower()
        return (f"SUE {_SIDE_WORD[side]} ({method}, "
                f"{getattr(p, f'{key}_lookback')}q, min "
                f"{getattr(p, f'{key}_min_quarters')}) >= "
                f"{getattr(p, f'{key}_min'):g}")
    return label


def _sue(side: str) -> FilterSpec:
    key = f"sue_{side}"
    word = _SIDE_WORD[side]
    return FilterSpec(
        key=key, prefix=key, section=SECTION, group=GROUP,
        label=f"SUE — {'EPS' if side == 'eps' else 'Revenue'} (standardized surprise)",
        params=(
            Param("method", "Method", "combo", es.SUE_ANALYST,
                  field=f"{key}_method", read=lambda v: v or es.SUE_ANALYST,
                  width=120, choices=SUE_METHODS),
            Param("lookback", "Lookback Q", "int", 8, field=f"{key}_lookback",
                  read=int, min=2, max=40),
            Param("min_quarters", "Min Q", "int", 6,
                  field=f"{key}_min_quarters", read=int, min=2, max=40),
            Param("min_sue", "Min", "float", 1.5, field=f"{key}_min",
                  min=-99.0, max=99.0, step=0.1, decimals=2),
        ),
        columns=(Column(
            key, f"SUE {word}", lambda x: f"{x:+.2f}",
            tooltip=f"SUE ({word}): the newest quarter's surprise in standard "
                    f"deviations. Analyst: surprise $ over the SD of the last "
                    f"Lookback quarters' surprises (finviz estimates, so "
                    f"coverage follows them). Time-series: the change from "
                    f"four quarters earlier over the SD of that change. N/A "
                    f"under Min Q quarters or with zero deviation."),),
        checks=(Check(key, "ge", _sue_label(side), lo=f"{key}_min",
                      missing="fail", numeric=True),),
        compute_group="earnings_history", needs=frozenset({NEEDS_HISTORY}),
        score=HIGHER,
    )


SUE_EPS = _sue("eps")
SUE_REV = _sue("rev")


# ── Beat N of the last M ─────────────────────────────────────────────────

def _beats_compute(side: str):
    key = f"beats_nm_{side}"

    def compute(ctx, grid):
        p, row = ctx.params, ctx.row
        m = int(getattr(p, f"{key}_m"))
        thr = float(getattr(p, f"{key}_threshold_pct"))
        row[key] = es.beats_n_of_m(grid.values(f"surprise_{side}_pct"), m, thr)
        row[f"_{key}_basis"] = (m, thr)
    return compute


def _beats_label(side: str):
    key = f"beats_nm_{side}"

    def label(p) -> str:
        return (f"{_SIDE_WORD[side]} Beats >= {getattr(p, f'{key}_min')} of "
                f"last {getattr(p, f'{key}_m')} "
                f"(>{getattr(p, f'{key}_threshold_pct'):g}%)")
    return label


def _beats(side: str) -> FilterSpec:
    key = f"beats_nm_{side}"
    word = _SIDE_WORD[side]
    return FilterSpec(
        key=key, prefix=key, section=BEATS_SECTION, group=GROUP,
        label=f"{'EPS' if side == 'eps' else 'Revenue'} Beats — N of last M",
        params=(
            Param("m", "Of last M", "int", 4, field=f"{key}_m", read=int,
                  min=1, max=20),
            Param("threshold_pct", "Threshold %", "float", 0.0,
                  field=f"{key}_threshold_pct", min=-9999.0, max=9999.0, step=0.5),
            Param("min_count", "Min N", "int", 3, field=f"{key}_min", read=int,
                  min=0, max=20),
        ),
        columns=(Column(
            key, f"{word} Beats N/M", lambda x: str(int(x)),
            tooltip=f"How many of the last M fiscal quarters beat the {word} "
                    f"estimate by more than the row's Threshold %. A quarter "
                    f"with no surprise figure, or missing, is a miss."),),
        checks=(Check(key, "ge", _beats_label(side), lo=f"{key}_min",
                      missing="fail", numeric=True),),
        compute_group="earnings_history", needs=frozenset({NEEDS_HISTORY}),
        score=HIGHER,
    )


BEATS_NM_EPS = _beats("eps")
BEATS_NM_REV = _beats("rev")


SPECS = (EPS_PRICE_DIV, REV_PRICE_DIV, SUE_EPS, SUE_REV, BEATS_NM_EPS,
         BEATS_NM_REV)

_COMPUTE = {
    EPS_PRICE_DIV.key: _div_compute("eps"),
    REV_PRICE_DIV.key: _div_compute("rev"),
    SUE_EPS.key: _sue_compute("eps"),
    SUE_REV.key: _sue_compute("rev"),
    BEATS_NM_EPS.key: _beats_compute("eps"),
    BEATS_NM_REV.key: _beats_compute("rev"),
}


def _slots_needed(spec, p) -> int:
    if spec.key.endswith("_price_div"):
        return 8
    if spec.key.startswith("sue_"):
        lb = int(getattr(p, f"{spec.prefix}_lookback"))
        return lb + (4 if getattr(p, f"{spec.prefix}_method")
                     == es.SUE_TIME_SERIES else 0)
    return int(getattr(p, f"{spec.prefix}_m"))


def populate(ctx, past_pref) -> None:
    """Write every live Phase 4 family's columns for one ticker. Called by
    the earnings_history group hook with its `past_pref`, so these metrics
    read exactly the slice the quarter-series filters read."""
    p = ctx.params
    live = [s for s in SPECS if s.is_live(p)]
    if not live:
        return
    grid = es.FiscalGrid(past_pref, max(_slots_needed(s, p) for s in live))
    for spec in live:
        _COMPUTE[spec.key](ctx, grid)
