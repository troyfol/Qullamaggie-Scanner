"""Current-quarter earnings families: reported EPS / revenue, surprise $ / %,
YoY %, all read off the most recent quarter reported on or before the scan
end (real announcements preferred over finnhub calendar proxies).

Two cross-family rules, so the stages are hooks:

* NaN follows the toolbar's Earnings Data toggle (`earnings_data_only`):
  off -> NaN passes, on -> NaN fails (and is flagged red in display-only).
* A side's stages are SKIPPED while that side's Consecutive Beats row is an
  active filter (Phase 7 §7.2): the streak alone decides pass/fail then. In
  display-only beats mode the individual filters apply as normal.

The values are written by the scanner's `earnings_history` group hook from
`SOURCE_COLUMN` (the earnings_history column each family reads).
"""
from __future__ import annotations

import pandas as pd

from .formatting import _fmt_date
from .spec import (
    HIGHER, NEEDS_DATES, NEEDS_HISTORY, Column, FilterSpec, Param, flag_min,
)

GROUP = "earnings_current"
SECTION = "Per-Quarter Earnings (Zacks)"

# family -> (earnings_history column, side, stage label)
SOURCE_COLUMN: dict = {
    "reported_eps": ("reported_eps", "eps", "Reported EPS"),
    "surprise_eps_dollar": ("surprise_eps", "eps", "Surprise EPS $"),
    "surprise_eps_pct": ("surprise_eps_pct", "eps", "Surprise EPS %"),
    "reported_rev": ("reported_rev", "rev", "Reported Rev"),
    "surprise_rev_dollar": ("surprise_rev", "rev", "Surprise Rev $"),
    "surprise_rev_pct": ("surprise_rev_pct", "rev", "Surprise Rev %"),
    "yoy_eps_pct": ("yoy_eps_pct", "eps", "YoY EPS %"),
    "yoy_rev_pct": ("yoy_rev_pct", "rev", "YoY Rev %"),
}


def beats_is_active_filter(params, side: str) -> bool:
    return bool(getattr(params, f"consec_{side}_beats_enabled")
                and not getattr(params, f"consec_{side}_beats_display_only"))


def _min_filter(col: str, threshold: float, nan_passes: bool):
    """`col >= threshold OR (NaN AND nan_passes)`. A missing column means no
    earnings data anywhere: pass all when NaN passes, fail all otherwise."""
    def mask(df, c=col, t=threshold, n=nan_passes):
        if c not in df.columns:
            return pd.Series([n] * len(df), index=df.index)
        v = df[c]
        return (v >= t) | (v.isna() & n)
    return mask


def _stage(key: str):
    _src, side, label = SOURCE_COLUMN[key]

    def stage(params, bctx):
        if not (getattr(params, f"{key}_enabled")
                and not getattr(params, f"{key}_display_only")
                and not beats_is_active_filter(params, side)):
            return []
        threshold = getattr(params, f"{key}_min")
        return [(f"{label} >= {threshold:g}",
                 _min_filter(key, threshold, not params.earnings_data_only))]
    return stage


def _flag(key: str):
    def flag(params, row, fails):
        flag_min(params, row, fails, f"{key}_display_only", key, f"{key}_min")
        if params.earnings_data_only and getattr(params, f"{key}_display_only", False):
            v = row.get(key)
            if v is None or pd.isna(v):
                fails[key] = True
    return flag


def _spec(key, label, param_label, fmt, *, lo, hi, step) -> FilterSpec:
    return FilterSpec(
        key=key, prefix=key, label=label, section=SECTION, group=GROUP,
        params=(Param("min_val", param_label, "float", 0.0, field=f"{key}_min",
                      min=lo, max=hi, step=step),),
        columns=(Column(key, _HEADERS[key], fmt),),
        compute_group="earnings_history", stage_hook=_stage(key),
        # v9.0.0: the dates too — the calendar fallback (README open issue 13).
        flag_hook=_flag(key), needs=frozenset({NEEDS_HISTORY, NEEDS_DATES}),
        score=HIGHER,
        notes=f"Most recent quarter's `{SOURCE_COLUMN[key][0]}`.",
    )


_HEADERS = {
    "reported_eps": "Curr Reported EPS", "surprise_eps_dollar": "Curr Surp EPS $",
    "surprise_eps_pct": "Curr Surp EPS %", "yoy_eps_pct": "Curr YoY EPS %",
    "reported_rev": "Curr Reported Rev", "surprise_rev_dollar": "Curr Surp Rev $",
    "surprise_rev_pct": "Curr Surp Rev %", "yoy_rev_pct": "Curr YoY Rev %",
}

REPORTED_EPS = _spec("reported_eps", "Current Reported EPS (min)", "Min",
                     lambda x: f"{x:.2f}", lo=-9999.0, hi=9999.0, step=0.05)
SURPRISE_EPS_DOLLAR = _spec("surprise_eps_dollar", "Current Surprise EPS $ (min)",
                            "Min $", lambda x: f"{x:+.2f}",
                            lo=-9999.0, hi=9999.0, step=0.05)
SURPRISE_EPS_PCT = _spec("surprise_eps_pct", "Current Surprise EPS % (min)",
                         "Min %", lambda x: f"{x:+.2f}%",
                         lo=-9999.0, hi=9999.0, step=1.0)
REPORTED_REV = _spec("reported_rev", "Current Reported Revenue (min, $M)",
                     "Min $M", lambda x: f"{x:,.1f}", lo=0.0, hi=9999999.0, step=10.0)
SURPRISE_REV_DOLLAR = _spec("surprise_rev_dollar", "Current Surprise Rev $ (min, $M)",
                            "Min $M", lambda x: f"{x:+,.1f}",
                            lo=-999999.0, hi=999999.0, step=10.0)
SURPRISE_REV_PCT = _spec("surprise_rev_pct", "Current Surprise Rev % (min)",
                         "Min %", lambda x: f"{x:+.2f}%",
                         lo=-9999.0, hi=9999.0, step=1.0)
YOY_EPS_PCT = _spec("yoy_eps_pct", "Current YoY EPS % (min)", "Min %",
                    lambda x: f"{x:+.2f}%", lo=-9999.0, hi=9999.0, step=1.0)
YOY_REV_PCT = _spec("yoy_rev_pct", "Current YoY Rev % (min)", "Min %",
                    lambda x: f"{x:+.2f}%", lo=-9999.0, hi=9999.0, step=1.0)

# Last Report Date: written whenever at least one of the families above is
# live (v8.0.2), hidden by default through Hide Q Columns.
LAST_REPORT_COLUMN = Column("last_report_date", "Last Report Date", _fmt_date)

# v9.0.0 (Phase 4.5): the analyst estimate for the most recent quarter, per
# side, whenever any of that side's families above is live. Display only (no
# family of their own), hidden by default through Hide Q Columns. Finviz rows
# carry the estimate; other sources leave it blank.
ESTIMATE_COLUMNS = (
    Column("estimated_eps", "Curr Est EPS", lambda x: f"{x:.2f}"),
    Column("estimated_rev", "Curr Est Rev", lambda x: f"{x:,.1f}"),
)

SPECS = (REPORTED_EPS, SURPRISE_EPS_DOLLAR, SURPRISE_EPS_PCT, REPORTED_REV,
         SURPRISE_REV_DOLLAR, SURPRISE_REV_PCT, YOY_EPS_PCT, YOY_REV_PCT)
