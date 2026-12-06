"""Earnings-date families: days since the last report, days until the next
(minimum), days until the next (maximum).

Custom hooks, not `Check`s, because of two rules shared across the three:

* NaN handling follows the toolbar's Earnings Dates toggle
  (`earnings_dates_only`): off -> a missing date passes, on -> it fails.
* Dates >= Data (invariant 25): a row with any most-recent-quarter earnings
  DATA value counts as having a date, so the dates filter never drops a row
  the data filter would keep. The presence mask is memoised across the three
  stages of one funnel build (`BuildContext.cache`).

The values themselves are computed by the scanner's `earnings_dates` group
hook (`_resolve_report_dates_as_of`, point-in-time against the scan end).
"""
from __future__ import annotations

import pandas as pd

from .spec import NEEDS_DATES, NEEDS_HISTORY, Column, FilterSpec, Param

GROUP = "earnings_dates"
SECTION = "Earnings Filters"

# The most-recent-quarter data columns whose presence implies a date.
DATA_COVERAGE_COLS = (
    "reported_eps", "surprise_eps_dollar", "surprise_eps_pct",
    "reported_rev", "surprise_rev_dollar", "surprise_rev_pct",
    "yoy_eps_pct", "yoy_rev_pct",
)
# v9.0.0: the display-only flag's "row has any data" test reads the SAME
# eight columns as the funnel (v8.2.0 left YoY out of the flag, so a row with
# only a YoY value and no date was kept by the funnel but flagged red in
# Display Only — invariants 6-7).
_FLAG_DATA_COLS = DATA_COVERAGE_COLS


def data_present_mask(bctx):
    """`df -> Series[bool]`: rows with at least one data column populated.
    Memoised per frame identity within one funnel build."""
    cache = bctx.cache.setdefault("_dpm", {})

    def mask_of(df):
        key = (id(df), len(df))
        hit = cache.get(key)
        if hit is not None:
            return hit
        present = [c for c in DATA_COVERAGE_COLS if c in df.columns]
        if not present:
            mask = pd.Series(False, index=df.index)
        else:
            mask = df[present].notna().any(axis=1)
        cache.clear()
        cache[key] = mask
        return mask
    return mask_of


def _row_has_any_data(row) -> bool:
    return any(
        (row.get(c) is not None) and (not pd.isna(row.get(c)))
        for c in _FLAG_DATA_COLS
    )


# ── stages ───────────────────────────────────────────────────────────────

def _since_stage(params, bctx):
    if not (params.days_since_earnings_enabled
            and not params.days_since_earnings_display_only):
        return []
    dpm = data_present_mask(bctx)
    n_ = not params.earnings_dates_only
    return [(
        f"Days Since ER {params.days_since_min}–{params.days_since_max}",
        lambda df, p=params, n=n_: (
            (df["days_since_er"] >= p.days_since_min)
            & (df["days_since_er"] <= p.days_since_max)
        ) | (df["days_since_er"].isna() & (n | dpm(df))),
    )]


def _until_stage(params, bctx):
    if not (params.days_until_earnings_enabled
            and not params.days_until_earnings_display_only):
        return []
    dpm = data_present_mask(bctx)
    n_ = not params.earnings_dates_only
    return [(
        f"Days Until ER >= {params.days_until_min}",
        lambda df, p=params, n=n_: (
            df["days_until_er"] >= p.days_until_min
        ) | (df["days_until_er"].isna() & (n | dpm(df))),
    )]


def _until_max_stage(params, bctx):
    if not (params.days_until_max_enabled
            and not params.days_until_max_display_only):
        return []
    dpm = data_present_mask(bctx)
    n_ = not params.earnings_dates_only
    return [(
        f"Days Until ER <= {params.days_until_max}",
        lambda df, p=params, n=n_: (
            (df["days_until_er"] >= 0) & (df["days_until_er"] <= p.days_until_max)
        ) | (df["days_until_er"].isna() & (n | dpm(df))),
    )]


# ── display-only flags ───────────────────────────────────────────────────

def _since_flag(params, row, fails):
    if not params.days_since_earnings_display_only:
        return
    v = row.get("days_since_er")
    if v is None or pd.isna(v):
        if params.earnings_dates_only and not _row_has_any_data(row):
            fails["days_since_er"] = True
    else:
        if not (params.days_since_min <= float(v) <= params.days_since_max):
            fails["days_since_er"] = True


def _until_flag(params, row, fails):
    if not params.days_until_earnings_display_only:
        return
    v = row.get("days_until_er")
    if v is None or pd.isna(v):
        if params.earnings_dates_only and not _row_has_any_data(row):
            fails["days_until_er"] = True
    else:
        if float(v) < params.days_until_min:
            fails["days_until_er"] = True


def _until_max_flag(params, row, fails):
    # Both min and max can target this column; either failing flags it.
    if not params.days_until_max_display_only:
        return
    v = row.get("days_until_er")
    if v is None or pd.isna(v):
        if params.earnings_dates_only and not _row_has_any_data(row):
            fails["days_until_er"] = True
    else:
        if not (0 <= float(v) <= params.days_until_max):
            fails["days_until_er"] = True


_NEEDS = frozenset({NEEDS_DATES, NEEDS_HISTORY})

DAYS_SINCE = FilterSpec(
    key="days_since_er", prefix="days_since_earnings",
    label="Days Since Last Earnings", section=SECTION, group=GROUP,
    params=(
        Param("min_days", "Min", "int", 0, field="days_since_min", min=0, max=365),
        Param("max_days", "Max", "int", 90, field="days_since_max", min=0, max=365),
    ),
    columns=(Column("days_since_er", "Days Since ER", lambda x: str(int(x))),),
    compute_group="earnings_dates", stage_hook=_since_stage, flag_hook=_since_flag,
    needs=_NEEDS, score=None,
)

DAYS_UNTIL = FilterSpec(
    key="days_until_er", prefix="days_until_earnings",
    label="Days Until Next Earnings", section=SECTION, group=GROUP,
    params=(Param("min_days", "Min", "int", 5, field="days_until_min",
                  min=0, max=365),),
    columns=(Column("days_until_er", "Days Until ER", lambda x: str(int(x))),),
    compute_group="earnings_dates", stage_hook=_until_stage, flag_hook=_until_flag,
    needs=_NEEDS, score=None,
    # v9.3.0 (BUG-9.2.0-03): on a past End "the next report" is the one that
    # actually came next, not necessarily one announced by then.
    point_in_time=False, hindsight=True,
)

DAYS_UNTIL_MAX = FilterSpec(
    key="days_until_er_max", prefix="days_until_max",
    label="Days Until ER (Max)", section=SECTION, group=GROUP,
    params=(Param("max_days", "Max", "int", 0, field="days_until_max",
                  min=0, max=365),),
    compute_group="earnings_dates", stage_hook=_until_max_stage,
    flag_hook=_until_max_flag, needs=_NEEDS, score=None,
    point_in_time=False, hindsight=True,                    # v9.3.0, as above
    notes="Writes no column of its own: it reads days_until_er.",
)

SPECS = (DAYS_SINCE, DAYS_UNTIL, DAYS_UNTIL_MAX)


def compute_group(ctx) -> None:
    """Days since / until the last / next report, resolved AS OF the scan end
    (`scanner._resolve_report_dates_as_of`), not as of today. Runs once when
    any of the three families is live and the dates lookup was loaded."""
    p = ctx.params
    if not (any(spec.is_live(p) for spec in SPECS) and ctx.earnings_lookup):
        return
    from ..scanner import _resolve_report_dates_as_of
    last_e, next_e = ctx.earnings_lookup.get(ctx.symbol, (None, None))
    last_e, next_e = _resolve_report_dates_as_of(
        last_e, next_e, ctx.end_ts,
        (ctx.history_lookup or {}).get(ctx.symbol),
        after_close_cutoff=ctx.after_close_cutoff,         # 9.3.0, BUG-9.2.0-04
    )
    row, end_ts = ctx.row, ctx.end_ts
    if last_e is not None:
        row["days_since_er"] = (end_ts - last_e).days
        row["_last_er_date"] = last_e       # hover tooltip (v8.0.2)
    if next_e is not None:
        row["days_until_er"] = (next_e - end_ts).days
        row["_next_er_date"] = next_e       # hover tooltip (v8.0.2)
