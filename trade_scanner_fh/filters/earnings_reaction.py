"""Earnings reaction (v9.0.0): the price move after an earnings report,
computed locally from OHLCV — never finviz's `priceReactionData`, which is
not point-in-time and covers one source.

Which reports count:

* `report_date <= end_ts` (point-in-time), read from the bars up to the scan
  end only;
* REAL announcement dates only. A `report_date_proxy` row is never used (owner
  decision, 2026-11-15): finnhub stamps a proxy at period_ending + 30 days
  when it has no real date — about five weeks before the real report (median
  +65 days) — so no earnings event happened on it, and a "reaction" there is
  an ordinary price move. Every proxy in the store is the only row of its
  quarter, so there is no real row to prefer it against.

Modes: Last report (the newest report; N/A while its first session has not
closed — owner decision), Worst of last N and Average of last N (the last N
reports that have a reaction). The measurement itself is
`indicators.earnings_reaction_one`.
"""
from __future__ import annotations

import numpy as np
import pandas as pd

from .. import indicators
from .spec import HIGHER, NEEDS_FULL, NEEDS_HISTORY, Check, Column, FilterSpec, Param

GROUP = "earnings_reaction"
SECTION = "Earnings Filters"

MODES = (("last", "Last report"), ("worst", "Worst of last N"),
         ("average", "Average of last N"))

# Sessions between two reports, generously (a quarter is ~63): the trailing
# reach used by the split-seam quarantine. Over-stating is the safe side.
SESSIONS_PER_REPORT = 95


def real_reports_as_of(hist, end_ts, *, after_close_cutoff: bool = False) -> list:
    """`[(report_date, report_time)]`, newest first: the ticker's real
    announcement dates on or before `end_ts`, one entry per date (the first
    row of a date wins). numpy, not pandas: this runs per ticker.

    9.3.0 (BUG-9.2.0-04): with `after_close_cutoff` (a bar after End), a
    report dated End counts only when it came before the open."""
    if hist is None or len(hist) == 0 or "report_date" not in hist.columns:
        return []
    rd = hist["report_date"]
    if not pd.api.types.is_datetime64_any_dtype(rd):
        rd = pd.to_datetime(rd, errors="coerce")
    if getattr(rd.dt, "tz", None) is not None:
        rd = rd.dt.tz_localize(None)
    vals = rd.to_numpy(dtype="datetime64[ns]")
    keep = ~np.isnat(vals) & (vals <= np.datetime64(pd.Timestamp(end_ts), "ns"))
    if after_close_cutoff and keep.any():
        from ..scanner import known_mask
        keep &= known_mask(rd, hist["report_time"].tolist() if "report_time" in hist.columns
                           else None, end_ts, after_close_cutoff=True)
    if "report_date_proxy" in hist.columns:
        keep &= ~(hist["report_date_proxy"].to_numpy() == True)  # noqa: E712
    if not keep.any():
        return []
    days = vals[keep].astype("datetime64[D]")
    times = (hist["report_time"].to_numpy()[keep] if "report_time" in hist.columns
             else np.full(len(days), None, dtype=object))
    order = np.argsort(-days.astype(np.int64), kind="stable")
    out, seen = [], set()
    for i in order:
        d = days[i]
        if d in seen:
            continue
        seen.add(d)
        tm = times[i]
        out.append((pd.Timestamp(d), None if tm is None or pd.isna(tm) else str(tm)))
    return out


def _compute(ctx):
    p, row = ctx.params, ctx.row
    hist = (ctx.history_lookup or {}).get(ctx.symbol)
    reports = real_reports_as_of(hist, ctx.end_ts, after_close_cutoff=ctx.after_close_cutoff)
    res = indicators.earnings_reaction(
        ctx.full, reports, sessions=p.er_reaction_sessions,
        mode=p.er_reaction_mode, n=p.er_reaction_n)
    row["er_reaction"] = res["value"]
    # Table-internal, for the cell tooltip.
    row["_er_reaction_basis"] = (p.er_reaction_mode, int(p.er_reaction_n),
                                 int(p.er_reaction_sessions))
    if res["dates"]:
        row["_er_reaction_dates"] = [d.date().isoformat() for d in res["dates"]]
        row["_er_reaction_sessions"] = int(res["sessions"])
    if res["time"] is not None:
        row["_er_reaction_time"] = res["time"]
    if res["pending"] is not None:
        row["_er_reaction_pending"] = res["pending"].date().isoformat()


def _trailing(p) -> int:
    k = 1 if p.er_reaction_mode == "last" else max(1, int(p.er_reaction_n))
    return k * SESSIONS_PER_REPORT + int(p.er_reaction_sessions) + 1


def _label(p) -> str:
    n = p.er_reaction_n
    mode = {"worst": f"worst of last {n}",
            "average": f"avg of last {n}"}.get(p.er_reaction_mode, "last report")
    return (f"ER Reaction ({p.er_reaction_sessions} sessions, {mode}) "
            f">= {p.er_reaction_min:+g}%")


ER_REACTION = FilterSpec(
    key="er_reaction", prefix="er_reaction", label="Earnings Reaction % (price)",
    section=SECTION, group=GROUP,
    params=(
        Param("sessions", "Sessions", "int", 3, field="er_reaction_sessions",
              read=int, min=1, max=20),
        Param("mode", "Mode", "combo", "last", field="er_reaction_mode",
              read=lambda v: v or "last", width=150, choices=MODES),
        Param("n", "N", "int", 4, field="er_reaction_n", read=int, min=1, max=12,
              tooltip="How many reports Worst / Average look at."),
        Param("min_pct", "Min %", "float", -5.0, field="er_reaction_min",
              min=-100.0, max=500.0, step=1.0),
    ),
    columns=(Column(
        "er_reaction", "ER Reaction%", lambda x: f"{x:+.1f}%",
        tooltip="Earnings Reaction: the close N sessions after an earnings "
                "report versus the close before it, in %. Before-the-open "
                "reports count the report day as session 1. Real report "
                "dates only; hover a cell for the report(s) measured."),),
    checks=(Check("er_reaction", "ge", _label, lo="er_reaction_min",
                  missing="fail", numeric=True),),
    compute=_compute, needs=frozenset({NEEDS_FULL, NEEDS_HISTORY}),
    trailing=_trailing, score=HIGHER,
)

SPECS = (ER_REACTION,)
