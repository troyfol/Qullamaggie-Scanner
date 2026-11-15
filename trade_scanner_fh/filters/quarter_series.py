"""The eight quarter-series families — Consecutive EPS / Rev Beats, YoY EPS /
Rev Growth, and the four Accelerating Quarters rows — and their Period Avg /
Max sub-filters.

All eight read the same point-in-time slice (`report_date <= end_ts`, real
announcements over proxies) through `earnings_series`; the values are written
by the scanner's `earnings_history` group hook. Each row also declares its
Hide Q Columns types (one "(all cols)" tick, and a "Dates" tick for the rows
whose run dates are columns) and, where it has one, the V header tooltip.
"""
from __future__ import annotations

import pandas as pd

from .formatting import _fmt_date, _fmt_period_pct
from .spec import HIGHER, NEEDS_HISTORY, Check, Column, FilterSpec, Param

GROUP = "quarter_series"
BEATS_SECTION = "Per-Quarter Earnings (Zacks)"
GROWTH_SECTION = "Consecutive YoY Growth"
ACCEL_SECTION = "Consecutive Accelerating Quarters"

PERIOD_STATS = (("period_avg", "Avg %", "Period Avg"),
                ("period_max", "Max %", "Period Max"))

# What each V column measures, for its header and cell tooltips (v8.2.0).
V_METRIC: dict = {
    "consec_eps_growth": "YoY EPS growth %",
    "consec_rev_growth": "YoY revenue growth %",
    "accel_eps_surp": "EPS surprise %",
    "accel_rev_surp": "Revenue surprise %",
    "accel_eps_yoy": "YoY EPS growth %",
    "accel_rev_yoy": "YoY revenue growth %",
}


def v_header_tooltip(prefix: str) -> str:
    metric = V_METRIC[prefix]
    if prefix.startswith("accel_"):
        rule = ("Each quarter in the run is at least the row's Step pp\n"
                "(percentage points) above the one before, and the first\n"
                "quarter is at or above Start %.")
    else:
        rule = ("Every quarter in the run is at or above the row's Growth %.\n"
                "It does not have to accelerate, so the end can be lower\n"
                "than the start.")
    return (f"V = {metric} in the first (oldest) and last (newest)\n"
            f"quarter of the run this filter found, shown as start -> end.\n"
            f"{rule}\n"
            f"The run is the one the row's Series setting picked (Longest\n"
            f"by default), so it may not end on the latest quarter;\n"
            f"Span / Start / End show when it ran. The count beside it is\n"
            f"the number of quarters in the run; Avg / Max cover them all.")


def series_mode(params, prefix: str) -> str:
    return ("backward" if getattr(params, f"{prefix}_backward_only")
            else getattr(params, f"{prefix}_selection"))


def _period_params(key: str) -> tuple:
    out = []
    for stat, label, _word in PERIOD_STATS:
        out.append(Param(f"{stat}_on", label, "checkbox", False,
                         field=f"{key}_{stat}_enabled", read=bool))
        out.append(Param(f"{stat}_min", ">=", "float", 0.0,
                         field=f"{key}_{stat}_min",
                         read=lambda v: float(v or 0.0),
                         min=-9999.0, max=9999.0, step=1.0))
    return tuple(out)


def _period_fields(key: str) -> tuple:
    return tuple(f"{key}_{stat}_{part}" for stat, _l, _w in PERIOD_STATS
                 for part in ("enabled", "min"))


_SELECTION = Param("selection", "Series", "combo", "longest", width=120,
                   choices=(("longest", "Longest"), ("most_recent", "Most Recent")))


def _selection(key):
    return Param(_SELECTION.name, _SELECTION.label, _SELECTION.kind,
                 _SELECTION.default, field=f"{key}_selection",
                 width=_SELECTION.width, choices=_SELECTION.choices)


def _backward(key, default):
    return Param("backward_only", "Backward Only", "checkbox", default,
                 field=f"{key}_backward_only", read=bool)


# ── Consecutive Beats ────────────────────────────────────────────────────

def _beats(side: str, label: str, stage_label: str) -> FilterSpec:
    key = f"consec_{side}_beats"
    return FilterSpec(
        key=key, prefix=key, label=label, section=BEATS_SECTION, group=GROUP,
        params=(
            Param("min_count", "Min", "int", 3, field=f"{key}_min", read=int,
                  min=0, max=50),
            Param("threshold_pct", "Threshold %", "float", 0.0,
                  field=f"{key}_threshold_pct", min=-9999.0, max=9999.0, step=0.5),
            Param("quarter_cap", "Q Cap", "int", 0, field=f"{key}_quarter_cap",
                  read=int, min=0, max=20),
            _selection(key), _backward(key, True), *_period_params(key),
        ),
        deferred_fields=_period_fields(key),
        checks=(Check(key, "ge",
                      lambda p, k=key, s=stage_label: (
                          f"{s} >= {getattr(p, f'{k}_min')} "
                          f"(>{getattr(p, f'{k}_threshold_pct'):g}%, "
                          f"{series_mode(p, k)})"),
                      lo=f"{key}_min", missing="fail"),),
        compute_group="earnings_history", panel_hook="_wire_beats_row",
        needs=frozenset({NEEDS_HISTORY}), score=HIGHER,
        notes="Counter + Q-X blocks are laid out by the table, not RESULT_COLUMNS.",
    )


CONSEC_EPS_BEATS = _beats("eps", "Consecutive EPS Beats", "Consec EPS Beats")
CONSEC_REV_BEATS = _beats("rev", "Consecutive Rev Beats", "Consec Rev Beats")


# ── Consecutive YoY Growth ───────────────────────────────────────────────

def _growth(side: str, label: str, stage_label: str, col_label: str) -> FilterSpec:
    key = f"consec_{side}_growth"
    return FilterSpec(
        key=key, prefix=key, label=label, section=GROWTH_SECTION, group=GROUP,
        params=(
            Param("min_count", "Min", "int", 3, field=f"{key}_min", read=int,
                  min=0, max=50),
            Param("threshold_pct", "Growth %", "float", 0.0,
                  field=f"{key}_threshold_pct", min=-9999.0, max=9999.0, step=1.0),
            Param("quarter_cap", "Q Cap", "int", 0, field=f"{key}_quarter_cap",
                  read=int, min=0, max=40),
            _selection(key), _backward(key, False), *_period_params(key),
        ),
        deferred_fields=_period_fields(key),
        columns=(
            Column(key, col_label, lambda x: str(int(x))),
            Column(f"{key}_span", f"{col_label} Span", str),
            Column(f"{key}_vals", f"{col_label} V", str,
                   tooltip=v_header_tooltip(key)),
            Column(f"{key}_start_date", f"{col_label} Start", _fmt_date),
            Column(f"{key}_end_date", f"{col_label} End", _fmt_date),
            Column(f"{key}_period_avg", f"{col_label} Avg", _fmt_period_pct),
            Column(f"{key}_period_max", f"{col_label} Max", _fmt_period_pct),
        ),
        checks=(Check(key, "ge",
                      lambda p, k=key, s=stage_label: (
                          f"{s} >= {getattr(p, f'{k}_min')} "
                          f"(>={getattr(p, f'{k}_threshold_pct'):g}%, "
                          f"{series_mode(p, k)})"),
                      lo=f"{key}_min", missing="fail", numeric=True),),
        compute_group="earnings_history", panel_hook="_wire_series_row",
        needs=frozenset({NEEDS_HISTORY}), score=HIGHER,
    )


CONSEC_EPS_GROWTH = _growth("eps", "Consecutive YoY EPS Growth",
                            "Consec YoY EPS Growth", "Consec YoY EPS Grw")
CONSEC_REV_GROWTH = _growth("rev", "Consecutive YoY Rev Growth",
                            "Consec YoY Rev Growth", "Consec YoY Rev Grw")


# ── Accelerating Quarters ────────────────────────────────────────────────

def _accel(key: str, label: str, stage_label: str, col_label: str) -> FilterSpec:
    return FilterSpec(
        key=key, prefix=key, label=label, section=ACCEL_SECTION, group=GROUP,
        params=(
            Param("min_start_pct", "Start %", "float", 0.0,
                  field=f"{key}_min_start_pct", min=-9999.0, max=9999.0, step=1.0),
            Param("min_step_pct", "Step pp", "float", 5.0,
                  field=f"{key}_min_step_pct", min=0.0, max=9999.0, step=1.0),
            Param("min_count", "Min Count", "int", 3, field=f"{key}_min_count",
                  read=int, min=2, max=40),
            Param("quarter_cap", "Q Cap", "int", 0, field=f"{key}_quarter_cap",
                  read=int, min=0, max=40),
            _selection(key), _backward(key, False), *_period_params(key),
        ),
        deferred_fields=_period_fields(key),
        columns=(
            Column(f"{key}_len", f"{col_label} Q", lambda x: str(int(x))),
            Column(f"{key}_span", f"{col_label} Span", str),
            Column(f"{key}_vals", f"{col_label} V", str,
                   tooltip=v_header_tooltip(key)),
            Column(f"{key}_start_date", f"{col_label} Start", _fmt_date),
            Column(f"{key}_end_date", f"{col_label} End", _fmt_date),
            Column(f"{key}_period_avg", f"{col_label} Avg", _fmt_period_pct),
            Column(f"{key}_period_max", f"{col_label} Max", _fmt_period_pct),
        ),
        checks=(Check(f"{key}_len", "ge",
                      lambda p, k=key, s=stage_label: (
                          f"{s} >= {getattr(p, f'{k}_min_count')}q "
                          f"(start >={getattr(p, f'{k}_min_start_pct'):g}%, "
                          f"step >={getattr(p, f'{k}_min_step_pct'):g}pp, "
                          f"{series_mode(p, k)})"),
                      lo=f"{key}_min_count", missing="fail", numeric=True),),
        compute_group="earnings_history", panel_hook="_wire_series_row",
        needs=frozenset({NEEDS_HISTORY}), score=HIGHER,
    )


ACCEL_EPS_SURP = _accel("accel_eps_surp", "Accel Quarters — EPS Surprise",
                        "Accel EPS Surp", "Accel EPS Surp")
ACCEL_REV_SURP = _accel("accel_rev_surp", "Accel Quarters — Rev Surprise",
                        "Accel Rev Surp", "Accel Rev Surp")
ACCEL_EPS_YOY = _accel("accel_eps_yoy", "Accel Quarters — YoY EPS Growth",
                       "Accel YoY EPS", "Accel YoY EPS")
ACCEL_REV_YOY = _accel("accel_rev_yoy", "Accel Quarters — YoY Rev Growth",
                       "Accel YoY Rev", "Accel YoY Rev")

SPECS = (CONSEC_EPS_BEATS, CONSEC_REV_BEATS, CONSEC_EPS_GROWTH, CONSEC_REV_GROWTH,
         ACCEL_EPS_SURP, ACCEL_REV_SURP, ACCEL_EPS_YOY, ACCEL_REV_YOY)

# Stage labels in funnel order (Period Avg / Max stages follow every other).
STAGE_LABELS = {s.key: c for s, c in (
    (CONSEC_EPS_BEATS, "Consec EPS Beats"), (CONSEC_REV_BEATS, "Consec Rev Beats"),
    (CONSEC_EPS_GROWTH, "Consec YoY EPS Growth"),
    (CONSEC_REV_GROWTH, "Consec YoY Rev Growth"),
    (ACCEL_EPS_SURP, "Accel EPS Surp"), (ACCEL_REV_SURP, "Accel Rev Surp"),
    (ACCEL_EPS_YOY, "Accel YoY EPS"), (ACCEL_REV_YOY, "Accel YoY Rev"),
)}


def series_type_labels() -> tuple:
    """Hide Q Columns: one "(all cols)" tick per series filter."""
    return tuple((f"series_{s.prefix}", f"{STAGE_LABELS[s.key]} (all cols)")
                 for s in SPECS)


def date_type_prefixes() -> tuple:
    """The series filters whose run Start / End dates are columns."""
    return tuple(s.prefix for s in SPECS if any(
        c.key == f"{s.prefix}_start_date" for c in s.columns))


def date_type_labels() -> tuple:
    return tuple((f"dates_{p}", f"{STAGE_LABELS[p]} Dates")
                 for p in date_type_prefixes())


def _series_stage(col: str, minimum):
    def mask(df, c=col, m=minimum):
        if c not in df.columns:
            return pd.Series([False] * len(df), index=df.index)
        return pd.to_numeric(df[c], errors="coerce") >= m
    return mask


def period_stats_stages(params, bctx) -> list:
    """Each is a SECOND gate on a series filter that is already filtering:
    it can only narrow that filter's rows. Gated on the explicit `_enabled`
    toggle, never on the threshold's value (so `>= 0` is expressible)."""
    stages = []
    for spec in SPECS:
        prefix = spec.prefix
        if not (getattr(params, f"{prefix}_enabled")
                and not getattr(params, f"{prefix}_display_only")):
            continue
        for stat, _label, word in PERIOD_STATS:
            if not getattr(params, f"{prefix}_{stat}_enabled", False):
                continue
            bar = getattr(params, f"{prefix}_{stat}_min", 0.0)
            stages.append((f"{STAGE_LABELS[spec.key]} {word} >= {bar:g}%",
                           _series_stage(f"{prefix}_{stat}", bar)))
    return stages
