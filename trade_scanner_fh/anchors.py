"""Match-colour anchoring (moved out of gui/widgets.py in 9.3.0).

Every results cell has an "anchor date": the date that drives its
date-match colour (a gap value -> its gap date, a Q-i value -> that
quarter's report date, a date column -> itself). The colour engine
(`coloring.py`) pairs anchors with earnings report dates. Qt-free, so the
engine runs from the command line too (the CLI exe leaves the `gui` package
and PyQt6 out); gui/widgets.py re-exports every name.
"""
from __future__ import annotations

import re

import pandas as pd

from .filters import registry as _reg

# Q-i columns: `q{int}_{rest}` (the same pattern as gui/widgets._Q_COL_RE).
_Q_COL_RE = re.compile(r"^q(\d+)_(.+)$")

#: The series filters' Start / End report-date columns. Real report dates, so
#: they anchor their own date-match colour like Last Report Date does.
_RUN_DATE_KEYS: frozenset = frozenset(
    k for p in _reg.quarter_series.date_type_prefixes()
    for k in (f"{p}_start_date", f"{p}_end_date"))

# The four accelerating filters' column prefixes, in RESULT_COLUMNS
# order. Used by the match-colour anchoring below.
_ACCEL_COLUMN_PREFIXES: tuple[str, ...] = (
    "accel_eps_surp", "accel_rev_surp", "accel_eps_yoy", "accel_rev_yoy",
)

# Every accelerating column key -> the prefix it belongs to, so a cell
# can find its series' `_{prefix}_start_date` / `_end_date` anchors.
_ACCEL_KEY_TO_PREFIX: dict[str, str] = {
    f"{p}_{suffix}": p
    for p in _ACCEL_COLUMN_PREFIXES
    for suffix in ("len", "span", "vals")
}
# v8.0.0: the growth filters' Span / V cells condense a run exactly as the
# accelerating ones do, so they anchor the same way. The growth COUNT cell is
# deliberately left out — it never took part in date matching and still
# does not.
_ACCEL_KEY_TO_PREFIX.update({
    f"{p}_{suffix}": p
    for p in ("consec_eps_growth", "consec_rev_growth")
    for suffix in ("span", "vals")
})


# ── Match-color anchoring (generalized 2026-05) ─────────────────────
#
# When an indicator date matches an earnings report date, the cell
# containing that date gets a palette color from `_ALIGN_PALETTE`.
# Generalized: every CELL has an "anchor date" — the date that drives
# the color for that cell — and every cell whose anchor matches gets
# colored. This means the entire "unit" (gap value + gap date, Q-i
# triplet of date + reported + surp $ + surp %) shares one color when
# the unit's date is part of an alignment match.
#
# Anchor relationships:
#   - Date columns anchor themselves (their own value is the anchor).
#   - Static indicator value columns map to their date column via
#     `_INDICATOR_VALUE_TO_DATE` (e.g., max_gap_pct → max_gap_date).
#   - Q-i value columns anchor to the same-quarter date column
#     (e.g., q3_reported_eps → q3_report_date_eps).
#   - Most-recent earnings columns anchor to last_report_date if
#     present, falling back to q1_report_date_eps / q1_report_date_rev
#     when last_report_date is suppressed (which happens when beats
#     is active — same date, different column).
#
# Columns NOT anchored (no match-coloring): symbol, close, pct_gain,
# the streak counts (consec_*_beats), and any column not listed below.
_INDICATOR_VALUE_TO_DATE: dict[str, str] = {
    "max_gap_pct": "max_gap_date",
    "max_neg_gap_pct": "min_gap_date",
    "consec_gaps": "up_gap_start_date",
    "consec_gaps_down": "down_gap_start_date",
    "surge_pct": "surge_start_date",
    "surge_window": "surge_start_date",
}

_SELF_ANCHOR_DATE_COLS: frozenset[str] = frozenset({
    "max_gap_date", "min_gap_date", "up_gap_start_date",
    "down_gap_start_date", "surge_start_date", "surge_end_date",
    "last_report_date", "gain_start_date",
}) | _RUN_DATE_KEYS


# Column keys whose anchor IS an earnings report_date by construction.
# Used to gate match-color group rendering: a color group must include
# at least one of these (i.e. the canonical earnings date must be
# represented by a visible earnings cell). Without this gate, pairs of
# non-earnings indicator dates (e.g. gap_date + surge_date) that both
# happen to land near the SAME earnings event end up sharing a color
# even though no visible earnings cell anchors the match — misleading.
_EARNINGS_ANCHOR_TOP_LEVEL: frozenset[str] = frozenset({
    "last_report_date",
    "reported_eps", "surprise_eps_dollar", "surprise_eps_pct",
    "yoy_eps_pct", "estimated_eps",
    "reported_rev", "surprise_rev_dollar", "surprise_rev_pct",
    "yoy_rev_pct", "estimated_rev",
}) | _RUN_DATE_KEYS


def _is_earnings_anchor_key(key: str) -> bool:
    """True iff the cell's anchor (per `_anchor_date_value`) is an
    earnings report_date — i.e., the key represents an earnings-source
    column. Q-i columns are always earnings-related (they exist only
    when earnings_history is loaded)."""
    if key in _EARNINGS_ANCHOR_TOP_LEVEL:
        return True
    if key in _ACCEL_KEY_TO_PREFIX:
        # An accelerating series' span IS a pair of report dates, so
        # its three cells anchor on earnings by construction.
        return True
    return _Q_COL_RE.match(key) is not None


def _first_present(row_data, *keys):
    """Return the first key in `keys` whose value in `row_data` is
    not None and not NaN. Used by the anchor-date lookup so the
    most-recent earnings columns can fall back from `last_report_date`
    (suppressed when beats is on) to `q1_report_date_eps` / `_rev`."""
    for k in keys:
        v = row_data.get(k)
        if v is None:
            continue
        try:
            if pd.isna(v):
                continue
        except (TypeError, ValueError):
            # Non-scalar like a list — treat as present
            return v
        return v
    return None


def _anchor_date_candidates(key: str, row_data) -> list:
    """Every date that may anchor `key`'s match-color, most significant
    first. Empty when the column doesn't participate in match-coloring.

    Almost every column has exactly one anchor, and `_anchor_date_value`
    remains the accessor for those. The accelerating-series columns are
    the exception: their condensed span cell spans TWO report dates, and
    either end should be able to pair with an indicator date that landed
    on it. The end (newest) quarter is tried first — a series ending on
    the bar that gapped is the more interesting reading — with the start
    quarter as the fallback.
    """
    prefix = _ACCEL_KEY_TO_PREFIX.get(key)
    if prefix is not None:
        return [
            v for v in (row_data.get(f"_{prefix}_end_date"),
                        row_data.get(f"_{prefix}_start_date"))
            if v is not None
        ]
    single = _anchor_date_value(key, row_data)
    return [] if single is None else [single]


def _anchor_date_value(key: str, row_data):
    """Return the date value (Timestamp / scalar / None) that anchors
    the match-color for `key`'s cell. None means this column doesn't
    participate in match-coloring (e.g., symbol, close).

    Single-anchor accessor. Cells that can pair on more than one date
    go through `_anchor_date_candidates`; this returns their primary
    (newest) anchor so existing single-anchor callers keep working."""
    prefix = _ACCEL_KEY_TO_PREFIX.get(key)
    if prefix is not None:
        return _first_present(
            row_data, f"_{prefix}_end_date", f"_{prefix}_start_date",
        )
    # Q-i columns first (most common shape after a beats scan).
    qm = _Q_COL_RE.match(key)
    if qm is not None:
        q_num = qm.group(1)
        suffix = qm.group(2)
        if suffix in ("report_date_eps", "report_date_rev"):
            return row_data.get(key)  # self
        if (suffix.endswith("_eps") or suffix.startswith("reported_eps")
                or suffix.startswith("surprise_eps")
                or suffix.startswith("yoy_eps")):
            return row_data.get(f"q{q_num}_report_date_eps")
        if (suffix.endswith("_rev") or suffix.startswith("reported_rev")
                or suffix.startswith("surprise_rev")
                or suffix.startswith("yoy_rev")):
            return row_data.get(f"q{q_num}_report_date_rev")
        return None
    # Date columns anchor themselves.
    if key in _SELF_ANCHOR_DATE_COLS:
        return row_data.get(key)
    # Static indicator value columns.
    if key in _INDICATOR_VALUE_TO_DATE:
        return row_data.get(_INDICATOR_VALUE_TO_DATE[key])
    # Most-recent earnings (the 3 EPS / 3 Rev "current quarter"
    # columns). Anchor: last_report_date if present, else the
    # corresponding q1 date — which holds the same value when beats
    # is active and last_report_date is suppressed.
    if key in ("reported_eps", "surprise_eps_dollar", "surprise_eps_pct",
               "yoy_eps_pct", "estimated_eps"):
        return _first_present(row_data, "last_report_date", "q1_report_date_eps")
    if key in ("reported_rev", "surprise_rev_dollar", "surprise_rev_pct",
               "yoy_rev_pct", "estimated_rev"):
        return _first_present(row_data, "last_report_date", "q1_report_date_rev")
    return None
