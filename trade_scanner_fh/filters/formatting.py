"""Cell formatters shared by the registry, the results table and the exports.

Moved verbatim from `gui/widgets.py` (v9.0.0 Phase 1) so the Qt-free registry
can name a column's formatter. `gui/widgets.py` re-exports these exact
objects: the table keys some behaviour off formatter IDENTITY
(`fmt is _fmt_date`), so there must only ever be one of each.
"""
from __future__ import annotations

import pandas as pd


def _fmt_date(x) -> str:
    """Format a date value for the results table — short MM/DD/YY.
    Returns '' for None / NaT / unparseable input so empty cells stay clean."""
    if x is None:
        return ""
    try:
        ts = pd.Timestamp(x)
        if pd.isna(ts):
            return ""
        return ts.strftime("%m/%d/%y")
    except Exception:
        return str(x)


def _fmt_period_pct(x) -> str:
    """Format a Period Avg / Period Max cell — signed, two decimals, percent.

    Signed like the other percentage columns so a contraction series reads
    correctly: a Period Max of -2.10% is a very different statement from
    +2.10%, and an unsigned render would hide it.

    Named rather than a lambda so every Period column shares one object. The
    populate loop keys some behaviour off formatter identity (`fmt is
    _fmt_date`), and a shared name keeps that door open here too.

    NaN never reaches this function from the results table — the populate
    loop intercepts missing values and writes "N/A" itself — but the guard
    stays because the export path formats through `_format_optional`, which
    does call the formatter for some value shapes.
    """
    try:
        if x is None or pd.isna(x):
            return "N/A"
    except (TypeError, ValueError):
        pass
    try:
        return f"{float(x):+.2f}%"
    except (TypeError, ValueError):
        return str(x)


def _fmt_fv_num(x) -> str:
    """Render a finviz numeric. Large magnitudes get a K/M/B/T suffix.

    Market Cap and Short Interest arrive as raw dollars / shares, so an
    unformatted cell reads `4905540000000.0` and is unusable at a glance;
    ratios and percentages need their decimals kept.
    """
    try:
        v = float(x)
    except (TypeError, ValueError):
        return str(x)
    a = abs(v)
    for cut, suf in ((1e12, "T"), (1e9, "B"), (1e6, "M")):
        if a >= cut:
            return f"{v / cut:,.2f}{suf}"
    if a >= 10000:
        return f"{v:,.0f}"
    return f"{v:,.2f}"


def _fmt_fv_bool(x) -> str:
    if x is None:
        return "N/A"
    try:
        if pd.isna(x):
            return "N/A"
    except (TypeError, ValueError):
        pass
    return "Yes" if bool(x) else "No"
