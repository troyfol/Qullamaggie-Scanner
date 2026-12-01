"""Spreadsheet formula-injection neutralisation for exports (audit
2026-08-12, SEC-12). Qt-free since v9.0.0 (Phase 8): the GUI exports and
the run spec / CLI's CSV and XLSX outputs share it; `gui.exports`
re-exports these names.
"""
from __future__ import annotations

import re

#
# Exports wrote cell values straight through, so a string beginning `= + - @`
# (or a tab / CR) is interpreted as a FORMULA when the file is opened in Excel
# or Sheets — the classic `=cmd|' /C calc'!A0` DDE payload. Impact is low today
# because exported columns are tickers and numerics, but the universe filter
# was the only thing keeping `+ = @` out and SEC-3 showed that gate was
# incomplete, so the mitigation was incidental rather than designed.
_FORMULA_LEAD = ("=", "+", "@", "\t", "\r")
_NUMERIC_RE = re.compile(r"^-?\d[\d,]*\.?\d*\s*%?$")


def _neutralize_formula(value):
    """Prefix a leading ``'`` when a STRING cell would be read as a formula.

    Numeric values are returned untouched — they arrive as floats and must stay
    numeric so Excel formats them as numbers. A leading ``-`` is only escaped
    when the string isn't a plain negative number, so an exported "-3.2%" keeps
    its exact text while "-1+1+cmd|…" does not.
    """
    if not isinstance(value, str) or not value:
        return value
    if value[0] in _FORMULA_LEAD:
        return "'" + value
    if value[0] == "-" and not _NUMERIC_RE.match(value):
        return "'" + value
    return value


def _neutralize_formulas(df: "pd.DataFrame") -> "pd.DataFrame":
    """Apply `_neutralize_formula` to every object-dtype column in place."""
    for col in df.columns:
        if df[col].dtype == object:
            df[col] = [_neutralize_formula(v) for v in df[col]]
    return df
