"""The declarative filter registry's types (v9.0.0, Phase 1).

A `FilterSpec` is everything the app knows about one filter family: its
`ScanParams` fields, its panel row, the columns it writes, how it is compared
(the funnel stage AND its display-only red-on-fail mirror, from one
declaration), what data it needs, how far back it reads, how a lookup treats
it, and which way it scores.

Qt-free on purpose: the scanner, the CLI (Phase 8) and the backtest (Phase 9)
import this without a QApplication. The panel turns `Param.control_spec()`
into widgets; nothing here touches one.
"""
from __future__ import annotations

import math
from dataclasses import dataclass, field
from typing import Any, Callable, Optional

import pandas as pd


class _Missing:
    def __repr__(self) -> str:
        return "MISSING"


MISSING: Any = _Missing()

# Score directions (Phase 7 reads these as factor defaults).
HIGHER = "higher"
LOWER = "lower"
NOT_SCORABLE = None

# Data a family can need. The scanner gathers these per run; a family that
# needs one it does not get computes N/A (or, for benchmarks, nothing).
NEEDS_WINDOW = "window"          # the scan window [start, end]
NEEDS_FULL = "full"              # every bar up to the scan end
NEEDS_BENCHMARKS = "benchmarks"  # SPY / ONEQ / sector ETFs, sliced by date
NEEDS_SECTOR = "sector"          # ticker -> sector ETF
NEEDS_HISTORY = "earnings_history"
NEEDS_DATES = "earnings_dates"
NEEDS_SNAPSHOT = "finviz_snapshot"
NEEDS_REVISIONS = "revisions"

# Lookup-mode behaviour (`scanner.lookup_params` is generic over the
# `_display_only` pairs; these name what it does to each family).
LOOKUP_FLIP = "flip"                    # display-only mode turns Filter into Display Only
LOOKUP_OFF = "off"                      # never applied in a lookup (Top X%)
LOOKUP_OFF_WHEN_DISPLAY = "off_display"  # dropped in display-only mode (Min Price)


@dataclass(frozen=True)
class Param:
    """One control on a family's panel row, and the `ScanParams` field it drives.

    `name` is the control's key inside the row and inside a saved preset's
    `indicators[row_key]` entry, so it can never be renamed without a preset
    migration. `field` is the `ScanParams` attribute; None for a control that
    drives nothing directly (a hook reads it). `read` converts the widget
    value the way `build_scan_params` always has (`int(...)`, `bool(...)`,
    `value or "trend"`); None passes it through unchanged.
    """
    name: str
    label: str
    kind: str                       # "int" | "float" | "checkbox" | "combo" | "multi"
    default: Any
    field: Optional[str] = None
    read: Optional[Callable[[Any], Any]] = None
    field_type: Any = None          # ScanParams annotation; derived from kind
    field_default: Any = MISSING    # ScanParams default when it differs
    min: Any = None
    max: Any = None
    step: Any = None
    decimals: Optional[int] = None
    choices: tuple = ()
    width: Optional[int] = None
    human: bool = False
    tooltip: Optional[str] = None
    # v9.0.0 (Phase 11) "multi": a list of names picked from the choices a
    # named provider supplies at run time (the sectors / industries in use).
    provider: Optional[str] = None

    def control_spec(self) -> dict:
        """The dict `IndicatorRow` has always taken. Absent keys stay absent:
        the row fills its own defaults (`min` 0, `max` 999999, `step` 1 ...)."""
        d = {"name": self.name, "label": self.label, "type": self.kind,
             "default": self.default}
        for key in ("min", "max", "step", "decimals", "width"):
            value = getattr(self, key)
            if value is not None:
                d[key] = value
        if self.choices:
            d["choices"] = list(self.choices)
        if self.human:
            d["human"] = True
        if self.provider:
            d["provider"] = self.provider
        return d

    def annotation(self):
        if self.field_type is not None:
            return self.field_type
        return {"int": int, "float": float, "checkbox": bool, "combo": str,
                "multi": tuple}[self.kind]

    def scan_default(self):
        return self.default if self.field_default is MISSING else self.field_default

    def to_field(self, value):
        return value if self.read is None else self.read(value)


@dataclass(frozen=True)
class ExtraField:
    """A `ScanParams` field no panel control drives directly (derived in a
    build hook, or run-wide)."""
    name: str
    annotation: Any
    default: Any = MISSING
    default_factory: Optional[Callable] = None


@dataclass(frozen=True)
class Column:
    """One results-table column a family writes."""
    key: str
    header: str
    fmt: Callable
    tooltip: Optional[str] = None
    # v9.0.0: the header an export writes when it must say more than the
    # table can (the FCF/NI proxy's "current values, not point-in-time").
    export_header: Optional[str] = None


# ─────────────────────────────────────────────────────────────────────────
# Comparisons: ONE declaration -> the funnel stage AND the display-only flag
# ─────────────────────────────────────────────────────────────────────────
#
# Each kind reproduces one of the comparison shapes v8.2.0 hand-wrote in
# `_build_filter_stages` / `_compute_display_only_fails`, including what each
# did with a missing column (raise -> the funnel skips the stage, fail closed,
# or pass) and with NaN. A new family picks the kind whose rule it wants;
# because the stage and the flag come from the same object, they cannot drift.

def _is_missing_value(v) -> bool:
    """The display-only flag's "no value" test (v8.2.0 `_flag_min`)."""
    return v is None or (isinstance(v, float) and math.isnan(v)) or pd.isna(v)


def flag_min(params, row, fails, display_attr: str, col: str, thresh: str) -> None:
    """`col >= threshold` -> flag when col < threshold. Skips missing values."""
    if not getattr(params, display_attr, False):
        return
    v = row.get(col)
    if _is_missing_value(v):
        return
    try:
        if float(v) < float(getattr(params, thresh)):
            fails[col] = True
    except (TypeError, ValueError):
        pass


def flag_max(params, row, fails, display_attr: str, col: str, thresh: str) -> None:
    """`col <= threshold` -> flag when col > threshold. Skips missing values."""
    if not getattr(params, display_attr, False):
        return
    v = row.get(col)
    if _is_missing_value(v):
        return
    try:
        if float(v) > float(getattr(params, thresh)):
            fails[col] = True
    except (TypeError, ValueError):
        pass


@dataclass(frozen=True)
class Check:
    """A threshold comparison on one column.

    op:
      "ge"     df[col] >= p.<lo>           flag: value < lo
      "le"     df[col] <= p.<hi>           flag: value > hi
      "range"  p.<lo> <= df[col] <= p.<hi> flag: either side
    missing (column absent from the frame):
      "raise"  plain `df[col]` -> KeyError -> `run_scan` skips the stage
               (v8.2.0's behaviour for most single-column stages)
      "fail"   every row fails (fail closed); with `numeric` the v9.0.0
               families use it for "ge", "le" and "range" alike
    numeric: coerce the column with `pd.to_numeric(errors="coerce")` first.
    nan_passes: also pass rows whose value is NaN (RS Sector).
    flag: generate the display-only mirror (False for Min Price).
    atr_flag: the ATR row's flag is `not (lo <= float(v) <= hi)` on one test.
    """
    column: Any                 # str, or Callable[[params], str]
    op: str
    label: Callable[[Any], str]
    lo: Optional[str] = None
    hi: Optional[str] = None
    missing: str = "raise"
    numeric: bool = False
    nan_passes: bool = False
    flag: bool = True
    atr_flag: bool = False

    def col(self, params) -> str:
        return self.column(params) if callable(self.column) else self.column

    def mask_fn(self, params) -> Callable:
        col, lo, hi = self.col(params), self.lo, self.hi
        p = params
        if self.op == "range" and self.missing == "fail" and self.numeric:
            a, b = getattr(p, lo), getattr(p, hi)

            def mask(df, c=col, a=a, b=b):
                if c not in df.columns:
                    return pd.Series([False] * len(df), index=df.index)
                vals = pd.to_numeric(df[c], errors="coerce")
                return (vals >= a) & (vals <= b)
            return mask
        if self.op == "range":
            return lambda df, p=p, c=col: (df[c] >= getattr(p, lo)) & (df[c] <= getattr(p, hi))
        if self.missing == "fail" and self.numeric and self.op == "le":
            # v9.0.0: the fail-closed numeric MAX shape (new families only;
            # no v8.2.0 family used it). NaN fails, like the MIN shape below.
            m = getattr(p, hi)

            def mask(df, c=col, m=m):
                if c not in df.columns:
                    return pd.Series([False] * len(df), index=df.index)
                return pd.to_numeric(df[c], errors="coerce") <= m
            return mask
        if self.missing == "fail" and self.numeric:
            m = getattr(p, lo)

            def mask(df, c=col, m=m):
                if c not in df.columns:
                    return pd.Series([False] * len(df), index=df.index)
                return pd.to_numeric(df[c], errors="coerce") >= m
            return mask
        if self.missing == "fail":
            if self.op == "ge":
                return lambda df, p=p, c=col: (
                    df[c] >= getattr(p, lo) if c in df.columns
                    else pd.Series(False, index=df.index))
            raise ValueError("fail-closed 'le' check is not a v8.2.0 shape")
        if self.nan_passes:
            return lambda df, p=p, c=col: (df[c] >= getattr(p, lo)) | df[c].isna()
        if self.op == "ge":
            return lambda df, p=p, c=col: df[c] >= getattr(p, lo)
        if self.op == "le":
            return lambda df, p=p, c=col: df[c] <= getattr(p, hi)
        raise ValueError(f"unknown op {self.op!r}")

    def apply_flag(self, params, row, fails, display_attr: str) -> None:
        if not self.flag:
            return
        col = self.col(params)
        if self.atr_flag:
            if getattr(params, display_attr, False):
                v = row.get(col)
                if v is not None and not pd.isna(v):
                    if not (getattr(params, self.lo) <= float(v)
                            <= getattr(params, self.hi)):
                        fails[col] = True
            return
        if self.op in ("ge", "range"):
            flag_min(params, row, fails, display_attr, col, self.lo)
        if self.op in ("le", "range"):
            flag_max(params, row, fails, display_attr, col, self.hi)


@dataclass
class ComputeContext:
    """What one ticker's compute step can read. Built once per ticker."""
    symbol: str
    params: Any
    window: pd.DataFrame
    full: pd.DataFrame
    end_ts: pd.Timestamp
    close: Any
    row: dict
    benchmarks: Optional[dict] = None
    sector_lookup: Optional[dict] = None
    earnings_lookup: Optional[dict] = None
    history_lookup: Optional[dict] = None
    split_anchor: Any = None
    sector_info: Optional[dict] = None      # v9.0.0 Phase 11: {TICKER: (sector, industry)}
    # 9.3.0 (BUG-9.2.0-04): the store has a bar after End (a backdated scan or
    # a backtest date), so a report dated End that did not come before the
    # open was not public at End's close (`scanner.known_mask`).
    after_close_cutoff: bool = False


@dataclass(frozen=True)
class FilterSpec:
    """One filter family.

    `prefix` is the `ScanParams` family prefix (`{prefix}_enabled`,
    `{prefix}_display_only`); `key` is the panel row key and the preset key.
    They differ for three v8.2.0 rows (`days_since_er` drives
    `days_since_earnings_*`), so both are kept rather than derived.
    """
    key: str
    prefix: str
    label: str
    section: str
    params: tuple = ()
    kind: str = "standard"                 # "standard" | "finviz"
    subsection: str = ""                   # collapsible sub-section title
    default_enabled: bool = False          # ScanParams default AND panel start
    display_only_supported: bool = True
    columns: tuple = ()                    # Column, in RESULT_COLUMNS order
    checks: tuple = ()                     # Check
    compute: Optional[Callable[[ComputeContext], None]] = None
    compute_group: Optional[str] = None    # computed by a shared group hook
    stage_hook: Optional[Callable] = None  # (params, build_ctx) -> [(name, fn)]
    flag_hook: Optional[Callable] = None   # (params, row, fails) -> None
    build_hook: Optional[Callable] = None  # (row, kwargs) -> None
    panel_hook: Optional[str] = None       # IndicatorPanel method name
    field_order: tuple = ()                # ScanParams order when it differs
    extra_fields: tuple = ()               # ExtraField
    deferred_fields: tuple = ()            # fields placed at the END of ScanParams
    needs: frozenset = frozenset()
    trailing: Optional[Callable[[Any], int]] = None
    trailing_when_live: bool = True        # v8.2.0 classic lookbacks: False
    lookup: str = LOOKUP_FLIP
    score: Optional[str] = NOT_SCORABLE
    point_in_time: bool = True             # False for snapshot-backed values
    # v9.3.0: True for a family that is point-in-time at the latest End but
    # HINDSIGHT on a backdated scan (it reads a later fact, e.g. the report
    # that actually came next). Such a family is also point_in_time=False.
    hindsight: bool = False
    group: str = ""                        # registry group (migration unit)
    category: str = ""                     # panel category; "" = from group
    notes: str = ""

    # ── ScanParams helpers ────────────────────────────────────────────
    @property
    def enabled_attr(self) -> str:
        return f"{self.prefix}_enabled"

    @property
    def display_attr(self) -> str:
        return f"{self.prefix}_display_only"

    def is_enabled(self, p) -> bool:
        return bool(getattr(p, self.enabled_attr, False))

    def is_display_only(self, p) -> bool:
        return bool(getattr(p, self.display_attr, False))

    def is_live(self, p) -> bool:
        return self.is_enabled(p) or self.is_display_only(p)

    def is_filtering(self, p) -> bool:
        if not self.display_only_supported:
            return self.is_enabled(p)
        return self.is_enabled(p) and not self.is_display_only(p)

    def param(self, name: str) -> Param:
        for prm in self.params:
            if prm.name == name:
                return prm
        raise KeyError(f"{self.key}: no param {name!r}")

    def own_fields(self) -> list:
        """`(name, annotation, default, factory)` in ScanParams order, without
        the deferred tail (see `registry.scanparams_fields`)."""
        fields: dict = {}
        fields[self.enabled_attr] = (bool, self.default_enabled, None)
        if self.display_only_supported:
            fields[self.display_attr] = (bool, False, None)
        for prm in self.params:
            if prm.field:
                fields[prm.field] = (prm.annotation(), prm.scan_default(), None)
        for ef in self.extra_fields:
            fields[ef.name] = (ef.annotation, ef.default, ef.default_factory)
        order = list(self.field_order) or list(fields)
        missing = [n for n in fields if n not in order]
        out = []
        for name in order + missing:
            if name in self.deferred_fields:
                continue
            ann, dflt, fac = fields[name]
            out.append((name, ann, dflt, fac))
        return out

    def deferred(self) -> list:
        out = []
        for name in self.deferred_fields:
            for prm in self.params:
                if prm.field == name:
                    out.append((name, prm.annotation(), prm.scan_default(), None))
        return out


@dataclass
class BuildContext:
    """Per-`_build_filter_stages` call state shared between stage builders
    (the Dates >= Data presence mask is memoised across three stages)."""
    cache: dict = field(default_factory=dict)
