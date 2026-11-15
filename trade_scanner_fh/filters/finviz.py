"""Finviz snapshot attribute families (v7.0.0+), generated from
`finviz_snapshot`'s field taxonomy rather than written out 93 times.

Unlike every other family these have no flat `ScanParams` fields: all of them
ride in the one `finviz_filters` dict (`{field: {enabled, display_only, min,
max}}`), read through `ScanParams.finviz_filter()` / `active_finviz_filters()`.
Their values are NOT point-in-time — no history is kept, so a backdated scan
sees today's values (invariant 81) — and the registry says so.

`range_fields` / `scan_params` / `stages` / `result_columns` are the v8.2.0
code moved here verbatim from `gui/widgets.py` and `scanner.py`, which keep
their old names as aliases.
"""
from __future__ import annotations

import pandas as pd

from .formatting import _fmt_fv_bool, _fmt_fv_num
from .spec import NEEDS_SNAPSHOT, Column, FilterSpec, Param

GROUP = "finviz"
OPTIONS = "Options"
ADDITIONAL = "Finviz Additional"
INFO = "Info"


def range_fields(name: str) -> list:
    """Min / Max control spec for one finviz attribute row, scaled to the
    field (bounds, defaults, step and decimals from `field_range`). A bound
    left AT its limit is read as "no limit on this side", so the defaults are
    inert: enabling a row without touching it filters nothing."""
    from .. import finviz_snapshot as _fvs
    lo, hi, dlo, dhi, step, dp = _fvs.field_range(name)
    human = _fvs.is_big_number(name)
    return [
        {"name": "fv_min", "label": "Min", "type": "float",
         "default": dlo, "min": lo, "max": hi, "step": step, "decimals": dp,
         "human": human},
        {"name": "fv_max", "label": "Max", "type": "float",
         "default": dhi, "min": lo, "max": hi, "step": step, "decimals": dp,
         "human": human},
    ]


def _param_from_dict(d: dict) -> Param:
    return Param(d["name"], d["label"], d["type"], d["default"],
                 min=d.get("min"), max=d.get("max"), step=d.get("step"),
                 decimals=d.get("decimals"), human=bool(d.get("human")),
                 width=d.get("width"), choices=tuple(d.get("choices", ())))


_WANT = {"name": "want", "label": "Require", "type": "combo", "default": "any",
         "width": 110, "choices": [("any", "Any"), ("yes", "Yes"), ("no", "No")]}


def scan_params(rows: dict) -> dict:
    """Read every `fv_*` row into the single `finviz_filters` dict.

    Only rows the user switched on are emitted, and a bound at its spinbox
    limit becomes None (open), so "Short Float >= 20" does not also assert
    "<= 100". The yes/no rows use min == max == 1.0 / 0.0. Info rows ask for
    the column only: emitted as display-only with open bounds whatever the
    (disabled) Filter toggle says.
    """
    from .. import finviz_snapshot as _fvs
    out: dict = {}
    for name in _fvs.FILTERABLE_FIELDS:
        row = rows.get(f"fv_{name}")
        if row is None:
            continue
        enabled = row.is_enabled()
        display_only = row.is_display_only()
        if not (enabled or display_only):
            continue
        lo = row.value("fv_min")
        hi = row.value("fv_max")
        out[name] = {
            "enabled": bool(enabled),
            "display_only": bool(display_only),
            "min": None if _fvs.is_open_bound(name, lo, upper=False) else float(lo),
            "max": None if _fvs.is_open_bound(name, hi, upper=True) else float(hi),
        }
    for name in _fvs.BOOL_FIELDS:
        row = rows.get(f"fv_{name}")
        if row is None:
            continue
        if not (row.is_enabled() or row.is_display_only()):
            continue
        want = row.value("want")
        if want not in ("yes", "no"):
            continue
        target = 1.0 if want == "yes" else 0.0
        out[name] = {
            "enabled": bool(row.is_enabled()),
            "display_only": bool(row.is_display_only()),
            "min": target, "max": target,
        }
    for name, _label in _fvs.INFO_FIELDS:
        row = rows.get(f"fv_{name}")
        if row is None:
            continue
        if not (row.is_enabled() or row.is_display_only()):
            continue
        out[name] = {"enabled": False, "display_only": True,
                     "min": None, "max": None}
    return out


def _finviz_stage(col: str, lo, hi):
    """One attribute band. Either bound may be None (open). NaN fails, and a
    missing COLUMN fails closed (an empty snapshot store must not behave like
    "no filter")."""
    def mask(df, c=col, a=lo, b=hi):
        if c not in df.columns:
            return pd.Series([False] * len(df), index=df.index)
        vals = pd.to_numeric(df[c], errors="coerce")
        out = vals.notna()
        if a is not None:
            out &= vals >= a
        if b is not None:
            out &= vals <= b
        return out
    return mask


def _num(v) -> str:
    """Readable bound for the funnel log (`%g` renders 2e9 as `2e+09`)."""
    a = abs(v)
    for cut, suf in ((1e12, "T"), (1e9, "B"), (1e6, "M")):
        if a >= cut:
            return f"{v / cut:g}{suf}"
    return f"{v:g}"


def stages(params, bctx=None) -> list:
    """Funnel stages for the active attribute filters, ordered by field name
    so the funnel log is stable run to run."""
    try:
        from .. import finviz_snapshot as _fvs_labels
        fv_labels = _fvs_labels.FIELD_LABELS
    except Exception:
        fv_labels = {}
    out = []
    for name, spec in sorted(params.active_finviz_filters()):
        lo, hi = spec["min"], spec["max"]
        if lo is None and hi is None:
            continue
        pretty = fv_labels.get(name, name)
        bits = []
        if lo is not None:
            bits.append(f">= {_num(lo)}")
        if hi is not None:
            bits.append(f"<= {_num(hi)}")
        out.append((f"{pretty} {' and '.join(bits)}", _finviz_stage(name, lo, hi)))
    return out


def result_columns() -> list:
    """FV columns, from the SAME group structure the panel builds its rows
    from, so a field can never be a filter without a column or vice versa.
    Prefixed "FV " so a scraped static value is never mistaken for a
    per-period computed one."""
    from .. import finviz_snapshot as _fvs
    cols: list = []
    seen: set = set()
    for key, label in list(_fvs.OPTIONS_FIELDS) + [
        (k, l) for _g, items in _fvs.FINVIZ_GROUPS for k, l in items
    ]:
        if key in seen:
            continue
        seen.add(key)
        fmt = _fmt_fv_bool if key in _fvs.BOOL_FIELDS else _fmt_fv_num
        cols.append((f"FV {label}", key, fmt))
    for key in _fvs.COLUMN_ONLY_FIELDS:
        if key in seen:
            continue
        seen.add(key)
        fmt = str if key in _fvs.TEXT_FIELDS else _fmt_fv_num
        label = _fvs.FIELD_LABELS.get(
            key, key.replace("finviz_", "").replace("_", " ").title())
        cols.append((f"FV {label}", key, fmt))
    return cols


def _field_spec(name: str, label: str, section: str, subsection: str,
                params: list, *, info: bool = False) -> FilterSpec:
    cols = {k: (h, f) for h, k, f in result_columns()}
    col = cols.get(name)
    return FilterSpec(
        key=f"fv_{name}", prefix="", kind="finviz", label=label, section=section,
        subsection=subsection, group=GROUP,
        params=tuple(_param_from_dict(d) for d in params),
        columns=(Column(name, col[0], col[1]),) if col else (),
        panel_hook="_finviz_info_row" if info else None,
        needs=frozenset({NEEDS_SNAPSHOT}), point_in_time=False, score=None,
        notes="info: display-only column, never a filter" if info else "",
    )


def field_specs() -> tuple:
    """One spec per finviz panel row, in panel order."""
    from .. import finviz_snapshot as _fvs
    out = []
    for key, label in _fvs.OPTIONS_FIELDS:
        params = [_WANT] if key in _fvs.BOOL_FIELDS else range_fields(key)
        out.append(_field_spec(key, label, OPTIONS, "", params))
    for title, items in _fvs.FINVIZ_GROUPS:
        for key, label in items:
            out.append(_field_spec(key, label, ADDITIONAL, title, range_fields(key)))
    for key, label in _fvs.INFO_FIELDS:
        out.append(_field_spec(key, label, ADDITIONAL, INFO, [], info=True))
    return tuple(out)
