"""The filter panel's state without widgets (v9.0.0, Phase 8).

A saved preset's `indicators` block, a run spec, and `ScanParams` all meet
here. `RowState` answers the three calls the registry reads a panel row
through (`is_enabled`, `is_display_only`, `value`) and reproduces what the
GUI's widgets do to a value on the way in, so

    registry.build_kwargs(rows)          # rows = new_rows() + apply_indicators

gives the same ScanParams fields as `IndicatorPanel.build_scan_params` for
the same preset. What the widgets do, and this mirrors:

* Filter and Display Only are a mutex (`IndicatorRow._on_filter_toggled` /
  `_on_display_only_toggled`, which fire on a CHANGE of state): switching
  one on switches the other off. Loading `enabled` then `display_only`
  therefore always ends with Display Only winning.
* QSpinBox clamps to its range (default 0 .. 999,999) and takes only ints.
* QDoubleSpinBox rounds to its decimals (default 2) and clamps to its range
  (default 0 .. 999,999,999), whose ends are rounded the same way.
* QComboBox matches a value against its items' stored data; an unknown
  value leaves the current choice alone. A default not among the choices
  leaves the first item selected.
* Keys a row does not have are ignored; rows a preset does not mention, and
  settings a row's entry lacks, get the row's built-in defaults
  (`IndicatorPanel.from_dict`, v8.0.0).

`prepare_entries` holds the preset migrations `IndicatorPanel.from_dict`
applies (v7 finviz bounds, the surge row's legacy `use_hl`); the panel calls
it too, so the two cannot drift apart. Qt-free: the headless run spec and
CLI import this.
"""
from __future__ import annotations

from decimal import ROUND_HALF_UP, Decimal
from typing import Any, Optional

from .filters import registry as _reg

# The saved-preset schema version (history in gui/main_window.py, above its
# import of this name). An entry stamped below 7 gets the v7 finviz-bounds
# migration on load.
PRESET_SCHEMA_VERSION = 8

# IndicatorRow's control defaults when a Param leaves a bound unset.
INT_MIN, INT_MAX = 0, 999999
FLOAT_MIN, FLOAT_MAX = 0.0, 999999999.0
FLOAT_DECIMALS = 2


def qt_round(value: float, decimals: int) -> float:
    """QDoubleSpinBox's rounding: the exact binary value rounded half away
    from zero to `decimals` places (Qt formats with 'f' precision and parses
    back). Pinned against a real QDoubleSpinBox in the tests."""
    q = Decimal(1).scaleb(-int(decimals))
    return float(Decimal(float(value)).quantize(q, rounding=ROUND_HALF_UP))


def bounds(prm) -> tuple:
    """`(min, max)` of the control the panel builds for `prm` (after Qt's
    own rounding for a decimal box), or `(None, None)` for a checkbox /
    combo."""
    if prm.kind == "int":
        lo = INT_MIN if prm.min is None else prm.min
        hi = INT_MAX if prm.max is None else prm.max
        return int(lo), int(hi)
    if prm.kind == "float":
        dec = decimals(prm)
        lo = FLOAT_MIN if prm.min is None else prm.min
        hi = FLOAT_MAX if prm.max is None else prm.max
        return qt_round(lo, dec), qt_round(hi, dec)
    return None, None


def decimals(prm) -> int:
    return FLOAT_DECIMALS if prm.decimals is None else int(prm.decimals)


def choice_values(prm) -> list:
    return [c[0] for c in prm.choices]


class InvalidValue(ValueError):
    """A value the panel's control could not take (the GUI would raise)."""


def normalize(prm, value, current=None):
    """`value` as the panel's control for `prm` would hold it after
    `set_value(value)`; `current` is what a combo keeps on an unknown value.
    Raises InvalidValue where the widget itself would raise."""
    kind = prm.kind
    if kind == "checkbox":
        return bool(value)
    if kind == "combo":
        return value if value in choice_values(prm) else current
    if kind == "multi":
        return normalize_names(prm, value, current)
    if isinstance(value, str) or value is None:
        raise InvalidValue(f"{prm.name}: {value!r} is not a number")
    lo, hi = bounds(prm)
    if kind == "int":
        # PyQt6's QSpinBox.setValue takes an int (a bool is an int).
        if not isinstance(value, int):
            raise InvalidValue(f"{prm.name}: {value!r} is not a whole number")
        return min(max(int(value), lo), hi)
    v = qt_round(float(value), decimals(prm))
    return min(max(v, lo), hi)


def normalize_names(prm, value, current=None) -> list:
    """A "multi" control's value: a list of distinct names, in order (v9.0.0
    Phase 11). A single name is one item and None is none; anything that is
    not a list keeps `current`, as a combo keeps its value on an unknown
    choice, and an item that is not a name is skipped
    (`gui.multi_pick.MultiPickButton.setValue` does the same)."""
    if value is None:
        return []
    if isinstance(value, str):
        value = [value]
    if not isinstance(value, (list, tuple)):
        return list(current) if current is not None else list(prm.default or ())
    out, seen = [], set()
    for v in value:
        if not isinstance(v, str):
            continue
        s = v.strip()
        if s and s.lower() not in seen:
            seen.add(s.lower())
            out.append(s)
    return out


def initial_value(prm):
    """The control's value once the panel is built (`IndicatorRow`)."""
    if prm.kind == "multi":
        return list(prm.default or ())
    if prm.kind == "checkbox":
        return bool(prm.default)
    if prm.kind == "combo":
        values = choice_values(prm)
        if prm.default in values:
            return prm.default
        return values[0] if values else None
    return normalize(prm, prm.default)


class RowState:
    """One panel row: Filter toggle, Display Only box, and its controls."""

    __slots__ = ("spec", "enabled", "display_only", "values")

    def __init__(self, spec):
        self.spec = spec
        # IndicatorRow starts with Filter ticked; `_add_spec` unticks it
        # unless the family is on by default.
        self.enabled = bool(spec.default_enabled)
        self.display_only = False
        self.values = {prm.name: initial_value(prm) for prm in spec.params}

    @property
    def key(self) -> str:
        return self.spec.key

    # -- what the registry reads ----------------------------------------
    def is_enabled(self) -> bool:
        return self.enabled

    def is_display_only(self) -> bool:
        return self.spec.display_only_supported and self.display_only

    def value(self, name: str):
        if name == "display_only":
            return self.is_display_only()
        return self.values[name]

    # -- what loading a preset does -------------------------------------
    def set_enabled(self, on) -> None:
        on = bool(on)
        if on and not self.enabled and self.is_display_only():
            self.display_only = False          # `_on_filter_toggled`
        self.enabled = on

    def set_value(self, name: str, val) -> None:
        if name == "display_only":
            if not self.spec.display_only_supported:
                return
            on = bool(val)
            if on and not self.display_only and self.enabled:
                self.enabled = False           # `_on_display_only_toggled`
            self.display_only = on
            return
        prm = _param(self.spec, name)
        if prm is None:
            return                             # not a control on this row
        self.values[name] = normalize(prm, val, self.values.get(name))

    @property
    def mode(self) -> str:
        """"off" | "filter" | "display" — the run spec's word for the row."""
        if self.is_display_only():
            return "display"
        return "filter" if self.enabled else "off"

    def to_dict(self) -> dict:
        """The row's entry in a saved preset (`IndicatorPanel.to_dict`)."""
        entry: dict = {"enabled": self.enabled}
        if self.spec.display_only_supported:
            entry["display_only"] = self.is_display_only()
        for prm in self.spec.params:
            entry[prm.name] = self.values[prm.name]
        return entry


def _param(spec, name: str):
    for prm in spec.params:
        if prm.name == name:
            return prm
    return None


def row_specs() -> list:
    """Every panel row's FilterSpec, in panel order."""
    return [item[1] for item in _reg.panel_layout() if item[0] == "row"]


def new_rows() -> dict:
    """`{row_key: RowState}` for a freshly built panel."""
    return {spec.key: RowState(spec) for spec in row_specs()}


def rows_to_dict(rows: dict) -> dict:
    return {key: row.to_dict() for key, row in rows.items()}


_DEFAULTS: Optional[dict] = None


def default_entries() -> dict:
    """Every row's built-in entry (the panel's `_row_defaults`)."""
    global _DEFAULTS
    if _DEFAULTS is None:
        _DEFAULTS = rows_to_dict(new_rows())
    return {k: dict(v) for k, v in _DEFAULTS.items()}


def prepare_entries(d: dict, defaults: dict, *, preset_version=None) -> dict:
    """A saved `indicators` block as the panel restores it, in restore
    order: legacy migrations applied, rows the block does not mention added
    with their defaults, and each mentioned row's missing settings filled
    from its defaults (the block's own values win). Shared with
    `IndicatorPanel.from_dict`; see its docstring for why each step exists.

    `preset_version` is opt-in: only a caller that knows `d` came from an
    old preset FILE passes it (None means "current")."""
    if preset_version is not None and preset_version < 7:
        from . import finviz_snapshot as _fvs
        migrated = {}
        for name in _fvs.FILTERABLE_FIELDS:
            entry = d.get(f"fv_{name}")
            if not isinstance(entry, dict):
                continue
            if "fv_min" not in entry and "fv_max" not in entry:
                continue
            lo, hi = _fvs.migrate_v7_bounds(
                name, entry.get("fv_min"), entry.get("fv_max"))
            new_entry = dict(entry)
            if lo is not None:
                new_entry["fv_min"] = lo
            if hi is not None:
                new_entry["fv_max"] = hi
            migrated[f"fv_{name}"] = new_entry
        if migrated:
            d = {**d, **migrated}

    defaults = defaults or {}
    missing = {k: v for k, v in defaults.items() if k not in d}
    if missing:
        d = {**missing, **d}

    # Surge legacy migration: pre-trend-mode presets store `use_hl: bool`.
    surge_entry = d.get("surge")
    if surge_entry is not None and "mode" not in surge_entry:
        if surge_entry.get("use_hl"):
            surge_entry = {**surge_entry, "mode": "high_low"}
        else:
            # Pre-fork preset: "close" (the prior behaviour), so a saved
            # preset is not silently switched to trend mode.
            surge_entry = {**surge_entry, "mode": "close"}
        d = {**d, "surge": surge_entry}

    out = {}
    for key, entry in d.items():
        if isinstance(entry, dict) and key in defaults:
            entry = {**defaults[key], **entry}
        out[key] = entry
    return out


def apply_indicators(rows: dict, d: dict, *, preset_version=None) -> None:
    """Restore a saved `indicators` block onto `rows` exactly as
    `IndicatorPanel.from_dict` restores it onto the widgets."""
    entries = prepare_entries(d, default_entries(), preset_version=preset_version)
    for key, entry in entries.items():
        row = rows.get(key)
        if row is None:
            continue
        row.set_enabled(entry.get("enabled", True))
        for pname, val in entry.items():
            if pname == "enabled":
                continue
            row.set_value(pname, val)


def scan_kwargs(rows: dict) -> dict:
    """The ScanParams keyword arguments the rows drive (every family's
    toggles and parameters plus `finviz_filters`)."""
    return _reg.build_kwargs(rows)


def control_info(prm) -> dict:
    """A control's type, range and choices, for validation messages and
    `describe`."""
    info: dict[str, Any] = {"type": prm.kind, "default": initial_value(prm)}
    if prm.kind in ("int", "float"):
        lo, hi = bounds(prm)
        info["min"], info["max"] = lo, hi
        if prm.kind == "float":
            info["decimals"] = decimals(prm)
    elif prm.kind == "combo":
        info["choices"] = choice_values(prm)
    elif prm.kind == "multi":
        info["provider"] = prm.provider
    return info
