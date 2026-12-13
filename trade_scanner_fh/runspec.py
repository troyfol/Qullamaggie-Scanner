"""Run spec: drive a scan from a JSON file, with no window (v9.0.0, Phase 8).

A spec names the settings a scan needs — the same ones a preset can express
— and the CLI (`trade_scanner_fh.cli`), the Python API (`run_spec`) and the
GUI (Scans -> Run From Spec... / Save Run Spec...) all read it through this
module. See docs/run_spec.md for the schema and worked examples.

Resolution: the compiled defaults (the GUI as it opens: no timeframe ticked,
Start 2025-01-01, ETFs out, ADRs in, every family at its default), then the
base preset if the spec names one (restored exactly as the GUI's preset load
restores it, migrations included), then the spec's own keys. Only keys
present in the spec override anything.

Validation is strict: an unknown key, a wrong type, an out-of-range number or
an unknown choice is an error naming the key and listing what is valid.
Values from a base preset are taken the way the GUI takes them (clamped,
rounded), because the GUI wrote them.

Read-only: a scan never writes the store, never runs the launch migrations
or the eps_flag pass, never touches scan history and never counts as a
session scan. The one exception is `refresh.revisions: "passers"`, which
fetches estimate revisions (the network) and merges them into the revisions
store; it is refused unless the caller passes `allow_writes=True`
(`--allow-writes` on the CLI). Output files may not be written inside the
data directory.
"""
from __future__ import annotations

import dataclasses
import difflib
import json
import logging
import math
import os
import re
import time
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, Callable, Optional

import pandas as pd

from . import __version__, config, panel_state, periods, scoring
from .filters import registry as _reg
from .filters.formatting import _fmt_date
from .tickers import parse_ticker_list, resolve_tickers

log = logging.getLogger("scanner.runspec")

SPEC_VERSION = 1
MODES = ("off", "filter", "display")
FORMATS = ("csv", "xlsx", "parquet", "json")
EXTENSIONS = {".csv": "csv", ".xlsx": "xlsx", ".parquet": "parquet",
              ".json": "json"}
HEADERS = ("keys", "labels")
REVISIONS = ("none", "passers")
OVER_CAP = ("cap", "all", "skip")
IPO_MIN, IPO_MAX = 1, 252                   # the toolbar's IPO days box
TOLERANCE_MIN, TOLERANCE_MAX = 0, 7          # Settings -> match colour tolerance
SEQ_N_MIN, SEQ_N_MAX = 1, 999                # the Sequenced Run dialog
DEFAULT_START = date(2025, 1, 1)             # the GUI's Start picker at launch
LATEST = "latest"

# Exit codes (the CLI's; `RunOutput.exit_code` carries them for the API).
EXIT_OK = 0
EXIT_ERROR = 1          # an unexpected error, or the scan itself crashed
EXIT_INVALID = 2        # the spec is invalid
EXIT_REFUSED = 3        # the spec asks for writes without allow_writes
EXIT_STORE = 4          # the store cannot serve the run
EXIT_STOPPED = 5        # 9.5.0: stopped from the progress window; nothing was written

INFO_ROW_HOOK = "_finviz_info_row"           # finviz Info rows: display only

TOP_KEYS = {
    "spec_version": "required, 1",
    "description": "free text, ignored",
    "base": "the preset to start from",
    "window": "timeframes, dates, Sequenced Run",
    "universe": "ETF / ADR / IPO, or a lookup's tickers",
    "earnings": "the Earnings Dates / Data toolbar toggles, match tolerance",
    "indicators": "the filter families (see `describe`)",
    "score": "the composite score",
    "refresh": "the per-run revisions refresh",
    "output": "where and how the CLI writes results",
    "color_rules": "colour rules; REPLACE the base preset's (9.3.0)",
}
WINDOW_KEYS = ("timeframes", "start", "end", "custom_range", "sequenced",
               "omit_earlier_period_hits", "lookback_days")
LOOKBACK_MIN, LOOKBACK_MAX = 1, 1825         # 9.3.0 window.lookback_days (5 years)
SEQUENCE_KEYS = ("start", "end", "n", "unit")
UNIVERSE_KEYS = ("include_etf", "include_adr", "ipo_max_days", "tickers",
                 "lookup_display_only")
EARNINGS_KEYS = ("dates_only", "data_only", "match_tolerance_days")
SCORE_KEYS = ("enabled", "method", "winsor", "min_factors", "keep_top_n",
              "factors")
FACTOR_KEYS = ("column", "direction", "weight", "enabled")
REFRESH_KEYS = ("revisions", "over_cap")
OUTPUT_KEYS = ("path", "format", "headers", "report")
BASE_KEYS = ("preset",)


class SpecError(ValueError):
    """The spec is invalid. `errors` lists every problem found."""

    def __init__(self, errors):
        self.errors = list(errors)
        super().__init__("\n".join(self.errors))


class WritesRefused(PermissionError):
    """The spec would write the store and the caller did not allow it."""


class Stopped(RuntimeError):
    """`should_stop()` answered True (9.5.0); nothing was written."""


class StoreError(RuntimeError):
    """The store cannot serve the run (no universe, nothing cached ...)."""


# ─────────────────────────────────────────────────────────────────────────
# The settings outside the filter panel (the GUI's toolbar / session bar)
# ─────────────────────────────────────────────────────────────────────────

@dataclass
class RunSettings:
    """Everything a scan reads besides the panel rows, at the GUI's launch
    defaults. `end` None means "the latest data date"."""
    start: date = DEFAULT_START
    end: Optional[date] = None
    timeframe_days: list = field(default_factory=list)
    custom_range: bool = False
    sequenced_run: bool = False
    sequenced_cfg: Optional[tuple] = None    # (start, end, n, unit)
    omit_earlier_period_hits: bool = False
    include_etf: bool = False
    include_adr: bool = True
    ipo_mode: bool = False
    ipo_max_days: int = 14
    earnings_dates_only: bool = False
    earnings_data_only: bool = False
    match_tolerance_days: int = 1
    score: scoring.ScoreConfig = field(default_factory=scoring.ScoreConfig)
    refresh_revisions_passers: bool = False
    over_cap: str = "cap"
    tickers: Optional[list] = None           # set -> a lookup
    lookup_display_only: bool = False
    # 9.3.0: `window.lookback_days` — one more window, the N calendar days
    # ending at End (a backtest variant's window moves with each date).
    lookback_days: Optional[int] = None
    # 9.3.0: the colour rules as a preset stores them (`coloring.rules_to_json`)
    # — the base preset's, replaced by a spec's "color_rules". None = the
    # built-in rules. They colour the window, XLSX results and --styled files.
    color_rules: Optional[dict] = None

    @property
    def sequenced(self) -> bool:
        """The GUI runs a Sequenced Run when the box is ticked AND it has a
        configuration."""
        return bool(self.sequenced_run and self.sequenced_cfg is not None)


def _iso(s) -> Optional[date]:
    if not s:
        return None
    try:
        return date.fromisoformat(str(s))
    except (TypeError, ValueError):
        return None


def _spin(value, lo: int, hi: int, current: int) -> int:
    """A QSpinBox's `setValue`: ints only (a non-int leaves it unchanged
    here rather than raising), clamped."""
    if not isinstance(value, int):
        return current
    return min(max(int(value), lo), hi)


def apply_preset(settings: RunSettings, rows: dict, data: dict, *,
                 latest: date) -> None:
    """Restore a saved preset onto `settings` / `rows` the way
    `MainWindow._load_preset` restores it onto the window — every key a
    scan reads, in the same order and with the same legacy handling.
    View-only keys (column layout, hides, colours, view toggles) do not
    affect a scan and are ignored here."""
    if "indicators" in data:
        stamped = data.get("_preset_version")
        panel_state.apply_indicators(
            rows, data["indicators"],
            preset_version=stamped if stamped is not None else 0)

    # Sequenced presets keep their saved window; every other preset is
    # re-anchored to the latest data date, keeping the saved window length.
    sequenced = bool(data.get("sequenced_run", False))
    saved_start, saved_end = _iso(data.get("start_date")), _iso(data.get("end_date"))
    if sequenced:
        if saved_start is not None:
            settings.start = saved_start
        if saved_end is not None:
            settings.end = saved_end
    else:
        settings.end = latest
        span = (max(0, (saved_end - saved_start).days)
                if saved_start is not None and saved_end is not None else 0)
        settings.start = latest - timedelta(days=span)
    for key in ("include_etf", "include_adr", "ipo_mode"):
        if key in data:
            setattr(settings, key, bool(data[key]))
    if "ipo_max_days" in data:
        settings.ipo_max_days = _spin(data["ipo_max_days"], IPO_MIN, IPO_MAX,
                                      settings.ipo_max_days)
    # v4 split the Earnings Mode toggle; a v3 `earnings_only_mode` sets both.
    legacy = bool(data.get("earnings_only_mode", False))
    if "earnings_dates_only" in data:
        settings.earnings_dates_only = bool(data["earnings_dates_only"])
    elif legacy:
        settings.earnings_dates_only = True
    if "earnings_data_only" in data:
        settings.earnings_data_only = bool(data["earnings_data_only"])
    elif legacy:
        settings.earnings_data_only = True
    # A preset without `score_config` (every one before v8) scans unscored.
    settings.score = scoring.ScoreConfig.from_json(data.get("score_config"))
    if "omit_earlier_period_hits" in data:
        settings.omit_earlier_period_hits = bool(data["omit_earlier_period_hits"])
    settings.refresh_revisions_passers = bool(
        data.get("refresh_revisions_passers", False))
    seq_cfg = data.get("sequenced_cfg")
    if seq_cfg is not None:
        try:
            settings.sequenced_cfg = (
                date.fromisoformat(seq_cfg["start"]),
                date.fromisoformat(seq_cfg["end"]),
                int(seq_cfg["n"]), str(seq_cfg["unit"]))
        except (KeyError, TypeError, ValueError):
            settings.sequenced_cfg = None
    settings.sequenced_run = sequenced
    if sequenced:
        settings.timeframe_days = []
        settings.custom_range = False
    else:
        if "timeframe_days" in data:
            saved = set(int(d) for d in (data["timeframe_days"] or []))
            settings.timeframe_days = sorted(d for d in periods.DAY_LABELS
                                             if d in saved)
        if "custom_range" in data:
            settings.custom_range = bool(data["custom_range"])
    # 9.3.0: the preset's colour rules (a view setting, but the CLI's XLSX and
    # --styled outputs are coloured by them too).
    rules = data.get("color_rules")
    if isinstance(rules, (dict, list)):
        from . import coloring
        settings.color_rules = coloring.rules_to_json(coloring.rules_from_json(rules))


# ─────────────────────────────────────────────────────────────────────────
# Validation
# ─────────────────────────────────────────────────────────────────────────

def _type_name(v) -> str:
    if v is None:
        return "null"
    if isinstance(v, bool):
        return "true/false"
    if isinstance(v, (int, float)):
        return "a number"
    if isinstance(v, str):
        return "text"
    if isinstance(v, list):
        return "a list"
    if isinstance(v, dict):
        return "an object"
    return type(v).__name__


def _suggest(word: str, options) -> str:
    hit = difflib.get_close_matches(str(word), list(options), n=1, cutoff=0.6)
    return f' (did you mean "{hit[0]}"?)' if hit else ""


def _fmt_num(v) -> str:
    if isinstance(v, float) and v.is_integer() and abs(v) < 1e15:
        return f"{v:.1f}"
    return f"{v}"


def _is_number(v) -> bool:
    return (isinstance(v, (int, float)) and not isinstance(v, bool)
            and math.isfinite(float(v)))


def param_doc(prm) -> str:
    """One control as validation messages list it: `max (float 0.0..100.0,
    2 decimals, default 25.0)`."""
    info = panel_state.control_info(prm)
    kind = info["type"]
    if kind == "checkbox":
        what = "true/false"
    elif kind == "combo":
        what = "one of " + ", ".join(json.dumps(c) for c in info["choices"])
    elif kind == "int":
        what = f"whole number {info['min']}..{info['max']}"
    elif kind == "multi":
        what = ("a list of names, e.g. [\"Technology\", \"Healthcare\"]; [] keeps "
                "every stock")
    else:
        what = (f"number {_fmt_num(info['min'])}..{_fmt_num(info['max'])}, "
                f"{info['decimals']} decimals")
    return f"{setting_name(prm)} ({what}, default {json.dumps(info['default'])})"


def _modes_for(spec) -> tuple:
    if spec.panel_hook == INFO_ROW_HOOK:
        return ("off", "display")
    if not spec.display_only_supported:
        return ("off", "filter")
    return MODES


def setting_name(prm) -> str:
    """The key a spec uses for a family setting: the control's name, except
    a setting itself called "mode" — Surge's and Earnings Reaction's method
    choice — which would clash with the row's off / filter / display "mode",
    and so goes by its ScanParams field (`surge_mode`, `er_reaction_mode`)."""
    return prm.field if prm.name == "mode" and prm.field else prm.name


def settings_of(spec) -> dict:
    """`{spec key: Param}` for a family's settings."""
    return {setting_name(p): p for p in spec.params}


def factor_columns() -> list:
    """Columns a score factor can name: every static result column that
    holds a number (not the ticker, the score itself or a date)."""
    out = []
    for _h, key, fmt in _reg.result_columns():
        if key == "symbol" or key in scoring.LEAD_COLUMNS or fmt is _fmt_date:
            continue
        out.append(key)
    return out


_Q_DYNAMIC = re.compile(r"^q\d+_.+$")


class _Validator:
    def __init__(self):
        self.errors: list = []

    def err(self, path: str, msg: str) -> None:
        self.errors.append(f"{path}: {msg}" if path else msg)

    def obj(self, value, path: str, keys, *, allow_null=False) -> bool:
        if value is None and allow_null:
            return False
        if not isinstance(value, dict):
            self.err(path, f"must be an object {{...}}, got {_type_name(value)}")
            return False
        for k in value:
            if k not in keys:
                self.err(f"{path}.{k}" if path else str(k),
                         f"unknown key{_suggest(k, keys)} — valid keys: "
                         + ", ".join(keys))
        return True

    def boolean(self, value, path):
        if not isinstance(value, bool):
            self.err(path, f"must be true or false, got {_type_name(value)}")

    def integer(self, value, path, lo, hi):
        if isinstance(value, bool) or not isinstance(value, int):
            self.err(path, f"must be a whole number {lo}..{hi}, "
                           f"got {_type_name(value)} {json.dumps(value)}")
        elif not lo <= value <= hi:
            self.err(path, f"{value} is out of range — whole number {lo}..{hi}")

    def number(self, value, path, lo, hi, extra=""):
        if not _is_number(value):
            self.err(path, f"must be a number {_fmt_num(lo)}..{_fmt_num(hi)}"
                           f"{extra}, got {_type_name(value)} {json.dumps(value)}")
        elif not lo <= float(value) <= hi:
            self.err(path, f"{_fmt_num(value)} is out of range — number "
                           f"{_fmt_num(lo)}..{_fmt_num(hi)}{extra}")

    def names(self, value, path):
        """A list of non-empty names (v9.0.0 Phase 11 "multi" settings)."""
        if not isinstance(value, list) or not all(
                isinstance(x, str) and x.strip() for x in value):
            self.err(path, f"must be a list of names [\"...\", ...], got "
                           f"{_type_name(value)} {json.dumps(value)}")

    def choice(self, value, path, choices):
        if value not in choices:
            self.err(path, f"{json.dumps(value)} is not valid"
                           f"{_suggest(value, [str(c) for c in choices])} — "
                           f"one of: " + ", ".join(json.dumps(c) for c in choices))

    def iso_date(self, value, path, *, allow_latest=False):
        ok = isinstance(value, str) and (
            (allow_latest and value == LATEST) or _iso(value) is not None)
        if not ok:
            want = 'a date "YYYY-MM-DD"' + (' or "latest"' if allow_latest else "")
            self.err(path, f"must be {want}, got {json.dumps(value)}")


def validate(spec) -> list:
    """Every problem with `spec`, as messages naming the key (empty = OK).
    Checks the spec on its own; a base preset's existence is checked when
    the spec is resolved."""
    v = _Validator()
    if not v.obj(spec, "", tuple(TOP_KEYS)):
        return v.errors
    if "spec_version" not in spec:
        v.err("spec_version", f"missing — add \"spec_version\": {SPEC_VERSION}")
    elif spec["spec_version"] != SPEC_VERSION or isinstance(spec["spec_version"], bool):
        v.err("spec_version", f"{json.dumps(spec['spec_version'])} is not supported "
                              f"— this build reads spec_version {SPEC_VERSION}")
    if "description" in spec and not isinstance(spec["description"], str):
        v.err("description", f"must be text, got {_type_name(spec['description'])}")

    base = spec.get("base")
    if "base" in spec and v.obj(base, "base", BASE_KEYS, allow_null=True):
        name = base.get("preset")
        if not isinstance(name, str) or not name.strip():
            v.err("base.preset", "must be a preset's name (text)")
        elif any(ch in name for ch in '/\\:*?"<>|') or name.strip() in (".", ".."):
            v.err("base.preset", f"{json.dumps(name)} is not a preset name — give "
                                 "the name as the Preset box shows it, not a path")

    _validate_window(v, spec.get("window"), "window" in spec)
    _validate_universe(v, spec.get("universe"), "universe" in spec)
    if "earnings" in spec and v.obj(spec["earnings"], "earnings", EARNINGS_KEYS):
        e = spec["earnings"]
        for k in ("dates_only", "data_only"):
            if k in e:
                v.boolean(e[k], f"earnings.{k}")
        if "match_tolerance_days" in e:
            v.integer(e["match_tolerance_days"], "earnings.match_tolerance_days",
                      TOLERANCE_MIN, TOLERANCE_MAX)
    _validate_indicators(v, spec.get("indicators"), "indicators" in spec)
    _validate_score(v, spec.get("score"), "score" in spec)
    if "refresh" in spec and v.obj(spec["refresh"], "refresh", REFRESH_KEYS):
        r = spec["refresh"]
        if "revisions" in r:
            v.choice(r["revisions"], "refresh.revisions", REVISIONS)
        if "over_cap" in r:
            v.choice(r["over_cap"], "refresh.over_cap", OVER_CAP)
    _validate_output(v, spec.get("output"), "output" in spec)
    if spec.get("color_rules") is not None:            # 9.3.0
        from . import coloring
        for path, msg in coloring.validate_spec_rules(spec["color_rules"]):
            v.err(path, msg)
    return v.errors


def _validate_window(v, w, present):
    if not present or not v.obj(w, "window", WINDOW_KEYS):
        return
    if "timeframes" in w:
        tfs = w["timeframes"]
        if not isinstance(tfs, list):
            v.err("window.timeframes", f"must be a list such as [\"1M\", \"3M\"], "
                                       f"got {_type_name(tfs)}")
        else:
            for i, t in enumerate(tfs):
                if t not in periods.TIMEFRAMES:
                    v.choice(t, f"window.timeframes[{i}]", list(periods.TIMEFRAMES))
    if "start" in w:
        v.iso_date(w["start"], "window.start")
    if "end" in w:
        v.iso_date(w["end"], "window.end", allow_latest=True)
    if "custom_range" in w:
        v.boolean(w["custom_range"], "window.custom_range")
    if "omit_earlier_period_hits" in w:
        v.boolean(w["omit_earlier_period_hits"], "window.omit_earlier_period_hits")
    if w.get("lookback_days") is not None:                # 9.3.0
        v.integer(w["lookback_days"], "window.lookback_days", LOOKBACK_MIN, LOOKBACK_MAX)
        if w.get("custom_range"):
            v.err("window.lookback_days", "cannot be combined with window.custom_range "
                                          "— both are a window of your own; give one")
        if w.get("sequenced") is not None:
            v.err("window.lookback_days", "cannot be combined with window.sequenced — a "
                                          "Sequenced Run replaces every other window")
    if "sequenced" in w:
        s = w["sequenced"]
        if v.obj(s, "window.sequenced", SEQUENCE_KEYS, allow_null=True):
            for k in SEQUENCE_KEYS:
                if k not in s:
                    v.err(f"window.sequenced.{k}", "missing — a Sequenced Run needs "
                                                   "start, end, n and unit")
            if "start" in s:
                v.iso_date(s["start"], "window.sequenced.start")
            if "end" in s:
                v.iso_date(s["end"], "window.sequenced.end", allow_latest=True)
            if "n" in s:
                v.integer(s["n"], "window.sequenced.n", SEQ_N_MIN, SEQ_N_MAX)
            if "unit" in s:
                v.choice(s["unit"], "window.sequenced.unit",
                         list(periods.SEQUENCE_UNITS))
            if (w.get("timeframes") or w.get("custom_range")) and s is not None:
                v.err("window.sequenced", "cannot be combined with window.timeframes "
                                          "or window.custom_range — a Sequenced Run "
                                          "replaces them (as the GUI's checkbox does)")


def _validate_universe(v, u, present):
    if not present or not v.obj(u, "universe", UNIVERSE_KEYS):
        return
    for k in ("include_etf", "include_adr", "lookup_display_only"):
        if k in u:
            v.boolean(u[k], f"universe.{k}")
    if "ipo_max_days" in u and u["ipo_max_days"] is not None:
        v.integer(u["ipo_max_days"], "universe.ipo_max_days", IPO_MIN, IPO_MAX)
    if "tickers" in u and u["tickers"] is not None:
        t = u["tickers"]
        if isinstance(t, str):
            items = [t]
        elif isinstance(t, list) and all(isinstance(x, str) for x in t):
            items = t
        else:
            v.err("universe.tickers", "must be a list of tickers, text such as "
                                      "\"AAPL, MSFT\", or null")
            return
        if not parse_ticker_list(",".join(items)):
            v.err("universe.tickers", "no tickers in it — give at least one, or "
                                      "null for a normal scan")


def _validate_indicators(v, ind, present):
    if not present:
        return
    if not isinstance(ind, dict):
        v.err("indicators", f"must be an object {{family: {{...}}}}, got {_type_name(ind)}")
        return
    specs = {s.key: s for s in panel_state.row_specs()}
    for key, entry in ind.items():
        path = f"indicators.{key}"
        spec = specs.get(key)
        if spec is None:
            v.err(path, f"unknown family{_suggest(key, specs)} — {len(specs)} "
                        f"families exist; run `describe` for every key")
            continue
        if not isinstance(entry, dict):
            v.err(path, f"must be an object such as {{\"mode\": \"filter\"}}, "
                        f"got {_type_name(entry)}")
            continue
        modes = _modes_for(spec)
        params = settings_of(spec)
        valid = ["mode (" + "|".join(modes) + ")"] + [param_doc(p) for p in spec.params]
        for name, val in entry.items():
            p_path = f"{path}.{name}"
            if name == "mode":
                if val not in modes:
                    why = ""
                    if val in MODES:
                        why = (" — an Info field is shown, never filtered"
                               if spec.panel_hook == INFO_ROW_HOOK
                               else " — this family has no Display Only")
                    v.err(p_path, f"{json.dumps(val)} is not valid{why}; one of: "
                                  + ", ".join(json.dumps(m) for m in modes))
                continue
            prm = params.get(name)
            if prm is None:
                v.err(p_path, f"unknown setting{_suggest(name, list(params) + ['mode'])}"
                              f" — {spec.key} takes: " + "; ".join(valid))
                continue
            info = panel_state.control_info(prm)
            if prm.kind == "checkbox":
                v.boolean(val, p_path)
            elif prm.kind == "combo":
                v.choice(val, p_path, info["choices"])
            elif prm.kind == "multi":
                v.names(val, p_path)
            elif prm.kind == "int":
                v.integer(val, p_path, info["min"], info["max"])
            else:
                v.number(val, p_path, info["min"], info["max"],
                         f" ({info['decimals']} decimals)")


def _validate_score(v, sc, present):
    if not present or not v.obj(sc, "score", SCORE_KEYS):
        return
    if "enabled" in sc:
        v.boolean(sc["enabled"], "score.enabled")
    if "method" in sc:
        v.choice(sc["method"], "score.method", list(scoring.METHODS))
    if "winsor" in sc:
        v.number(sc["winsor"], "score.winsor", scoring.WINSOR_MIN, scoring.WINSOR_MAX)
    if "min_factors" in sc and sc["min_factors"] is not None:
        v.integer(sc["min_factors"], "score.min_factors", 1, scoring.MIN_FACTORS_MAX)
    if "keep_top_n" in sc:
        v.integer(sc["keep_top_n"], "score.keep_top_n", 0, scoring.KEEP_TOP_MAX)
    if "factors" not in sc:
        return
    facs = sc["factors"]
    if not isinstance(facs, list):
        v.err("score.factors", f"must be a list of factors, got {_type_name(facs)}")
        return
    known = set(factor_columns())
    seen = set()
    for i, f in enumerate(facs):
        path = f"score.factors[{i}]"
        if not v.obj(f, path, FACTOR_KEYS):
            continue
        col = f.get("column")
        if not isinstance(col, str) or not col.strip():
            v.err(f"{path}.column", "missing — name the result column to score on")
        elif col not in known and not _Q_DYNAMIC.match(col):
            v.err(f"{path}.column", f"{json.dumps(col)} is not a numeric result column"
                                    f"{_suggest(col, known)} — run `describe` for "
                                    f"the columns")
        elif col in seen:
            v.err(f"{path}.column", f"{json.dumps(col)} is listed twice")
        else:
            seen.add(col)
        if "direction" in f:
            v.choice(f["direction"], f"{path}.direction", list(scoring.DIRECTIONS))
        if "weight" in f:
            v.number(f["weight"], f"{path}.weight", scoring.WEIGHT_MIN,
                     scoring.WEIGHT_MAX)
        if "enabled" in f:
            v.boolean(f["enabled"], f"{path}.enabled")


def _validate_output(v, o, present):
    if not present or not v.obj(o, "output", OUTPUT_KEYS):
        return
    path = o.get("path")
    if "path" in o and (not isinstance(path, str) or not path.strip()):
        v.err("output.path", "must be a file path (text)")
        path = None
    if "format" in o:
        v.choice(o["format"], "output.format", list(FORMATS))
    if "headers" in o:
        v.choice(o["headers"], "output.headers", list(HEADERS))
    if "report" in o and o["report"] is not None and (
            not isinstance(o["report"], str) or not o["report"].strip()):
        v.err("output.report", "must be a file path (text) or null")
    if isinstance(path, str) and path.strip():
        ext = EXTENSIONS.get(Path(path).suffix.lower())
        fmt = o.get("format")
        if fmt is None and ext is None:
            v.err("output.format", f"missing — {json.dumps(path)} has no "
                                   f"recognised extension (.csv .xlsx .parquet .json)")
        elif fmt in FORMATS and ext is not None and ext != fmt:
            v.err("output.format", f"{json.dumps(fmt)} does not match the path's "
                                   f"extension ({Path(path).suffix})")


# ─────────────────────────────────────────────────────────────────────────
# Applying a (validated) spec
# ─────────────────────────────────────────────────────────────────────────

def apply_spec(settings: RunSettings, rows: dict, spec: dict, *,
               latest: date) -> None:
    """The spec's own keys over whatever `settings` / `rows` hold. `spec`
    must already have passed `validate`."""
    if spec.get("color_rules") is not None:            # 9.3.0: REPLACES the base's
        from . import coloring
        settings.color_rules = coloring.spec_rules_payload(spec["color_rules"])
    w = spec.get("window") or {}
    if "timeframes" in w or w.get("custom_range"):
        # Ticking a window un-ticks Sequenced Run (the GUI's mutex).
        settings.sequenced_run = False
    if "timeframes" in w:
        settings.timeframe_days = sorted({periods.TIMEFRAMES[t] for t in w["timeframes"]})
    if "start" in w:
        settings.start = _iso(w["start"])
    if "end" in w:
        settings.end = latest if w["end"] == LATEST else _iso(w["end"])
    if "custom_range" in w:
        settings.custom_range = bool(w["custom_range"])
    if "omit_earlier_period_hits" in w:
        settings.omit_earlier_period_hits = bool(w["omit_earlier_period_hits"])
    if "lookback_days" in w:                           # 9.3.0
        settings.lookback_days = (None if w["lookback_days"] is None
                                  else int(w["lookback_days"]))
        if settings.lookback_days:
            # A window of the spec's own: it un-ticks Sequenced Run and replaces
            # a base preset's Custom range (the two cannot be combined).
            settings.sequenced_run = False
            settings.custom_range = False
    if "sequenced" in w:
        s = w["sequenced"]
        if s is None:
            settings.sequenced_run = False
        else:
            end = latest if s["end"] == LATEST else _iso(s["end"])
            settings.sequenced_cfg = (_iso(s["start"]), end, int(s["n"]), s["unit"])
            settings.sequenced_run = True
            settings.timeframe_days = []
            settings.custom_range = False

    u = spec.get("universe") or {}
    for k in ("include_etf", "include_adr", "lookup_display_only"):
        if k in u:
            setattr(settings, k, bool(u[k]))
    if "ipo_max_days" in u:
        if u["ipo_max_days"] is None:
            settings.ipo_mode = False
        else:
            settings.ipo_mode = True
            settings.ipo_max_days = int(u["ipo_max_days"])
    if "tickers" in u:
        t = u["tickers"]
        if t is None:
            settings.tickers = None
        else:
            items = [t] if isinstance(t, str) else list(t)
            settings.tickers = parse_ticker_list(",".join(items))

    e = spec.get("earnings") or {}
    if "dates_only" in e:
        settings.earnings_dates_only = bool(e["dates_only"])
    if "data_only" in e:
        settings.earnings_data_only = bool(e["data_only"])
    if "match_tolerance_days" in e:
        settings.match_tolerance_days = int(e["match_tolerance_days"])

    for key, entry in (spec.get("indicators") or {}).items():
        row = rows[key]
        mode = entry.get("mode")
        if mode is not None:
            row.enabled = mode == "filter"
            row.display_only = mode == "display"
        for name, val in entry.items():
            if name == "mode":
                continue
            prm = settings_of(row.spec)[name]
            row.values[prm.name] = panel_state.normalize(prm, val,
                                                         row.values[prm.name])

    if "score" in spec:
        merged = settings.score.to_json()
        merged.update(spec["score"])
        settings.score = scoring.ScoreConfig.from_json(merged)

    r = spec.get("refresh") or {}
    if "revisions" in r:
        settings.refresh_revisions_passers = r["revisions"] == "passers"
    if "over_cap" in r:
        settings.over_cap = r["over_cap"]


# ─────────────────────────────────────────────────────────────────────────
# Resolution
# ─────────────────────────────────────────────────────────────────────────

@dataclass
class Resolved:
    spec: dict
    settings: RunSettings
    rows: dict
    latest: date
    base_preset: Optional[str]
    base_data: Optional[dict]
    labeled_tfs: list
    params_list: list               # [(label, ScanParams)] before lookup changes
    warnings: list

    @property
    def lookup(self) -> bool:
        return self.settings.tickers is not None

    @property
    def sequenced(self) -> bool:
        return self.settings.sequenced


def presets_dir() -> Path:
    return config.DATA_DIR / "presets"


def preset_names(folder: Optional[Path] = None) -> list:
    folder = folder or presets_dir()
    try:
        return sorted(p.stem for p in folder.glob("*.json"))
    except OSError:
        return []


def load_preset(name: str, folder: Optional[Path] = None) -> dict:
    folder = folder or presets_dir()
    path = folder / f"{name}.json"
    if not path.is_file():
        names = preset_names(folder)
        listing = ", ".join(json.dumps(n) for n in names) if names else "none saved"
        raise SpecError([f"base.preset: no preset named {json.dumps(name)}"
                         f"{_suggest(name, names)} — presets: {listing}"])
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, ValueError) as exc:
        raise SpecError([f"base.preset: {json.dumps(name)} is corrupt or "
                         f"unreadable ({exc})"]) from exc
    if not isinstance(data, dict):
        raise SpecError([f"base.preset: {json.dumps(name)} is not a preset file"])
    return data


def resolve(spec, *, latest: date, presets_folder: Optional[Path] = None) -> Resolved:
    """Defaults -> base preset -> spec. Raises SpecError listing every
    problem."""
    errors = validate(spec)
    if errors:
        raise SpecError(errors)
    settings = RunSettings()
    rows = panel_state.new_rows()
    base_name, base_data = None, None
    if spec.get("base"):
        base_name = spec["base"]["preset"].strip()
        base_data = load_preset(base_name, presets_folder)
        apply_preset(settings, rows, base_data, latest=latest)
    apply_spec(settings, rows, spec, latest=latest)
    if settings.end is None:
        settings.end = latest

    problems = []
    beats = [k for k in ("consec_eps_beats", "consec_rev_beats")
             if k in rows and rows[k].is_enabled()]
    if settings.sequenced and beats:
        problems.append(
            "window.sequenced: a Sequenced Run cannot run with a Consecutive Beats "
            f"filter on ({', '.join(beats)}) — the GUI locks Sequenced Run while "
            "one is active; switch the beats filter to \"display\" or \"off\"")
    if settings.sequenced:
        s0, s1, _n, _u = settings.sequenced_cfg
        if s0 > s1:
            problems.append(f"window.sequenced: start {s0} is after end {s1}")
    elif settings.start > settings.end and (
            settings.custom_range
            or not (settings.timeframe_days or settings.lookback_days)):
        problems.append(f"window.start: {settings.start} is after the End date "
                        f"{settings.end}")
    if problems:
        raise SpecError(problems)
    try:
        labeled = periods.labeled_timeframes(
            start=settings.start, end=settings.end,
            timeframe_days=settings.timeframe_days,
            custom_range=settings.custom_range,
            sequenced_cfg=settings.sequenced_cfg if settings.sequenced else None,
            lookback_days=None if settings.sequenced else settings.lookback_days)
    except periods.NoPeriods as exc:
        raise SpecError([f"window.sequenced: {exc}"]) from exc
    score_json = settings.score.to_json()
    params_list = [
        (label, periods.params_for(
            rows, s, e,
            earnings_dates_only=settings.earnings_dates_only,
            earnings_data_only=settings.earnings_data_only,
            match_color_tolerance_days=settings.match_tolerance_days,
            score_config=score_json))
        for label, s, e in labeled]
    warnings = []
    if not settings.sequenced and settings.end < latest:
        warnings.append(
            f"End date {settings.end} is behind the latest available data "
            f"({latest}) — scanning AS-OF a past date, so recently-reported "
            f"quarters are excluded.")
    return Resolved(spec=spec, settings=settings, rows=rows, latest=latest,
                    base_preset=base_name, base_data=base_data,
                    labeled_tfs=labeled, params_list=params_list,
                    warnings=warnings)


# ─────────────────────────────────────────────────────────────────────────
# Spec <-> settings (Save Run Spec, the report's "resolved" block)
# ─────────────────────────────────────────────────────────────────────────

def spec_from_state(settings: RunSettings, rows: dict, *,
                    latest: Optional[date] = None,
                    description: Optional[str] = None) -> dict:
    """A spec that reproduces `settings` / `rows` from the compiled
    defaults (no base): the window, universe, earnings, score and refresh
    sections in full, and only the families that differ from their
    built-in state — each with its mode and the settings that differ.
    `latest`: an End equal to it is written as "latest"."""
    spec: dict = {"spec_version": SPEC_VERSION}
    if description:
        spec["description"] = description

    def _end(d):
        return LATEST if latest is not None and d == latest else d.isoformat()

    win: dict = {
        "timeframes": [periods.DAY_LABELS[d] for d in sorted(settings.timeframe_days)
                       if d in periods.DAY_LABELS],
        "start": settings.start.isoformat(),
        "end": _end(settings.end) if settings.end is not None else LATEST,
        "custom_range": bool(settings.custom_range),
        "sequenced": None,
        "omit_earlier_period_hits": bool(settings.omit_earlier_period_hits),
    }
    if settings.lookback_days and not settings.sequenced:   # 9.3.0
        win["lookback_days"] = int(settings.lookback_days)
    if settings.sequenced:
        s0, s1, n, unit = settings.sequenced_cfg
        win["timeframes"], win["custom_range"] = [], False
        win["sequenced"] = {"start": s0.isoformat(), "end": _end(s1),
                            "n": int(n), "unit": unit}
    spec["window"] = win
    uni: dict = {"include_etf": bool(settings.include_etf),
                 "include_adr": bool(settings.include_adr),
                 "ipo_max_days": int(settings.ipo_max_days) if settings.ipo_mode else None}
    if settings.tickers is not None:
        uni["tickers"] = list(settings.tickers)
        uni["lookup_display_only"] = bool(settings.lookup_display_only)
    spec["universe"] = uni
    spec["earnings"] = {"dates_only": bool(settings.earnings_dates_only),
                        "data_only": bool(settings.earnings_data_only),
                        "match_tolerance_days": int(settings.match_tolerance_days)}
    defaults = panel_state.default_entries()
    ind: dict = {}
    for key, row in rows.items():
        cur, dflt = row.to_dict(), defaults[key]
        if cur == dflt:
            continue
        mode = row.mode
        if mode == "filter" and row.spec.panel_hook == INFO_ROW_HOOK:
            # A hand-edited preset can tick an Info row's (disabled) Filter;
            # finviz.scan_params treats it as Display Only either way.
            mode = "display"
        entry = {"mode": mode}
        for prm in row.spec.params:
            if row.values[prm.name] != dflt[prm.name]:
                entry[setting_name(prm)] = row.values[prm.name]
        ind[key] = entry
    spec["indicators"] = ind
    if settings.score != scoring.ScoreConfig():
        spec["score"] = settings.score.to_json()
    if settings.refresh_revisions_passers:
        spec["refresh"] = {"revisions": "passers", "over_cap": settings.over_cap}
    if settings.color_rules is not None:               # 9.3.0
        from . import coloring
        rules = coloring.rules_from_json(settings.color_rules)
        if not coloring.is_default(rules):
            spec["color_rules"] = coloring.rules_to_json(rules)
    return spec


def effective_color_rules(settings: RunSettings) -> list:
    """The rules a run is coloured with (9.3.0): its own, else the built-in."""
    from . import coloring
    if settings.color_rules is None:
        return coloring.default_rules()
    return coloring.rules_from_json(settings.color_rules)


def preset_data(resolved: Resolved) -> dict:
    """The resolved run as preset data for the GUI's preset loader (Run From
    Spec): the base preset's view settings (columns, hides, colours, view
    toggles) when there is one, with every scan setting replaced by the
    resolved value. Stamped with the current schema, so no migration
    re-runs on rows that already had it."""
    st = resolved.settings
    data = dict(resolved.base_data or {})
    for k in ("earnings_only_mode", "view_earnings_only"):
        data.pop(k, None)
    data.update({
        "_preset_version": panel_state.PRESET_SCHEMA_VERSION,
        "indicators": panel_state.rows_to_dict(resolved.rows),
        "start_date": st.start.isoformat(),
        "end_date": st.end.isoformat(),
        "include_etf": bool(st.include_etf),
        "include_adr": bool(st.include_adr),
        "ipo_mode": bool(st.ipo_mode),
        "ipo_max_days": int(st.ipo_max_days),
        "timeframe_days": sorted(st.timeframe_days),
        "custom_range": bool(st.custom_range),
        "sequenced_run": bool(st.sequenced_run),
        "sequenced_cfg": (None if st.sequenced_cfg is None else {
            "start": st.sequenced_cfg[0].isoformat(),
            "end": st.sequenced_cfg[1].isoformat(),
            "n": int(st.sequenced_cfg[2]), "unit": str(st.sequenced_cfg[3])}),
        "earnings_dates_only": bool(st.earnings_dates_only),
        "earnings_data_only": bool(st.earnings_data_only),
        "score_config": st.score.to_json(),
        "omit_earlier_period_hits": bool(st.omit_earlier_period_hits),
        "refresh_revisions_passers": bool(st.refresh_revisions_passers),
    })
    if st.color_rules is not None:                     # 9.3.0
        data["color_rules"] = st.color_rules
    if st.lookback_days and not st.sequenced:          # 9.3.0
        # The window has no N-day box: it scans the same dates as a Custom range.
        data["custom_range"] = True
        data["start_date"] = lookback_start(st).isoformat()
    return data


def lookback_start(st: RunSettings) -> date:
    """The first day of `window.lookback_days` ending at End (9.3.0)."""
    return periods.window_start(st.end, int(st.lookback_days))


# ─────────────────────────────────────────────────────────────────────────
# Running
# ─────────────────────────────────────────────────────────────────────────

@dataclass
class RunOutput:
    frames: dict                    # {period label: DataFrame} (raw values)
    period_order: list
    report: dict
    exit_code: int = EXIT_OK
    resolved: Optional[Resolved] = None
    result: Any = None              # periods.PeriodsResult
    files: dict = field(default_factory=dict)


def load_store():
    """`(universe_df, cached_universe_symbols, cached_set)` — the GUI's
    `_symbols`: universe symbols that have cached OHLCV."""
    from .data_engine import cached_symbols
    from .ticker_universe import load_universe
    try:
        universe = load_universe()
    except FileNotFoundError as exc:
        raise StoreError("No universe file found in the data directory "
                         f"({config.DATA_DIR}).") from exc
    cached = cached_symbols()
    all_syms = [s for s in universe["symbol"].tolist()
                if isinstance(s, str) and s.strip()]
    syms = [s for s in all_syms if s in cached]
    if not syms:
        raise StoreError("No cached OHLCV data in the data directory "
                         f"({config.DATA_DIR}).")
    return universe, syms, cached


def finviz_skip_set(universe_df) -> set:
    """The GUI's `_combined_finviz_skip_set`: the finviz skip list, the
    universal blacklist, and every ETF / ADR in the universe."""
    from . import earnings_sources
    from .skiplists import BlacklistManager
    src = earnings_sources.get("finviz")
    out = set(BlacklistManager(config.FINVIZ_BLACKLIST_FILE,
                               label=src.skip_label).load())
    out |= set(BlacklistManager(config.DATA_DIR / "blacklist.txt", fmt="csv",
                                label="blacklist").load())
    if universe_df is not None and not universe_df.empty:
        mask = pd.Series(False, index=universe_df.index)
        for col in ("etf", "adr"):
            if col in universe_df.columns:
                mask |= universe_df[col].fillna(False).astype(bool)
        out |= {s.upper().strip() for s in universe_df.loc[mask, "symbol"]
                if isinstance(s, str) and s.strip()}
    return out


def _refresh_passers(candidates, params_list, universe_df, *, over_cap: str,
                     what: str, say, should_stop) -> list:
    """The GUI's `refresh_then_run` without the dialogs: refresh the
    stale ones among `candidates`; returns the notes for the report."""
    from . import revisions_sweep as rsw
    noun = "passers" if what == "Scan" else "tickers"
    covered = rsw.covered_symbols()
    skip = finviz_skip_set(universe_df)
    pool = [s for s in candidates if s.upper() in covered and s.upper() not in skip]
    age = rsw.max_fetch_age(params_list)
    if not pool:
        return [f"Refresh revisions for passers: none of the {len(candidates):,} "
                f"{noun} are finviz-covered - nothing to refresh."]
    stale = rsw.stale_symbols(pool, max_age_days=age)
    if not stale:
        return [f"Refresh revisions for passers: all {len(pool):,} covered {noun} "
                f"were fetched within {age} days - nothing to refresh."]
    cap = int(config.ESTIMATE_REVISIONS_PASSER_CAP)
    if len(stale) > cap:
        if over_cap == "skip":
            return [f"Refresh revisions for passers: skipped (refresh.over_cap = "
                    f"\"skip\") - {len(stale):,} stale, above the {cap:,} cap; the "
                    f"{what.lower()} ran on the stored revisions."]
        if over_cap == "cap":
            stale = stale[:cap]
    say(f"Refresh revisions for passers: {len(stale):,} of {len(pool):,} covered "
        f"{noun} are older than {age} days - refreshing before the "
        f"{what.lower()}.")
    summary = rsw.run_refresh(
        stale, should_stop=should_stop,
        progress=lambda d, t, _s: say(f"  revisions refreshed {d:,} / {t:,}"))
    done = int(summary.get("done", 0))
    if summary.get("stopped"):
        return [f"Revisions refresh stopped after {done:,} of {len(stale):,} - "
                f"this {what.lower()} ran on the revisions as they stood."]
    if summary.get("aborted"):
        return [f"Revisions refresh aborted (finviz throttling) after {done:,} of "
                f"{len(stale):,} - this {what.lower()} ran on the revisions as "
                f"they stood."]
    return [f"Revisions refreshed for {done:,} ticker(s) before this "
            f"{what.lower()}."]


def check_writes(resolved: Resolved, allow_writes: bool) -> None:
    if resolved.settings.refresh_revisions_passers and not allow_writes:
        src = ("the spec sets refresh.revisions = \"passers\""
               if (resolved.spec.get("refresh") or {}).get("revisions") == "passers"
               else f"the base preset {json.dumps(resolved.base_preset)} turns on "
                    f"\"Refresh revisions for passers\"")
        raise WritesRefused(
            f"{src}, which fetches estimate revisions and writes them to the "
            f"store. Pass --allow-writes (allow_writes=True) to allow it, or set "
            f"refresh.revisions to \"none\".")


def run_spec(spec, *, allow_writes: bool = False, out_path=None,
             spec_path=None, presets_folder=None,
             progress: Optional[Callable] = None,
             say: Optional[Callable] = None,
             should_stop: Optional[Callable] = None,
             styled: bool = False) -> RunOutput:
    """Resolve and run `spec` (a dict, or a path to a JSON file). Returns
    the per-period frames and the run report; writes the results and the
    report when the spec (or `out_path`) gives a path.

    `presets_folder`: where `base.preset` is looked up (default: the data
    directory's presets/).

    `styled` (9.2.0, CLI `--styled`): also write the in-app run file
    `<results>.tsfh.parquet` beside the results (every column, including the
    hidden styling ones; see runfile.py). Needs an output path.

    Raises SpecError (invalid spec), WritesRefused (writes without
    `allow_writes`), StoreError (the store cannot serve the run) or Stopped
    (9.5.0: `should_stop()` answered True; nothing is written)."""
    t0 = time.time()
    started = datetime.now().isoformat(timespec="seconds")
    say = say or (lambda _line: None)
    if isinstance(spec, (str, Path)):
        spec_path = Path(spec)
        spec = read_spec_file(spec_path)
    errors = validate(spec)            # an invalid spec is reported as such
    if errors:                         # before the store is even opened
        raise SpecError(errors)
    universe, cached_syms, cached = load_store()
    latest = periods.latest_data_date(cached_syms)
    resolved = resolve(spec, latest=latest, presets_folder=presets_folder)
    check_writes(resolved, allow_writes)
    args = (spec, resolved, universe, cached_syms, cached, latest)
    kw = dict(out_path=out_path, spec_path=spec_path, progress=progress,
              say=say, should_stop=should_stop, t0=t0, started=started,
              styled=styled)
    if not resolved.settings.refresh_revisions_passers:
        return _run_resolved(*args, **kw)
    # 9.1.0: a writing run takes the app's one-copy guard for its whole run.
    # The store's write locks are per process, so a run beside the open app
    # could race the app's own revisions writes.
    from . import single_instance
    with single_instance.hold(config.DATA_DIR) as ours:
        if not ours:
            raise WritesRefused(app_open_message())
        return _run_resolved(*args, **kw)


def app_open_message() -> str:
    return (f"Trade Scanner FH (or another run that writes) is using this data "
            f"folder: {config.DATA_DIR}. A run that writes estimate revisions "
            f"cannot share the store with it - close the app and run again, or "
            f"set refresh.revisions to \"none\".")


def _run_resolved(spec, resolved, universe, cached_syms, cached, latest, *,
                  out_path, spec_path, progress, say, should_stop, t0,
                  started, styled=False) -> RunOutput:
    """The run itself, once the spec is resolved and its writes are cleared."""
    out_cfg = output_settings(
        spec, out_path=out_path,
        base_dir=Path(spec_path).parent if spec_path is not None else None)
    if styled and out_cfg["path"] is None:
        raise SpecError(["--styled needs an output path (--out or output.path): the "
                         "in-app file is written beside the results"])
    if out_cfg["path"] is not None:
        _check_output_path(out_cfg["path"])
        if out_cfg["report"] is not None:
            _check_output_path(out_cfg["report"])

    st = resolved.settings
    notes: list = []
    lookup_info = None
    if resolved.lookup:
        requested = resolve_tickers(st.tickers, cached)
        symbols = [c for _t, c in requested if c]
        if not symbols:
            raise StoreError("None of these tickers have cached OHLCV data: "
                             + ", ".join(t for t, _c in requested))
        params_list = []
        for label, p in resolved.params_list:
            adjusted, why = _lookup_params(p, st.lookup_display_only)
            params_list.append((label, adjusted))
            notes.extend(n for n in why if n not in notes)
        # Display-only shows every ticker in every period, so Omit intra-run
        # would hand all of them to the first period (the GUI's rule).
        omit_intra = st.omit_earlier_period_hits and not st.lookup_display_only
        lookup_info = {"requested": requested, "display_only": st.lookup_display_only}
    else:
        symbols = periods.filtered_symbols(
            cached_syms, universe, greylist=periods.load_greylist(),
            include_etf=st.include_etf, include_adr=st.include_adr,
            ipo_max_days=st.ipo_max_days if st.ipo_mode else None)
        if not symbols:
            raise StoreError("No tickers remain after applying universe filters "
                             "(ETF/ADR/IPO).")
        params_list = list(resolved.params_list)
        omit_intra = st.omit_earlier_period_hits

    from . import revisions_sweep as rsw
    if st.refresh_revisions_passers and rsw.live_specs(params_list):
        what = "Lookup" if resolved.lookup else "Scan"
        backdated = st.sequenced or any(e < latest for _l, _s, e in resolved.labeled_tfs)
        if backdated:
            notes.append(f"Refresh revisions for passers: skipped - the "
                         f"{what.lower()}'s End is backdated (the stored history "
                         f"already covers it).")
        else:
            if resolved.lookup:
                candidates = symbols
            else:
                say("Refresh revisions for passers: pass 1 - running the funnel "
                    f"without the revision filters over {len(symbols):,} tickers...")
                pre = periods.run_periods(
                    symbols, [(lbl, rsw.without_revisions(p)) for lbl, p in params_list],
                    sequenced=st.sequenced, omit_intra_run=omit_intra,
                    progress=progress, should_stop=should_stop)
                candidates = sorted(pre.total_unique_symbols())
                say(f"Refresh revisions for passers: pass 1 kept "
                    f"{len(candidates):,} ticker(s).")
            notes.extend(_refresh_passers(candidates, params_list, universe,
                                          over_cap=st.over_cap, what=what,
                                          say=say, should_stop=should_stop))

    tf_desc = ", ".join(lbl for lbl, _s, _e in resolved.labeled_tfs)
    say(f"{'Sequenced Run: ' if st.sequenced else ''}"
        f"{'Lookup' if resolved.lookup else 'Scanning'} {len(symbols)} tickers across "
        f"{len(resolved.labeled_tfs)} timeframe(s): {tf_desc}")
    for w in resolved.warnings:
        say(f"⚠ {w}")
    getattr(progress, "plan", lambda _titles: None)([lbl for lbl, _p in params_list])
    res = periods.run_periods(symbols, params_list, sequenced=st.sequenced,
                              omit_intra_run=omit_intra, lookup=resolved.lookup,
                              progress=progress, say=say, should_stop=should_stop)
    # 9.5.0: a stopped run has partial periods. Writing them would replace the
    # last good results file (and its "new" baseline) with half a scan.
    if should_stop is not None and should_stop():
        raise Stopped("stopped before it finished - no results were written")
    frames = {lbl: res.period_results.get(lbl, pd.DataFrame())
              for lbl in res.period_order}
    crashed = any(e.get("symbol") == "<scan>" for e in res.errors
                  if isinstance(e, dict))
    exit_code = EXIT_ERROR if crashed else EXIT_OK
    report = build_report(resolved, res, frames, symbols=symbols,
                          cached_count=len(cached_syms), notes=notes,
                          lookup_info=lookup_info, omit_intra=omit_intra,
                          started=started, elapsed=time.time() - t0,
                          spec_path=spec_path, exit_code=exit_code)
    out = RunOutput(frames=frames, period_order=list(res.period_order),
                    report=report, exit_code=exit_code, resolved=resolved,
                    result=res)
    if out_cfg["path"] is not None:
        if out_cfg["report"] is not None:
            mark_new(report, previous_symbols(out_cfg["report"]))
        rules = effective_color_rules(resolved.settings)
        out.files = write_outputs(out, out_cfg, color_rules=rules)
        if styled:
            from . import runfile
            out.files["styled"] = runfile.styled_path_for(out_cfg["path"])
        report["outputs"] = {k: str(v) for k, v in out.files.items()}
        if styled:
            _check_output_path(out.files["styled"])
            write_styled(out, out.files["styled"], name=_run_name(resolved, spec_path),
                         color_rules=rules)
        if out_cfg["report"] is not None:
            _atomic_text(out_cfg["report"], json.dumps(report, indent=2, default=str))
    return out


JOB_ENV = "TRADE_SCANNER_FH_JOB"     # set by jobs.run_job while a job's command runs


def _run_name(resolved, spec_path) -> str:
    """What the in-app file is called in the Runs tab: the job's name, else
    the spec file's name, else the base preset."""
    job = os.environ.get(JOB_ENV, "").strip()
    if job:
        return job
    if spec_path is not None and resolved.base_preset is None:
        return Path(spec_path).stem
    return resolved.base_preset or (Path(spec_path).stem if spec_path else "scan")


def write_styled(out: "RunOutput", path, *, name: str, source: Optional[str] = None,
                 color_rules: Optional[list] = None) -> Path:
    """Write `out` as an in-app run file (9.2.0). The command line has no
    watch-list history, so Chg is taken from the report's `new`: "NEW" for a
    ticker the previous run did not have, blank otherwise; no Chg when there
    was nothing to compare with (the app's rule for a first run).

    `color_rules` (9.3.0): the rules the run was coloured with, kept in the
    file so the Runs tab reopens it with them."""
    from . import runfile
    new_by = {p.get("label"): p.get("new") for p in out.report.get("periods", [])}
    frames = {}
    for lbl in out.period_order:
        df = out.frames.get(lbl)
        if df is None:
            continue
        df = df.copy()
        new = new_by.get(lbl)
        if isinstance(new, list) and "symbol" in df.columns and "chg" not in df.columns:
            nset = set(new)
            df["chg"] = df["symbol"].astype(str).map(lambda s: "NEW" if s in nset else "")
        frames[lbl] = df
    if source is None:
        source = "job" if os.environ.get(JOB_ENV, "").strip() else "cli"
    extra = None
    if color_rules is not None:
        from . import coloring
        extra = {"color_rules": coloring.rules_to_json(color_rules)}
    return runfile.write_run_file(path, frames, list(out.period_order), report=out.report,
                                  kind=out.report.get("kind", "scan"), source=source, name=name,
                                  extra=extra)


def _lookup_params(p, display_only):
    from .scanner import lookup_params
    return lookup_params(p, display_only=display_only)


def read_spec_file(path) -> dict:
    path = Path(path)
    try:
        text = path.read_text(encoding="utf-8-sig")
    except OSError as exc:
        raise SpecError([f"cannot read the spec file {path}: {exc}"]) from exc
    try:
        data = json.loads(text)
    except ValueError as exc:
        raise SpecError([f"{path.name} is not valid JSON: {exc}"]) from exc
    return data


# ─────────────────────────────────────────────────────────────────────────
# Report and outputs
# ─────────────────────────────────────────────────────────────────────────

def build_report(resolved: Resolved, res, frames, *, symbols, cached_count,
                 notes, lookup_info, omit_intra, started, elapsed, spec_path,
                 exit_code) -> dict:
    st = resolved.settings
    period_rows = []
    labels = {lbl: (s, e) for lbl, s, e in resolved.labeled_tfs}
    for lbl in res.period_order:
        rep = res.period_reports.get(lbl, {})
        s, e = labels.get(lbl, (None, None))
        period_rows.append({
            "label": lbl,
            "start": s.isoformat() if s else None,
            "end": e.isoformat() if e else None,
            "rows": int(len(frames.get(lbl, ()))),
            "symbols": _symbols(frames.get(lbl)),
            "funnel": [{"stage": n, "before": int(b), "passed": int(p)}
                       for n, p, b in rep.get("funnel", [])],
            "notes": list(rep.get("notes", [])),
            "errors": [{"symbol": e2.get("symbol"), "error": e2.get("error")}
                       for e2 in rep.get("errors", []) if isinstance(e2, dict)],
            "elapsed_sec": round(float(rep.get("elapsed", 0.0)), 3),
        })
    report: dict = {
        "app": "trade_scanner_fh",
        "version": __version__,
        "spec_version": SPEC_VERSION,
        "spec_file": str(spec_path) if spec_path else None,
        "ok": exit_code == EXIT_OK,
        "exit_code": exit_code,
        "started": started,
        "elapsed_sec": round(elapsed, 3),
        "kind": "lookup" if resolved.lookup else "scan",
        "base_preset": resolved.base_preset,
        "store": {
            "data_dir": str(config.DATA_DIR),
            "presets_dir": str(presets_dir()),
            "newest_ohlcv_date": resolved.latest.isoformat(),
            "cached_symbols": int(cached_count),
            "scanned_symbols": int(len(symbols)),
        },
        "resolved": spec_from_state(st, resolved.rows),
        "sequenced": st.sequenced,
        "omit_earlier_period_hits": bool(omit_intra),
        "periods": period_rows,
        "notes": list(notes),
        "warnings": list(resolved.warnings),
        "errors": [{"symbol": e.get("symbol"), "error": e.get("error")}
                   for e in res.errors if isinstance(e, dict)],
        "non_point_in_time": sorted(_non_pit_live(resolved)),
    }
    if lookup_info is not None:
        from .lookup_core import report_lines
        shown = {lbl: (set(df["symbol"]) if "symbol" in df.columns else set(),
                       set(), set()) for lbl, df in frames.items()}
        report["lookup"] = {
            "requested": [{"typed": t, "matched": c}
                          for t, c in lookup_info["requested"]],
            "display_only": bool(lookup_info["display_only"]),
            "report": report_lines(
                display_only=lookup_info["display_only"],
                requested=lookup_info["requested"],
                period_order=list(res.period_order),
                period_outcomes=res.period_outcomes, view_split=shown,
                notes=notes, intra_run_omit=omit_intra),
        }
    return report


def _symbols(df) -> list:
    """A period's tickers, in result order (9.1.0)."""
    if df is None or getattr(df, "empty", True) or "symbol" not in df.columns:
        return []
    return [str(s) for s in df["symbol"].tolist()]


def previous_symbols(report_path) -> Optional[dict]:
    """{period label: set of tickers} from the report a previous run wrote at
    `report_path`, or None when there is none to compare with (no file, an
    unreadable one, or one written before reports listed their tickers)."""
    try:
        old = json.loads(Path(report_path).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    prev = {p.get("label"): set(p["symbols"]) for p in old.get("periods") or []
            if isinstance(p, dict) and isinstance(p.get("symbols"), list)}
    return prev or None


def mark_new(report: dict, prev: Optional[dict]) -> None:
    """Each period's `new`: its tickers that the previous run's same period
    did not have (9.1.0; the CLI toast's "N new"). None when there is nothing
    to compare with - a first run is not "all new"."""
    for p in report.get("periods") or []:
        before = prev.get(p.get("label")) if prev else None
        p["new"] = (None if before is None
                    else [s for s in p.get("symbols", []) if s not in before])


def _non_pit_live(resolved: Resolved) -> set:
    """Live families whose values are current, not as of the scan End."""
    non_pit = set(_reg.non_point_in_time_keys())
    return {k for k, row in resolved.rows.items()
            if k in non_pit and row.mode != "off"}


def output_settings(spec: dict, *, out_path=None, base_dir=None) -> dict:
    """Where and how to write. `out_path` (the CLI's --out) overrides
    output.path; relative paths IN the spec resolve against `base_dir` (the
    spec file's folder), so a spec and its results stay together."""
    o = dict(spec.get("output") or {})

    def _place(p):
        p = Path(p)
        return p if p.is_absolute() or base_dir is None else Path(base_dir) / p

    path = Path(out_path) if out_path is not None else (
        _place(o["path"]) if o.get("path") else None)
    if path is None:
        return {"path": None, "format": None, "headers": "keys", "report": None}
    fmt = o.get("format") or EXTENSIONS.get(path.suffix.lower())
    if out_path is not None and EXTENSIONS.get(path.suffix.lower()):
        fmt = EXTENSIONS[path.suffix.lower()]
    if fmt not in FORMATS:
        raise SpecError([f"output.format: cannot tell the format of {path} — "
                         f"use a .csv / .xlsx / .parquet / .json path"])
    report = o.get("report")
    report = _place(report) if report else path.with_name(path.stem + ".report.json")
    return {"path": path, "format": fmt, "headers": o.get("headers", "keys"),
            "report": report}


def _check_output_path(path: Path) -> None:
    """Results never go inside the data directory: the CLI never writes the
    store."""
    try:
        target = Path(path).resolve()
        data = Path(config.DATA_DIR).resolve()
    except OSError:
        return
    if target == data or data in target.parents:
        raise SpecError([f"output: {path} is inside the data directory ({data}) — "
                         f"write results somewhere else (the CLI never writes "
                         f"the store)"])


def output_columns(df: pd.DataFrame) -> list:
    """The columns written for a period: the table's static column order
    first, then any other (per-quarter) column in frame order; never a
    hidden helper column (leading underscore)."""
    present = [c for c in df.columns if not str(c).startswith("_")]
    static = [k for _h, k, _f in _reg.result_columns()]
    in_frame = set(present)
    ordered = [k for k in static if k in in_frame]
    seen = set(ordered)
    ordered += [c for c in present if c not in seen]
    return ordered


def _labels() -> dict:
    out = {k: h for h, k, _f in _reg.result_columns()}
    out.update(_reg.export_headers())
    out["period"] = "Period"
    return out


def _headers(cols, mode: str) -> list:
    if mode != "labels":
        return list(cols)
    names = _labels()
    out, used = [], set()
    for c in cols:
        h = names.get(c, c)
        if h in used:
            h = f"{h} ({c})"
        used.add(h)
        out.append(h)
    return out


def results_table(frames: dict, order: list, *, headers: str = "keys") -> pd.DataFrame:
    """Every period in one table, `period` first."""
    parts, cols = [], ["period"]
    for lbl in order:
        df = frames.get(lbl)
        if df is None or df.empty:
            continue
        keep = output_columns(df)
        for c in keep:
            if c not in cols:
                cols.append(c)
        part = df[keep].copy()
        part.insert(0, "period", lbl)
        parts.append(part)
    table = (pd.concat(parts, ignore_index=True, sort=False)
             if parts else pd.DataFrame(columns=["period", "symbol"]))
    table = table.reindex(columns=[c for c in cols if c in table.columns]
                          or table.columns)
    table.columns = _headers(list(table.columns), headers)
    return table


def _paint_xlsx(ws, df, rules, cols) -> None:
    """Colour one results sheet by `rules` (9.3.0). A failing rule set costs
    the colours, never the file."""
    from . import coloring
    try:
        coloring.paint_sheet(ws, coloring.evaluate(df, rules, list(cols)), list(cols))
    except Exception as exc:                             # noqa: BLE001
        log.warning("XLSX colours skipped: %s", exc)


def _sheet_name(label: str, used: set) -> str:
    name = re.sub(r"[\[\]:*?/\\]", "-", label).strip("'") or "Results"
    name = name[:31]
    base, i = name, 2
    while name.lower() in used:
        suffix = f" ({i})"
        name = base[:31 - len(suffix)] + suffix
        i += 1
    used.add(name.lower())
    return name


def _atomic_text(path: Path, text: str) -> None:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    tmp.write_text(text, encoding="utf-8")
    os.replace(tmp, path)


def _atomic_write(path: Path, writer: Callable[[Path], None]) -> None:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.{os.getpid()}.tmp{path.suffix}")
    try:
        writer(tmp)
        os.replace(tmp, path)
    finally:
        if tmp.exists():
            try:
                tmp.unlink()
            except OSError:
                pass


def _parquet_safe(df: pd.DataFrame) -> pd.DataFrame:
    """Object columns pyarrow cannot type (mixed values) become text."""
    import pyarrow as pa
    out = df.copy()
    for c in out.columns:
        if out[c].dtype == object:
            try:
                pa.array(out[c], from_pandas=True)
            except (pa.ArrowInvalid, pa.ArrowTypeError, TypeError, ValueError):
                out[c] = [None if (x is None or (isinstance(x, float) and math.isnan(x)))
                          else str(x) for x in out[c]]
    out.columns = [str(c) for c in out.columns]
    return out


def write_outputs(out: RunOutput, cfg: dict, *, color_rules: Optional[list] = None) -> dict:
    """Write the results in `cfg["format"]` to `cfg["path"]`; returns the
    files written. CSV / XLSX get the exports' formula neutralisation.

    `color_rules` (9.3.0): an XLSX's cells are coloured by them (text colour,
    fill, bold), as the window's Excel export colours its sheets."""
    from .export_safety import _neutralize_formulas
    path, fmt, headers = cfg["path"], cfg["format"], cfg["headers"]
    if fmt == "xlsx":
        def _xlsx(tmp):
            used: set = set()
            with pd.ExcelWriter(tmp, engine="openpyxl") as xw:
                wrote = False
                for lbl in out.period_order:
                    df = out.frames.get(lbl)
                    if df is None:
                        continue
                    cols = output_columns(df) if not df.empty else ["symbol"]
                    sheet = df.reindex(columns=cols).copy()
                    sheet.columns = _headers(cols, headers)
                    name = _sheet_name(lbl, used)
                    _neutralize_formulas(sheet).to_excel(xw, sheet_name=name, index=False)
                    if color_rules is not None and not df.empty:
                        _paint_xlsx(xw.sheets[name], df, color_rules, cols)
                    wrote = True
                if not wrote:
                    pd.DataFrame(columns=["symbol"]).to_excel(
                        xw, sheet_name="Results", index=False)
        _atomic_write(path, _xlsx)
        return {"results": path, "report": cfg["report"]}
    table = results_table(out.frames, out.period_order, headers=headers)
    if fmt == "csv":
        _atomic_write(path, lambda tmp: _neutralize_formulas(table.copy()).to_csv(
            tmp, index=False))
    elif fmt == "parquet":
        _atomic_write(path, lambda tmp: _parquet_safe(table).to_parquet(
            tmp, index=False))
    else:
        _atomic_write(path, lambda tmp: tmp.write_text(
            table.to_json(orient="records", date_format="iso", indent=1,
                          double_precision=15), encoding="utf-8"))
    return {"results": path, "report": cfg["report"]}


# ─────────────────────────────────────────────────────────────────────────
# describe
# ─────────────────────────────────────────────────────────────────────────

def _color_rules_schema() -> dict:
    from . import coloring
    return coloring.rules_schema()


def describe() -> dict:
    """Everything a spec can set, as JSON: the sections and their keys, every
    filter family with its modes and settings (type, range, default), every
    output column with its family and point-in-time flag."""
    specs = panel_state.row_specs()
    describe_by_key = {d["key"]: d for d in _reg.describe()}
    non_pit = set(_reg.non_point_in_time_keys())
    families = []
    for spec in specs:
        d = describe_by_key.get(spec.key, {})
        families.append({
            "key": spec.key,
            "label": spec.label,
            "section": spec.section,
            "subsection": spec.subsection or None,
            "modes": list(_modes_for(spec)),
            "default_mode": "filter" if spec.default_enabled else "off",
            "point_in_time": spec.key not in non_pit,
            # v9.3.0: why not (snapshot = today's values; hindsight = right
            # only at the latest End). None when point-in-time.
            "point_in_time_note": _reg.not_pit_tip(spec),
            "score_direction": spec.score,
            "settings": [dict(name=setting_name(p), label=p.label,
                              **panel_state.control_info(p)) for p in spec.params],
            "columns": [c["key"] for c in d.get("columns", [])],
            "notes": spec.notes or None,
        })
    family_of = {}
    for spec in specs:
        for c in spec.columns:
            family_of[c.key] = spec.key
    tips = _reg.header_tooltips()
    columns = []
    for header, key, fmt in _reg.result_columns():
        fam = family_of.get(key) or _reg.family_of_column(key)
        columns.append({
            "key": key, "header": header,
            "family": fam,
            "point_in_time": not (fam in non_pit if fam else False),
            "date": fmt is _fmt_date,
            "tooltip": tips.get(key),
        })
    return {
        "app": "trade_scanner_fh",
        "version": __version__,
        "spec_version": SPEC_VERSION,
        "sections": {
            "spec_version": {"type": "int", "required": True, "value": SPEC_VERSION},
            "description": {"type": "text", "default": None},
            "base": {"preset": {"type": "text", "default": None,
                                "note": "a preset name from the store's presets folder"}},
            "window": {
                "timeframes": {"type": "list", "choices": list(periods.TIMEFRAMES),
                               "default": []},
                "start": {"type": "date", "default": DEFAULT_START.isoformat(),
                          "note": "the Custom range's start, and the single "
                                  "window's start when no timeframe is ticked"},
                "end": {"type": "date or \"latest\"", "default": LATEST},
                "custom_range": {"type": "bool", "default": False},
                "sequenced": {"type": "object or null", "default": None,
                              "keys": {"start": "date", "end": "date or \"latest\"",
                                       "n": f"int {SEQ_N_MIN}..{SEQ_N_MAX}",
                                       "unit": list(periods.SEQUENCE_UNITS)}},
                "omit_earlier_period_hits": {"type": "bool", "default": False},
                "lookback_days": {"type": f"int {LOOKBACK_MIN}..{LOOKBACK_MAX} or null",
                                  "default": None,
                                  "note": "one more window: the N calendar days ending "
                                          "at End, counted as the timeframes are (1M = "
                                          "30 days), labelled \"ND\". A backtest "
                                          "variant may use it instead of a timeframe; "
                                          "its window moves with each as-of date. Not "
                                          "with custom_range or sequenced. In the window "
                                          "it shows as a Custom range of those dates."},
            },
            "universe": {
                "include_etf": {"type": "bool", "default": False},
                "include_adr": {"type": "bool", "default": True},
                "ipo_max_days": {"type": f"int {IPO_MIN}..{IPO_MAX} or null",
                                 "default": None},
                "tickers": {"type": "list of tickers, text, or null", "default": None,
                            "note": "set -> a Lookup over these tickers; the "
                                    "universe filters do not apply"},
                "lookup_display_only": {"type": "bool", "default": False},
            },
            "earnings": {
                "dates_only": {"type": "bool", "default": False},
                "data_only": {"type": "bool", "default": False},
                "match_tolerance_days": {"type": f"int {TOLERANCE_MIN}..{TOLERANCE_MAX}",
                                         "default": 1},
            },
            "indicators": {"type": "object", "note": "{family key: {mode, settings}} "
                                                     "— see families"},
            "score": {
                "enabled": {"type": "bool", "default": False},
                "method": {"type": "choice", "choices": list(scoring.METHODS),
                           "default": scoring.RANK_AVG},
                "winsor": {"type": f"number {scoring.WINSOR_MIN}..{scoring.WINSOR_MAX}",
                           "default": scoring.WINSOR_DEFAULT},
                "min_factors": {"type": f"int 1..{scoring.MIN_FACTORS_MAX} or null",
                                "default": None},
                "keep_top_n": {"type": f"int 0..{scoring.KEEP_TOP_MAX}", "default": 0},
                "factors": {"type": "list", "item": {
                    "column": "a numeric result column (see columns)",
                    "direction": list(scoring.DIRECTIONS),
                    "weight": f"number {scoring.WEIGHT_MIN}..{scoring.WEIGHT_MAX}, "
                              f"default {scoring.WEIGHT_DEFAULT}",
                    "enabled": "bool, default true"}},
            },
            "refresh": {
                "revisions": {"type": "choice", "choices": list(REVISIONS),
                              "default": "none",
                              "note": "\"passers\" writes the revisions store: "
                                      "needs --allow-writes"},
                "over_cap": {"type": "choice", "choices": list(OVER_CAP),
                             "default": "cap"},
            },
            "color_rules": _color_rules_schema(),
            "output": {
                "path": {"type": "path", "default": None},
                "format": {"type": "choice", "choices": list(FORMATS),
                           "default": "from the path's extension"},
                "headers": {"type": "choice", "choices": list(HEADERS),
                            "default": "keys"},
                "report": {"type": "path", "default": "<path stem>.report.json"},
            },
        },
        "families": families,
        "columns": columns,
        "exit_codes": {str(EXIT_OK): "success (also with zero passers)",
                       str(EXIT_ERROR): "unexpected error, or the scan crashed",
                       str(EXIT_INVALID): "the spec is invalid",
                       str(EXIT_REFUSED): "writes refused (pass --allow-writes)",
                       str(EXIT_STORE): "the store cannot serve the run",
                       str(EXIT_STOPPED): "stopped from the progress window (a "
                                          "background job); no results written"},
    }
