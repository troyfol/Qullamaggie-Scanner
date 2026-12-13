"""Backtest harness (v9.0.0, Phase 9) — Qt-free.

Were a screen's signals followed by better returns and more breakouts than
its own base rate? For every as-of date D and every variant (a run spec) the
harness runs the NORMAL scan with End = D — the same `runspec.resolve` and
`periods.run_periods` the CLI and the GUI use, so the scan path's
point-in-time rules are the ones under test — and keeps the passers with
their factor values and Score. A separate step then reads the bars AFTER D
and measures what happened: forward and excess returns, run-up and drawdown,
and two breakout definitions.

One rule keeps the two apart: the scan step never sees a bar, report or
estimate dated after D (the scan path clamps to End; the truncation canary
proves it), and only `compute_outcomes` reads past D.

Read-only apart from its output folder, which may not sit inside the data
directory: signals.csv, summary.xlsx, summary.md, run.json, and cache/ — one
file per (variant, date), keyed by the variant's resolved spec, the store's
fingerprint and the code, so a stopped run resumes where it stopped and a
changed store or engine never reuses a stale scan.

    from trade_scanner_fh.backtest import run_backtest
    result = run_backtest("study.json")          # or a dict
"""
from __future__ import annotations

import copy
import dataclasses
import hashlib
import json
import logging
import math
import time
from dataclasses import dataclass, field
from datetime import date, datetime
from pathlib import Path
from typing import Callable, Optional

import numpy as np
import pandas as pd

from . import __version__, config, panel_state, periods, runspec, scoring
from . import backtest_stats as BS

log = logging.getLogger("scanner.backtest")

BACKTEST_VERSION = 1
# Part of every cache key: bump it when the signal or outcome logic changes.
ENGINE = "9.0.0-p9.1"

HARD_GATES = "hard_gates"
SCORE_MODES = ("spec", "random")
END_AUTO, END_LATEST = "auto", "latest"
CADENCE_WEEKLY = "weekly"
DEFAULT_HARD_GATES = ("min_price", "avg_vol", "dollar_vol")

DEFAULTS = {
    "dates": {"end": END_AUTO, "cadence": CADENCE_WEEKLY},
    "horizons": [20, 60],
    "benchmark": "SPY",
    "breakouts": {"new_high": {"base": 60, "within": 20},
                  "pct_move": {"min_pct": 20.0, "within": 20}},
    "cooldown": 20,
    "hard_gates": list(DEFAULT_HARD_GATES),
    "allow_non_pit": False,
    "bootstrap": {"reps": 1000},
    "seed": 1,
    # v9.0.0 Phase 11: the Scorecard's statistics (backtest_stats.DEFAULTS).
    "statistics": dict(BS.DEFAULTS),
}

TOP_KEYS = ("backtest_version", "description", "variants", "dates", "horizons",
            "benchmark", "breakouts", "cooldown", "hard_gates", "allow_non_pit",
            "bootstrap", "seed", "output", "statistics")
VARIANT_KEYS = ("name", "description", "spec", "spec_file", "baseline", "score", "sweep")
DATES_KEYS = ("start", "end", "cadence")
BREAKOUT_KEYS = {"new_high": ("base", "within"), "pct_move": ("min_pct", "within")}
BOOT_KEYS = ("reps",)

QUINTILES = ("Q1", "Q2", "Q3", "Q4", "Q5")
SPREAD = "Q1-Q5"

# Outcome N/A reasons (never a partial value).
NA_NO_BAR = "no bar on the as-of date"
NA_BAD_CLOSE = "no valid close on the as-of date"
NA_PAST_STORE = "beyond the store's last session"
NA_TICKER_ENDS = "the ticker's bars end before the horizon"
NA_NO_WINDOW_BARS = "no bars inside the window"
NA_SEAM = "split seam inside the window"
NA_SHORT_BASE = "fewer bars than the base before the date"

# Families that are point-in-time at the latest End but HINDSIGHT at a past
# one: "days until the next report" takes the report that actually came next
# (scanner._resolve_report_dates_as_of, "next report — narrow"), a date that
# was not necessarily announced at the as-of date. The truncation canary
# shows it: cut the store at D and the column has nothing to read. A backtest
# treats them like the snapshot families (refused unless allow_non_pit).
# v9.3.0: read from the registry's `hindsight` flag (one source of truth:
# `describe`, the scan report and the row tooltips read it too).
from .filters import registry as _reg_flags                 # noqa: E402
HINDSIGHT_FAMILIES = tuple(_reg_flags.hindsight_keys())
# Their column. The shared earnings-date step also writes it when only Days
# Since ER is live, so a backtest leaves it out of the signals unless the
# variant switched one of these families on (allowed only with allow_non_pit).
HINDSIGHT_COLUMNS = ("days_until_er",)


def non_pit_families(resolved) -> list:
    """The live families whose values at a past End are not as of that End:
    the snapshot families (the registry's flag) and HINDSIGHT_FAMILIES
    (since v9.3.0 also flagged in the registry; the union is kept as a guard)."""
    live = {k for k, row in resolved.rows.items() if row.mode != "off"}
    return sorted(set(runspec._non_pit_live(resolved)) | (live & set(HINDSIGHT_FAMILIES)))

LIMITS = (
    "The universe is today's: tickers delisted or pruned since a date are not "
    "in it (survivorship), and the ETF / ADR flags are today's.",
    "Estimate-revision history starts in July 2023 (finviz), so a revision "
    "filter before about September 2023 has no 60-day window.",
    "OHLCV depth is five years; families with long lookbacks have no value on "
    "the earliest dates.",
    "Split-seam quarantine applies as in any scan; an outcome whose window "
    "contains a split on a quarantined ticker is N/A.",
    "Estimates are the final consensus for reported quarters (surprise and "
    "beat families), not the consensus as it stood on each date.",
    # v9.0.0 (Phase 9 follow-up, owner 2026-12-02: keep the guard, state it).
    "EPS estimate revisions and the forward P/E are N/A around a split, "
    "including a split up to a year after the date (finviz restates per-share "
    "history only partly), so stocks that later split, often after big gains, "
    "lose those values on earlier dates.",
    "Prices are back-adjusted for splits and dividends as of each ticker's last "
    "refresh: returns include dividends, and price-level gates (the $ floor, "
    "dollar volume) see today's adjustment basis, not the price that traded.",
    "Signals are taken at the as-of date's close; no costs, slippage or "
    "position sizing.",
    # 9.3.0 (BUG-9.2.0-04).
    "A report dated the as-of date counts only when filed before the open; one "
    "filed after the close (or at an unknown time) counts from the next "
    "session. Runs made before 9.3.0 counted it, which flattered daily "
    "earnings-event screens.",
)


class ConfigError(ValueError):
    """The backtest config is invalid; `errors` lists every problem."""

    def __init__(self, errors):
        self.errors = list(errors)
        super().__init__("; ".join(self.errors))


class Stopped(RuntimeError):
    """`should_stop()` answered True: the scans finished so far are cached."""


# ─────────────────────────────────────────────────────────────────────────
# Config: validation and defaults
# ─────────────────────────────────────────────────────────────────────────

class _V:
    def __init__(self):
        self.errors: list = []

    def err(self, path: str, msg: str) -> None:
        self.errors.append(f"{path}: {msg}" if path else msg)

    def obj(self, path: str, value, keys) -> bool:
        if not isinstance(value, dict):
            self.err(path, f"must be an object {{...}}, got {runspec._type_name(value)}")
            return False
        for k in value:
            if k not in keys:
                self.err(f"{path}.{k}" if path else str(k),
                         f"unknown key{runspec._suggest(k, keys)} — valid: "
                         f"{', '.join(keys)}")
        return True

    def int_(self, path: str, value, lo: int, hi: int) -> bool:
        if isinstance(value, bool) or not isinstance(value, int):
            self.err(path, f"must be a whole number {lo}..{hi}, got "
                           f"{runspec._type_name(value)}")
            return False
        if not lo <= value <= hi:
            self.err(path, f"{value} is outside {lo}..{hi}")
            return False
        return True

    def num(self, path: str, value, lo: float, hi: float) -> bool:
        if not runspec._is_number(value):
            self.err(path, f"must be a number {lo}..{hi}, got {runspec._type_name(value)}")
            return False
        if not lo <= float(value) <= hi:
            self.err(path, f"{value} is outside {lo}..{hi}")
            return False
        return True

    def date_(self, path: str, value) -> Optional[date]:
        try:
            return date.fromisoformat(str(value))
        except (TypeError, ValueError):
            self.err(path, f"must be a date YYYY-MM-DD, got {json.dumps(value)}")
            return None


def _family_keys() -> list:
    return list(panel_state.default_entries())


def read_config_file(path) -> dict:
    path = Path(path)
    try:
        text = path.read_text(encoding="utf-8-sig")
    except OSError as exc:
        raise ConfigError([f"cannot read the backtest config {path}: {exc}"]) from exc
    try:
        return json.loads(text)
    except ValueError as exc:
        raise ConfigError([f"{path.name} is not valid JSON: {exc}"]) from exc


def _variant_spec(var: dict, base_dir: Optional[Path], v: _V, path: str):
    """The variant's run spec (inline, or read from `spec_file`)."""
    if "spec" in var and "spec_file" in var:
        v.err(path, 'give "spec" or "spec_file", not both')
        return None
    if "spec" in var:
        return var["spec"]
    if "spec_file" not in var:
        v.err(path, 'missing — give the variant a run spec ("spec": {...}) or '
                    '"spec_file": "variant.json"')
        return None
    f = var["spec_file"]
    if not isinstance(f, str) or not f.strip():
        v.err(f"{path}.spec_file", "must be a file name")
        return None
    p = Path(f)
    if not p.is_absolute() and base_dir is not None:
        p = Path(base_dir) / p
    try:
        return runspec.read_spec_file(p)
    except runspec.SpecError as exc:
        for e in exc.errors:
            v.err(f"{path}.spec_file", e)
        return None


def validate_config(cfg, *, base_dir=None) -> list:
    """Every problem with `cfg`, each naming its key; [] when valid. Variant
    specs are checked with the run spec's own validator."""
    v = _V()
    if not isinstance(cfg, dict):
        return ["the backtest config must be a JSON object {...}"]
    v.obj("", cfg, TOP_KEYS)
    ver = cfg.get("backtest_version")
    if "backtest_version" not in cfg:
        v.err("backtest_version", f"missing — set it to {BACKTEST_VERSION}")
    elif isinstance(ver, bool) or ver != BACKTEST_VERSION:
        v.err("backtest_version", f"{json.dumps(ver)} is not supported — this build "
                                  f"reads backtest_version {BACKTEST_VERSION}")
    if "description" in cfg and not isinstance(cfg["description"], str):
        v.err("description", "must be text")

    names: list = []
    variants = cfg.get("variants")
    if not isinstance(variants, list) or not variants:
        v.err("variants", "must be a non-empty list of variants "
                          '[{"name": ..., "spec": {...}}, ...]')
        variants = []
    for i, var in enumerate(variants):
        path = f"variants[{i}]"
        if not v.obj(path, var, VARIANT_KEYS):
            names.append(None)
            continue
        name = var.get("name")
        if not isinstance(name, str) or not name.strip():
            v.err(f"{path}.name", "must be a non-empty name")
            name = None
        elif len(name) > 40:
            v.err(f"{path}.name", "is longer than 40 characters")
        elif name in names:
            v.err(f"{path}.name", f"{json.dumps(name)} is used twice")
        names.append(name)
        if "description" in var and not isinstance(var["description"], str):
            v.err(f"{path}.description", "must be text")
        spec = _variant_spec(var, base_dir, v, path)
        if spec is not None:
            for e in runspec.validate(spec):
                v.err(f"{path}.spec", e)
        if "score" in var and var["score"] not in SCORE_MODES:
            v.err(f"{path}.score", f"{json.dumps(var['score'])} — use "
                                   f"{' or '.join(json.dumps(m) for m in SCORE_MODES)}")
        if "sweep" in var and spec is not None:
            _validate_sweep(v, f"{path}.sweep", var["sweep"], spec, name)
    for i, var in enumerate(variants):
        if not isinstance(var, dict) or "baseline" not in var:
            continue
        b = var["baseline"]
        swept = {x.get("name") for x in variants if isinstance(x, dict) and "sweep" in x}
        if b in swept:
            v.err(f"variants[{i}].baseline", f"{json.dumps(b)} is swept into several "
                                             f"variants — name a variant without a sweep")
            continue
        others = [n for n in names if n and n != var.get("name")]
        if b != HARD_GATES and b not in others:
            v.err(f"variants[{i}].baseline",
                  f"{json.dumps(b)}{runspec._suggest(b, others + [HARD_GATES])} — use "
                  f"\"{HARD_GATES}\" or another variant's name"
                  + (f" ({', '.join(json.dumps(n) for n in others)})" if others else ""))

    d = cfg.get("dates")
    if d is None:
        v.err("dates", 'missing — e.g. {"start": "2024-01-01"}')
    elif v.obj("dates", d, DATES_KEYS):
        start = v.date_("dates.start", d["start"]) if "start" in d else None
        if "start" not in d:
            v.err("dates.start", "missing — the first as-of date (YYYY-MM-DD)")
        end = d.get("end", END_AUTO)
        if end not in (END_AUTO, END_LATEST):
            e = v.date_("dates.end", end)
            if e is not None and start is not None and e < start:
                v.err("dates.end", f"{e} is before dates.start {start}")
        c = d.get("cadence", CADENCE_WEEKLY)
        if c != CADENCE_WEEKLY:
            if v.obj("dates.cadence", c, ("sessions",)):
                if "sessions" not in c:
                    v.err("dates.cadence", '"weekly" or {"sessions": N}')
                else:
                    v.int_("dates.cadence.sessions", c["sessions"], 1, 260)
    if "horizons" in cfg:
        h = cfg["horizons"]
        if not isinstance(h, list) or not h:
            v.err("horizons", "must be a non-empty list of session counts, e.g. [20, 60]")
        else:
            for j, x in enumerate(h):
                v.int_(f"horizons[{j}]", x, 1, 252)
            if len(set(map(str, h))) != len(h):
                v.err("horizons", "lists a horizon twice")
    if "benchmark" in cfg and (not isinstance(cfg["benchmark"], str)
                               or not cfg["benchmark"].strip()):
        v.err("benchmark", "must be a ticker, e.g. \"SPY\"")
    if "breakouts" in cfg and v.obj("breakouts", cfg["breakouts"], tuple(BREAKOUT_KEYS)):
        for kind, keys in BREAKOUT_KEYS.items():
            b = cfg["breakouts"].get(kind)
            if b is None or not v.obj(f"breakouts.{kind}", b, keys):
                continue
            if "base" in b:
                v.int_(f"breakouts.{kind}.base", b["base"], 2, 504)
            if "within" in b:
                v.int_(f"breakouts.{kind}.within", b["within"], 1, 252)
            if "min_pct" in b:
                v.num(f"breakouts.{kind}.min_pct", b["min_pct"], 0.01, 10000.0)
    if "cooldown" in cfg:
        v.int_("cooldown", cfg["cooldown"], 0, 504)
    if "hard_gates" in cfg:
        g = cfg["hard_gates"]
        fams = _family_keys()
        if not isinstance(g, list):
            v.err("hard_gates", "must be a list of family keys, e.g. "
                                f"{json.dumps(list(DEFAULT_HARD_GATES))}")
        else:
            for j, k in enumerate(g):
                if k not in fams:
                    v.err(f"hard_gates[{j}]", f"{json.dumps(k)} is not a family"
                                              f"{runspec._suggest(k, fams)}")
    if "allow_non_pit" in cfg and not isinstance(cfg["allow_non_pit"], bool):
        v.err("allow_non_pit", "must be true or false")
    if "bootstrap" in cfg and v.obj("bootstrap", cfg["bootstrap"], BOOT_KEYS):
        if "reps" in cfg["bootstrap"]:
            v.int_("bootstrap.reps", cfg["bootstrap"]["reps"], 0, 100000)
    if "seed" in cfg:
        v.int_("seed", cfg["seed"], 0, 2 ** 31 - 1)
    if "output" in cfg and (not isinstance(cfg["output"], str) or not cfg["output"].strip()):
        v.err("output", "must be a folder name")
    total = sum(_sweep_size(var.get("sweep")) if isinstance(var, dict) else 1
                for var in variants)
    if total > BS.MAX_SWEEP_VARIANTS:
        v.err("variants", f"the sweeps expand to {total} variants — at most "
                          f"{BS.MAX_SWEEP_VARIANTS} (each one is a full set of scans)")
    if "statistics" in cfg:
        hz = cfg.get("horizons")
        hz = ([h for h in hz if isinstance(h, int) and not isinstance(h, bool)]
              if isinstance(hz, list) else None) or DEFAULTS["horizons"]
        _validate_statistics(v, cfg["statistics"], sorted(hz))
    return v.errors


def _sweep_size(sweep) -> int:
    if not isinstance(sweep, dict) or not sweep:
        return 1
    n = 1
    for vals in sweep.values():
        n *= len(vals) if isinstance(vals, list) and vals else 1
    return n


_SWEEP_SECTIONS = ("window", "universe", "earnings", "indicators", "score", "refresh")


def _validate_sweep(v: _V, path: str, sweep, spec, name) -> None:
    """A sweep is {"section.key[.setting]": [value, ...]}: one variant per
    combination, each checked by the run spec's validator."""
    if not isinstance(sweep, dict) or not sweep:
        v.err(path, 'must be an object {"indicators.hv_pct.max_pct": [15, 25, 35], ...}')
        return
    ok = True
    for key, vals in sweep.items():
        parts = str(key).split(".")
        if len(parts) < 2 or parts[0] not in _SWEEP_SECTIONS or not all(parts):
            v.err(f"{path}.{key}", f"is not a setting path — use section.key[.setting] with "
                                   f"a section of {', '.join(_SWEEP_SECTIONS)}, e.g. "
                                   f"\"indicators.hv_pct.max_pct\"")
            ok = False
        if not isinstance(vals, list) or not vals or len(vals) > 20:
            v.err(f"{path}.{key}", "must be a list of 1..20 values")
            ok = False
        elif len({json.dumps(x, sort_keys=True) for x in vals}) != len(vals):
            v.err(f"{path}.{key}", "lists a value twice")
            ok = False
    if not ok or not isinstance(spec, dict):
        return
    for suffix, values in _sweep_combos(sweep):
        try:
            one = _swept_spec(spec, values)
        except ValueError as exc:
            v.err(path, str(exc))
            return
        for e in runspec.validate(one):
            v.err(f"{path} {name}{suffix}", e)


def _fmt_sweep_value(x) -> str:
    if isinstance(x, float) and x.is_integer():
        x = int(x)
    return json.dumps(x) if not isinstance(x, (int, float)) else str(x)


def _sweep_combos(sweep: dict) -> list:
    """[(name suffix, {path: value})] for every combination, in order."""
    import itertools
    keys = list(sweep)
    out = []
    for combo in itertools.product(*(sweep[k] for k in keys)):
        suffix = "[" + ",".join(_fmt_sweep_value(x) for x in combo) + "]"
        out.append((suffix, dict(zip(keys, combo))))
    return out


def _swept_spec(spec: dict, values: dict) -> dict:
    out = copy.deepcopy(spec)
    for key, val in values.items():
        parts = key.split(".")
        d = out
        for p in parts[:-1]:
            if p not in d or d[p] is None:
                d[p] = {}
            if not isinstance(d[p], dict):
                raise ValueError(f"{key}: {p} is not an object in the spec")
            d = d[p]
        d[parts[-1]] = copy.deepcopy(val)
    return out


def expand_sweeps(cfg: dict, *, base_dir=None) -> dict:
    """The config with every swept variant replaced by one variant per
    combination (inline spec, name "A[15,0.75]", `swept_from` = "A")."""
    if not any(isinstance(var, dict) and "sweep" in var for var in cfg.get("variants", [])):
        return cfg
    out = copy.deepcopy(cfg)
    variants = []
    for var in cfg["variants"]:
        if "sweep" not in var:
            variants.append(copy.deepcopy(var))
            continue
        spec = var["spec"] if "spec" in var else runspec.read_spec_file(
            (Path(base_dir) / var["spec_file"]) if base_dir is not None
            and not Path(var["spec_file"]).is_absolute() else Path(var["spec_file"]))
        for suffix, values in _sweep_combos(var["sweep"]):
            one = {k: copy.deepcopy(x) for k, x in var.items()
                   if k not in ("sweep", "spec", "spec_file")}
            one["name"] = f"{var['name']}{suffix}"
            one["spec"] = _swept_spec(spec, values)
            one["swept_from"] = var["name"]
            one["description"] = ((var.get("description", "") + " · ").lstrip(" ·")
                                  + ", ".join(f"{k}={_fmt_sweep_value(x)}"
                                              for k, x in values.items()))
            variants.append(one)
    names = [x["name"] for x in variants]
    dup = sorted({n for n in names if names.count(n) > 1})
    if dup:
        raise ConfigError([f"variants: the sweep makes a name that is already used: "
                           f"{', '.join(dup)}"])
    out["variants"] = variants
    return out


def _validate_statistics(v: _V, st, horizons) -> None:
    if not v.obj("statistics", st, BS.KEYS):
        return
    edge = st.get("edge_ratio", False)
    if "primary" in st and st["primary"] is not None:
        valid = BS.metric_keys(horizons, edge=True)
        prim = st["primary"]
        if not isinstance(prim, list) or not prim:
            v.err("statistics.primary", f"must be a non-empty list of metrics, e.g. "
                                        f"{json.dumps(BS.default_primary(horizons))}")
        else:
            for j, m in enumerate(prim):
                if m not in valid:
                    v.err(f"statistics.primary[{j}]",
                          f"{json.dumps(m)}{runspec._suggest(str(m), valid)} is not a "
                          f"metric — valid: {', '.join(valid)}")
                elif str(m).startswith("edge_") and edge is not True:
                    v.err(f"statistics.primary[{j}]", f"{m} needs statistics.edge_ratio: true")
            if len({json.dumps(m) for m in prim}) != len(prim):
                v.err("statistics.primary", "lists a metric twice")
    if "alpha" in st:
        v.num("statistics.alpha", st["alpha"], 0.001, 0.2)
    if "trim" in st:
        v.num("statistics.trim", st["trim"], 0.0, 0.25)
    if "test_on" in st and st["test_on"] not in BS.TEST_ON:
        v.err("statistics.test_on", f"{json.dumps(st['test_on'])} — use "
                                    f"{' or '.join(json.dumps(x) for x in BS.TEST_ON)}")
    if "block" in st and st["block"] != "auto":
        v.int_("statistics.block", st["block"], 1, 104)
    for k in ("mde", "edge_ratio", "stability", "rank_ic"):
        if k in st and not isinstance(st[k], bool):
            v.err(f"statistics.{k}", "must be true or false")
    if "ledger" in st and not isinstance(st["ledger"], bool) and (
            not isinstance(st["ledger"], str) or not st["ledger"].strip()):
        v.err("statistics.ledger", "must be true, false or a file name")
    if "placebo_seeds" in st:
        v.int_("statistics.placebo_seeds", st["placebo_seeds"], 0, 10000)
    h = st.get("holdout")
    if h is not None and v.obj("statistics.holdout", h, BS.HOLDOUT_KEYS):
        if len(h) != 1:
            v.err("statistics.holdout", 'give one of {"fraction": 0.3} or '
                                        '{"from": "YYYY-MM-DD"}')
        elif "fraction" in h:
            v.num("statistics.holdout.fraction", h["fraction"], 0.05, 0.5)
        else:
            v.date_("statistics.holdout.from", h["from"])


def settings_of(cfg: dict) -> dict:
    """`cfg` over DEFAULTS (one level deep for the nested sections)."""
    out = copy.deepcopy(DEFAULTS)
    for k, val in cfg.items():
        if k in ("dates", "bootstrap", "statistics") and isinstance(val, dict):
            out[k] = {**out.get(k, {}), **val}
        elif k == "breakouts" and isinstance(val, dict):
            for kind, sub in val.items():
                out["breakouts"][kind] = {**out["breakouts"][kind], **sub}
        else:
            out[k] = copy.deepcopy(val)
    out["horizons"] = sorted(int(h) for h in out["horizons"])
    return out


# ─────────────────────────────────────────────────────────────────────────
# Variants
# ─────────────────────────────────────────────────────────────────────────

@dataclass
class Variant:
    name: str
    description: str
    spec: dict                   # canonical: no base, no window start / end
    score_mode: str              # "spec" | "random"
    baseline: str                # HARD_GATES or another variant's name
    scored: bool
    timeframe: str
    include_etf: bool
    include_adr: bool
    non_pit: list = field(default_factory=list)
    derived: bool = False        # a hard-gate baseline built by the harness
    key: str = ""                # scan-cache key (set once the store is known)
    swept_from: str = ""         # the swept variant this one came from


def _window_label(st) -> str:
    """A variant's one window: a timeframe ("1M") or, since 9.3.0, a
    lookback that moves with each as-of date ("45D")."""
    if st.timeframe_days:
        return periods.DAY_LABELS[st.timeframe_days[0]]
    return f"{int(st.lookback_days)}D"


def _canonical(settings, rows) -> dict:
    spec = runspec.spec_from_state(settings, rows)
    spec["window"].pop("start", None)
    spec["window"].pop("end", None)
    # 9.3.0: colour rules never change a scan, so they stay out of the cache
    # key (a colour edit must not re-run every cached scan).
    spec.pop("color_rules", None)
    return spec


def _variant_problems(resolved, var: dict, cfg_settings: dict) -> list:
    st, name = resolved.settings, var["name"]
    out = []
    if st.sequenced:
        out.append(f"variant {json.dumps(name)}: a Sequenced Run cannot be "
                   f"backtested — give the spec one window (\"timeframes\": "
                   f"[\"1M\"], say) and \"sequenced\": null")
    elif st.custom_range or len(st.timeframe_days) + bool(st.lookback_days) != 1:
        have = [periods.DAY_LABELS.get(d, str(d)) for d in sorted(st.timeframe_days)]
        out.append(f"variant {json.dumps(name)}: a backtest variant needs exactly "
                   f"one window — window.timeframes with one of "
                   f"{', '.join(periods.TIMEFRAMES)}, or window.lookback_days with no "
                   f"timeframe (9.3.0), and custom_range false (it has timeframes "
                   f"{have}, lookback_days {json.dumps(st.lookback_days)}, custom_range "
                   f"{str(bool(st.custom_range)).lower()})")
    if st.tickers is not None:
        out.append(f"variant {json.dumps(name)}: a Lookup (universe.tickers) cannot "
                   f"be backtested — the harness scans the universe")
    if st.ipo_mode:
        out.append(f"variant {json.dumps(name)}: universe.ipo_max_days counts today's "
                   f"bars, not the bars at each date — set it to null")
    if st.refresh_revisions_passers:
        out.append(f"variant {json.dumps(name)}: refresh.revisions = \"passers\" "
                   f"fetches revisions; a backtest never writes the store — set it "
                   f"to \"none\"")
    if var.get("score", "spec") == "random" and st.score.enabled:
        out.append(f"variant {json.dumps(name)}: score \"random\" replaces the Score "
                   f"— switch the spec's score off")
    non_pit = non_pit_families(resolved)
    if non_pit and not cfg_settings["allow_non_pit"]:
        out.append(f"variant {json.dumps(name)}: uses families whose values at a "
                   f"past date are not as of that date (today's snapshot, or the "
                   f"report that actually came next): {', '.join(non_pit)} — switch "
                   f"them off, or set allow_non_pit: true (every table is then "
                   f"flagged)")
    return out


def _hard_gate_variant(var: Variant, resolved, gates) -> Variant:
    """The variant's base rate: the same window, universe and earnings
    toggles, with every family off except the hard gates (kept at the
    variant's settings), and no Score."""
    rows = panel_state.new_rows()
    for k, row in rows.items():
        src = resolved.rows[k]
        if k in gates:
            row.enabled, row.display_only = src.enabled, src.display_only
            row.values = dict(src.values)
        else:
            row.enabled = row.display_only = False
    st = dataclasses.replace(resolved.settings, score=scoring.ScoreConfig())
    return Variant(name=f"{var.name} · hard gates", description="hard-gate baseline",
                   spec=_canonical(st, rows), score_mode="spec", baseline=HARD_GATES,
                   scored=False, timeframe=var.timeframe, include_etf=var.include_etf,
                   include_adr=var.include_adr, derived=True)


def prepare_variants(cfg: dict, settings: dict, *, latest: date,
                     base_dir=None, presets_folder=None):
    """`(variants, baselines)`: each config variant resolved once and reduced
    to a canonical spec, and {variant name: its baseline Variant}."""
    out, problems, resolved_by = [], [], {}
    for var in cfg["variants"]:
        spec = var["spec"] if "spec" in var else runspec.read_spec_file(
            (Path(base_dir) / var["spec_file"]) if base_dir is not None
            and not Path(var["spec_file"]).is_absolute() else Path(var["spec_file"]))
        try:
            res = runspec.resolve(spec, latest=latest, presets_folder=presets_folder)
        except runspec.SpecError as exc:
            problems += [f"variant {json.dumps(var['name'])}: {e}" for e in exc.errors]
            continue
        bad = _variant_problems(res, var, settings)
        if bad:
            problems += bad
            continue
        st = res.settings
        mode = var.get("score", "spec")
        v = Variant(name=var["name"], description=var.get("description", ""),
                    spec=_canonical(st, res.rows), score_mode=mode,
                    baseline=var.get("baseline", HARD_GATES),
                    scored=bool(st.score.enabled) or mode == "random",
                    timeframe=_window_label(st),
                    include_etf=bool(st.include_etf), include_adr=bool(st.include_adr),
                    non_pit=non_pit_families(res), swept_from=var.get("swept_from", ""))
        out.append(v)
        resolved_by[v.name] = res
    if problems:
        raise ConfigError(problems)
    by_name = {v.name: v for v in out}
    baselines = {}
    for v in out:
        if v.baseline == HARD_GATES:
            baselines[v.name] = _hard_gate_variant(v, resolved_by[v.name],
                                                   set(settings["hard_gates"]))
        else:
            baselines[v.name] = by_name[v.baseline]
    return out, baselines


# ─────────────────────────────────────────────────────────────────────────
# Identity: store, code, cache keys
# ─────────────────────────────────────────────────────────────────────────

def store_key(data_dir=None) -> str:
    """Fingerprint of everything a scan can read: the top-level files, the
    OHLCV and the revisions folders (name, size, mtime)."""
    root = Path(data_dir or config.DATA_DIR)
    h = hashlib.sha256()
    for p in sorted(root.iterdir()):
        if p.is_file():
            st = p.stat()
            h.update(f"{p.name}:{st.st_size}:{st.st_mtime_ns}\n".encode())
    for sub in ("ohlcv", "estimate_revisions"):
        d = root / sub
        if d.is_dir():
            for p in sorted(d.glob("*.parquet")):
                st = p.stat()
                h.update(f"{sub}/{p.name}:{st.st_size}:{st.st_mtime_ns}\n".encode())
    return h.hexdigest()[:16]


# The cache holds scans only: the harness, its statistics and the CLI are not
# scan code (a change to them must never invalidate a cached scan).
_NOT_SCAN_CODE = {"backtest.py", "backtest_stats.py", "cli.py"}


def code_key() -> str:
    """The scan code's fingerprint (the package's sources, without the GUI,
    the tests and this harness — whose cache format `ENGINE` versions); the
    version in a frozen build, which has no sources."""
    pkg = Path(__file__).resolve().parent
    h = hashlib.sha256(__version__.encode())
    try:
        files = sorted(p for p in pkg.rglob("*.py")
                       if not {"tests", "gui"} & set(p.relative_to(pkg).parts)
                       and p.relative_to(pkg).as_posix() not in _NOT_SCAN_CODE)
    except OSError:
        files = []
    for p in files:
        try:
            h.update(p.relative_to(pkg).as_posix().encode() + p.read_bytes())
        except OSError:
            pass
    return h.hexdigest()[:16]


def variant_key(spec: dict, *, store: str, code: str) -> str:
    blob = json.dumps({"engine": ENGINE, "code": code, "store": store, "spec": spec},
                      sort_keys=True, default=str)
    return hashlib.sha256(blob.encode()).hexdigest()[:20]


# ─────────────────────────────────────────────────────────────────────────
# Dates
# ─────────────────────────────────────────────────────────────────────────

def _days(index) -> np.ndarray:
    return pd.DatetimeIndex(index).values.astype("datetime64[D]")


def as_of_dates(sessions: pd.DatetimeIndex, *, start: date, end, cadence,
                max_horizon: int) -> list:
    """The as-of dates: sessions in [start, end]. "weekly" = each week's
    last session (Friday's close, Thursday's when Friday is a holiday),
    taken from the full calendar so a week cut short by `end` is left out;
    {"sessions": N} = every Nth session from the first. `end` "auto" = the
    last session that still has `max_horizon` sessions after it; "latest" =
    the store's last session (later dates then count as N/A)."""
    sess = pd.DatetimeIndex(sessions)
    if not len(sess):
        return []
    if end == END_AUTO:
        pos = len(sess) - 1 - int(max_horizon)
        if pos < 0:
            return []
        end_ts = sess[pos]
    elif end == END_LATEST:
        end_ts = sess[-1]
    else:
        end_ts = pd.Timestamp(end)
    start_ts = pd.Timestamp(start)
    if cadence == CADENCE_WEEKLY:
        iso = sess.isocalendar()
        week = iso["year"].astype(int) * 100 + iso["week"].astype(int)
        last = pd.Series(sess, index=sess).groupby(week.to_numpy()).max()
        picks = pd.DatetimeIndex(sorted(last.tolist()))
    else:
        window = sess[sess >= start_ts]
        picks = window[::int(cadence["sessions"])]
    picks = picks[(picks >= start_ts) & (picks <= end_ts)]
    return [ts.date() for ts in picks]


# ─────────────────────────────────────────────────────────────────────────
# The scan step (never reads past D)
# ─────────────────────────────────────────────────────────────────────────

def _spec_at(variant: Variant, d: date) -> dict:
    spec = copy.deepcopy(variant.spec)
    spec["window"]["end"] = d.isoformat()
    return spec


def scan_at(variant: Variant, d: date, *, latest: date, symbols, context=None,
            should_stop=None):
    """`(frame, funnel)` — the variant's passers as of `d`, through the CLI's
    own resolve + run_periods. None when stopped part-way."""
    resolved = runspec.resolve(_spec_at(variant, d), latest=latest)
    params_list = list(resolved.params_list)
    res = periods.run_periods(symbols, params_list, context=context,
                              should_stop=should_stop)
    crash = [e for e in res.errors if isinstance(e, dict) and e.get("symbol") == "<scan>"]
    if crash:
        raise RuntimeError(f"the scan crashed for {variant.name} at {d}: "
                           f"{crash[0].get('error')}")
    if should_stop is not None and should_stop():
        return None
    lbl = res.period_order[0] if res.period_order else None
    df = res.period_results.get(lbl) if lbl is not None else None
    funnel = (res.period_reports.get(lbl) or {}).get("funnel", []) if lbl else []
    return (df if df is not None else pd.DataFrame()), funnel


def _cache_paths(out_dir: Path, key: str, d: date):
    folder = out_dir / "cache" / key
    return folder / f"{d.isoformat()}.parquet", folder / f"{d.isoformat()}.json"


def _cache_frame(df: pd.DataFrame, *, keep_hindsight: bool = False) -> pd.DataFrame:
    """A scan frame as the cache keeps it: the output columns (no helpers),
    parquet-safe, without HINDSIGHT_COLUMNS unless `keep_hindsight`."""
    if df is None or df.empty:
        return pd.DataFrame({"symbol": pd.Series([], dtype=object)})
    cols = [c for c in runspec.output_columns(df)
            if keep_hindsight or c not in HINDSIGHT_COLUMNS]
    return runspec._parquet_safe(df[cols])


def _read_cached(out_dir: Path, key: str, d: date):
    pq, meta = _cache_paths(out_dir, key, d)
    if not (pq.is_file() and meta.is_file()):
        return None
    try:
        m = json.loads(meta.read_text(encoding="utf-8"))
        if m.get("key") != key or m.get("engine") != ENGINE:
            return None
        return pd.read_parquet(pq), m
    except Exception as exc:                       # a torn / foreign file: rescan
        log.warning("backtest cache %s unreadable (%s) — rescanning", pq, exc)
        return None


def _write_cached(out_dir: Path, key: str, d: date, df, meta: dict, *,
                  keep_hindsight: bool = False) -> None:
    pq, mp = _cache_paths(out_dir, key, d)
    frame = _cache_frame(df, keep_hindsight=keep_hindsight)
    runspec._atomic_write(pq, lambda tmp: frame.to_parquet(tmp, index=False))
    runspec._atomic_text(mp, json.dumps(meta, indent=1, default=str))   # last: marks done


# ─────────────────────────────────────────────────────────────────────────
# The outcome step (the only code that reads past D)
# ─────────────────────────────────────────────────────────────────────────

@dataclass
class OutcomeRules:
    horizons: list
    base: int = 60
    high_within: int = 20
    min_pct: float = 20.0
    pct_within: int = 20
    atr: int = 0                 # > 0: the ATR over that many sessions at entry (edge ratio)

    @classmethod
    def from_settings(cls, s: dict) -> "OutcomeRules":
        b = s["breakouts"]
        edge = bool((s.get("statistics") or {}).get("edge_ratio"))
        return cls(horizons=list(s["horizons"]), base=int(b["new_high"]["base"]),
                   high_within=int(b["new_high"]["within"]),
                   min_pct=float(b["pct_move"]["min_pct"]),
                   pct_within=int(b["pct_move"]["within"]),
                   atr=BS.ATR_SESSIONS if edge else 0)


def outcome_columns(rules: OutcomeRules) -> list:
    cols = ["entry_close"] + (["atr_pct"] if rules.atr else [])
    for h in rules.horizons:
        cols += [f"ret_{h}", f"bench_{h}", f"excess_{h}", f"runup_{h}",
                 f"drawdown_{h}", f"na_{h}"]
    cols += ["bo_base_high", "bo_high", "bo_high_day", "na_bo_high",
             "bo_pct", "bo_pct_day", "na_bo_pct"]
    return cols


def _seam_days(sym: str, seams: dict):
    """None: not quarantined. Else the split days to keep out of windows
    (np.datetime64[D]); an undated entry -> "all"."""
    if sym.upper() not in seams:
        return None
    when = seams[sym.upper()]
    if when is None:
        return "all"
    from .data_engine import split_event_dates
    days = [pd.Timestamp(x) for x in split_event_dates(sym)]
    days.append(pd.Timestamp(when))
    return np.array(sorted({t.normalize() for t in days}), dtype="datetime64[ns]"
                    ).astype("datetime64[D]")


def _seam_in(seam, lo, hi) -> bool:
    """A split day in (lo, hi] — `lo` exclusive (the as-of bar is pre-split)."""
    if seam is None:
        return False
    if isinstance(seam, str):
        return True
    return bool(((seam > lo) & (seam <= hi)).any())


def _one_ticker(sym, dates, *, df, sess, bench_idx, bench_close, rules, seam):
    """Outcome rows for one ticker at each of its as-of `dates`."""
    rows = []
    na_all = {c: (np.nan if not c.startswith("na_") else "") for c in outcome_columns(rules)}
    if df is None or df.empty:
        for d in dates:
            r = dict(na_all)
            for c in r:
                if c.startswith("na_"):
                    r[c] = NA_NO_BAR
            rows.append(r)
        return rows
    idx = _days(df.index)
    close = df["Close"].to_numpy(dtype=np.float64)
    high = df["High"].to_numpy(dtype=np.float64)
    low = df["Low"].to_numpy(dtype=np.float64)
    last_bar = idx[-1]
    n_sess = len(sess)
    for d in dates:
        r = dict(na_all)
        D = np.datetime64(d, "D")
        i_ref = int(np.searchsorted(sess, D))
        p = int(np.searchsorted(idx, D, side="right")) - 1
        why = None
        if p < 0 or idx[p] != D:
            why = NA_NO_BAR
        elif not (np.isfinite(close[p]) and close[p] > 0):
            why = NA_BAD_CLOSE
        if why:
            for c in r:
                if c.startswith("na_"):
                    r[c] = why
            rows.append(r)
            continue
        entry = close[p]
        r["entry_close"] = entry
        if rules.atr and p >= rules.atr:
            # the ATR as of D (bars up to D only): mean true range of the last
            # `atr` sessions, as a fraction of D's close
            seg_hi, seg_lo = high[p - rules.atr + 1:p + 1], low[p - rules.atr + 1:p + 1]
            prev = close[p - rules.atr:p]
            tr = np.maximum(seg_hi, prev) - np.minimum(seg_lo, prev)
            r["atr_pct"] = float(np.nanmean(tr) / entry) if np.isfinite(tr).any() else np.nan

        def window(n):
            """(T, q, reason): T = the session n after D; q = the ticker's
            last bar on or before T."""
            j = i_ref + n
            if j >= n_sess:
                return None, None, NA_PAST_STORE
            T = sess[j]
            if last_bar < T:
                return T, None, NA_TICKER_ENDS
            q = int(np.searchsorted(idx, T, side="right")) - 1
            if q <= p:
                return T, None, NA_NO_WINDOW_BARS
            return T, q, None

        for h in rules.horizons:
            T, q, why = window(h)
            if why is None and _seam_in(seam, D, T):
                why = NA_SEAM
            if why:
                r[f"na_{h}"] = why
                continue
            ret = close[q] / entry - 1.0
            bp0 = int(np.searchsorted(bench_idx, D, side="right")) - 1
            bp1 = int(np.searchsorted(bench_idx, T, side="right")) - 1
            bench = (bench_close[bp1] / bench_close[bp0] - 1.0
                     if bp0 >= 0 and bench_idx[bp0] == D and bench_idx[bp1] == T
                     else np.nan)
            seg = slice(p + 1, q + 1)
            r[f"ret_{h}"] = ret
            r[f"bench_{h}"] = bench
            r[f"excess_{h}"] = ret - bench
            r[f"runup_{h}"] = np.nanmax(high[seg]) / entry - 1.0
            r[f"drawdown_{h}"] = np.nanmin(low[seg]) / entry - 1.0
            r[f"na_{h}"] = ""

        # Breakout A — a close above the highest High of the `base` sessions
        # ending at D (the base as it stood), within `high_within` sessions.
        T, q, why = window(rules.high_within)
        if why is None and p + 1 < rules.base:
            why = NA_SHORT_BASE
        if why is None and _seam_in(seam, idx[p - rules.base + 1] - np.timedelta64(1, "D"), T):
            why = NA_SEAM
        if why:
            r["na_bo_high"] = why
        else:
            base_high = np.nanmax(high[p - rules.base + 1:p + 1])
            hits = np.flatnonzero(close[p + 1:q + 1] > base_high)
            r["bo_base_high"] = base_high
            r["bo_high"] = 1.0 if hits.size else 0.0
            r["bo_high_day"] = (float(np.searchsorted(sess, idx[p + 1 + hits[0]]) - i_ref)
                                if hits.size else np.nan)
            r["na_bo_high"] = ""

        # Breakout B — a close at least `min_pct` % above D's close within
        # `pct_within` sessions.
        T, q, why = window(rules.pct_within)
        if why is None and _seam_in(seam, D, T):
            why = NA_SEAM
        if why:
            r["na_bo_pct"] = why
        else:
            target = entry * (1.0 + rules.min_pct / 100.0)
            hits = np.flatnonzero(close[p + 1:q + 1] >= target)
            r["bo_pct"] = 1.0 if hits.size else 0.0
            r["bo_pct_day"] = (float(np.searchsorted(sess, idx[p + 1 + hits[0]]) - i_ref)
                               if hits.size else np.nan)
            r["na_bo_pct"] = ""
        rows.append(r)
    return rows


def compute_outcomes(pairs: pd.DataFrame, *, sessions: pd.DatetimeIndex,
                     rules: OutcomeRules, benchmark: str = "SPY",
                     seams: Optional[dict] = None,
                     load: Optional[Callable] = None) -> pd.DataFrame:
    """Outcomes for every (date, symbol) row of `pairs`, in its order.

    Prices are the app's own (`load_ohlcv`: float32 OHLC, back-adjusted).
    Entry is the as-of date's close; a horizon of h sessions ends at the h-th
    session after D on the benchmark's calendar, valued at the ticker's last
    close on or before it. Anything missing — no bar at D, the store or the
    ticker ending before the horizon, a split seam inside the window — makes
    that outcome N/A with its reason, never a partial value."""
    from .data_engine import load_ohlcv, load_split_seam_quarantine
    load = load or load_ohlcv
    seams = load_split_seam_quarantine() if seams is None else seams
    sess = _days(sessions)
    b = load(benchmark)
    if b is None or b.empty:
        raise runspec.StoreError(f"the benchmark {benchmark} has no cached OHLCV")
    bench_idx = _days(b.index)
    bench_close = b["Close"].to_numpy(dtype=np.float64)
    cols = outcome_columns(rules)
    if pairs is None or pairs.empty:
        return pd.DataFrame(columns=["date", "symbol", *cols])
    out = []
    for sym, grp in pairs.groupby("symbol", sort=True):
        dates = list(grp["date"])
        rows = _one_ticker(sym, dates, df=load(sym), sess=sess, bench_idx=bench_idx,
                           bench_close=bench_close, rules=rules,
                           seam=_seam_days(str(sym), seams))
        for d, r in zip(dates, rows):
            out.append({"date": d, "symbol": sym, **r})
    frame = pd.DataFrame(out, columns=["date", "symbol", *cols])
    return pairs[["date", "symbol"]].merge(frame, on=["date", "symbol"], how="left")


# ─────────────────────────────────────────────────────────────────────────
# Signals: random score, quintiles, cooldown
# ─────────────────────────────────────────────────────────────────────────

def random_score(seed: int, d: date, symbol: str) -> float:
    """A deterministic uniform 0..100 per (seed, date, symbol)."""
    h = hashlib.sha256(f"{seed}|{d.isoformat()}|{symbol}".encode()).hexdigest()
    return int(h[:13], 16) / float(16 ** 13) * 100.0


def _quintiles(sig: pd.DataFrame) -> pd.Series:
    """Per date, from the rank (1 = best): Q1 = the top fifth."""
    q = pd.Series([None] * len(sig), index=sig.index, dtype=object)
    if sig.empty or scoring.RANK_COL not in sig.columns:
        return q
    for _d, g in sig.groupby("date"):
        ranks = pd.to_numeric(g[scoring.RANK_COL], errors="coerce")
        ok = ranks.notna()
        n = int(ok.sum())
        if not n:
            continue
        order = ranks[ok].rank(method="first")
        q.loc[order.index] = [QUINTILES[min(4, int((r - 1) * 5 // n))] for r in order]
    return q


def cooldown_keep(sig: pd.DataFrame, sess: pd.DatetimeIndex, cooldown: int) -> pd.Series:
    """True for the signals that count: a ticker signalled again within
    `cooldown` sessions of its last COUNTED signal counts once."""
    keep = pd.Series(True, index=sig.index)
    if sig.empty or cooldown <= 0:
        return keep
    pos = {ts.date(): i for i, ts in enumerate(pd.DatetimeIndex(sess))}
    last: dict = {}
    for i, d, s in sorted(zip(sig.index, sig["date"], sig["symbol"]),
                          key=lambda t: (t[1], str(t[2]))):
        k = pos[d]
        prev = last.get(s)
        if prev is not None and k - prev < cooldown:
            keep.at[i] = False
        else:
            last[s] = k
    return keep


# ─────────────────────────────────────────────────────────────────────────
# Statistics (date-clustered bootstrap)
# ─────────────────────────────────────────────────────────────────────────

def _rng(seed: int, *parts) -> np.random.Generator:
    h = hashlib.sha256("|".join([str(seed), *map(str, parts)]).encode()).hexdigest()
    return np.random.default_rng(int(h[:16], 16))


def mean_stats(values, dates, *, reps: int, rng) -> dict:
    """n, mean, median, se and a 95% interval for the mean, resampling
    whole dates (signals on one date move together)."""
    v = np.asarray(values, dtype=np.float64)
    ok = np.isfinite(v)
    v, dts = v[ok], np.asarray(dates, dtype=object)[ok]
    n = int(v.size)
    out = {"n": n, "mean": np.nan, "median": np.nan, "se": np.nan,
           "lo": np.nan, "hi": np.nan}
    if not n:
        return out
    out["mean"], out["median"] = float(v.mean()), float(np.median(v))
    codes, uniq = pd.factorize(pd.Series(dts))
    k = len(uniq)
    if reps and k > 1:
        sums = np.bincount(codes, weights=v, minlength=k)
        counts = np.bincount(codes, minlength=k).astype(np.float64)
        draws = rng.integers(0, k, size=(reps, k))
        den = counts[draws].sum(axis=1)
        boots = sums[draws].sum(axis=1) / np.where(den > 0, den, np.nan)
        boots = boots[np.isfinite(boots)]
        if boots.size > 1:
            out["se"] = float(boots.std(ddof=1))
            out["lo"], out["hi"] = (float(x) for x in np.percentile(boots, [2.5, 97.5]))
    elif n > 1:
        out["se"] = float(v.std(ddof=1) / math.sqrt(n))
    return out


def diff_stats(a_vals, a_dates, b_vals, b_dates, *, reps: int, rng) -> dict:
    """mean(a) - mean(b), dates resampled jointly."""
    a = np.asarray(a_vals, dtype=np.float64)
    b = np.asarray(b_vals, dtype=np.float64)
    ad = np.asarray(a_dates, dtype=object)[np.isfinite(a)]
    bd = np.asarray(b_dates, dtype=object)[np.isfinite(b)]
    a, b = a[np.isfinite(a)], b[np.isfinite(b)]
    out = {"n": int(min(a.size, b.size)), "mean": np.nan, "median": np.nan,
           "se": np.nan, "lo": np.nan, "hi": np.nan}
    if not a.size or not b.size:
        return out
    out["mean"] = float(a.mean() - b.mean())
    codes, uniq = pd.factorize(pd.Series(list(ad) + list(bd)))
    k = len(uniq)
    ca, cb = codes[:a.size], codes[a.size:]
    if reps and k > 1:
        sa = np.bincount(ca, weights=a, minlength=k)
        na = np.bincount(ca, minlength=k).astype(np.float64)
        sb = np.bincount(cb, weights=b, minlength=k)
        nb = np.bincount(cb, minlength=k).astype(np.float64)
        draws = rng.integers(0, k, size=(reps, k))
        with np.errstate(invalid="ignore", divide="ignore"):
            boots = (sa[draws].sum(1) / na[draws].sum(1)) - (sb[draws].sum(1) / nb[draws].sum(1))
        boots = boots[np.isfinite(boots)]
        if boots.size > 1:
            out["se"] = float(boots.std(ddof=1))
            out["lo"], out["hi"] = (float(x) for x in np.percentile(boots, [2.5, 97.5]))
    return out


def _base_means(base_sig: pd.DataFrame, rules: OutcomeRules) -> pd.DataFrame:
    """Per date: the baseline's mean outcome (N/A rows excluded)."""
    cols = [f"ret_{h}" for h in rules.horizons] + ["bo_high", "bo_pct"]
    if base_sig.empty:
        return pd.DataFrame(columns=["date", "base_n", *[f"base_{c}" for c in cols]])
    g = base_sig.groupby("date")
    out = g[cols].mean()
    out.columns = [f"base_{c}" for c in cols]
    out.insert(0, "base_n", g.size())
    return out.reset_index()


def _metric_cols(rules: OutcomeRules) -> list:
    """(name, signal column, lift column or None) for the summary."""
    m = []
    for h in rules.horizons:
        m += [(f"ret_{h}", f"ret_{h}", f"lift_ret_{h}"),
              (f"excess_{h}", f"excess_{h}", None),
              (f"runup_{h}", f"runup_{h}", None),
              (f"drawdown_{h}", f"drawdown_{h}", None)]
    m += [("bo_high", "bo_high", "lift_bo_high"), ("bo_pct", "bo_pct", "lift_bo_pct")]
    return m


_TRIMMED = ("ret_", "excess_", "runup_", "drawdown_")


def summarize(sig: pd.DataFrame, *, variant: Variant, rules: OutcomeRules,
              W: np.ndarray, code_of: dict, trim: float = 0.05) -> list:
    """Summary rows for one variant: {raw, dedup (the signals the cooldown
    counts)} x {all, Q1..Q5, Q1-Q5 when scored}.

    v9.0.0 Phase 11: every interval resamples the run's dates in blocks
    (`W`, backtest_stats.resample_weights — outcome windows overlap from
    date to date), and continuous outcomes gain a trimmed mean (`_tmean`,
    `trim` each tail)."""
    rows = []
    groups = ["all"] + (list(QUINTILES) + [SPREAD] if variant.scored else [])

    def codes(df):
        return np.array([code_of.get(d, -1) for d in df["date"]], dtype=np.int64)

    for subset in ("raw", "dedup"):
        data = sig if subset == "raw" else sig[sig["counted"]]
        for grp in groups:
            row = {"variant": variant.name, "signals_set": subset, "group": grp}
            if grp == SPREAD:
                a, b = data[data["quintile"] == "Q1"], data[data["quintile"] == "Q5"]
                row["signals"] = f"{len(a)} vs {len(b)}"
                row["dates"] = int(pd.concat([a["date"], b["date"]]).nunique())
                ca, cb = codes(a), codes(b)
                for name, col, _lift in _metric_cols(rules):
                    st = BS.boot_diff(a[col], ca, b[col], cb, W)
                    for k in ("mean", "se", "lo", "hi"):
                        row[f"{name}_{k}"] = st[k]
                    if name.startswith(_TRIMMED):
                        row[f"{name}_tmean"] = (BS.trimmed_mean(a[col], trim)
                                                - BS.trimmed_mean(b[col], trim))
                rows.append(row)
                continue
            part = data if grp == "all" else data[data["quintile"] == grp]
            row["signals"] = int(len(part))
            row["dates"] = int(part["date"].nunique())
            for h in rules.horizons:
                row[f"na_{h}"] = int((part[f"na_{h}"] != "").sum()) if len(part) else 0
                ok = part[part[f"na_{h}"] == ""]
                row[f"hit_{h}"] = float((ok[f"ret_{h}"] > 0).mean()) if len(ok) else np.nan
                row[f"beat_{h}"] = (float((ok[f"excess_{h}"] > 0).mean())
                                    if len(ok) and ok[f"excess_{h}"].notna().any() else np.nan)
            pc = codes(part)
            for name, col, lift in _metric_cols(rules):
                st = BS.boot_mean(part[col], pc, W)
                for k in ("n", "mean", "median", "se", "lo", "hi"):
                    row[f"{name}_{k}"] = st[k]
                if name.startswith(_TRIMMED):
                    row[f"{name}_tmean"] = BS.trimmed_mean(part[col], trim)
                if lift is not None:
                    bcol = "base_" + col
                    row[f"{name}_base"] = (float(part[bcol][part[col].notna()].mean())
                                           if bcol in part and part[col].notna().any()
                                           else np.nan)
                    lt = BS.boot_mean(part[lift], pc, W)
                    for k in ("mean", "se", "lo", "hi"):
                        row[f"{lift}_{k}"] = lt[k]
            rows.append(row)
    for r in rows:
        r["non_point_in_time"] = ", ".join(variant.non_pit)
    return rows


# ─────────────────────────────────────────────────────────────────────────
# The run
# ─────────────────────────────────────────────────────────────────────────

@dataclass
class BacktestResult:
    signals: pd.DataFrame
    summary: pd.DataFrame
    dates: list
    variants: list
    baselines: dict
    files: dict
    run: dict
    scorecard: pd.DataFrame = field(default_factory=pd.DataFrame)
    stats: Optional[object] = None           # backtest_stats.StatsResult


def _peak_memory_mb() -> Optional[float]:
    try:
        import psutil
        mi = psutil.Process().memory_info()
        peak = getattr(mi, "peak_wset", None) or getattr(mi, "rss", None)
        return round(peak / 1e6, 1) if peak else None
    except Exception:
        return None


def check_output_dir(out_dir: Path) -> None:
    try:
        runspec._check_output_path(out_dir)
    except runspec.SpecError as exc:
        raise ConfigError(exc.errors) from exc


def run_backtest(cfg, *, out_dir=None, base_dir=None, presets_folder=None,
                 say: Optional[Callable] = None,
                 should_stop: Optional[Callable] = None,
                 write: bool = True,
                 progress: Optional[Callable] = None) -> BacktestResult:
    """Run the backtest `cfg` (a dict, or a path to a JSON file).

    Raises ConfigError (invalid config), runspec.StoreError (the store
    cannot serve it) or Stopped (`should_stop()` answered True; every scan
    finished so far is cached, so the next run resumes)."""
    # 9.5.0: `progress(done, total, text)` after each new scan; a `plan(titles)`
    # / `begin(title)` on it, when it has them, names the stages.
    say = say or (lambda _line: None)
    stop = should_stop or (lambda: False)
    stage = getattr(progress, "begin", None) or (lambda _title: None)
    getattr(progress, "plan", lambda _titles: None)(["Scans", "Outcomes and statistics"])
    t_run = time.time()
    if isinstance(cfg, (str, Path)):
        base_dir = Path(cfg).parent if base_dir is None else base_dir
        cfg = read_config_file(cfg)
    errors = validate_config(cfg, base_dir=base_dir)
    if errors:
        raise ConfigError(errors)
    cfg = expand_sweeps(cfg, base_dir=base_dir)
    s = settings_of(cfg)
    st_cfg = BS.StatsSettings.from_settings(s)
    if out_dir is None:
        if not cfg.get("output"):
            raise ConfigError(["output: missing — the folder for the results "
                               "(or pass out_dir / --out)"])
        out_dir = Path(cfg["output"])
        if not out_dir.is_absolute() and base_dir is not None:
            out_dir = Path(base_dir) / out_dir
    out_dir = Path(out_dir)
    check_output_dir(out_dir)
    lpath = BS.ledger_path(st_cfg.ledger, out_dir)
    if lpath is not None:
        check_output_dir(lpath)                  # never inside the data directory
        try:                                     # a damaged ledger fails before any scan
            BS.read_ledger(lpath)
        except BS.LedgerError as exc:
            raise ConfigError([f"statistics.ledger: {exc}"]) from exc

    universe, cached_syms, _cached = runspec.load_store()
    from .data_engine import reference_sessions
    sessions = reference_sessions(s["benchmark"])
    if sessions is None or not len(sessions):
        raise runspec.StoreError(f"the benchmark {s['benchmark']} has no cached OHLCV "
                                 f"— it is the backtest's session calendar")
    latest = periods.latest_data_date(cached_syms)
    rules = OutcomeRules.from_settings(s)
    max_h = max(rules.horizons + [rules.high_within, rules.pct_within])
    dates = as_of_dates(sessions, start=date.fromisoformat(s["dates"]["start"]),
                        end=s["dates"]["end"], cadence=s["dates"]["cadence"],
                        max_horizon=max_h)
    if not dates:
        raise ConfigError([f"dates: no as-of date falls in the range (the store's "
                           f"sessions run {sessions[0].date()} .. {sessions[-1].date()})"])
    variants, baselines = prepare_variants(cfg, s, latest=latest, base_dir=base_dir,
                                           presets_folder=presets_folder)
    skey, ckey = store_key(), code_key()
    jobs: dict = {}                              # key -> Variant (scans shared)
    for v in variants + [b for b in baselines.values() if b.derived]:
        v.key = variant_key(v.spec, store=skey, code=ckey)
        jobs.setdefault(v.key, v)
    greylist = periods.load_greylist()

    # ── scans (cached per (key, date)) ──
    total = len(jobs) * len(dates)
    todo = sum(1 for k in jobs for d in dates if _read_cached(out_dir, k, d) is None)
    say(f"Backtest: {len(variants)} variant(s), {len(jobs)} distinct scan(s) x "
        f"{len(dates)} date(s) ({dates[0]} .. {dates[-1]}); {total - todo:,} cached, "
        f"{todo:,} to scan")
    stage("Scans")
    if progress is not None and todo:
        progress(0, todo, "")
    frames: dict = {}
    funnels: dict = {}
    done_new, t_scans, scan_secs = 0, time.time(), 0.0
    for key, v in jobs.items():
        symbols = periods.filtered_symbols(cached_syms, universe, greylist=greylist,
                                           include_etf=v.include_etf,
                                           include_adr=v.include_adr)
        ctx = None
        for d in dates:
            hit = _read_cached(out_dir, key, d)
            if hit is None:
                if stop():
                    raise Stopped(f"stopped after {done_new} new scan(s); the cache "
                                  f"keeps them")
                if ctx is None:
                    from .scanner import build_scan_context
                    first = runspec.resolve(_spec_at(v, d), latest=latest)
                    ctx = build_scan_context([p for _l, p in first.params_list])
                t0 = time.time()
                got = scan_at(v, d, latest=latest, symbols=symbols, context=ctx,
                              should_stop=stop)
                if got is None:
                    raise Stopped(f"stopped during a scan of {v.name} at {d}; "
                                  f"{done_new} new scan(s) cached")
                df, funnel = got
                el = time.time() - t0
                scan_secs += el
                _write_cached(out_dir, key, d, df, {
                    "key": key, "engine": ENGINE, "variant": v.name, "date": d,
                    "passers": int(len(df)), "funnel": funnel,
                    "seconds": round(el, 2)},
                    keep_hindsight=bool(set(v.non_pit) & set(HINDSIGHT_FAMILIES)))
                done_new += 1
                hit = _read_cached(out_dir, key, d)     # one path: always the cache
                eta = (time.time() - t_scans) / done_new * (todo - done_new)
                say(f"  [{done_new}/{todo}] {v.name} {d}: {len(df):,} passer(s) "
                    f"({el:.1f}s; ETA {eta / 60:.0f} min)")
                if progress is not None:
                    progress(done_new, todo, f"{v.name}  {d}")
            frames[(key, d)], meta = hit
            funnels[(key, d)] = meta.get("funnel", [])

    if stop():                            # 9.5.0: asked between the scans and the rest
        raise Stopped(f"stopped after {done_new} new scan(s); the cache keeps them")
    stage("Outcomes and statistics")

    # ── signal tables ──
    def table(v: Variant) -> pd.DataFrame:
        parts = []
        for d in dates:
            df = frames[(v.key, d)].copy()
            df.insert(0, "date", d)
            df.insert(0, "variant", v.name)
            parts.append(df)
        t = pd.concat(parts, ignore_index=True, sort=False) if parts else pd.DataFrame()
        if t.empty:
            t = pd.DataFrame(columns=["variant", "date", "symbol"])
        if v.score_mode == "random" and not t.empty:
            t[scoring.SCORE_COL] = [random_score(s["seed"], d, sym)
                                    for d, sym in zip(t["date"], t["symbol"])]
            t[scoring.RANK_COL] = (t.groupby("date")[scoring.SCORE_COL]
                                   .rank(ascending=False, method="first"))
        t["quintile"] = _quintiles(t) if v.scored else None
        t["counted"] = cooldown_keep(t, sessions, int(s["cooldown"]))
        return t

    tables = {v.name: table(v) for v in variants}
    base_tables = {}
    for v in variants:
        b = baselines[v.name]
        base_tables[v.name] = tables[b.name] if not b.derived else table(b)

    # ── outcomes (the only reads past D) ──
    t_out = time.time()
    pairs = pd.concat([t[["date", "symbol"]] for t in list(tables.values())
                       + list(base_tables.values())], ignore_index=True)
    pairs = pairs.drop_duplicates().sort_values(["date", "symbol"]).reset_index(drop=True)
    say(f"Outcomes: {len(pairs):,} (date, ticker) pair(s)")
    outcomes = compute_outcomes(pairs, sessions=sessions, rules=rules,
                                benchmark=s["benchmark"])
    out_secs = time.time() - t_out
    ocols = outcome_columns(rules)

    def with_outcomes(t):
        return t.merge(outcomes, on=["date", "symbol"], how="left")

    code_of = {d: i for i, d in enumerate(dates)}
    W_all = BS.resample_weights(len(dates), st_cfg.reps, st_cfg.block,
                                _rng(int(s["seed"]), "blocks", BS.PERIOD_ALL))
    summary_rows, sig_parts, base_rows, entries = [], [], [], []
    for v in variants:
        sig = with_outcomes(tables[v.name])
        base = with_outcomes(base_tables[v.name])
        bm = _base_means(base, rules)
        sig = sig.merge(bm, on="date", how="left")
        for h in rules.horizons:
            sig[f"lift_ret_{h}"] = sig[f"ret_{h}"] - sig[f"base_ret_{h}"]
        sig["lift_bo_high"] = sig["bo_high"] - sig["base_bo_high"]
        sig["lift_bo_pct"] = sig["bo_pct"] - sig["base_bo_pct"]
        summary_rows += summarize(sig, variant=v, rules=rules, W=W_all, code_of=code_of,
                                  trim=st_cfg.trim)
        b = baselines[v.name]
        entries.append({"name": v.name, "key": v.key, "baseline_key": b.key,
                        "scored": v.scored, "score_mode": v.score_mode, "spec": v.spec,
                        "baseline_spec": b.spec, "swept_from": v.swept_from, "sig": sig,
                        "base": base[["date", "symbol", *ocols]]})
        bm.insert(0, "variant", v.name)
        bm.insert(1, "baseline", baselines[v.name].name)
        bm.insert(3, "signals", bm["date"].map(sig.groupby("date").size()).fillna(0)
                  .astype(int))
        base_rows.append(bm)
        sig_parts.append(sig)
    signals = pd.concat(sig_parts, ignore_index=True, sort=False) if sig_parts else pd.DataFrame()
    lead = ["variant", "date", "symbol", "quintile", "counted",
            scoring.RANK_COL, scoring.SCORE_COL]
    lifts = [c for c in signals.columns if c.startswith(("lift_", "base_"))]
    rest = [c for c in signals.columns if c not in set(lead) | set(ocols) | set(lifts)]
    signals = signals.reindex(columns=[c for c in lead if c in signals.columns]
                              + ocols + lifts + rest)
    signals = signals.sort_values(["variant", "date", "symbol"], kind="mergesort"
                                  ).reset_index(drop=True)
    summary = pd.DataFrame(summary_rows)
    baseline_table = (pd.concat(base_rows, ignore_index=True) if base_rows
                      else pd.DataFrame())

    # ── statistics: the Scorecard and the optional extras ──
    t_stats = time.time()
    regime = None
    if st_cfg.stability:
        from .data_engine import load_ohlcv
        bdf = load_ohlcv(s["benchmark"])
        regime = BS.benchmark_regime(bdf["Close"] if bdf is not None else None, dates)
    stats = BS.analyze(entries, dates=dates, sessions=sessions, settings=s, st=st_cfg,
                       rng_for=lambda *parts: _rng(int(s["seed"]), *parts),
                       out_dir=out_dir, regime=regime,
                       description=cfg.get("description", ""), rank_col=scoring.RANK_COL)
    del entries
    stats_secs = time.time() - t_stats

    run = {
        "app": "Trade Scanner FH", "version": __version__, "engine": ENGINE,
        "started": datetime.fromtimestamp(t_run).isoformat(timespec="seconds"),
        "data_dir": str(config.DATA_DIR), "latest_data_date": latest,
        "sessions": [sessions[0].date(), sessions[-1].date()],
        "dates": {"count": len(dates), "first": dates[0], "last": dates[-1]},
        "settings": s, "store_key": skey, "code_key": ckey,
        "variants": [{"name": v.name, "key": v.key, "baseline": baselines[v.name].name,
                      "baseline_key": baselines[v.name].key, "scored": v.scored,
                      "score": v.score_mode, "timeframe": v.timeframe,
                      "non_point_in_time": v.non_pit, "spec": v.spec,
                      "baseline_spec": baselines[v.name].spec} for v in variants],
        "scans": {"distinct": len(jobs), "total": total, "new": done_new,
                  "cached": total - done_new, "scan_seconds": round(scan_secs, 1)},
        "outcome_pairs": int(len(pairs)), "outcome_seconds": round(out_secs, 1),
        "statistics": {**stats.info, "seconds": round(stats_secs, 1)},
        "funnels": {f"{jobs[k].name} {d}": f for (k, d), f in funnels.items()},
    }
    files: dict = {}
    if write:
        files = write_outputs(out_dir, signals=signals, summary=summary,
                              baseline_table=baseline_table, variants=variants,
                              baselines=baselines, settings=s, dates=dates,
                              latest=latest, sessions=sessions, rules=rules,
                              description=cfg.get("description", ""), stats=stats)
        lp = BS.write_ledger(stats, runspec._atomic_text)
        if lp is not None:
            files["ledger"] = lp
    run["seconds"] = round(time.time() - t_run, 1)
    run["peak_memory_mb"] = _peak_memory_mb()
    run["files"] = {k: str(p) for k, p in files.items()}
    if write:
        runspec._atomic_text(out_dir / "run.json", json.dumps(run, indent=1, default=str))
        files["run"] = out_dir / "run.json"
    return BacktestResult(signals=signals, summary=summary, dates=dates,
                          variants=variants, baselines=baselines, files=files, run=run,
                          scorecard=stats.scorecard, stats=stats)


# ─────────────────────────────────────────────────────────────────────────
# Outputs
# ─────────────────────────────────────────────────────────────────────────

def _pct(x, digits=1) -> str:
    return "N/A" if x is None or not np.isfinite(x) else f"{x * 100:.{digits}f}%"


def _ci(row, name) -> str:
    lo, hi = row.get(f"{name}_lo"), row.get(f"{name}_hi")
    if lo is None or hi is None or not (np.isfinite(lo) and np.isfinite(hi)):
        return ""
    return f" [{lo * 100:.1f}, {hi * 100:.1f}]"


def limits_text(variants, latest, sessions) -> list:
    lines = list(LIMITS)
    lines[2] = (f"OHLCV depth: the calendar starts {sessions[0].date()} (five years); "
                f"families with long lookbacks have no value on the earliest dates.")
    flagged = sorted({k for v in variants for k in v.non_pit})
    if flagged:
        lines.insert(0, "NOT POINT-IN-TIME: these families do not hold the values "
                        f"as of each date (today's snapshot, or the report that "
                        f"actually came next) — {', '.join(flagged)} "
                        f"(allow_non_pit is on).")
    return lines


def _md_table(header, rows) -> list:
    out = ["| " + " | ".join(header) + " |",
           "|" + "|".join("---" for _ in header) + "|"]
    out += ["| " + " | ".join(str(c) for c in r) + " |" for r in rows]
    return out


def markdown_summary(summary: pd.DataFrame, *, variants, baselines, settings, dates,
                     latest, sessions, rules, description, stats=None) -> str:
    s, h0, h1 = settings, rules.horizons[0], rules.horizons[-1]
    L = [f"# Backtest{': ' + description if description else ''}", ""]
    L += ["## Limits", ""] + [f"- {x}" for x in limits_text(variants, latest, sessions)]
    if stats is not None:
        L += [""] + list(stats.markdown)
    cad = s["dates"]["cadence"]
    cadence = ("weekly, each week's last session" if cad == CADENCE_WEEKLY
               else f"every {cad['sessions']} sessions")
    L += ["", "## Settings", "",
          f"- As-of dates: {len(dates)}, {dates[0]} .. {dates[-1]} ({cadence}); "
          f"newest data {latest}.",
          f"- Horizons: {', '.join(str(h) for h in rules.horizons)} sessions; benchmark "
          f"{s['benchmark']} (excess = return - benchmark return).",
          f"- Breakout A (new high): a close above the highest High of the "
          f"{rules.base} sessions ending at the as-of date, within {rules.high_within} "
          f"sessions. Breakout B (move): a close at least {rules.min_pct:g}% above the "
          f"as-of close within {rules.pct_within} sessions.",
          f"- Cooldown: {s['cooldown']} sessions (\"counted\" = a ticker's repeat signal "
          f"within that many sessions of its last counted one is dropped).",
          f"- Baseline per date: the variant's hard gates "
          f"({', '.join(s['hard_gates'])}) unless it names a baseline variant; lift = "
          f"signal - that date's baseline mean.",
          f"- Intervals: 95%, {s['bootstrap']['reps']:,} bootstrap resamples of the "
          f"as-of dates in blocks of about {_block_of(s)} consecutive dates (outcome "
          f"windows overlap from date to date; seed {s['seed']}).", "",
          "## Variants", ""]
    L += _md_table(["Variant", "Window", "Scored", "Baseline", "Description"],
                   [[v.name, v.timeframe, "random" if v.score_mode == "random"
                     else ("yes" if v.scored else "no"), baselines[v.name].name,
                     v.description or ""] for v in variants])
    for v in variants:
        sub = summary[(summary["variant"] == v.name)]
        L += ["", f"## {v.name}", ""]
        if v.non_pit:
            L += [f"**NOT POINT-IN-TIME:** {', '.join(v.non_pit)} hold today's values.", ""]
        rows = []
        for _i, r in sub.iterrows():
            if r["group"] == SPREAD:
                rows.append([f"{r['signals_set']} {SPREAD}", r["signals"], r["dates"],
                             _pct(r[f'excess_{h0}_mean']) + _ci(r, f'excess_{h0}'), "",
                             _pct(r[f'excess_{h1}_mean']) + _ci(r, f'excess_{h1}'), "",
                             _pct(r['bo_high_mean']), _pct(r['bo_pct_mean']), "", ""])
                continue
            rows.append([f"{r['signals_set']} {r['group']}", r["signals"], r["dates"],
                         _pct(r[f'excess_{h0}_mean']) + _ci(r, f'excess_{h0}'),
                         _pct(r[f'hit_{h0}'], 0),
                         _pct(r[f'excess_{h1}_mean']) + _ci(r, f'excess_{h1}'),
                         _pct(r[f'hit_{h1}'], 0),
                         _pct(r['bo_high_mean']), _pct(r['bo_pct_mean']),
                         _pct(r[f'lift_ret_{h0}_mean']) + _ci(r, f'lift_ret_{h0}'),
                         f"{int(r[f'na_{h0}'])} / {int(r[f'na_{h1}'])}"])
        L += _md_table(["Set", "Signals", "Dates", f"Excess {h0}d [95%]", f"Hit {h0}d",
                        f"Excess {h1}d [95%]", f"Hit {h1}d", "Breakout A", "Breakout B",
                        f"Lift {h0}d [95%]", f"N/A {h0}d / {h1}d"], rows)
    L += ["", "Hit = share of signals with a positive return over the horizon. "
              "\"dedup\" rows keep only the signals the cooldown counts. A Q1-Q5 row "
              "is the top fifth by rank minus the bottom fifth. N/A outcomes (the "
              "horizon runs past the data, a split seam, no bar on the date) are "
              "counted, never filled. summary.xlsx has every column; signals.csv has "
              "every signal with its outcomes.", ""]
    return "\n".join(L)


def _block_of(s: dict) -> int:
    return BS.StatsSettings.from_settings(s).block


def write_outputs(out_dir: Path, *, signals, summary, baseline_table, variants,
                  baselines, settings, dates, latest, sessions, rules,
                  description, stats=None) -> dict:
    from .export_safety import _neutralize_formulas
    out_dir.mkdir(parents=True, exist_ok=True)
    files = {}
    p = out_dir / "signals.csv"
    runspec._atomic_write(p, lambda tmp: _neutralize_formulas(signals.copy()).to_csv(
        tmp, index=False))
    files["signals"] = p
    lim = limits_text(variants, latest, sessions)
    flag = ", ".join(sorted({k for v in variants for k in v.non_pit}))

    def _flagged(df):
        df = df.copy()
        if flag and "non_point_in_time" not in df.columns:
            df.insert(0, "non_point_in_time", flag)
        return df

    def _xlsx(tmp):
        with pd.ExcelWriter(tmp, engine="openpyxl") as xw:
            if stats is not None:
                _neutralize_formulas(_flagged(stats.scorecard)).to_excel(
                    xw, sheet_name="Scorecard", index=False)
            _neutralize_formulas(_flagged(summary)).to_excel(xw, sheet_name="Summary",
                                                             index=False)
            _neutralize_formulas(_flagged(baseline_table)).to_excel(
                xw, sheet_name="Baseline by date", index=False)
            pd.DataFrame({"limit": lim}).to_excel(xw, sheet_name="Limits", index=False)
            vt = pd.DataFrame([{"variant": v.name, "window": v.timeframe,
                                "scored": v.score_mode if v.score_mode == "random"
                                else bool(v.scored),
                                "baseline": baselines[v.name].name,
                                "non_point_in_time": ", ".join(v.non_pit),
                                "spec": json.dumps(v.spec, sort_keys=True),
                                "baseline_spec": json.dumps(baselines[v.name].spec,
                                                            sort_keys=True)}
                               for v in variants])
            _neutralize_formulas(vt).to_excel(xw, sheet_name="Variants", index=False)
            st = pd.DataFrame([{"setting": k, "value": json.dumps(val, default=str)}
                               for k, val in settings.items()])
            _neutralize_formulas(st).to_excel(xw, sheet_name="Settings", index=False)
            for name, df in (stats.sheets.items() if stats is not None else ()):
                _neutralize_formulas(df).to_excel(xw, sheet_name=name, index=False)
    p = out_dir / "summary.xlsx"
    runspec._atomic_write(p, _xlsx)
    files["summary"] = p
    p = out_dir / "summary.md"
    runspec._atomic_text(p, markdown_summary(
        summary, variants=variants, baselines=baselines, settings=settings,
        dates=dates, latest=latest, sessions=sessions, rules=rules,
        description=description, stats=stats))
    files["markdown"] = p
    return files
