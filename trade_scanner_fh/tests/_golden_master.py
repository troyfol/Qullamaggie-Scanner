"""Golden-master harness for scan parity (v9 build, Phase 0).

NOT collected by pytest (leading underscore). Runs real scans headlessly
against a SCRATCH copy of a data store and saves everything a refactor must
not change, so a later code tree can be compared against the baseline cell by
cell.

    capture  run the scan matrix with the code tree this file lives in
    compare  diff two capture folders, report cells compared / changed
    timing   time one preset scan in a fresh process (cold app cache)

The scans go through the app's own code paths, not a re-implementation:
a real (offscreen, never shown) MainWindow loads each preset through
`_load_preset`, the timeframe controls are set, and the parameters come from
`_scan_timeframes` / `_scan_params_list` (i.e. `IndicatorPanel.build_scan_params`)
before `ScanWorker.run()` executes them — so the panel -> params wiring is
under test, not just the scanner. `run_scan` is wrapped inside the worker
module only to record each period's funnel, notes and errors, which the
worker's own result drops.

Usage (from anywhere; paths are explicit):

    python -I _golden_master.py capture --store <scratch scanner_data>
           --out <folder> [--presets-from <baseline folder>] [--only ID ...]
    python -I _golden_master.py compare <baseline folder> <new folder>
    python -I _golden_master.py timing --store <dir> --out <dir> --repeat 3

Safety: the store must be a scratch copy. The harness redirects the session
log directory and the conftest-style side effects (startup pipeline, QSettings,
flagged-session file, favorites file) and never calls a fill, a migration or
`_on_scan_done`. It writes only under --out.
"""
from __future__ import annotations

import argparse
import dataclasses
import hashlib
import json
import math
import os
import pickle
import shutil
import subprocess
import sys
import time
import traceback
from datetime import date, datetime, timedelta
from pathlib import Path

HERE = Path(__file__).resolve()
CODE_ROOT = HERE.parents[2]          # tests -> trade_scanner_fh -> repo root

BACKDATED_END = date(2025, 6, 2)
TIMEFRAMES = ("1D", "1M", "3M", "6M", "SEQ")
TF_DAYS = {"1D": 1, "1M": 30, "3M": 90, "6M": 180}
SEQ_MONTHS_BACK = 3                  # Sequenced Run: 3 months in 1-month chunks
SAMPLE_ROWS = 40                     # rendered-text sample per period

SYNTHETIC = {
    # name: (row mode, earnings_dates_only / earnings_data_only, skip beats)
    "_gm_all_filter": ("filter", False, False),
    "_gm_all_filter_nobeats": ("filter", True, True),
    "_gm_all_display": ("display", True, False),
}


# ─────────────────────────────────────────────────────────────────────────
# Environment (must run before any trade_scanner_fh import)
# ─────────────────────────────────────────────────────────────────────────

def _boot(store: Path, out: Path):
    os.environ["TRADE_SCANNER_FH_DATA_DIR"] = str(store)
    os.environ["QT_QPA_PLATFORM"] = "offscreen"
    os.environ.setdefault("QT_QPA_FONTDIR", r"C:\Windows\Fonts")
    sys.path.insert(0, str(CODE_ROOT))

    from trade_scanner_fh import config
    if Path(config.DATA_DIR).resolve() != store.resolve():
        raise SystemExit(f"DATA_DIR override not applied: {config.DATA_DIR}")
    state = out / "_state"
    state.mkdir(parents=True, exist_ok=True)
    config.LOG_DIR = state / "logs"

    from PyQt6.QtCore import QSettings
    from PyQt6.QtWidgets import QApplication
    from trade_scanner_fh import data_engine
    from trade_scanner_fh.gui import color_favorites as cf
    from trade_scanner_fh.gui import earnings_coordinator as ecoord
    from trade_scanner_fh.gui import main_window as mw

    data_engine._suspect_sessions_path = lambda: state / "ohlcv_suspect_sessions.json"
    cf._favorites_path = lambda: state / "color_rule_favorites.json"
    try:                                   # v9.0.0 (Phase 10)
        from trade_scanner_fh.gui import filter_favorites as ff
        ff._favorites_path = lambda: state / "filter_favorites.json"
    except ImportError:
        pass
    mw.MainWindow._startup = lambda self: None
    mw.MainWindow._load_universe_and_update = lambda self, force=False: None
    ecoord.EarningsRefreshCoordinator._kick_off_split_artifacts_rebuild = (
        lambda self: None)
    ini = state / "settings.ini"
    mw.MainWindow._qsettings = lambda self: QSettings(
        str(ini), QSettings.Format.IniFormat)
    mw.scan_history.record_scan_results = lambda *a, **k: {}
    app = QApplication.instance() or QApplication([])
    return app, config, mw


def _new_window(mw, presets_dir: Path):
    mw.PRESETS_DIR = presets_dir
    win = mw.MainWindow()
    universe = mw.load_universe()
    win._universe_df = universe
    cached = mw.cached_symbols()
    win._symbols = [s for s in universe["symbol"].tolist()
                    if isinstance(s, str) and s.strip() and s in cached]
    win._refresh_preset_list()
    return win


# ─────────────────────────────────────────────────────────────────────────
# Static snapshot: ScanParams, panel, columns, types, tooltips
# ─────────────────────────────────────────────────────────────────────────

_PROBE_VALUES = (0, 1, -1, 2.5, -2.25, 0.001234, 1234.5, 2.5e9, -7.8e3,
                 float("nan"), None, "x", "", True,
                 "2026-03-01", (1, 2))


def _fmt_probe(fmt):
    out = []
    for v in _PROBE_VALUES:
        try:
            out.append(repr(fmt(v)))
        except Exception as exc:     # the exception TYPE is part of behaviour
            out.append(f"!{type(exc).__name__}")
    try:
        import pandas as pd
        out.append(repr(fmt(pd.Timestamp("2026-03-01"))))
    except Exception as exc:
        out.append(f"!{type(exc).__name__}")
    return out


def _widget_state(w):
    from PyQt6.QtWidgets import QCheckBox, QComboBox
    d = {"class": type(w).__name__, "enabled": w.isEnabled(),
         "tooltip": w.toolTip()}
    if isinstance(w, QCheckBox):
        d.update(text=w.text(), checked=w.isChecked())
    elif isinstance(w, QComboBox):
        d.update(items=[(w.itemData(i), w.itemText(i)) for i in range(w.count())],
                 current=w.currentData(), width=w.width())
    elif not hasattr(w, "minimum"):          # v9.0.0 Phase 11: a name-list button
        d.update(text=w.text(), value=w.value())
    else:
        d.update(min=w.minimum(), max=w.maximum(), step=w.singleStep(),
                 value=w.value(),
                 decimals=getattr(w, "decimals", lambda: None)())
    return d


def panel_snapshot(panel) -> dict:
    from PyQt6.QtWidgets import QLabel, QPushButton
    from trade_scanner_fh.gui.widgets import IndicatorRow
    by_id = {id(r): k for k, r in panel.rows.items()}
    layout = []

    def walk(lay, depth):
        for i in range(lay.count()):
            w = lay.itemAt(i).widget()
            if w is None:
                continue
            if isinstance(w, IndicatorRow):
                layout.append(("row", depth, by_id.get(id(w))))
            elif isinstance(w, QPushButton):
                layout.append(("collapsible", depth, w.text().strip()))
            elif isinstance(w, QLabel):
                layout.append(("label", depth, w.text().strip()))
            elif w.layout() is not None:
                walk(w.layout(), depth + 1)
    walk(panel.vbox, 0)

    rows = {}
    for key, row in panel.rows.items():
        rows[key] = {
            "labels": [lb.text() for lb in row.findChildren(QLabel)],
            "toggle": {"checked": row.toggle.isChecked(),
                       "enabled": row.toggle.isEnabled(),
                       "tooltip": row.toggle.toolTip()},
            "display_only": (None if row.display_only is None else
                             {"checked": row.display_only.isChecked(),
                              "enabled": row.display_only.isEnabled()}),
            "params": [(name, _widget_state(w))
                       for name, w in row.spinboxes.items()],
        }
    return {"layout": layout, "rows": rows,
            "collapsible": sorted(panel._collapsible_sections)}


def static_snapshot(win, mw) -> dict:
    from trade_scanner_fh import scanner
    from trade_scanner_fh.gui import widgets as W
    snap = {}
    fields = []
    for f in dataclasses.fields(scanner.ScanParams):
        if f.default is not dataclasses.MISSING:
            dv = repr(f.default)
        elif f.default_factory is not dataclasses.MISSING:
            dv = f"<factory {getattr(f.default_factory, '__name__', '?')}>"
        else:
            dv = "<required>"
        fields.append((f.name, str(f.type), dv))
    snap["scanparams_fields"] = fields
    snap["panel"] = panel_snapshot(win.indicator_panel)
    snap["panel_defaults"] = win.indicator_panel.to_dict()
    p = win.indicator_panel.build_scan_params(date(2026, 1, 2), date(2026, 11, 6))
    snap["params_from_default_panel"] = _params_dict(p)
    snap["result_columns"] = [(h, k, _fmt_probe(f)) for h, k, f in W.RESULT_COLUMNS]
    keys = [k for _h, k, _f in W.RESULT_COLUMNS]
    q_suffixes = ("report_date_eps", "reported_eps", "surprise_eps_dollar",
                  "surprise_eps_pct", "yoy_eps_pct", "report_date_rev",
                  "reported_rev", "surprise_rev_dollar", "surprise_rev_pct",
                  "yoy_rev_pct")
    keys += [f"q{k}_{s}" for k in range(1, 21) for s in q_suffixes]
    keys += [f"{p}_{s}" for p in ("consec_eps_beats", "consec_rev_beats")
             for s in ("period_avg", "period_max")]
    snap["column_types"] = {k: (W.earnings_column_types_of(k),
                                W.fv_column_type_of(k),
                                W.header_tooltip(k)) for k in keys}
    snap["earnings_column_types"] = list(W.EARNINGS_COLUMN_TYPES)
    snap["fv_column_types"] = list(W.FV_COLUMN_TYPES)
    snap["default_hidden_earnings_types"] = sorted(W.DEFAULT_HIDDEN_EARNINGS_TYPES)
    snap["header_tooltips"] = dict(W.HEADER_TOOLTIPS)
    snap["always_visible"] = sorted(W._ALWAYS_VISIBLE_KEYS)
    snap["preset_schema_version"] = mw.PRESET_SCHEMA_VERSION
    return snap


def _jsonable(v):
    if isinstance(v, (date, datetime)):
        return v.isoformat()
    if isinstance(v, dict):
        return {k: _jsonable(x) for k, x in v.items()}
    if isinstance(v, (list, tuple)):
        return [_jsonable(x) for x in v]
    return v


def _params_dict(p) -> dict:
    return {f.name: _jsonable(getattr(p, f.name))
            for f in dataclasses.fields(p)}


# ─────────────────────────────────────────────────────────────────────────
# Presets
# ─────────────────────────────────────────────────────────────────────────

def _make_synthetic(win, name: str, mode: str, toggles: bool, no_beats: bool):
    """Build a synthetic preset through the real panel and `_save_preset`."""
    from PyQt6 import QtWidgets
    panel = win.indicator_panel
    panel.from_dict(dict(panel._row_defaults))
    for key, row in panel.rows.items():
        if no_beats and key in ("consec_eps_beats", "consec_rev_beats"):
            row.set_enabled(False)
            if row.display_only is not None:
                row.set_value("display_only", False)
            continue
        if mode == "filter":
            row.set_enabled(True)
        elif row.display_only is not None:
            row.set_value("display_only", True)
        else:                       # min_price / top_pct: no display form
            row.set_enabled(False)
        for stat in ("period_avg_on", "period_max_on"):
            if stat in row.spinboxes:
                row.set_value(stat, True)
    for chk in (win.chk_earnings_dates_only, win.chk_earnings_data_only):
        chk.setChecked(toggles)
    win.chk_include_etf.setChecked(True)
    win.chk_include_adr.setChecked(True)
    win.preset_combo.setCurrentIndex(0)          # "(select preset)" -> prompt
    orig = QtWidgets.QInputDialog.getText
    QtWidgets.QInputDialog.getText = staticmethod(lambda *a, **k: (name, True))
    try:
        win._save_preset()
    finally:
        QtWidgets.QInputDialog.getText = orig


def _select_preset(win, name: str) -> None:
    idx = win.preset_combo.findText(name)
    if idx < 0:
        raise RuntimeError(f"preset {name!r} not in the combo")
    win.preset_combo.setCurrentIndex(idx)
    if not win._load_preset():
        raise RuntimeError(f"preset {name!r} failed to load")


def _set_timeframe(win, tf: str, end: date):
    from PyQt6.QtCore import QDate
    win.date_end.setDate(QDate(end.year, end.month, end.day))
    if tf == "asis":
        return None
    if tf == "SEQ":
        if not win.chk_sequenced_run.isEnabled():
            return "skipped: the GUI locks Sequenced Run while a Consecutive Beats filter is active"
        m, y = end.month - SEQ_MONTHS_BACK, end.year
        while m < 1:
            m += 12
            y -= 1
        start = date(y, m, min(end.day, 28))
        win._sequenced_cfg = (start, end, 1, "months")
        win.chk_sequenced_run.blockSignals(True)
        win.chk_sequenced_run.setChecked(True)
        win.chk_sequenced_run.blockSignals(False)
        for chk in win.tf_checks.values():
            chk.setChecked(False)
        win.chk_custom_range.setChecked(False)
        return None
    win.chk_sequenced_run.blockSignals(True)
    win.chk_sequenced_run.setChecked(False)
    win.chk_sequenced_run.blockSignals(False)
    win._sequenced_cfg = None
    for d, chk in win.tf_checks.items():
        chk.setEnabled(True)
        chk.setChecked(d == TF_DAYS[tf])
    win.chk_custom_range.setChecked(False)
    return None


# ─────────────────────────────────────────────────────────────────────────
# Running one configuration
# ─────────────────────────────────────────────────────────────────────────

def _layout_for(win, df):
    from trade_scanner_fh.gui import widgets as W
    rt = win.results_table
    cols, n_eps, n_rev = W._build_dynamic_columns(
        df, interleave_quarters=rt._interleave_quarters,
        hidden_types=rt._hidden_column_types,
        hidden_keys=rt._hidden_column_keys)
    sample = []
    if df is not None and not df.empty:
        n = len(df)
        idx = sorted(set(list(range(min(n, SAMPLE_ROWS // 2)))
                         + list(range(0, n, max(1, n // (SAMPLE_ROWS // 2))))))
        for i in idx[:SAMPLE_ROWS]:
            row = df.iloc[i]
            sample.append([W._format_optional(row.get(k), f) for _h, k, f in cols])
    return {"columns": [(h, k) for h, k, _f in cols], "n_eps": n_eps,
            "n_rev": n_rev, "rendered_sample": sample}


def _run_worker(win, symbols, params_list, sequenced, omit_intra, lookup):
    from trade_scanner_fh.gui import workers
    # v9.0.0 Phase 8: ScanWorker's per-period loop moved to the Qt-free
    # `periods.run_periods` (shared with the CLI); it calls `run_scan` there.
    from trade_scanner_fh import periods as loop
    captured = []
    real = loop.run_scan

    def recording(*a, **k):
        r = real(*a, **k)
        captured.append((id(a[1] if len(a) > 1 else k["params"]), r))
        return r

    loop.run_scan = recording
    holder = []
    try:
        w = workers.ScanWorker(symbols, params_list, sequenced=sequenced,
                               omit_intra_run=omit_intra, lookup=lookup)
        w.finished.connect(lambda res: holder.append(res))
        w.run()
    finally:
        loop.run_scan = real
    if not holder:
        raise RuntimeError("ScanWorker emitted no result")
    return holder[0], captured


def _errors(errs):
    out = []
    for e in errs or []:
        if isinstance(e, dict):
            out.append((e.get("symbol"), e.get("error")))
        else:
            out.append(("?", str(e)))
    return out


def _cached_symbols():
    from trade_scanner_fh.gui import main_window as mw
    return mw.cached_symbols()


def run_config(win, run_id, preset, tf, end, *, lookup_mode=None,
               lookup_tickers=None):
    from trade_scanner_fh import scanner
    from trade_scanner_fh.gui import lookup as LK
    _select_preset(win, preset)
    skip = _set_timeframe(win, tf, end)
    if skip:
        return {"run_id": run_id, "skipped": skip}
    tfs = win._scan_timeframes()
    labeled_tfs, sequenced = tfs
    params_list = win._scan_params_list(labeled_tfs)
    notes0 = []
    if lookup_mode is None:
        symbols = win._filtered_symbols()
        omit_intra = bool(win.chk_omit_intra_run.isChecked())
        requested = None
    else:
        display_only = lookup_mode == "display_only"
        requested = LK.resolve_tickers(lookup_tickers, _cached_symbols())
        symbols = [c for _t, c in requested if c]
        adj = []
        for label, p in params_list:
            ap, why = scanner.lookup_params(p, display_only=display_only)
            adj.append((label, ap))
            notes0.extend(n for n in why if n not in notes0)
        params_list = adj
        omit_intra = bool(win.chk_omit_intra_run.isChecked()) and not display_only
    t0 = time.time()
    wres, captured = _run_worker(win, symbols, params_list, sequenced,
                                 omit_intra, lookup_mode is not None)
    elapsed = time.time() - t0
    periods = []
    cap_by_params = dict(captured)
    for label, p in params_list:
        df = wres.period_results.get(label)
        r = cap_by_params.get(id(p))
        periods.append({
            "label": label,
            "params": _params_dict(p),
            "max_trailing_bars": p.max_trailing_bars(),
            "seam_cutoff": str(scanner.seam_relevance_cutoff(p)),
            "ran": label in wres.period_order,
            "df": None if df is None else df.reset_index(drop=True),
            "funnel": [] if r is None else [(s.name, s.passed, s.total_before)
                                            for s in r.funnel],
            "notes": [] if r is None else list(r.notes),
            "errors": [] if r is None else _errors(r.errors),
            "outcomes": wres.period_outcomes.get(label, {}),
            "layout": _layout_for(win, df),
            "elapsed": None if r is None else r.elapsed_sec,
        })
    out = {"run_id": run_id, "preset": preset, "tf": tf, "end": end.isoformat(),
           "sequenced": sequenced, "omit_intra": omit_intra,
           "n_symbols": len(symbols), "period_order": list(wres.period_order),
           "worker_errors": _errors(wres.errors), "periods": periods,
           "elapsed": elapsed, "lookup_mode": lookup_mode, "notes0": notes0}
    if lookup_mode is not None:
        out["requested"] = list(requested)
        try:
            out["report"] = LK.report_lines(
                display_only=lookup_mode == "display_only", requested=requested,
                period_order=list(wres.period_order),
                period_outcomes=wres.period_outcomes,
                view_split={}, notes=notes0, intra_run_omit=omit_intra)
        except Exception as exc:
            out["report"] = [f"!report failed: {exc}"]
    return out


# ─────────────────────────────────────────────────────────────────────────
# capture
# ─────────────────────────────────────────────────────────────────────────

def _sha(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def store_fingerprint(store: Path) -> dict:
    files = [p for p in store.rglob("*") if p.is_file()]
    top = {p.name: _sha(p) for p in store.iterdir() if p.is_file()}
    top.update({f"presets/{p.name}": _sha(p)
                for p in (store / "presets").glob("*") if p.is_file()})
    ohlcv = hashlib.sha256()
    for p in sorted((store / "ohlcv").glob("*.parquet")):
        st = p.stat()
        ohlcv.update(f"{p.name}:{st.st_size}:{st.st_mtime_ns}".encode())
    return {"file_count": len(files), "bytes": sum(p.stat().st_size for p in files),
            "top_hashes": top, "ohlcv_listing": ohlcv.hexdigest()}


def _git_head() -> str:
    try:
        return subprocess.run(["git", "-C", str(CODE_ROOT), "rev-parse", "HEAD"],
                              capture_output=True, text=True).stdout.strip()
    except Exception:
        return "?"


def cmd_capture(args):
    store = Path(args.store).resolve()
    out = Path(args.out).resolve()
    (out / "runs").mkdir(parents=True, exist_ok=True)
    before = store_fingerprint(store)
    app, config, mw = _boot(store, out)
    presets_dir = out / "presets"
    presets_dir.mkdir(exist_ok=True)
    base_meta = None
    if args.presets_from:
        src = Path(args.presets_from).resolve()
        mf = src / "meta.json"          # absent while the baseline is running
        base_meta = json.loads(mf.read_text()) if mf.exists() else None
        for p in (src / "presets").glob("*.json"):
            shutil.copy2(p, presets_dir / p.name)
    else:
        for p in (store / "presets").glob("*.json"):
            shutil.copy2(p, presets_dir / p.name)
    win = _new_window(mw, presets_dir)
    snap = static_snapshot(win, mw)          # before any preset touches the panel
    if not args.presets_from:
        for name, (mode, toggles, no_beats) in SYNTHETIC.items():
            _make_synthetic(win, name, mode, toggles, no_beats)
        win._refresh_preset_list()
    owner = sorted(p.stem for p in presets_dir.glob("*.json")
                   if p.stem not in SYNTHETIC)
    # Preset round trip: load each preset, then dump the panel and re-save it.
    round_trip = {}
    from PyQt6 import QtWidgets
    for name in owner + list(SYNTHETIC):
        _select_preset(win, name)
        orig = QtWidgets.QInputDialog.getText
        QtWidgets.QInputDialog.getText = staticmethod(
            lambda *a, **k: ("_gm_roundtrip", True))
        win.preset_combo.setCurrentIndex(0)
        try:
            win._save_preset()
        finally:
            QtWidgets.QInputDialog.getText = orig
        rt = json.loads((presets_dir / "_gm_roundtrip.json").read_text())
        (presets_dir / "_gm_roundtrip.json").unlink()
        rt.pop("start_date", None)
        rt.pop("end_date", None)
        round_trip[name] = {"to_dict": win.indicator_panel.to_dict(), "saved": rt}
        win._refresh_preset_list()
    snap["preset_round_trip"] = round_trip
    with open(out / "static.pkl", "wb") as fh:
        pickle.dump(snap, fh, protocol=5)

    latest = win._latest_data_date()
    if base_meta and base_meta.get("latest") != latest.isoformat():
        raise SystemExit(f"latest data date {latest} != baseline "
                         f"{base_meta.get('latest')} — the store changed")
    ends = [latest, BACKDATED_END]
    plan = []
    for preset in owner + list(SYNTHETIC):
        for end in ends:
            tag = "latest" if end == latest else "back"
            if preset in owner:
                plan.append((f"{preset}|asis|{tag}", preset, "asis", end, None))
            for tf in TIMEFRAMES:
                plan.append((f"{preset}|{tf}|{tag}", preset, tf, end, None))
    lookup_tickers = (base_meta or {}).get("lookup_tickers")
    for mode in ("as_set", "display_only"):
        for preset in owner:
            plan.append((f"{preset}|lookup_{mode}|latest", preset, "asis",
                         latest, mode))
    if args.only:
        plan = [p for p in plan if any(o in p[0] for o in args.only)]

    meta = {"code_root": str(CODE_ROOT), "git_head": _git_head(),
            "store": str(store), "started": datetime.now().isoformat(),
            "latest": latest.isoformat(), "backdated": BACKDATED_END.isoformat(),
            "owner_presets": owner, "synthetic": list(SYNTHETIC),
            "n_symbols": len(win._symbols), "runs": []}
    t_all = time.time()
    for run_id, preset, tf, end, lmode in plan:
        if lmode is not None and lookup_tickers is None:
            lookup_tickers = _choose_lookup_tickers(out, owner, win)
        print(f"[{datetime.now():%H:%M:%S}] {run_id} ...", flush=True)
        try:
            res = run_config(win, run_id, preset, tf, end, lookup_mode=lmode,
                             lookup_tickers=lookup_tickers)
        except Exception as exc:
            res = {"run_id": run_id, "crashed": f"{type(exc).__name__}: {exc}",
                   "traceback": traceback.format_exc()}
            print(res["traceback"], flush=True)
        fname = run_id.replace("|", "__").replace(" ", "_") + ".pkl"
        with open(out / "runs" / fname, "wb") as fh:
            pickle.dump(res, fh, protocol=5)
        rows = [len(p["df"]) if p.get("df") is not None else 0
                for p in res.get("periods", [])]
        meta["runs"].append({"run_id": run_id, "file": fname,
                             "elapsed": res.get("elapsed"),
                             "skipped": res.get("skipped"),
                             "crashed": res.get("crashed"),
                             "periods": res.get("period_order", []),
                             "rows": rows})
        print(f"    {res.get('skipped') or res.get('crashed') or ''} rows={rows} "
              f"t={res.get('elapsed') or 0:.1f}s", flush=True)
    meta["lookup_tickers"] = lookup_tickers
    meta["elapsed_total"] = time.time() - t_all
    after = store_fingerprint(store)
    meta["store_before"] = before
    meta["store_after"] = after
    meta["store_unchanged"] = (before["top_hashes"] == after["top_hashes"]
                               and before["ohlcv_listing"] == after["ohlcv_listing"]
                               and before["file_count"] == after["file_count"])
    (out / "meta.json").write_text(json.dumps(meta, indent=1, default=str))
    print(json.dumps({k: meta[k] for k in ("git_head", "latest", "n_symbols",
                                           "elapsed_total", "store_unchanged")},
                     default=str))
    if not meta["store_unchanged"]:
        print("WARNING: the scratch store changed during the capture", flush=True)


def _choose_lookup_tickers(out: Path, owner, win) -> list:
    """20 tickers: 10 passers of the owner's first preset (latest, first
    period) + 10 strided non-passers, plus SPY, a share-class spelling and one
    uncached symbol. Saved in meta so a comparison run uses the same list."""
    picks = []
    if owner:
        f = out / "runs" / (f"{owner[0]}__asis__latest.pkl".replace(" ", "_"))
        if f.exists():
            res = pickle.loads(f.read_bytes())
            for p in res.get("periods", []):
                df = p.get("df")
                if df is not None and not df.empty:
                    picks += [s for s in df["symbol"].tolist()[:10]
                              if s not in picks]
                    break
    syms = sorted(win._symbols)
    step = max(1, len(syms) // 10)
    for s in syms[::step]:
        if s not in picks and len(picks) < 20:
            picks.append(s)
    picks += ["SPY", "brk.b", "ZZZZQX"]
    return picks


# ─────────────────────────────────────────────────────────────────────────
# compare
# ─────────────────────────────────────────────────────────────────────────

def _cell_eq(a, b) -> bool:
    import pandas as pd
    if a is b:
        return True
    try:
        na, nb = pd.isna(a), pd.isna(b)
        if isinstance(na, bool) and isinstance(nb, bool):
            if na or nb:
                return na and nb
    except (TypeError, ValueError):
        pass
    if isinstance(a, float) and isinstance(b, float):
        return a == b or (math.isnan(a) and math.isnan(b))
    try:
        r = a == b
        if isinstance(r, bool):
            return r
        return bool(getattr(r, "all", lambda: r)())
    except Exception:
        return repr(a) == repr(b)


def compare_frames(a, b, label, diffs, limit=12):
    """Returns cells compared; appends human-readable diffs."""
    import numpy as np
    import pandas as pd
    if a is None or b is None:
        if (a is None) != (b is None):
            diffs.append(f"{label}: frame presence {a is None} vs {b is None}")
        return 0
    if list(a.columns) != list(b.columns):
        sa, sb = set(a.columns), set(b.columns)
        diffs.append(f"{label}: columns differ: -{sorted(sa - sb)} +{sorted(sb - sa)}"
                     + ("" if sa != sb else " (order)"))
    if len(a) != len(b):
        diffs.append(f"{label}: rows {len(a)} vs {len(b)}")
        return 0
    n = 0
    shown = 0
    for c in [c for c in a.columns if c in b.columns]:
        x, y = a[c], b[c]
        if str(x.dtype) != str(y.dtype):
            diffs.append(f"{label}: dtype {c} {x.dtype} vs {y.dtype}")
        n += len(x)
        try:
            if x.reset_index(drop=True).equals(y.reset_index(drop=True)):
                continue
        except Exception:
            pass
        if pd.api.types.is_numeric_dtype(x) and pd.api.types.is_numeric_dtype(y) \
                and not pd.api.types.is_bool_dtype(x):
            xv = x.to_numpy(dtype="float64", na_value=np.nan)
            yv = y.to_numpy(dtype="float64", na_value=np.nan)
            bad = ~((xv == yv) | (np.isnan(xv) & np.isnan(yv)))
            idx = np.nonzero(bad)[0]
        else:
            idx = [i for i in range(len(x)) if not _cell_eq(x.iat[i], y.iat[i])]
        if len(idx):
            diffs.append(f"{label}: column {c}: {len(idx)} cell(s) differ")
            for i in list(idx)[:3]:
                if shown < limit:
                    sym = a["symbol"].iat[i] if "symbol" in a.columns else i
                    diffs.append(f"    {sym}: {x.iat[i]!r} vs {y.iat[i]!r}")
                    shown += 1
    return n


def _deep_diff(a, b, path, out, limit=40):
    if len(out) >= limit:
        return
    if type(a) != type(b) and not (isinstance(a, (list, tuple))
                                    and isinstance(b, (list, tuple))):
        out.append(f"{path}: {a!r} vs {b!r}")
        return
    if isinstance(a, dict):
        for k in sorted(set(a) | set(b), key=str):
            if k not in a or k not in b:
                out.append(f"{path}.{k}: only in {'new' if k in b else 'base'}")
            else:
                _deep_diff(a[k], b[k], f"{path}.{k}", out, limit)
    elif isinstance(a, (list, tuple)):
        if len(a) != len(b):
            out.append(f"{path}: length {len(a)} vs {len(b)}")
        for i, (x, y) in enumerate(zip(a, b)):
            _deep_diff(x, y, f"{path}[{i}]", out, limit)
    elif not _cell_eq(a, b):
        out.append(f"{path}: {a!r} vs {b!r}")


def cmd_compare(args):
    base, new = Path(args.base), Path(args.new)
    report = []
    sa = pickle.loads((base / "static.pkl").read_bytes())
    sb = pickle.loads((new / "static.pkl").read_bytes())
    sd = []
    _deep_diff(sa, sb, "static", sd, limit=200)
    report.append(f"STATIC: {'identical' if not sd else f'{len(sd)} difference(s)'}")
    report += ["  " + d for d in sd]
    mb = json.loads((base / "meta.json").read_text())
    # A capture still running has no meta.json yet: compare what exists.
    mn = (json.loads((new / "meta.json").read_text())
          if (new / "meta.json").exists() else {"partial": True})
    total_cells = 0
    n_runs = 0
    changed_runs = []
    for r in mb["runs"]:
        f_new = new / "runs" / r["file"]
        if not f_new.exists():
            if not mn.get("partial"):
                report.append(f"MISSING in new: {r['run_id']}")
                changed_runs.append(r["run_id"])
            continue
        a = pickle.loads((base / "runs" / r["file"]).read_bytes())
        b = pickle.loads(f_new.read_bytes())
        diffs = []
        for k in ("skipped", "crashed", "period_order", "n_symbols", "omit_intra",
                  "sequenced", "worker_errors", "requested", "report", "notes0"):
            if not _cell_eq(a.get(k), b.get(k)):
                _deep_diff(a.get(k), b.get(k), k, diffs)
        pa = {p["label"]: p for p in a.get("periods", [])}
        pb = {p["label"]: p for p in b.get("periods", [])}
        if list(pa) != list(pb):
            diffs.append(f"period labels {list(pa)} vs {list(pb)}")
        for label in pa:
            if label not in pb:
                continue
            x, y = pa[label], pb[label]
            for k in ("params", "max_trailing_bars", "seam_cutoff", "ran", "funnel",
                      "notes", "errors", "outcomes", "layout"):
                if not _cell_eq(x.get(k), y.get(k)):
                    _deep_diff(x.get(k), y.get(k), f"[{label}].{k}", diffs)
            total_cells += compare_frames(x.get("df"), y.get("df"), f"[{label}].df", diffs)
        n_runs += 1
        if diffs:
            changed_runs.append(r["run_id"])
            report.append(f"RUN {r['run_id']}: {len(diffs)} difference(s)")
            report += ["  " + d for d in diffs[:60]]
    t_base = mb.get("elapsed_total") or 0
    t_new = mn.get("elapsed_total") or 0
    head = [f"baseline {base} (HEAD {mb.get('git_head','?')[:7]})",
            f"new      {new} (HEAD {mn.get('git_head','?')[:7]})",
            f"runs compared: {n_runs}; cells compared: {total_cells:,}; "
            f"runs with differences: {len(changed_runs)}",
            f"store unchanged during new capture: {mn.get('store_unchanged')}",
            f"capture wall time: base {t_base:.0f}s, new {t_new:.0f}s "
            f"({(t_new / t_base - 1) * 100 if t_base else 0:+.1f}%)"]
    text = "\n".join(head + report)
    print(text)
    if args.report:
        Path(args.report).write_text(text, encoding="utf-8")
    sys.exit(0 if not changed_runs and not sd else 1)


# ─────────────────────────────────────────────────────────────────────────
# timing
# ─────────────────────────────────────────────────────────────────────────

def cmd_timing(args):
    """Each repeat is a FRESH process (empty OHLCV LRU = the app's cold cache).
    A first, discarded run warms the OS file cache so the repeats measure the
    app, not the disk."""
    times = []
    for i in range(args.repeat + 1):
        sub_out = Path(args.out) / f"timing_{i}"
        cmd = [sys.executable, "-I", str(HERE), "capture", "--store", args.store,
               "--out", str(sub_out), "--only", args.only,
               "--presets-from", args.presets_from]
        t0 = time.time()
        subprocess.run(cmd, check=True, capture_output=True)
        meta = json.loads((sub_out / "meta.json").read_text())
        scan_t = sum((r.get("elapsed") or 0) for r in meta["runs"])
        print(f"run {i}{' (warm-up, discarded)' if i == 0 else ''}: scan "
              f"{scan_t:.1f}s, process {time.time() - t0:.1f}s", flush=True)
        if i:
            times.append(scan_t)
        shutil.rmtree(sub_out, ignore_errors=True)
    times.sort()
    print(json.dumps({"runs": times, "median": times[len(times) // 2]}))


def main():
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    c = sub.add_parser("capture")
    c.add_argument("--store", required=True)
    c.add_argument("--out", required=True)
    c.add_argument("--presets-from")
    c.add_argument("--only", nargs="*")
    k = sub.add_parser("compare")
    k.add_argument("base")
    k.add_argument("new")
    k.add_argument("--report")
    t = sub.add_parser("timing")
    t.add_argument("--store", required=True)
    t.add_argument("--out", required=True)
    t.add_argument("--presets-from", required=True)
    t.add_argument("--only", required=True)
    t.add_argument("--repeat", type=int, default=3)
    args = ap.parse_args()
    {"capture": cmd_capture, "compare": cmd_compare, "timing": cmd_timing}[args.cmd](args)


if __name__ == "__main__":
    main()
