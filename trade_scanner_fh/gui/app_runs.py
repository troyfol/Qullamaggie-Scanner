"""Every run made in the app keeps an in-app file (9.2.0).

When a scan or lookup finishes in the window (typed in the window, started
from the Command tab, or fired by the in-app scheduler) its results are saved
as a run file (`runfile.py`) in `app_runs/` BESIDE `scanner_data/`: every
column, including the hidden ones behind red-on-fail cells, match colours and
Chg, plus the settings it ran with. The Runs tab lists them and reopens one
exactly as it looked.

- Written on a background thread from a copy of the frames, so the window
  never waits (a typical scan: ~0.2 s; a 12,000-row all-display period:
  ~0.15 s of parquet).
- Stopped or crashed scans are not saved (their results are partial).
- Retention: the newest `APP_RUNS_MAX_RUNS` runs or `APP_RUNS_MAX_BYTES`,
  whichever is hit first; runs marked ☆ Keep (`keep.json`) are never pruned.
- Settings → Save Every App Run switches it off (QSettings `app_runs/enabled`).
"""
from __future__ import annotations

import json
import logging
import re
import threading
import time
from datetime import datetime
from pathlib import Path
from typing import Optional

from .. import config, runfile

log = logging.getLogger("scanner.gui")

DIR_NAME = "app_runs"
KEEP_FILE = "keep.json"
APP_RUNS_MAX_RUNS = 300
APP_RUNS_MAX_BYTES = 5 * 1024 ** 3
SETTINGS_KEY = "app_runs/enabled"
_last_thread: Optional[threading.Thread] = None       # tests join it
_given: set = set()       # the file names given out; a save may not have begun yet


def app_runs_dir() -> Path:
    return Path(config.DATA_DIR).parent / DIR_NAME


def _slug(name: str) -> str:
    return re.sub(r"[^A-Za-z0-9._-]+", "_", name).strip("._")[:60] or "run"


def run_path(name: str, source: str, when: Optional[datetime] = None) -> Path:
    """The file for a run. 10.0.0: never one that was given out before - two runs
    of one name that finished in the same second shared a file, and the first was
    gone."""
    when = when or datetime.now()
    stem = f"{when:%Y%m%d-%H%M%S}_{source}_{_slug(name)}"
    n, path = 1, app_runs_dir() / f"{stem}{runfile.SUFFIX}"
    while path in _given or path.exists():
        n += 1
        path = app_runs_dir() / f"{stem}_{n}{runfile.SUFFIX}"
    _given.add(path)
    return path


def enabled(win) -> bool:
    try:
        v = win._qsettings().value(SETTINGS_KEY, True)
        return v not in (False, "false", "0", 0)
    except Exception:                                    # noqa: BLE001
        return True


# ── ☆ Keep ─────────────────────────────────────────────────────────────────

def load_keep(folder: Optional[Path] = None) -> set:
    p = (folder or app_runs_dir()) / KEEP_FILE
    try:
        return set(json.loads(p.read_text(encoding="utf-8")))
    except (OSError, ValueError, TypeError):
        return set()


def set_keep(path: Path, keep: bool) -> None:
    folder = Path(path).parent
    names = load_keep(folder)
    (names.add if keep else names.discard)(Path(path).name)
    config.atomic_write_text(folder / KEEP_FILE, json.dumps(sorted(names), indent=1))


# ── retention ──────────────────────────────────────────────────────────────

def prune(folder: Optional[Path] = None, *, max_runs: int = APP_RUNS_MAX_RUNS,
          max_bytes: int = APP_RUNS_MAX_BYTES) -> list:
    """Delete the oldest un-kept run files past `max_runs` or `max_bytes`.
    Returns the names removed. Also clears temp files a crash left behind."""
    folder = folder or app_runs_dir()
    if not folder.is_dir():
        return []
    now = time.time()
    for tmp in folder.glob(".*.tmp"):
        try:
            if now - tmp.stat().st_mtime > 3600:
                tmp.unlink()
        except OSError:
            pass
    keep = load_keep(folder)
    runs = []
    for p in folder.glob(f"*{runfile.SUFFIX}"):
        try:
            st = p.stat()
        except OSError:
            continue
        runs.append((st.st_mtime, st.st_size, p))
    runs.sort(key=lambda r: (r[0], r[2].name), reverse=True)        # newest first
    removed, count, total = [], 0, 0
    for _mtime, size, p in runs:
        if p.name in keep:
            continue
        count += 1
        total += size
        if count > max_runs or total > max_bytes:
            try:
                p.unlink()
                removed.append(p.name)
            except OSError as exc:
                log.debug("app run prune: %s: %s", p.name, exc)
    if removed:
        log.info("App runs: pruned %d old run(s) (keep %d / %.0f GB; ☆ Keep runs are "
                 "never pruned)", len(removed), max_runs, max_bytes / 1024 ** 3)
    return removed


# ── saving a window run ────────────────────────────────────────────────────

def window_report(win, *, lookup: bool, name: str, source: str = "window") -> dict:
    """The run report for a run made in the window.

    9.3.0 (BUG-9.2.0-01): the COMMAND LINE's report (`runspec.build_report`:
    per-period funnel, notes, errors and timings; spec file, base preset,
    warnings, store counts, the lookup section), built from the window's last
    result and what the window recorded when the run started
    (`MainWindow._begin_run_meta`: the real start time). Plus `name` and
    `source` (window / command / scheduled). Falls back to the short 9.2.0
    form only when there is no result to report on."""
    rep = None
    try:
        rep = _full_report(win, lookup=lookup)
    except Exception as exc:                             # noqa: BLE001
        log.warning("run report: the full report could not be built (%s); "
                    "writing the short one", exc)
    if rep is None:
        rep = _short_report(win, lookup=lookup)
    rep["name"] = name
    rep["source"] = source
    return rep


def _full_report(win, *, lookup: bool) -> Optional[dict]:
    import dataclasses

    from .. import runspec
    from . import run_spec_actions
    result = win.__dict__.get("_last_scan_result")
    meta = win.__dict__.get("_run_meta")
    if result is None or meta is None or not hasattr(result, "period_reports"):
        return None
    resolved = meta.get("resolved")
    if resolved is None:                 # typed in the window / scheduled
        resolved = runspec.resolve(run_spec_actions.spec_from_window(win),
                                   latest=win._latest_data_date())
    st = resolved.settings
    lk = meta.get("lookup") if lookup else None
    if lk is not None and st.tickers is None:
        st = dataclasses.replace(st, tickers=[t for t, _c in lk["requested"]],
                                 lookup_display_only=bool(lk["display_only"]))
    # The windows the run actually scanned (recorded at its start).
    resolved = dataclasses.replace(resolved, settings=st,
                                   labeled_tfs=list(meta["labeled_tfs"]))
    frames = {lbl: df for lbl, df in (getattr(win, "_period_results", {}) or {}).items()
              if df is not None}
    return runspec.build_report(
        resolved, result, frames, symbols=meta["symbols"], cached_count=meta["cached"],
        notes=meta["notes"], lookup_info=lk, omit_intra=meta["omit_intra"],
        started=meta["started"], elapsed=time.time() - meta["t0"],
        spec_path=meta.get("spec_path"), exit_code=runspec.EXIT_OK)


def _short_report(win, *, lookup: bool) -> dict:
    """The 9.2.0 form: settings as a spec, each period's rows / dates /
    tickers. Only when there is no result (or the full report failed)."""
    from . import run_spec_actions
    from .. import __version__
    try:
        resolved = run_spec_actions.spec_from_window(win)
    except Exception as exc:                             # noqa: BLE001
        log.debug("app run: settings not captured: %s", exc)
        resolved = None
    periods = []
    labels = {}
    try:
        labeled, _seq = win._scan_timeframes()
        labels = {lbl: (s, e) for lbl, s, e in labeled}
    except Exception:                                    # noqa: BLE001
        pass
    for lbl in list(getattr(win, "_period_order", []) or []):
        df = win._period_results.get(lbl)
        s, e = labels.get(lbl, (None, None))
        syms = ([str(x) for x in df["symbol"].tolist()]
                if df is not None and "symbol" in df.columns else [])
        periods.append({"label": lbl, "rows": len(syms), "symbols": syms,
                        "start": s.isoformat() if hasattr(s, "isoformat") else None,
                        "end": e.isoformat() if hasattr(e, "isoformat") else None})
    try:
        newest = win._latest_data_date()
        newest = newest.isoformat() if hasattr(newest, "isoformat") else None
    except Exception:                                    # noqa: BLE001
        newest = None
    meta = win.__dict__.get("_run_meta") or {}
    return {"app": "trade_scanner_fh", "version": __version__, "ok": True,
            "kind": "lookup" if lookup else "scan",
            "started": meta.get("started") or datetime.now().isoformat(timespec="seconds"),
            "store": {"data_dir": str(config.DATA_DIR), "newest_ohlcv_date": newest},
            "resolved": resolved, "periods": periods}


def save_from_window(win, *, lookup: bool, source: str = "window",
                     name: Optional[str] = None) -> Optional[Path]:
    """Snapshot the window's results and write them on a background thread.
    Returns the path being written (None when switched off or empty)."""
    global _last_thread
    if not enabled(win):
        return None
    order = list(getattr(win, "_period_order", []) or [])
    frames = {lbl: win._period_results[lbl].copy()
              for lbl in order if win._period_results.get(lbl) is not None}
    if not frames:
        return None
    if name is None:
        try:
            name = win._scan_history_key()
        except Exception:                                # noqa: BLE001
            name = "scan"
        if name == "adhoc":
            name = "Ad-hoc lookup" if lookup else "Ad-hoc scan"
    report = window_report(win, lookup=lookup, name=name, source=source)
    path = run_path(name, source)
    # 9.3.0: the rules that painted the run go with it (the Runs tab reopens
    # it with them, whatever the window's rules are by then).
    from .. import coloring
    rules = getattr(win, "_color_rules", None)
    extra = None if rules is None else {"color_rules": coloring.rules_to_json(rules)}

    def work():
        try:
            runfile.write_run_file(path, frames, order, report=report,
                                   kind="lookup" if lookup else "scan",
                                   source=source, name=name, extra=extra)
            prune()
        except Exception as exc:                         # noqa: BLE001
            log.warning("App run not saved (%s): %s", path.name, exc)

    t = threading.Thread(target=work, name="app-run-save", daemon=True)
    _last_thread = t
    t.start()
    return path
