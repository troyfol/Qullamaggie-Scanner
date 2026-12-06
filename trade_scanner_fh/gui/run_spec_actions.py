"""Scans -> Run From Spec... / Save Run Spec... (v9.0.0, Phase 8).

Run From Spec resolves a run spec with the CLI's resolver (`runspec`),
applies it to the window through the preset loader — so the panel, the
timeframes and the score show exactly what will run, and the table clears
as on any preset load — then starts the scan (or the lookup). The spec's
`output` section is the CLI's; here results go to the table as usual.

Save Run Spec writes the window's current settings as a spec: the window,
universe, earnings, score and refresh sections in full, and only the
filter families that differ from their built-in state.

Module functions taking the window, in the style of `source_fills.py`.
"""
from __future__ import annotations

import json
import logging
from datetime import date
from pathlib import Path
from typing import Optional

from PyQt6.QtCore import QDate
from PyQt6.QtWidgets import QFileDialog, QMessageBox

from .. import config, panel_state, runspec

log = logging.getLogger("scanner.gui")

DIR_KEY = "run_spec_dir"
FILTER = "Run spec (*.json);;All files (*)"
MAX_LISTED = 15


def _qdate(d: date) -> QDate:
    return QDate(d.year, d.month, d.day)


def _pydate(q) -> date:
    return date(q.year(), q.month(), q.day())


def _last_dir(win) -> str:
    try:
        saved = win._qsettings().value(DIR_KEY, "", type=str)
    except Exception:
        saved = ""
    if saved and Path(saved).is_dir():
        return saved
    return str(Path.home())


def _remember_dir(win, path: Path) -> None:
    try:
        win._qsettings().setValue(DIR_KEY, str(path.parent))
    except Exception as exc:
        log.debug("run spec: could not remember the folder: %s", exc)


def settings_from_window(win) -> runspec.RunSettings:
    """The window's current scan settings as `runspec.RunSettings`."""
    return runspec.RunSettings(
        start=_pydate(win.date_start.date()),
        end=_pydate(win.date_end.date()),
        timeframe_days=sorted(d for d, chk in win.tf_checks.items()
                              if chk.isChecked()),
        custom_range=win.chk_custom_range.isChecked(),
        sequenced_run=win.chk_sequenced_run.isChecked(),
        sequenced_cfg=win._sequenced_cfg,
        omit_earlier_period_hits=win.chk_omit_intra_run.isChecked(),
        include_etf=win.chk_include_etf.isChecked(),
        include_adr=win.chk_include_adr.isChecked(),
        ipo_mode=win.chk_ipo_mode.isChecked(),
        ipo_max_days=int(win.spin_ipo_days.value()),
        earnings_dates_only=win.chk_earnings_dates_only.isChecked(),
        earnings_data_only=win.chk_earnings_data_only.isChecked(),
        match_tolerance_days=int(win._match_color_tolerance),
        score=win._score_cfg().copy(),
        refresh_revisions_passers=win.chk_refresh_revisions.isChecked(),
        # 9.3.0: the window's colour rules (a spec of the window carries them).
        color_rules=_rules_json(win),
    )


def _rules_json(win):
    from .. import coloring
    rules = getattr(win, "_color_rules", None)
    return None if rules is None else coloring.rules_to_json(rules)


def rows_from_window(win) -> dict:
    rows = panel_state.new_rows()
    panel_state.apply_indicators(rows, win.indicator_panel.to_dict())
    return rows


def spec_from_window(win, *, description: Optional[str] = None) -> dict:
    try:
        latest = win._latest_data_date()
    except Exception:
        latest = None
    return runspec.spec_from_state(settings_from_window(win), rows_from_window(win),
                                   latest=latest, description=description)


def _problems(win, title: str, name: str, errors: list) -> None:
    for e in errors:
        win.log_panel.write_line(f"Run spec {name}: {e}")
    shown = errors[:MAX_LISTED]
    more = len(errors) - len(shown)
    text = (f"{name} has {len(errors)} problem(s):\n\n"
            + "\n".join(f"• {e}" for e in shown)
            + (f"\n\n… and {more} more (see the log)." if more > 0 else ""))
    QMessageBox.warning(win, title, text)


def apply_spec(win, spec: dict, *, name: str = "spec"):
    """Resolve `spec` and apply it to the window. Returns the `Resolved`,
    or None after telling the user what is wrong."""
    try:
        resolved = runspec.resolve(spec, latest=win._latest_data_date())
    except runspec.SpecError as exc:
        _problems(win, "Run From Spec", name, exc.errors)
        return None
    st = resolved.settings
    win._apply_preset_data(runspec.preset_data(resolved))
    # The preset loader re-anchors End to the latest data date; a spec says
    # exactly which window it wants. 9.3.0: a `window.lookback_days` window
    # has no box of its own, so it becomes the Custom range of the same dates.
    win.date_start.setDate(_qdate(runspec.lookback_start(st) if st.lookback_days
                                  and not st.sequenced else st.start))
    win.date_end.setDate(_qdate(st.end))
    if int(st.match_tolerance_days) != int(win._match_color_tolerance):
        win._match_color_tolerance = int(st.match_tolerance_days)
        win.log_panel.write_line(
            f"Run spec {name}: match colour tolerance {st.match_tolerance_days} "
            f"day(s) for this session (Settings keeps your saved value).")
    win.log_panel.write_line(
        f"Run spec applied: {name}"
        + (f" (base preset {resolved.base_preset!r})" if resolved.base_preset else ""))
    for w in resolved.warnings:
        win.log_panel.write_line(f"⚠ {w}")
    return resolved


def run_from_spec(win, path=None) -> bool:
    """Scans -> Run From Spec...: pick a spec, apply it, run it."""
    if getattr(win, "_worker", None) is not None:
        win._notify_scan_blocked(
            "Scan Running",
            "A scan or lookup is already running. Wait for it to finish or "
            "stop it, then try again.")
        return False
    if path is None:
        path, _ = QFileDialog.getOpenFileName(win, "Run From Spec",
                                              _last_dir(win), FILTER)
        if not path:
            return False
    path = Path(path)
    _remember_dir(win, path)
    try:
        spec = runspec.read_spec_file(path)
    except runspec.SpecError as exc:
        _problems(win, "Run From Spec", path.name, exc.errors)
        return False
    resolved = apply_spec(win, spec, name=path.name)
    if resolved is None:
        return False
    st = resolved.settings
    if resolved.lookup:
        return bool(win._start_lookup(list(st.tickers),
                                      display_only=st.lookup_display_only))
    win._run_scan()
    return True


def save_run_spec(win, path=None) -> Optional[Path]:
    """Scans -> Save Run Spec...: the window's settings as a spec file."""
    if path is None:
        path, _ = QFileDialog.getSaveFileName(
            win, "Save Run Spec", str(Path(_last_dir(win)) / "scan.json"), FILTER)
        if not path:
            return None
    path = Path(path)
    if path.suffix.lower() != ".json":
        path = path.with_suffix(".json")
    spec = spec_from_window(win)
    try:
        config.atomic_write_text(path, json.dumps(spec, indent=2))
    except OSError as exc:
        QMessageBox.warning(win, "Save Run Spec", f"Could not write {path}:\n{exc}")
        return None
    _remember_dir(win, path)
    win.log_panel.write_line(
        f"Run spec saved: {path} ({len(spec.get('indicators', {}))} famil"
        f"{'y' if len(spec.get('indicators', {})) == 1 else 'ies'} differ from "
        f"the defaults)")
    return path
