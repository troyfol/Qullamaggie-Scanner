"""Viewing a saved run in the results table (9.2.0).

Opening an in-app run file (`.tsfh.parquet`, from the Runs tab or the
"background job finished" bar) shows its results in the normal results table,
fully styled (red-on-fail, match colours, Chg), through the same display code
a live scan uses (`MainWindow._show_period_results`). A banner says what is on
screen. The filter pane is NOT touched: "Load its settings" applies the run's
settings on request, and "Back to live results" restores what was there.

A new scan or lookup always ends the view (its results replace it).

9.3.0: a run file keeps the colour rules it was coloured with (meta
`color_rules`); the view paints with THOSE, whatever the window's rules are
now, and "Back to live results" (or a new run) puts the window's own rules
back. A run file written before 9.3.0 has none and shows with the window's.
"Load its settings" loads its rules too.
"""
from __future__ import annotations

import logging
from pathlib import Path
from typing import Optional

from PyQt6.QtWidgets import QFrame, QHBoxLayout, QLabel, QPushButton

from .. import runfile

log = logging.getLogger("scanner.gui")

BANNER_STYLE = ("QFrame#runBanner { background: #2b3a4a; border: 1px solid #4a90d9; "
                "border-radius: 3px; } QLabel { color: #e8eef5; }")
JOB_BAR_STYLE = ("QFrame#jobBar { background: #2f3b2a; border: 1px solid #6aa84f; "
                 "border-radius: 3px; } QLabel { color: #e8f5e2; }")


def make_bar(object_name: str, style: str, buttons: list) -> tuple:
    """(frame, label, {text: button}) — a hidden one-line bar."""
    frame = QFrame()
    frame.setObjectName(object_name)
    frame.setStyleSheet(style)
    row = QHBoxLayout(frame)
    row.setContentsMargins(8, 3, 8, 3)
    label = QLabel()
    label.setWordWrap(True)
    row.addWidget(label, 1)
    btns = {}
    for text in buttons:
        b = QPushButton(text)
        row.addWidget(b)
        btns[text] = b
    frame.hide()
    return frame, label, btns


class RunView:
    """Owns the 'viewing a saved run' state of one window."""

    def __init__(self, win, banner, label, buttons):
        self.win = win
        self.banner, self.label = banner, label
        self.run: Optional[runfile.RunFile] = None
        self._live = None
        buttons["Load its settings"].clicked.connect(self.load_settings)
        buttons["Back to live results"].clicked.connect(self.back_to_live)

    @property
    def viewing(self) -> bool:
        return self.run is not None

    def open(self, path) -> bool:
        win = self.win
        if getattr(win, "_worker", None) is not None:
            win.log_panel.write_line("Open a saved run after the running scan finishes.")
            return False
        try:
            run = runfile.read_run_file(path)
        except Exception as exc:                          # noqa: BLE001
            win.log_panel.write_line(f"Could not open {Path(path).name}: {exc}")
            return False
        if self._live is None:
            self._live = (dict(win._period_results), list(win._period_order),
                          win._active_period, getattr(win, "_results_lookup", False))
        self.run = run
        self._paint_with(self.saved_rules(run))
        self._show(run.frames, run.period_order, run.kind == "lookup")
        meta = run.meta
        when = (meta.get("created") or "").replace("T", " ")[:16]
        src = {"window": "run in the app", "command": "Command tab", "scheduled":
               "in-app schedule", "job": "background job", "cli": "command line"}.get(
                   meta.get("source"), meta.get("source", ""))
        counts = ", ".join(f"{lbl} {n}" for lbl, n in (meta.get("rows") or {}).items())
        self.label.setText(f"<b>Viewing a saved run:</b> {meta.get('name') or Path(path).stem}"
                           f" &nbsp;·&nbsp; {when} &nbsp;·&nbsp; {src} &nbsp;·&nbsp; {counts}")
        self.banner.show()
        try:
            win.results_tabs.setCurrentIndex(0)
        except AttributeError:
            pass
        win.log_panel.write_line(f"Viewing saved run {Path(path).name} (filters unchanged; "
                                 "'Load its settings' applies them).")
        return True

    @staticmethod
    def saved_rules(run) -> Optional[list]:
        """The colour rules `run` was coloured with, or None (pre-9.3.0)."""
        payload = (run.meta or {}).get("color_rules") if run is not None else None
        if payload is None:
            return None
        from .. import coloring
        return coloring.rules_from_json(payload)

    def _paint_with(self, rules: Optional[list]) -> None:
        """Make the table paint with `rules` (None: the window's own). The
        window's rules (`_color_rules`, what the Color Rules dialog edits and
        presets save) are never changed by viewing."""
        win = self.win
        try:
            win.results_table.set_color_rules(
                rules if rules is not None else list(win._color_rules))
        except (AttributeError, RuntimeError) as exc:
            log.debug("saved run: colour rules not pushed: %s", exc)

    def _show(self, frames: dict, order: list, lookup: bool) -> None:
        win = self.win
        win._period_results = dict(frames)
        win._period_order = list(order)
        win._results_lookup = lookup
        win._show_period_results()
        try:
            n = len(win._last_results_df) if win._last_results_df is not None else 0
            win.summary_label.setText(f"  {n} in {win._active_period} (saved run)  ")
        except Exception:                                 # noqa: BLE001
            pass

    def load_settings(self) -> None:
        win = self.win
        resolved = (self.run.report or {}).get("resolved") if self.run else None
        if not resolved:
            win.log_panel.write_line("This saved run has no settings to load.")
            return
        from . import run_spec_actions
        if run_spec_actions.apply_spec(win, resolved, name=self.run.meta.get("name") or "run"):
            # 9.3.0: and the rules it was coloured with (the resolved spec
            # leaves out rules equal to the built-in ones).
            rules = self.saved_rules(self.run)
            if rules is not None:
                win._apply_color_rules(rules, rerender=False)
            win.log_panel.write_line("Loaded the saved run's settings into the filter pane.")

    def back_to_live(self) -> None:
        live, self._live, self.run = self._live, None, None
        self.banner.hide()
        self._paint_with(None)
        if live is not None:
            frames, order, active, lookup = live
            self._show(frames, order, lookup)

    def end(self) -> None:
        """A new run replaced the view: forget it (no restore of its results;
        the window's own colour rules paint the new run)."""
        was_viewing = self.run is not None
        self.run, self._live = None, None
        self.banner.hide()
        if was_viewing:
            self._paint_with(None)
