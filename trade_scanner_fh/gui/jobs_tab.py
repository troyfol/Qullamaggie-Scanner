"""Scans > Schedule... > "Background jobs" (9.1.0).

The app's face on `jobs.py`: a table of the scheduled command-line jobs of
this data folder, with Add / Edit / Remove / Run now / Open log and an
in-place Enabled checkbox. Every change goes through the same `jobs`
functions as `Trade_Scanner_CLI schedule`, so the two can never disagree, and
a refusal (a bad spec path, Task Scheduler saying no) is shown, not hidden.

Unlike the "In-app scans" tab, these run through Windows Task Scheduler,
whether or not the app is open.
"""
from __future__ import annotations

import logging
import shlex
import subprocess
from pathlib import Path
from typing import Optional

from PyQt6.QtCore import QTime, QTimer, QUrl, Qt
from PyQt6.QtGui import QColor, QDesktopServices
from PyQt6.QtWidgets import (
    QApplication, QCheckBox, QComboBox, QDialog, QDialogButtonBox, QFileDialog,
    QFormLayout, QHBoxLayout, QHeaderView, QLabel, QLineEdit, QMessageBox,
    QPushButton, QSpinBox, QStackedWidget, QTableWidget, QTableWidgetItem, QTimeEdit,
    QVBoxLayout, QWidget,
)

from .. import config, jobs
from . import theme

log = logging.getLogger("scanner.gui")

RUNNING_POLL_MS = 2000           # "Running now", while the tab is on screen (9.5.0)

# (key, label) of what a job can run; the key picks the form's fields.
KINDS = (
    ("preset", "Scan a saved preset"),
    ("spec", "Scan a run-spec file"),
    ("daily", "Daily refresh (what the app does at launch)"),     # 9.4.0
    ("refresh", "Data refresh (one of the Data menu's)"),         # 9.4.0
    ("backtest", "Run a backtest config"),
    ("validate", "Validate a run-spec file"),
    ("describe", "Describe (write the filter list)"),
    ("custom", "Custom command line"),
)


def kind_of(argv: list) -> str:
    """Which form a saved job's command belongs to (custom if none fits)."""
    if not argv:
        return "custom"
    cmd = argv[0]
    if cmd == "scan":
        return "preset" if "--preset" in argv else "spec"
    if cmd in ("backtest", "validate", "describe"):
        return cmd
    if cmd == "refresh" and len(argv) > 1:
        return "daily" if argv[1] == "daily" else "refresh"
    return "custom"


def _opt(argv: list, flag: str) -> str:
    try:
        return argv[argv.index(flag) + 1]
    except (ValueError, IndexError):
        return ""


def build_argv(kind: str, *, preset="", path="", out="", allow_writes=False,
               custom="", styled=False, target="", mode="", no_sweeps=False,
               allow_bulk=False, prompt=True) -> list:
    """The CLI command a form describes (checked later by jobs.normalize_argv)."""
    if kind in ("daily", "refresh"):
        argv = ["refresh", "daily" if kind == "daily" else (target or "ohlcv")]
        if kind == "refresh" and mode:
            argv += ["--mode", mode]
        if kind == "daily" and no_sweeps:
            argv.append("--no-sweeps")
        if allow_bulk and argv[1] in ("daily", "earnings"):
            argv.append("--allow-bulk")
        if not prompt:
            argv.append("--no-prompt")
        return argv
    if kind == "preset":
        argv = ["scan", "--preset", preset]
    elif kind == "spec":
        argv = ["scan", "--spec", path]
    elif kind == "backtest":
        argv = ["backtest", "--config", path]
    elif kind == "validate":
        argv = ["validate", "--spec", path]
    elif kind == "describe":
        argv = ["describe"]
    else:
        try:
            return [t.strip('"') for t in shlex.split(custom, posix=False)]
        except ValueError:
            return custom.split()
    if out and kind != "validate":
        argv += ["--out", out]
    if allow_writes and kind in ("preset", "spec"):
        argv.append("--allow-writes")
    if styled and kind in ("preset", "spec"):
        argv.append("--styled")
    return argv


class JobEntryDialog(QDialog):
    """Add / Edit one background job."""

    def __init__(self, presets: list, job: Optional[jobs.Job] = None, parent=None,
                 others: Optional[list] = None):
        super().__init__(parent)
        self.setWindowTitle("Edit Background Job" if job else "Add Background Job")
        self.setModal(True)
        self.setMinimumWidth(620)
        self._orig = job
        lay = QVBoxLayout(self)
        form = QFormLayout()

        self.edit_name = QLineEdit()
        self.edit_name.setPlaceholderText("e.g. Evening breakout sweep (shown in the toast)")
        form.addRow("Name:", self.edit_name)

        self.combo_kind = QComboBox()
        for key, label in KINDS:
            self.combo_kind.addItem(label, key)
        form.addRow("Runs:", self.combo_kind)

        self.combo_preset = QComboBox()
        self.combo_preset.addItems(presets)
        self.combo_preset.setMinimumWidth(260)
        form.addRow("Preset:", self.combo_preset)

        self.edit_path = QLineEdit()
        btn_path = QPushButton("Browse…")
        btn_path.clicked.connect(self._browse_path)
        row_path = QHBoxLayout()
        row_path.addWidget(self.edit_path)
        row_path.addWidget(btn_path)
        self._path_row = QWidget()
        self._path_row.setLayout(row_path)
        row_path.setContentsMargins(0, 0, 0, 0)
        form.addRow("File:", self._path_row)

        self.edit_out = QLineEdit()
        btn_out = QPushButton("Browse…")
        btn_out.clicked.connect(self._browse_out)
        row_out = QHBoxLayout()
        row_out.addWidget(self.edit_out)
        row_out.addWidget(btn_out)
        row_out.setContentsMargins(0, 0, 0, 0)
        self._out_row = QWidget()
        self._out_row.setLayout(row_out)
        form.addRow("Output:", self._out_row)

        self.chk_writes = QCheckBox(
            "Allow writes (refresh estimate revisions for passers; refused while "
            "the app is open)")
        form.addRow("", self.chk_writes)

        self.chk_styled = QCheckBox(
            "Also save an in-app file (the Runs tab opens it styled, like the scanner)")
        self.chk_styled.setToolTip(
            "Writes <results>.tsfh.parquet beside the results: every column, including the "
            "hidden ones behind red-on-fail cells, match colours and Chg (9.2.0).")
        form.addRow("", self.chk_styled)

        # 9.4.0: data refreshes.
        from .. import refresh as _refresh
        self.combo_target = QComboBox()
        for name, tgt in _refresh.TARGETS.items():
            if name != "daily":
                self.combo_target.addItem(f"{name} - {tgt.help}", name)
        form.addRow("Refresh:", self.combo_target)
        self.combo_mode = QComboBox()
        form.addRow("Mode:", self.combo_mode)
        self.chk_no_sweeps = QCheckBox(
            "Leave out the weekly Finviz sweep (attributes, estimate revisions and new "
            "quarters, ~11 h, run when due)")
        form.addRow("", self.chk_no_sweeps)
        self.chk_bulk = QCheckBox(
            "Run a bulk-sized earnings refresh (over 1,000 tickers) instead of skipping it")
        form.addRow("", self.chk_bulk)
        # 9.4.1: the start-time choice (app closed): minimized, open, or cancel.
        self.chk_prompt = QCheckBox(
            f"Ask at the start: minimized, open the app, or cancel (runs minimized after "
            f"{jobs.PROMPT_SECONDS} s)")
        self.chk_prompt.setChecked(True)
        form.addRow("", self.chk_prompt)

        self.edit_custom = QLineEdit()
        self.edit_custom.setPlaceholderText(
            'e.g. scan --spec "C:\\specs\\momo.json" --out "C:\\results\\momo.xlsx"')
        form.addRow("Command:", self.edit_custom)

        # 9.5.0: at a time, or after another job. `others` = the names this job
        # may follow (not itself, nor a job that already follows it).
        self.combo_when = QComboBox()
        self.combo_when.addItem("At a set time", "time")
        others = list(others or [])
        if others or (job is not None and job.after):
            self.combo_when.addItem("After another job has finished", "after")
        else:
            self.combo_when.setToolTip("Add another job first to run one after it.")
        form.addRow("When:", self.combo_when)
        self.combo_after = QComboBox()
        self.combo_after.addItems(others)
        self.combo_after.setToolTip(
            "Starts when all of that job has ended (a daily refresh's weekly Finviz "
            "sweeps too).\nSkipped, with a note in the toast, when it failed or was "
            "stopped; warnings don't count.")
        form.addRow("After:", self.combo_after)

        self.time_edit = QTimeEdit()
        self.time_edit.setDisplayFormat("HH:mm")
        self.time_edit.setTime(QTime(17, 30))
        form.addRow("Time (local):", self.time_edit)

        # 10.0.1: a random start. `_within` = the job's own one; None = untouched,
        # so the default of what the job runs (45 minutes for a refresh, else 0).
        self._within: Optional[int] = None
        self.spin_within = QSpinBox()
        self.spin_within.setRange(0, jobs.MAX_START_WINDOW_MIN)
        self.spin_within.setSingleStep(15)
        self.spin_within.setSuffix(" min")
        self.spin_within.setSpecialValueText("off: exactly on time")
        self.spin_within.setToolTip(
            "Start at a random moment in this many minutes after the time, a different one\n"
            "each time, so no web site is asked at the same minute every night.\n"
            "0 = start exactly on time.")
        self.window_label = QLabel()
        row_within = QHBoxLayout()
        row_within.setContentsMargins(0, 0, 0, 0)
        row_within.addWidget(self.spin_within)
        row_within.addWidget(self.window_label, 1)
        self._within_row = QWidget()
        self._within_row.setLayout(row_within)
        form.addRow("Random start within:", self._within_row)

        days = QHBoxLayout()
        self.day_checks = []
        for i, name in enumerate(jobs.DAY_LABELS):
            chk = QCheckBox(name)
            chk.setChecked(i < 5)
            self.day_checks.append(chk)
            days.addWidget(chk)
        days.addStretch()
        days.setContentsMargins(0, 0, 0, 0)
        self._days_row = QWidget()
        self._days_row.setLayout(days)
        form.addRow("Days:", self._days_row)

        self.chk_enabled = QCheckBox("Enabled")
        self.chk_enabled.setChecked(True)
        form.addRow("", self.chk_enabled)
        lay.addLayout(form)

        self.timing = QLabel()                  # 9.4.0: a price update at a bad time
        self.timing.setWordWrap(True)
        self.timing.setStyleSheet("color: #ff9800; font-size: 11px;")
        lay.addWidget(self.timing)

        self.preview = QLabel()
        self.preview.setWordWrap(True)
        self.preview.setTextInteractionFlags(Qt.TextInteractionFlag.TextSelectableByMouse)
        self.preview.setStyleSheet("color: #9e9e9e; font-size: 11px;")
        lay.addWidget(self.preview)

        buttons = QDialogButtonBox(QDialogButtonBox.StandardButton.Ok
                                   | QDialogButtonBox.StandardButton.Cancel)
        buttons.accepted.connect(self._on_accept)
        buttons.rejected.connect(self.reject)
        lay.addWidget(buttons)
        self._form = form

        if job is not None:
            self._load(job)
        for w in (self.edit_name, self.edit_path, self.edit_out, self.edit_custom):
            w.textChanged.connect(self._refresh)
        self.combo_kind.currentIndexChanged.connect(self._refresh)
        self.combo_preset.currentIndexChanged.connect(self._refresh)
        self.combo_when.currentIndexChanged.connect(self._refresh)
        self.chk_writes.toggled.connect(self._refresh)
        self.chk_styled.toggled.connect(self._refresh)
        self.combo_target.currentIndexChanged.connect(self._on_target)
        self.combo_mode.currentIndexChanged.connect(self._refresh)
        self.chk_no_sweeps.toggled.connect(self._refresh)
        self.chk_bulk.toggled.connect(self._refresh)
        self.chk_prompt.toggled.connect(self._refresh)
        self.time_edit.timeChanged.connect(self._refresh)
        self.spin_within.valueChanged.connect(self._on_within)
        for chk in self.day_checks:
            chk.toggled.connect(self._refresh)
        self._on_target()

    # ── state ────────────────────────────────────────────────────────────

    def _load(self, job: jobs.Job):
        self.edit_name.setText(job.name)
        kind = kind_of(job.argv)
        self.combo_kind.setCurrentIndex([k for k, _l in KINDS].index(kind))
        if kind == "custom":
            self.edit_custom.setText(job.command_line())
        elif kind in ("daily", "refresh"):
            if kind == "refresh":
                i = self.combo_target.findData(job.argv[1])
                if i >= 0:
                    self.combo_target.setCurrentIndex(i)
                self._fill_modes()
                mode = _opt(job.argv, "--mode")
                if mode and self.combo_mode.findData(mode) >= 0:
                    self.combo_mode.setCurrentIndex(self.combo_mode.findData(mode))
            self.chk_no_sweeps.setChecked("--no-sweeps" in job.argv)
            self.chk_bulk.setChecked("--allow-bulk" in job.argv)
            self.chk_prompt.setChecked("--no-prompt" not in job.argv)
        else:
            preset = _opt(job.argv, "--preset")
            if preset:
                if self.combo_preset.findText(preset) < 0:
                    self.combo_preset.insertItem(0, preset)
                self.combo_preset.setCurrentText(preset)
            self.edit_path.setText(_opt(job.argv, "--spec") or _opt(job.argv, "--config"))
            self.edit_out.setText(_opt(job.argv, "--out"))
            self.chk_writes.setChecked("--allow-writes" in job.argv)
            self.chk_styled.setChecked("--styled" in job.argv)
        hh, mm = (int(x) for x in job.time.split(":"))
        self.time_edit.setTime(QTime(hh, mm))
        self._within = job.within
        for i, chk in enumerate(self.day_checks):
            chk.setChecked(i in job.days)
        self.chk_enabled.setChecked(job.enabled)
        if job.after:
            if self.combo_after.findText(job.after) < 0:      # a job that is gone
                self.combo_after.insertItem(0, job.after)
            self.combo_after.setCurrentText(job.after)
            self.combo_when.setCurrentIndex(self.combo_when.findData("after"))

    def after(self) -> str:
        """The job this one runs after, or "" for a set time."""
        return self.combo_after.currentText() if self.combo_when.currentData() == "after" else ""

    def kind(self) -> str:
        return self.combo_kind.currentData()

    def argv(self) -> list:
        return build_argv(self.kind(), preset=self.combo_preset.currentText().strip(),
                          path=self.edit_path.text().strip(),
                          out=self.edit_out.text().strip(),
                          allow_writes=self.chk_writes.isChecked(),
                          custom=self.edit_custom.text().strip(),
                          styled=self.chk_styled.isChecked(),
                          target=self.combo_target.currentData() or "",
                          mode=self.combo_mode.currentData() or "",
                          no_sweeps=self.chk_no_sweeps.isChecked(),
                          allow_bulk=self.chk_bulk.isChecked(),
                          prompt=self.chk_prompt.isChecked())

    def days(self) -> list:
        return [i for i, c in enumerate(self.day_checks) if c.isChecked()]

    def at(self) -> str:
        t = self.time_edit.time()
        return f"{t.hour():02d}:{t.minute():02d}"

    def within(self) -> Optional[int]:
        """The random start in minutes; None = never touched, the default."""
        return self._within

    def _on_within(self, minutes: int):
        self._within = minutes
        self._refresh()

    def _show_window(self):
        minutes = jobs.default_window(self.argv()) if self._within is None else self._within
        self.spin_within.blockSignals(True)
        self.spin_within.setValue(minutes)
        self.spin_within.blockSignals(False)
        ends = jobs.window_text(self.at(), minutes).split("-")
        self.window_label.setText(
            f"between {ends[0]} and {ends[1]}, a different moment each time" if minutes else "")

    def _fill_modes(self):
        from .. import refresh as _refresh
        tgt = _refresh.TARGETS.get(self.combo_target.currentData() or "")
        keep = self.combo_mode.currentData()     # a loaded job's mode survives a refill
        self.combo_mode.blockSignals(True)
        self.combo_mode.clear()
        for m in (tgt.modes if tgt else ()):
            self.combo_mode.addItem(m, m)
        if keep and self.combo_mode.findData(keep) >= 0:
            self.combo_mode.setCurrentIndex(self.combo_mode.findData(keep))
        self.combo_mode.blockSignals(False)

    def _on_target(self):
        self._fill_modes()
        self._refresh()

    def _refresh(self):
        k = self.kind()
        refresh_rows = {"daily": (self.chk_no_sweeps, self.chk_bulk, self.chk_prompt),
                        "refresh": (self.combo_target, self.combo_mode, self.chk_prompt)
                        + ((self.chk_bulk,) if self.combo_target.currentData() == "earnings" else ())}
        show = {
            "preset": (self.combo_preset, self._out_row, self.chk_writes, self.chk_styled),
            "spec": (self._path_row, self._out_row, self.chk_writes, self.chk_styled),
            "backtest": (self._path_row, self._out_row),
            "validate": (self._path_row,),
            "describe": (self._out_row,),
            "custom": (self.edit_custom,),
        }.get(k, refresh_rows.get(k, ()))
        if k == "refresh" and self.combo_mode.count() == 0:
            show = tuple(w for w in show if w is not self.combo_mode)
        for w in (self.combo_preset, self._path_row, self._out_row, self.chk_writes,
                  self.chk_styled, self.edit_custom, self.combo_target, self.combo_mode,
                  self.chk_no_sweeps, self.chk_bulk, self.chk_prompt):
            self._form.setRowVisible(w, w in show)
        after = bool(self.after())
        self._form.setRowVisible(self.combo_after, after)
        self._form.setRowVisible(self.time_edit, not after)
        self._form.setRowVisible(self._within_row, not after)
        self._show_window()
        self._form.setRowVisible(self._days_row, not after)
        if after:                                  # it is never asked about
            self._form.setRowVisible(self.chk_prompt, False)
        try:
            notes = [] if after else jobs.timing_warnings(self.at(), self.days(), self.argv(),
                                                          within=self.within())
        except jobs.JobError:
            notes = []
        self.timing.setText("\n".join(f"Note: {n}" for n in notes))
        self.timing.setVisible(bool(notes))
        name = self.edit_name.text().strip() or "job"
        self.edit_out.setPlaceholderText({
            "preset": str(jobs.default_results_dir() / f"{jobs.slug(name)}.csv"),
            "spec": "the spec's output.path, or <spec>_results.csv beside it",
            "backtest": "the config's output folder",
            "describe": "none: the list goes to the run's record",
        }.get(k, ""))
        self.preview.setText("Runs: Trade_Scanner_CLI "
                             + subprocess.list2cmdline(self.argv()))

    # ── browse ───────────────────────────────────────────────────────────

    def _browse_path(self):
        what = "Backtest config" if self.kind() == "backtest" else "Run spec"
        p, _ = QFileDialog.getOpenFileName(self, what, self.edit_path.text(),
                                           "JSON (*.json);;All files (*)")
        if p:
            self.edit_path.setText(str(Path(p)))

    def _browse_out(self):
        if self.kind() == "backtest":
            p = QFileDialog.getExistingDirectory(self, "Backtest output folder",
                                                 self.edit_out.text())
        else:
            p, _ = QFileDialog.getSaveFileName(
                self, "Results file", self.edit_out.text(),
                "CSV (*.csv);;Excel (*.xlsx);;Parquet (*.parquet);;JSON (*.json)")
        if p:
            self.edit_out.setText(str(Path(p)))

    def _on_accept(self):
        if not self.after() and not self.days():
            QMessageBox.warning(self, "Background Job", "Please check at least one day.")
            return
        self.accept()


class BackgroundJobsTab(QWidget):
    _COLS = ("Enabled", "Name", "Runs", "Time", "Days", "Next run", "Last run")

    def __init__(self, parent=None):
        super().__init__(parent)
        lay = QVBoxLayout(self)
        intro = QLabel(
            "Background jobs run through Windows Task Scheduler at the set time on "
            "the checked days, or one after another (9.5.0: a scan when the daily refresh "
            "has finished), <b>whether or not the app is open</b> (while you are "
            "logged on). Anything the command line can run can be scheduled: a "
            "preset or spec scan, a data refresh, a backtest, validate, describe. "
            "A <b>data refresh runs in the app</b> (10.0.0): it opens the app minimized "
            "if it is closed, and leaves it open. A job can have a <b>random start</b> "
            "(10.0.1): a different moment each time, within the minutes you set, so no site "
            "is asked at the same minute every night. A refresh has "
            f"{jobs.REFRESH_START_SPREAD_MIN} minutes unless you change it. Each run shows a toast and keeps a record. The same jobs are managed by "
            "<code>Trade_Scanner_CLI schedule</code>.")
        intro.setWordWrap(True)
        lay.addWidget(intro)
        self.table = QTableWidget(0, len(self._COLS))
        self.table.setHorizontalHeaderLabels(list(self._COLS))
        self.table.setSelectionBehavior(QTableWidget.SelectionBehavior.SelectRows)
        self.table.setSelectionMode(QTableWidget.SelectionMode.SingleSelection)
        self.table.verticalHeader().setVisible(False)
        self.table.setWordWrap(False)              # full text is in each tooltip
        hdr = self.table.horizontalHeader()
        hdr.setSectionResizeMode(QHeaderView.ResizeMode.ResizeToContents)
        hdr.setSectionResizeMode(1, QHeaderView.ResizeMode.Interactive)
        hdr.setSectionResizeMode(2, QHeaderView.ResizeMode.Stretch)
        hdr.setSectionResizeMode(6, QHeaderView.ResizeMode.Interactive)
        self.table.setColumnWidth(1, 170)
        self.table.setColumnWidth(6, 230)
        self.table.itemChanged.connect(self._on_item_changed)
        self.table.doubleClicked.connect(lambda _i: self._on_edit())
        lay.addWidget(self.table)
        self.status = QLabel()
        self.status.setWordWrap(True)
        self.status.setStyleSheet("color: #9e9e9e; font-size: 11px;")
        lay.addWidget(self.status)
        row = QHBoxLayout()
        for text, slot in (("Add…", self._on_add), ("Edit…", self._on_edit),
                           ("Remove", self._on_remove), ("Run now", self._on_run),
                           ("Open last log", self._on_open_log),
                           ("Show progress…", self._on_progress),
                           ("Refresh", self.reload)):
            b = QPushButton(text)
            b.clicked.connect(slot)
            row.addWidget(b)
        row.addStretch()
        lay.addLayout(row)
        self.rows: list = []
        self.reload()
        # 9.5.0: "Running now" in the Last run column, while the tab is on screen.
        self._live: dict = {}
        self._timer = QTimer(self)
        self._timer.setInterval(RUNNING_POLL_MS)
        self._timer.timeout.connect(self._poll_running)

    def showEvent(self, event):
        super().showEvent(event)
        self._poll_running()
        self._timer.start()

    def hideEvent(self, event):
        self._timer.stop()
        super().hideEvent(event)

    def _poll_running(self):
        """Update the running jobs' cells; a job that just ended reloads the
        table (its record is the new last run)."""
        try:
            live = jobs.running_now()
        except Exception as exc:                  # noqa: BLE001
            log.debug("running jobs not read: %s", exc)
            return
        ended = set(self._live) - set(live)
        self._live = live
        if ended:
            self.reload()
            return
        self.table.blockSignals(True)
        try:
            for r, row in enumerate(self.rows):
                if row["name"].lower() in live and self.table.item(r, 6) is not None:
                    self._show_running(self.table.item(r, 6), live[row["name"].lower()])
        finally:
            self.table.blockSignals(False)

    @staticmethod
    def _show_running(item: QTableWidgetItem, what: str) -> None:
        text = f"Running now: {what}"
        item.setText(text)
        item.setToolTip(text)
        item.setForeground(QColor(theme.ACCENT_HOVER))

    def _on_progress(self):
        """The progress window, on screen (its own process; one per data folder)."""
        if not jobs.running_now():
            self.status.setText("No background job is running.")
            return
        self._call(jobs.launch_progress_window, show=True)

    # ── helpers ──────────────────────────────────────────────────────────

    def _call(self, fn, *a, **k):
        """Run a jobs operation with a wait cursor; show a refusal and return
        None instead of raising."""
        err = None
        QApplication.setOverrideCursor(Qt.CursorShape.WaitCursor)
        try:
            return fn(*a, **k)
        except jobs.JobError as exc:
            err = "\n".join(exc.errors)
        except Exception as exc:                  # noqa: BLE001
            log.error("background jobs: %s", exc, exc_info=True)
            err = f"{type(exc).__name__}: {exc}"
        finally:
            QApplication.restoreOverrideCursor()
            if err:
                QMessageBox.warning(self, "Background Jobs", err)
        return None

    def reload(self):
        rows = self._call(jobs.status)
        self.rows = rows if rows is not None else []
        self.table.blockSignals(True)
        try:
            self.table.setRowCount(len(self.rows))
            for r, row in enumerate(self.rows):
                chk = QTableWidgetItem()
                chk.setFlags(Qt.ItemFlag.ItemIsUserCheckable | Qt.ItemFlag.ItemIsEnabled
                             | Qt.ItemFlag.ItemIsSelectable)
                chk.setCheckState(Qt.CheckState.Checked if row["enabled"]
                                  else Qt.CheckState.Unchecked)
                self.table.setItem(r, 0, chk)
                last = row.get("last_run") or {}
                last_text = (f"{(last.get('started') or '').replace('T', ' ')[:16]}  "
                             f"{last.get('summary', '')}" if last else "not run yet")
                nxt = jobs.next_text(row)
                if row.get("registered") is False:
                    nxt = "task missing - Refresh re-registers"
                cells = (row["name"], row["command"],
                         f"after {row['after']}" if row.get("after") else row["window"],
                         row["days"] or "-", nxt, last_text)
                for c, text in enumerate(cells, start=1):
                    item = QTableWidgetItem(text)
                    item.setFlags(Qt.ItemFlag.ItemIsEnabled | Qt.ItemFlag.ItemIsSelectable)
                    item.setToolTip(text)
                    if c == 6 and row.get("running"):
                        self._show_running(item, row["running"])
                    self.table.setItem(r, c, item)
        finally:
            self.table.blockSignals(False)
        missing = [r["name"] for r in self.rows if r.get("registered") is False]
        self.status.setText(
            f"{len(self.rows)} job(s). Records: {jobs.runs_root()}"
            + (f"  ·  Task missing for: {', '.join(missing)}" if missing else ""))

    def _selected(self) -> Optional[dict]:
        sel = self.table.selectionModel().selectedRows()
        return self.rows[sel[0].row()] if sel and sel[0].row() < len(self.rows) else None

    def _presets(self) -> list:
        try:
            return sorted(p.stem for p in (Path(config.DATA_DIR) / "presets").glob("*.json"))
        except OSError:
            return []

    @staticmethod
    def _others(job: Optional[jobs.Job]) -> list:
        """The jobs `job` (None = a new one) may run after."""
        try:
            every = jobs.load_jobs()
        except jobs.JobError:
            return []
        out = []
        for j in every:
            try:
                if job is not None:
                    jobs.check_after(every, j.name, name=job.name,
                                     old=jobs.find(every, job.name))
                out.append(j.name)
            except jobs.JobError:
                continue
        return out

    # ── actions ──────────────────────────────────────────────────────────

    def _edit(self, job: Optional[jobs.Job]):
        dlg = JobEntryDialog(self._presets(), job=job, parent=self, others=self._others(job))
        while dlg.exec() == QDialog.DialogCode.Accepted:
            done = self._call(jobs.add_job, dlg.edit_name.text(), dlg.argv(),
                              at=dlg.at(), days=dlg.days(), after=dlg.after(),
                              within=dlg.within(),
                              enabled=dlg.chk_enabled.isChecked(),
                              replace=job.name if job else None)
            if done is not None:
                break                    # else: the refusal was shown; edit again
        self.reload()

    def _on_add(self):
        self._edit(None)

    def _on_edit(self):
        row = self._selected()
        if row is None:
            return
        job = jobs.find(self._call(jobs.load_jobs) or [], row["name"])
        if job is not None:
            self._edit(job)

    def _on_remove(self):
        row = self._selected()
        if row is None:
            return
        if QMessageBox.question(
                self, "Remove Background Job",
                f"Remove '{row['name']}' and its Task Scheduler task?\n\n"
                f"Its run records stay in {jobs.runs_dir(row['name'])}.") \
                != QMessageBox.StandardButton.Yes:
            return
        self._call(jobs.remove_job, row["name"])
        self.reload()

    def _on_run(self):
        row = self._selected()
        if row is None:
            return
        if self._call(jobs.run_now, row["name"]) is not None:
            self.status.setText(f"Started '{row['name']}' through Task Scheduler: a toast "
                                f"shows when it finishes. Last run shows how far it is.")

    def _on_open_log(self):
        row = self._selected()
        last = (row or {}).get("last_run") or {}
        if not last.get("log"):
            return
        QDesktopServices.openUrl(QUrl.fromLocalFile(last["log"]))

    def _on_item_changed(self, item: QTableWidgetItem):
        if item.column() != 0 or not (0 <= item.row() < len(self.rows)):
            return
        on = item.checkState() == Qt.CheckState.Checked
        self._call(jobs.set_enabled, self.rows[item.row()]["name"], on)
        self.reload()
