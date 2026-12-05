"""The Runs tab beside Results (9.2.0): find and open past runs and outputs.

Lists what `runs_index.discover` finds in the app's run folder, every
background job's output folder and any folder you add. Search by name, folder
or ticker (every run whose report lists it). Opening:

* an in-app run file → the normal results table, styled, with the
  "Viewing a saved run" banner (gui/run_view.py);
* a backtest folder → its summary.md rendered (the Scorecard tables), with
  buttons for the signals table, summary.xlsx and the folder;
* a results file (csv / xlsx / parquet / json) → a sortable table here;
* a run report → a readable page (each period's funnel, notes, settings);
* Markdown → rendered; logs / text / other JSON → text.

The files themselves are never changed here. ☆ Keep and Delete apply only to
the app's own saved runs (app_runs\\).
"""
from __future__ import annotations

import json
import logging
import os
from pathlib import Path
from typing import Optional

import pandas as pd
from PyQt6.QtCore import QAbstractTableModel, QModelIndex, QSortFilterProxyModel, Qt, QUrl
from PyQt6.QtGui import QDesktopServices
from PyQt6.QtWidgets import (
    QAbstractItemView, QApplication, QComboBox, QFileDialog, QHBoxLayout, QHeaderView,
    QLabel, QLineEdit, QListWidget, QListWidgetItem, QMessageBox, QPlainTextEdit,
    QPushButton, QSplitter, QStackedWidget, QTableView, QTableWidget, QTableWidgetItem,
    QTextBrowser, QVBoxLayout, QWidget,
)

from .. import runs_index
from . import app_runs

log = logging.getLogger("scanner.gui")

FOLDERS_KEY = "runs/folders"
KIND_LABELS = {"styled": "Saved run", "backtest": "Backtest", "results": "Results",
               "report": "Report", "markdown": "Markdown", "text": "Text"}
FILTERS = (("All", None), ("Saved runs", {"styled"}), ("Results", {"results", "report"}),
           ("Backtests", {"backtest"}), ("Other files", {"markdown", "text"}))
SOURCE_LABELS = {"window": "App", "command": "Command tab", "scheduled": "In-app schedule",
                 "job": "Background job", "cli": "Command line", "backtest": ""}
MD_STYLE = ("body { font-size: 12px; } table { border-collapse: collapse; margin: 4px 0; } "
            "th, td { border: 1px solid #5a5a5a; padding: 2px 8px; } "
            "th { background: #333a44; } code { font-family: Consolas; }")
MAX_TABLE_ROWS = 50_000
MAX_TEXT_BYTES = 2_000_000


class FrameModel(QAbstractTableModel):
    """A read-only, sortable view of a DataFrame."""

    def __init__(self, df: pd.DataFrame, parent=None):
        super().__init__(parent)
        self.df = df

    def rowCount(self, parent=QModelIndex()):
        return 0 if parent.isValid() else len(self.df)

    def columnCount(self, parent=QModelIndex()):
        return 0 if parent.isValid() else len(self.df.columns)

    def data(self, index, role=Qt.ItemDataRole.DisplayRole):
        if not index.isValid():
            return None
        v = self.df.iat[index.row(), index.column()]
        if role == Qt.ItemDataRole.DisplayRole:
            if v is None or (isinstance(v, float) and pd.isna(v)):
                return ""
            if isinstance(v, float):
                return f"{v:,.4f}".rstrip("0").rstrip(".")
            return str(v)
        if role == Qt.ItemDataRole.UserRole:
            return None if (isinstance(v, float) and pd.isna(v)) else (
                v if isinstance(v, (int, float)) else str(v))
        return None

    def headerData(self, section, orientation, role=Qt.ItemDataRole.DisplayRole):
        if role != Qt.ItemDataRole.DisplayRole:
            return None
        if orientation == Qt.Orientation.Horizontal:
            return str(self.df.columns[section])
        return str(section + 1)


def read_table(path: Path, sheet=None) -> tuple:
    """(frame, sheet names) for a results file; xlsx reads one sheet."""
    ext = path.suffix.lower()
    if ext == ".csv":
        return pd.read_csv(path, nrows=MAX_TABLE_ROWS), []
    if ext == ".parquet":
        return pd.read_parquet(path).head(MAX_TABLE_ROWS), []
    if ext == ".xlsx":
        sheets = pd.ExcelFile(path).sheet_names
        return pd.read_excel(path, sheet_name=sheet or sheets[0], nrows=MAX_TABLE_ROWS), sheets
    if ext == ".json":
        return pd.read_json(path).head(MAX_TABLE_ROWS), []
    raise ValueError(f"not a table: {path.name}")


def report_markdown(rep: dict, title: str) -> str:
    """A readable page for a run report."""
    lines = [f"# {title}", ""]
    store = rep.get("store") or {}
    lines.append(f"**Kind:** {rep.get('kind', 'scan')} · **started:** {rep.get('started', '?')}"
                 f" · **newest data:** {store.get('newest_ohlcv_date', '?')}"
                 + (f" · **base preset:** {rep['base_preset']}" if rep.get("base_preset") else ""))
    lines.append("")
    for p in rep.get("periods") or []:
        lines.append(f"## {p.get('label')}: {p.get('rows', 0)} result(s)"
                     + (f" ({len(p['new'])} new)" if isinstance(p.get("new"), list) else ""))
        if p.get("start") or p.get("end"):
            lines.append(f"{p.get('start')} → {p.get('end')}")
        funnel = p.get("funnel") or []
        if funnel:
            lines += ["", "| Stage | Before | Passed |", "|---|---:|---:|"]
            lines += [f"| {f.get('stage')} | {f.get('before')} | {f.get('passed')} |" for f in funnel]
        for n in p.get("notes") or []:
            lines.append(f"- {n}")
        lines.append("")
    for key, head in (("warnings", "Warnings"), ("notes", "Notes")):
        if rep.get(key):
            lines += [f"## {head}", ""] + [f"- {x}" for x in rep[key]] + [""]
    if rep.get("outputs"):
        lines += ["## Files", ""] + [f"- {k}: `{v}`" for k, v in rep["outputs"].items()] + [""]
    if rep.get("resolved") is not None:
        lines += ["## Settings (as a run spec)", "", "```json",
                  json.dumps(rep["resolved"], indent=1)[:20000], "```"]
    return "\n".join(lines)


class RunsTab(QWidget):
    def __init__(self, win, parent=None):
        super().__init__(parent)
        self.win = win
        self.entries: list = []
        self.shown: list = []
        self._current: Optional[runs_index.Entry] = None
        lay = QVBoxLayout(self)
        lay.setContentsMargins(4, 4, 4, 4)

        top = QHBoxLayout()
        self.search = QLineEdit()
        self.search.setPlaceholderText("Search names, folders or a ticker (every run it appeared in)…")
        self.search.setClearButtonEnabled(True)
        self.search.textChanged.connect(self.refilter)
        top.addWidget(self.search, 1)
        self.kind = QComboBox()
        for label, _kinds in FILTERS:
            self.kind.addItem(label)
        self.kind.currentIndexChanged.connect(self.refilter)
        top.addWidget(self.kind)
        for text, slot in (("Refresh", self.reload), ("Add folder…", self.add_folder),
                           ("Remove folder", self.remove_folder)):
            b = QPushButton(text)
            b.clicked.connect(slot)
            top.addWidget(b)
        lay.addLayout(top)

        split = QSplitter(Qt.Orientation.Vertical)
        upper = QSplitter(Qt.Orientation.Horizontal)
        self.folders = QListWidget()
        self.folders.setMaximumWidth(260)
        self.folders.currentRowChanged.connect(lambda _r: self.refilter())
        upper.addWidget(self.folders)
        mid = QWidget()
        mv = QVBoxLayout(mid)
        mv.setContentsMargins(0, 0, 0, 0)
        self.table = QTableWidget(0, 7)
        self.table.setHorizontalHeaderLabels(["☆", "When", "Name", "Kind", "Source", "Results",
                                              "Folder"])
        self.table.setSelectionBehavior(QAbstractItemView.SelectionBehavior.SelectRows)
        self.table.setSelectionMode(QAbstractItemView.SelectionMode.SingleSelection)
        self.table.setEditTriggers(QAbstractItemView.EditTrigger.NoEditTriggers)
        self.table.verticalHeader().setVisible(False)
        self.table.setWordWrap(False)
        hdr = self.table.horizontalHeader()
        hdr.setSectionResizeMode(QHeaderView.ResizeMode.ResizeToContents)
        hdr.setSectionResizeMode(2, QHeaderView.ResizeMode.Stretch)
        self.table.itemSelectionChanged.connect(self._on_select)
        self.table.doubleClicked.connect(lambda _i: self.open_current())
        mv.addWidget(self.table, 1)
        btns = QHBoxLayout()
        self.btn_open = QPushButton("Open")
        self.btn_open.clicked.connect(self.open_current)
        self.btn_folder = QPushButton("Open folder")
        self.btn_folder.clicked.connect(self.open_folder)
        self.btn_keep = QPushButton("☆ Keep")
        self.btn_keep.clicked.connect(self.toggle_keep)
        self.btn_delete = QPushButton("Delete")
        self.btn_delete.clicked.connect(self.delete_current)
        for b in (self.btn_open, self.btn_folder, self.btn_keep, self.btn_delete):
            btns.addWidget(b)
        btns.addStretch()
        self.status = QLabel()
        self.status.setStyleSheet("color: #9e9e9e; font-size: 11px;")
        btns.addWidget(self.status)
        mv.addLayout(btns)
        upper.addWidget(mid)
        upper.setStretchFactor(1, 1)
        split.addWidget(upper)

        self.preview = QStackedWidget()
        self.hint = QLabel("Select a run to preview it. Saved runs open in the Results tab, "
                           "styled exactly as they were.")
        self.hint.setAlignment(Qt.AlignmentFlag.AlignCenter)
        self.preview.addWidget(self.hint)                          # 0
        page = QWidget()
        pv = QVBoxLayout(page)
        pv.setContentsMargins(0, 0, 0, 0)
        self.page_buttons = QHBoxLayout()
        pv.addLayout(self.page_buttons)
        self.browser = QTextBrowser()
        self.browser.setOpenExternalLinks(True)
        self.browser.document().setDefaultStyleSheet(MD_STYLE)
        pv.addWidget(self.browser, 1)
        self.preview.addWidget(page)                               # 1
        tpage = QWidget()
        tv = QVBoxLayout(tpage)
        tv.setContentsMargins(0, 0, 0, 0)
        trow = QHBoxLayout()
        self.sheet = QComboBox()
        self.sheet.currentTextChanged.connect(self._on_sheet)
        trow.addWidget(QLabel("Sheet:"))
        trow.addWidget(self.sheet)
        self.table_note = QLabel()
        self.table_note.setStyleSheet("color: #9e9e9e; font-size: 11px;")
        trow.addWidget(self.table_note, 1)
        tv.addLayout(trow)
        self.grid = QTableView()
        self.grid.setSortingEnabled(True)
        self.grid.verticalHeader().setVisible(False)
        tv.addWidget(self.grid, 1)
        self.preview.addWidget(tpage)                              # 2
        self.text = QPlainTextEdit()
        self.text.setReadOnly(True)
        self.preview.addWidget(self.text)                          # 3
        split.addWidget(self.preview)
        split.setSizes([320, 360])
        lay.addWidget(split, 1)
        self.reload()

    # ── folders ──────────────────────────────────────────────────────────

    def _user_folders(self) -> list:
        try:
            v = self.win._qsettings().value(FOLDERS_KEY, [])
            return [str(x) for x in (v if isinstance(v, list) else [v] if v else [])]
        except Exception:                                 # noqa: BLE001
            return []

    def _set_user_folders(self, folders: list) -> None:
        self.win._qsettings().setValue(FOLDERS_KEY, list(folders))

    def all_folders(self) -> list:
        return runs_index.default_folders() + [Path(f) for f in self._user_folders()]

    def add_folder(self, path: Optional[str] = None) -> None:
        if path is None:
            path = QFileDialog.getExistingDirectory(self, "Add a folder to the Runs tab")
            if not path:
                return
        folders = self._user_folders()
        if str(Path(path)) not in folders:
            folders.append(str(Path(path)))
            self._set_user_folders(folders)
        self.reload()

    def remove_folder(self) -> None:
        item = self.folders.currentItem()
        path = item.data(Qt.ItemDataRole.UserRole) if item else None
        if not path or path not in self._user_folders():
            self.status.setText("Only folders you added can be removed.")
            return
        self._set_user_folders([f for f in self._user_folders() if f != path])
        self.reload()

    # ── listing ──────────────────────────────────────────────────────────

    def reload(self) -> None:
        QApplication.setOverrideCursor(Qt.CursorShape.WaitCursor)
        try:
            folders = self.all_folders()
            self.entries = runs_index.discover(folders)
            self._keep = app_runs.load_keep()
        finally:
            QApplication.restoreOverrideCursor()
        current = self.folders.currentItem().data(Qt.ItemDataRole.UserRole) \
            if self.folders.currentItem() else None
        self.folders.blockSignals(True)
        self.folders.clear()
        self.folders.addItem(QListWidgetItem("All folders"))
        user = set(self._user_folders())
        runs_dir = str(app_runs.app_runs_dir())
        for f in folders:
            label = ("App runs" if str(f) == runs_dir else
                     ("+ " if str(f) in user else "") + (f.name or str(f)))
            it = QListWidgetItem(label)
            it.setData(Qt.ItemDataRole.UserRole, str(f))
            it.setToolTip(str(f) + ("" if f.exists() else "  (not there yet)"))
            self.folders.addItem(it)
        row = next((i for i in range(self.folders.count())
                    if self.folders.item(i).data(Qt.ItemDataRole.UserRole) == current), 0)
        self.folders.setCurrentRow(row)
        self.folders.blockSignals(False)
        self.refilter()

    def refilter(self) -> None:
        q = self.search.text()
        kinds = FILTERS[self.kind.currentIndex()][1]
        item = self.folders.currentItem()
        folder = item.data(Qt.ItemDataRole.UserRole) if item else None
        self.shown = [e for e in self.entries
                      if (kinds is None or e.kind in kinds)
                      and (folder is None or str(e.folder) == folder)
                      and e.matches(q)]
        self.table.blockSignals(True)
        self.table.clearSelection()
        self.table.blockSignals(False)
        self.preview.setCurrentIndex(0)
        self.table.setRowCount(len(self.shown))
        for r, e in enumerate(self.shown):
            kept = e.kind == "styled" and e.path.name in getattr(self, "_keep", set())
            cells = ("★" if kept else "", e.when_text, e.name, KIND_LABELS.get(e.kind, e.kind),
                     SOURCE_LABELS.get(e.source, e.source), e.rows_text, str(e.folder))
            for c, text in enumerate(cells):
                it = QTableWidgetItem(text)
                it.setToolTip(str(e.path) if c in (2, 6) else text)
                self.table.setItem(r, c, it)
        self.status.setText(f"{len(self.shown)} of {len(self.entries)} item(s)")
        self._update_buttons()

    def _entry(self) -> Optional[runs_index.Entry]:
        rows = self.table.selectionModel().selectedRows()
        return self.shown[rows[0].row()] if rows and rows[0].row() < len(self.shown) else None

    def _is_app_run(self, e) -> bool:
        return e is not None and e.kind == "styled" and e.path.parent == app_runs.app_runs_dir()

    def _update_buttons(self) -> None:
        e = self._entry()
        self.btn_open.setEnabled(e is not None)
        self.btn_folder.setEnabled(e is not None)
        self.btn_keep.setEnabled(self._is_app_run(e))
        self.btn_delete.setEnabled(self._is_app_run(e))

    def select_path(self, path) -> bool:
        p = str(Path(path))
        self.search.clear()
        self.kind.setCurrentIndex(0)
        self.folders.setCurrentRow(0)
        for r, e in enumerate(self.shown):
            if p in (str(e.path), str(e.report)) or p in (str(x) for x in e.related):
                self.table.selectRow(r)
                return True
        return False

    # ── preview / open ───────────────────────────────────────────────────

    def _on_select(self) -> None:
        self._update_buttons()
        e = self._entry()
        self._current = e
        if e is None:
            self.preview.setCurrentIndex(0)
            return
        try:
            self._preview(e)
        except Exception as exc:                          # noqa: BLE001
            self._show_text(f"Could not preview {e.path.name}: {exc}")

    def _clear_page_buttons(self) -> None:
        while self.page_buttons.count():
            w = self.page_buttons.takeAt(0).widget()
            if w is not None:
                w.deleteLater()

    def _page_button(self, text, slot) -> None:
        b = QPushButton(text)
        b.clicked.connect(slot)
        self.page_buttons.addWidget(b)

    def _show_markdown(self, md: str) -> None:
        self.browser.setMarkdown(md)
        self.preview.setCurrentIndex(1)

    def _show_text(self, text: str) -> None:
        self.text.setPlainText(text)
        self.preview.setCurrentIndex(3)

    def _show_table(self, path: Path, sheet=None) -> None:
        df, sheets = read_table(path, sheet)
        self.sheet.blockSignals(True)
        self.sheet.clear()
        self.sheet.addItems(sheets)
        if sheet:
            self.sheet.setCurrentText(sheet)
        self.sheet.setEnabled(bool(sheets))
        self.sheet.blockSignals(False)
        proxy = QSortFilterProxyModel(self.grid)
        proxy.setSourceModel(FrameModel(df, self.grid))
        proxy.setSortRole(Qt.ItemDataRole.UserRole)
        self.grid.setModel(proxy)
        self.table_note.setText(f"{path.name}: {len(df):,} row(s) × {len(df.columns)} column(s)"
                                + (" (first 50,000)" if len(df) >= MAX_TABLE_ROWS else "")
                                + " · plain values (open a saved run for the scanner's styling)")
        self._table_path = path
        self.preview.setCurrentIndex(2)

    def _on_sheet(self, name: str) -> None:
        if name and getattr(self, "_table_path", None) is not None:
            self._show_table(self._table_path, name)

    def _preview(self, e) -> None:
        self._clear_page_buttons()
        if e.kind == "styled":
            from .. import runfile
            meta = runfile.read_run_meta(e.path) or {}
            rep = meta.get("report") or {}
            self._page_button("Open in the Results tab", lambda: self.win.open_saved_run(e.path))
            self._show_markdown(report_markdown(rep, f"Saved run: {e.name}")
                                if rep else f"# Saved run: {e.name}")
        elif e.kind == "backtest":
            d = e.path
            self._page_button("Signals table", lambda: self._show_table(d / "signals.csv"))
            self._page_button("Open summary.xlsx", lambda: self._launch(d / "summary.xlsx"))
            self._page_button("Open folder", lambda: self._launch(d))
            self._show_markdown((d / "summary.md").read_text(encoding="utf-8"))
        elif e.kind == "results":
            if e.report is not None:
                self._page_button("Report", lambda: self._show_report(e))
            self._show_table(e.path)
        elif e.kind == "report":
            self._show_report(e)
        elif e.kind == "markdown":
            self._show_markdown(e.path.read_text(encoding="utf-8", errors="replace"))
        else:
            data = e.path.read_bytes()[:MAX_TEXT_BYTES].decode("utf-8", "replace")
            if e.path.suffix.lower() == ".json":
                try:
                    data = json.dumps(json.loads(data), indent=2)
                except ValueError:
                    pass
            self._show_text(data)

    def _show_report(self, e) -> None:
        path = e.report or e.path
        rep = json.loads(path.read_text(encoding="utf-8"))
        self._show_markdown(report_markdown(rep, e.name))

    def open_current(self) -> None:
        e = self._entry()
        if e is None:
            return
        if e.kind == "styled":
            self.win.open_saved_run(e.path)
        else:
            self._preview(e)

    def _launch(self, path: Path) -> None:
        QDesktopServices.openUrl(QUrl.fromLocalFile(str(path)))

    def open_folder(self) -> None:
        e = self._entry()
        if e is not None:
            self._launch(e.path if e.path.is_dir() else e.path.parent)

    def toggle_keep(self) -> None:
        e = self._entry()
        if not self._is_app_run(e):
            return
        app_runs.set_keep(e.path, e.path.name not in self._keep)
        self._keep = app_runs.load_keep()
        row = self.table.currentRow()
        self.refilter()
        self.table.selectRow(row)

    def delete_current(self) -> None:
        e = self._entry()
        if not self._is_app_run(e):
            return
        if QMessageBox.question(self, "Delete saved run",
                                f"Delete the saved run '{e.name}' ({e.when_text})?\n\n"
                                f"{e.path}") != QMessageBox.StandardButton.Yes:
            return
        try:
            os.remove(e.path)
            if e.path.name in self._keep:
                app_runs.set_keep(e.path, False)
        except OSError as exc:
            QMessageBox.warning(self, "Delete saved run", str(exc))
        self.reload()
