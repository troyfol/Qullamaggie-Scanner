"""The list behind "Zacks: 142 not covered..." (10.0.1): tick the tickers that
belong on a source's own skip list. One tab per source.

Used by the finished-jobs window (its own process) and by the app
(Data > Not-Covered Tickers). What is in the list, and the writing, is
`trade_scanner_fh.not_covered`.
"""
from __future__ import annotations

import logging
from typing import Callable, Optional

from PyQt6.QtCore import Qt, pyqtSignal
from PyQt6.QtWidgets import (
    QAbstractItemView, QApplication, QDialog, QHBoxLayout, QHeaderView, QLabel,
    QMessageBox, QPushButton, QTableWidget, QTableWidgetItem, QTabWidget,
    QVBoxLayout, QWidget,
)

from .. import not_covered as nc
from . import theme

log = logging.getLogger("scanner.gui")

_ON_LIST = {"": "", nc.APPS: "added by the app", nc.YOURS: "added by you"}
_NAMED = 12                              # tickers a question names
# The theme leaves an empty tick box nearly as dark as the row behind it.
_TICK_BOXES = f"""
    QTableWidget::indicator {{
        width: 14px; height: 14px; border: 1px solid #999;
        border-radius: 2px; background: #3c3c3c;
    }}
    QTableWidget::indicator:checked {{
        background: {theme.ACCENT}; border: 1px solid #cfe3f7;
    }}
"""


def _names(tickers: list) -> str:
    return ", ".join(tickers[:_NAMED]) + (", ..." if len(tickers) > _NAMED else "")


class SourcePanel(QWidget):
    """One source: what it had nothing for, and the button that adds."""

    added = pyqtSignal(str, int)         # source, how many it put on the list

    def __init__(self, source: str, tickers: dict, *, add: Callable = nc.add,
                 rows: Callable = nc.rows, parent=None):
        super().__init__(parent)
        self.source = source
        self.tickers = dict(tickers)
        self._add, self._rows = add, rows
        self.rows: list = []
        lay = QVBoxLayout(self)
        self.lbl_note = QLabel()
        self.lbl_note.setWordWrap(True)
        lay.addWidget(self.lbl_note)
        self.table = QTableWidget(0, 4)
        prices = source == "ohlcv"
        self.table.setHorizontalHeaderLabels([
            "Ticker", f"What {nc.NAMES[source]} said" if not prices else "What happened",
            "Last price on file" if prices else "Last report on file", "On the list"])
        self.table.verticalHeader().setVisible(False)
        self.table.setSelectionBehavior(QAbstractItemView.SelectionBehavior.SelectRows)
        self.table.setEditTriggers(QAbstractItemView.EditTrigger.NoEditTriggers)
        self.table.setAlternatingRowColors(True)
        self.table.setStyleSheet(_TICK_BOXES)
        head = self.table.horizontalHeader()
        for col, how in enumerate((QHeaderView.ResizeMode.ResizeToContents,
                                   QHeaderView.ResizeMode.Stretch,
                                   QHeaderView.ResizeMode.ResizeToContents,
                                   QHeaderView.ResizeMode.ResizeToContents)):
            head.setSectionResizeMode(col, how)
        self.table.itemChanged.connect(self._count)
        lay.addWidget(self.table, 1)
        row = QHBoxLayout()
        self.btn_suggested = QPushButton("Tick the suggested")
        self.btn_suggested.setToolTip("Tick those with no recent report on file, and untick the rest")
        self.btn_suggested.clicked.connect(lambda: self.tick(lambda r: nc.suggested(self.source, r)))
        self.btn_suggested.setVisible(not prices)
        self.btn_all = QPushButton("Tick all")
        self.btn_all.clicked.connect(lambda: self.tick(lambda r: True))
        self.btn_none = QPushButton("Untick all")
        self.btn_none.clicked.connect(lambda: self.tick(lambda r: False))
        self.btn_copy = QPushButton("Copy ticked")
        self.btn_copy.clicked.connect(self.copy)
        for b in (self.btn_suggested, self.btn_all, self.btn_none, self.btn_copy):
            row.addWidget(b)
        row.addStretch()
        self.btn_add = QPushButton()
        self.btn_add.clicked.connect(self.add_ticked)
        row.addWidget(self.btn_add)
        lay.addLayout(row)
        self.lbl_done = QLabel()
        self.lbl_done.setWordWrap(True)
        self.lbl_done.setStyleSheet(f"color: {theme.MUTED};")
        self.lbl_done.setVisible(False)
        lay.addWidget(self.lbl_done)
        self.reload()

    # -- the list --
    def reload(self) -> None:
        self.rows = self._rows(self.source, self.tickers)
        self.table.blockSignals(True)
        self.table.setSortingEnabled(False)
        self.table.setRowCount(len(self.rows))
        for i, r in enumerate(self.rows):
            when = r.last_price if self.source == "ohlcv" else r.reported
            last = when.isoformat() if when else "" if r.lately else "none"
            if r.lately:
                last = f"{last} (recent)" if last else "recent"
            for col, text in enumerate((r.ticker, r.said, last, _ON_LIST[r.on_list])):
                item = QTableWidgetItem(text)
                item.setFlags(Qt.ItemFlag.ItemIsEnabled | Qt.ItemFlag.ItemIsSelectable)
                if col == 0 and r.can_add:       # no box on one that is the user's already
                    item.setFlags(item.flags() | Qt.ItemFlag.ItemIsUserCheckable)
                    item.setCheckState(Qt.CheckState.Checked if nc.suggested(self.source, r)
                                       else Qt.CheckState.Unchecked)
                self.table.setItem(i, col, item)
        # No column first: switching sorting on sorts by the one that is set, and
        # Qt's own is the ticker, Z to A.
        self.table.horizontalHeader().setSortIndicator(-1, Qt.SortOrder.AscendingOrder)
        self.table.setSortingEnabled(True)
        self.table.blockSignals(False)
        report = [r for r in self.rows if r.lately]
        note = nc.WHAT_IT_DOES[self.source]
        if report:
            note += (f" {len(report):,} of these companies do report earnings, so "
                     f"{nc.NAMES[self.source]} may only be missing them for now: they are "
                     f"not ticked.")
        if any(r.on_list == nc.APPS for r in self.rows):
            note += (" The app asks about its own entries again now and then; one you tick "
                     "and add stays for good.")
        self.lbl_note.setText(note)
        self._count()

    def _by_ticker(self) -> dict:
        return {r.ticker: r for r in self.rows}

    def tick(self, wanted: Callable) -> None:
        rows = self._by_ticker()
        self.table.blockSignals(True)
        for i in range(self.table.rowCount()):
            item = self.table.item(i, 0)
            r = rows[item.text()]
            if r.can_add:
                item.setCheckState(Qt.CheckState.Checked if wanted(r) else Qt.CheckState.Unchecked)
        self.table.blockSignals(False)
        self._count()

    def ticked(self) -> list:
        rows = self._by_ticker()
        out = []
        for i in range(self.table.rowCount()):
            item = self.table.item(i, 0)
            if item.checkState() == Qt.CheckState.Checked and rows[item.text()].can_add:
                out.append(item.text())
        return sorted(out)

    def _count(self, *_args) -> None:
        n = len(self.ticked())
        self.btn_add.setText(f"Add {n:,} to the {nc.LIST_NAMES[self.source]}")
        self.btn_add.setEnabled(n > 0)
        self.btn_copy.setEnabled(n > 0)

    def copy(self) -> str:
        text = ", ".join(self.ticked())
        cb = QApplication.clipboard()
        if cb is not None:
            cb.setText(text)
        return text

    # -- adding --
    def _sure(self, tickers: list) -> bool:
        """A second look where a reflex would cost something."""
        rows = self._by_ticker()
        if self.source == "ohlcv":
            text = (f"Put {len(tickers):,} ticker(s) on the ticker blacklist?\n\n{_names(tickers)}\n\n"
                    f"No source is asked about them any more, prices included, until you take "
                    f"them off (Data > Ticker Blacklist).")
        else:
            report = [t for t in tickers if rows[t].lately]
            if not report:
                return True
            name = nc.NAMES[self.source]
            text = (f"{len(report):,} of the {len(tickers):,} ticked companies do report "
                    f"earnings:\n\n{_names(report)}\n\n{name} may only be missing them for now. "
                    f"On the skip list {name} isn't asked about them again until you take "
                    f"them off.\n\nAdd them all the same?")
        return QMessageBox.question(
            self, nc.LIST_NAMES[self.source][:1].upper() + nc.LIST_NAMES[self.source][1:], text,
            QMessageBox.StandardButton.Yes | QMessageBox.StandardButton.No,
            QMessageBox.StandardButton.No) == QMessageBox.StandardButton.Yes

    def add_ticked(self) -> bool:
        tickers = self.ticked()
        if not tickers or not self._sure(tickers):
            return False
        where = nc.LIST_NAMES[self.source]
        try:
            new, taken = self._add(self.source, tickers)
        except Exception as exc:                          # noqa: BLE001
            log.warning("could not add to the %s: %s", where, exc)
            QMessageBox.warning(self, "Not Saved", f"The {where} could not be written:\n{exc}\n\n"
                                                   f"Nothing was changed.")
            return False
        self.reload()
        text = f"Added {len(new):,} to the {where}."
        if taken:
            text += f" {len(taken):,} the app had added stay there for good now."
        self.lbl_done.setText(text)
        self.lbl_done.setVisible(True)
        self.added.emit(self.source, len(new) + len(taken))
        return True


class NotCoveredDialog(QDialog):
    """`found`: `{source: {ticker: what it said}}` (`not_covered.of_run` / `latest`)."""

    added = pyqtSignal(str, int)

    def __init__(self, found: dict, *, title: str = "Not-Covered Tickers",
                 add: Callable = nc.add, rows: Callable = nc.rows,
                 show: Optional[str] = None, parent=None):
        super().__init__(parent)
        self.setWindowTitle(title)
        self.resize(720, 620)
        lay = QVBoxLayout(self)
        self.panels: dict = {}
        self.tabs = QTabWidget()
        for source in nc.SOURCES:
            if found.get(source):
                panel = SourcePanel(source, found[source], add=add, rows=rows)
                panel.added.connect(self.added)
                self.panels[source] = panel
                self.tabs.addTab(panel, f"{nc.NAMES[source]} ({len(panel.rows):,})")
        if show in self.panels:
            self.tabs.setCurrentWidget(self.panels[show])
        lay.addWidget(self.tabs, 1)
        row = QHBoxLayout()
        row.addStretch()
        self.btn_close = QPushButton("Close")
        self.btn_close.clicked.connect(self.reject)
        row.addWidget(self.btn_close)
        lay.addLayout(row)
