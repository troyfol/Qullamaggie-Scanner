"""Your own sector / industry for a stock (v9.0.0, Phase 11).

Two dialogs over `sector_industry`'s overrides file
(``scanner_data/sector_overrides.csv``, which you may also edit by hand):

- `SetSectorDialog` — right-click a result row → "Set sector / industry…".
  Shows what the app has from finviz and the sector map, and takes a sector
  (one of the 11, or your own name) and an industry (finviz's, or your own).
- `OverridesDialog` — Data → "Sector / Industry Overrides…": every override,
  with the scraped values beside it, to edit or remove.

An override wins over every scraped value, is never touched by a fill, and is
global (never saved in a preset). A sector that is one of the 11 also moves the
ETF RS vs Sector compares against; your own sector name does not. Changes
apply from the next scan.
"""
from __future__ import annotations

from typing import Optional

from PyQt6.QtCore import Qt
from PyQt6.QtWidgets import (
    QAbstractItemView, QComboBox, QDialog, QDialogButtonBox, QFormLayout,
    QHBoxLayout, QHeaderView, QLabel, QMessageBox, QPushButton, QTableWidget,
    QTableWidgetItem, QVBoxLayout,
)

from .. import sector_industry as SI

KEEP = ""                    # an empty box keeps the scraped value


def _scraped(resolved: dict, ticker: str):
    """(sector, industry) the app has WITHOUT the override for `ticker`."""
    raw = SI.resolve(_sector_map(), SI.load_store(), {})
    r = raw.get(ticker.upper())
    return (r.sector, r.industry) if r else ("", "")


def _sector_map():
    try:
        from ..sector_map import load_sector_map
        return load_sector_map()
    except Exception:                                   # noqa: BLE001
        return None


def _combo(items: list, current: str, placeholder: str) -> QComboBox:
    cb = QComboBox()
    cb.setEditable(True)
    cb.setInsertPolicy(QComboBox.InsertPolicy.NoInsert)
    cb.addItem(KEEP)
    for it in items:
        cb.addItem(it)
    cb.lineEdit().setPlaceholderText(placeholder)
    cb.setCurrentText(current or KEEP)
    cb.setMinimumWidth(280)
    return cb


class SetSectorDialog(QDialog):
    """Set (or clear) the override for one or more tickers."""

    def __init__(self, tickers: list, parent=None):
        super().__init__(parent)
        self.tickers = [t.upper() for t in tickers if t]
        n = len(self.tickers)
        self.setWindowTitle("Set sector / industry" + (f" — {self.tickers[0]}" if n == 1
                                                         else f" — {n} tickers"))
        ov = SI.load_overrides()
        cur = ov.get(self.tickers[0], ("", "")) if n == 1 else ("", "")
        lay = QVBoxLayout(self)
        if n == 1:
            sec, ind = _scraped({}, self.tickers[0])
            lay.addWidget(QLabel(f"From the scrapes: sector <b>{sec or 'none'}</b>, "
                                 f"industry <b>{ind or 'none'}</b>."))
        else:
            lay.addWidget(QLabel(f"The same override for {', '.join(self.tickers[:6])}"
                                 f"{' …' if n > 6 else ''}."))
        form = QFormLayout()
        self.sector = _combo(SI.known_sectors(), cur[0], "keep the scraped sector")
        self.industry = _combo(SI.known_industries(), cur[1], "keep the scraped industry")
        form.addRow("Sector:", self.sector)
        form.addRow("Industry:", self.industry)
        lay.addLayout(form)
        note = QLabel("Pick one of the 11 sectors or type your own group. One of the 11 "
                      "also moves the ETF RS vs Sector compares against; your own name "
                      "does not. Leave a box empty to keep the scraped value. Applies "
                      "from the next scan, to every preset.")
        note.setWordWrap(True)
        note.setObjectName("hintLabel")
        lay.addWidget(note)
        bb = QDialogButtonBox(QDialogButtonBox.StandardButton.Save
                              | QDialogButtonBox.StandardButton.Cancel)
        self.btn_clear = bb.addButton("Remove override",
                                      QDialogButtonBox.ButtonRole.DestructiveRole)
        self.btn_clear.setEnabled(any(t in ov for t in self.tickers))
        bb.accepted.connect(self._save)
        bb.rejected.connect(self.reject)
        self.btn_clear.clicked.connect(self._clear)
        lay.addWidget(bb)

    def values(self) -> tuple:
        return self.sector.currentText().strip(), self.industry.currentText().strip()

    def _save(self) -> None:
        sec, ind = self.values()
        for t in self.tickers:
            SI.set_override(t, sec, ind)                # both empty removes it
        self.accept()

    def _clear(self) -> None:
        SI.remove_overrides(self.tickers)
        self.accept()


class OverridesDialog(QDialog):
    """Every override, with the scraped values beside it."""

    COLS = ("Ticker", "Your sector", "Your industry", "Scraped sector", "Scraped industry")

    def __init__(self, parent=None):
        super().__init__(parent)
        self.setWindowTitle("Sector / industry overrides")
        lay = QVBoxLayout(self)
        top = QLabel(f"Saved in <code>{SI.OVERRIDES_NAME}</code> in your data folder (you can "
                     f"also edit it by hand: ticker,sector,industry). They win over every "
                     f"scraped value and apply to every preset from the next scan.")
        top.setWordWrap(True)
        lay.addWidget(top)
        self.table = QTableWidget(0, len(self.COLS))
        self.table.setHorizontalHeaderLabels(self.COLS)
        self.table.setSelectionBehavior(QAbstractItemView.SelectionBehavior.SelectRows)
        self.table.setEditTriggers(QAbstractItemView.EditTrigger.NoEditTriggers)
        self.table.horizontalHeader().setSectionResizeMode(QHeaderView.ResizeMode.ResizeToContents)
        self.table.doubleClicked.connect(lambda *_: self._edit())
        lay.addWidget(self.table, 1)
        row = QHBoxLayout()
        self.btn_edit = QPushButton("Edit…")
        self.btn_remove = QPushButton("Remove selected")
        self.btn_edit.clicked.connect(self._edit)
        self.btn_remove.clicked.connect(self._remove)
        row.addWidget(self.btn_edit)
        row.addWidget(self.btn_remove)
        row.addStretch(1)
        self.count = QLabel()
        row.addWidget(self.count)
        lay.addLayout(row)
        bb = QDialogButtonBox(QDialogButtonBox.StandardButton.Close)
        bb.rejected.connect(self.reject)
        bb.accepted.connect(self.accept)
        lay.addWidget(bb)
        self.resize(760, 420)
        self.reload()

    def reload(self) -> None:
        ov = SI.load_overrides()
        raw = SI.resolve(_sector_map(), SI.load_store(), {})
        self.table.setRowCount(0)
        for t in sorted(ov):
            sec, ind = ov[t]
            r = raw.get(t)
            vals = (t, sec, ind, r.sector if r else "", r.industry if r else "")
            i = self.table.rowCount()
            self.table.insertRow(i)
            for j, v in enumerate(vals):
                it = QTableWidgetItem(v)
                if j >= 3:
                    it.setForeground(Qt.GlobalColor.gray)
                self.table.setItem(i, j, it)
        self.count.setText(f"{len(ov)} override{'s' if len(ov) != 1 else ''}")
        self.btn_edit.setEnabled(bool(ov))
        self.btn_remove.setEnabled(bool(ov))

    def selected(self) -> list:
        rows = sorted({i.row() for i in self.table.selectedIndexes()})
        return [self.table.item(r, 0).text() for r in rows]

    def _edit(self) -> None:
        sel = self.selected()
        if sel and SetSectorDialog(sel, self).exec():
            self.reload()

    def _remove(self, *, confirm: bool = True) -> Optional[int]:
        sel = self.selected()
        if not sel:
            return None
        if confirm and QMessageBox.question(
                self, "Remove overrides",
                f"Remove the override for {', '.join(sel[:8])}{' …' if len(sel) > 8 else ''}? "
                f"The scraped values apply again from the next scan.") \
                != QMessageBox.StandardButton.Yes:
            return 0
        n = SI.remove_overrides(sel)
        self.reload()
        return n
