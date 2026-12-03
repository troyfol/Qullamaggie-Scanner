"""A multi-select control for a filter row (v9.0.0, Phase 11).

`MultiPickButton` shows the names picked ("All", "Technology", "3 sectors")
and opens `MultiPickDialog` — a searchable, checkable list — on click. It
speaks the spin box's small API (`value`, `setValue`, `valueChanged`), so the
panel's generic wiring (preset save / load, the batched change signal, the
greyouts) needs no special case.

The choices come from a named provider at the moment the list opens, so a
sector or industry that appeared since the panel was built (a new override,
a fresh finviz fill) is offered at once. A picked name the provider no longer
knows stays picked and is listed first.
"""
from __future__ import annotations

from typing import Callable, Optional

from PyQt6.QtCore import Qt, pyqtSignal
from PyQt6.QtWidgets import (
    QDialog, QDialogButtonBox, QHBoxLayout, QLabel, QLineEdit, QListWidget,
    QListWidgetItem, QPushButton, QVBoxLayout, QWidget,
)


def _sectors() -> list:
    from .. import sector_industry
    return sector_industry.known_sectors()


def _industries() -> list:
    from .. import sector_industry
    return sector_industry.known_industries()


PROVIDERS: dict = {"sectors": _sectors, "industries": _industries}


def choices_for(provider: Optional[str]) -> list:
    fn: Optional[Callable] = PROVIDERS.get(provider or "")
    if fn is None:
        return []
    try:
        return list(fn())
    except Exception:                                  # noqa: BLE001 — never block the panel
        return []


class MultiPickDialog(QDialog):
    """A checkable list of names with a filter box and All / None."""

    def __init__(self, title: str, choices: list, picked: list, parent=None):
        super().__init__(parent)
        self.setWindowTitle(title)
        self.setObjectName("multiPickDialog")
        lay = QVBoxLayout(self)
        self.search = QLineEdit()
        self.search.setPlaceholderText("Type to narrow the list")
        self.search.setClearButtonEnabled(True)
        lay.addWidget(self.search)
        self.listw = QListWidget()
        lay.addWidget(self.listw, 1)
        low = {p.lower() for p in picked}
        names = [p for p in picked if p.lower() not in {c.lower() for c in choices}]
        names += list(choices)
        for name in names:
            it = QListWidgetItem(name)
            it.setFlags(it.flags() | Qt.ItemFlag.ItemIsUserCheckable)
            it.setCheckState(Qt.CheckState.Checked if name.lower() in low
                             else Qt.CheckState.Unchecked)
            self.listw.addItem(it)
        row = QHBoxLayout()
        b_all, b_none = QPushButton("Tick shown"), QPushButton("Clear all")
        b_all.clicked.connect(lambda: self._tick_shown(True))
        b_none.clicked.connect(self._clear_all)
        row.addWidget(b_all)
        row.addWidget(b_none)
        row.addStretch(1)
        self.count = QLabel()
        row.addWidget(self.count)
        lay.addLayout(row)
        hint = QLabel("No names ticked keeps every stock: the row then only shows "
                      "its column.")
        hint.setWordWrap(True)
        hint.setObjectName("hintLabel")
        lay.addWidget(hint)
        bb = QDialogButtonBox(QDialogButtonBox.StandardButton.Ok
                              | QDialogButtonBox.StandardButton.Cancel)
        bb.accepted.connect(self.accept)
        bb.rejected.connect(self.reject)
        lay.addWidget(bb)
        self.search.textChanged.connect(self._narrow)
        self.listw.itemChanged.connect(self._recount)
        self._recount()
        self.resize(360, 460)

    def _narrow(self, text: str) -> None:
        t = text.strip().lower()
        for i in range(self.listw.count()):
            it = self.listw.item(i)
            it.setHidden(bool(t) and t not in it.text().lower())

    def _tick_shown(self, on: bool) -> None:
        for i in range(self.listw.count()):
            it = self.listw.item(i)
            if not it.isHidden():
                it.setCheckState(Qt.CheckState.Checked if on else Qt.CheckState.Unchecked)

    def _clear_all(self) -> None:
        for i in range(self.listw.count()):
            self.listw.item(i).setCheckState(Qt.CheckState.Unchecked)

    def _recount(self, *_a) -> None:
        self.count.setText(f"{len(self.picked())} ticked")

    def picked(self) -> list:
        return [self.listw.item(i).text() for i in range(self.listw.count())
                if self.listw.item(i).checkState() == Qt.CheckState.Checked]


def _singular(noun: str) -> str:
    """"industries" -> "industry", "sectors" -> "sector"."""
    if noun.endswith("ies"):
        return noun[:-3] + "y"
    return noun[:-1] if noun.endswith("s") else noun


class MultiPickButton(QPushButton):
    """The row's control: a button showing what is picked."""

    valueChanged = pyqtSignal(object)

    def __init__(self, title: str, provider: Optional[str] = None, parent: QWidget = None,
                 *, noun: str = "names"):
        super().__init__(parent)
        self.setObjectName("multiPick")
        self._title, self._provider, self._noun = title, provider, noun
        self._value: list = []
        self.clicked.connect(self._open)
        self._refresh()

    # ── the spin box API ──
    def value(self) -> list:
        return list(self._value)

    def setValue(self, value) -> None:
        """As `panel_state.normalize_names`: None is none, a name is one
        item, anything that is not a list is ignored, a non-name item is
        skipped."""
        if value is None:
            value = []
        if isinstance(value, str):
            value = [value]
        if not isinstance(value, (list, tuple)):
            return
        out, seen = [], set()
        for v in value:
            if not isinstance(v, str):
                continue
            s = v.strip()
            if s and s.lower() not in seen:
                seen.add(s.lower())
                out.append(s)
        if out != self._value:
            self._value = out
            self._refresh()
            self.valueChanged.emit(self.value())

    # ── display ──
    def _refresh(self) -> None:
        v = self._value
        if not v:
            text = f"Any {_singular(self._noun)}"
        elif len(v) == 1:
            text = v[0]
        else:
            text = f"{len(v)} {self._noun}"
        self.setText(text + " ▾")
        self.setToolTip("\n".join(v) if v else
                        f"No {self._noun} ticked: every stock is kept. Click to choose.")

    def _open(self) -> None:
        dlg = MultiPickDialog(self._title, choices_for(self._provider), self._value, self)
        if dlg.exec() == QDialog.DialogCode.Accepted:
            self.setValue(dlg.picked())
