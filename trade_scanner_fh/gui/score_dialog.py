"""
Score dialog (v9.0.0, Phase 7) — the editor for the composite score
(`scoring.ScoreConfig`).

Non-modal, like Color Rules: Apply re-scores the results on screen without
re-scanning (MainWindow does that, from each period's survivors), OK applies
and closes, Cancel closes without applying. The settings are saved with the
preset; MainWindow owns them and this window edits a working copy.

A factor whose column the scan on screen did not produce is inactive, not an
error: its status says "needs <row>" (switch that panel row on — Display
Only is enough — and re-scan), exactly as a colour rule does. A factor read
from the finviz snapshot says "current value": it is not point-in-time.

Round trip is the contract the tests pin: loading a config and reading it
straight back returns an identical config.
"""

from __future__ import annotations

import logging

from PyQt6.QtCore import Qt, QTimer, pyqtSignal
from PyQt6.QtWidgets import (
    QAbstractItemView, QCheckBox, QComboBox, QCompleter, QDialog,
    QDialogButtonBox, QDoubleSpinBox, QHBoxLayout, QHeaderView, QLabel,
    QPushButton, QRadioButton, QSpinBox, QTableWidget, QTableWidgetItem,
    QVBoxLayout,
)

from .. import scoring as S

log = logging.getLogger("scanner.gui")

COL_ON, COL_FACTOR, COL_BETTER, COL_WEIGHT, COL_STATUS = range(5)
_DIRECTION_LABELS = ((S.HIGHER, "Higher"), (S.LOWER, "Lower"))


class ScoreDialog(QDialog):
    """Edit the composite score's settings."""

    config_applied = pyqtSignal(object)      # scoring.ScoreConfig

    def __init__(self, config, columns, status_fn=None, parent=None):
        super().__init__(parent)
        self.setWindowTitle("Score")
        self.setModal(False)
        self.resize(860, 580)
        # [(label, key)] — the numeric columns a factor can read.
        self._columns: list = list(columns)
        self._labels: dict = {k: lbl for lbl, k in self._columns}
        # (ScoreConfig) -> MainWindow._score_status dict, or None.
        self._status_fn = status_fn
        self._factors: list = []
        self._filling = False

        outer = QVBoxLayout(self)
        blurb = QLabel(
            "Ranks the tickers that passed the filters. Each factor is a "
            "results column; missing values count as neutral. A ticker with "
            "no trades in the scan window is not scored. Adds Rank and Score "
            "columns (Rank 1 = best) and can keep only the top N. Saved with "
            "the preset.")
        blurb.setWordWrap(True)
        blurb.setStyleSheet("color: #aaa;")
        outer.addWidget(blurb)

        self.chk_enabled = QCheckBox("Enable scoring")
        outer.addWidget(self.chk_enabled)

        method_row = QHBoxLayout()
        method_row.addWidget(QLabel("Method"))
        self.radio_rank = QRadioButton(S.METHOD_LABELS[S.RANK_AVG])
        self.radio_rank.setToolTip(
            "Each factor becomes a percentile rank 0–100 across the period's "
            "survivors (ties share the average rank; lower-is-better factors "
            "are flipped). A missing value scores 50.")
        self.radio_z = QRadioButton(S.METHOD_LABELS[S.Z_SUM])
        self.radio_z.setToolTip(
            "Each factor becomes a z-score across the period's survivors, "
            "capped at ± the value on the right. A missing value scores 0; "
            "a factor whose values are all equal contributes 0.")
        method_row.addWidget(self.radio_rank)
        method_row.addWidget(self.radio_z)
        method_row.addSpacing(16)
        self.lbl_winsor = QLabel("Cap z-scores at ±")
        method_row.addWidget(self.lbl_winsor)
        self.spin_winsor = QDoubleSpinBox()
        self.spin_winsor.setRange(S.WINSOR_MIN, S.WINSOR_MAX)
        self.spin_winsor.setDecimals(2)
        self.spin_winsor.setSingleStep(0.1)
        self.spin_winsor.setToolTip("z-scores only (1.5–5.0)")
        method_row.addWidget(self.spin_winsor)
        method_row.addStretch()
        outer.addLayout(method_row)

        limits = QHBoxLayout()
        limits.addWidget(QLabel("Min factors with a value"))
        self.spin_min = QSpinBox()
        self.spin_min.setRange(0, S.MIN_FACTORS_MAX)
        self.spin_min.setSpecialValueText("Auto (half)")
        self.spin_min.setToolTip(
            "A row with fewer factor values gets no Score or Rank. Auto = "
            "half the active factors, rounded up.")
        limits.addWidget(self.spin_min)
        limits.addSpacing(24)
        limits.addWidget(QLabel("Keep top"))
        self.spin_keep = QSpinBox()
        self.spin_keep.setRange(0, S.KEEP_TOP_MAX)
        self.spin_keep.setSpecialValueText("Off")
        self.spin_keep.setToolTip(
            "A funnel stage after every filter: keep exactly the N best-ranked "
            "rows. Ties at the cut are broken by % Gain, then ticker; a row "
            "with no score is never kept.")
        limits.addWidget(self.spin_keep)
        limits.addStretch()
        outer.addLayout(limits)

        self.table = QTableWidget(0, 5)
        self.table.setHorizontalHeaderLabels(
            ["On", "Factor (column)", "Better", "Weight", "Status"])
        self.table.setSelectionBehavior(
            QAbstractItemView.SelectionBehavior.SelectRows)
        self.table.setSelectionMode(
            QAbstractItemView.SelectionMode.SingleSelection)
        self.table.setEditTriggers(QAbstractItemView.EditTrigger.NoEditTriggers)
        self.table.verticalHeader().setVisible(False)
        hdr = self.table.horizontalHeader()
        hdr.setSectionResizeMode(COL_ON, QHeaderView.ResizeMode.ResizeToContents)
        hdr.setSectionResizeMode(COL_FACTOR, QHeaderView.ResizeMode.Stretch)
        hdr.setSectionResizeMode(COL_BETTER, QHeaderView.ResizeMode.ResizeToContents)
        hdr.setSectionResizeMode(COL_WEIGHT, QHeaderView.ResizeMode.ResizeToContents)
        hdr.setSectionResizeMode(COL_STATUS, QHeaderView.ResizeMode.Stretch)
        outer.addWidget(self.table, 1)

        add_row = QHBoxLayout()
        self.combo_add = QComboBox()
        self.combo_add.setEditable(True)
        self.combo_add.setInsertPolicy(QComboBox.InsertPolicy.NoInsert)
        self.combo_add.setMinimumWidth(260)
        self.combo_add.lineEdit().setPlaceholderText("Type to find a column…")
        add_row.addWidget(self.combo_add)
        self.btn_add = QPushButton("Add factor")
        self.btn_remove = QPushButton("Remove")
        self.btn_up = QPushButton("▲")
        self.btn_down = QPushButton("▼")
        self.btn_reset_dir = QPushButton("Reset directions")
        self.btn_reset_dir.setToolTip(
            "Set every factor's direction back to the panel's default "
            "(columns without one keep theirs).")
        for b in (self.btn_add, self.btn_remove, self.btn_up, self.btn_down,
                  self.btn_reset_dir):
            add_row.addWidget(b)
        add_row.addStretch()
        outer.addLayout(add_row)

        self.status = QLabel("")
        self.status.setWordWrap(True)
        self.status.setStyleSheet("color: #bbb;")
        outer.addWidget(self.status)
        box = QDialogButtonBox(QDialogButtonBox.StandardButton.Ok
                               | QDialogButtonBox.StandardButton.Apply
                               | QDialogButtonBox.StandardButton.Cancel)
        self.btn_apply = box.button(QDialogButtonBox.StandardButton.Apply)
        box.accepted.connect(self._ok)
        box.rejected.connect(self.reject)
        self.btn_apply.clicked.connect(self.apply)
        outer.addWidget(box)

        self._debounce = QTimer(self)
        self._debounce.setSingleShot(True)
        self._debounce.setInterval(200)
        self._debounce.timeout.connect(self.refresh_status)

        self.chk_enabled.toggled.connect(self._changed)
        self.radio_rank.toggled.connect(self._changed)
        self.radio_z.toggled.connect(self._changed)
        self.spin_winsor.valueChanged.connect(self._changed)
        self.spin_min.valueChanged.connect(self._changed)
        self.spin_keep.valueChanged.connect(self._changed)
        self.table.itemChanged.connect(self._item_changed)
        self.btn_add.clicked.connect(self._add_clicked)
        self.btn_remove.clicked.connect(self.remove_selected)
        self.btn_up.clicked.connect(lambda: self.move_selected(-1))
        self.btn_down.clicked.connect(lambda: self.move_selected(1))
        self.btn_reset_dir.clicked.connect(self.reset_directions)

        self.set_columns(self._columns)
        self.set_config(config)

    # -- columns -------------------------------------------------------

    def set_columns(self, columns) -> None:
        """Replace the factor-column choices (a new scan on screen)."""
        self._columns = list(columns)
        self._labels = {k: lbl for lbl, k in self._columns}
        text = self.combo_add.currentText()
        self.combo_add.blockSignals(True)
        try:
            self.combo_add.clear()
            for lbl, key in self._columns:
                self.combo_add.addItem(f"{lbl}  ({key})", userData=key)
            self.combo_add.setCurrentIndex(-1)
            self.combo_add.setEditText(text)
        finally:
            self.combo_add.blockSignals(False)
        comp = QCompleter(self.combo_add.model(), self.combo_add)
        comp.setFilterMode(Qt.MatchFlag.MatchContains)
        comp.setCaseSensitivity(Qt.CaseSensitivity.CaseInsensitive)
        comp.setCompletionMode(QCompleter.CompletionMode.PopupCompletion)
        self.combo_add.setCompleter(comp)

    def label_of(self, column: str) -> str:
        lbl = self._labels.get(column)
        if lbl:
            return lbl
        from .widgets import score_factor_label
        return score_factor_label(column)

    # -- config ↔ widgets ----------------------------------------------

    def set_config(self, config) -> None:
        cfg = (config if isinstance(config, S.ScoreConfig)
               else S.ScoreConfig.from_json(config)).copy()
        self._filling = True
        try:
            self.chk_enabled.setChecked(cfg.enabled)
            (self.radio_z if cfg.method == S.Z_SUM else self.radio_rank).setChecked(True)
            self.spin_winsor.setValue(cfg.winsor)
            self.spin_min.setValue(cfg.min_factors or 0)
            self.spin_keep.setValue(cfg.keep_top_n)
            self._factors = [S.Factor(f.column, f.direction, f.weight, f.enabled)
                             for f in cfg.factors]
        finally:
            self._filling = False
        self._rebuild_table(0 if self._factors else -1)
        self._sync_enabled()
        self.refresh_status()

    def config(self) -> S.ScoreConfig:
        return S.ScoreConfig(
            enabled=self.chk_enabled.isChecked(),
            method=S.Z_SUM if self.radio_z.isChecked() else S.RANK_AVG,
            winsor=round(float(self.spin_winsor.value()), 2),
            min_factors=self.spin_min.value() or None,
            keep_top_n=int(self.spin_keep.value()),
            factors=[S.Factor(f.column, f.direction, f.weight, f.enabled)
                     for f in self._factors],
        )

    # -- factor table --------------------------------------------------

    def _rebuild_table(self, select: int = -1) -> None:
        self._filling = True
        try:
            self.table.setRowCount(0)
            for i, f in enumerate(self._factors):
                self.table.insertRow(i)
                on = QTableWidgetItem("")
                on.setFlags(Qt.ItemFlag.ItemIsUserCheckable
                            | Qt.ItemFlag.ItemIsEnabled
                            | Qt.ItemFlag.ItemIsSelectable)
                on.setCheckState(Qt.CheckState.Checked if f.enabled
                                 else Qt.CheckState.Unchecked)
                self.table.setItem(i, COL_ON, on)
                name = QTableWidgetItem(self.label_of(f.column))
                name.setData(Qt.ItemDataRole.UserRole, f.column)
                name.setToolTip(f.column)
                self.table.setItem(i, COL_FACTOR, name)
                better = QComboBox()
                for value, text in _DIRECTION_LABELS:
                    better.addItem(text, userData=value)
                better.setCurrentIndex(0 if f.direction == S.HIGHER else 1)
                if S.default_direction(f.column) is None:
                    better.setToolTip("The panel has no default direction "
                                      "for this column — check it.")
                better.currentIndexChanged.connect(
                    lambda _i, f=f, cb=better: self._set_direction(f, cb))
                self.table.setCellWidget(i, COL_BETTER, better)
                weight = QDoubleSpinBox()
                weight.setRange(S.WEIGHT_MIN, S.WEIGHT_MAX)
                weight.setDecimals(2)
                weight.setSingleStep(0.5)
                weight.setValue(f.weight)
                weight.valueChanged.connect(
                    lambda v, f=f: self._set_weight(f, v))
                self.table.setCellWidget(i, COL_WEIGHT, weight)
                self.table.setItem(i, COL_STATUS, QTableWidgetItem(""))
        finally:
            self._filling = False
        if 0 <= select < len(self._factors):
            self.table.selectRow(select)

    def _set_direction(self, f, cb) -> None:
        f.direction = cb.currentData() or S.HIGHER
        self._changed()

    def _set_weight(self, f, v) -> None:
        f.weight = round(float(v), 2)
        self._changed()

    def _item_changed(self, item) -> None:
        if self._filling or item.column() != COL_ON:
            return
        row = item.row()
        if 0 <= row < len(self._factors):
            self._factors[row].enabled = item.checkState() == Qt.CheckState.Checked
            self._changed()

    def _selected_row(self) -> int:
        rows = self.table.selectionModel().selectedRows()
        return rows[0].row() if rows else -1

    def _add_clicked(self) -> None:
        key = self.combo_add.currentData()
        text = self.combo_add.currentText().strip()
        if key is None or self.combo_add.itemText(
                self.combo_add.currentIndex()) != text:
            # Typed text: match a label or a key, case-insensitively.
            key = None
            low = text.lower()
            for lbl, k in self._columns:
                if low in (lbl.lower(), k.lower(), f"{lbl}  ({k})".lower()):
                    key = k
                    break
        if not key:
            self.status.setText(f"No numeric column matches “{text}”.")
            return
        self.add_factor(key)

    def add_factor(self, column: str) -> bool:
        """Add `column` as a factor (direction from the registry). False when
        it is already a factor."""
        if any(f.column == column for f in self._factors):
            self.status.setText(f"{self.label_of(column)} is already a factor.")
            return False
        self._factors.append(S.Factor(
            column, S.default_direction(column) or S.HIGHER))
        self._rebuild_table(len(self._factors) - 1)
        self._changed()
        return True

    def remove_selected(self) -> None:
        row = self._selected_row()
        if 0 <= row < len(self._factors):
            del self._factors[row]
            self._rebuild_table(min(row, len(self._factors) - 1))
            self._changed()

    def move_selected(self, delta: int) -> None:
        row = self._selected_row()
        new = row + delta
        if 0 <= row < len(self._factors) and 0 <= new < len(self._factors):
            self._factors[row], self._factors[new] = \
                self._factors[new], self._factors[row]
            self._rebuild_table(new)
            self._changed()

    def reset_directions(self) -> None:
        for f in self._factors:
            f.direction = S.default_direction(f.column) or f.direction
        self._rebuild_table(self._selected_row())
        self._changed()

    # -- status --------------------------------------------------------

    def _sync_enabled(self) -> None:
        z = self.radio_z.isChecked()
        self.spin_winsor.setEnabled(z)
        self.lbl_winsor.setEnabled(z)

    def _changed(self, *_a) -> None:
        if self._filling:
            return
        self._sync_enabled()
        self._debounce.start()

    def refresh_status(self) -> None:
        """Per-factor and overall status for the period on screen."""
        cfg = self.config()
        report = None
        if self._status_fn is not None:
            try:
                report = self._status_fn(cfg)
            except Exception as exc:     # status is advisory
                log.debug("score status failed: %s", exc)
        facts = (report or {}).get("factors", {})
        period = (report or {}).get("period")
        rows = (report or {}).get("rows", 0)
        n_active = n_needs = 0
        self._filling = True
        try:
            for i, f in enumerate(self._factors):
                item = self.table.item(i, COL_STATUS)
                if item is None:
                    continue
                info = facts.get(f.column, {})
                tip = ""
                if not f.enabled:
                    text = "off"
                elif period is None:
                    text = "—"
                elif info.get("present"):
                    n_active += 1
                    text = f"{info.get('n', 0)} of {rows} rows"
                    if info.get("current"):
                        text += " · current value"
                        tip = ("Read from the finviz snapshot: today's value, "
                               "not the value as of the scan End.")
                else:
                    n_needs += 1
                    needs = info.get("needs") or self.label_of(f.column)
                    text = f"needs {needs}"
                    tip = (f"This scan has no {self.label_of(f.column)} "
                           f"column. Switch on the “{needs}” panel row "
                           f"(Display Only is enough) and re-scan; until "
                           f"then the factor is inactive.")
                item.setText(text)
                item.setToolTip(tip)
        finally:
            self._filling = False
        self.status.setText(self._summary(cfg, report, n_active, n_needs))

    @staticmethod
    def _summary(cfg, report, n_active: int, n_needs: int) -> str:
        on = cfg.enabled_factors()
        if not cfg.enabled:
            head = "Scoring is off."
        elif not on:
            head = "Scoring is on but no factor is switched on."
        elif report is None or report.get("period") is None:
            head = ("No scan on screen — these settings apply to the next "
                    "scan.")
        elif report.get("lookup"):
            head = "Lookup results are not scored (Score and Rank show N/A)."
        else:
            head = (f"Scoring {report.get('rows', 0)} row(s) in "
                    f"“{report['period']}” on {n_active} of {len(on)} "
                    f"factor(s)")
            head += (f" ({n_needs} need a panel row switched on)."
                     if n_needs else ".")
            if report.get("omit_note"):
                head += (" Omit earlier-period hits is on: Apply re-scores "
                         "each period, but later periods keep the universe "
                         "the scan gave them — re-scan for exact results.")
        if cfg.enabled and cfg.min_factors and on and cfg.min_factors > len(on):
            head += (f" Min factors {cfg.min_factors} is more than the "
                     f"{len(on)} factor(s) switched on — no row will get a "
                     f"score.")
        return head

    # -- buttons -------------------------------------------------------

    def apply(self) -> None:
        self.config_applied.emit(self.config())
        self.refresh_status()

    def _ok(self) -> None:
        self.apply()
        self.accept()
