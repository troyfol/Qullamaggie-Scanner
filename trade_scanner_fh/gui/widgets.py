"""UI widgets for the Trading Scanner GUI.

Contains reusable components that the main window composes:
  - QtLogHandler      routes Python logging records to a Qt signal
  - IndicatorRow      one toggle + label + N spinboxes for a single indicator
  - IndicatorPanel    scrollable filter rows, one category at a time (v9.0.0
                      Phase 10: categories, Favorites, stars, go-to-row)
  - NumericSortProxy  QSortFilterProxyModel that sorts numerically by UserRole
  - ResultsTable      sortable scan-results table
  - LogPanel          expandable log panel with persistent disk handle
  - RESULT_COLUMNS    results-table column definitions (header, key, formatter)
"""
from __future__ import annotations

import logging
import math
import re
from datetime import date, datetime
from pathlib import Path
from typing import Optional

import pandas as pd

from PyQt6.QtCore import (
    QEvent, QSortFilterProxyModel, Qt, QTimer, pyqtSignal, pyqtSlot,
)
from PyQt6.QtGui import (
    QColor, QFont, QStandardItem, QStandardItemModel, QValidator,
)
from PyQt6.QtWidgets import (
    QCheckBox, QComboBox, QDoubleSpinBox, QHBoxLayout, QHeaderView, QLabel,
    QMenu, QPushButton, QScrollArea, QSpinBox, QTableView, QTextEdit,
    QToolButton, QToolTip, QVBoxLayout, QWidget,
)

from .. import config
from .. import panel_state as _panel_state
from .. import scoring as _scoring
from ..filters import registry as _reg
from ..filters.formatting import (  # noqa: F401 (re-exported: identity matters)
    _fmt_date, _fmt_fv_bool, _fmt_fv_num, _fmt_period_pct,
)

log = logging.getLogger("scanner.gui")


# ============================================================================
# NaN-safe coercion helpers
# ============================================================================

def _safe_streak(v) -> int:
    """Coerce a possibly-NaN streak count to a plain int.

    Pandas writes NaN into a column whenever a ticker's row dict didn't
    set that key (typically because the ticker lacks the underlying
    data — e.g., a stock with no Zacks history doesn't get
    `consec_eps_beats`). The naive `int(v or 0)` blew up here: Python
    treats `nan` as truthy (`bool(nan) is True`), so `nan or 0` returns
    `nan` rather than 0, and `int(nan)` raises ValueError. Since
    `populate()` runs on the main GUI thread and isn't wrapped in
    try/except, a single NaN-streak ticker would crash the whole
    table render — and on Windows under PyInstaller windowed mode an
    uncaught slot exception aborts the exe. This helper converts the
    "missing data" sentinel cleanly to 0 so the streak-green logic
    treats those rows as "no streak."
    """
    if v is None:
        return 0
    try:
        if pd.isna(v):
            return 0
    except (TypeError, ValueError):
        # pd.isna on a non-scalar (list, dict) raises — those values
        # are obviously not streak counts; treat as missing.
        return 0
    try:
        return int(v)
    except (TypeError, ValueError):
        return 0


# ============================================================================
# Log handler that emits to the GUI
# ============================================================================

class QtLogHandler(logging.Handler):
    """Routes log records to a signal so the GUI can display them."""

    def __init__(self, signal):
        super().__init__()
        self._signal = signal

    def emit(self, record):
        try:
            msg = self.format(record)
            self._signal.emit(msg)
        except Exception:
            pass


# ============================================================================
# Human-readable large-number spinbox (v8.0.0)
# ============================================================================
#
# Market caps, incomes and share counts run to twelve or thirteen digits. A
# plain QDoubleSpinBox shows them as `5000000000000`, which does not fit its
# 100px box and cannot be read at a glance, and a fixed step is either useless
# at 5T or enormous at 300M. This box shows and accepts K / M / B / T suffixes
# and steps by roughly a tenth of the current magnitude.

_HUMAN_SUFFIXES: tuple = (("T", 1e12), ("B", 1e9), ("M", 1e6), ("K", 1e3))
_HUMAN_SCALE: dict = {s: m for s, m in _HUMAN_SUFFIXES}
_HUMAN_RE = re.compile(r"^([+-]?)(\d*\.?\d*)\s*([KMBT]?)$", re.IGNORECASE)


def format_human_number(value: float) -> str:
    """`2500000000` -> `2.50B`; `-50e9` -> `-50.00B`; `632` -> `632`."""
    try:
        v = float(value)
    except (TypeError, ValueError):
        return ""
    if not math.isfinite(v):
        return ""
    a = abs(v)
    for suffix, scale in _HUMAN_SUFFIXES:
        if a >= scale:
            return f"{v / scale:.2f}{suffix}"
    return f"{v:.0f}"


def parse_human_number(text: str):
    """`2.5B` / `2,500M` / `2500000000` -> 2.5e9. None when unparseable.

    Case-insensitive, tolerates commas and surrounding space. A bare sign or
    a lone decimal point is not a number (it is an INTERMEDIATE state while
    typing — see `HumanDoubleSpinBox.validate`).
    """
    t = (text or "").strip().replace(",", "")
    m = _HUMAN_RE.match(t)
    if m is None:
        return None
    sign, digits, suffix = m.groups()
    if digits in ("", "."):
        return None
    try:
        v = float(digits)
    except ValueError:
        return None
    v *= _HUMAN_SCALE.get(suffix.upper(), 1.0) if suffix else 1.0
    return -v if sign == "-" else v


class HumanDoubleSpinBox(QDoubleSpinBox):
    """QDoubleSpinBox that reads and writes K / M / B / T suffixes.

    Stepping is relative to the current magnitude (about a tenth of its
    leading digit) with `singleStep()` as the floor, so arrows move 300M to
    400M, and 2.5B to 2.6B, rather than by one fixed amount that is wrong at
    one end of a range spanning five orders of magnitude.
    """

    def textFromValue(self, value: float) -> str:  # noqa: N802 (Qt API)
        return format_human_number(value)

    def valueFromText(self, text: str) -> float:  # noqa: N802 (Qt API)
        v = parse_human_number(text)
        return self.value() if v is None else v

    def validate(self, text: str, pos: int):  # noqa: D401 (Qt API)
        t = (text or "").strip().replace(",", "")
        if t in ("", "+", "-", ".", "+.", "-."):
            return (QValidator.State.Intermediate, text, pos)
        if _HUMAN_RE.match(t) is None:
            return (QValidator.State.Invalid, text, pos)
        v = parse_human_number(t)
        if v is None:
            return (QValidator.State.Intermediate, text, pos)
        if self.minimum() <= v <= self.maximum():
            return (QValidator.State.Acceptable, text, pos)
        # Out of range while typing (e.g. "5" on the way to "50B" against a
        # negative floor is fine, "9T" past a 5T cap is not yet) — let the
        # user keep typing; fixup/interpretText clamps on commit.
        return (QValidator.State.Intermediate, text, pos)

    def stepBy(self, steps: int) -> None:  # noqa: N802 (Qt API)
        v = self.value()
        base = max(abs(v), self.singleStep() * 10.0)
        inc = 10.0 ** (math.floor(math.log10(base)) - 1)
        inc = max(inc, self.singleStep())
        self.setValue(v + steps * inc)


# ============================================================================
# Indicator control row widget
# ============================================================================

class IndicatorRow(QWidget):
    """A single indicator: checkbox toggle + label + param spinboxes."""

    # Stylesheet for the Display Only checkbox: red fill on :checked
    # makes the "this row is in display-only mode" state immediately
    # obvious. Border tone matches the dark theme. Mutex with `toggle`
    # is enforced in __init__ so only one of {Filter, Display Only}
    # can be on at a time per row.
    # v9.0.0 (Phase 10): applied through the theme as QCheckBox#displayOnly
    # (gui/theme.py); kept here as the reference the theme rule mirrors.
    _DISPLAY_ONLY_STYLE = """
        QCheckBox { color: #aaa; }
        QCheckBox::indicator {
            width: 14px; height: 14px;
            border: 1px solid #555; border-radius: 2px;
            background: #3c3c3c;
        }
        QCheckBox::indicator:checked {
            background: #c0392b;
            border: 1px solid #962d22;
        }
    """
    # Threshold-input style applied while a row is in Display Only
    # mode. `setEnabled(False)` alone produces only a "you can't type"
    # state on the dark theme that's easy to misread. Explicit muted
    # foreground + dimmed background makes the state unambiguous.
    _GREYED_INPUT_STYLE = (
        "color: #666; background: #2a2a2a; border: 1px solid #3a3a3a;"
    )

    def __init__(self, label: str, params: list[dict], parent=None,
                 *, display_only_supported: bool = True):
        """
        params: list of dicts, each with keys:
            'name'    — internal key
            'label'   — display label
            'type'    — 'int', 'float', 'checkbox', or 'combo'
            'default' — default value
            'min', 'max', 'step' — optional

        `display_only_supported`: when True (default), a red-styled
        "Display Only" checkbox sits immediately to the right of the
        Filter toggle. The two checkboxes are mutually exclusive: the
        Filter toggle gates whether the indicator's threshold filter is
        applied; Display Only computes the value and surfaces it in
        the results table without filtering. Both can be off (row is
        inert). When Display Only is on, threshold inputs render in
        muted grey to make the inactive state unambiguous. Pass False
        for filters where Display Only would be a no-op (e.g.,
        min_price has no separate value to display, top_pct is purely
        population-level).
        """
        super().__init__(parent)
        self.toggle = QCheckBox()
        self.toggle.setChecked(True)
        self.toggle.setToolTip(
            "Filter: enable this indicator's threshold filter. "
            "Mutually exclusive with Display Only — turning this on "
            "automatically turns Display Only off."
        )

        lbl = QLabel(label)
        lbl.setMinimumWidth(180)
        lbl.setFont(QFont("Segoe UI", 9, QFont.Weight.Bold))

        self.spinboxes: dict[str, QDoubleSpinBox | QSpinBox | QCheckBox] = {}
        # Display-only checkbox lives outside `spinboxes` so it's
        # always findable AND so `set_filter_locked` can leave it
        # interactable while disabling the threshold inputs. None when
        # display-only isn't supported for this row.
        self.display_only: Optional[QCheckBox] = None

        layout = QHBoxLayout(self)
        layout.setContentsMargins(4, 2, 4, 2)
        # Head widgets top-aligned: a row whose settings wrap onto a second
        # line keeps its checkboxes and name on the first (v8.0.1).
        layout.addWidget(self.toggle, 0, Qt.AlignmentFlag.AlignTop)
        # Display Only sits immediately to the right of the Filter
        # toggle so the two are visually grouped at the head of the
        # row. The two-checkbox cluster lets the user see "is this row
        # filtering, displaying, or off?" at a glance — far clearer
        # than the prior layout which buried Display Only at the far
        # right after a stretch.
        if display_only_supported:
            self.display_only = QCheckBox()
            # v9.0.0 (Phase 10): the red Display Only box is styled by the
            # theme (`QCheckBox#displayOnly`), not a per-widget stylesheet
            # — ~150 of those were parsed one by one at every start-up.
            self.display_only.setObjectName("displayOnly")
            self.display_only.setToolTip(
                "Display Only: compute and display this indicator's "
                "value in results, but bypass the filter (every ticker "
                "passes). Mutually exclusive with Filter — turning this "
                "on automatically turns Filter off."
            )
            self.display_only.setFixedWidth(20)
            layout.addWidget(self.display_only, 0, Qt.AlignmentFlag.AlignTop)
            # Mutex wiring. Both connections only fire on transitions
            # to checked, so the converse setChecked(False) doesn't
            # ping-pong (the False branch short-circuits the `on and
            # ...` check). Display Only's internal grey-out logic is
            # also called so the row's threshold inputs reflect the
            # new state.
            self.toggle.toggled.connect(self._on_filter_toggled)
            self.display_only.toggled.connect(self._on_display_only_toggled)
        layout.addWidget(lbl, 0, Qt.AlignmentFlag.AlignTop)

        # v8.0.1: the settings flow and wrap beside the row's head instead
        # of forcing one line. The series rows were up to 1,941 px wide, so
        # the panel always carried a horizontal scrollbar and could never be
        # narrower than its widest row. Each "Label: [input]" pair is ONE
        # flow item, so a wrap never separates a label from its input.
        from .flow_layout import FlowLayout
        self._params_box = QWidget()
        flow = FlowLayout(self._params_box, h_spacing=8, v_spacing=3)

        def _pair(label_widget, input_widget):
            box = QWidget()
            h = QHBoxLayout(box)
            h.setContentsMargins(0, 0, 0, 0)
            h.setSpacing(4)
            h.addWidget(label_widget)
            h.addWidget(input_widget)
            flow.addWidget(box)

        for p in params:
            if p["type"] == "checkbox":
                cb = QCheckBox(p["label"])
                cb.setChecked(p.get("default", True))
                cb.setObjectName("paramCheck")          # theme (Phase 10)
                self.spinboxes[p["name"]] = cb
                flow.addWidget(cb)
                continue

            if p["type"] == "multi":
                # v9.0.0 (Phase 11): a list of names (sectors, industries).
                # The button speaks the spin box API, so the generic wiring
                # below (value, setValue, valueChanged) covers it.
                from .multi_pick import MultiPickButton
                plbl = QLabel(p["label"] + ":")
                plbl.setObjectName("paramLabel")
                btn = MultiPickButton(f"{label} — {p['label']}", p.get("provider"),
                                      noun=p["label"].lower())
                btn.setValue(list(p.get("default") or ()))
                btn.setFixedWidth(p.get("width", 200))
                self.spinboxes[p["name"]] = btn
                _pair(plbl, btn)
                continue

            if p["type"] == "combo":
                # `choices` is list[(value, display_label)]; the stored
                # value side is what set_value / value() round-trips.
                plbl = QLabel(p["label"] + ":")
                plbl.setObjectName("paramLabel")        # theme (Phase 10)
                cb = QComboBox()
                choices = p.get("choices", [])
                for val, label in choices:
                    cb.addItem(label, userData=val)
                default_val = p.get("default")
                if default_val is not None:
                    for i in range(cb.count()):
                        if cb.itemData(i) == default_val:
                            cb.setCurrentIndex(i)
                            break
                cb.setFixedWidth(p.get("width", 160))
                self.spinboxes[p["name"]] = cb
                _pair(plbl, cb)
                continue

            plbl = QLabel(p["label"] + ":")
            plbl.setObjectName("paramLabel")            # theme (Phase 10)

            if p["type"] == "int":
                sb = QSpinBox()
                sb.setMinimum(p.get("min", 0))
                sb.setMaximum(p.get("max", 999999))
                sb.setSingleStep(p.get("step", 1))
                sb.setValue(p["default"])
            else:
                # `human`: K / M / B / T display + entry for figures in the
                # billions (v8.0.0). Decimals still set — they govern the
                # stored value's rounding, the suffix text is display only.
                sb = HumanDoubleSpinBox() if p.get("human") else QDoubleSpinBox()
                sb.setMinimum(p.get("min", 0.0))
                sb.setMaximum(p.get("max", 999999999.0))
                sb.setSingleStep(p.get("step", 0.01))
                sb.setDecimals(p.get("decimals", 2))
                sb.setValue(p["default"])
                if p.get("human"):
                    sb.setToolTip(
                        "Accepts K / M / B / T — e.g. 2.5B, 300M, -50B.")

            sb.setFixedWidth(100)
            self.spinboxes[p["name"]] = sb
            _pair(plbl, sb)

        layout.addWidget(self._params_box, 1)

    def is_enabled(self) -> bool:
        return self.toggle.isChecked()

    def is_display_only(self) -> bool:
        return self.display_only is not None and self.display_only.isChecked()

    def _on_filter_toggled(self, on: bool):
        """Mutex partner of `_on_display_only_toggled`. When the user
        flips Filter on, Display Only auto-turns off — the two states
        are conceptually exclusive (a row is either filtering OR
        passive-displaying, never both). The False branch is a no-op
        so unchecking Filter doesn't disturb Display Only."""
        if on and self.display_only is not None and self.display_only.isChecked():
            # blockSignals around setChecked so the partner toggle's
            # slot doesn't re-fire and try to undo this transition.
            self.display_only.blockSignals(True)
            try:
                self.display_only.setChecked(False)
            finally:
                self.display_only.blockSignals(False)
            # We bypassed the partner slot, so apply the grey-out
            # rollback ourselves.
            self._apply_display_only_styling(False)

    def _on_display_only_toggled(self, on: bool):
        """Apply the dimmed-input styling that makes the display-only
        state unambiguous, AND enforce the mutex with the Filter
        toggle. Filter auto-turns-off when Display Only goes on."""
        if on and self.toggle.isChecked():
            self.toggle.blockSignals(True)
            try:
                self.toggle.setChecked(False)
            finally:
                self.toggle.blockSignals(False)
        self._apply_display_only_styling(on)

    def _apply_display_only_styling(self, on: bool):
        """Display Only mode no longer greys out threshold inputs —
        the threshold is the cutoff for cell-level red-on-fail
        coloring in the results table. Threshold enablement is
        managed solely by `set_filter_locked` (the EPS/Rev beats-lock
        mutex), so we deliberately do NOT touch `setEnabled` here:
        re-enabling a locked row's inputs would defeat the lock.
        Defensive cleanup only — strip any leftover legacy greyed
        inline stylesheet that earlier versions may have applied."""
        for sb in self.spinboxes.values():
            if sb.styleSheet():
                sb.setStyleSheet("")

    def set_filter_locked(self, locked: bool):
        """Lock down the FILTER aspects of this row (the enabled
        toggle + threshold inputs) while leaving Display-Only
        clickable. Used by the EPS/Rev mutual-exclusion logic so the
        user can still display the individual quarter values
        alongside an active consec-beats filter. Threshold inputs
        stay editable in display-only mode (they're the cutoff for
        red-on-fail coloring)."""
        self.toggle.setEnabled(not locked)
        # Threshold inputs are disabled when locked but stay editable
        # in display-only mode (display-only retains the threshold
        # for cell-level red-on-fail in the results table).
        for sb in self.spinboxes.values():
            sb.setEnabled(not locked)
            if sb.styleSheet():
                sb.setStyleSheet("")
        if self.display_only is not None:
            self.display_only.setEnabled(True)

    def value(self, name: str):
        # Special-case display_only — it lives outside `spinboxes` so
        # it can stay interactable when set_filter_locked greys out
        # the threshold inputs.
        if name == "display_only":
            return self.is_display_only()
        widget = self.spinboxes[name]
        if isinstance(widget, QCheckBox):
            return widget.isChecked()
        if isinstance(widget, QComboBox):
            return widget.currentData()
        return widget.value()

    def set_enabled(self, on: bool):
        self.toggle.setChecked(on)

    def set_value(self, name: str, val):
        if name == "display_only":
            if self.display_only is not None:
                self.display_only.setChecked(bool(val))
            return
        if name in self.spinboxes:
            widget = self.spinboxes[name]
            if isinstance(widget, QCheckBox):
                widget.setChecked(bool(val))
            elif isinstance(widget, QComboBox):
                # Match by stored value (userData), not display label
                for i in range(widget.count()):
                    if widget.itemData(i) == val:
                        widget.setCurrentIndex(i)
                        break
            else:
                widget.setValue(val)


# ============================================================================
# Indicator controls panel
# ============================================================================

# The relative-strength rows. Each carries a `Scan Window` box that swaps its
# Days lookback for the scan's own Start → End range.
_RS_ROW_KEYS: tuple[str, ...] = ("rs_market", "rs_nasdaq", "rs_sector")


# Every row carrying the Series / Backward Only pair. The accelerating rows
# had them first; v6.3.0 added them to beats and growth so all three series
# filter types answer the same questions the same way.
_SERIES_ROW_KEYS: tuple = (
    "consec_eps_beats", "consec_rev_beats",
    "consec_eps_growth", "consec_rev_growth",
    "accel_eps_surp", "accel_rev_surp", "accel_eps_yoy", "accel_rev_yoy",
)


# The Period Avg / Period Max threshold controls carried by all eight series
# rows. One spec list appended to each row rather than thirty-two hand-written
# entries, so the controls cannot drift apart between filters.
#
# Each threshold is a CHECKBOX plus a spinbox, not a sentinel value. An
# earlier cut used 0.0 to mean "off", which quietly made `Avg >= 0` — a
# perfectly reasonable ask, "every quarter in the run averaged positive" —
# impossible to express. The checkbox separates "am I filtering on this" from
# "what is the bar", so every value including 0.0 and negatives is available.
#
# Both default to unchecked, so the columns still populate on every scan while
# no pre-existing preset changes which rows it selects.
_PERIOD_STATS: tuple[tuple[str, str], ...] = (
    ("period_avg", "Avg %"),
    ("period_max", "Max %"),
)


# v9.0.0: moved to the Qt-free registry (`filters/finviz.py`); the old
# names stay as aliases.
_finviz_range_fields = _reg.finviz.range_fields
_finviz_scan_params = _reg.finviz.scan_params


class IndicatorPanel(QScrollArea):
    """Scrollable panel with all indicator controls.

    v9.0.0 (Phase 10): the rows are grouped by CATEGORY (`registry.
    panel_categories`, from each family's group) and one category shows at a
    time; the v8.2.0 sections are sub-headers inside it. Every row sits in a
    slot with a star; starred rows also show in the Favorites view, which
    lists them across categories in panel order (the same row widgets —
    shown, not copied — so there is one source of truth for every value).
    Every row still exists from the start, so presets, `to_dict`,
    `build_scan_params` and every hook see exactly the v8.2.0 rows.
    `filters_changed` fires (batched) whenever a row's state changes; the
    FilterPane's chip strip and category counts listen to it."""

    # Phase 7 §7.2: emitted whenever EITHER consecutive-beats checkbox
    # toggles, with the new "any beats checked" state. Main window
    # connects this to disable / re-enable the Sequenced Run controls.
    beats_filter_toggled = pyqtSignal(bool)
    # v9.0.0 (Phase 10): any row's Filter / Display / setting changed, or a
    # star moved. Batched: one emit per event-loop pass however many
    # widgets a preset load touches.
    filters_changed = pyqtSignal()
    # v9.0.0 (Phase 10): the shown category changed (its name).
    category_changed = pyqtSignal(str)

    FAVORITES = _reg.FAVORITES

    def minimumSizeHint(self):
        """As wide as the content's own minimum plus the vertical scrollbar
        and frame, so the panel can never be squeezed into a sideways
        scrollbar (v8.0.1). Read live: expanding a section re-evaluates it."""
        hint = super().minimumSizeHint()
        inner = self.widget()
        if inner is None:
            return hint
        width = (inner.minimumSizeHint().width()
                 + self.verticalScrollBar().sizeHint().width()
                 + 2 * self.frameWidth())
        return hint.expandedTo(type(hint)(width, hint.height()))

    def __init__(self, parent=None):
        super().__init__(parent)
        # Import here to avoid a circular import via scanner → indicators →
        # config → ... at module load time.
        from ..scanner import ScanParams
        self._ScanParams = ScanParams

        self.setWidgetResizable(True)
        # Minimum width comes from the content (`minimumSizeHint`), not a
        # fixed number (v8.0.1): rows now wrap their settings, so the panel
        # needs only its widest row's head + widest single setting. The old
        # hard 580 sat under a 1,963 px row stack — a permanent sideways
        # scrollbar — and still added 580 to the window's minimum width.
        # No maximum-width cap — the user drags the top splitter to
        # resize the filter pane to whatever width is comfortable on
        # their monitor. The earlier 720px ceiling truncated long
        # rows on wide monitors and forced ellipsis on the surge
        # mode dropdown labels.

        container = QWidget()
        self.vbox = QVBoxLayout(container)
        self.vbox.setSpacing(2)
        self.vbox.setContentsMargins(6, 6, 16, 6)

        # Column-header caption above the row stack so users see at a
        # glance what the two leading checkboxes are. Aligned over the
        # first ~36px of each row (toggle is 16px + display_only 20px,
        # plus the row's left margin of 4px). The caption sits in its
        # own thin row above the first section header.
        col_header = QWidget()
        col_header_layout = QHBoxLayout(col_header)
        # v9.0.0 (Phase 10): + the star column in front of every row.
        col_header_layout.setContentsMargins(8 + self._STAR_COLUMN, 0, 0, 0)
        col_header_layout.setSpacing(0)
        small_font = QFont("Segoe UI", 7)
        f_lbl = QLabel("Filter")
        f_lbl.setFont(small_font)
        f_lbl.setObjectName("captionFilter")            # theme (Phase 10)
        f_lbl.setFixedWidth(20)
        f_lbl.setAlignment(Qt.AlignmentFlag.AlignCenter)
        d_lbl = QLabel("Display")
        d_lbl.setFont(small_font)
        d_lbl.setObjectName("captionDisplay")           # theme (Phase 10)
        d_lbl.setFixedWidth(28)
        d_lbl.setAlignment(Qt.AlignmentFlag.AlignCenter)
        col_header_layout.addWidget(f_lbl)
        col_header_layout.addWidget(d_lbl)
        col_header_layout.addStretch()
        self.vbox.addWidget(col_header)

        self.rows: dict[str, IndicatorRow] = {}
        # title -> (header button, body widget) for the collapsible
        # Finviz Additional sub-sections. Tests and preset load use it
        # to assert / restore open-closed state.
        self._collapsible_sections: dict = {}

        # v9.0.0 (Phase 10): category pages. Each page holds its title, its
        # sub-headers (the v8.2.0 sections), its collapsible finviz
        # sub-sections and its rows; only the shown category's page is
        # visible (a hidden page takes no room, so the scroll range is that
        # category's). The Favorites view shows every page with only its
        # starred rows.
        self._slots: dict = {}            # key -> QWidget (star + row)
        self._stars: dict = {}            # key -> QToolButton
        self._home: dict = {}             # key -> (category, collapsible|None)
        self._pages: dict = {}            # category -> page QWidget
        self._page_titles: dict = {}      # category -> big title QLabel
        self._fav_headers: dict = {}      # category -> small header (Favorites)
        self._subheaders: dict = {}       # category -> [QLabel]
        self._page_collapsibles: dict = {}  # category -> [title]
        self._category_keys: dict = {}    # category -> [key] (panel order)
        self._favorites: list = []
        self._current = None

        self._fav_title = QLabel(f"\u2605  {self.FAVORITES}")
        self._fav_title.setObjectName("categoryTitle")
        self._fav_empty = QLabel(
            "No favorites yet. Star a row (\u2606 at its left) in any category "
            "to pin it here; stars are shared by every preset.")
        self._fav_empty.setObjectName("panelHint")
        self._fav_empty.setWordWrap(True)
        self.vbox.addWidget(self._fav_title)
        self.vbox.addWidget(self._fav_empty)

        # Every row comes from its registry entry (`filters/`). Each row's
        # starting Filter state, control tooltips and wiring (greyouts, the
        # beats lock, Info rows' disabled Filter) are part of its entry —
        # see `_add_spec`. The finviz sub-sections start CLOSED, so a user
        # who never touches finviz filters sees a few header lines.
        for _cat, _items in _reg.panel_categories():
            self._build_page(_cat, _items)
        # `rows` keeps the v8.2.0 panel order whatever the categories show:
        # presets, `to_dict`, the run spec's defaults and every loop over
        # the rows read this order, and a saved preset must not reshuffle.
        _order = [it[1].key for it in _reg.panel_layout() if it[0] == "row"]
        self.rows = {k: self.rows[k] for k in _order}

        self.vbox.addStretch()
        self.setWidget(container)

        # Batched change notice (see `filters_changed`).
        self._change_timer = QTimer(self)
        self._change_timer.setSingleShot(True)
        self._change_timer.setInterval(0)
        self._change_timer.timeout.connect(self.filters_changed.emit)
        self._greyout_timer = QTimer(self)
        self._greyout_timer.setSingleShot(True)
        self._greyout_timer.setInterval(0)
        self._greyout_timer.timeout.connect(self.reapply_greyouts)
        for _row in self.rows.values():
            self._watch_row(_row)

        from . import filter_favorites as _ff
        self._set_favorites(_ff.load_favorites(known=self.rows), save=False)
        self.set_category(self.FAVORITES if self._favorites
                          else _reg.CATEGORY_ORDER[0])

        # Every row's built-in state, captured once the panel is complete.
        # `from_dict` restores it for any row a preset does not mention —
        # see the note there for why that matters (v8.0.0).
        self._row_defaults: dict = self.to_dict()

    # ── Phase 7 §7.2 grey-out wiring ──────────────────────────────────

    @pyqtSlot(bool)
    def _on_eps_beats_toggled(self, checked: bool):
        """Lock the FILTER aspects of the three individual EPS rows
        while beats is active, but leave Display-Only clickable so the
        user can still surface those values alongside the active beats
        filter (Phase 8 §8.5 relaxation of §7.2). Reverse on uncheck."""
        for key in ("reported_eps", "surprise_eps_dollar", "surprise_eps_pct",
                    "yoy_eps_pct"):
            row = self.rows.get(key)
            if row is not None:
                row.set_filter_locked(checked)
        self._emit_beats_state()

    @pyqtSlot(bool)
    def _on_rev_beats_toggled(self, checked: bool):
        """Mirror of _on_eps_beats_toggled for the three revenue filters."""
        for key in ("reported_rev", "surprise_rev_dollar", "surprise_rev_pct",
                    "yoy_rev_pct"):
            row = self.rows.get(key)
            if row is not None:
                row.set_filter_locked(checked)
        self._emit_beats_state()

    def _emit_beats_state(self):
        """Tell the main window whether either beats filter is active."""
        any_active = (
            self.rows["consec_eps_beats"].is_enabled()
            or self.rows["consec_rev_beats"].is_enabled()
        )
        self.beats_filter_toggled.emit(any_active)

    def is_beats_filter_active(self) -> bool:
        """Public accessor — main window uses this on startup / preset
        load to decide whether Sequenced Run should be locked."""
        return (
            self.rows["consec_eps_beats"].is_enabled()
            or self.rows["consec_rev_beats"].is_enabled()
        )

    # ── Accelerating-quarters field greyout ──────────────────────────

    def _wire_series_row(self, key: str):
        """A series row's wiring: Backward Only greys Series, each Period
        checkbox greys its threshold (v9.0.0 registry panel hook)."""
        self._wire_backward_only_fields(key)
        self._wire_period_stat_fields(key)

    def _wire_beats_row(self, key: str):
        """A beats row also locks its side's current-quarter rows."""
        self._wire_series_row(key)
        slot = (self._on_eps_beats_toggled if key == "consec_eps_beats"
                else self._on_rev_beats_toggled)
        self.rows[key].toggle.toggled.connect(slot)

    def _finviz_info_row(self, key: str):
        """Info rows are shown, never filtered: Filter is switched off
        and disabled rather than removed, keeping every row's two
        checkboxes in the same columns down the panel."""
        row = self.rows[key]
        row.toggle.setEnabled(False)
        row.toggle.setToolTip(
            "Info fields are shown, never filtered — use Display Only "
            "(the red box) to add this column to the results.")

    def _quality_proxy_row(self, key: str):
        """v9.0.0 (Phase 6): the FCF/NI proxy row explains itself on hover —
        what it measures and that its values are current, not point-in-time
        (the row's label says the latter too)."""
        from ..filters import quality as _q
        self.rows[key].setToolTip(_q.ROW_TIP)

    def _wire_backward_only_fields(self, key: str):
        """Grey out a series row's `Series` selector while `Backward Only`
        is checked. Shared by all eight series rows (beats, growth, accel).

        Backward Only anchors the series on the newest quarter that has
        data and builds only that candidate, so there is never more than
        one series to choose between — Longest and Most Recent become
        meaningless. Same visual treatment as the surge-mode greyout:
        `setEnabled(False)` plus the explicit muted stylesheet, because
        Qt's default `:disabled` rendering is nearly invisible against
        the dark theme's `#3c3c3c` inputs.
        """
        row = self.rows[key]
        backward = row.spinboxes.get("backward_only")
        selection = row.spinboxes.get("selection")
        if backward is None or selection is None:
            return

        def _apply():
            on = backward.isChecked()
            selection.setEnabled(not on)
            selection.setStyleSheet(
                IndicatorRow._GREYED_INPUT_STYLE if on else ""
            )

        backward.toggled.connect(lambda _on: _apply())
        _apply()  # Apply once with the default (Backward Only off)

    def _sync_backward_only(self):
        """Re-apply every series row's Backward-Only greyout.

        `set_value` drives the checkbox through `setChecked`, which only
        emits `toggled` on an actual state change — a preset that
        re-asserts the value a row already holds would otherwise leave
        the Series combo in the wrong enabled state. Mirrors the same
        post-load resync the beats and surge rows already do.
        """
        for key in _SERIES_ROW_KEYS:
            row = self.rows.get(key)
            if row is None:
                continue
            backward = row.spinboxes.get("backward_only")
            selection = row.spinboxes.get("selection")
            if backward is None or selection is None:
                continue
            on = backward.isChecked()
            selection.setEnabled(not on)
            selection.setStyleSheet(
                IndicatorRow._GREYED_INPUT_STYLE if on else ""
            )

    # ── Surge-mode field greyout ─────────────────────────────────────

    def _wire_surge_mode_dependent_fields(self, key: str = "surge"):
        """Connect the surge-mode combobox so only fields relevant to
        the selected algorithm are interactive.

        Per-mode field activation:
            trend     → max_dd; days / vol_mult / ig_min_pct greyed
            ignition  → max_dd, vol_mult, ig_min_pct; days greyed
            close     → days;   max_dd / vol_mult / ig_min_pct greyed
            high_low  → days;   max_dd / vol_mult / ig_min_pct greyed

        Visual: in addition to `setEnabled(False)`, apply
        `IndicatorRow._GREYED_INPUT_STYLE` so the disabled state is
        unambiguously visible on the dark theme — Qt's default
        `:disabled` look only mutes text by ~10% which is easy to
        miss on `#3c3c3c` background. The explicit style drops text
        to `#666` and background to `#2a2a2a`."""
        row = self.rows[key]
        combo = row.spinboxes["mode"]
        days_widget = row.spinboxes.get("days")
        max_dd_widget = row.spinboxes.get("max_dd")
        vol_mult_widget = row.spinboxes.get("vol_mult")
        ig_min_pct_widget = row.spinboxes.get("ig_min_pct")
        muted = IndicatorRow._GREYED_INPUT_STYLE

        def _set_state(widget, enabled: bool):
            if widget is None:
                return
            widget.setEnabled(enabled)
            widget.setStyleSheet("" if enabled else muted)

        def _apply():
            mode = combo.currentData()
            uses_dd = mode in ("trend", "ignition")
            uses_ignition = (mode == "ignition")
            uses_days = mode in ("close", "high_low")
            _set_state(max_dd_widget, uses_dd)
            _set_state(vol_mult_widget, uses_ignition)
            _set_state(ig_min_pct_widget, uses_ignition)
            _set_state(days_widget, uses_days)

        combo.currentIndexChanged.connect(lambda _i: _apply())
        _apply()  # Apply once with the default mode

    def _wire_period_stat_fields(self, key: str):
        """Grey out each Period threshold spinbox while its checkbox is off.

        Same visual treatment as the Backward-Only and surge-mode greyouts:
        `setEnabled(False)` plus the explicit muted stylesheet, because Qt's
        default `:disabled` rendering is nearly invisible against the dark
        theme's `#3c3c3c` inputs.
        """
        row = self.rows[key]
        for stat, _label in _PERIOD_STATS:
            toggle = row.spinboxes.get(f"{stat}_on")
            spin = row.spinboxes.get(f"{stat}_min")
            if toggle is None or spin is None:
                continue

            def _apply(t=toggle, s=spin):
                on = t.isChecked()
                s.setEnabled(on)
                s.setStyleSheet(
                    "" if on else IndicatorRow._GREYED_INPUT_STYLE
                )

            toggle.toggled.connect(lambda _on, f=_apply: f())
            _apply()  # Apply once with the default (unchecked)

    def _sync_period_stat_fields(self):
        """Re-apply every Period threshold greyout after a preset load.

        `set_value` drives the checkbox through `setChecked`, which only
        emits `toggled` on an actual state change — a preset that re-asserts
        a value the row already holds would otherwise leave the spinbox in
        the wrong enabled state. Mirrors `_sync_backward_only`.
        """
        for key in _SERIES_ROW_KEYS:
            row = self.rows.get(key)
            if row is None:
                continue
            for stat, _label in _PERIOD_STATS:
                toggle = row.spinboxes.get(f"{stat}_on")
                spin = row.spinboxes.get(f"{stat}_min")
                if toggle is None or spin is None:
                    continue
                on = toggle.isChecked()
                spin.setEnabled(on)
                spin.setStyleSheet(
                    "" if on else IndicatorRow._GREYED_INPUT_STYLE
                )

    # ── RS Scan Window greyout ───────────────────────────────────────

    @staticmethod
    def _apply_rs_scan_window(row: "IndicatorRow"):
        scan_window = row.spinboxes.get("scan_window")
        days = row.spinboxes.get("lookback")
        if scan_window is None or days is None:
            return
        on = scan_window.isChecked()
        days.setEnabled(not on)
        days.setStyleSheet(IndicatorRow._GREYED_INPUT_STYLE if on else "")

    def _wire_rs_scan_window(self, key: str):
        """Grey out an RS row's Days while its Scan Window box is ticked —
        the scan's Start → End range is the span then, so the lookback is
        unused. Same visual treatment as the Backward-Only greyout:
        `setEnabled(False)` plus the explicit muted stylesheet."""
        row = self.rows[key]
        scan_window = row.spinboxes.get("scan_window")
        if scan_window is None:
            return
        scan_window.setToolTip(
            "Measure relative strength over the scan's own date range "
            "(Start → End) instead of the last N days. Days is unused "
            "while this is ticked.")
        # Filter / Display Only toggles strip every input's stylesheet
        # (`_apply_display_only_styling`, `_on_filter_toggled`); these are
        # connected after the row's own slots, so they re-grey Days after it.
        signals = [scan_window.toggled, row.toggle.toggled]
        if row.display_only is not None:
            signals.append(row.display_only.toggled)
        for signal in signals:
            signal.connect(lambda _on, r=row: self._apply_rs_scan_window(r))
        self._apply_rs_scan_window(row)  # Apply once with the default (off)

    def _sync_rs_scan_window(self):
        """Re-apply every RS row's Days greyout after a preset load:
        `set_value` emits no `toggled` when a preset re-asserts the value the
        box already holds. Mirrors `_sync_backward_only`."""
        for key in _RS_ROW_KEYS:
            row = self.rows.get(key)
            if row is not None:
                self._apply_rs_scan_window(row)

    # Lookback, in periods of the chosen frequency, that a hand-picked
    # frequency resets to: one year of daily returns, two of weekly, five of
    # monthly — the last is finviz's own Beta basis.
    _BETA_FREQ_LOOKBACK = {"daily": 252, "weekly": 104, "monthly": 60}

    def _wire_beta_frequency(self, key: str = "beta_calc"):
        """Choosing Daily / Weekly / Monthly by hand resets Lookback to that
        frequency's natural span, so 252 daily periods do not silently become
        252 months. `activated` fires only on a user's choice, never on a
        preset restore, so a saved Lookback is left exactly as saved."""
        row = self.rows[key]
        combo = row.spinboxes["frequency"]
        tip = ("Beta of the stock's returns against SPY, computed from the "
               "scan's own prices as of the scan END date.\n"
               "Daily: log returns (default 252 = 1 year).\n"
               "Weekly: Friday-close returns (104 = 2 years).\n"
               "Monthly: month-end returns (60 = 5 years) — the basis of "
               "finviz's Beta, which this then matches as of the scan date.\n"
               "Price history starts ~5 years back, so a backdated monthly "
               "scan uses the months that exist.")
        combo.setToolTip(tip)
        row.spinboxes["lookback"].setToolTip(
            "Number of return periods at the chosen frequency.")

        def _on_activated(_index):
            freq = combo.currentData()
            if freq in self._BETA_FREQ_LOOKBACK:
                row.set_value("lookback", self._BETA_FREQ_LOOKBACK[freq])

        combo.activated.connect(_on_activated)

    def _add_spec(self, key: str, *, target=None):
        """Build one family's row from its registry entry (v9.0.0): its
        controls, its starting Filter state, any control tooltips, then
        its wiring hook (greyouts, locks)."""
        spec = _reg.get(key)
        self._add(key, spec.label, [prm.control_spec() for prm in spec.params],
                  display_only_supported=spec.display_only_supported,
                  target=target)
        row = self.rows[key]
        if not spec.default_enabled:
            row.set_enabled(False)
        for prm in spec.params:
            if prm.tooltip:
                row.spinboxes[prm.name].setToolTip(prm.tooltip)
        # v9.0.0 (Phase 12): hovering a row explains what it measures (its
        # column's header tooltip) and flags today's-values families; inputs
        # without a tooltip of their own show the row's. A panel hook may
        # set its own text after this.
        if not row.toolTip():
            tip = _reg.row_tooltip(key, HEADER_TOOLTIPS)
            if tip:
                row.setToolTip(tip)
        if spec.panel_hook:
            getattr(self, spec.panel_hook)(key)
        return row

    def _add(self, key: str, label: str, params: list[dict],
             *, display_only_supported: bool = True, target=None):
        row = IndicatorRow(label, params,
                           display_only_supported=display_only_supported)
        self.rows[key] = row
        # v9.0.0 (Phase 10): the row sits in a slot behind its star.
        slot = QWidget()
        slot.setObjectName("rowSlot")
        slot.setAttribute(Qt.WidgetAttribute.WA_StyledBackground, True)
        h = QHBoxLayout(slot)
        h.setContentsMargins(0, 0, 0, 0)
        h.setSpacing(self._STAR_SPACING)
        star = QToolButton()
        star.setObjectName("starButton")
        star.setCheckable(True)
        star.setAutoRaise(True)
        star.setFixedSize(self._STAR_WIDTH, 22)
        star.setFocusPolicy(Qt.FocusPolicy.NoFocus)
        star.toggled.connect(lambda on, _k=key: self._on_star_toggled(_k, on))
        self._paint_star(star, False)
        h.addWidget(star, 0, Qt.AlignmentFlag.AlignTop)
        h.addWidget(row, 1)
        self._slots[key] = slot
        self._stars[key] = star
        (target if target is not None else self.vbox).addWidget(slot)

    def _collapsible(self, title: str, *, expanded: bool = False,
                     parent_layout=None):
        """A collapsing sub-section; returns the layout to add rows into.

        The Finviz Additional block carries 80 filter rows. Laid out flat that
        is an unusable wall of spinboxes, so each sub-section collapses and
        all of them start CLOSED — a user who never touches finviz filters
        should see eight header lines, not eighty rows.

        The header is a checkable QPushButton rather than a QToolButton with
        an arrow: this panel already styles QPushButton headers elsewhere, and
        a checkable button gives the open/closed state for free.
        """
        # v9.0.0 (Phase 10): "&" doubled — a button reads a lone "&" as a
        # shortcut marker, so "Growth & Estimates" showed without its "&"
        # and claimed Alt+Space (the window menu's key).
        shown = title.replace("&", "&&")
        btn = QPushButton(f"  ▸  {shown}")
        btn.setCheckable(True)
        btn.setChecked(bool(expanded))
        # v9.0.0 (Phase 10): styled by the theme (`collapseHeader`).
        btn.setObjectName("collapseHeader")
        body = QWidget()
        body_layout = QVBoxLayout(body)
        body_layout.setContentsMargins(10, 0, 0, 0)
        body_layout.setSpacing(2)
        body.setVisible(bool(expanded))

        def _toggle(on: bool, _b=btn, _w=body, _t=shown):
            _w.setVisible(on)
            _b.setText(f"  {'▾' if on else '▸'}  {_t}")

        btn.toggled.connect(_toggle)
        _toggle(bool(expanded))
        target = parent_layout if parent_layout is not None else self.vbox
        target.addWidget(btn)
        target.addWidget(body)
        self._collapsible_sections[title] = (btn, body)
        return body_layout

    # ── v9.0.0 (Phase 10): categories, Favorites, stars ─────────────────

    _STAR_WIDTH = 20
    _STAR_SPACING = 2
    _STAR_COLUMN = _STAR_WIDTH + _STAR_SPACING
    _FLASH_MS = 1200

    def _build_page(self, cat: str, items) -> None:
        page = QWidget()
        page.setObjectName("categoryPage")
        lay = QVBoxLayout(page)
        lay.setContentsMargins(0, 0, 0, 0)
        lay.setSpacing(2)
        title = QLabel(cat)
        title.setObjectName("categoryTitle")
        fav_head = QLabel(cat)
        fav_head.setObjectName("favoritesGroup")
        fav_head.setVisible(False)
        lay.addWidget(title)
        lay.addWidget(fav_head)
        self._pages[cat] = page
        self._page_titles[cat] = title
        self._fav_headers[cat] = fav_head
        self._subheaders[cat] = []
        self._page_collapsibles[cat] = []
        self._category_keys[cat] = []
        body = None
        for it in items:
            if it[0] == "sub":
                lbl = QLabel(it[1])
                lbl.setObjectName("subHeader")
                lay.addWidget(lbl)
                self._subheaders[cat].append(lbl)
                body = None
            elif it[0] == "collapsible":
                body = self._collapsible(it[1], parent_layout=lay)
                self._page_collapsibles[cat].append(it[1])
            else:
                _kind, spec, sub = it
                self._add_spec(spec.key, target=body if sub else lay)
                self._home[spec.key] = (cat, sub)
                self._category_keys[cat].append(spec.key)
        page.setVisible(False)
        self.vbox.addWidget(page)

    def _watch_row(self, row: "IndicatorRow") -> None:
        """Every control of `row` queues one batched `filters_changed`."""
        row.toggle.toggled.connect(self._queue_change)
        if row.display_only is not None:
            row.display_only.toggled.connect(self._queue_change)
            # Connected after the row's own slot (made in its __init__), so
            # this runs after `_apply_display_only_styling` has stripped
            # the inputs' stylesheets: the greyouts come back.
            row.display_only.toggled.connect(self._queue_greyouts)
        for w in row.spinboxes.values():
            if isinstance(w, QCheckBox):
                w.toggled.connect(self._queue_change)
            elif isinstance(w, QComboBox):
                w.currentIndexChanged.connect(self._queue_change)
            else:
                w.valueChanged.connect(self._queue_change)

    def _queue_change(self, *_args) -> None:
        self._change_timer.start()

    def _queue_greyouts(self, *_args) -> None:
        self._greyout_timer.start()

    # Favorites ----------------------------------------------------------

    @staticmethod
    def _paint_star(star: QToolButton, on: bool) -> None:
        star.setText("\u2605" if on else "\u2606")
        star.setProperty("starred", bool(on))
        star.setToolTip(
            "Starred: this row also shows in Favorites (click to unstar). "
            "Stars are shared by every preset and never saved in one."
            if on else
            "Star this row to pin it to the Favorites category. Stars are "
            "shared by every preset and never saved in one.")
        style = star.style()
        style.unpolish(star)
        style.polish(star)

    def favorites(self) -> list:
        """The starred row keys, in panel order."""
        fav = set(self._favorites)
        return [k for cat in self._category_keys for k in self._category_keys[cat]
                if k in fav]

    def _set_favorites(self, keys, *, save: bool = True) -> None:
        keep = [k for k in keys if k in self.rows]
        self._favorites = keep
        fav = set(keep)
        for key, star in self._stars.items():
            on = key in fav
            if star.isChecked() != on:
                star.blockSignals(True)
                star.setChecked(on)
                star.blockSignals(False)
            self._paint_star(star, on)
        if save:
            from . import filter_favorites as _ff
            _ff.save_favorites(self.favorites())
        if self._current is not None:
            self._apply_view()
        self._queue_change()

    def set_favorite(self, key: str, on: bool) -> None:
        if key not in self.rows:
            raise KeyError(key)
        cur = [k for k in self._favorites if k != key]
        if on:
            cur.append(key)
        self._set_favorites(cur)

    def _on_star_toggled(self, key: str, on: bool) -> None:
        self.set_favorite(key, on)

    # Categories ---------------------------------------------------------

    def categories(self) -> list:
        """Favorites first, then every category in panel order."""
        return [self.FAVORITES] + list(self._pages)

    def current_category(self) -> str:
        return self._current

    def category_of_row(self, key: str) -> str:
        return self._home[key][0]

    def category_keys(self, cat: str) -> list:
        if cat == self.FAVORITES:
            return self.favorites()
        return list(self._category_keys[cat])

    def set_category(self, cat: str) -> None:
        if cat != self.FAVORITES and cat not in self._pages:
            raise KeyError(cat)
        changed = cat != self._current
        self._current = cat
        self._apply_view()
        if changed:
            self.verticalScrollBar().setValue(0)
            self.category_changed.emit(cat)

    def _apply_view(self) -> None:
        fav_view = self._current == self.FAVORITES
        fav = set(self._favorites)
        self._fav_title.setVisible(fav_view)
        self._fav_empty.setVisible(fav_view and not fav)
        for cat, page in self._pages.items():
            keys = self._category_keys[cat]
            starred = [k for k in keys if k in fav]
            if fav_view:
                page.setVisible(bool(starred))
                self._page_titles[cat].setVisible(False)
                self._fav_headers[cat].setVisible(bool(starred))
                for lbl in self._subheaders[cat]:
                    lbl.setVisible(False)
                for title in self._page_collapsibles[cat]:
                    btn, body = self._collapsible_sections[title]
                    btn.setVisible(False)
                    body.setVisible(any(k in fav and self._home[k][1] == title
                                        for k in keys))
                for k in keys:
                    self._slots[k].setVisible(k in fav)
            else:
                page.setVisible(cat == self._current)
                if cat != self._current:
                    continue
                self._page_titles[cat].setVisible(True)
                self._fav_headers[cat].setVisible(False)
                for lbl in self._subheaders[cat]:
                    lbl.setVisible(True)
                for title in self._page_collapsibles[cat]:
                    btn, body = self._collapsible_sections[title]
                    btn.setVisible(True)
                    body.setVisible(btn.isChecked())
                for k in keys:
                    self._slots[k].setVisible(True)

    # Active rows, counts, go-to ------------------------------------------

    def row_mode(self, key: str):
        """"filter", "display" or None for one row."""
        row = self.rows[key]
        if row.is_enabled():
            return "filter"
        if row.is_display_only():
            return "display"
        return None

    def active_rows(self) -> list:
        """`[(key, "filter" | "display")]` for every live row, in panel
        order (category by category)."""
        out = []
        for cat in self._category_keys:
            for k in self._category_keys[cat]:
                mode = self.row_mode(k)
                if mode:
                    out.append((k, mode))
        return out

    def category_counts(self) -> dict:
        """{category: live rows in it}; Favorites counts its live rows."""
        live = {k for k, _m in self.active_rows()}
        out = {self.FAVORITES: sum(1 for k in self._favorites if k in live)}
        for cat, keys in self._category_keys.items():
            out[cat] = sum(1 for k in keys if k in live)
        return out

    def switch_off(self, key: str) -> None:
        """Filter and Display Only both off for one row (the chip's ×).
        The greyouts re-apply after the row's own slots have run."""
        row = self.rows[key]
        if row.display_only is not None and row.display_only.isChecked():
            row.display_only.setChecked(False)
        if row.toggle.isChecked():
            row.toggle.setChecked(False)
        self.reapply_greyouts()

    def go_to_row(self, key: str) -> None:
        """Show `key`'s row: its category (or stay in Favorites when it is
        starred and Favorites is shown), its finviz sub-section opened,
        scrolled into view and briefly highlighted."""
        cat, sub = self._home[key]
        if not (self._current == self.FAVORITES and key in self._favorites):
            self.set_category(cat)
            if sub:
                btn, _body = self._collapsible_sections[sub]
                if not btn.isChecked():
                    btn.setChecked(True)
        slot = self._slots[key]
        lay = self.widget().layout()
        if lay is not None:
            lay.activate()
        self.ensureWidgetVisible(slot, 0, 40)
        self._flash(slot)

    def _flash(self, slot: QWidget) -> None:
        def _set(on: bool, _s=slot):
            try:
                _s.setProperty("flash", on)
                _s.style().unpolish(_s)
                _s.style().polish(_s)
            except RuntimeError:          # the window closed meanwhile
                pass
        _set(True)
        QTimer.singleShot(self._FLASH_MS, lambda: _set(False))

    def build_scan_params(self, start: date, end: date,
                          earnings_dates_only: bool = False,
                          earnings_data_only: bool = False,
                          match_color_tolerance_days: int = 1,
                          score_config: dict | None = None):
        """Read all controls and build a ScanParams.

        Both `earnings_dates_only` and `earnings_data_only` come from
        MainWindow toolbar checkboxes (replace the per-row
        include_no_data flags). When True, the corresponding subset of
        earnings filters require actual data; when False (default),
        NaN passes those filters cleanly so non-earnings filters can
        still operate on tickers Zacks doesn't cover.

        `match_color_tolerance_days` (0–7) is the fuzzy tolerance for
        matching an indicator date against an earnings report date in
        the ResultsTable color-pairing. Default 1 — covers timing
        offsets like after-hours report vs next-day price reaction.
        Persisted via QSettings; passed through from MainWindow.

        `score_config` (v9.0.0) is the composite score's settings as JSON
        (`scoring.ScoreConfig.to_json`); MainWindow owns them, like the
        colour rules. None = scoring off."""
        return self._ScanParams(
            start_date=start,
            end_date=end,
            earnings_dates_only=earnings_dates_only,
            earnings_data_only=earnings_data_only,
            match_color_tolerance_days=int(match_color_tolerance_days),
            score_config=dict(score_config or {}),
            # Every family's toggles and parameters, read off its row the
            # way its registry entry declares (`Param.read`), plus the
            # finviz_filters dict.
            **_reg.build_kwargs(self.rows),
        )

    def to_dict(self) -> dict:
        """Serialize all control states to a dict (for preset save)."""
        out = {}
        for key, row in self.rows.items():
            entry = {"enabled": row.is_enabled()}
            # Phase 8 §8.5: persist display-only state when the row
            # supports it. Stored as `display_only` so legacy presets
            # without the key just default to False on load.
            if row.display_only is not None:
                entry["display_only"] = row.is_display_only()
            for pname, sb in row.spinboxes.items():
                if isinstance(sb, QCheckBox):
                    entry[pname] = sb.isChecked()
                elif isinstance(sb, QComboBox):
                    # Persist the stored value (combo userData), not the
                    # display label, so future label changes don't break
                    # saved presets.
                    entry[pname] = sb.currentData()
                else:
                    entry[pname] = sb.value()
            out[key] = entry
        return out

    def from_dict(self, d: dict, *, preset_version=None):
        """Restore control states from a dict (for preset load).

        Legacy-preset migration (surge row): pre-trend-mode presets
        store `use_hl: bool`. If we see one without a `mode` key, map
        it to the equivalent new mode value. Newer presets save `mode`
        directly and the boolean is ignored.

        Legacy-preset migration (finviz rows, v8.0.0): presets stamped
        before schema 7 were written against the v7 spinbox ranges. A bound
        they left OPEN (at the old limit) is mapped to the new limit so it
        stays open; see `finviz_snapshot.migrate_v7_bounds` for why a plain
        restore would silently turn it into a real filter.

        Opt-in: only a caller that knows the dict came from an old preset
        FILE passes `preset_version` (MainWindow's preset loader does). The
        default None means "current", deliberately — a v8 dict run through
        the migration would have its genuine "Income >= 0" (0.0 is a v7
        limit) turned back into an open bound, the very bug being fixed.
        """
        # The migrations and default-filling live in `panel_state` (v9.0.0,
        # Phase 8) so the headless run spec restores a preset exactly as this
        # panel does. In restore order:
        #   * v7 finviz bounds (opt-in via `preset_version`, see above);
        #   * rows the preset does not mention reset to their built-in
        #     defaults (v8.0.0), not left as the session had them. `to_dict`
        #     writes EVERY row, so a row absent from a saved preset did not
        #     exist when it was saved and its only truthful reading is "off";
        #     leaving it in its session state made a preset's scan depend on
        #     whatever was clicked before loading it;
        #   * the surge row's legacy `use_hl` mapped onto `mode`;
        #   * a row the preset DOES mention may still predate some of its
        #     settings (Series / Backward Only v6.3.0, Period Avg / Max
        #     v6.4.0, Beta's Returns v8.0.0; `display_only` itself is missing
        #     from the oldest files): those fall back to the built-in default,
        #     defaults first so the preset's own values win and the restore
        #     order stays the row's declared order.
        defaults = getattr(self, "_row_defaults", None) or {}
        d = _panel_state.prepare_entries(d, defaults,
                                         preset_version=preset_version)

        for key, entry in d.items():
            if key not in self.rows:
                continue
            row = self.rows[key]
            row.set_enabled(entry.get("enabled", True))
            for pname, val in entry.items():
                if pname == "enabled":
                    continue
                row.set_value(pname, val)
        # Every greyout re-applied (v9.0.0 Phase 10: one method, shared with
        # the chip's × and the Display Only toggle).
        self.reapply_greyouts()

    def reapply_greyouts(self) -> None:
        """Re-derive every row greyout from the controls' current values.

        Needed whenever widgets were set without the signal that normally
        greys them (a preset re-asserting a value emits nothing), and after
        IndicatorRow's own Display Only slot, which strips per-input
        stylesheets — the muted look of a greyed input included."""
        # Phase 7 §7.2: reapply grey-out after preset load. set_enabled
        # only fires the `toggled` signal on a state change, so a preset
        # that re-asserts the same beats state needs a manual sync to
        # land the per-row disabled flags.
        self._on_eps_beats_toggled(self.rows["consec_eps_beats"].is_enabled())
        self._on_rev_beats_toggled(self.rows["consec_rev_beats"].is_enabled())
        # Same reason: a preset that re-asserts a Backward Only value the
        # row already holds emits no `toggled`, so the Series combo's
        # enabled state has to be re-derived explicitly.
        self._sync_backward_only()
        # Same reason again for the Period Avg / Max threshold pairs: the
        # spinbox greyout is driven by a checkbox that emits nothing when a
        # preset re-asserts its current value.
        self._sync_period_stat_fields()
        # And for the RS rows' Days, greyed while Scan Window is ticked.
        self._sync_rs_scan_window()
        # Resync surge field-greyout after loading. Mirror
        # `_wire_surge_mode_dependent_fields` — apply the same explicit
        # muted style so a preset that lands on trend mode greys days
        # visibly (and vice versa).
        if "surge" in self.rows and "mode" in self.rows["surge"].spinboxes:
            row = self.rows["surge"]
            mode = row.value("mode")
            days_widget = row.spinboxes.get("days")
            max_dd_widget = row.spinboxes.get("max_dd")
            vol_mult_widget = row.spinboxes.get("vol_mult")
            ig_min_pct_widget = row.spinboxes.get("ig_min_pct")
            muted = IndicatorRow._GREYED_INPUT_STYLE
            uses_dd = mode in ("trend", "ignition")
            uses_ignition = (mode == "ignition")
            uses_days = mode in ("close", "high_low")
            for w, on in (
                (days_widget, uses_days),
                (max_dd_widget, uses_dd),
                (vol_mult_widget, uses_ignition),
                (ig_min_pct_widget, uses_ignition),
            ):
                if w is None:
                    continue
                w.setEnabled(on)
                w.setStyleSheet("" if on else muted)


# ============================================================================
# Results table
# ============================================================================

# Column definitions: (header, dict_key, format_func), generated from the
# registry (v9.0.0) in the v8.2.0 order. Date sub-columns sit immediately
# right of the indicator they index; the finviz snapshot columns come
# last, from the same taxonomy as the panel's finviz rows, prefixed "FV "
# so a scraped static value is never mistaken for a per-period one.
RESULT_COLUMNS = _reg.result_columns()
_finviz_result_columns = _reg.finviz.result_columns
# Header / formatter by key (the score tooltip names and formats factors).
_RESULT_HEADERS: dict = {k: h for h, k, _f in RESULT_COLUMNS}
_RESULT_FORMATS: dict = {k: f for _h, k, f in RESULT_COLUMNS}

# The four accelerating filters' column prefixes, in RESULT_COLUMNS
# order. Used by the match-colour anchoring below.
_ACCEL_COLUMN_PREFIXES: tuple[str, ...] = (
    "accel_eps_surp", "accel_rev_surp", "accel_eps_yoy", "accel_rev_yoy",
)

# Every accelerating column key -> the prefix it belongs to, so a cell
# can find its series' `_{prefix}_start_date` / `_end_date` anchors.
_ACCEL_KEY_TO_PREFIX: dict[str, str] = {
    f"{p}_{suffix}": p
    for p in _ACCEL_COLUMN_PREFIXES
    for suffix in ("len", "span", "vals")
}
# v8.0.0: the growth filters' Span / V cells condense a run exactly as the
# accelerating ones do, so they anchor the same way. The growth COUNT cell is
# deliberately left out — it never took part in date matching and still
# does not.
_ACCEL_KEY_TO_PREFIX.update({
    f"{p}_{suffix}": p
    for p in ("consec_eps_growth", "consec_rev_growth")
    for suffix in ("span", "vals")
})
# Period column intentionally absent — the timeframe selector dropdown above
# the results table now identifies which period is being viewed. Multi-period
# Excel/CSV exports re-add a `Period` column at write time when needed.

# Date column keys (used by export's "Add News columns" feature). Phase 8
# §8.4: Last Report Date joins this list so an export with News on inserts
# a News_LastReportDate placeholder to its right.
DATE_COLUMN_KEYS = {
    "gain_start_date", "up_gap_start_date", "down_gap_start_date",
    "max_gap_date", "min_gap_date", "surge_start_date",
    "last_report_date",
}


# ── Earnings column TYPES (the "Hide Q Columns" dropdown) ───────────────
#
# A *type* collapses a dimension the user does not want to tick off one cell
# at a time. Two dimensions exist:
#
#   * the quarter index — "Q-X Reported EPS" covers q1_reported_eps through
#     q20_reported_eps, which is the whole point of the control;
#   * the filter family — the eight series filters each emit the same handful
#     of roles (a count, a span, a value pair, an average, a maximum), so the
#     roles group across filters rather than listing 32 near-identical rows.
#
# To hide one individual column instead, the header right-click menu already
# does that and is unaffected by any of this.
#
# Ordering here is the order the dropdown shows, chosen to read top-to-bottom
# as EPS block, Rev block, then the series roles.
_Q_TYPE_LABELS: tuple[tuple[str, str], ...] = (
    ("q_report_date_eps",     "Q-X Date (EPS)"),
    ("q_reported_eps",        "Q-X Reported EPS"),
    ("q_estimated_eps",       "Q-X Est EPS"),
    ("q_surprise_eps_dollar", "Q-X Surp EPS $"),
    ("q_surprise_eps_pct",    "Q-X Surp EPS %"),
    ("q_yoy_eps_pct",         "Q-X YoY EPS %"),
    ("q_report_date_rev",     "Q-X Date (Rev)"),
    ("q_reported_rev",        "Q-X Reported Rev"),
    ("q_estimated_rev",       "Q-X Est Rev"),
    ("q_surprise_rev_dollar", "Q-X Surp Rev $"),
    ("q_surprise_rev_pct",    "Q-X Surp Rev %"),
    ("q_yoy_rev_pct",         "Q-X YoY Rev %"),
)

# Exact keys per series role. Written out rather than derived from a suffix
# so a future column whose name merely ends in "_span" cannot join a group by
# accident, and so the count row can hold three differently-named keys
# (`_beats`, `_growth`, `_len`) that mean the same thing.
_SERIES_PREFIXES: tuple[str, ...] = (
    "consec_eps_beats", "consec_rev_beats",
    "consec_eps_growth", "consec_rev_growth",
    "accel_eps_surp", "accel_rev_surp", "accel_eps_yoy", "accel_rev_yoy",
)
_ACCEL_PREFIXES: tuple[str, ...] = (
    "accel_eps_surp", "accel_rev_surp", "accel_eps_yoy", "accel_rev_yoy",
)

# Grouped PER FILTER, not per role: a filter's whole output is one tick.
# Typical use is a handful of series filters running together, so "stop
# showing me this filter" is the operation worth one click; hiding the Span
# of every accelerating filter at once is not. Individual columns remain
# hideable through the header right-click menu.
#
# Each entry covers every column its filter emits — the count under whichever
# of the three names that filter uses (`_beats`, `_growth`, `_len`), plus the
# accel-only span / values pair, plus both Period columns.
def _series_filter_keys(prefix: str) -> frozenset:
    count_key = f"{prefix}_len" if prefix in _ACCEL_PREFIXES else prefix
    keys = {count_key, f"{prefix}_period_avg", f"{prefix}_period_max"}
    if prefix in _ACCEL_PREFIXES or "_growth" in prefix:
        keys |= {f"{prefix}_span", f"{prefix}_vals"}
        # v8.0.2: "all cols" means all — the run's Start / End dates too,
        # though they also have a "Dates" tick of their own below.
        keys |= {f"{prefix}_start_date", f"{prefix}_end_date"}
    return frozenset(keys)


_SERIES_TYPE_LABELS: tuple[tuple[str, str], ...] = (
    _reg.quarter_series.series_type_labels())

_SERIES_TYPE_KEYS: dict[str, frozenset] = {
    f"series_{prefix}": _series_filter_keys(prefix)
    for prefix in _SERIES_PREFIXES
}

# v8.0.2 — one "Dates" tick per non-beats earnings filter (the user's
# choice). Every one of these is HIDDEN BY DEFAULT: the user's rule is that
# all earnings filters produce a date column but only the beats rows show
# theirs (the Q-X Dates) unless asked. A date column of a series filter also
# belongs to that filter's "(all cols)" type, so it has two ticks; it is
# hidden when either is.
_DATE_TYPE_PREFIXES: tuple[str, ...] = (
    _reg.quarter_series.date_type_prefixes())
_DATE_TYPE_LABELS: tuple[tuple[str, str], ...] = (
    (("dates_last_report", "Last Report Date"),)
    + _reg.quarter_series.date_type_labels())
_DATE_TYPE_KEYS: dict[str, frozenset] = {
    "dates_last_report": frozenset({"last_report_date"}),
    **{f"dates_{p}": frozenset({f"{p}_start_date", f"{p}_end_date"})
       for p in _DATE_TYPE_PREFIXES},
}

# v9.0.0 (Phase 4.5): the current quarter's analyst estimates, one tick per
# side. The Q-X estimates are the `q_estimated_*` types above.
_CURR_EST_TYPE_LABELS: tuple[tuple[str, str], ...] = (
    ("curr_estimated_eps", "Curr Est EPS"),
    ("curr_estimated_rev", "Curr Est Rev"),
)
_CURR_EST_TYPE_KEYS: dict[str, frozenset] = {
    "curr_estimated_eps": frozenset({"estimated_eps"}),
    "curr_estimated_rev": frozenset({"estimated_rev"}),
}
#: The estimate types (current and Q-X): hidden by default.
ESTIMATE_EARNINGS_TYPES: frozenset = frozenset(
    {"q_estimated_eps", "q_estimated_rev"} | set(_CURR_EST_TYPE_KEYS))

#: Types hidden unless the user unticks them (MainWindow keeps the set of
#: those it was asked to show).
DEFAULT_HIDDEN_EARNINGS_TYPES: frozenset = (
    frozenset(_DATE_TYPE_KEYS) | ESTIMATE_EARNINGS_TYPES)

#: The series filters' Start / End report-date columns. Real report dates, so
#: they anchor their own date-match colour like Last Report Date does.
_RUN_DATE_KEYS: frozenset = frozenset(
    k for p in _DATE_TYPE_PREFIXES
    for k in (f"{p}_start_date", f"{p}_end_date"))

#: Every Q-X Date column but Q-1's, EPS and Rev alike — the "Q-1 Dates Only"
#: quick-select (2026-10-18). A rule rather than a list of keys, so it covers
#: however many quarters a later scan draws. A Q-k Date (k >= 2) belongs to
#: this AND its own "Q-X Date" type, and is hidden when either is ticked.
#: Deliberately NOT a `q_` id: the colour-rule editor turns every `q_` type
#: into a `q{k}_<suffix>` column template.
OLDER_Q_DATES_TYPE = "older_q_dates"
_OLDER_Q_DATE_SUFFIXES: frozenset = frozenset(
    {"report_date_eps", "report_date_rev"})

EARNINGS_COLUMN_TYPES: tuple[tuple[str, str], ...] = (
    ((OLDER_Q_DATES_TYPE, "Q-X Dates except Q-1"),)
    + _Q_TYPE_LABELS + _SERIES_TYPE_LABELS + _DATE_TYPE_LABELS
    + _CURR_EST_TYPE_LABELS
)
EARNINGS_COLUMN_TYPE_LABELS: dict[str, str] = dict(EARNINGS_COLUMN_TYPES)

# Reverse index: exact key -> every series / date type it belongs to, in
# menu order. Built once at import.
_KEY_TO_TYPES: dict[str, tuple] = {}
for _type_id, _keys in list(_SERIES_TYPE_KEYS.items()) + list(
        _DATE_TYPE_KEYS.items()) + list(_CURR_EST_TYPE_KEYS.items()):
    for _key in _keys:
        _KEY_TO_TYPES[_key] = _KEY_TO_TYPES.get(_key, ()) + (_type_id,)
del _type_id, _keys, _key


def earnings_column_types_of(key: str) -> tuple:
    """Every hideable earnings type a results column belongs to — usually
    one, two for a series filter's Start / End date (v8.0.2). Empty for a
    column the taxonomy does not cover, which keeps it visible: the safe
    direction to fail."""
    hits = _KEY_TO_TYPES.get(key)
    if hits:
        return hits
    m = _Q_COL_RE.match(key)
    if m is None:
        return ()
    type_id = f"q_{m.group(2)}"
    if type_id not in EARNINGS_COLUMN_TYPE_LABELS:
        return ()
    if m.group(2) in _OLDER_Q_DATE_SUFFIXES and int(m.group(1)) >= 2:
        return (type_id, OLDER_Q_DATES_TYPE)
    return (type_id,)


def earnings_column_type_of(key: str):
    """The first hideable type a results column belongs to, or None. Use
    `earnings_column_types_of` to decide whether a column is hidden."""
    hits = earnings_column_types_of(key)
    return hits[0] if hits else None


def present_earnings_column_types(columns) -> list:
    """`[(type_id, label, n_columns)]` for the types present in `columns`.

    Drives the dropdown's contents so it only ever offers types this scan
    actually produced. `columns` is an unfiltered (header, key, fmt) build —
    pass the layout BEFORE hiding is applied, or a type disappears from the
    menu the moment it is ticked and can never be un-ticked.
    """
    counts: dict[str, int] = {}
    for _h, key, _f in columns:
        for type_id in earnings_column_types_of(key):
            counts[type_id] = counts.get(type_id, 0) + 1
    return [
        (tid, EARNINGS_COLUMN_TYPE_LABELS[tid], counts[tid])
        for tid, _label in EARNINGS_COLUMN_TYPES
        if tid in counts
    ]


# ── Finviz column CATEGORIES (the "Hide FV Columns" dropdown, v8.0.0) ─────
#
# Same idea as the earnings types above, one level coarser: a category is a
# whole heading of the panel (Options, Valuation, ..., Info), so one tick
# hides every FV column that heading produced. The partition comes from
# `finviz_snapshot.COLUMN_GROUPS`, the same structure the panel and the
# column list are built from, so the three cannot drift apart.
#
# Type ids are prefixed `fv_` and the earnings ids are `q_` / `series_`, so
# both families share ONE hidden-type set on the results table without any
# chance of an id meaning two things.
def _fv_column_type_labels() -> tuple:
    from .. import finviz_snapshot as _fvs
    return tuple(
        (f"fv_{gid}", title) for gid, title, _keys in _fvs.COLUMN_GROUPS
    )


FV_COLUMN_TYPES: tuple[tuple[str, str], ...] = _fv_column_type_labels()
FV_COLUMN_TYPE_LABELS: dict[str, str] = dict(FV_COLUMN_TYPES)


def fv_column_type_of(key: str):
    """The FV category a results column belongs to, or None.

    None for every non-finviz column — including `beta_calc`, which lives
    under the Options heading in the panel but is computed, not scraped.
    """
    from .. import finviz_snapshot as _fvs
    gid = _fvs.GROUP_OF.get(key)
    return None if gid is None else f"fv_{gid}"


def present_fv_column_types(columns) -> list:
    """`[(type_id, label, n_columns)]` for the FV categories in `columns`.

    Same contract as `present_earnings_column_types`: pass the layout BEFORE
    hiding is applied, or a category drops out of the menu the moment it is
    ticked and can never be un-ticked.
    """
    counts: dict[str, int] = {}
    for _h, key, _f in columns:
        type_id = fv_column_type_of(key)
        if type_id is not None:
            counts[type_id] = counts.get(type_id, 0) + 1
    return [
        (tid, FV_COLUMN_TYPE_LABELS[tid], counts[tid])
        for tid, _label in FV_COLUMN_TYPES
        if tid in counts
    ]


def column_type_of(key: str):
    """The first hideable type of a column across BOTH families, or None."""
    return earnings_column_type_of(key) or fv_column_type_of(key)


def column_types_of(key: str) -> tuple:
    """Every hideable type of a column across BOTH families."""
    fv = fv_column_type_of(key)
    return earnings_column_types_of(key) + ((fv,) if fv else ())


def is_type_hidden(key: str, hidden_types) -> bool:
    """True when ANY of the column's types is in `hidden_types` (v8.0.2: a
    series filter's Start / End date has two)."""
    return any(t in hidden_types for t in column_types_of(key))


def _format_optional(val, fmt) -> str:
    """Format a possibly-None / NaN cell value, returning '' for missing."""
    if val is None:
        return ""
    try:
        if pd.isna(val):
            return ""
    except (TypeError, ValueError):
        pass
    try:
        return fmt(val)
    except Exception:
        return str(val)


# Audit L10: precompiled patterns for the dynamic-column extraction.
# `_Q_COL_RE` matches `q{int}_{rest}`, capturing both halves so the helper
# below can decide membership without splitting + rejoining strings.
_Q_COL_RE = re.compile(r"^q(\d+)_(.+)$")


# Columns that always appear regardless of which filters are enabled —
# the row identity / sort-anchor cluster. Everything else gets filtered
# out unless its key is present in the result DataFrame (which means
# `_compute_ticker` populated it, which means the matching filter /
# indicator was enabled).
_ALWAYS_VISIBLE_KEYS = {
    "symbol", "close", "pct_gain", "gain_start_date",
}

# The only column the user may NOT hide (v8.0.0). Everything downstream of a
# row — Send to Watchlist, the HOTKEY sender, row selection, the TXT export —
# reads the ticker from it. Close / % Gain / Gain Start stay in
# `_ALWAYS_VISIBLE_KEYS` (they are always LAID OUT, data or not) but became
# hideable in v8.0.0; before that every one of the four was locked.
_UNHIDEABLE_KEYS = frozenset({"symbol"})


# ── Match-color anchoring (generalized 2026-05) ─────────────────────
#
# When an indicator date matches an earnings report date, the cell
# containing that date gets a palette color from `_ALIGN_PALETTE`.
# Generalized: every CELL has an "anchor date" — the date that drives
# the color for that cell — and every cell whose anchor matches gets
# colored. This means the entire "unit" (gap value + gap date, Q-i
# triplet of date + reported + surp $ + surp %) shares one color when
# the unit's date is part of an alignment match.
#
# Anchor relationships:
#   - Date columns anchor themselves (their own value is the anchor).
#   - Static indicator value columns map to their date column via
#     `_INDICATOR_VALUE_TO_DATE` (e.g., max_gap_pct → max_gap_date).
#   - Q-i value columns anchor to the same-quarter date column
#     (e.g., q3_reported_eps → q3_report_date_eps).
#   - Most-recent earnings columns anchor to last_report_date if
#     present, falling back to q1_report_date_eps / q1_report_date_rev
#     when last_report_date is suppressed (which happens when beats
#     is active — same date, different column).
#
# Columns NOT anchored (no match-coloring): symbol, close, pct_gain,
# the streak counts (consec_*_beats), and any column not listed below.
_INDICATOR_VALUE_TO_DATE: dict[str, str] = {
    "max_gap_pct": "max_gap_date",
    "max_neg_gap_pct": "min_gap_date",
    "consec_gaps": "up_gap_start_date",
    "consec_gaps_down": "down_gap_start_date",
    "surge_pct": "surge_start_date",
    "surge_window": "surge_start_date",
}

_SELF_ANCHOR_DATE_COLS: frozenset[str] = frozenset({
    "max_gap_date", "min_gap_date", "up_gap_start_date",
    "down_gap_start_date", "surge_start_date", "surge_end_date",
    "last_report_date", "gain_start_date",
}) | _RUN_DATE_KEYS


# Column keys whose anchor IS an earnings report_date by construction.
# Used to gate match-color group rendering: a color group must include
# at least one of these (i.e. the canonical earnings date must be
# represented by a visible earnings cell). Without this gate, pairs of
# non-earnings indicator dates (e.g. gap_date + surge_date) that both
# happen to land near the SAME earnings event end up sharing a color
# even though no visible earnings cell anchors the match — misleading.
_EARNINGS_ANCHOR_TOP_LEVEL: frozenset[str] = frozenset({
    "last_report_date",
    "reported_eps", "surprise_eps_dollar", "surprise_eps_pct",
    "yoy_eps_pct", "estimated_eps",
    "reported_rev", "surprise_rev_dollar", "surprise_rev_pct",
    "yoy_rev_pct", "estimated_rev",
}) | _RUN_DATE_KEYS


def _is_earnings_anchor_key(key: str) -> bool:
    """True iff the cell's anchor (per `_anchor_date_value`) is an
    earnings report_date — i.e., the key represents an earnings-source
    column. Q-i columns are always earnings-related (they exist only
    when earnings_history is loaded)."""
    if key in _EARNINGS_ANCHOR_TOP_LEVEL:
        return True
    if key in _ACCEL_KEY_TO_PREFIX:
        # An accelerating series' span IS a pair of report dates, so
        # its three cells anchor on earnings by construction.
        return True
    return _Q_COL_RE.match(key) is not None


def _first_present(row_data, *keys):
    """Return the first key in `keys` whose value in `row_data` is
    not None and not NaN. Used by the anchor-date lookup so the
    most-recent earnings columns can fall back from `last_report_date`
    (suppressed when beats is on) to `q1_report_date_eps` / `_rev`."""
    for k in keys:
        v = row_data.get(k)
        if v is None:
            continue
        try:
            if pd.isna(v):
                continue
        except (TypeError, ValueError):
            # Non-scalar like a list — treat as present
            return v
        return v
    return None


def _anchor_date_candidates(key: str, row_data) -> list:
    """Every date that may anchor `key`'s match-color, most significant
    first. Empty when the column doesn't participate in match-coloring.

    Almost every column has exactly one anchor, and `_anchor_date_value`
    remains the accessor for those. The accelerating-series columns are
    the exception: their condensed span cell spans TWO report dates, and
    either end should be able to pair with an indicator date that landed
    on it. The end (newest) quarter is tried first — a series ending on
    the bar that gapped is the more interesting reading — with the start
    quarter as the fallback.
    """
    prefix = _ACCEL_KEY_TO_PREFIX.get(key)
    if prefix is not None:
        return [
            v for v in (row_data.get(f"_{prefix}_end_date"),
                        row_data.get(f"_{prefix}_start_date"))
            if v is not None
        ]
    single = _anchor_date_value(key, row_data)
    return [] if single is None else [single]


def _anchor_date_value(key: str, row_data):
    """Return the date value (Timestamp / scalar / None) that anchors
    the match-color for `key`'s cell. None means this column doesn't
    participate in match-coloring (e.g., symbol, close).

    Single-anchor accessor. Cells that can pair on more than one date
    go through `_anchor_date_candidates`; this returns their primary
    (newest) anchor so existing single-anchor callers keep working."""
    prefix = _ACCEL_KEY_TO_PREFIX.get(key)
    if prefix is not None:
        return _first_present(
            row_data, f"_{prefix}_end_date", f"_{prefix}_start_date",
        )
    # Q-i columns first (most common shape after a beats scan).
    qm = _Q_COL_RE.match(key)
    if qm is not None:
        q_num = qm.group(1)
        suffix = qm.group(2)
        if suffix in ("report_date_eps", "report_date_rev"):
            return row_data.get(key)  # self
        if (suffix.endswith("_eps") or suffix.startswith("reported_eps")
                or suffix.startswith("surprise_eps")
                or suffix.startswith("yoy_eps")):
            return row_data.get(f"q{q_num}_report_date_eps")
        if (suffix.endswith("_rev") or suffix.startswith("reported_rev")
                or suffix.startswith("surprise_rev")
                or suffix.startswith("yoy_rev")):
            return row_data.get(f"q{q_num}_report_date_rev")
        return None
    # Date columns anchor themselves.
    if key in _SELF_ANCHOR_DATE_COLS:
        return row_data.get(key)
    # Static indicator value columns.
    if key in _INDICATOR_VALUE_TO_DATE:
        return row_data.get(_INDICATOR_VALUE_TO_DATE[key])
    # Most-recent earnings (the 3 EPS / 3 Rev "current quarter"
    # columns). Anchor: last_report_date if present, else the
    # corresponding q1 date — which holds the same value when beats
    # is active and last_report_date is suppressed.
    if key in ("reported_eps", "surprise_eps_dollar", "surprise_eps_pct",
               "yoy_eps_pct", "estimated_eps"):
        return _first_present(row_data, "last_report_date", "q1_report_date_eps")
    if key in ("reported_rev", "surprise_rev_dollar", "surprise_rev_pct",
               "yoy_rev_pct", "estimated_rev"):
        return _first_present(row_data, "last_report_date", "q1_report_date_rev")
    return None


# ── Hover tooltip on earnings cells (v8.0.2) ───────────────────────────
#
# Hovering an earnings cell names the quarter it belongs to: the report date
# and the fiscal quarter (the user's choice — the fiscal quarter tells a late
# filing apart from report order). Built on demand by `ResultsTable` when a
# tooltip is asked for, never during populate, so a 15k-row render pays
# nothing for it. Reads table-internal keys the scanner writes alongside the
# cells: `_q{k}_period_ending`, `_last_period_ending`,
# `_{prefix}_start/end_date` and `_start/end_period`, `_last/_next_er_date`.

_CURR_TIP_KEYS: frozenset = frozenset({
    "reported_eps", "surprise_eps_dollar", "surprise_eps_pct", "yoy_eps_pct",
    "reported_rev", "surprise_rev_dollar", "surprise_rev_pct", "yoy_rev_pct",
    "last_report_date", "estimated_eps", "estimated_rev",
})

# Every column a series filter emits -> its prefix.
_TIP_SERIES_PREFIX: dict[str, str] = {
    key: prefix for prefix in _SERIES_PREFIXES
    for key in _series_filter_keys(prefix)
}


# What each series filter's V column measures (2026-10-18: the V cells and
# headers explain themselves — "+3.00% -> +15.50%" meant nothing to a user
# who had not read the spec).
_V_METRIC: dict[str, str] = dict(_reg.quarter_series.V_METRIC)
_v_header_tooltip = _reg.quarter_series.v_header_tooltip


#: Header hover text, by column key. Only the V columns so far.
HEADER_TOOLTIPS: dict[str, str] = _reg.header_tooltips()

def header_tooltip(key: str):
    """The hover text for a results-table column header, or None."""
    return HEADER_TOOLTIPS.get(key)


#: Export header overrides, by column key (v9.0.0: the FCF/NI proxy's
#: export header says "current values, not point-in-time").
EXPORT_HEADERS: dict[str, str] = _reg.export_headers()


def export_header(header: str, key) -> str:
    """The header an export writes for column `key` (shown as `header`)."""
    return EXPORT_HEADERS.get(key, header) if key else header


def _tip_date(value, fmt: str = "%Y-%m-%d"):
    if value is None:
        return None
    try:
        if pd.isna(value):
            return None
        return pd.Timestamp(value).strftime(fmt)
    except (TypeError, ValueError):
        return None


def cell_tooltip(key: str, row_data):
    """The hover text for one cell, or None for a cell that has none.

    Q-X cells: ``Q-3 · reported 2026-02-10 · fiscal quarter 2025-12``.
    Current (most-recent quarter) cells and Last Report Date: the same for
    the quarter they show. A series filter's cells: the run's first → last
    report dates and fiscal quarters. Days Since / Until ER: the date.
    """
    m = _Q_COL_RE.match(key)
    if m is not None:
        k, suffix = m.group(1), m.group(2)
        side = "eps" if "_eps" in suffix else "rev" if "_rev" in suffix else None
        date = _tip_date(row_data.get(f"q{k}_report_date_{side}")) if side else None
        if date is None:
            return None
        fq = _tip_date(row_data.get(f"_q{k}_period_ending"), "%Y-%m")
        return " · ".join([f"Q-{k}", f"reported {date}"]
                          + ([f"fiscal quarter {fq}"] if fq else []))
    if key in _CURR_TIP_KEYS:
        if row_data.get("_last_report_uncaptured"):
            # v9.0.0 (README open issue 13): the calendar's report is newer
            # than every captured quarter, so the Curr cells are blank.
            date = _tip_date(row_data.get("last_report_date"))
            return (f"Reported {date} per the earnings calendar · no source "
                    f"has this quarter's numbers yet") if date else None
        side = "rev" if "_rev" in key else "eps"
        date = _tip_date(_first_present(
            row_data, "last_report_date", f"q1_report_date_{side}"))
        if date is None:
            return None
        fq = _tip_date(_first_present(
            row_data, "_last_period_ending", "_q1_period_ending"), "%Y-%m")
        return " · ".join(["Most recent quarter", f"reported {date}"]
                          + ([f"fiscal quarter {fq}"] if fq else []))
    prefix = _TIP_SERIES_PREFIX.get(key)
    if prefix is not None:
        # A V cell says what its two numbers are before the run's dates.
        explain = (f"{_V_METRIC[prefix]} in the run's first (oldest) → "
                   f"last (newest) quarter"
                   if key == f"{prefix}_vals" and prefix in _V_METRIC
                   else None)
        start = _tip_date(_first_present(
            row_data, f"_{prefix}_start_date", f"{prefix}_start_date"))
        end = _tip_date(_first_present(
            row_data, f"_{prefix}_end_date", f"{prefix}_end_date"))
        if start is None and end is None:
            return explain
        parts = ["Run", f"reported {start or '?'} → {end or '?'}"]
        sq = _tip_date(row_data.get(f"_{prefix}_start_period"), "%Y-%m")
        eq = _tip_date(row_data.get(f"_{prefix}_end_period"), "%Y-%m")
        if sq or eq:
            parts.append(f"fiscal quarters {sq or '?'} → {eq or '?'}")
        run = " · ".join(parts)
        return f"{explain}\n{run}" if explain else run
    if key == "days_since_er":
        date = _tip_date(row_data.get("_last_er_date"))
        return f"Last earnings report {date}" if date else None
    if key == "days_until_er":
        date = _tip_date(row_data.get("_next_er_date"))
        return f"Next earnings report {date}" if date else None
    if key == "er_reaction":
        return _er_reaction_tooltip(row_data)
    tip = _earnings_metric_tooltip(key, row_data)
    if tip is not None:
        return tip
    tip = _revisions_tooltip(key, row_data)
    if tip is not None:
        return tip
    if key == "fcf_ni_proxy":
        return _quality_tooltip(row_data)
    if key in (_scoring.SCORE_COL, _scoring.RANK_COL):
        return _score_tooltip(key, row_data)
    if key == "rs_line_high":
        bench = row_data.get("_rs_line_bench")
        return f"RS line vs {bench}" if bench else None
    return None


_ER_TIME_WORDS = {"open": "before the open", "close": "after the close",
                  "market": "during market hours", "unknown": "time unknown"}


_DIV_KEYS: dict = {
    f"{side}_{part}": side for side in ("eps", "rev")
    for part in ("ttm_growth", "price_chg", "price_div")
}


def _earnings_metric_tooltip(key: str, row_data):
    """v9.0.0 (Phase 4): which quarters / which price an earnings-derived
    cell used. None for any other key."""
    side = _DIV_KEYS.get(key)
    if side is not None:
        basis = row_data.get(f"_{side}_price_div_basis")
        if not isinstance(basis, (tuple, list)) or len(basis) != 4:
            return None
        mode, anchor, newest, q5 = basis
        if key.endswith("ttm_growth"):
            return (f"TTM to fiscal quarter {newest} against the four quarters "
                    f"before" if newest else None)
        if anchor is None:
            return ("No anchor close: the 5th-newest quarter is missing, has "
                    "only a proxy date, or precedes the bars"
                    if mode == "report" else "Fewer than 253 priced bars")
        if mode == "report":
            return (f"From the close on {anchor} (report of fiscal quarter "
                    f"{q5}) to the scan End")
        return f"From the close on {anchor} (252 bars back) to the scan End"
    if key in ("sue_eps", "sue_rev"):
        basis = row_data.get(f"_{key}_basis")
        if not isinstance(basis, (tuple, list)) or len(basis) != 3:
            return None
        method, n, lookback = basis
        word = "Time-series" if method == "time_series" else "Analyst"
        return f"{word} SUE over {n} of the last {lookback} fiscal quarters"
    if key in ("beats_nm_eps", "beats_nm_rev"):
        basis = row_data.get(f"_{key}_basis")
        n = row_data.get(key)
        if (not isinstance(basis, (tuple, list)) or len(basis) != 2
                or n is None or pd.isna(n)):
            return None
        m, thr = basis
        return (f"{int(n)} of the last {int(m)} fiscal quarters beat by more "
                f"than {float(thr):g}%")
    return None


_REV_PREFIXES = ("rev_eps_fy", "rev_eps_nq", "rev_sales_fy", "rev_sales_nq")
_REV_TYPE_WORD = {"E": "adjusted EPS", "R": "GAAP EPS", "S": "sales"}
_REV_NA = {
    "no revision history": "no finviz estimate history stored for this ticker",
    "no current period in the history": "no current period in the stored history",
    "no record old enough": "no record on or before End - Window",
    "stale fetch": "the last fetch is older than Max fetch age",
    "record too old": "finviz's newest record is older than Max record age",
    "mean below base": "the consensus then is below the row's Base",
    "split": "a split near the window - finviz restates per-share history only "
             "partly, so values across it are not comparable",
    "mean not positive": "the consensus EPS is not positive",
    "no price": "no close on the record's date",
    "history too short": "no consensus as far back as the Lookback",
}


def _revisions_tooltip(key: str, row_data):
    """v9.0.0 (Phase 5): which period, records and fetch an estimate-revision
    or forward P/E cell used — or why it is N/A. None for any other key."""
    if key in ("fwd_pe", "fwd_pe_ratio"):
        basis = row_data.get("_fwd_pe_compress_basis")
        if not isinstance(basis, (tuple, list)) or len(basis) != 5:
            return None
        period, now, period_then, then, reason = basis
        head = f"FY {period} consensus as of {now}" if period and now else None
        if reason:
            why = _REV_NA.get(reason, reason)
            if key == "fwd_pe" and reason in ("history too short",):
                return head
            return f"N/A: {why}" + (f" · {head}" if head else "")
        if key == "fwd_pe":
            return head
        return (f"{head} against FY {period_then} as of {then}"
                if head and then else head)
    prefix = next((p for p in _REV_PREFIXES
                   if key == p or key.startswith(p + "_")), None)
    if prefix is None:
        return None
    basis = row_data.get(f"_{prefix}_basis")
    if not isinstance(basis, (tuple, list)) or len(basis) != 7:
        return None
    period, typ, window, then, now, fetched, reason = basis
    what = f"{period} {_REV_TYPE_WORD.get(typ, typ)} consensus" if period else None
    tail = f" · fetched {fetched}" if fetched else ""
    if reason and key == prefix:
        return f"N/A: {_REV_NA.get(reason, reason)}" + (
            f" · {what}" if what else "") + tail
    if key == prefix:
        return f"{what}: {then} → {now} ({window}-day window){tail}"
    return f"{what} as of {now}{tail}" if what and now else None


_QUALITY_NA = {
    "no snapshot store": "no finviz snapshot store",
    "no snapshot row": "no finviz snapshot for this ticker",
    "no P/E": "finviz prints no P/E (a loss, or no data)",
    "no P/FCF": "finviz prints no P/FCF (negative free cash flow, or no data)",
    "P/E not positive": "P/E is not positive",
    "P/FCF not positive": "P/FCF is not positive",
}


def _quality_tooltip(row_data):
    """v9.0.0 (Phase 6): the FCF/NI proxy's inputs and snapshot date, or why
    it is N/A — always with "current values, not point-in-time"."""
    basis = row_data.get("_fcf_ni_proxy_basis")
    if not isinstance(basis, (tuple, list)) or len(basis) != 4:
        return None
    pe, pfcf, fetched, reason = basis
    tail = (f" · finviz snapshot of {fetched}" if fetched else "") + \
        " · current values, not point-in-time"
    if reason:
        return f"N/A: {_QUALITY_NA.get(reason, reason)}" + tail
    value = row_data.get("fcf_ni_proxy")
    try:
        return f"P/E {pe:.2f} ÷ P/FCF {pfcf:.2f} = {float(value):.2f}" + tail
    except (TypeError, ValueError):
        return None


def score_factor_label(column: str) -> str:
    """A score factor's display name: its results-table header, a Q-k
    column's type label with its quarter, or the key itself."""
    hit = _RESULT_HEADERS.get(column)
    if hit:
        return hit
    m = _Q_COL_RE.match(column or "")
    if m is not None:
        label = EARNINGS_COLUMN_TYPE_LABELS.get(f"q_{m.group(2)}")
        if label:
            return label.replace("Q-X", f"Q-{m.group(1)}")
    return str(column)


def _score_value_text(column: str, value) -> str:
    fmt = _RESULT_FORMATS.get(column)
    try:
        if fmt is not None:
            return str(fmt(value))
        return f"{float(value):g}"
    except (TypeError, ValueError):
        return str(value)


def _score_tooltip(key: str, row_data):
    """v9.0.0 (Phase 7): how a row's Score was made — every active factor's
    value and points — or why it has none."""
    basis = row_data.get(_scoring.BASIS_COL)
    if isinstance(basis, (tuple, list)) and tuple(basis) == _scoring.LOOKUP_BASIS:
        return ("N/A in a lookup — the score ranks a ticker against the "
                "scan's survivors, which a lookup does not run")
    if not isinstance(basis, (tuple, list)) or len(basis) != 5:
        return None
    method, need, factors, inactive, n_scored = basis
    score = row_data.get(_scoring.SCORE_COL)
    has_score = score is not None and not pd.isna(score)
    if key == _scoring.RANK_COL:
        rank = row_data.get(_scoring.RANK_COL)
        if not has_score or rank is None or pd.isna(rank):
            return None
        return f"Rank {int(rank)} of {n_scored} scored row(s) in this period"
    vol = row_data.get(_scoring.VOLUME_COL)
    if not has_score and vol is not None and not pd.isna(vol) and float(vol) <= 0:
        return ("No score: the ticker did not trade in the scan window "
                "(zero volume), so it is left out of the scoring")
    neutral = _scoring.NEUTRAL.get(method, 0.0)
    lines = [f"{_scoring.METHOD_LABELS.get(method, method)} over "
             f"{len(factors)} factor(s)"]
    for col, direction, weight in factors:
        value = row_data.get(col)
        pts = row_data.get(_scoring.pts_col(col))
        word = "higher" if direction == _scoring.HIGHER else "lower"
        w = f", ×{float(weight):g}" if float(weight) != 1.0 else ""
        label = score_factor_label(col)
        if pts is None or pd.isna(pts):
            lines.append(f"{label}: no value → {neutral:g} (neutral)")
        else:
            lines.append(f"{label} {_score_value_text(col, value)} → "
                         f"{float(pts):.1f} ({word} is better{w})")
    n = row_data.get(_scoring.COUNT_COL)
    if not has_score:
        got = 0 if n is None or pd.isna(n) else int(n)
        lines.append(f"No score: {got} factor value(s), needs {need}")
    else:
        lines.append(f"Score {float(score):.2f}")
    if inactive:
        lines.append("Inactive (not in this scan): "
                     + ", ".join(score_factor_label(c) for c in inactive))
    return "\n".join(lines)


def _er_reaction_tooltip(row_data):
    """v9.0.0: which report(s) an Earnings Reaction cell measured."""
    basis = row_data.get("_er_reaction_basis")
    mode, n, sessions = basis if isinstance(basis, (tuple, list)) and len(basis) == 3 \
        else ("last", 4, 3)
    pending = row_data.get("_er_reaction_pending")
    when = _ER_TIME_WORDS.get(str(row_data.get("_er_reaction_time") or "").lower())
    if pending:
        return (f"Report {pending}" + (f" {when}" if when else "")
                + " · its first session has not closed yet")
    dates = row_data.get("_er_reaction_dates")
    if hasattr(dates, "tolist"):          # a numpy array after a frame round trip
        dates = dates.tolist()
    if not dates:
        return None
    measured = row_data.get("_er_reaction_sessions")
    if mode == "last":
        tip = f"Report {dates[0]}" + (f" {when}" if when else "")
        if measured is not None and int(measured) < int(sessions):
            return tip + f" · {measured} of {sessions} sessions so far"
        return tip + f" · {sessions} session(s)"
    word = "Worst" if mode == "worst" else "Average"
    span = dates[0] if len(dates) == 1 else f"{dates[-1]} → {dates[0]}"
    return (f"{word} of the last {len(dates)} report(s) ({span}) · "
            f"{sessions} session(s) each")


def _build_dynamic_columns(
    df, *, interleave_quarters: bool = False,
    hidden_types=frozenset(), hidden_keys=frozenset(),
) -> tuple[list[tuple], int, int]:
    """Phase 8 §8.3 + 2026-05 update: build the table's column set
    from RESULT_COLUMNS, filtered to only the columns whose key is
    actually populated in `df` (or in `_ALWAYS_VISIBLE_KEYS`). This
    means disabled filters / indicators no longer take up table real
    estate at all.

    Then extend with the dynamic Q-i blocks when beats are present.

    `interleave_quarters` (default False) controls how the EPS and Rev
    Q-i blocks are arranged WHEN BOTH ARE PRESENT:

      False (default — back-compat layout):
        ... | EPS Beats | Q-1 EPS block | Q-2 EPS block | ... | Q-N EPS
            | Rev Beats | Q-1 Rev block | Q-2 Rev block | ... | Q-N Rev

      True (interleaved by quarter):
        ... | EPS Beats | Rev Beats | Q-1 EPS block | Q-1 Rev block
            | Q-2 EPS block | Q-2 Rev block | ... | Q-N EPS+Rev

    The interleave flag is a no-op when only ONE side has data — the
    layout falls back to the single-block default. Empty df → no Q-i
    columns regardless of flag. Asymmetric n_eps != n_rev is handled
    by emitting whichever side still has data for each quarter index.

    Returns:
      (full_columns, n_eps_quarters, n_rev_quarters)
    """
    if df is None or df.empty:
        # Nothing to render — return a minimal column list anchored on
        # the always-visible keys. Lets the empty table show a row of
        # blank headers rather than a frozen prior layout.
        return [
            (h, k, f) for h, k, f in RESULT_COLUMNS
            if k in _ALWAYS_VISIBLE_KEYS
        ], 0, 0

    df_columns = set(df.columns)

    # Render every populated Q-i column when beats data is present —
    # NOT just the quarters inside the longest streak. Prior behavior
    # capped n_eps / n_rev at the max consec_*_beats value across all
    # tickers, which meant a streak break at Q-3 hid Q-3..Q-N entirely
    # from the table even though the underlying earnings data was in
    # the row dict. Earnings-related cells should always be visible
    # (and thus eligible for match-coloring against non-earnings
    # indicator dates) regardless of whether each quarter contributed
    # to a beat streak. The streak count itself still drives the
    # green-text coloring inside `_populate_row` — only display
    # gating is decoupled.
    def _max_present(suffix: str) -> int:
        """Return the highest k such that q{k}_<suffix> is a column in
        df, or 0 if no such columns exist. Audit L10: regex match
        instead of split+join — same correctness, cleaner and faster."""
        present = []
        for c in df.columns:
            m = _Q_COL_RE.match(c)
            if m and m.group(2) == suffix:
                present.append(int(m.group(1)))
        return max(present) if present else 0

    n_eps = _max_present("reported_eps")
    n_rev = _max_present("reported_rev")

    # Filter the static result-column list to only entries that actually
    # have data in this frame. Always-visible keys stay regardless.
    cols = [
        (h, k, f) for h, k, f in RESULT_COLUMNS
        if k in _ALWAYS_VISIBLE_KEYS or k in df_columns
    ]
    # The computed Beta names its own basis ("Beta calc 60M"), because the
    # same key can now hold a daily, weekly or monthly regression and finviz
    # publishes a 5-year monthly one next to it. The scanner stamps the basis
    # on every row; one label per frame is all a header can show.
    if "_beta_calc_basis" in df_columns:
        basis = next((b for b in df["_beta_calc_basis"]
                      if isinstance(b, str) and b), None)
        if basis:
            cols = [(f"Beta calc {basis}" if k == "beta_calc" else h, k, f)
                    for h, k, f in cols]

    def _eps_block_for_quarter(k: int) -> list[tuple]:
        return [
            (f"Q-{k} Date", f"q{k}_report_date_eps", _fmt_date),
            (f"Q-{k} Reported EPS", f"q{k}_reported_eps",
             lambda x: f"{x:.2f}"),
            (f"Q-{k} Est EPS", f"q{k}_estimated_eps",
             lambda x: f"{x:.2f}"),
            (f"Q-{k} Surp EPS $", f"q{k}_surprise_eps_dollar",
             lambda x: f"{x:+.2f}"),
            (f"Q-{k} Surp EPS %", f"q{k}_surprise_eps_pct",
             lambda x: f"{x:+.2f}%"),
            (f"Q-{k} YoY EPS %", f"q{k}_yoy_eps_pct",
             lambda x: f"{x:+.2f}%"),
        ]

    def _rev_block_for_quarter(k: int) -> list[tuple]:
        return [
            (f"Q-{k} Date", f"q{k}_report_date_rev", _fmt_date),
            (f"Q-{k} Reported Rev", f"q{k}_reported_rev",
             lambda x: f"{x:,.1f}"),
            (f"Q-{k} Est Rev", f"q{k}_estimated_rev",
             lambda x: f"{x:,.1f}"),
            (f"Q-{k} Surp Rev $", f"q{k}_surprise_rev_dollar",
             lambda x: f"{x:+,.1f}"),
            (f"Q-{k} Surp Rev %", f"q{k}_surprise_rev_pct",
             lambda x: f"{x:+.2f}%"),
            (f"Q-{k} YoY Rev %", f"q{k}_yoy_rev_pct",
             lambda x: f"{x:+.2f}%"),
        ]

    def _beats_cols_for(side: str) -> list[tuple]:
        """The Consec Beats counter plus its Period Avg / Max, when present.

        The beats counter is emitted here rather than from RESULT_COLUMNS, so
        its two Period columns have to travel with it to stay adjacent. Each
        is gated on the key actually being in the frame: a scan predating this
        feature, or a row dict built by a test that only sets the counter,
        renders the counter alone instead of two permanently-N/A columns.
        """
        label = "EPS" if side == "eps" else "Rev"
        base = f"consec_{side}_beats"
        # v8.0.0: the growth filters draw Q-X blocks as well, so a block
        # no longer implies a beats counter — emitting it unconditionally put
        # an all-N/A "Consec EPS Beats" column into every growth-only scan.
        if base not in df_columns:
            return []
        out: list[tuple] = [
            (f"Consec {label} Beats", base, lambda x: str(int(x))),
        ]
        for suffix, word in (("period_avg", "Avg"), ("period_max", "Max")):
            key = f"{base}_{suffix}"
            if key in df_columns:
                out.append((f"Consec {label} Beats {word}", key, _fmt_period_pct))
        return out

    # Interleave only kicks in when both sides have data. Single-side
    # case ignores the flag entirely → no behavior change for users
    # who only run EPS or only Rev beats.
    use_interleave = bool(interleave_quarters) and n_eps > 0 and n_rev > 0

    if use_interleave:
        # Both Consec counter columns up front — cheaper to scan for
        # the user when reviewing per-ticker streak counts side by side.
        # Each counter keeps its own Period Avg / Max alongside it, so the
        # interleaved layout stays readable as "everything about EPS, then
        # everything about Rev" rather than splitting a filter's own cells.
        cols.extend(_beats_cols_for("eps"))
        cols.extend(_beats_cols_for("rev"))
        # Walk by quarter index up to whichever side runs longer; emit
        # whatever blocks each side still has data for at index k.
        max_q = max(n_eps, n_rev)
        for k in range(1, max_q + 1):
            if k <= n_eps:
                cols.extend(_eps_block_for_quarter(k))
            if k <= n_rev:
                cols.extend(_rev_block_for_quarter(k))
    else:
        # Default layout: all EPS quarters first (preceded by Consec
        # EPS Beats), then all Rev quarters (preceded by Consec Rev
        # Beats). Date sits to the LEFT of each quarterly triplet so
        # the user can see *when* each quarter was reported. The
        # date cell is _fmt_date-formatted, so the existing earnings-
        # aligned-blue-highlight logic applies automatically when an
        # indicator-date for this row matches this report date.
        if n_eps > 0:
            cols.extend(_beats_cols_for("eps"))
            for k in range(1, n_eps + 1):
                cols.extend(_eps_block_for_quarter(k))
        if n_rev > 0:
            cols.extend(_beats_cols_for("rev"))
            for k in range(1, n_rev + 1):
                cols.extend(_rev_block_for_quarter(k))

    # Type hiding happens HERE — last, on the finished layout — and never by
    # dropping columns from `df`.
    #
    # That ordering is load-bearing. `n_eps` / `n_rev` above are derived from
    # which `q*_reported_eps` / `q*_reported_rev` columns exist in the frame,
    # and `use_interleave` is gated on both being > 0. Hiding the "Q-X
    # Reported EPS" type by removing those columns from `df` would therefore
    # collapse n_eps to 0 and take the ENTIRE EPS block with it — Date, both
    # Surp columns, YoY, and the Consec EPS Beats counter — as well as
    # silently switching the interleave layout off. One ticked box would wipe
    # out four other types and a view mode.
    #
    # Filtering the emitted list instead means the quarter counts, the
    # interleave decision, and the underlying frame are all computed from the
    # full data, so hiding a type does exactly one thing. It also leaves every
    # value intact for the export dialog to re-offer.
    #
    # `hidden_types` covers both dropdown families (Hide Q Columns and, from
    # v8.0.0, Hide FV Columns) — their ids never collide.
    if hidden_types:
        cols = [
            (h, k, f) for h, k, f in cols
            if k in _ALWAYS_VISIBLE_KEYS
            or not is_type_hidden(k, hidden_types)
        ]

    # Individually hidden columns (header right-click / Columns dialog)
    # go through the SAME mechanism, after the type filter (v8.0.0).
    #
    # Before v8.0.0 they were dropped from `df` by `_apply_view_filters`
    # instead, which is exactly the trap described above: the Q-i blocks and
    # the Consec Beats counters are emitted by quarter INDEX, not by presence
    # in the frame, so a deleted `Q-2 Date` came straight back as an empty
    # column — and deleting the highest `q{N}_reported_eps` would have
    # shrunk `n_eps` and taken that quarter's whole block with it.
    if hidden_keys:
        cols = [
            (h, k, f) for h, k, f in cols
            if k in _UNHIDEABLE_KEYS or k not in hidden_keys
        ]

    return cols, n_eps, n_rev


def _date_to_ordinal(val):
    """Convert a date-like value to a sortable ordinal int (or None)."""
    if val is None:
        return None
    try:
        ts = pd.Timestamp(val)
        if pd.isna(ts):
            return None
        return ts.toordinal()
    except Exception:
        return None


# Default for `ResultsTable._populate_row(row_styles=...)`: "no styles were
# computed for me — evaluate this row on its own". Distinct from None, which
# populate passes to mean "evaluated, nothing to paint".
_EVALUATE_ROW = object()


class NumericSortProxy(QSortFilterProxyModel):
    """Proxy model that sorts numerically by UserRole data."""

    def lessThan(self, left, right):
        lhs = left.data(Qt.ItemDataRole.UserRole)
        rhs = right.data(Qt.ItemDataRole.UserRole)
        if lhs is None:
            return True
        if rhs is None:
            return False
        try:
            return float(lhs) < float(rhs)
        except (ValueError, TypeError):
            return str(lhs) < str(rhs)


class ReorderableHeader(QHeaderView):
    """Horizontal header with multi-select + right-click context menu
    for `Send to Front` / `Send to End` / `Reset Order`.

    Single-column reorder uses Qt's built-in `setSectionsMovable(True)`
    drag. Multi-column block-move is exposed via the right-click menu —
    Qt's built-in drag only supports single-section moves, so we don't
    fight it; the menu gives the user the multi-select alternative.

    Multi-select: shift/ctrl-click on header cells toggles a
    `_selected_logical: set[int]` of logical-section indices. Selected
    sections paint with a subtle background tint so the user can see
    what's currently grouped.
    """

    # Emitted whenever the visual order changes — either via Qt's
    # built-in drag or via our context-menu actions. Carries the new
    # order as a list of *logical* indices in visual order. Receivers
    # turn that into a list of column keys via the model.
    order_changed = pyqtSignal(list)

    # Emitted when the user picks "Hide column(s)" from the header
    # right-click menu (v8.0.0; this was "Delete column(s)"). Payload is
    # the list of LOGICAL section indices. `ResultsTable` translates them
    # into column keys via `_active_columns`, drops the Ticker column (the
    # one column that cannot be hidden), and forwards to MainWindow.
    columns_hide_requested = pyqtSignal(list)

    # Unhide (v8.0.0). Payloads are column KEYS — the entries come from the
    # unhide provider, not from visible sections, since a hidden column has
    # no section.
    columns_unhide_requested = pyqtSignal(list)
    columns_unhide_all_requested = pyqtSignal()
    hide_undo_requested = pyqtSignal()

    # Column cut+paste — symmetric with the row cut/paste. Cut stashes
    # the selected logical-index list on a single-shot clipboard.
    # Paste targets a column under the cursor and asks the receiver to
    # move the cut block to immediately after the target's visual
    # position. Single-shot — clipboard cleared on paste / on the
    # next column drag / on column delete.
    columns_paste_requested = pyqtSignal(list, int)

    # User picked "Reset to Default" from the right-click menu. Full
    # reset semantics: MainWindow drops both the saved column order
    # AND the hidden-column set, then re-renders. The local
    # `_reset_order()` helper only flips visual sections back to
    # canonical — fine for in-header bookkeeping but it leaves the
    # MainWindow-side `_deleted_column_keys` stale. We delegate the
    # full reset to MainWindow via this signal.
    reset_to_default_requested = pyqtSignal()

    # Convenience constants — context-menu actions report which one
    # fired so the slot doesn't need to inspect text strings.
    ACTION_FRONT = "front"
    ACTION_END = "end"
    ACTION_RESET = "reset"

    def __init__(self, parent=None):
        super().__init__(Qt.Orientation.Horizontal, parent)
        self.setSectionsMovable(True)
        self.setStretchLastSection(True)
        self.setContextMenuPolicy(Qt.ContextMenuPolicy.CustomContextMenu)
        self.customContextMenuRequested.connect(self._on_context_menu)
        self.sectionMoved.connect(self._on_section_moved)
        # Logical indices currently in the multi-select group.
        self._selected_logical: set[int] = set()
        # Allow shift/ctrl-click multi-select on column headers.
        self.setSectionsClickable(True)
        # Discoverability: the multi-select-then-drag gesture isn't
        # obvious from the UI alone. Header-wide tooltip explains it
        # so the user finds it on hover instead of guessing.
        self.setToolTip(
            "Click + drag: move this column.\n"
            "Ctrl/Shift+click multiple headers: build a multi-column "
            "selection (selected columns highlight in gold).\n"
            "Drag any selected column to move the whole block at once.\n"
            "Right-click for Send to Front / End, Hide / Unhide, Reset."
        )
        # Supplies the "Unhide columns" submenu (v8.0.0). Set by the owning
        # ResultsTable; returns [(label, key, enabled)]. None = no submenu.
        self._unhide_provider = None
        # Returns True while a hide can be undone. None = never.
        self._undo_available_fn = None
        # Multi-section drag tracking. Qt's built-in `setSectionsMovable`
        # only handles single-section drag; for multi-select drag, we
        # intercept mouse events here. `_block_drag_pending` is True
        # after a press on a multi-selected section but before the
        # cursor has moved enough to qualify as a drag — lets the user
        # click without inadvertently moving anything.
        self._block_drag_pending = False
        self._block_drag_active = False
        self._block_drag_press_x = 0
        self._block_drag_threshold_px = 8

        # Column-cut clipboard: list of LOGICAL indices stashed by the
        # most recent "Cut N columns" action. Empty when no cut is
        # pending. Cleared on paste / column delete / column drag /
        # next populate (fresh column set).
        self._cut_columns_clipboard: list[int] = []

    def selected_logical_indices(self) -> set[int]:
        return set(self._selected_logical)

    def clear_selection(self):
        if self._selected_logical:
            cleared = list(self._selected_logical)
            self._selected_logical.clear()
            self._refresh_selection_markers(touched_logical=cleared)
            self.viewport().update()

    def _toggle_selection(self, logical: int):
        """Toggle a section's membership in the multi-select group AND
        update its header-label marker. Centralized so both the
        ctrl-click path and any future programmatic selection share
        the same marker bookkeeping."""
        if logical in self._selected_logical:
            self._selected_logical.discard(logical)
        else:
            self._selected_logical.add(logical)
        self._refresh_selection_markers(touched_logical=[logical])

    def _refresh_selection_markers(self, *, touched_logical=None):
        """Apply (or remove) the prefix marker on the headerData text
        for every touched section. Reads the current text, strips any
        existing marker, and re-applies the marker only when the
        section is in `_selected_logical`. Operates on the SOURCE
        model (walks past any QSortFilterProxyModel wrapper) so the
        edit sticks across re-sorts."""
        from PyQt6.QtCore import Qt as _Qt
        model = self.model()
        if model is None:
            return
        # Drill through any proxy chain to reach the source model —
        # editing headerData on a proxy is silently dropped.
        try:
            while hasattr(model, "sourceModel") and model.sourceModel() is not None:
                model = model.sourceModel()
        except Exception:
            pass
        if touched_logical is None:
            touched_logical = list(range(self.count()))
        for li in touched_logical:
            if li < 0:
                continue
            try:
                cur = model.headerData(
                    li, _Qt.Orientation.Horizontal,
                    _Qt.ItemDataRole.DisplayRole,
                )
                cur_text = "" if cur is None else str(cur)
                # Strip an existing marker so we don't accumulate.
                if cur_text.startswith(self._SELECTED_MARKER):
                    cur_text = cur_text[len(self._SELECTED_MARKER):]
                new_text = (self._SELECTED_MARKER + cur_text
                            if li in self._selected_logical
                            else cur_text)
                if new_text != cur:
                    model.setHeaderData(
                        li, _Qt.Orientation.Horizontal, new_text,
                        _Qt.ItemDataRole.DisplayRole,
                    )
            except Exception as exc:
                log.debug("setHeaderData failed for logical %d: %s", li, exc)

    def mousePressEvent(self, ev):
        # Shift/Ctrl on a header cell → toggle that section's selection
        # for our multi-select group, but DON'T let the click also fire
        # Qt's built-in section-drag (it only moves one section at a
        # time and would defeat the multi-select).
        if ev.button() == Qt.MouseButton.LeftButton:
            mods = ev.modifiers()
            if mods & (Qt.KeyboardModifier.ControlModifier
                       | Qt.KeyboardModifier.ShiftModifier):
                pos = ev.position().toPoint()
                logical = self.logicalIndexAt(pos)
                if logical >= 0:
                    self._toggle_selection(logical)
                    self.viewport().update()
                    return  # swallow — don't trigger sort or drag

            # Plain left-click. If it lands on a section that's part of
            # an existing multi-select group AND the group has 2+
            # entries, intercept Qt's default single-section drag and
            # arm our own block-drag tracker. The actual move only
            # fires if the cursor moves past the drag threshold.
            pos = ev.position().toPoint()
            logical = self.logicalIndexAt(pos)
            if (logical >= 0 and logical in self._selected_logical
                    and len(self._selected_logical) >= 2):
                self._block_drag_pending = True
                self._block_drag_active = False
                self._block_drag_press_x = pos.x()
                ev.accept()
                return  # don't let Qt start its own drag

            # Plain click on a column NOT in the multi-select group →
            # clear the group and let Qt do its default thing.
            if logical >= 0 and logical not in self._selected_logical:
                self.clear_selection()
        super().mousePressEvent(ev)

    def mouseMoveEvent(self, ev):
        # If a block-drag is pending, watch for the cursor to move past
        # the threshold. Once it does, switch to "active" mode and
        # show a horizontal-resize cursor as a drag affordance. Don't
        # forward to super while active (Qt would try to also drag
        # one section internally).
        if self._block_drag_pending:
            x = ev.position().toPoint().x()
            if abs(x - self._block_drag_press_x) >= self._block_drag_threshold_px:
                self._block_drag_active = True
                self.setCursor(Qt.CursorShape.SizeHorCursor)
        if self._block_drag_active:
            ev.accept()
            return
        super().mouseMoveEvent(ev)

    def mouseReleaseEvent(self, ev):
        if self._block_drag_active:
            target_logical = self.logicalIndexAt(ev.position().toPoint())
            if target_logical >= 0:
                target_visual = self.visualIndex(target_logical)
                # If the user dropped onto one of the dragged sections
                # itself, anchor at the leftmost selected — same effect
                # as not moving in that case (block stays where it was).
                self._move_block_to_visual(
                    sorted(self._selected_logical),
                    target_visual,
                )
            self._cancel_block_drag()
            ev.accept()
            return
        if self._block_drag_pending:
            # Press-without-drag → user just clicked on a multi-selected
            # column with no movement. Cancel the pending state and
            # don't move anything.
            self._cancel_block_drag()
            ev.accept()
            return
        super().mouseReleaseEvent(ev)

    def _cancel_block_drag(self):
        self._block_drag_pending = False
        self._block_drag_active = False
        self.unsetCursor()

    def _move_block_to_visual(self, logical_targets: list[int],
                                target_visual: int):
        """Move every section in `logical_targets` to consecutive
        visual positions starting at `target_visual`, preserving the
        block's internal left-to-right relative order.

        Subtlety: `moveSection(a, b)` shifts every section between
        a and b by one slot. Naive iteration `for i, li in
        enumerate(ordered_targets)` therefore breaks down when the
        block moves through itself. We resolve by:
          • Move forward (target > current min): iterate targets in
            REVERSE so each move's final-position calculation isn't
            invalidated by subsequent moves of left neighbors.
          • Move backward: iterate forward; same logic mirrored.
        """
        if not logical_targets:
            return
        n = self.count()
        ordered_targets = sorted(
            logical_targets, key=lambda li: self.visualIndex(li)
        )
        target_visual = max(
            0, min(target_visual, n - len(ordered_targets))
        )
        block_size = len(ordered_targets)
        cur_min = self.visualIndex(ordered_targets[0])
        moving_forward = target_visual > cur_min

        if moving_forward:
            # Place rightmost target first at the rightmost destination
            # slot, then walk leftward.
            for offset, li in enumerate(reversed(ordered_targets)):
                final_visual = target_visual + (block_size - 1 - offset)
                cur = self.visualIndex(li)
                if cur != final_visual:
                    self.moveSection(cur, final_visual)
        else:
            # Place leftmost target first at the leftmost destination,
            # walk rightward. Symmetric to the forward case.
            for offset, li in enumerate(ordered_targets):
                final_visual = target_visual + offset
                cur = self.visualIndex(li)
                if cur != final_visual:
                    self.moveSection(cur, final_visual)

        self.clear_selection()
        order = [self.logicalIndex(v) for v in range(n)]
        self.order_changed.emit(order)

    # Marker text we prepend to a selected section's header label so
    # the user has unmistakable visual feedback that ctrl-click
    # registered. Custom paintSection overlays were proven empirically
    # unreliable on this build's Qt6 + dark-theme stylesheet
    # combination — `painter.fillRect` after `super().paintSection()`
    # was silently dropped by QStyleSheetStyle, leaving selection
    # totally invisible. Modifying the model's headerData text routes
    # through Qt's standard text-rendering pipeline which the
    # stylesheet engine doesn't intercept.
    _SELECTED_MARKER = "◆ "  # ◆ U+25C6 BLACK DIAMOND, prepended

    def paintSection(self, painter, rect, logicalIndex):
        # No paint-side override — we communicate selection via a
        # text marker on the header label (see _apply_selection_marker)
        # rather than fighting the stylesheet's paint pipeline. Plain
        # delegation to super().
        super().paintSection(painter, rect, logicalIndex)

    @pyqtSlot(int, int, int)
    def _on_section_moved(self, _logical, _old_visual, _new_visual):
        # User dragged a section. Capture the new full order and
        # broadcast.
        n = self.count()
        order = [self.logicalIndex(v) for v in range(n)]
        self.order_changed.emit(order)

    def _add_unhide_items(self, menu) -> None:
        """The Unhide columns submenu + Unhide all + Undo hide (v8.0.0).

        Entries come from the provider because a hidden column has no header
        section to right-click. Disabled entries are columns a Hide Q / Hide
        FV Columns dropdown suppresses — the dropdown trumps the right-click,
        so they are shown (so the user can see why) but cannot be unhidden
        from here.
        """
        items = []
        if self._unhide_provider is not None:
            try:
                items = list(self._unhide_provider() or [])
            except Exception as exc:
                log.debug("column unhide provider failed: %s", exc)
        undo = False
        if self._undo_available_fn is not None:
            try:
                undo = bool(self._undo_available_fn())
            except Exception:
                undo = False
        if not items and not undo:
            return
        menu.addSeparator()
        if items:
            sub = menu.addMenu(f"Unhide columns ({len(items)})")
            for label, key, enabled in items:
                act = sub.addAction(label)
                act.setEnabled(bool(enabled))
                act.triggered.connect(
                    lambda _c=False, k=key: self.columns_unhide_requested.emit([k])
                )
            n_ok = sum(1 for _l, _k, e in items if e)
            a_all = menu.addAction(f"Unhide all columns ({n_ok})")
            a_all.setEnabled(n_ok > 0)
            a_all.triggered.connect(self.columns_unhide_all_requested.emit)
        if undo:
            a_undo = menu.addAction("Undo hide\tCtrl+Z")
            a_undo.triggered.connect(self.hide_undo_requested.emit)

    @pyqtSlot('QPoint')
    def _on_context_menu(self, point):
        logical_under_cursor = self.logicalIndexAt(point)
        # Targets: explicit multi-select group if any, else the column
        # under the cursor.
        if self._selected_logical:
            targets = sorted(self._selected_logical)
        elif logical_under_cursor >= 0:
            targets = [logical_under_cursor]
        else:
            # Empty header area (right of the last column): still offer
            # unhide, which is the one action that needs no target.
            menu = QMenu(self)
            self._add_unhide_items(menu)
            if not menu.isEmpty():
                menu.exec(self.mapToGlobal(point))
            return

        menu = QMenu(self)
        n_targets = len(targets)
        clipboard = list(self._cut_columns_clipboard)

        a_front = menu.addAction(
            f"Send {n_targets} column{'s' if n_targets > 1 else ''} to Front"
        )
        a_end = menu.addAction(
            f"Send {n_targets} column{'s' if n_targets > 1 else ''} to End"
        )
        menu.addSeparator()
        # Cut columns: stash on clipboard for later paste.
        a_cut = menu.addAction(
            f"Cut {n_targets} column{'s' if n_targets > 1 else ''}"
        )
        # Paste columns: only when clipboard non-empty AND the cursor
        # column isn't part of the cut set.
        a_paste = None
        if (clipboard
                and logical_under_cursor >= 0
                and logical_under_cursor not in clipboard):
            n_cut = len(clipboard)
            a_paste = menu.addAction(
                f"Paste {n_cut} column{'s' if n_cut > 1 else ''} after this"
            )
        menu.addSeparator()
        # Hide column(s) (v8.0.0 — replaced Delete). The receiver drops the
        # Ticker column if it is among the targets; no header-side knowledge
        # of which column that is.
        a_delete = menu.addAction(
            f"Hide {n_targets} column{'s' if n_targets > 1 else ''}"
        )
        self._add_unhide_items(menu)
        menu.addSeparator()
        a_reset = menu.addAction("Reset to Default (order + visibility)")
        a_clear = menu.addAction("Clear Multi-Select")

        chosen = menu.exec(self.mapToGlobal(point))
        if chosen is None:
            return
        if chosen is a_clear:
            self.clear_selection()
            return
        if chosen is a_reset:
            # Full reset: MainWindow handles dropping `_deleted_column_keys`
            # AND clearing `_results_column_order`, then re-rendering.
            # This signal is the public surface; `_reset_order()` is
            # an internal-only fallback used by tests.
            self.reset_to_default_requested.emit()
            return
        if chosen is a_delete:
            # Hiding changes the section set, which invalidates the logical
            # indices a pending column cut holds.
            self._cut_columns_clipboard = []
            self.columns_hide_requested.emit(list(targets))
            self.clear_selection()
            return
        if chosen is a_cut:
            self._cut_columns_clipboard = list(targets)
            self.clear_selection()
            return
        if chosen is a_paste and a_paste is not None:
            cut = list(self._cut_columns_clipboard)
            self._cut_columns_clipboard = []  # single-shot
            if cut and logical_under_cursor not in cut:
                # "Paste after target" semantics: the target column
                # stays put; the cut block lands immediately to its
                # right. Compute the destination visual position the
                # block should START at after the cut columns are
                # logically removed:
                #   target's effective position post-removal =
                #     target_visual_now - (cut columns to the left)
                #   block goes one slot after that.
                # Adjusts for the fact that `_move_block_to_visual`
                # treats `target_visual` as an absolute slot in the
                # post-move table, where the cut block IS still
                # present (it gets re-inserted at that slot). Without
                # this compensation, "paste after rightmost column"
                # gets clamped to the table's right edge and the cut
                # block lands AFTER the rightmost section instead of
                # right after the target.
                target_visual_now = self.visualIndex(logical_under_cursor)
                cut_to_left = sum(
                    1 for li in cut
                    if self.visualIndex(li) < target_visual_now
                )
                target_visual = target_visual_now - cut_to_left + 1
                self._move_block_to_visual(cut, target_visual)
                # Mirror via signal so test harness / external
                # listeners can verify the operation happened.
                self.columns_paste_requested.emit(cut, logical_under_cursor)
            return
        if chosen is a_front:
            self._move_block(targets, to_front=True)
        elif chosen is a_end:
            self._move_block(targets, to_front=False)

    def _move_block(self, logical_targets: list[int], *, to_front: bool):
        """Right-click context-menu helper: move sections to the front
        (visual 0) or the end (visual n - len(targets))."""
        if not logical_targets:
            return
        if to_front:
            target_visual = 0
        else:
            target_visual = self.count() - len(logical_targets)
        self._move_block_to_visual(logical_targets, target_visual)

    def _reset_order(self):
        """Restore the canonical 0..N-1 visual order. Triggers
        `order_changed` so listeners can persist the reset."""
        n = self.count()
        for visual_target in range(n):
            cur = self.visualIndex(visual_target)
            if cur != visual_target:
                self.moveSection(cur, visual_target)
        self.clear_selection()
        order = list(range(n))
        self.order_changed.emit(order)


class ResultsTable(QTableView):
    """Sortable results table."""

    # Phase 8 §8.3: green text for cells inside a contiguous beat streak.
    _STREAK_GREEN = QColor("#4caf50")
    # Display-only "would-have-failed" color. Each cell whose key is
    # marked True in `row['_display_only_fails']` renders in this red
    # — the user's signal that the value, while shown for context,
    # would not have made it through the corresponding filter. Picked
    # to be unmistakable against both the dark-theme #1e1e1e
    # background and the alternating-row #252525, while remaining
    # distinct from the streak green and every alignment palette entry.
    _FAIL_RED = QColor("#e74c3c")
    # Earnings-aligned date highlight palette. Curated 10-color set
    # restricted to the cool half of the wheel (cyan → teal → blue →
    # indigo → purple → violet) plus deliberate exclusions:
    #   - NO reds / red-adjacent oranges (hue [330°, 30°])
    #   - NO yellows / ambers / mustards (hue [30°, 90°])
    #   - NO greens or limes (hue [90°, 165°])
    #   - NO dark colors (value < 150)
    # The exclusions match the user's stated colorblind / readability
    # preferences. Within a row, distinct earnings dates each draw a
    # distinct entry via the per-match seeded picker in populate().
    _ALIGN_PALETTE = [
        QColor("#4a90d9"),  # blue
        QColor("#26c6da"),  # cyan
        QColor("#00bcd4"),  # bright cyan
        QColor("#42a5f5"),  # light blue
        QColor("#5c6bc0"),  # indigo
        QColor("#3949ab"),  # strong indigo
        QColor("#ab47bc"),  # purple
        QColor("#7e57c2"),  # deep purple
        QColor("#c084fc"),  # light violet
        QColor("#26a69a"),  # teal
    ]
    # Backwards-compat alias for tests + any future "force monochrome"
    # toggle. Points at the palette's first entry.
    _EARNINGS_BLUE = _ALIGN_PALETTE[0]

    # Emitted when the user reorders columns (drag or right-click
    # context menu). Carries the new visual order as a list of column
    # keys. MainWindow listens to this to persist across timeframe
    # switches and Excel exports.
    column_order_changed = pyqtSignal(list)

    # Emitted when the user hides the selected rows (Delete key or
    # right-click → "Hide row(s)"). v8.0.0 — this was a hard delete from the
    # active period. Payload is the list of symbols; MainWindow adds them to
    # its hidden-row set, which applies to EVERY period, survives new scans
    # and is saved with presets. Nothing is removed from the scan results.
    rows_hide_requested = pyqtSignal(list)
    # v9.0.0 (Phase 11): "Set sector / industry…" for these symbols.
    sector_override_requested = pyqtSignal(list)
    # Unhide (v8.0.0): specific symbols from the submenu, or everything.
    rows_unhide_requested = pyqtSignal(list)
    rows_unhide_all_requested = pyqtSignal()

    # Cut+paste row-reorder. Cut just stashes selected symbols on the
    # clipboard (no display change). Paste targets a row and asks the
    # MainWindow to mutate `_period_results[active]` so the cut symbols
    # are inserted right after the target. Single-shot — clipboard is
    # cleared on paste, on delete (any row in clipboard might no
    # longer exist), and on next scan.
    #
    # Signature: (cut_symbols, target_symbol). MainWindow does the
    # actual reorder so the underlying df is the source of truth and
    # the move persists across re-renders.
    rows_paste_requested = pyqtSignal(list, str)

    # Undo the most recent hide (v8.0.0; was F2 undo-delete). Emitted on
    # Ctrl+Z (table focused) or the "Undo hide" menu action. MainWindow owns
    # the undo stack; the table only tracks WHETHER an undo is available (via
    # set_hide_undo_available) so the menus can show the action.
    hide_undo_requested = pyqtSignal()

    # Emitted when the user hides one or more columns via the header
    # right-click menu. Payload is the list of column KEYS, with the Ticker
    # column already filtered out. MainWindow keeps them in
    # `_deleted_column_keys` (one set for every period, kept across scans,
    # saved with presets) and hands them back via `set_hidden_column_keys`
    # before each populate, which removes them from the column LAYOUT.
    columns_hide_requested = pyqtSignal(list)
    columns_unhide_requested = pyqtSignal(list)
    columns_unhide_all_requested = pyqtSignal()

    # Forwarded straight from ReorderableHeader. Full-reset semantics —
    # MainWindow clears both `_results_column_order` and
    # `_deleted_column_keys`, then re-renders.
    columns_reset_requested = pyqtSignal()

    # v8.1.0: a plain left double-click on a row asks for its Quarter view.
    # Payload is the SOURCE (frame) row, already mapped through the sort.
    quarter_view_requested = pyqtSignal(int)

    def __init__(self, parent=None):
        super().__init__(parent)
        self.model_src = QStandardItemModel()
        self.model_src.setHorizontalHeaderLabels([c[0] for c in RESULT_COLUMNS])
        self._apply_header_tooltips(RESULT_COLUMNS)

        self.proxy = NumericSortProxy()
        self.proxy.setSourceModel(self.model_src)
        self.setModel(self.proxy)

        self.setSortingEnabled(True)
        self.setAlternatingRowColors(True)
        self.setSelectionBehavior(QTableView.SelectionBehavior.SelectRows)
        self._reorderable_header = ReorderableHeader(self)
        self.setHorizontalHeader(self._reorderable_header)
        self._reorderable_header.order_changed.connect(self._on_header_reordered)
        self._reorderable_header.columns_hide_requested.connect(
            self._on_header_columns_hide_requested
        )
        self._reorderable_header.reset_to_default_requested.connect(
            self.columns_reset_requested
        )
        # Header unhide actions carry keys already; forward unchanged.
        self._reorderable_header.columns_unhide_requested.connect(
            self.columns_unhide_requested
        )
        self._reorderable_header.columns_unhide_all_requested.connect(
            self.columns_unhide_all_requested
        )
        self._reorderable_header.hide_undo_requested.connect(
            self.hide_undo_requested
        )
        self._reorderable_header._undo_available_fn = (
            lambda: self._hide_undo_available
        )
        # Supplies the body menu's "Unhide rows" submenu (v8.0.0); set by
        # MainWindow via `set_unhide_providers`. Returns [(label, symbol,
        # enabled)].
        self._row_unhide_provider = None
        self.verticalHeader().setDefaultSectionSize(24)
        # Re-entrancy guard for populate(). The chunked-render loop
        # yields to QApplication.processEvents() every 200 rows so
        # the GUI stays responsive at 15k+ rows. processEvents lets
        # any pending signal fire — including a queued dropdown click
        # whose slot calls populate() again. Without this guard, the
        # inner populate would `setRowCount(0)` on the model the
        # outer one is still writing to. Defense-in-depth: callers
        # SHOULD also guard at their slot level, but `populate` is
        # the public entry point so it owns the final invariant.
        self._populate_in_flight = False
        # Column-width cache for the timeframe-switch fast path.
        # Key = tuple of column keys (the "shape" of the table);
        # value = list of column widths in pixels. After the first
        # render of a given column set we snapshot the widths from
        # `resizeColumnsToContents`, then on subsequent renders with
        # the same column set we restore widths via setColumnWidth
        # (a constant-time call per column) instead of re-running
        # the per-cell measurement loop (which is O(rows × cols) and
        # was the dominant cost of the timeframe-switch hang the
        # user reported — `resizeColumnsToContents` over 100+ cols ×
        # ~400 rows takes 5+ seconds, long enough for Windows to
        # flag the process as Not Responding). Cache invalidates
        # automatically when the column set changes (new scan with
        # different filters, etc.).
        self._cached_column_widths: dict[tuple, list[int]] = {}

        # The dynamic column set used in the most recent populate() call —
        # exposed so the GUI's export dialog hands the user the same
        # columns it sees in the table (including the dynamic Q-i block).
        self._active_columns: list[tuple] = list(RESULT_COLUMNS)
        self._active_n_eps_quarters: int = 0
        self._active_n_rev_quarters: int = 0
        # Persistent visual order — list of column keys in the user's
        # preferred display order. Survives timeframe switches and is
        # consulted by Excel export. Keys absent from the current
        # frame's column set are skipped at apply time; new keys not
        # in this list get appended at the end (preserves intent
        # across re-scans where filter on/off may change).
        self._saved_column_keys: list[str] = []

        # Interleave-quarters toggle (default off — back-compat layout).
        # When True AND both EPS and Rev beats data are present, the
        # `_build_dynamic_columns` helper interleaves the per-quarter
        # blocks (Q-1 EPS+Rev together, Q-2 EPS+Rev together, ...) so
        # all data for one quarter sits adjacent. No-op when only one
        # side has data — guarantees zero behavior change for users
        # who run EPS-only or Rev-only beats scans.
        self._interleave_quarters: bool = False
        # Earnings column types omitted from the rendered layout. Empty by
        # default so a table that is never told otherwise behaves exactly as
        # it did before the Hide Q Columns control existed.
        self._hidden_column_types: frozenset = frozenset()
        # Individually hidden column KEYS (v8.0.0). Applied to the layout,
        # never to the frame — see the foot of `_build_dynamic_columns`.
        self._hidden_column_keys: frozenset = frozenset()
        # The frame on screen, for hover tooltips (v8.0.2). Source-model row
        # r is frame row r; `viewportEvent` builds the text on demand.
        self._tip_df = None
        # The colour-rule verdict per frame row from the last populate
        # (v8.1.0), so a Quarter view paints exactly what the table did.
        self._row_styles: list = []
        # Colour rules (v8.0.0). A table nobody configures paints the
        # pre-v8 schemes, because the defaults ARE those schemes.
        from . import coloring as _coloring
        self._color_rules: list = _coloring.default_rules()

        # Delete-rows wiring: enable the multi-select + custom context
        # menu so the user can right-click → "Delete selected row(s)".
        # Delete key press is caught by keyPressEvent below.
        self.setSelectionMode(QTableView.SelectionMode.ExtendedSelection)
        self.setContextMenuPolicy(Qt.ContextMenuPolicy.CustomContextMenu)
        self.customContextMenuRequested.connect(self._show_row_context_menu)

        # Cut+paste reorder clipboard — list of symbols stashed by the
        # most recent "Cut" action. Empty when no cut is pending.
        # Cleared on paste, on row deletion (deleted symbols may have
        # been in the clipboard), and on next scan (fresh populate
        # with a different df).
        self._cut_clipboard: list[str] = []

        # Whether MainWindow's hide undo stack is non-empty (v8.0.0). Drives
        # whether the menus offer "Undo hide" and whether Ctrl+Z emits the
        # request (it passes through to the default handler otherwise).
        self._hide_undo_available: bool = False

    def set_unhide_providers(self, rows=None, columns=None) -> None:
        """Wire the callables that fill the two Unhide submenus (v8.0.0).

        Each returns `[(label, key, enabled)]`. The table cannot compute
        these itself: hidden rows are not in the model and hidden columns
        have no header section, and whether a column is suppressed by a
        type dropdown is MainWindow state.
        """
        self._row_unhide_provider = rows
        self._reorderable_header._unhide_provider = columns

    # ── Hide rows: collect symbols + emit the request signal ─────────

    def _selected_symbols(self) -> list[str]:
        """Return the symbols (in the underlying df 'symbol' column) for
        every currently-selected row, deduped, in selection order. The
        proxy's row index ≠ source row, so we go through the proxy's
        mapToSource → source model item lookup."""
        sel = self.selectionModel()
        if sel is None:
            return []
        symbol_col = None
        for c, (_h, key, _f) in enumerate(self._active_columns):
            if key == "symbol":
                symbol_col = c
                break
        if symbol_col is None:
            return []
        out: list[str] = []
        seen: set[str] = set()
        for idx in sel.selectedRows():
            src_idx = self.proxy.mapToSource(idx)
            item = self.model_src.item(src_idx.row(), symbol_col)
            if item is None:
                continue
            sym = item.text().strip()
            if sym and sym not in seen:
                seen.add(sym)
                out.append(sym)
        return out

    def _symbol_at_viewport_pos(self, pos) -> str:
        """Return the symbol of the row at the given viewport-relative
        position, or empty string if no row hit. Used by the right-
        click menu so Paste can target the row under the cursor —
        independent of what's currently SELECTED (the selection might
        be empty after a Cut, which clears it)."""
        idx = self.indexAt(pos)
        if not idx.isValid():
            return ""
        symbol_col = None
        for c, (_h, key, _f) in enumerate(self._active_columns):
            if key == "symbol":
                symbol_col = c
                break
        if symbol_col is None:
            return ""
        src_idx = self.proxy.mapToSource(idx)
        item = self.model_src.item(src_idx.row(), symbol_col)
        if item is None:
            return ""
        return item.text().strip()

    def _row_unhide_items(self) -> list:
        if self._row_unhide_provider is None:
            return []
        try:
            return list(self._row_unhide_provider() or [])
        except Exception as exc:
            log.debug("row unhide provider failed: %s", exc)
            return []

    def _show_row_context_menu(self, pos):
        """Right-click context menu on the table body. Offers:
          - Cut N selected row(s): stash on clipboard for later paste.
          - Paste N row(s) after this row: only when clipboard is
            non-empty AND the target row isn't itself in the clipboard.
          - Hide N selected row(s) (v8.0.0 — was a hard delete).
          - Unhide rows ▸ / Unhide all rows / Undo hide.

        Cut + Paste together let the user reorder rows without changing
        scan output — the MainWindow paste handler mutates
        `_period_results[active]` so the new ordering persists across
        sort / view-filter / tab switches.
        """
        from PyQt6.QtWidgets import QMenu
        selected = self._selected_symbols()
        target = self._symbol_at_viewport_pos(pos)
        clipboard = list(self._cut_clipboard)
        unhide = self._row_unhide_items()

        # No menu when there's nothing useful to offer.
        if (not selected and not clipboard and not target
                and not self._hide_undo_available and not unhide):
            return

        menu = QMenu(self)

        if selected:
            n = len(selected)
            cut_label = (
                f"Cut {n} selected rows" if n > 1
                else f"Cut row '{selected[0]}'"
            )
            cut_act = menu.addAction(cut_label)
            cut_act.triggered.connect(
                lambda: self._set_cut_clipboard(list(selected))
            )

        # Paste only when we have a clipboard AND a valid target that
        # isn't part of the cut set (would orphan the target).
        if clipboard and target and target not in clipboard:
            n = len(clipboard)
            paste_label = (
                f"Paste {n} rows after '{target}'" if n > 1
                else f"Paste '{clipboard[0]}' after '{target}'"
            )
            paste_act = menu.addAction(paste_label)
            paste_act.triggered.connect(
                lambda: self._fire_paste(list(clipboard), target)
            )

        if selected:
            menu.addSeparator()
            n = len(selected)
            hide_label = (
                f"Hide {n} selected rows\tDel" if n > 1
                else f"Hide row '{selected[0]}'\tDel"
            )
            hide_act = menu.addAction(hide_label)
            hide_act.triggered.connect(
                lambda: self.rows_hide_requested.emit(selected)
            )

        # v9.0.0 (Phase 11): your own sector / industry for the stock(s).
        targets = list(selected) or ([target] if target else [])
        if targets:
            menu.addSeparator()
            n = len(targets)
            sec_label = (f"Set sector / industry for {n} rows…" if n > 1
                         else f"Set sector / industry for '{targets[0]}'…")
            sec_act = menu.addAction(sec_label)
            sec_act.triggered.connect(
                lambda: self.sector_override_requested.emit(list(targets))
            )

        # Unhide (v8.0.0). The submenu opens on hover, as QMenu submenus do.
        # A hidden ticker that would stay invisible if unhidden (not in this
        # period, or removed by a view filter) is still listed — labelled so
        # the reason is clear, and enabled so it can be cleared.
        if unhide:
            menu.addSeparator()
            sub = menu.addMenu(f"Unhide rows ({len(unhide)})")
            for label, sym, enabled in unhide:
                act = sub.addAction(label)
                act.setEnabled(bool(enabled))
                act.triggered.connect(
                    lambda _c=False, s=sym: self.rows_unhide_requested.emit([s])
                )
            a_all = menu.addAction(f"Unhide all rows ({len(unhide)})")
            a_all.triggered.connect(self.rows_unhide_all_requested.emit)

        if self._hide_undo_available:
            if not unhide:
                menu.addSeparator()
            undo_act = menu.addAction("Undo hide\tCtrl+Z")
            undo_act.triggered.connect(self.hide_undo_requested.emit)

        if menu.isEmpty():
            return
        menu.exec(self.viewport().mapToGlobal(pos))

    def _set_cut_clipboard(self, symbols: list[str]) -> None:
        """Stash symbols on the cut clipboard. Public for tests."""
        self._cut_clipboard = [s for s in symbols if s]

    def cut_clipboard(self) -> list[str]:
        """Return a copy of the cut clipboard. Public for tests + the
        view-filter pipeline (which clears it on row deletion)."""
        return list(self._cut_clipboard)

    def clear_cut_clipboard(self) -> None:
        """Clear the cut clipboard. Called by MainWindow after a paste,
        a hide, or on every fresh scan populate."""
        self._cut_clipboard = []

    def set_hide_undo_available(self, available: bool) -> None:
        """MainWindow keeps this equal to "the hide undo stack is not
        empty". Public for tests."""
        self._hide_undo_available = bool(available)

    def hide_undo_available(self) -> bool:
        return self._hide_undo_available

    def _fire_paste(self, cut_symbols: list[str], target: str) -> None:
        """Emit the paste signal. The MainWindow handler does the
        actual df reorder + re-render and is responsible for clearing
        the clipboard via clear_cut_clipboard()."""
        if not cut_symbols or not target or target in cut_symbols:
            return
        self.rows_paste_requested.emit(cut_symbols, target)

    def keyPressEvent(self, event):
        """Delete / Backspace on selected rows → hide them (v8.0.0; this was
        a hard delete). Ctrl+Z while a hide can be undone → unhide the last
        batch. Both are scoped to the table so Ctrl+Z is never stolen from
        text fields elsewhere in the window; everything else falls through
        so sort hotkeys and arrow navigation still work."""
        from PyQt6.QtCore import Qt as _Qt
        if event.key() in (_Qt.Key.Key_Delete, _Qt.Key.Key_Backspace):
            symbols = self._selected_symbols()
            if symbols:
                self.rows_hide_requested.emit(symbols)
                event.accept()
                return
        if (event.key() == _Qt.Key.Key_Z
                and event.modifiers() & _Qt.KeyboardModifier.ControlModifier
                and self._hide_undo_available):
            self.hide_undo_requested.emit()
            event.accept()
            return
        super().keyPressEvent(event)

    @property
    def active_columns(self) -> list[tuple]:
        return list(self._active_columns)

    @property
    def active_beats_quarters(self) -> tuple[int, int]:
        """Return (n_eps_q, n_rev_q) — width of the per-quarter blocks
        in the most recent populate() call."""
        return self._active_n_eps_quarters, self._active_n_rev_quarters

    def viewportEvent(self, event):
        """Hover tooltip on earnings cells (v8.0.2): the quarter a cell
        belongs to (`cell_tooltip`). Answered on demand from the frame on
        screen, so populate pays nothing; any failure just shows no tip."""
        if event.type() == QEvent.Type.ToolTip:
            text = None
            try:
                text = self._tooltip_at(event.pos())
            except Exception as exc:
                log.debug("cell tooltip failed: %s", exc)
            if text:
                QToolTip.showText(event.globalPos(), text, self.viewport())
            else:
                QToolTip.hideText()
            return True
        return super().viewportEvent(event)

    def mouseDoubleClickEvent(self, event):
        """v8.1.0: a PLAIN left double-click on a row requests its Quarter
        view. Modified or other-button double-clicks keep Qt's default — the
        TradeStation hotkey's mouse cues (right, Shift/Ctrl+left, middle)
        fire on the first press and must not also open a window — and
        nothing opens while a render is still filling the table."""
        if (event.button() == Qt.MouseButton.LeftButton
                and event.modifiers() == Qt.KeyboardModifier.NoModifier
                and not self._populate_in_flight
                and self._tip_df is not None):
            index = self.indexAt(event.position().toPoint())
            if index.isValid():
                src = self.proxy.mapToSource(index).row()
                if 0 <= src < len(self._tip_df):
                    self.quarter_view_requested.emit(src)
                    event.accept()
                    return
        super().mouseDoubleClickEvent(event)

    def row_snapshot(self, src_row: int):
        """``(row dict, RowStyles | None)`` for frame row `src_row` — a copy
        of the row and the colours populate computed for it, so a Quarter
        view keeps them through later renders. None when out of range."""
        df = self._tip_df
        if df is None or not (0 <= src_row < len(df)):
            return None
        styles = (self._row_styles[src_row]
                  if src_row < len(self._row_styles) else None)
        return df.iloc[src_row].to_dict(), styles

    def _apply_header_tooltips(self, cols) -> None:
        """Set (or clear) every header's hover text from `header_tooltip`.
        Clearing matters: `setHorizontalHeaderLabels` reuses the header
        items, so a tip left on index i would follow whatever column lands
        there in the next layout. QHeaderView shows ToolTipRole itself."""
        for i, (_h, key, _f) in enumerate(cols):
            self.model_src.setHeaderData(
                i, Qt.Orientation.Horizontal, header_tooltip(key),
                Qt.ItemDataRole.ToolTipRole)

    def _tooltip_at(self, pos):
        """Tooltip text for the cell under viewport position `pos`."""
        df = self._tip_df
        if df is None or df.empty:
            return None
        index = self.indexAt(pos)
        if not index.isValid():
            return None
        src = self.proxy.mapToSource(index)
        r, c = src.row(), src.column()
        if not (0 <= r < len(df) and 0 <= c < len(self._active_columns)):
            return None
        return cell_tooltip(self._active_columns[c][1], df.iloc[r])

    def current_column_order(self) -> list[str]:
        """Return the column keys in their CURRENT visual order
        (after any user reorder). Used by Excel export to write
        sheets that match what the user sees in the table."""
        header = self.horizontalHeader()
        n = self.model_src.columnCount()
        return [
            self._active_columns[header.logicalIndex(v)][1]
            for v in range(n)
            if header.logicalIndex(v) < len(self._active_columns)
        ]

    def set_saved_column_order(self, keys: list[str]):
        """Restore a previously-saved column order. Applied after the
        next populate() call (which is when the model has columns to
        move). Keys not present in the current model are ignored;
        keys in the model but not in `keys` go to the end in their
        canonical order."""
        self._saved_column_keys = list(keys)
        # If the table is already populated, apply immediately.
        if self.model_src.columnCount() > 0:
            self._apply_saved_order()

    def set_interleave_quarters(self, on: bool) -> None:
        """Enable/disable the interleave-quarters layout. No-op when
        the value is unchanged. Caller is responsible for triggering
        a re-render (typically via MainWindow's view-filter pipeline)
        — this setter only flips the flag so the next `populate()`
        picks the new layout."""
        on = bool(on)
        if self._interleave_quarters == on:
            return
        self._interleave_quarters = on
        # Invalidate the column-width cache since the column SET
        # changed (different ordering / both Consec counters move
        # adjacent in interleave mode).
        self._cached_column_widths = {}

    @property
    def interleave_quarters(self) -> bool:
        return self._interleave_quarters

    def set_hidden_column_types(self, types) -> None:
        """Set which earnings column TYPES the next populate should omit.

        Same contract as `set_interleave_quarters`: flips state and
        invalidates the width cache, but does not re-render — the caller
        drives that through MainWindow's view-filter pipeline.

        Stored as a frozenset so the layout decision cannot be mutated from
        under a populate already in flight.
        """
        new = frozenset(types or ())
        if self._hidden_column_types == new:
            return
        self._hidden_column_types = new
        # The column SET changed, so cached per-column widths no longer
        # describe this layout.
        self._cached_column_widths = {}

    @property
    def hidden_column_types(self) -> frozenset:
        return self._hidden_column_types

    def set_hidden_column_keys(self, keys) -> None:
        """Set which individual column keys the next populate omits.

        Same contract as `set_hidden_column_types`: flips state and drops the
        width cache; the caller drives the re-render.
        """
        new = frozenset(keys or ())
        if self._hidden_column_keys == new:
            return
        self._hidden_column_keys = new
        self._cached_column_widths = {}

    @property
    def hidden_column_keys(self) -> frozenset:
        return self._hidden_column_keys

    def set_color_rules(self, rules) -> None:
        """Replace the colour rules the next populate paints with. Same
        contract as the other setters: the caller drives the re-render."""
        self._color_rules = [r.copy() for r in rules or []]

    @property
    def color_rules(self) -> list:
        return [r.copy() for r in self._color_rules]

    def columns_before_key_hiding(self, df) -> list:
        """The layout with type-hiding applied but individual hides NOT.

        What the Columns dialog lists: a column the user unticked must stay
        in that list (unticked) or it can never be ticked back — the bug the
        dialog had before v8.0.0, when it listed the live layout. A column a
        TYPE dropdown suppresses is left out, as before; the dropdown is the
        control for it.
        """
        cols, _n_eps, _n_rev = _build_dynamic_columns(
            df, interleave_quarters=self._interleave_quarters,
            hidden_types=self._hidden_column_types,
        )
        return cols

    def unfiltered_columns_for(self, df) -> list:
        """The layout this frame WOULD produce with nothing type-hidden.

        The dropdown builds its menu from this rather than from
        `active_columns`: a type that is currently hidden is absent from the
        live layout, and a menu built off the live layout would drop the
        entry the moment it was ticked, stranding the user with no way to
        bring the columns back.
        """
        cols, _n_eps, _n_rev = _build_dynamic_columns(
            df, interleave_quarters=self._interleave_quarters,
        )
        return cols

    def _apply_saved_order(self):
        """Walk `_saved_column_keys`; for each key that exists in the
        current `_active_columns`, move its section to the next
        position in line. Untouched columns (keys not in the saved
        list) remain in their canonical positions, which lands them
        at the end after all explicitly-ordered columns."""
        if not self._saved_column_keys:
            return
        header = self.horizontalHeader()
        keys_in_model = [c[1] for c in self._active_columns]
        target_visual = 0
        for saved_key in self._saved_column_keys:
            try:
                logical_idx = keys_in_model.index(saved_key)
            except ValueError:
                continue  # column not in this frame (filter is off)
            current_visual = header.visualIndex(logical_idx)
            if current_visual != target_visual:
                # Block our own signal — we're not "user-reordering",
                # we're restoring a saved order. The MainWindow already
                # has _saved_column_keys, so re-emitting is redundant
                # noise.
                header.blockSignals(True)
                try:
                    header.moveSection(current_visual, target_visual)
                finally:
                    header.blockSignals(False)
            target_visual += 1

    @pyqtSlot(list)
    def _on_header_reordered(self, logical_order):
        """Convert the header's logical-index order into a list of
        column keys and broadcast via column_order_changed."""
        keys = []
        for li in logical_order:
            if 0 <= li < len(self._active_columns):
                keys.append(self._active_columns[li][1])
        self._saved_column_keys = keys
        self.column_order_changed.emit(keys)

    @pyqtSlot(list)
    def _on_header_columns_hide_requested(self, logical_indices: list):
        """Translate the header's logical-index payload into column keys,
        drop the Ticker column (the one column that cannot be hidden — see
        `_UNHIDEABLE_KEYS`), and forward to MainWindow."""
        keys: list[str] = []
        for li in logical_indices:
            if 0 <= li < len(self._active_columns):
                key = self._active_columns[li][1]
                if key in _UNHIDEABLE_KEYS:
                    continue
                if key not in keys:
                    keys.append(key)
        if keys:
            self.columns_hide_requested.emit(keys)

    def populate(self, df):
        """Fill table from a scan results DataFrame.

        Phase 7 I10: pre-sizes the model and disables sorting during the
        bulk insert so Qt doesn't re-layout after each row.

        Phase 8 §8.3: when the frame contains a `consec_eps_beats` or
        `consec_rev_beats` column, dynamically extend the column set
        with Q-i triplets up to the longest streak in the result set,
        and apply green ForegroundRole to cells inside each row's
        streak boundary.

        Re-entrancy guard: the chunked-render loop yields to
        QApplication.processEvents() every 200 rows so the GUI stays
        responsive at 15k+ rows. processEvents lets any pending signal
        fire — including a queued dropdown click whose slot calls
        populate() again. If we're already mid-render we MUST drop the
        re-entry; the inner populate would `setRowCount(0)` on the
        model the outer one is still writing to, corrupting state.
        Callers (notably `_on_timeframe_changed`) also guard at slot
        level — this is the defense-in-depth backstop.
        """
        if self._populate_in_flight:
            log.debug(
                "populate() re-entered — dropping inner call "
                "(outer render still in progress)."
            )
            return
        self._populate_in_flight = True
        try:
            self._populate_impl(df)
        finally:
            self._populate_in_flight = False

    def _populate_impl(self, df):
        self._tip_df = df if df is not None and not df.empty else None
        self._row_styles = []
        was_sortable = self.isSortingEnabled()
        self.setSortingEnabled(False)
        # Critical perf wrappers — measured against a 379-row × 97-col
        # synthetic frame (the user's actual sequenced-run shape):
        #
        #   pre-fix populate (#2 onward):     124,608 ms  (HANG)
        #   + setUpdatesEnabled wrap:         124,608 ms  (no help)
        #   + width cache:                    124,608 ms  (no help)
        #   + proxy.setSourceModel(None):         363 ms  ← THE fix
        #
        # The proxy-detach is what actually matters. With the proxy
        # attached to the source model, every `setItem` call during
        # the bulk insert triggers a `dataChanged` signal that the
        # proxy processes (re-checks sort/filter for that cell). For
        # 38k cells that's 38k proxy round-trips, dominating the
        # render. Detaching before the loop suppresses all those
        # notifications; one `modelReset` fires when we reattach,
        # and the proxy rebuilds its mapping in a single pass.
        #
        # `setUpdatesEnabled(False)` is kept as a secondary
        # optimization — stops the view from repainting per cell
        # during the loop. Smaller win than proxy detach but free.
        self.setUpdatesEnabled(False)
        self.proxy.setSourceModel(None)
        try:
            self.model_src.setRowCount(0)  # clear

            if df is None or df.empty:
                return

            cols, n_eps, n_rev = _build_dynamic_columns(
                df, interleave_quarters=self._interleave_quarters,
                hidden_types=self._hidden_column_types,
                hidden_keys=self._hidden_column_keys,
            )
            self._active_columns = cols
            self._active_n_eps_quarters = n_eps
            self._active_n_rev_quarters = n_rev
            self.model_src.setColumnCount(len(cols))
            self.model_src.setHorizontalHeaderLabels([c[0] for c in cols])
            self._apply_header_tooltips(cols)
            # Column set just changed — clear any stale multi-select
            # marker on the header. Setting fresh headers wiped them
            # from the model anyway; keeping the in-memory set in
            # sync prevents a re-applied marker on a now-different
            # column.
            self._reorderable_header._selected_logical.clear()

            n = len(df)
            self.model_src.setRowCount(n)

            # Audit ISSUE-10: chunked population to keep the GUI
            # responsive while building large result tables. With
            # updates disabled (above) each setItem is much faster,
            # but for very large renders (15k+ rows) we still yield
            # to processEvents periodically so Windows doesn't flag
            # the process as Not Responding. Lowered from 500 → 200
            # so even mid-size renders (~400 rows) yield once.
            # The re-entrancy guard in `populate()` handles the
            # "user clicked dropdown again during yield" case.
            from PyQt6.QtWidgets import QApplication as _QApp
            _CHUNK = 200
            # Audit 2026-08-12 (EFF-9): materialise the rows ONCE. `df.iloc[r]`
            # built an object-dtype Series per row — at 15k × ~100 columns that
            # is 15k transposed copies before a single cell is written. Dicts
            # expose the same `.get(key)` the per-cell lookups already use, so
            # `_populate_row` is unchanged. Falls back to the per-row path if
            # the conversion ever fails, so a render can't be lost to it.
            try:
                records = df.to_dict("records")
            except Exception as exc:
                log.warning("row pre-extract failed (%s) — using iloc", exc)
                records = None
            # Colour rules (v8.0.0): evaluated once for the whole frame,
            # vectorised where the rule allows, then applied per row. A
            # failure here costs the render its colours, never its rows.
            styles = None
            try:
                from . import coloring as _coloring
                styles = _coloring.evaluate(
                    df, self._color_rules, [c[1] for c in cols],
                    records=records,
                )
            except Exception as exc:
                log.warning("colour rules skipped for this render: %s", exc,
                            exc_info=True)
            self._row_styles = list(styles or [])
            for r in range(n):
                try:
                    self._populate_row(
                        r, records[r] if records is not None else df.iloc[r],
                        cols, styles[r] if styles else None,
                    )
                except Exception as exc:
                    # Per-row safety net: a single bad row MUST NOT
                    # crash the table render. Log and continue with the
                    # next row — leaves an empty row in the table for
                    # the affected ticker, which is far better than
                    # losing the entire result set (and on the main
                    # thread under PyInstaller windowed mode, far
                    # better than a process-level crash).
                    log.error(
                        "populate row %d crashed: %s", r, exc, exc_info=True,
                    )
                if (r + 1) % _CHUNK == 0:
                    try:
                        _QApp.processEvents()
                    except Exception:
                        pass
        finally:
            # Reattach the proxy BEFORE re-enabling sorting / updates
            # so the view sees a consistent (model attached + sorting
            # ready) state when it next paints. The reattach fires a
            # single `modelReset` signal which the proxy uses to
            # rebuild its mapping in one pass.
            self.proxy.setSourceModel(self.model_src)
            self.setSortingEnabled(was_sortable)
            self.setUpdatesEnabled(True)

        # Re-apply user's saved column order (drag / context-menu
        # moves) so timeframe switches don't reset what they did. Runs
        # AFTER the proxy is reattached so header.visualIndex /
        # moveSection see the correct column count.
        self._apply_saved_order()

        # Column-width handling — the OTHER dominant cost of the
        # timeframe-switch hang. `resizeColumnsToContents()` measures
        # every cell in every column to find the max width per
        # column, an O(rows × cols) operation. For 100+ columns
        # × 400 rows that's ~40k font-metric calls = multiple seconds.
        # Cache the computed widths keyed by the column-set tuple,
        # so subsequent renders with the same shape (which is the
        # common case for sequenced runs — every period has the same
        # filter shape) restore widths via setColumnWidth (constant
        # time per column) instead of re-measuring.
        col_key_tuple = tuple(c[1] for c in cols)
        cached = self._cached_column_widths.get(col_key_tuple)
        if cached is not None and len(cached) == len(cols):
            for i, w in enumerate(cached):
                self.setColumnWidth(i, w)
        else:
            self.resizeColumnsToContents()
            # Snapshot the widths Qt just computed so the next
            # same-shape render hits the fast path.
            self._cached_column_widths[col_key_tuple] = [
                self.columnWidth(i) for i in range(len(cols))
            ]

    def _populate_row(self, r: int, row_data, cols, row_styles=_EVALUATE_ROW):
        """Render a single result row into the model. Extracted from
        `populate()` so each row can be wrapped in its own try/except
        without polluting the bulk-insert loop. Operates only on the
        current model — no signal emissions, no I/O — so it's cheap
        to call per-row even at 15k rows.

        Colours (v8.0.0) come from `row_styles`, the colour-rule engine's
        verdict for this row (gui/coloring.py). The three schemes that used
        to be hard-coded here — beats-streak green, display-only fail red,
        and the earnings date-match palette — are now `default_rules()`,
        which reproduce them cell for cell (a differential test holds the
        engine to the pre-v8 logic).

        `populate()` evaluates the rules for the whole frame and passes each
        row's result (None = nothing to paint). A caller rendering one row
        on its own omits the argument and the row is evaluated alone —
        correct for every rule except a top/bottom-percent rank, which
        needs the whole period and so only means something via populate.
        """
        if row_styles is _EVALUATE_ROW:
            row_styles = self._styles_for_lone_row(row_data, cols)
        for c, (header, key, fmt) in enumerate(cols):
            val = row_data.get(key)
            item = QStandardItem()
            if val is not None and str(val) != "nan":
                try:
                    item.setText(fmt(val))
                except Exception:
                    item.setText(str(val))
                if fmt is _fmt_date:
                    raw = _date_to_ordinal(val)
                else:
                    raw = val.item() if hasattr(val, "item") else val
                item.setData(raw, Qt.ItemDataRole.UserRole)
            else:
                item.setText("N/A")
                item.setData(None, Qt.ItemDataRole.UserRole)

            if row_styles is not None:
                text, background, bold = row_styles.resolve(key)
                if text is not None:
                    item.setForeground(QColor(text))
                if background is not None:
                    item.setBackground(QColor(background))
                if bold:
                    font = item.font()
                    font.setBold(True)
                    item.setFont(font)

            item.setEditable(False)
            self.model_src.setItem(r, c, item)

    def _styles_for_lone_row(self, row_data, cols):
        try:
            from . import coloring as _coloring
            rec = dict(row_data)
            styles = _coloring.evaluate(
                pd.DataFrame([rec]), self._color_rules,
                [c[1] for c in cols], records=[rec],
            )
            return styles[0] if styles else None
        except Exception as exc:
            log.warning("colour rules skipped for a single row: %s", exc)
            return None

    def get_symbols(self) -> list[str]:
        """Return ticker symbols in current sort order (via proxy model)."""
        symbols = []
        for r in range(self.proxy.rowCount()):
            idx = self.proxy.index(r, 0)
            val = idx.data(Qt.ItemDataRole.DisplayRole)
            if val:
                symbols.append(val)
        return symbols


# ============================================================================
# Log panel
# ============================================================================

class LogPanel(QWidget):
    """Expandable log panel with real-time output and disk persistence."""

    append_signal = pyqtSignal(str)

    def __init__(self, parent=None):
        super().__init__(parent)
        self.text = QTextEdit()
        self.text.setReadOnly(True)
        self.text.setFont(QFont("Consolas", 9))
        self.text.setStyleSheet("background: #1e1e1e; color: #d4d4d4;")
        # Bound the in-memory document: this is an always-on app and bulk
        # scrapes run for hours emitting per-ticker lines, so an uncapped
        # QTextEdit grows monotonically and each append relayouts an ever-
        # larger document. The full log is still persisted to disk, so the
        # widget only needs a rolling tail. Oldest lines self-trim past this.
        self.text.document().setMaximumBlockCount(10000)

        btn_clear = QPushButton("Clear")
        btn_clear.setFixedWidth(60)
        btn_clear.clicked.connect(self.text.clear)

        self.btn_blacklist_errors = QPushButton("Send Errors to Blacklist")
        self.btn_blacklist_errors.setFixedWidth(160)
        self.btn_blacklist_errors.setVisible(False)
        self.btn_blacklist_errors.setStyleSheet(
            "background: #8b0000; color: white; font-weight: bold;"
        )

        top = QHBoxLayout()
        top.addWidget(QLabel("Log"))
        top.addStretch()
        top.addWidget(self.btn_blacklist_errors)
        top.addWidget(btn_clear)

        layout = QVBoxLayout(self)
        layout.setContentsMargins(0, 0, 0, 0)
        layout.addLayout(top)
        layout.addWidget(self.text)

        self.append_signal.connect(self._append)

        # Disk log file — Phase 2 I6: keep a single handle open (line-buffered)
        # instead of opening+closing on every line. Closed in close_log() from
        # MainWindow.closeEvent.
        ts = datetime.now().strftime("%Y%m%d_%H%M%S")
        config.LOG_DIR.mkdir(parents=True, exist_ok=True)
        self._log_path = config.LOG_DIR / f"scan_{ts}.log"
        try:
            self._log_file = open(self._log_path, "a", encoding="utf-8", buffering=1)
        except Exception as exc:
            log.warning("Could not open log file %s: %s", self._log_path, exc)
            self._log_file = None

    @pyqtSlot(str)
    def _append(self, msg: str):
        # Only re-pin to the bottom if the user was already at the bottom —
        # otherwise scrolling up to read history gets yanked back down on the
        # next log line (which, during a multi-hour fill, is constant).
        sb = self.text.verticalScrollBar()
        at_bottom = sb.value() >= sb.maximum() - 4
        self.text.append(msg)
        if at_bottom:
            sb.setValue(sb.maximum())
        # Persist to disk via the long-lived line-buffered handle.
        # Audit ISSUE-11: explicit `flush()` after every write.
        # Line-buffering (buffering=1) flushes on newline IN PYTHON, but
        # the OS-level disk write is still buffered until close_log.
        # If the process aborts (e.g., uncaught exception in another
        # slot, OOM, segfault), the most recent N seconds of log lines
        # — exactly the lines that contain the crash context — are
        # lost. Explicit flush keeps the on-disk log within ~1 line
        # of reality so the post-mortem actually has data.
        if self._log_file is not None:
            try:
                self._log_file.write(msg + "\n")
                self._log_file.flush()
            except Exception:
                pass

    def write_line(self, msg: str):
        self.append_signal.emit(msg)

    def close_log(self):
        """Flush and close the log file handle. Called from MainWindow.closeEvent."""
        if self._log_file is not None:
            try:
                self._log_file.flush()
                self._log_file.close()
            except Exception:
                pass
            self._log_file = None
