"""The filter pane (v9.0.0, Phase 10): the left side of the main window.

    ▾ Active filters  16                      (collapsible, open at launch)
      [% Gain >= 20.0% ×] [RS S&P >= 1.0 ×] ...   one chip per live row
    ▾ Categories — Range / Volatility         (collapsible, open at launch)
      [★ Favorites 1] [Trend 3] [Gaps 1] ...      one pill per category
    IndicatorPanel                                 the shown category's rows

A chip shows the row's funnel label ("ADR% >= 3.0%"); Filter chips are
filled, Display Only chips outlined in the Display red. Clicking a chip shows
its row; its × switches the row off. Both bars wrap (FlowLayout) instead of
widening the window, and chip text is elided so one long label cannot raise
the pane's minimum width. Everything here reads the panel; the panel owns
every value, so nothing in this pane can change a scan.
"""
from __future__ import annotations

from datetime import date

from PyQt6.QtCore import Qt, pyqtSignal
from PyQt6.QtWidgets import (
    QButtonGroup, QFrame, QHBoxLayout, QLabel, QPushButton, QToolButton,
    QVBoxLayout, QWidget,
)

from ..filters import registry as _reg
from .flow_layout import FlowLayout

CHIP_MAX_CHARS = 34


def chip_display_text(text: str) -> str:
    """The funnel label as a chip shows it: >= / <= as ≥ / ≤, elided."""
    s = str(text).replace(">=", "≥").replace("<=", "≤")
    if len(s) > CHIP_MAX_CHARS:
        s = s[: CHIP_MAX_CHARS - 1].rstrip() + "…"
    return s


def _button_text(s: str) -> str:
    """A button reads "&" as a shortcut marker ("RS S&P" showed "RS SP")."""
    return s.replace("&", "&&")


def _repolish(w: QWidget) -> None:
    st = w.style()
    st.unpolish(w)
    st.polish(w)


class SectionToggle(QToolButton):
    """A pane section's header: ▾/▸ plus a caption; checked = open."""

    def __init__(self, parent=None):
        super().__init__(parent)
        self.setObjectName("sectionToggle")
        self.setCheckable(True)
        self.setChecked(True)
        self.setAutoRaise(True)
        self.setToolButtonStyle(Qt.ToolButtonStyle.ToolButtonTextOnly)
        self._caption = ""
        self.toggled.connect(lambda _on: self._paint())

    def set_caption(self, caption: str, tooltip: str) -> None:
        self._caption = caption
        self.setToolTip(tooltip)
        self._paint()

    def _paint(self) -> None:
        arrow = "▾" if self.isChecked() else "▸"
        self.setText(_button_text(f"{arrow}  {self._caption}"))


class FilterChip(QFrame):
    """One live row: its funnel label (click → show the row) and ×."""

    def __init__(self, key: str, mode: str, text: str, parent=None):
        super().__init__(parent)
        self.key, self.mode, self.full_text = key, mode, text
        self.setObjectName("filterChip")
        self.setProperty("mode", mode)
        lay = QHBoxLayout(self)
        lay.setContentsMargins(7, 0, 1, 0)
        lay.setSpacing(0)
        self.label = QToolButton()
        self.label.setObjectName("chipLabel")
        self.label.setAutoRaise(True)
        self.label.setText(_button_text(chip_display_text(text)))
        self.label.setCursor(Qt.CursorShape.PointingHandCursor)
        kind = "Filter" if mode == "filter" else "Display only"
        self.label.setToolTip(f"{text}\n{kind} — click to show this row.")
        self.close_btn = QToolButton()
        self.close_btn.setObjectName("chipClose")
        self.close_btn.setAutoRaise(True)
        self.close_btn.setText("×")
        self.close_btn.setCursor(Qt.CursorShape.PointingHandCursor)
        self.close_btn.setToolTip(f"Switch off: {text}")
        lay.addWidget(self.label)
        lay.addWidget(self.close_btn)


class FilterPane(QWidget):
    """Active-filter strip + category pills above the IndicatorPanel."""

    # Re-emitted for tests and the main window: the strip was rebuilt.
    refreshed = pyqtSignal()

    def __init__(self, panel, parent=None):
        super().__init__(parent)
        self.panel = panel
        lay = QVBoxLayout(self)
        lay.setContentsMargins(0, 0, 0, 0)
        lay.setSpacing(3)

        # Active filters ----------------------------------------------------
        self.active_toggle = SectionToggle()
        self.active_body = QFrame()
        self.active_body.setObjectName("activeStrip")
        self._chip_flow = FlowLayout(self.active_body, margin=4, h_spacing=4,
                                     v_spacing=4)
        self._none_label = QLabel("No filters on.")
        self._none_label.setObjectName("panelHint")
        self._chip_flow.addWidget(self._none_label)
        self.chips: list = []
        self.active_toggle.toggled.connect(self.active_body.setVisible)

        # Categories --------------------------------------------------------
        self.category_toggle = SectionToggle()
        self.category_body = QWidget()
        self.category_body.setObjectName("categoryBar")
        self._pill_flow = FlowLayout(self.category_body, margin=0, h_spacing=4,
                                     v_spacing=4)
        self._pill_group = QButtonGroup(self)
        self._pill_group.setExclusive(True)
        self.pills: dict = {}
        for cat in panel.categories():
            b = QPushButton(cat)
            b.setObjectName("categoryPill")
            b.setCheckable(True)
            b.setFocusPolicy(Qt.FocusPolicy.TabFocus)
            b.clicked.connect(lambda _c=False, _cat=cat: self.panel.set_category(_cat))
            self._pill_group.addButton(b)
            self._pill_flow.addWidget(b)
            self.pills[cat] = b
        self.category_toggle.toggled.connect(self.category_body.setVisible)

        lay.addWidget(self.active_toggle)
        lay.addWidget(self.active_body)
        lay.addWidget(self.category_toggle)
        lay.addWidget(self.category_body)
        lay.addWidget(panel, 1)

        panel.filters_changed.connect(self.refresh)
        panel.category_changed.connect(lambda _c: self._refresh_pills())
        self.refresh()

    # ------------------------------------------------------------------

    def _chip_texts(self) -> dict:
        try:
            today = date.today()
            return _reg.chip_texts(self.panel.build_scan_params(today, today))
        except Exception:                                  # pragma: no cover
            return {}

    def refresh(self) -> None:
        """Rebuild the chips and the pill counts from the panel's rows."""
        active = self.panel.active_rows()
        texts = self._chip_texts() if active else {}
        for chip in self.chips:
            self._chip_flow.removeWidget(chip)
            chip.hide()
            chip.deleteLater()
        self.chips = []
        for key, mode in active:
            text = texts.get(key) or _reg.get(key).label
            chip = FilterChip(key, mode, text)
            chip.label.clicked.connect(lambda _c=False, _k=key: self.panel.go_to_row(_k))
            chip.close_btn.clicked.connect(lambda _c=False, _k=key: self.panel.switch_off(_k))
            self._chip_flow.addWidget(chip)
            self.chips.append(chip)
        self._none_label.setVisible(not active)
        n_f = sum(1 for _k, m in active if m == "filter")
        n_d = len(active) - n_f
        self.active_toggle.set_caption(
            f"Active filters  {len(active)}" if active else "Active filters",
            f"{n_f} filtering, {n_d} display only. Click a chip to show its row; "
            "its × switches the row off. Click here to fold this strip.")
        self._refresh_pills()
        self.active_body.updateGeometry()
        self.refreshed.emit()

    def _refresh_pills(self) -> None:
        counts = self.panel.category_counts()
        current = self.panel.current_category()
        for cat, b in self.pills.items():
            n = counts.get(cat, 0)
            name = f"★ {cat}" if cat == self.panel.FAVORITES else cat
            b.setText(_button_text(f"{name}  {n}" if n else name))
            b.setProperty("live", bool(n))
            b.setChecked(cat == current)
            on = "" if not n else f" — {n} on"
            b.setToolTip(f"Show the {cat} rows{on}." if cat != self.panel.FAVORITES
                         else f"Show the starred rows{on}.")
            _repolish(b)
        self.category_toggle.set_caption(
            f"Categories — {current}",
            "Choose which filters the panel shows. Click here to fold the "
            "category buttons.")
