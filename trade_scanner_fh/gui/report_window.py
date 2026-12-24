"""The finished-jobs window (9.6.0): an account that stays until it is closed.

Its own process (`Trade_Scanner_FH.exe --job-report`), started when the LAST
background job ends (`jobs.report_when_last`): the end of a chain, a job on its
own, or a refresh the open app ran for a job. It lists every job that finished
since the window was last closed - a chain, a night, several nights - oldest
first, each with its steps, counts, warnings, failures and time taken
(`job_report`). A job that ends while it is open is added to it; another start
only brings it forward. Closing it marks the list read. The toasts stay.

Owner, 2026-12-17 (BUG-9.5.0-02). It only READS the run records, so
nothing in it can touch a job. 10.0.1 (owner, 2026-12-24): a run whose sources
had nothing for some tickers has a button per source that puts the ones you
tick on that source's skip list (`not_covered_dialog`); that is all it writes.
"""
from __future__ import annotations

import logging
import sys
import time
from datetime import datetime
from pathlib import Path
from typing import Callable, Optional

from PyQt6.QtCore import Qt, QTimer, QUrl
from PyQt6.QtGui import QDesktopServices
from PyQt6.QtWidgets import (
    QApplication, QFrame, QHBoxLayout, QLabel, QPushButton, QScrollArea,
    QVBoxLayout, QWidget,
)

from .. import job_report as jr
from .. import not_covered as nc
from .. import single_instance
from . import theme
from .progress_window import app_icon

log = logging.getLogger("scanner.gui")

TITLE = "Trade Scanner FH - finished jobs"
POLL_MS = 2000
WIDTH = 640
MAX_SCREEN_SHARE = 0.75          # of the screen's height, before it scrolls

_COLOR = {jr.OK: theme.TEXT, jr.WARNING: theme.STAR, jr.FAILED: theme.DISPLAY_TEXT,
          jr.STOPPED: theme.DISPLAY_TEXT, jr.SKIPPED: theme.MUTED,
          jr.HANDED: theme.MUTED, jr.OPENED: theme.MUTED,
          jr.CANCELLED: theme.MUTED}


class RunCard(QFrame):
    """One finished run: the job, when, its summary, its steps."""

    def __init__(self, entry: dict, parent=None):
        super().__init__(parent)
        self.entry = entry
        self.setObjectName("runCard")
        self.setStyleSheet(f"QFrame#runCard {{ border: 1px solid {theme.BORDER}; border-radius: 6px; }}")
        st = jr.state(entry)
        rec = entry["record"]
        lay = QVBoxLayout(self)
        lay.setContentsMargins(12, 9, 12, 9)
        lay.setSpacing(4)
        top = QHBoxLayout()
        self.lbl_job = QLabel(f"{jr.MARK.get(st, '·')}  {rec.get('job') or 'Background job'}")
        self.lbl_job.setStyleSheet(f"font-weight: bold; font-size: 13px; color: {_COLOR.get(st, theme.TEXT)};")
        self.lbl_when = QLabel(jr.when(entry))
        self.lbl_when.setStyleSheet(f"color: {theme.MUTED};")
        top.addWidget(self.lbl_job)
        top.addStretch()
        top.addWidget(self.lbl_when)
        lay.addLayout(top)
        self.lbl_summary = QLabel(jr.summary(entry))
        self.lbl_summary.setWordWrap(True)
        self.lbl_summary.setTextInteractionFlags(Qt.TextInteractionFlag.TextSelectableByMouse)
        self.lbl_summary.setVisible(bool(self.lbl_summary.text()))
        lay.addWidget(self.lbl_summary)
        self.lbl_details = QLabel("\n".join(jr.details(entry)))
        self.lbl_details.setTextFormat(Qt.TextFormat.PlainText)
        self.lbl_details.setWordWrap(True)
        self.lbl_details.setTextInteractionFlags(Qt.TextInteractionFlag.TextSelectableByMouse)
        self.lbl_details.setStyleSheet("font-size: 11px;")
        self.lbl_details.setVisible(bool(self.lbl_details.text()))
        lay.addWidget(self.lbl_details)
        self.log_path = rec.get("log")
        row = QHBoxLayout()
        self.skip_buttons: dict = {}
        try:
            self.found = nc.of_run(entry)
        except Exception as exc:                          # noqa: BLE001
            log.warning("not-covered tickers of a run not read: %s", exc)
            self.found = {}
        for source, tickers in self.found.items():
            what = "without prices" if source == "ohlcv" else "not covered"
            btn = QPushButton(f"{nc.NAMES[source]}: {len(tickers):,} {what}…")
            btn.setToolTip(f"Choose which of them go on the {nc.LIST_NAMES[source]}")
            btn.clicked.connect(lambda _c=False, s=source: self.open_not_covered(s))
            self.skip_buttons[source] = btn
            row.addWidget(btn)
        row.addStretch()
        if self.log_path and Path(self.log_path).exists():
            self.btn_log = QPushButton("Open log")
            self.btn_log.clicked.connect(self._open_log)
            row.addWidget(self.btn_log)
        else:
            self.btn_log = None
        if self.skip_buttons or self.btn_log is not None:
            lay.addLayout(row)

    def open_not_covered(self, source: str) -> None:
        """The run's not-covered tickers, one tab per source, this one in front."""
        from .not_covered_dialog import NotCoveredDialog
        NotCoveredDialog(self.found, show=source, parent=self.window(),
                         title=f"Not-Covered Tickers - {self.entry['record'].get('job') or 'job'}, "
                               f"{self.entry['finished']:%a %d %b}").exec()

    def _open_log(self) -> None:
        if self.log_path and Path(self.log_path).exists():
            QDesktopServices.openUrl(QUrl.fromLocalFile(self.log_path))


class ReportWindow(QWidget):
    """The window. `read(since)` returns the runs to list (a test seam)."""

    def __init__(self, *, asked_for: bool = False, read: Optional[Callable] = None,
                 on_quit: Optional[Callable] = None, now: Optional[Callable] = None):
        super().__init__()
        self._read = read or (lambda since: jr.unseen(since=since))
        self._on_quit = on_quit
        self.asked_for = asked_for
        self.since = jr.seen_until() or None
        self.entries: list = []
        self.cards: dict = {}
        self.quitting = False
        self.logging_off = False
        self._placed = False
        self.setWindowTitle(TITLE)
        self.setWindowIcon(app_icon())
        self.setMinimumWidth(WIDTH)
        outer = QVBoxLayout(self)
        outer.setContentsMargins(10, 10, 10, 10)
        outer.setSpacing(8)
        self.lbl_head = QLabel()
        self.lbl_head.setStyleSheet("font-weight: bold; font-size: 14px;")
        self.lbl_head.setWordWrap(True)
        outer.addWidget(self.lbl_head)
        self.scroll = QScrollArea()
        self.scroll.setWidgetResizable(True)
        self.scroll.setFrameShape(QFrame.Shape.NoFrame)
        self.body = QWidget()
        self._list = QVBoxLayout(self.body)
        self._list.setContentsMargins(0, 0, 0, 0)
        self._list.setSpacing(8)
        self._list.addStretch()
        self.scroll.setWidget(self.body)
        outer.addWidget(self.scroll, 1)
        bottom = QHBoxLayout()
        self.lbl_hint = QLabel("Closing this list marks it read. Each job's runs stay in the "
                               "Background jobs tab and in job_runs.")
        self.lbl_hint.setStyleSheet(f"color: {theme.MUTED}; font-size: 11px;")
        self.lbl_hint.setWordWrap(True)
        bottom.addWidget(self.lbl_hint, 1)
        self.btn_copy = QPushButton("Copy")
        self.btn_copy.setToolTip("Copy the whole list as text")
        self.btn_copy.clicked.connect(self.copy)
        bottom.addWidget(self.btn_copy)
        self.btn_close = QPushButton("Close")
        self.btn_close.clicked.connect(self.close)
        bottom.addWidget(self.btn_close)
        outer.addLayout(bottom)
        self.timer = QTimer(self)
        self.timer.setInterval(POLL_MS)
        self.timer.timeout.connect(self.poll)

    # -- life --
    def start(self) -> bool:
        """Read, then show. False when there is nothing to show and nobody
        asked: the process then ends at once."""
        self.poll(bring=False)
        if not self.entries and not self.asked_for:
            self.quit()
            return False
        self.bring_up(activate=self.asked_for)
        self.timer.start()
        return True

    def quit(self) -> None:
        if self.quitting:
            return
        self.quitting = True
        self.timer.stop()
        self.hide()
        if self._on_quit:
            self._on_quit()

    # -- reading --
    def poll(self, *, bring: bool = True) -> list:
        """Add the runs that finished since the last look. Returns the new ones."""
        if self.quitting:
            return []
        asked = jr.take_show_request()
        try:
            found = self._read(self.since)
        except Exception as exc:                          # noqa: BLE001
            log.debug("finished jobs not read: %s", exc)
            found = []
        new = [e for e in found if e["path"] not in self.cards]
        for e in new:
            card = RunCard(e, self.body)
            self.cards[e["path"]] = card
            self.entries.append(e)
            self._list.insertWidget(self._list.count() - 1, card)
        if new or not self.lbl_head.text():
            self.entries.sort(key=lambda e: (e["finished"], e["path"]))
            self.lbl_head.setText(jr.heading(self.entries))
            self._fit()
        if bring and (new or asked):
            self.bring_up(activate=asked and not new)
        return new

    def newest(self) -> Optional[datetime]:
        return max((e["finished"] for e in self.entries), default=None)

    def copy(self) -> str:
        text = jr.as_text(self.entries)
        cb = QApplication.clipboard()
        if cb is not None:
            cb.setText(text)
        return text

    # -- on the screen --
    def _fit(self) -> None:
        self.body.adjustSize()
        want = self.body.sizeHint().height() + self.lbl_head.sizeHint().height() + 90
        screen = QApplication.primaryScreen()
        cap = int(screen.availableGeometry().height() * MAX_SCREEN_SHARE) if screen else 800
        self.resize(max(self.width(), WIDTH), max(220, min(want, cap)))

    def _place(self) -> None:
        if self._placed:
            return
        self._placed = True
        screen = QApplication.primaryScreen()
        if screen is not None:
            r = screen.availableGeometry()
            self.move(r.center().x() - self.width() // 2, r.center().y() - self.height() // 2)

    def bring_up(self, *, activate: bool) -> None:
        """On screen and on top. Without `activate` it takes no focus: someone
        may be typing in another program when the last job ends."""
        self.setAttribute(Qt.WidgetAttribute.WA_ShowWithoutActivating, not activate)
        self._place()
        self.setWindowState(self.windowState() & ~Qt.WindowState.WindowMinimized)
        self.show()
        self.raise_()
        if activate:
            self.activateWindow()

    def closeEvent(self, event) -> None:
        # Logging off or shutting down is not "read": the list comes back.
        if not self.logging_off:
            newest = self.newest()
            if newest is not None:
                try:
                    jr.mark_seen(newest)
                except Exception as exc:                  # noqa: BLE001
                    log.warning("finished jobs not marked read: %s", exc)
        event.accept()
        self.quit()


def _log_errors() -> None:
    """A windowed exe has no console: write an error in a slot down instead."""
    def hook(kind, value, tb):
        import traceback
        try:
            from .. import config
            d = Path(config.LOG_DIR)
            d.mkdir(parents=True, exist_ok=True)
            with open(d / "report_window_errors.log", "a", encoding="utf-8") as fh:
                fh.write(f"{time.strftime('%Y-%m-%d %H:%M:%S')}\n"
                         + "".join(traceback.format_exception(kind, value, tb)) + "\n")
        except Exception:                                 # noqa: BLE001
            pass
    sys.excepthook = hook


def main(argv=None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    show = "--show" in args
    if not single_instance.acquire(jr.viewer_key()):
        jr.ask_to_show()                  # the open one adds what is new and comes forward
        return 0
    _log_errors()
    jr.take_show_request()                # a leftover from a window that closed
    app = QApplication.instance() or QApplication(sys.argv[:1])
    app.setQuitOnLastWindowClosed(False)
    app.setStyleSheet(theme.DARK_STYLESHEET)
    win = ReportWindow(asked_for=show, on_quit=app.quit)
    app.commitDataRequest.connect(lambda _m: setattr(win, "logging_off", True))
    if not win.start():
        return 0
    return int(app.exec())


if __name__ == "__main__":
    sys.exit(main())
