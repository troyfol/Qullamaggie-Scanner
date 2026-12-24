"""The progress window of running background jobs (9.5.0).

Its own process (`Trade_Scanner_FH.exe --job-progress`), started by a job that
lasts more than a few seconds (`jobs._view_later`), the Background jobs tab,
the app's "already running" message or `schedule progress --window`. It only
READS the jobs' progress files (`job_progress`), so closing it, or a crash in
it, can't touch a run.

Owner, 2026-12-13: it starts in the tray, and opens on screen only when someone
just clicked "Run in the background"; its X (and minimise) hides it in the
tray and leaves the job running, so only Stop ends a job.

One copy per data folder. A card per job: the step, the count, the time left
in the step, the latest line, the steps done and to come, Stop and Open log.
An ended job's card shows its result for `HOLD_SEC`; with no job left the
window closes itself.
"""
from __future__ import annotations

import html
import logging
import sys
import time
from pathlib import Path
from typing import Callable, Optional

from PyQt6.QtCore import QEvent, QFileInfo, Qt, QTimer, QUrl, pyqtSignal
from PyQt6.QtGui import QAction, QDesktopServices, QIcon
from PyQt6.QtWidgets import (
    QApplication, QFileIconProvider, QFrame, QHBoxLayout, QLabel, QMenu,
    QMessageBox, QProgressBar, QPushButton, QStyle, QSystemTrayIcon, QVBoxLayout,
    QWidget,
)

from .. import job_progress as jp
from .. import single_instance
from . import theme

log = logging.getLogger("scanner.gui")

TITLE = "Trade Scanner FH - background jobs"
POLL_MS = 1000
# Looks in a row without a job before the window closes itself. One used to be
# enough, and a progress file that couldn't be read at that moment closed it in
# the middle of a job (10.0.1).
EMPTY_LOOKS = 5
HOLD_SEC = 20                  # how long an ended job's result stays
WIDTH = 520
TIP_CHARS = 127                # a Windows tray tooltip holds no more

_MARK = {"ok": "✓", "skipped": "–", "warning": "!", "failed": "✗", "stopped": "■",
         "running": "▶", "pending": "·"}


def steps_html(e: dict) -> str:
    """The job's steps in one wrapped line: done, running, still to come."""
    out = []
    for s in e.get("steps") or []:
        state = s.get("state", "pending")
        text = f"{_MARK.get(state, '·')} {html.escape(str(s.get('title', '')))}".replace(" ", "&nbsp;")
        color = {"running": theme.ACCENT_HOVER, "failed": theme.DISPLAY_TEXT,
                 "warning": theme.STAR, "ok": theme.TEXT}.get(state, theme.MUTED)
        weight = "bold" if state == "running" else "normal"
        out.append(f"<span style='color:{color}; font-weight:{weight}'>{text}</span>")
    return " &nbsp; ".join(out) if len(out) > 1 else ""


def count_line(e: dict, *, now: Optional[float] = None) -> str:
    """'8,200 of 14,772 (55%), about 55 min left in this step'."""
    text = jp.count_text(e)
    if not text:
        return ""
    text += f" ({jp.percent(e)}%)"
    left = jp.seconds_left(e, now=now)
    if left is not None and not e.get("stopping"):
        text += f", about {jp.fmt_duration(max(left, 1))} left in this step"
    return text


class ElidedLabel(QLabel):
    """One line, cut with … to the width it has (the tooltip has all of it)."""

    def __init__(self, parent=None):
        super().__init__(parent)
        self._full = ""
        self.setMinimumWidth(10)

    def set_full(self, text: str) -> None:
        self._full = text
        self.setToolTip(text)
        self._cut()

    def _cut(self) -> None:
        self.setText(self.fontMetrics().elidedText(
            self._full, Qt.TextElideMode.ElideRight, max(10, self.width() - 4)))

    def resizeEvent(self, event) -> None:
        super().resizeEvent(event)
        self._cut()


class JobCard(QFrame):
    stop_clicked = pyqtSignal(str)

    def __init__(self, entry_id: str, parent=None):
        super().__init__(parent)
        self.entry_id = entry_id
        self.entry: dict = {}
        self.setObjectName("jobCard")
        self.setStyleSheet(f"QFrame#jobCard {{ border: 1px solid {theme.BORDER}; border-radius: 6px; }}")
        lay = QVBoxLayout(self)
        lay.setContentsMargins(12, 10, 12, 10)
        lay.setSpacing(5)
        top = QHBoxLayout()
        self.lbl_job = QLabel()
        self.lbl_job.setStyleSheet("font-weight: bold; font-size: 13px;")
        self.lbl_time = QLabel()
        self.lbl_time.setStyleSheet(f"color: {theme.MUTED};")
        top.addWidget(self.lbl_job)
        top.addStretch()
        top.addWidget(self.lbl_time)
        lay.addLayout(top)
        self.lbl_step = QLabel()
        self.lbl_step.setWordWrap(True)
        lay.addWidget(self.lbl_step)
        self.bar = QProgressBar()
        self.bar.setTextVisible(False)
        self.bar.setFixedHeight(10)
        lay.addWidget(self.bar)
        self.lbl_count = QLabel()
        self.lbl_count.setWordWrap(True)
        lay.addWidget(self.lbl_count)
        self.lbl_steps = QLabel()
        self.lbl_steps.setTextFormat(Qt.TextFormat.RichText)
        self.lbl_steps.setWordWrap(True)
        self.lbl_steps.setStyleSheet("font-size: 11px;")
        lay.addWidget(self.lbl_steps)
        bottom = QHBoxLayout()
        self.lbl_line = ElidedLabel()
        self.lbl_line.setStyleSheet(f"color: {theme.MUTED}; font-size: 11px;")
        bottom.addWidget(self.lbl_line, 1)
        self.btn_log = QPushButton("Open log")
        self.btn_log.clicked.connect(self._open_log)
        bottom.addWidget(self.btn_log)
        self.btn_stop = QPushButton("Stop")
        self.btn_stop.clicked.connect(lambda: self.stop_clicked.emit(self.entry_id))
        bottom.addWidget(self.btn_stop)
        lay.addLayout(bottom)

    def show_entry(self, e: dict, *, now: Optional[float] = None) -> None:
        now = now or time.time()
        self.entry = e
        state = e["state"]
        self.lbl_job.setText(str(e.get("job") or "Background job"))
        ended = e.get("finished_t") if state != jp.RUNNING else None
        if state == jp.LOST:
            ended = e.get("updated_t")
        took = jp.fmt_duration((ended or now) - float(e.get("started_t") or now))
        started = str(e.get("started") or "")[11:16]
        self.lbl_time.setText(f"started {started}, "
                              f"{'running' if state == jp.RUNNING else 'ran'} {took}")
        self.lbl_steps.setText(steps_html(e))
        self.lbl_steps.setVisible(bool(self.lbl_steps.text()))
        self.btn_log.setVisible(bool(e.get("log")))
        if state == jp.RUNNING:
            self._show_running(e, now)
        else:
            self._show_ended(e, state)

    def _show_running(self, e: dict, now: float) -> None:
        stopping = bool(e.get("stopping"))
        self.lbl_step.setText(("Stopping after the ticker in hand: " if stopping else "")
                              + jp.step_text(e))
        pct = jp.percent(e)
        if pct is None:
            self.bar.setRange(0, 0)               # busy: this step has no count
        else:
            self.bar.setRange(0, 100)
            self.bar.setValue(pct)
        bits = [b for b in (count_line(e, now=now), e.get("detail")) if b]
        self.lbl_count.setText("\n".join(bits))
        self.lbl_count.setVisible(bool(bits))
        self.lbl_line.set_full(str(e.get("line") or ""))
        self.btn_stop.setVisible(bool(e.get("stoppable")))
        self.btn_stop.setEnabled(not stopping)
        self.btn_stop.setText("Stopping…" if stopping else "Stop")

    def _show_ended(self, e: dict, state: str) -> None:
        if state == jp.LOST:
            text = "It ended without finishing (its process is gone). The log shows how far it got."
        else:
            text = str(e.get("summary") or ("Finished" if e.get("ok") else "Finished with errors"))
        self.lbl_step.setText(text)
        self.bar.setRange(0, 100)
        self.bar.setValue(100 if state == jp.FINISHED and e.get("ok") and not e.get("stopped") else 0)
        self.lbl_count.setVisible(False)
        self.lbl_line.set_full("")
        self.btn_stop.setVisible(False)

    def _open_log(self) -> None:
        p = self.entry.get("log")
        if p and Path(p).exists():
            QDesktopServices.openUrl(QUrl.fromLocalFile(p))


def app_icon() -> QIcon:
    """The app's own icon: the exe's when frozen, the repo's .ico from source."""
    if getattr(sys, "frozen", False):
        icon = QFileIconProvider().icon(QFileInfo(sys.executable))
    else:
        icon = QIcon(str(Path(__file__).resolve().parents[2] / "barchart_zacks.ico"))
    if icon.isNull() or not icon.availableSizes():
        icon = QApplication.style().standardIcon(QStyle.StandardPixmap.SP_ComputerIcon)
    return icon


class ProgressWindow(QWidget):
    """The window and its tray icon. `on_quit` ends the process."""

    def __init__(self, *, asked_for: bool = False, read: Callable = jp.entries,
                 clock: Callable = time.time, on_quit: Optional[Callable] = None,
                 tray: bool = True):
        super().__init__()
        self._read, self._clock, self._on_quit = read, clock, on_quit
        self.asked_for = asked_for           # opened by a person: says "nothing is running"
        self.cards: dict = {}
        self._seen_running: set = set()
        self._ended_at: dict = {}
        self._had_jobs = False
        self._empty_looks = 0
        self._told_tray = False
        self._placed = False
        self.quitting = False
        self.setWindowTitle(TITLE)
        self.setWindowIcon(app_icon())
        self.setFixedWidth(WIDTH)
        self._lay = QVBoxLayout(self)
        self._lay.setContentsMargins(10, 10, 10, 10)
        self._lay.setSpacing(8)
        self.lbl_empty = QLabel("No background job is running.")
        self.lbl_empty.setAlignment(Qt.AlignmentFlag.AlignCenter)
        self.lbl_empty.setMinimumHeight(60)
        self._lay.addWidget(self.lbl_empty)
        self.lbl_hint = QLabel("Closing this window leaves the jobs running; it stays in the tray.")
        self.lbl_hint.setStyleSheet(f"color: {theme.MUTED}; font-size: 11px;")
        self._lay.addWidget(self.lbl_hint)
        self.tray: Optional[QSystemTrayIcon] = None
        if tray and QSystemTrayIcon.isSystemTrayAvailable():
            self.tray = QSystemTrayIcon(self.windowIcon(), self)
            self.menu = QMenu()
            self.menu.aboutToShow.connect(self._fill_menu)
            self.tray.setContextMenu(self.menu)
            self.tray.activated.connect(self._on_tray)
        self.timer = QTimer(self)
        self.timer.setInterval(POLL_MS)
        self.timer.timeout.connect(self.poll)

    # -- life --
    def start(self, *, show: bool) -> None:
        if self.tray is not None:
            self._fill_menu()
            self.tray.show()
        self.timer.start()
        self.poll()
        if self.quitting:
            return
        if show:
            self.bring_up(activate=False)
        elif self.tray is None:              # no tray to live in: the taskbar
            self._place()
            self.showMinimized()

    def quit(self) -> None:
        if self.quitting:
            return
        self.quitting = True
        self.timer.stop()
        if self.tray is not None:
            self.tray.hide()
        self.hide()
        if self._on_quit:
            self._on_quit()

    # -- reading --
    def poll(self) -> None:
        if self.quitting:
            return
        if jp.take_show_request():
            self.asked_for = True
            self.bring_up(activate=True)
        now = self._clock()
        shown = []
        for e in self._read():
            eid = e["id"]
            if e["state"] == jp.RUNNING:
                self._seen_running.add(eid)
                shown.append(e)
                continue
            if eid not in self._ended_at:
                # One we never saw running counts from its own end, so a window
                # opened later doesn't parade yesterday's jobs.
                self._ended_at[eid] = now if eid in self._seen_running else float(
                    e.get("finished_t") or e.get("updated_t") or 0)
            if now - self._ended_at[eid] < HOLD_SEC:
                shown.append(e)
        self._empty_looks = 0 if shown else self._empty_looks + 1
        if self._had_jobs and 0 < self._empty_looks < EMPTY_LOOKS:
            return                           # what it shows stays until that is sure
        self._show_cards(shown, now)
        self._update_tray(shown)
        if shown:
            self._had_jobs = True
        elif self._had_jobs or not self.asked_for:
            self.quit()

    def live(self) -> list:
        return [c.entry for c in self.cards.values() if c.entry.get("state") == jp.RUNNING]

    def _show_cards(self, shown: list, now: float) -> None:
        ids = [e["id"] for e in shown]
        changed = False
        for eid in [i for i in self.cards if i not in ids]:
            card = self.cards.pop(eid)
            self._lay.removeWidget(card)
            card.hide()
            card.deleteLater()
            changed = True
        for e in shown:
            card = self.cards.get(e["id"])
            if card is None:
                card = JobCard(e["id"], self)
                card.stop_clicked.connect(self.ask_stop)
                self.cards[e["id"]] = card
                self._lay.insertWidget(self._lay.count() - 1, card)
                card.show()
                changed = True
            card.show_entry(e, now=now)
        self.lbl_empty.setVisible(not shown)
        self.lbl_hint.setVisible(bool(self.live()) and self.tray is not None)
        # The wrapped labels' height depends on the width; sizeHint guesses a
        # narrower one and leaves a gap below.
        h = (self._lay.heightForWidth(WIDTH) if self._lay.hasHeightForWidth()
             else self.sizeHint().height())
        h += 4 * len(self.cards)             # the cards' borders, which it leaves out
        if h != self.height():
            grown = h - self.height()
            self.resize(WIDTH, h)
            if self._placed and changed:     # it sits in the corner: grow upwards
                self.move(self.x(), max(0, self.y() - grown))

    # -- the tray --
    def _update_tray(self, shown: list) -> None:
        if self.tray is None:
            return
        lines = []
        for e in shown:
            if e["state"] == jp.RUNNING:
                pct = jp.percent(e)
                lines.append(f"{e['job']}: {e.get('step') or 'starting'}"
                             + (f" {pct}%" if pct is not None else ""))
            else:
                lines.append(f"{e['job']}: ended")
        text = "\n".join(lines) or TITLE
        self.tray.setToolTip(text if len(text) <= TIP_CHARS else text[:TIP_CHARS - 1] + "…")

    def _fill_menu(self) -> None:
        self.menu.clear()
        show = QAction("Show progress", self.menu)
        show.triggered.connect(lambda: self.bring_up(activate=True))
        self.menu.addAction(show)
        for e in self.live():
            if e.get("stoppable"):
                act = QAction(f"Stop {e['job']}…", self.menu)
                act.setEnabled(not e.get("stopping"))
                act.triggered.connect(lambda _c=False, i=e["id"]: self.ask_stop(i))
                self.menu.addAction(act)
        self.menu.addSeparator()
        close = QAction("Remove this icon (jobs keep running)", self.menu)
        close.triggered.connect(self.quit)
        self.menu.addAction(close)

    def _on_tray(self, reason) -> None:
        if reason in (QSystemTrayIcon.ActivationReason.Trigger,
                      QSystemTrayIcon.ActivationReason.DoubleClick):
            self.bring_up(activate=True)

    # -- on and off the screen --
    def _place(self) -> None:
        """Bottom right, beside the tray, the first time."""
        if self._placed:
            return
        self._placed = True
        screen = QApplication.primaryScreen()
        if screen is not None:
            r = screen.availableGeometry()
            self.move(r.right() - self.width() - 24, max(r.top(), r.bottom() - self.height() - 56))

    def bring_up(self, *, activate: bool) -> None:
        """On screen. Without `activate` it takes no focus: someone may be
        typing in another program when a job starts."""
        self.setAttribute(Qt.WidgetAttribute.WA_ShowWithoutActivating, not activate)
        self._place()
        self.setWindowState(self.windowState() & ~Qt.WindowState.WindowMinimized)
        self.show()
        self.raise_()
        if activate:
            self.activateWindow()

    def to_tray(self) -> None:
        self.hide()
        if not self._told_tray and self.tray is not None:
            self._told_tray = True
            self.tray.showMessage(
                TITLE, "Still running. Click this icon to see the progress again (it may be "
                       "under the ^ arrow beside the clock).",
                QSystemTrayIcon.MessageIcon.Information, 6000)

    def closeEvent(self, event) -> None:
        if not self.quitting and self.live() and self.tray is not None:
            event.ignore()
            self.to_tray()
            return
        event.accept()
        self.quit()

    def changeEvent(self, event) -> None:
        super().changeEvent(event)
        if (event.type() == QEvent.Type.WindowStateChange and self.isMinimized()
                and self.tray is not None and not self.quitting):
            QTimer.singleShot(0, self.to_tray)

    # -- stopping --
    def ask_stop(self, entry_id: str) -> bool:
        card = self.cards.get(entry_id)
        if card is None or card.entry.get("state") != jp.RUNNING:
            return False
        e = card.entry
        if QMessageBox.question(
                self if self.isVisible() else None, TITLE,
                f"Stop {e['job']}?\n\n{jp.stop_note(e)}",
                QMessageBox.StandardButton.Yes | QMessageBox.StandardButton.No,
                QMessageBox.StandardButton.No) != QMessageBox.StandardButton.Yes:
            return False
        if not jp.alive(Path(e["path"])):     # it ended while the question was up
            return False
        try:
            jp.request_stop(e)
        except OSError as exc:
            QMessageBox.warning(self, TITLE, f"Could not ask it to stop: {exc}")
            return False
        e["stopping"] = True
        if entry_id in self.cards:
            card.show_entry(e, now=self._clock())
        return True


def _log_errors() -> None:
    """A windowed exe has no console, and PyQt ends the process on an error in
    a slot: write it down instead, and carry on."""
    def hook(kind, value, tb):
        import traceback
        try:
            from .. import config
            d = Path(config.LOG_DIR)
            d.mkdir(parents=True, exist_ok=True)
            with open(d / "progress_window_errors.log", "a", encoding="utf-8") as fh:
                fh.write(f"{time.strftime('%Y-%m-%d %H:%M:%S')}\n"
                         + "".join(traceback.format_exception(kind, value, tb)) + "\n")
        except Exception:                                 # noqa: BLE001
            pass
    sys.excepthook = hook


def main(argv=None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    show = "--show" in args
    if not single_instance.acquire(jp.viewer_key()):
        if show:
            jp.ask_to_show()
        return 0
    _log_errors()
    jp.take_show_request()                    # a leftover from a window that closed
    app = QApplication.instance() or QApplication(sys.argv[:1])
    app.setQuitOnLastWindowClosed(False)
    app.setStyleSheet(theme.DARK_STYLESHEET)
    win = ProgressWindow(asked_for=show, on_quit=app.quit)
    app.commitDataRequest.connect(lambda _m: setattr(win, "quitting", True))   # logging off
    win.start(show=show)
    if win.quitting:
        return 0
    return int(app.exec())


if __name__ == "__main__":
    sys.exit(main())
