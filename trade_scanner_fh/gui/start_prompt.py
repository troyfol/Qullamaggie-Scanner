"""The start-time choice of a scheduled data refresh (9.4.1).

Shown by the job runner (`jobs.start_choice`) when a scheduled `refresh` starts
and the app is closed: "Run in the background" or "Open the app", counting
down and then running in the background, so an unattended night still runs.
Closing the window (or Esc) is "background" too. It stays on top, because a
task starts it with no other window of ours on screen.

The runner branches off before the app loads Qt; this module loads it only
for the question, in the app exe (the command-line exe has no Qt and never
asks).
"""
from __future__ import annotations

import sys

# CLICKED (9.5.0): someone chose the background, so the progress window opens
# on screen. BACKGROUND: nobody answered; it starts in the tray.
BACKGROUND, CLICKED, APP = "background", "clicked", "app"


def _text(job_name: str) -> str:
    return (f"<b>{job_name}</b> is starting: the scheduled data refresh.<br><br>"
            "<b>Run in the background</b> - a small window shows how far it is. The app "
            "can't be opened until it finishes, or until you stop it.<br>"
            "<b>Open the app</b> - the app opens instead and does the same update as "
            "it starts.")


def build(job_name: str, seconds: int):
    """`(box, background_button, app_button, tick)` — the dialog, unshown.
    `tick()` advances the countdown one second (a QTimer calls it)."""
    from PyQt6.QtCore import Qt
    from PyQt6.QtWidgets import QMessageBox
    box = QMessageBox(QMessageBox.Icon.Question, "Trade Scanner FH", _text(job_name))
    box.setTextFormat(Qt.TextFormat.RichText)
    bg = box.addButton("Run in the background", QMessageBox.ButtonRole.AcceptRole)
    app = box.addButton("Open the app", QMessageBox.ButtonRole.RejectRole)
    box.setDefaultButton(bg)
    box.setEscapeButton(bg)
    box.setWindowFlag(Qt.WindowType.WindowStaysOnTopHint, True)
    left = [int(seconds)]

    def say():
        box.setInformativeText(f"Running in the background in {left[0]} s.")

    def tick():
        left[0] -= 1
        if left[0] <= 0:
            box.setProperty("timed_out", True)
            bg.click()
        else:
            say()
    say()
    return box, bg, app, tick


def ask(job_name: str, *, seconds: int = 60) -> str:
    """Show the choice; BACKGROUND (no answer), CLICKED or APP."""
    from PyQt6.QtCore import QTimer
    from PyQt6.QtWidgets import QApplication
    qapp = QApplication.instance() or QApplication(sys.argv[:1])
    box, bg, app_btn, tick = build(job_name, seconds)
    timer = QTimer(box)
    timer.setInterval(1000)
    timer.timeout.connect(tick)
    timer.start()
    box.raise_()
    box.activateWindow()
    box.exec()
    timer.stop()
    choice = APP if box.clickedButton() is app_btn \
        else BACKGROUND if box.property("timed_out") else CLICKED
    del qapp
    return choice
