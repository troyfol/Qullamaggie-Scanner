"""The start-time choice of a scheduled data refresh (9.4.1).

Shown by the job's process (`jobs.start_choice`) when a scheduled `refresh`
starts and the app is closed: "Run it minimized", "Open the app" or (9.7.0)
"Cancel this run", counting down and then running it minimized, so an
unattended night still runs. 10.0.0: the app does the refresh either way; the
choice is whether it shows. Closing the window (or Esc) is "minimized" too:
only the button cancels. It stays on top, because a task starts it with no
other window of ours on screen.

The runner branches off before the app loads Qt; this module loads it only
for the question, in the app exe (the command-line exe has no Qt and never
asks).
"""
from __future__ import annotations

import sys

# CLICKED (9.5.0): someone chose to run it minimized, so the progress window
# opens on screen. BACKGROUND: nobody answered; it starts in the tray.
BACKGROUND, CLICKED, APP, CANCEL = "background", "clicked", "app", "cancel"


def _text(job_name: str, after=()) -> str:
    follow = (f" What runs after it ({', '.join(after)}) is skipped too." if after else "")
    return (f"<b>{job_name}</b> is starting: the scheduled data refresh.<br><br>"
            "<b>Run it minimized</b> - the app opens minimized and runs it; a small "
            "window shows how far it is. The app can be used meanwhile, and stays open "
            "afterwards.<br>"
            "<b>Open the app</b> - the same, with the app on screen.<br>"
            f"<b>Cancel this run</b> - nothing is updated this time.{follow} The next "
            "scheduled run is not affected.")


def build(job_name: str, seconds: int, after=()):
    """`(box, minimized_button, app_button, tick)` — the dialog, unshown; the
    third button is `box.cancel_run_button`. `tick()` advances the countdown
    one second (a QTimer calls it). `after`: the jobs that follow this one."""
    from PyQt6.QtCore import Qt
    from PyQt6.QtWidgets import QMessageBox
    box = QMessageBox(QMessageBox.Icon.Question, "Trade Scanner FH", _text(job_name, after))
    box.setTextFormat(Qt.TextFormat.RichText)
    bg = box.addButton("Run it minimized", QMessageBox.ButtonRole.AcceptRole)
    app = box.addButton("Open the app", QMessageBox.ButtonRole.AcceptRole)
    box.cancel_run_button = box.addButton("Cancel this run", QMessageBox.ButtonRole.RejectRole)
    box.setDefaultButton(bg)
    box.setEscapeButton(bg)
    box.setWindowFlag(Qt.WindowType.WindowStaysOnTopHint, True)
    left = [int(seconds)]

    def say():
        box.setInformativeText(f"Running it minimized in {left[0]} s.")

    def tick():
        left[0] -= 1
        if left[0] <= 0:
            box.setProperty("timed_out", True)
            bg.click()
        else:
            say()
    say()
    return box, bg, app, tick


def answer(box, app_button) -> str:
    """What the closed dialog means."""
    clicked = box.clickedButton()
    if clicked is box.cancel_run_button:
        return CANCEL
    if clicked is app_button:
        return APP
    return BACKGROUND if box.property("timed_out") else CLICKED


def ask(job_name: str, *, seconds: int = 60, after=()) -> str:
    """Show the choice; BACKGROUND (no answer), CLICKED, APP or CANCEL."""
    from PyQt6.QtCore import QTimer
    from PyQt6.QtWidgets import QApplication
    qapp = QApplication.instance() or QApplication(sys.argv[:1])
    box, _bg, app_btn, tick = build(job_name, seconds, after)
    timer = QTimer(box)
    timer.setInterval(1000)
    timer.timeout.connect(tick)
    timer.start()
    box.raise_()
    box.activateWindow()
    box.exec()
    timer.stop()
    choice = answer(box, app_btn)
    del qapp
    return choice
