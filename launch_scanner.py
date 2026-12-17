"""Entry point for PyInstaller — launches the trading scanner GUI.

9.1.0: ``Trade_Scanner_FH.exe --run-job NAME`` runs one scheduled job instead
(what a Windows Task Scheduler task starts; see trade_scanner_fh/jobs.py). It
branches off here, before Qt loads and before the app's one-copy guard, so a
job runs with no window and beside an open app.

9.5.0: ``--job-progress`` is the progress window those jobs bring up (its own
process; gui/progress_window.py).

9.6.0: ``--job-report`` is the finished-jobs window the last of them brings up
(its own process; gui/report_window.py).
"""
import sys

if len(sys.argv) > 1 and sys.argv[1] == "--run-job":
    from trade_scanner_fh.jobs import runner_main
    sys.exit(runner_main(sys.argv[2:]))

if len(sys.argv) > 1 and sys.argv[1] == "--job-progress":
    from trade_scanner_fh.gui.progress_window import main as progress_main
    sys.exit(progress_main(sys.argv[2:]))

if len(sys.argv) > 1 and sys.argv[1] == "--job-report":
    from trade_scanner_fh.gui.report_window import main as report_main
    sys.exit(report_main(sys.argv[2:]))

from trade_scanner_fh.gui import main

main()
