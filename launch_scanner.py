"""Entry point for PyInstaller — launches the trading scanner GUI.

9.1.0: ``Trade_Scanner_FH.exe --run-job NAME`` runs one scheduled job instead
(what a Windows Task Scheduler task starts; see trade_scanner_fh/jobs.py). It
branches off here, before Qt loads and before the app's one-copy guard, so a
job runs with no window and beside an open app.
"""
import sys

if len(sys.argv) > 1 and sys.argv[1] == "--run-job":
    from trade_scanner_fh.jobs import runner_main
    sys.exit(runner_main(sys.argv[2:]))

from trade_scanner_fh.gui import main

main()
