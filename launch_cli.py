"""Entry point for PyInstaller — the headless command line
(Trade_Scanner_CLI.exe, v9.0.0). Imports no Qt; see trade_scanner_fh/cli.py."""
import sys

from trade_scanner_fh.cli import main

sys.exit(main())
