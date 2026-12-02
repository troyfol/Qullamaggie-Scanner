"""Run a backtest from source (v9.0.0) — the same as
``Trade_Scanner_CLI backtest``:

    python tools/backtest.py --config study.json [--out FOLDER] [--quiet]

Point TRADE_SCANNER_FH_DATA_DIR at the scanner_data folder to read (a copy
is safest; the backtest only reads it and writes its own output folder,
never inside the data directory). See docs/backtest.md.
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from trade_scanner_fh.cli import main  # noqa: E402

if __name__ == "__main__":
    sys.exit(main(["backtest", *sys.argv[1:]]))
