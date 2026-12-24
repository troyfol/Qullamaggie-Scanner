"""trade_scanner_fh — a breakout / momentum stock scanner with an earnings layer.

Scans a US-listed universe over cached daily OHLCV with three-state filter
families (Off / Filter / Display Only), declared in `filters/` (see
`filters.registry`). Earnings data comes from a per-quarter history merged
across Finviz (top priority), Zacks and Finnhub — all adjusted / non-GAAP —
plus last / next report dates from the Nasdaq calendar and Yahoo. Every
date-sensitive read is clamped to the scan's End date (point-in-time).

The GUI lives in `gui/`; user data lives in `scanner_data/` beside the exe
(or `TRADE_SCANNER_FH_DATA_DIR` when running from source).
"""
__version__ = "10.0.1"
__title__ = "trade_scanner_fh"


def __getattr__(name):
    """`from trade_scanner_fh import run_spec` (v9.0.0, Phase 8): the run-spec
    API, imported on first use so the GUI's start-up does not pay for it."""
    if name == "run_spec":
        from .runspec import run_spec
        return run_spec
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
