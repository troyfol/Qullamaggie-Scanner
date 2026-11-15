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
__version__ = "8.2.0"
__title__ = "trade_scanner_fh"
