"""Trading Scanner GUI subpackage.

Public entry point is `main()` — re-exported here so that
`from trade_scanner_fh.gui import main` continues to work after the
Phase 6 O1 split of the old monolithic gui.py into:

    theme.py         — dark stylesheet
    widgets.py       — IndicatorRow/Panel, LogPanel, ResultsTable, etc.
    workers.py       — QThread workers for scan/update/universe/bridge/fill
    dialogs.py       — WatchlistDialog
    main_window.py   — MainWindow + main()
"""
__all__ = ["main"]


def __getattr__(name):
    """9.5.0: the main window is loaded when asked for. The start window and the
    progress window are parts of this package too, and loading all of it (3.5 s,
    pandas) just to show a small dialog was waste."""
    if name == "main":
        from .main_window import main
        return main
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
