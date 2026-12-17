# -*- mode: python ; coding: utf-8 -*-
"""PyInstaller spec for Trade_Scanner_FH — the Finnhub fork of the
trading scanner.

  - Output: dist/Trade_Scanner_FH/ (windowed, --onedir). Was --onefile until
    2026-08-13; see the comment above EXE() for why it changed and what it
    means for scanner_data/ placement and for releases.
  - hiddenimports cover the trade_scanner_fh package plus its lazy
    runtime deps (yfinance, lxml, keyring, openpyxl, curl_cffi,
    psutil, win32api, finnhub, …).
  - excludes PySide6 / shiboken6 so the build doesn't abort when the
    shared environment carries two Qt bindings; this app is PyQt6-only.
  - The Zacks scraper is HTTP-only (curl_cffi TLS impersonation);
    no Playwright / Chromium is bundled.

Works with venv or conda.
"""

import sys
from pathlib import Path

# Use base_prefix to find the actual Python installation (works in venv and conda)
BASE_PREFIX = Path(getattr(sys, 'base_prefix', sys.prefix))
CONDA_BIN = BASE_PREFIX / "Library" / "bin"
QT_PLUGINS = BASE_PREFIX / "Library" / "lib" / "qt6" / "plugins"

# --- C-library DLLs needed by Python extension modules ---
REQUIRED_DLLS = [
    "ffi.dll",              # _ctypes.pyd
    "ffi-8.dll",            # _ctypes.pyd (newer builds)
    "libexpat.dll",         # pyexpat.pyd
    "libssl-3-x64.dll",    # _ssl.pyd
    "libcrypto-3-x64.dll", # _ssl.pyd
    "sqlite3.dll",          # _sqlite3.pyd
    "liblzma.dll",          # _lzma.pyd
    "LIBBZ2.dll",           # _bz2.pyd
]

binaries = []
for dll_name in REQUIRED_DLLS:
    dll_path = CONDA_BIN / dll_name
    if dll_path.exists():
        binaries.append((str(dll_path), "."))

# --- Qt6 DLLs (conda stores them separately from PyQt6) ---
QT6_DLLS = [
    "Qt6Core.dll", "Qt6Gui.dll", "Qt6Widgets.dll",
    "Qt6Network.dll", "Qt6Svg.dll", "Qt6OpenGL.dll",
    "Qt6PrintSupport.dll", "Qt6DBus.dll",
]
for dll_name in QT6_DLLS:
    dll_path = CONDA_BIN / dll_name
    if dll_path.exists():
        binaries.append((str(dll_path), "."))

# --- Qt6 platform plugins (required to create a window) ---
for plugin_dir in ["platforms", "styles"]:
    plugin_path = QT_PLUGINS / plugin_dir
    if plugin_path.exists():
        for dll in plugin_path.glob("*.dll"):
            binaries.append((str(dll), f"PyQt6/Qt6/plugins/{plugin_dir}"))

# --- ICU DLLs (Qt6Core depends on these) ---
for icu_dll in CONDA_BIN.glob("icu*.dll"):
    binaries.append((str(icu_dll), "."))

# Modules never bundled (see the note at `excludes=` below).
a_excludes = ['matplotlib', 'tkinter', 'test', 'unittest',
              'PySide6', 'shiboken6', 'scipy',
              'numba', 'llvmlite', 'sklearn', 'scikit-learn',
              'jedi', 'IPython', 'torch', 'whisper',
              'pyannote', 'neurokit2', 'financetoolkit']

a = Analysis(
    ['launch_scanner.py'],
    pathex=[],
    binaries=binaries,
    datas=[],
    hiddenimports=[
        'yfinance', 'pyautogui', 'pyarrow', 'PyQt6.sip',
        'finance_calendars', 'finance_calendars.finance_calendars',
        # lxml is an *optional* dep of pandas/yfinance — yfinance.earnings_dates
        # imports it lazily, so PyInstaller doesn't auto-detect it. Without
        # this, every targeted earnings fill silently fails with ImportError.
        'lxml', 'lxml.etree', 'lxml.html',
        # keyring + Windows backend so the Finnhub credential prompt persists
        # across launches via Windows Credential Manager.
        'keyring', 'keyring.backends', 'keyring.backends.Windows',
        # openpyxl is the engine pandas uses for the XLSX export from the
        # Excel button. Pulled in lazily by pandas.to_excel, so PyInstaller
        # doesn't auto-detect it without an explicit hidden import.
        'openpyxl', 'openpyxl.workbook', 'openpyxl.styles',
        'trade_scanner_fh', 'trade_scanner_fh.config',
        'trade_scanner_fh.scanner', 'trade_scanner_fh.indicators',
        'trade_scanner_fh.data_engine', 'trade_scanner_fh.ticker_universe',
        'trade_scanner_fh.tradestation',
        'trade_scanner_fh.hotkey',
        'trade_scanner_fh.sector_map', 'trade_scanner_fh.earnings_cache',
        'trade_scanner_fh.finnhub_client',
        # Zacks earnings integration modules (added in this fork)
        'trade_scanner_fh.zacks_scraper', 'trade_scanner_fh.zacks_browser',
        'trade_scanner_fh.earnings_history',
        # v9.0.0: earnings_history is a package (one module per concern) and
        # the filter families are declared in the `filters` package. Both are
        # imported statically today; listed so a later lazy import can't
        # silently drop one from the frozen build.
        'trade_scanner_fh.earnings_history.schema',
        'trade_scanner_fh.earnings_history.eps_flags',
        'trade_scanner_fh.earnings_history.merge',
        'trade_scanner_fh.earnings_history.disagreements',
        'trade_scanner_fh.earnings_history.store',
        'trade_scanner_fh.earnings_history.analytics',
        'trade_scanner_fh.earnings_history.integrity',
        'trade_scanner_fh.earnings_history.fills',
        'trade_scanner_fh.earnings_history.migrations',
        'trade_scanner_fh.earnings_sources',
        'trade_scanner_fh.filters', 'trade_scanner_fh.filters.spec',
        'trade_scanner_fh.filters.registry', 'trade_scanner_fh.filters.formatting',
        'trade_scanner_fh.filters.trend', 'trade_scanner_fh.filters.gaps',
        'trade_scanner_fh.filters.volatility', 'trade_scanner_fh.filters.volume',
        'trade_scanner_fh.filters.relative_strength',
        'trade_scanner_fh.filters.earnings_dates',
        'trade_scanner_fh.filters.earnings_current',
        'trade_scanner_fh.filters.quarter_series',
        'trade_scanner_fh.filters.finviz', 'trade_scanner_fh.filters.earnings_block',
        'trade_scanner_fh.filters.earnings_reaction',
        'trade_scanner_fh.filters.earnings_metrics',
        # v9.0.0 Phase 5: estimate revisions (the store is imported lazily
        # by finviz_fill and the sweep, so it is named too).
        'trade_scanner_fh.filters.revisions',
        'trade_scanner_fh.revisions_metrics',
        'trade_scanner_fh.revisions_store',
        'trade_scanner_fh.revisions_sweep',
        'trade_scanner_fh.gui.revisions_refresh',
        # v9.0.0 Phase 6: the FCF/NI proxy.
        'trade_scanner_fh.filters.quality',
        # v9.0.0 Phase 11: sector / industry (the store, the families, the
        # panel's multi-select and the overrides dialogs, imported lazily).
        'trade_scanner_fh.filters.sector', 'trade_scanner_fh.sector_industry',
        'trade_scanner_fh.gui.multi_pick', 'trade_scanner_fh.gui.sector_overrides',
        # v9.0.0 Phase 7: the composite score (the dialog is imported lazily).
        'trade_scanner_fh.scoring', 'trade_scanner_fh.gui.score_dialog',
        # v9.0.0 Phase 8: run specs. The Qt-free scan path (shared with the
        # CLI below) and the Scans-menu actions (imported lazily).
        'trade_scanner_fh.runspec', 'trade_scanner_fh.periods',
        'trade_scanner_fh.panel_state', 'trade_scanner_fh.tickers',
        'trade_scanner_fh.lookup_core', 'trade_scanner_fh.skiplists',
        'trade_scanner_fh.export_safety', 'trade_scanner_fh.cli',
        'trade_scanner_fh.gui.run_spec_actions',
        # 9.1.0: scheduled jobs. A Task Scheduler task starts THIS exe with
        # --run-job (launch_scanner.py branches before Qt), so the runner,
        # the CLI it calls and the Qt-free toast are bundled here too.
        'trade_scanner_fh.jobs', 'trade_scanner_fh.notify',
        'trade_scanner_fh.single_instance', 'trade_scanner_fh.gui.jobs_tab',
        # 9.2.0: saved run files, the Runs tab, the Command tab, the saved-run
        # view and the background-job watcher (the gui ones load lazily).
        'trade_scanner_fh.runfile', 'trade_scanner_fh.runs_index',
        'trade_scanner_fh.gui.app_runs', 'trade_scanner_fh.gui.command_panel',
        'trade_scanner_fh.gui.runs_tab', 'trade_scanner_fh.gui.run_view',
        'trade_scanner_fh.gui.job_watch',
        # v9.0.0 Phase 9: the backtest harness (CLI `backtest`, Python API).
        'trade_scanner_fh.backtest',
        # v9.0.0 Phase 11: its statistics (Scorecard, ledger, extras).
        'trade_scanner_fh.backtest_stats',
        'trade_scanner_fh.earnings_reconcile',
        # (EDGAR earnings modules removed 2026-05-31.)
        # Finviz earnings source (top-priority adjusted) — scraped via
        # curl_cffi; imported lazily from the GUI menu handlers +
        # FinvizFillWorker, so name them explicitly.
        'trade_scanner_fh.finviz_client',
        'trade_scanner_fh.finviz_fill',
        # Other lazily-imported fill modules. PyInstaller's static
        # analysis CURRENTLY catches these via the main_window menu
        # handlers, but if a future refactor moves the import into a
        # more dynamic site they'd silently disappear from the frozen
        # build — listing them explicitly is pure defensive bundling.
        'trade_scanner_fh.earnings_raw',
        'trade_scanner_fh.finnhub_fill',
        'trade_scanner_fh.yahoo_fill',
        'trade_scanner_fh.nasdaq_fill',
        # curl_cffi is the libcurl-backed `requests` drop-in the Zacks
        # scraper uses for Chrome 131 TLS impersonation. It loads its
        # native lib lazily — PyInstaller's auto-discovery misses the
        # submodule chain without an explicit hint.
        'curl_cffi', 'curl_cffi.requests',
        # Cookie-refresh dependencies (May 2026 rewrite):
        # - psutil: find the firefox.exe started on the Zacks profile by
        #   its command line (zacks_browser watches and closes it).
        # - sqlite3: stdlib, auto-included. Reads cookies.sqlite from
        #   the persistent profile directly (Firefox does not encrypt
        #   cookies on disk; no Cryptodome / browser_cookie3 needed).
        # - win32gui/win32process: window placement on the user's
        #   chosen cookie-browser monitor.
        'psutil',
        'win32api', 'win32con', 'win32gui', 'win32process',
        # win32crypt (pywin32 DPAPI) — used lazily by zacks_scraper to
        # encrypt the cookie file at rest (CryptProtectData). Listed
        # explicitly so the frozen build bundles it and the encryption is
        # actually active (it degrades to plaintext if the import is missing).
        'win32crypt',
        # gui is a subpackage — list each module explicitly
        'trade_scanner_fh.gui', 'trade_scanner_fh.gui.main_window',
        'trade_scanner_fh.gui.workers', 'trade_scanner_fh.gui.widgets',
        'trade_scanner_fh.gui.dialogs', 'trade_scanner_fh.gui.theme',
        'trade_scanner_fh.gui.hotkey_dialog',
        # v8.0.0. `coloring` and `color_rules_dialog` are imported only
        # inside functions (populate, the export colouring, the Color
        # Rules button), so name them like the other lazy imports above.
        'trade_scanner_fh.gui.coloring',
        # 9.3.0: the engine itself moved to the top level (the CLI uses it);
        # gui.coloring is an alias of it.
        'trade_scanner_fh.coloring',
        'trade_scanner_fh.gui.color_rules_dialog',
        'trade_scanner_fh.gui.hiding',
        # v8.0.1. Reached only through the lazily imported Color Rules
        # dialog, so listed with it rather than left to the import graph.
        'trade_scanner_fh.gui.color_favorites',
        # v9.0.0 helpers moved out of MainWindow.
        'trade_scanner_fh.gui.source_fills',
        'trade_scanner_fh.gui.earnings_diagnostics',
        # v9.0.0 Phase 10: the filter pane, and the favorites file the
        # panel reads inside its constructor (a lazy import).
        'trade_scanner_fh.gui.filter_pane',
        # 9.4.0: data refreshes without the window / handed to the app.
        'trade_scanner_fh.refresh', 'trade_scanner_fh.refresh_state',
        'trade_scanner_fh.app_prefs', 'trade_scanner_fh.ohlcv_update',
        'trade_scanner_fh.startup_passes', 'trade_scanner_fh.gui.app_refresh',
        # 9.4.1: the start-time choice of a scheduled refresh (lazy import).
        'trade_scanner_fh.gui.start_prompt',
        # 9.5.0: background jobs' progress, and the window that shows it.
        'trade_scanner_fh.job_progress', 'trade_scanner_fh.gui.progress_window',
        'trade_scanner_fh.gui.filter_favorites',
        # 9.6.0: the finished-jobs window and what it reads.
        'trade_scanner_fh.job_report', 'trade_scanner_fh.gui.report_window',
        # NOTE: Playwright was originally planned per TINYEARNINGS_FORK.md
        # §2 but live testing showed Zacks's Imperva front blocks every
        # browser fingerprint (headless and headful Chromium / Firefox /
        # patchright) while plain `requests` works. zacks_scraper.py is
        # HTTP-only — no Playwright, no Chromium binary to bundle. The
        # §12-first-bullet PyInstaller-Chromium concern is moot.
    ],
    hookspath=[],
    hooksconfig={},
    runtime_hooks=[],
    # PySide6 / shiboken6 live in the shared build env (sibling projects
    # use them) but this app is PyQt6-only. PyInstaller aborts the build
    # if it sees two Qt bindings packages, so exclude PySide6 explicitly.
    # scipy is safe to exclude: the app has zero scipy imports, and
    # pandas/yfinance only lazy-import it on paths never hit here
    # (yfinance repair=True is never passed).
    #
    # 2026-08-13: the build env is SHARED with unrelated projects, and their
    # dependency closures were being swept into this app. Measured on the
    # extracted payload: llvmlite.dll alone was 101.7 MB — 26% of 393 MB —
    # pulled in by numba, which is required by openai-whisper. sklearn (18 MB)
    # arrives via pyannote / pytorch-metric-learning / neurokit2, and jedi
    # (3.3 MB) via ipython. None of it is reachable from this app.
    #
    # Verified before excluding, not assumed: with all of these blocked at
    # import time, all 21 runtime modules imported, every third-party dep
    # (pandas / numpy / pyarrow / yfinance / lxml / curl_cffi / keyring /
    # openpyxl) imported, a pyarrow parquet round-trip succeeded, and 22 of 23
    # indicator functions executed against real OHLCV — with ZERO blocked
    # imports intercepted. `engine="numba"` appears nowhere in the source, so
    # pandas' optional numba path is never taken.
    excludes=a_excludes,
    noarchive=False,
    optimize=0,
)

pyz = PYZ(a.pure)

# --- v9.0.0 (Phase 8): Trade_Scanner_CLI.exe -------------------------------
# The headless command line (trade_scanner_fh/cli.py): a CONSOLE exe in the
# same --onedir folder, sharing _internal/ with the GUI exe and reading the
# same scanner_data/ beside it. Its own Analysis so it carries only what it
# imports — and Qt and the gui package are EXCLUDED, which turns "the CLI
# needs no QApplication" into a build-time fact: an import of either would
# fail the frozen CLI's smoke test rather than quietly load Qt.
CLI_DLLS = [b for b in binaries
            if not b[0].lower().endswith(tuple(n.lower() for n in QT6_DLLS))
            and "qt6" not in b[1].lower() and "icu" not in Path(b[0]).name.lower()]
b = Analysis(
    ['launch_cli.py'],
    pathex=[],
    binaries=CLI_DLLS,
    datas=[],
    hiddenimports=[
        'pyarrow', 'openpyxl', 'openpyxl.workbook', 'openpyxl.styles',
        'lxml', 'lxml.etree', 'lxml.html', 'curl_cffi', 'curl_cffi.requests',
        'trade_scanner_fh', 'trade_scanner_fh.cli', 'trade_scanner_fh.runspec',
        'trade_scanner_fh.backtest', 'trade_scanner_fh.backtest_stats',
        'trade_scanner_fh.periods', 'trade_scanner_fh.panel_state',
        'trade_scanner_fh.tickers', 'trade_scanner_fh.lookup_core',
        'trade_scanner_fh.skiplists', 'trade_scanner_fh.export_safety',
        'trade_scanner_fh.scanner', 'trade_scanner_fh.scoring',
        'trade_scanner_fh.data_engine', 'trade_scanner_fh.ticker_universe',
        'trade_scanner_fh.revisions_sweep', 'trade_scanner_fh.revisions_store',
        'trade_scanner_fh.revisions_metrics', 'trade_scanner_fh.finviz_fill',
        'trade_scanner_fh.finviz_client', 'trade_scanner_fh.earnings_sources',
        'trade_scanner_fh.filters', 'trade_scanner_fh.filters.registry',
        # 9.1.0: `schedule` + `--toast` (Qt-free) and the writes guard.
        'trade_scanner_fh.jobs', 'trade_scanner_fh.notify',
        'trade_scanner_fh.single_instance',
        # 9.2.0: scan --styled writes the in-app run file.
        'trade_scanner_fh.runfile',
        # 9.3.0: colour rules in run specs (XLSX colours, --styled files).
        'trade_scanner_fh.coloring',
        # 9.4.0: `refresh` - the app's data refreshes. The fill modules are
        # imported by name (importlib) and the sources' libraries lazily, so
        # every one is named. win32crypt: the Zacks cookies' DPAPI.
        'trade_scanner_fh.refresh', 'trade_scanner_fh.refresh_state',
        'trade_scanner_fh.app_prefs', 'trade_scanner_fh.ohlcv_update',
        'trade_scanner_fh.startup_passes', 'trade_scanner_fh.config',
        'trade_scanner_fh.indicators', 'trade_scanner_fh.nasdaq_fill',
        'trade_scanner_fh.yahoo_fill', 'trade_scanner_fh.finnhub_fill',
        'trade_scanner_fh.finnhub_client', 'trade_scanner_fh.zacks_scraper',
        'trade_scanner_fh.earnings_cache', 'trade_scanner_fh.earnings_raw',
        'trade_scanner_fh.earnings_reconcile', 'trade_scanner_fh.earnings_history',
        'trade_scanner_fh.earnings_history.fills', 'trade_scanner_fh.earnings_history.store',
        'trade_scanner_fh.earnings_history.migrations',
        'trade_scanner_fh.earnings_history.eps_flags', 'trade_scanner_fh.sector_map',
        'trade_scanner_fh.finviz_snapshot', 'trade_scanner_fh.finviz_snapshot_fill',
        'trade_scanner_fh.sector_industry',
        'yfinance', 'finance_calendars', 'finance_calendars.finance_calendars',
        'keyring', 'keyring.backends', 'keyring.backends.Windows',
        'win32api', 'win32con', 'win32crypt', 'psutil',
        # 9.5.0: new Zacks cookies from Firefox.
        'trade_scanner_fh.zacks_browser', 'win32gui', 'win32process',
        # 9.6.0: what the finished-jobs window reads (Qt-free).
        'trade_scanner_fh.job_report', 'trade_scanner_fh.job_progress',
    ],
    hookspath=[],
    hooksconfig={},
    runtime_hooks=[],
    excludes=a_excludes + ['PyQt6', 'PyQt6.sip', 'trade_scanner_fh.gui',
                           'pyautogui', 'win32gui', 'win32process'],
    noarchive=False,
    optimize=0,
)
pyz_cli = PYZ(b.pure)


# --onedir (2026-08-13). The build was --onefile, which meant the bootloader
# unpacked the WHOLE payload to %TEMP%\_MEIxxxxxx on every single launch before
# one line of app code ran. Measured on the shipped exe: 393 MB across 4,429
# files, 8.4 s of pure extraction on a warm run — against 0.108 s of actual
# app-side startup work. Windows Defender real-time protection then scans all
# 4,429 freshly written files, and 21 abandoned _MEI directories totalling
# 5.2 GB had accumulated in TEMP from launches that did not exit cleanly (the
# bootloader only removes its directory on a clean shutdown), on a volume with
# 23 GB free. That is the whole "slow to launch and often hangs" story.
#
# onedir has NO extraction step: the exe loads its dependencies from the
# _internal/ folder beside it, so launch cost drops to process start + imports.
# The trade-off, and the reason this was deferred at the 2026-08-12 audit, is
# that the release artifact becomes a FOLDER rather than one file — it needs
# zipping for a GitHub release.
#
# NOTE: config.APP_ROOT is `Path(sys.executable).parent` when frozen, so the
# app now looks for scanner_data/ beside dist/Trade_Scanner_FH/Trade_Scanner_FH.exe
# rather than beside dist/Trade_Scanner_FH.exe. The existing data directory has
# to be reachable from the new location or the app starts cold.
exe = EXE(
    pyz,
    a.scripts,
    [],
    exclude_binaries=True,
    name='Trade_Scanner_FH',
    debug=False,
    bootloader_ignore_signals=False,
    strip=False,
    upx=False,
    console=False,
    # Audit 2026-08-12 (SEC-6): with console=False an unhandled exception
    # otherwise raises a traceback DIALOG. Combined with SEC-5's latent
    # token-in-URL leak that is a plausible secret-in-traceback path, and the
    # dialog tells a user nothing actionable anyway — the same traceback is
    # already written to scanner_data/logs/. Signing remains deferred (a
    # certificate is an external dependency).
    disable_windowed_traceback=True,
    argv_emulation=False,
    target_arch=None,
    codesign_identity=None,
    entitlements_file=None,
    icon='barchart_zacks.ico',
    # Windows VERSIONINFO resource — versions mirror
    # trade_scanner_fh.__version__.
    version='version_info.txt',
)

exe_cli = EXE(
    pyz_cli,
    b.scripts,
    [],
    exclude_binaries=True,
    name='Trade_Scanner_CLI',
    debug=False,
    bootloader_ignore_signals=False,
    strip=False,
    upx=False,
    console=True,
    argv_emulation=False,
    target_arch=None,
    codesign_identity=None,
    entitlements_file=None,
    icon='barchart_zacks.ico',
    version='version_info_cli.txt',
)

coll = COLLECT(
    exe,
    exe_cli,
    a.binaries,
    a.datas,
    b.binaries,
    b.datas,
    strip=False,
    upx=False,
    upx_exclude=[],
    name='Trade_Scanner_FH',
)
