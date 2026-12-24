"""
Pytest configuration for trade_scanner_fh tests.

Adds the parent directory (project root) to sys.path so that
`from trade_scanner_fh.X import Y` works when pytest is invoked from
within the trade_scanner_fh/ directory.

Also hosts the fixtures that were duplicated verbatim across many test
modules: `_qapp`, `tmp_parquets`, and `fake_scan_cache`. Test files keep
local fixtures only where they differ meaningfully (e.g. the per-source
`tmp_world` trees that neutralize each client's rate limiter).
"""
from pathlib import Path
import sys

import pytest

_PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
if str(_PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT))


from trade_scanner_fh import config as _config_at_import  # noqa: E402
_REAL_DATA_DIR = _config_at_import.DATA_DIR      # before any test patches it


@pytest.fixture(autouse=True)
def _restore_scanner_logger():
    """`cli.main` points the "scanner" logger at stderr with propagate=False
    (right for a console program). In a test run that state outlived the test
    and blinded `caplog` in every later test that reads scanner log lines - a
    known v9 trap that each such test had to undo by hand. 9.1.0 calls
    `cli.main` from many more tests (schedule, --toast, the job runner), so the
    logger is restored after every test instead."""
    import logging
    lg = logging.getLogger("scanner")
    saved = (list(lg.handlers), lg.propagate, lg.level)
    yield
    lg.handlers[:] = saved[0]
    lg.propagate = saved[1]
    lg.setLevel(saved[2])


@pytest.fixture(autouse=True)
def _isolate_main_window(monkeypatch, tmp_path_factory):
    """Every test: a real `MainWindow()` must not reach the network or the
    user's registry.

    * `MainWindow.__init__` calls `_startup()`, which starts a real
      universe download on a worker thread; its completion chains into
      `_load_universe_and_update` and a full OHLCV refresh from Yahoo into
      the import-time PARQUET_DIR (the package's dev store) — whenever any
      later test happens to process Qt events. Two test files guarded
      against this locally; three v8.0.0 files did not, and on 2026-09-26
      a suite run refreshed ~1,400 dev-store files and drew a Yahoo rate
      limit. Guarded here once, for every file, present and future.
    * `closeEvent` persists window geometry through `_qsettings()`, i.e.
      into HKCU\\Software\\trade_scanner_fh — every closed test window
      overwrote the real app's saved size and position. Settings now go to
      a throwaway INI file (the real QSettings API, so tests that save and
      read back still work). A test that installs its own fake on an
      instance still wins, as instance attributes shadow the class.

    * The post-update path (`_on_update_done`, driven directly by
      test_nasdaq_weekly_auto.py) launches `rebuild_split_artifacts()` on a
      background thread against the import-time split / anomaly paths, i.e.
      the dev store: every suite run rewrote its split_seam_skip.txt,
      split_anchors.parquet and ohlcv_anomalies.csv (found 2026-09-26). The
      split tests call `rebuild_split_artifacts` DIRECTLY with redirected
      paths, so only the background launcher is stubbed.

    Tests that exercise `_startup` itself would opt out by re-patching;
    none do today.

    * v9.0.0: `config.LOG_DIR`, where every MainWindow opens its session
      logs, points at a per-test temp folder.

    * v8.0.1: every OHLCV run's `_finish` reads and writes the flagged-
      session list (`ohlcv_suspect_sessions.json`) and the Color Rules
      dialog reads and writes the favorites file. Both resolve under the
      import-time DATA_DIR, i.e. the dev store, so both are pointed at a
      per-test temp file here. Tests of those files re-patch as needed.
    """
    from trade_scanner_fh import config as _cfg
    from trade_scanner_fh import data_engine as _de
    state_dir = tmp_path_factory.mktemp("v801_state")
    # v9.0.0: a real MainWindow opens four per-session log files
    # (scan / ohlcv / universe / bridge) under config.LOG_DIR. Nothing
    # redirected it here, so every suite run wrote ~24 of them into the
    # package's dev scanner_data/logs/ (found 2026-11-14; 284 that day).
    monkeypatch.setattr(_cfg, "LOG_DIR", state_dir / "logs")
    # v9.0.0 (Phase 5): every `ty=ea` fetch merges the page's revision history
    # into config.ESTIMATE_REVISIONS_DIR. A test that drives the finviz fill
    # or client without a data-dir fixture would otherwise write into the dev
    # store; the data-dir fixtures re-point it under their own tmp_path.
    monkeypatch.setattr(_cfg, "ESTIMATE_REVISIONS_DIR",
                        state_dir / "estimate_revisions")
    monkeypatch.setattr(_de, "_suspect_sessions_path",
                        lambda: state_dir / "ohlcv_suspect_sessions.json")
    # v9.0.0 (Phase 11 follow-up): every finviz page fetch (the earnings fill,
    # the snapshot sweep and now the revisions sweep) buffers the page's
    # sector / industry and flushes it to `sector_industry.store_path()`,
    # which resolves under DATA_DIR at call time. A test that drives one of
    # them without a data-dir fixture would write into the dev store, so the
    # two files go to the per-test folder unless the test has re-pointed
    # DATA_DIR itself. The buffer and the client's last-page categories are
    # module globals: cleared so one test's page can't be harvested by the next.
    from trade_scanner_fh import sector_industry as _si
    from trade_scanner_fh import finviz_client as _fc
    _import_data_dir = _REAL_DATA_DIR

    def _si_path(name):
        base = _cfg.DATA_DIR
        return (state_dir if base == _import_data_dir else base) / name
    monkeypatch.setattr(_si, "store_path", lambda: _si_path(_si.STORE_NAME))
    monkeypatch.setattr(_si, "overrides_path", lambda: _si_path(_si.OVERRIDES_NAME))
    monkeypatch.setattr(_si, "_pending", [])
    monkeypatch.setattr(_fc, "_last_categories", None)
    try:
        from trade_scanner_fh.gui import color_favorites as _cf
        monkeypatch.setattr(_cf, "_favorites_path",
                            lambda: state_dir / "color_rule_favorites.json")
    except ImportError:
        pass
    # v9.0.0 (Phase 10): every panel reads the starred rows and a star click
    # writes them — into the dev store unless pointed at a per-test file.
    try:
        from trade_scanner_fh.gui import filter_favorites as _ff
        monkeypatch.setattr(_ff, "_favorites_path",
                            lambda: state_dir / "filter_favorites.json")
    except ImportError:
        pass
    # 9.1.0: no test may show a real Windows notification or touch the real
    # Task Scheduler. Tests of either stand in their own fake.
    from trade_scanner_fh import jobs as _jobs
    from trade_scanner_fh import notify as _notify

    class _NoWin32:
        def __init__(self):
            raise RuntimeError("tests never show a real toast")

    class _NoTaskScheduler:
        def __getattr__(self, name):
            raise AssertionError(
                f"a test reached the real Task Scheduler ({name}); "
                f"install a fake backend with monkeypatch")
    monkeypatch.setattr(_notify, "_Win32", _NoWin32)
    monkeypatch.setattr(_jobs, "_BACKEND", _NoTaskScheduler())
    # 9.4.0: the refresh stamps / status / stop / hand-off files resolve under
    # DATA_DIR at call time — into the dev store unless a test re-pointed
    # DATA_DIR. And the app's registry preferences are never read for real:
    # an empty dict = every preference at its default.
    from trade_scanner_fh import app_prefs as _prefs
    from trade_scanner_fh import refresh_state as _rstate
    monkeypatch.setattr(_rstate, "data_dir",
                        lambda: (state_dir if _cfg.DATA_DIR == _import_data_dir
                                 else Path(_cfg.DATA_DIR)))
    monkeypatch.setattr(_prefs, "_BACKEND", {})
    # 9.4.1: a scheduled refresh's start-time window never shows in a test, and
    # "Open the app" never starts the real app.
    monkeypatch.setattr(_jobs, "_ASK", lambda job, seconds: "background")

    def _no_launch(show=False):
        raise AssertionError("a test reached the real app launch; install a fake _LAUNCH")
    monkeypatch.setattr(_jobs, "_LAUNCH", _no_launch)
    # 10.0.0: a scheduled refresh runs in the app. The tests of the jobs' own
    # process keep it there; test_v100_scheduled_app.py covers the hand-over.
    monkeypatch.setattr(_jobs, "runs_in_app", lambda job: False)
    # 9.5.0: a job that lasts brings up the progress window (its own process):
    # never for real in a test. And the jobs' progress files follow a test's
    # DATA_DIR, or its own folder when it re-pointed none.
    monkeypatch.setattr(_jobs, "_LAUNCH_VIEW", lambda show: "sealed")
    from trade_scanner_fh import job_progress as _jp
    monkeypatch.setattr(_jp, "progress_dir",
                        lambda: (state_dir if _cfg.DATA_DIR == _import_data_dir
                                 else Path(_cfg.DATA_DIR)) / _jp.PROGRESS_DIR)
    # 9.6.0: the last job brings up the finished-jobs window (its own process):
    # never for real in a test; its "read" marker follows the test's DATA_DIR.
    monkeypatch.setattr(_jobs, "_LAUNCH_REPORT", lambda show: "sealed")
    from trade_scanner_fh import job_report as _jr
    monkeypatch.setattr(_jr, "report_dir",
                        lambda: (state_dir if _cfg.DATA_DIR == _import_data_dir
                                 else Path(_cfg.DATA_DIR)) / _jr.REPORT_DIR)
    # 9.5.0: no test starts a browser or tries cookies on zacks.com.
    from trade_scanner_fh import zacks_browser as _zb
    from trade_scanner_fh import zacks_scraper as _zs

    def _no_trial(cookies):
        raise AssertionError("a test reached zacks.com; install a fake try_cookies")
    monkeypatch.setattr(_zs, "_firefox_executable", lambda: None)
    monkeypatch.setattr(_zb, "try_cookies", _no_trial)
    monkeypatch.setattr(_zb, "_profile_processes", lambda profile: [])
    # 9.7.2: every OHLCV run's `_finish` would ask Yahoo about the days before
    # a late-starting file. Off in tests; its own tests turn it on with a fake.
    monkeypatch.setattr(_cfg, "OHLCV_HEAD_CHECK_ENABLED", False)
    # 10.0.0: the connection test, Yahoo's quote service and its hourly bars are
    # never asked; the filled-days ledger follows the test's DATA_DIR; and the
    # second try at unanswered tickers doesn't wait.
    from trade_scanner_fh import net as _net
    from trade_scanner_fh import price_fill as _pf
    import pandas as _pd
    monkeypatch.setattr(_net, "online", lambda timeout=None: True)
    monkeypatch.setattr(_pf, "_quote_page", lambda symbols: [])
    monkeypatch.setattr(_pf, "_hourly", lambda symbol, start, end: _pd.DataFrame())
    monkeypatch.setattr(_pf, "ledger_path",
                        lambda: (state_dir if _cfg.DATA_DIR == _import_data_dir
                                 else Path(_cfg.DATA_DIR)) / _cfg.PRICE_FILLS_FILE)
    monkeypatch.setattr(_cfg, "OHLCV_SECOND_TRY_PAUSE_SEC", 0)
    monkeypatch.setattr(_cfg, "FILL_SECOND_TRY_PAUSE_SEC", 0)
    from trade_scanner_fh import safe_store as _ss
    monkeypatch.setattr(_ss, "BACKOFF_SEC", 0.0)
    _ss.forget()
    from trade_scanner_fh import skiplists as _sl
    monkeypatch.setattr(_sl, "READ_BACKOFF_SEC", 0.0)
    _sl._unread.clear()
    from trade_scanner_fh import asks as _asks
    monkeypatch.setattr(_asks, "path",
                        lambda: (state_dir if _cfg.DATA_DIR == _import_data_dir
                                 else Path(_cfg.DATA_DIR)) / _cfg.SOURCE_ASKS_FILE)
    # 9.2.0: every finished window scan saves an in-app run file beside
    # DATA_DIR (gui/app_runs.py) - for a test that would be the package
    # folder or the shared pytest base folder. Each test gets its own.
    try:
        from trade_scanner_fh.gui import app_runs as _app_runs
        _runs_dir = state_dir / "app_runs"
        monkeypatch.setattr(_app_runs, "app_runs_dir", lambda: _runs_dir)
    except ImportError:
        pass
    try:
        from trade_scanner_fh.gui import main_window as _mw
        from trade_scanner_fh.gui import earnings_coordinator as _ec
        from PyQt6.QtCore import QSettings
    except Exception:
        return
    ini = tmp_path_factory.mktemp("qsettings") / "settings.ini"
    monkeypatch.setattr(_mw.MainWindow, "_startup", lambda self: None)
    monkeypatch.setattr(_mw.MainWindow, "_load_universe_and_update",
                        lambda self, force=False: None)
    monkeypatch.setattr(_ec.EarningsRefreshCoordinator,
                        "_kick_off_split_artifacts_rebuild",
                        lambda self: None)
    monkeypatch.setattr(
        _mw.MainWindow, "_qsettings",
        lambda self: QSettings(str(ini), QSettings.Format.IniFormat),
    )


@pytest.fixture(scope="module")
def _qapp():
    """Module-level QApplication so widget tests can instantiate without
    pytest-qt. The codebase doesn't depend on pytest-qt so we keep tests
    self-contained."""
    from PyQt6.QtWidgets import QApplication
    app = QApplication.instance() or QApplication(sys.argv[:1])
    yield app
    # No teardown — let the process exit normally; QApplication.quit()
    # mid-suite makes subsequent fixture instantiations flaky.


def _redirect_data_dir_derived_paths(config, tmp_path, monkeypatch) -> None:
    """Redirect the config paths computed from DATA_DIR at import time.

    Monkeypatching config.DATA_DIR alone is a trap: these module-level
    Path constants were already baked from the REAL scanner_data/ when
    config was imported, so any fixture that swaps DATA_DIR must swap
    them too or a fill/raw-layer code path under test silently writes
    into the user's real tree.

    Audit 2026-08-16: this list was covering 6 of the 13 DATA_DIR-derived
    constants. `check_schema_version()` in a Pass 2 test wrote a real
    `_schema_version.txt` into the source tree's scanner_data/ohlcv/ —
    exactly the leak the paragraph above warns about. Every remaining
    constant is now redirected, so the trap is closed rather than
    re-documented."""
    # v9.0.0: driven by `config.DATA_DIR_PATHS`, the registry of every such
    # constant, instead of a hand-kept list — the list drifted twice (6 of
    # 13 here at the 2026-08-16 audit; PARQUET_DIR, SECTOR_MAP_PARQUET and the
    # two split artifacts were still missing at v8.2.0). A drift guard keeps
    # the registry complete (tests/test_data_dir_paths.py).
    for name, rel in config.DATA_DIR_PATHS.items():
        monkeypatch.setattr(config, name, tmp_path / rel)
    raw_root = config.RAW_EARNINGS_DIR
    # Pre-create the per-source folders (mirrors config.ensure_dirs and
    # the per-module tmp_raw fixtures) so raw-layer read paths don't
    # trip over a missing directory.
    for src in config.RAW_SOURCES:
        (raw_root / src).mkdir(parents=True, exist_ok=True)


@pytest.fixture
def tmp_parquets(tmp_path, monkeypatch):
    """Redirect both earnings parquet paths (and DATA_DIR, plus every
    other import-time DATA_DIR-derived path: the finviz/finnhub bulk
    checkpoints and the raw earnings layer) to a tmp directory so tests
    never touch the user's real cache."""
    from trade_scanner_fh import config
    monkeypatch.setattr(config, "DATA_DIR", tmp_path)
    _redirect_data_dir_derived_paths(config, tmp_path, monkeypatch)
    return tmp_path


@pytest.fixture
def fake_scan_cache(tmp_path, monkeypatch):
    """Wire every cache directory + parquet path into tmp_path."""
    from trade_scanner_fh import config
    monkeypatch.setattr(config, "DATA_DIR", tmp_path)
    monkeypatch.setattr(config, "PARQUET_DIR", tmp_path / "ohlcv")
    _redirect_data_dir_derived_paths(config, tmp_path, monkeypatch)
    monkeypatch.setattr(config, "SECTOR_MAP_PARQUET",
                        tmp_path / "sector_map.parquet")
    (tmp_path / "ohlcv").mkdir(parents=True, exist_ok=True)
    return tmp_path
