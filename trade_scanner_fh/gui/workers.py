"""QThread workers for background tasks: scan, universe refresh, OHLCV
update, sector/earnings fill, and TradeStation watchlist bridge."""
from __future__ import annotations

import logging
import threading
import time
from typing import Optional, Union

import pandas as pd
from PyQt6.QtCore import QThread, pyqtSignal

from .. import config, scoring
from ..data_engine import prefetch_ohlcv
from ..periods import PeriodsResult, run_periods
from ..scanner import ScanParams
from ..ticker_universe import refresh_universe
from ..tradestation import BridgeConfig, TradeStationBridge

log = logging.getLogger("scanner.gui")


# The result a scan emits. v9.0.0 (Phase 8): the dataclass moved to the
# Qt-free `periods` module with the run loop; the GUI keeps its old name.
WorkerScanResult = PeriodsResult


# ============================================================================
# Background scan worker
# ============================================================================

class ScanWorker(QThread):
    """Runs run_scan() on a background thread.
    Accepts a single ScanParams or a list for multi-timeframe scanning."""

    progress = pyqtSignal(int, int, str)   # done, total, symbol
    finished = pyqtSignal(object)          # ScanResult
    log_msg = pyqtSignal(str)              # for log panel

    def __init__(
        self,
        symbols: list[str],
        params: Union[ScanParams, list[ScanParams], list[tuple[str, ScanParams]]],
        sequenced: bool = False,
        omit_intra_run: bool = False,
        lookup: bool = False,
    ):
        super().__init__()
        self.symbols = symbols
        # v8.0.1 Lookup mode: `symbols` is the user's typed list; run_scan
        # records an outcome per ticker (see scanner.run_scan `lookup`).
        self.lookup = lookup
        # Normalize params to list[(label, ScanParams)]. Bare ScanParams or
        # list[ScanParams] are wrapped with a default label derived from the
        # date range — keeps backward compat with any external callers and
        # tests that pass naked params.
        self.params_list: list[tuple[str, ScanParams]] = self._normalize(params)
        self.sequenced = sequenced
        # When True, tickers that pass an earlier period are stripped
        # from the symbol list before any later period scans. Caller
        # is responsible for ordering params_list so the "first claim"
        # period appears first (smallest timeframe / most proximal
        # chunk). Off by default — full universe scanned for every
        # period, matching legacy behavior.
        self.omit_intra_run = omit_intra_run
        # Phase 4 R16: Event instead of bool for cross-thread stop signaling
        self._stop = threading.Event()

    @staticmethod
    def _normalize(params) -> list[tuple[str, ScanParams]]:
        if isinstance(params, ScanParams):
            return [(f"{params.start_date} → {params.end_date}", params)]
        out: list[tuple[str, ScanParams]] = []
        for entry in params:
            if isinstance(entry, ScanParams):
                out.append((f"{entry.start_date} → {entry.end_date}", entry))
            else:
                # already (label, ScanParams)
                out.append(entry)
        return out

    def run(self):
        # The loop itself is `periods.run_periods` (v9.0.0, Phase 8), shared
        # with the headless run spec / CLI so both run the same code. It
        # catches a crash inside the loop and returns the periods finished
        # so far. The outer guard stays: under PyInstaller windowed mode an
        # exception escaping QThread.run() can abort the whole process, and
        # the GUI must always receive `finished` to re-enable Scan.
        try:
            final = run_periods(
                self.symbols, self.params_list,
                sequenced=self.sequenced,
                omit_intra_run=self.omit_intra_run,
                lookup=self.lookup,
                progress=self.progress.emit,
                say=self.log_msg.emit,
                should_stop=self._stop.is_set,
            )
        except Exception as exc:
            log.error("ScanWorker crashed: %s", exc, exc_info=True)
            final = WorkerScanResult(
                sequenced=self.sequenced, lookup=self.lookup,
                errors=[{"symbol": "<scan>", "error": str(exc),
                         "traceback": __import__("traceback").format_exc()}])
        try:
            self.finished.emit(final)
        except Exception as exc:
            log.error("ScanWorker.finished.emit failed: %s", exc, exc_info=True)

    def request_stop(self):
        self._stop.set()


# ============================================================================
# Universe refresh workers
# ============================================================================

class UniverseWorker(QThread):
    """Downloads the ticker universe CSV in the background."""

    finished = pyqtSignal(object)  # pd.DataFrame or None
    log_msg = pyqtSignal(str)

    def __init__(self):
        super().__init__()
        # Phase 4 R3: expose request_stop so closeEvent doesn't need
        # QThread.terminate(). The underlying refresh_universe call is a
        # blocking FTP/HTTP sequence — the flag is advisory and only takes
        # effect at the next source boundary, but having it means we can
        # wait() gracefully rather than killing the thread.
        self._stop = threading.Event()

    def request_stop(self):
        self._stop.set()

    def run(self):
        try:
            self.log_msg.emit("Downloading ticker universe (first run)...")
            df = refresh_universe(force=True, skip_validation=True)
            self.log_msg.emit(f"Universe downloaded: {len(df)} tickers")
            self.finished.emit(df)
        except Exception as exc:
            self.log_msg.emit(f"Universe download failed: {exc}")
            self.finished.emit(None)


class UniverseRefreshWorker(QThread):
    """Refreshes the universe CSV if stale (>7 days). Fast no-op if fresh."""

    finished = pyqtSignal(object)
    log_msg = pyqtSignal(str)

    def __init__(self):
        super().__init__()
        self._stop = threading.Event()

    def request_stop(self):
        self._stop.set()

    def run(self):
        try:
            df = refresh_universe(force=False, skip_validation=True)
            self.log_msg.emit(f"Universe: {len(df)} tickers")
            self.finished.emit(df)
        except Exception as exc:
            self.log_msg.emit(f"Universe refresh failed: {exc}")
            self.finished.emit(None)


# ============================================================================
# OHLCV update worker (incremental daily refresh)
# ============================================================================

# 9.4.0: the update body moved to the Qt-free `ohlcv_update` (the command
# line's `refresh` runs it too). The worker turns its hooks into signals.
from ..ohlcv_update import OhlcvUpdater, format_session_check  # noqa: E402,F401


class UpdateWorker(QThread, OhlcvUpdater):
    """Incrementally updates OHLCV parquet files in the background."""

    progress = pyqtSignal(int, int)     # done, total
    finished = pyqtSignal(int, int)     # updated, errors
    error_tickers = pyqtSignal(list)    # list of tickers that failed
    log_msg = pyqtSignal(str)

    def __init__(self, symbols: list[str], **kwargs):
        super().__init__()
        self._setup_update(symbols, **kwargs)

    def _emit_progress(self, done: int, total: int) -> None:
        self.progress.emit(done, total)

    def _emit_log(self, msg: str) -> None:
        self.log_msg.emit(msg)

    def _emit_error_tickers(self, tickers: list) -> None:
        self.error_tickers.emit(tickers)

    def _emit_finished(self, updated: int, errors: int) -> None:
        self.finished.emit(updated, errors)

    def run(self):
        self._run_update()


class PrefetchWorker(QThread):
    """Launch-time OHLCV cache prefetch (F5) — warms the load_ohlcv LRU
    across the universe when the user opted in via Settings → Advanced…
    (config.PREFETCH_OHLCV_AT_LAUNCH).

    Pure cache warmer: no network, no writes — it just reads each
    symbol's parquet once so the first scan isn't dominated by cold
    reads. request_stop() aborts promptly: data_engine.prefetch_ohlcv
    checks the event between pool submissions and again at the start of
    each per-symbol load."""

    finished = pyqtSignal(int, int)  # warmed, total
    log_msg = pyqtSignal(str)

    def __init__(self, symbols: list[str]):
        super().__init__()
        self.symbols = list(symbols)
        self._stop = threading.Event()

    def request_stop(self):
        self._stop.set()

    def run(self):
        total = len(self.symbols)
        warmed = 0
        try:
            warmed = prefetch_ohlcv(self.symbols, stop_flag=self._stop)
        except Exception as exc:
            # A failed warmer must never look like an app problem —
            # log and fall through to the finished signal.
            log.error("PrefetchWorker crashed: %s", exc, exc_info=True)
            self.log_msg.emit(f"OHLCV prefetch error: {exc}")
        if self._stop.is_set():
            self.log_msg.emit(
                f"OHLCV prefetch stopped ({warmed}/{total} warmed)."
            )
        else:
            self.log_msg.emit(
                f"OHLCV prefetch complete: {warmed}/{total} tickers warmed."
            )
        self.finished.emit(warmed, total)


# ============================================================================
# Sector / Earnings fill workers
# ============================================================================

class SectorFillWorker(QThread):
    """Background worker for sector map fill operations."""

    progress = pyqtSignal(int, int)
    finished = pyqtSignal(int, int)  # filled, errors
    log_msg = pyqtSignal(str)

    def __init__(self, symbols: list[str], blacklist: set[str], mode: str = "bulk"):
        super().__init__()
        self.symbols = symbols
        self.blacklist = blacklist
        self.mode = mode
        # Retained as [bool] because bulk_fill_sectors / targeted_fill_sectors
        # accept `stop_flag: list[bool]` — changing that signature would ripple
        # into sector_map.py and is out of scope for this phase.
        self._stop = [False]

    def request_stop(self):
        self._stop[0] = True

    def run(self):
        from ..sector_map import bulk_fill_sectors, targeted_fill_sectors, load_sector_map
        try:
            if self.mode == "bulk":
                self.log_msg.emit("Starting bulk sector fill (FinanceDatabase)...")
                filled, errors = bulk_fill_sectors(
                    self.symbols, self.blacklist,
                    progress_cb=lambda d, t: self.progress.emit(d, t),
                    stop_flag=self._stop,
                )
                if filled == 0 and errors == 0:
                    self.log_msg.emit(
                        "WARNING: Sector fill returned no data. "
                        "Is 'financedatabase' installed? "
                        "Run: pip install financedatabase"
                    )
            else:
                # Find gaps
                existing = load_sector_map()
                mapped = set(existing["ticker"]) if existing is not None else set()
                gaps = [s for s in self.symbols if s not in mapped and s not in self.blacklist]
                # Audit 2026-08-12 (INT-13): also refresh a BOUNDED batch of
                # the oldest rows. Filling only gaps meant a mapped ticker was
                # never revisited, so GICS reclassifications never propagated.
                # Capped per run so the sweep amortises across sessions rather
                # than turning one click into a 15k-ticker yfinance run.
                from ..sector_map import stale_sector_tickers
                in_universe = set(self.symbols) - self.blacklist
                stale = [t for t in stale_sector_tickers(existing)
                         if t in in_universe][:config.SECTOR_STALE_MAX_PER_RUN]
                if stale:
                    self.log_msg.emit(
                        f"Targeted sector fill: refreshing {len(stale)} row(s) "
                        f"older than {config.SECTOR_STALE_DAYS} days"
                    )
                    gaps = gaps + [t for t in stale if t not in set(gaps)]
                self.log_msg.emit(f"Targeted sector fill: {len(gaps)} gaps to process")
                filled, errors = targeted_fill_sectors(
                    gaps, self.blacklist,
                    progress_cb=lambda d, t: self.progress.emit(d, t),
                    stop_flag=self._stop,
                )
            self.log_msg.emit(f"Sector fill done: {filled} filled, {errors} errors/no-data")
            self.finished.emit(filled, errors)
        except Exception as exc:
            self.log_msg.emit(f"Sector fill error: {exc}")
            self.finished.emit(0, 0)


class EarningsFillWorker(QThread):
    """Background worker for earnings date fill operations."""

    progress = pyqtSignal(int, int)
    finished = pyqtSignal(int, int)  # filled, errors
    log_msg = pyqtSignal(str)
    # v9.0.0: emitted just BEFORE `finished` (same thread, so a queued slot
    # sees it first): {"mode", "filled", "errors", "total", "crashed"}.
    # `total` is how many units the fill attempted (calendar days for the
    # Nasdaq sweep), from its last progress report. `finished` alone can't
    # tell a failed sweep from an empty one — a crash emits (0, 0) — so the
    # daily Nasdaq stamp decides on this (README open issue 1).
    outcome = pyqtSignal(dict)

    def __init__(self, symbols: list[str], blacklist: set[str], mode: str = "bulk"):
        super().__init__()
        self.symbols = symbols
        self.blacklist = blacklist
        self.mode = mode
        self._stop = [False]
        self._total = 0

    def _on_progress(self, done: int, total: int) -> None:
        self._total = int(total)
        self.progress.emit(done, total)

    def request_stop(self):
        self._stop[0] = True

    def run(self):
        # Phase 3: bulk uses nasdaq_fill (was earnings_cache.bulk_fill_earnings)
        # and targeted uses yahoo_fill (was earnings_cache.targeted_fill_earnings
        # which chained Finnhub→yfinance; the Finnhub branch has been removed
        # — Finnhub now has its own dedicated worker / fill module).
        from ..earnings_cache import load_earnings_cache
        from ..nasdaq_fill import bulk_fill_nasdaq
        from ..yahoo_fill import targeted_fill_yahoo
        try:
            if self.mode == "bulk":
                self.log_msg.emit(
                    "Starting bulk earnings fill (Nasdaq calendar, ±90 days)..."
                )
                filled, errors = bulk_fill_nasdaq(
                    self.symbols, self.blacklist,
                    progress_cb=self._on_progress,
                    stop_flag=self._stop,
                )
            elif self.mode == "yahoo_refresh":
                # v9.0.0: refresh EXACTLY these tickers (the chained daily
                # Yahoo slice) — unlike "targeted", which picks its own gaps.
                self.log_msg.emit(
                    f"Yahoo dates refresh: {len(self.symbols)} ticker(s)"
                )
                filled, errors = targeted_fill_yahoo(
                    self.symbols, self.blacklist,
                    progress_cb=self._on_progress,
                    stop_flag=self._stop,
                )
            else:
                # Find gaps (no entry or stale > 30 days)
                existing = load_earnings_cache()
                mapped = set(existing["ticker"]) if existing is not None else set()
                gaps = [s for s in self.symbols
                        if s not in mapped and s not in self.blacklist]
                self.log_msg.emit(
                    f"Targeted Yahoo fill: {len(gaps)} gaps to process"
                )
                filled, errors = targeted_fill_yahoo(
                    gaps, self.blacklist,
                    progress_cb=self._on_progress,
                    stop_flag=self._stop,
                )
            self.log_msg.emit(
                f"Earnings fill done: {filled} filled, {errors} errors/no-data"
            )
            self.outcome.emit({"mode": self.mode, "filled": filled,
                               "errors": errors, "total": self._total,
                               "crashed": False})
            self.finished.emit(filled, errors)
        except Exception as exc:
            self.log_msg.emit(f"Earnings fill error: {exc}")
            self.outcome.emit({"mode": self.mode, "filled": 0, "errors": 0,
                               "total": self._total, "crashed": True})
            self.finished.emit(0, 0)


# ============================================================================
# Zacks earnings fill worker (Phase 5 + 6)
# ============================================================================

class ZacksFillWorker(QThread):
    """Background worker for Zacks earnings history fills.

    Modes:
        "bulk"     — full universe pull via bulk_fill_zacks
        "targeted" — caller-supplied gap_tickers list via targeted_fill_zacks
        "smart"    — auto-computes candidates via find_smart_refresh_candidates
                     (Phase 5 daily refresh)

    Skips the run gracefully when no Zacks cookies are configured rather
    than letting every ticker fail with an Imperva block — keeps the
    launch sequence quiet on a fresh install.
    """

    progress = pyqtSignal(int, int)
    finished = pyqtSignal(int, int, list)  # filled, errors, candidates
    log_msg = pyqtSignal(str)
    skipped = pyqtSignal(str)              # reason — when the run is short-circuited
    # Imperva block auto-pause: emitted from the worker thread when N
    # consecutive failures hit. The slot must call `resume_after_block()`
    # or `cancel_after_block()` once the user has resolved the dialog.
    imperva_block_detected = pyqtSignal(int)  # consecutive failure count
    # Per-ticker failure breakdown emitted at end of run. Maps each
    # FAIL_* sentinel ("blocked" / "not_found" / "http_error" /
    # "parse_error" / "unknown") to the list of tickers that failed
    # for that reason. Lets the GUI distinguish ETF/ADR coverage gaps
    # (legitimate, blacklist candidates) from Imperva blocks (cookie
    # refresh needed) from network glitches.
    failure_breakdown = pyqtSignal(dict)
    # Per-TICKER specifics for the same run: {symbol: "HTTP 404"}. The
    # breakdown above says which bucket a ticker landed in; this says what
    # actually happened to it, which is the difference between "38 transient
    # errors" and "31 of them are 404s that will never succeed".
    failure_details = pyqtSignal(dict)

    def __init__(
        self,
        symbols: list[str],
        blacklist: set[str],
        mode: str = "smart",
        *,
        delay_sec: float = 1.5,
        flush_every: int = config.FILL_FLUSH_EVERY,
        # None → config.EARNINGS_HISTORY_YEARS, resolved inside the fill at
        # call time so the Settings → Advanced… depth override applies live.
        # (Was a stale literal 5 that silently pinned GUI Zacks fills to 5y
        # after the config cap was raised to 10y.)
        years: Optional[int] = None,
        consec_error_limit: int = 5,
    ):
        super().__init__()
        self.symbols = symbols
        self.blacklist = blacklist
        self.mode = mode
        self.delay_sec = delay_sec
        self.flush_every = flush_every
        self.years = years
        self.consec_error_limit = consec_error_limit
        # Audit L1: this worker mixes two stop-flag patterns. The
        # underlying earnings_history fill API accepts `stop_flag:
        # list[bool]` — same shape SectorFillWorker / EarningsFillWorker
        # use — so we keep that to avoid touching the wider fill API
        # signature. The auto-pause coordination needs cross-thread
        # signaling that's wake-able from a wait, which only Event
        # provides. The two pieces of state are synchronised inside
        # `request_stop` / `cancel_after_block`. A future cleanup pass
        # could unify by adding an Event-aware adapter to the fill API.
        self._stop = [False]
        self._block_resume_event = threading.Event()
        self._block_decision: str = "continue"
        # Captured during _on_imperva_block from the worker thread; used
        # by main thread's resume_after_block to refresh cookies on the
        # live session jar.
        #
        # Audit M6 — cross-thread contract: refresh_cookies is only
        # safe to call while the worker is blocked inside
        # `_block_resume_event.wait()`. That's the only state where
        # the worker thread is guaranteed not to be inside a
        # `session.get()` call. resume_after_block / cancel_after_block
        # honor this implicitly: they fire ONLY in response to an
        # imperva_block_detected signal, which fires ONLY from inside
        # `_on_imperva_block`, which calls `_block_resume_event.wait()`
        # immediately after emitting. Don't call resume_after_block /
        # refresh_cookies from any other context.
        self._active_session = None
        # Audit L9: track partial progress so an inner-fill exception
        # can still report what was attempted before the crash.
        self._last_candidates: list[str] = []
        # Per-ticker failure breakdown — populated via failed_cb during
        # the fill, emitted via failure_breakdown signal at end. Keys
        # are FAIL_* sentinels; values are ticker lists.
        self._failures_by_kind: dict[str, list[str]] = {}
        # {symbol: detail} for the same run — see the failure_details signal.
        self._failure_details: dict[str, str] = {}

    def _on_ticker_failed(
        self, symbol: str, kind: str, detail: "str | None" = None,
    ):
        """Worker-thread callback invoked once per failed ticker by
        `_fill_via_zacks` via the `failed_cb` parameter. Stashes the
        symbol into `_failures_by_kind[kind]` so we can surface a
        breakdown to the GUI at end of run, and the optional `detail`
        into `_failure_details[symbol]` for the per-ticker view.

        Wrapped in try/except as belt-and-suspenders: the fill loop
        already catches exceptions from this callback (per the
        `try: failed_cb(...) except Exception: pass` at
        earnings_history.py:411-414), but if that wrapper is ever
        removed or refactored we want this method to be self-defensive
        — failure-breakdown bookkeeping must never be the thing that
        crashes a 6-hour fill."""
        try:
            bucket = self._failures_by_kind.setdefault(kind, [])
            bucket.append(symbol)
            if detail:
                self._failure_details[symbol] = str(detail)
        except Exception as exc:
            log.warning("_on_ticker_failed(%s, %s) raised: %s",
                        symbol, kind, exc)

    def request_stop(self):
        self._stop[0] = True
        # Unblock any waiting auto-pause callback so the worker can exit
        # promptly even if a block dialog was up.
        self._block_decision = "stop"
        self._block_resume_event.set()

    def resume_after_block(self):
        """Main thread signals the worker to retry after the user pasted
        fresh cookies. Triggers a live cookie reload on the active
        ZacksSession before the loop retries the failed ticker."""
        if self._active_session is not None:
            try:
                n = self._active_session.refresh_cookies()
                self.log_msg.emit(f"Zacks session refreshed with {n} cookies")
            except Exception as exc:
                log.warning("refresh_cookies failed: %s", exc)
        self._block_decision = "continue"
        self._block_resume_event.set()

    def cancel_after_block(self):
        """Main thread signals the worker to stop after the user
        dismissed the cookie-refresh dialog without entering new
        cookies."""
        self._stop[0] = True
        self._block_decision = "stop"
        self._block_resume_event.set()

    def _on_imperva_block(self, count: int, session) -> str:
        """Worker-thread callback invoked by `_fill_via_zacks` once
        `consec_error_limit` consecutive failures hit. Blocks until the
        main thread responds via `resume_after_block` or
        `cancel_after_block`.

        Surfaces the event to the log panel synchronously (via log_msg)
        so the user sees it immediately even if the queued
        imperva_block_detected signal is delayed by main-thread
        contention. Without this, a stop click can race ahead of the
        signal and the dialog appears AFTER the worker has exited
        with no visible "block detected" line in the log.

        Wrapped in try/except so a Qt signal-emit failure (e.g., GUI
        already shutting down, slot connection broken) doesn't kill
        the fill mid-run — we fall back to "stop" cleanly so the
        worker exits on its next iteration check.
        """
        try:
            # Honor a stop that was requested as this block trips (race:
            # request_stop() set _stop + decision='stop' + the event, but if we
            # then cleared the event and reset decision to 'continue' we'd drop
            # the stop AND block forever on wait()). Short-circuit instead.
            if self._stop[0]:
                return "stop"
            self.log_msg.emit(
                f"Zacks: {count} consecutive Imperva blocks detected — "
                "auto-pause requested. Cookie-refresh dialog should appear "
                "shortly."
            )
            self._active_session = session
            self._block_resume_event.clear()
            self._block_decision = "continue"
            self.imperva_block_detected.emit(count)
            # Block this worker thread. The main GUI thread is *not*
            # blocked — Qt signals deliver across threads via the event
            # loop, so the dialog runs concurrently.
            self._block_resume_event.wait()
            return self._block_decision
        except Exception as exc:
            log.error("_on_imperva_block crashed: %s", exc, exc_info=True)
            return "stop"

    def run(self):
        from ..earnings_history import (
            bulk_fill_zacks, targeted_fill_zacks,
            find_smart_refresh_candidates,
        )
        from ..earnings_reconcile import reconcile_earnings_dates
        from ..zacks_scraper import has_zacks_cookies

        try:
            if not has_zacks_cookies():
                msg = (
                    "Zacks cookies not configured — skipping Zacks fill. "
                    "Use Data → Set Zacks Cookies to enable."
                )
                self.log_msg.emit(msg)
                self.skipped.emit("no-cookies")
                self.finished.emit(0, 0, [])
                return

            if self.mode == "bulk":
                candidates = [s for s in self.symbols if s not in self.blacklist]
                self._last_candidates = candidates
                self.log_msg.emit(
                    f"Zacks bulk fill: {len(candidates)} tickers (this can run for hours)"
                )
                filled, errors = bulk_fill_zacks(
                    self.symbols, self.blacklist,
                    progress_cb=lambda d, t: self.progress.emit(d, t),
                    stop_flag=self._stop,
                    delay_sec=self.delay_sec,
                    flush_every=self.flush_every,
                    years=self.years,
                    consec_error_limit=self.consec_error_limit,
                    on_block_callback=self._on_imperva_block,
                    failed_cb=self._on_ticker_failed,
                )
            elif self.mode == "smart":
                candidates = find_smart_refresh_candidates(
                    self.symbols, self.blacklist,
                )
                self._last_candidates = candidates
                if not candidates:
                    self.log_msg.emit(
                        "Zacks smart refresh: no candidates due "
                        "(history is current)."
                    )
                    self.finished.emit(0, 0, [])
                    return
                self.log_msg.emit(
                    f"Zacks smart refresh: {len(candidates)} candidate ticker(s)"
                )
                filled, errors = targeted_fill_zacks(
                    candidates, self.blacklist,
                    progress_cb=lambda d, t: self.progress.emit(d, t),
                    stop_flag=self._stop,
                    delay_sec=self.delay_sec,
                    flush_every=self.flush_every,
                    years=self.years,
                    consec_error_limit=self.consec_error_limit,
                    on_block_callback=self._on_imperva_block,
                    failed_cb=self._on_ticker_failed,
                )
            else:  # "targeted"
                candidates = [s for s in self.symbols if s not in self.blacklist]
                self._last_candidates = candidates
                self.log_msg.emit(
                    f"Zacks targeted fill: {len(candidates)} ticker(s)"
                )
                filled, errors = targeted_fill_zacks(
                    self.symbols, self.blacklist,
                    progress_cb=lambda d, t: self.progress.emit(d, t),
                    stop_flag=self._stop,
                    delay_sec=self.delay_sec,
                    flush_every=self.flush_every,
                    years=self.years,
                    consec_error_limit=self.consec_error_limit,
                    on_block_callback=self._on_imperva_block,
                    failed_cb=self._on_ticker_failed,
                )

            # NO reconcile here. Every zacks fill path runs through
            # `_fill_via_zacks`, which ends in `_finalize_fill` -> a reconcile
            # of the tickers that actually gained rows. This spot used to
            # reconcile the whole candidate list again "belt-and-suspenders per
            # spec §5.2 step 4", which cost a second full read/recompute/write
            # of earnings_dates.parquet on every fill and could never add
            # anything: a ticker that errored gained no history rows, so
            # reconciling it is a no-op. Observed 2026-09-18 — two reconciles
            # five seconds apart, both reporting z=1, y=72, aug=0.
            #
            # It was not a crash guard either, despite the name: it sits on the
            # success path, so a fill that RAISED skipped it entirely and went
            # straight to `except`. That is the case where `_finalize_fill`
            # genuinely never ran, so the reconcile now lives there instead.

            # Surface the per-kind breakdown before finished — the
            # GUI's "Show Last Zacks Failures" menu reads it.
            if self._failures_by_kind:
                breakdown_summary = ", ".join(
                    f"{k}={len(v)}"
                    for k, v in sorted(self._failures_by_kind.items())
                )
                self.log_msg.emit(
                    f"Zacks fill failures by kind: {breakdown_summary}"
                )
            self.failure_breakdown.emit(dict(self._failures_by_kind))
            self.failure_details.emit(dict(self._failure_details))

            self.log_msg.emit(
                f"Zacks fill done: {filled} filled, {errors} errors "
                f"(of {len(candidates)} ticker(s))"
            )
            self.finished.emit(filled, errors, candidates)
        except Exception as exc:
            log.error("ZacksFillWorker crashed: %s", exc, exc_info=True)
            self.log_msg.emit(f"Zacks fill error: {exc}")
            # The fill raised before `_finalize_fill` could reconcile, but
            # per-flush saves may already have landed rows on disk. Reconcile
            # what was in flight so earnings_dates.parquet isn't left behind
            # the history it was built from. Never allowed to mask the
            # original error.
            try:
                if self._last_candidates:
                    reconcile_earnings_dates(
                        affected_tickers=list(self._last_candidates)
                    )
            except Exception:
                log.debug("post-crash reconcile failed", exc_info=True)
            # Surface partial breakdown captured before the crash so
            # the user can still see what was hit.
            self.failure_breakdown.emit(dict(self._failures_by_kind))
            self.failure_details.emit(dict(self._failure_details))
            # Audit L9: surface the candidate list that was in flight
            # when the crash happened so the slot can still report which
            # tickers were attempted (and the GUI can offer a retry).
            self.finished.emit(0, 0, list(self._last_candidates))


# ============================================================================
# Framework-source fill workers (finnhub / finviz) — v9.0.0 shared body
# ============================================================================

class SourceFillWorker(QThread):
    """Runs one framework source's ``bulk_fill_<key>`` / ``gap_fill_<key>``
    on a background thread (v9.0.0: the shared body of what were the
    hand-copied FinnhubFillWorker and FinvizFillWorker).

    A subclass sets ``SOURCE`` (an `earnings_sources` key) and declares the
    source's live "ticker not covered" signal under the name its descriptor
    gives (``empty_identified`` / ``etf_identified``), so the GUI can grow
    the source's skip list as uncovered tickers are met.

    On a block trigger (≥ <PREFIX>_CONSEC_BLOCK_LIMIT consecutive real
    failures) the fill pauses with exponential backoff, then rewinds to the
    first ticker in the failure window. After <PREFIX>_MAX_BLOCKS_PER_RUN
    blocks it halts; the user can hit "Stop <Source> Fill" at any time.
    """

    SOURCE = ""

    # Per-ticker failure breakdown emitted at end of run, {sentinel} ->
    # [tickers]. v6.3.2: `fill_framework.run_fill_loop` has always invoked
    # `failed_cb` on every failure path — the workers simply never passed one,
    # so the classification the fill already did was computed and discarded.
    failure_breakdown = pyqtSignal(dict)
    log_msg = pyqtSignal(str)
    progress = pyqtSignal(int, int)              # done, total
    finished = pyqtSignal(int, int)              # filled, errors

    def __init__(self, symbols: list[str], blacklist: set[str], *,
                 mode: str = "bulk",
                 flush_every: int = config.FILL_FLUSH_EVERY):
        """``mode`` ∈ {"bulk", "gap", "targeted"}. "targeted" is the
        smart-refresh path — same iterate-exactly-these-symbols semantics
        as "gap". Spot fills run inline in the main thread — no worker
        needed for one ticker."""
        super().__init__()
        self.symbols = list(symbols)
        self.blacklist = set(blacklist)
        self.mode = mode
        self.flush_every = flush_every
        self._stop = [False]
        # v6.3.2: per-ticker failure classification for the Show Last
        # <Source> Failures report. Populated by `failed_cb` inside run().
        self._failures_by_kind: dict = {}
        self._failure_details: dict = {}

    def request_stop(self):
        self._stop[0] = True

    def run(self):
        import importlib
        from .. import earnings_sources
        src = earnings_sources.get(self.SOURCE)
        name = src.name
        try:
            fill = importlib.import_module(f"..{src.fill_module}", __package__)

            def progress_cb(d, t):
                self.progress.emit(d, t)

            def empty_cb(sym):
                # Forward to the main thread via signal so the GUI's skip-set
                # update happens on the UI thread.
                try:
                    getattr(self, src.empty_signal).emit(sym)
                except Exception:
                    pass

            def block_cb(consec, blocks_so_far):
                self.log_msg.emit(
                    f"{name}: hit {blocks_so_far} block-pause(s) — halting."
                )
                return "stop"

            def failed_cb(sym, kind, detail=None):
                # Bookkeeping must never be what kills a long fill.
                try:
                    self._failures_by_kind.setdefault(str(kind), []).append(sym)
                    if detail:
                        self._failure_details[sym] = str(detail)
                except Exception:
                    pass

            kwargs = dict(
                progress_cb=progress_cb, stop_flag=self._stop,
                flush_every=self.flush_every, on_block_callback=block_cb,
                failed_cb=failed_cb, **{src.empty_kwarg: empty_cb},
            )
            if self.mode == "bulk":
                self.log_msg.emit(
                    f"{name} bulk fill: {len(self.symbols)} ticker(s) "
                    f"{src.bulk_note}"
                )
                filled, errors = getattr(fill, f"bulk_fill_{src.key}")(
                    self.symbols, self.blacklist, **kwargs)
            elif self.mode in ("gap", "targeted"):
                # "targeted" == smart-refresh: process exactly the
                # caller-supplied candidate list. The gap fill already
                # iterates only the provided symbols (no checkpoint resume),
                # so it's the right primitive for both.
                _label = (f"{name} smart refresh" if self.mode == "targeted"
                          else f"{name} gap fill")
                self.log_msg.emit(f"{_label}: {len(self.symbols)} ticker(s)")
                filled, errors = getattr(fill, f"gap_fill_{src.key}")(
                    self.symbols, self.blacklist, **kwargs)
            else:
                raise ValueError(
                    f"unknown {type(self).__name__} mode: {self.mode!r}")

            self.failure_breakdown.emit(dict(self._failures_by_kind))
            self.finished.emit(filled, errors)
        except Exception as exc:
            # Surface whatever was classified before the crash — a partial
            # breakdown is still actionable.
            self.failure_breakdown.emit(dict(self._failures_by_kind))
            log.error("%s crashed: %s", type(self).__name__, exc, exc_info=True)
            self.log_msg.emit(f"{name} fill error: {exc}")
            self.finished.emit(0, 0)


class FinnhubFillWorker(SourceFillWorker):
    """``finnhub_fill.bulk_fill_finnhub`` / ``gap_fill_finnhub``. On a block
    the fill also re-verifies the API key before resuming."""
    SOURCE = "finnhub"
    etf_identified = pyqtSignal(str)             # ticker — emitted live so the
                                                 # GUI can grow finnhub_blacklist


# ============================================================================
# Finviz earnings fill worker (top-priority adjusted source)
# ============================================================================

class FinvizFillWorker(SourceFillWorker):
    """``finviz_fill.bulk_fill_finviz`` / ``gap_fill_finviz``. Paced
    deliberately slow (config.FINVIZ_MIN_INTERVAL_SEC ± jitter) for an
    overnight-safe bulk."""
    SOURCE = "finviz"
    empty_identified = pyqtSignal(str)           # ticker — emitted live


# (EDGAR fill worker removed 2026-05-31 — earnings EDGAR source dropped.)


# ============================================================================
# TradeStation bridge worker
# ============================================================================

class BridgeWorker(QThread):
    """Runs TradeStationBridge.start() on a background thread."""

    countdown_tick = pyqtSignal(int)       # remaining seconds
    ticker_sent = pyqtSignal(int, int, str, bool)  # idx, total, sym, dry_run
    done = pyqtSignal(int, int)            # sent, skipped
    log_msg = pyqtSignal(str)
    batch_pause = pyqtSignal(int, int, int)  # batch_num, sent_so_far, total

    def __init__(self, symbols: list[str], cfg: BridgeConfig):
        super().__init__()
        self.bridge = TradeStationBridge(symbols, cfg)
        self.bridge.on_countdown = lambda r: self.countdown_tick.emit(r)
        self.bridge.on_ticker_sent = lambda i, t, s, d: self.ticker_sent.emit(i, t, s, d)
        self.bridge.on_done = lambda s, k: self.done.emit(s, k)
        self.bridge.on_log = lambda m: self.log_msg.emit(m)
        self.bridge.on_batch_pause = lambda bn, s, t: self.batch_pause.emit(bn, s, t)

    def run(self):
        # Guard like ScanWorker: a pyautogui FailSafeException (the documented
        # corner-move abort) or any other error escaping start() would skip the
        # bridge's on_done callback, so _on_bridge_done never fires and the
        # Scan/Send/Manual buttons stay disabled forever (and an uncaught
        # exception out of QThread.run() can abort the frozen process). Emit
        # done(0,0) so the GUI re-enables its controls.
        try:
            self.bridge.start()
        except Exception as exc:
            log.error("BridgeWorker crashed: %s", exc, exc_info=True)
            self.log_msg.emit(f"Send aborted: {exc}")
            self.done.emit(0, 0)

    def request_stop(self):
        self.bridge.request_stop()

    def resume_batch(self):
        self.bridge.resume_batch()


# ============================================================================
# Firefox cookie-capture worker (May 2026 rewrite)
# ============================================================================

class FirefoxCookieWaitWorker(QThread):
    """Captures Zacks cookies from the persistent Firefox profile.

    Two parallel completion paths run inside one polling loop:

      1. **Mid-flight capture (default).** Each tick, we read
         cookies.sqlite via stdlib sqlite3 (`mode=ro&immutable=1`,
         which works while Firefox still holds the file). If the DB
         contains BOTH `reese84` and a `visid_incap_*` cookie AND
         their signature differs from the pre-launch signature, the
         JS challenge has just completed — capture, persist, and
         finish without waiting for the user to close Firefox. The
         pre-signature check prevents insta-capture of stale cookies
         the profile carried over from a previous run.

      2. **On-close fallback.** If the user closes Firefox before
         tokens land (or no challenge fires because cookies were
         already valid), the legacy path applies: detect close via
         `is_firefox_holding_profile()` (psutil cmdline match), do a
         final read with a 0.5s grace period, then finalize.

    Both paths converge in `_finalize()`, which validates the
    Imperva-signature, persists, and emits the verdict. Pass
    `poll_for_tokens=False` to disable the mid-flight path (used by
    legacy tests / debugging). `request_stop()` wakes the loop early.
    """

    log_msg = pyqtSignal(str)
    # finished(success: bool, n_cookies: int, is_new_session: bool, signature_pre: str)
    finished = pyqtSignal(bool, int, bool, str)

    def __init__(
        self,
        profile_dir,
        *,
        pre_signature: str = "",
        poll_interval_sec: float = 1.5,
        # Defensive ceiling so a runaway worker can't hold the GUI
        # forever. 6 hours covers any realistic CAPTCHA-and-walk-away
        # scenario without becoming a foot-gun.
        max_wait_sec: float = 6 * 3600.0,
        poll_for_tokens: bool = True,
    ):
        super().__init__()
        self._profile_dir = profile_dir
        self._pre_sig = pre_signature
        self._poll = float(poll_interval_sec)
        self._max_wait = float(max_wait_sec)
        self._poll_for_tokens = bool(poll_for_tokens)
        # Event (not a bare bool): lets request_stop() wake the poll wait
        # IMMEDIATELY instead of after up to a full poll interval, so app
        # close / cancel doesn't sit through a 1.5s sleep (matches the other
        # workers' stop primitives and tightens the closeEvent wait).
        self._stop = threading.Event()

    def request_stop(self):
        """Wake the wait loop early. The worker still finalizes via
        `finished`, but with a "stopped" verdict (no cookies captured)."""
        self._stop.set()

    def run(self):
        from ..zacks_scraper import (
            is_firefox_holding_profile,
            read_cookies_from_firefox_profile,
            _has_complete_imperva_tokens,
            _cookie_signature,
        )

        if self._poll_for_tokens:
            self.log_msg.emit(
                "Cookie capture: watching for Imperva tokens (reese84 + "
                "visid_incap). Will auto-capture once the JS challenge "
                "completes — or close Firefox manually to finalize early."
            )
        else:
            self.log_msg.emit(
                "Cookie capture: waiting for you to close Firefox..."
            )
        deadline = time.monotonic() + self._max_wait
        last_progress = time.monotonic()

        while not self._stop.is_set() and time.monotonic() < deadline:
            # Mid-flight capture: cookies.sqlite is readable via
            # mode=ro&immutable=1 even while Firefox still holds the
            # file. Once both tokens are present AND the signature
            # differs from the pre-launch signature, the JS challenge
            # just completed — finalize immediately. The signature
            # check is what prevents capturing stale cookies the
            # profile already carried (e.g. from a prior session).
            if self._poll_for_tokens:
                try:
                    mid = read_cookies_from_firefox_profile(self._profile_dir)
                except Exception as exc:
                    log.debug("mid-flight cookie read failed: %s", exc)
                    mid = ""
                if mid and _has_complete_imperva_tokens(mid):
                    new_sig = _cookie_signature(mid)
                    if new_sig and new_sig != self._pre_sig:
                        self.log_msg.emit(
                            "Cookie capture: Imperva tokens detected — "
                            "capturing without waiting for Firefox close."
                        )
                        self._finalize(mid, captured_mid_flight=True)
                        return

            try:
                still_open = is_firefox_holding_profile(self._profile_dir)
            except Exception as exc:
                # psutil hiccup — assume open and keep polling.
                log.debug("is_firefox_holding_profile raised: %s", exc)
                still_open = True

            if not still_open:
                break

            now = time.monotonic()
            if now - last_progress > 30.0:
                last_progress = now
                self.log_msg.emit(
                    "  ...still watching. Close Firefox manually if "
                    "the page is stuck or you want to abort."
                )
            # Interruptible wait — wakes instantly on request_stop().
            self._stop.wait(self._poll)

        if self._stop.is_set():
            self.log_msg.emit("Cookie capture cancelled.")
            self.finished.emit(False, 0, False, self._pre_sig)
            return

        if time.monotonic() >= deadline:
            self.log_msg.emit(
                f"Cookie capture: timed out after "
                f"{self._max_wait/3600:.1f}h waiting for Firefox to "
                "close. Close it manually and try again."
            )
            self.finished.emit(False, 0, False, self._pre_sig)
            return

        # Firefox closed. Give the OS a moment to release sqlite
        # handles, then read.
        time.sleep(0.5)
        try:
            cookie_str = read_cookies_from_firefox_profile(self._profile_dir)
        except Exception as exc:
            log.warning("read_cookies_from_firefox_profile failed: %s", exc)
            cookie_str = ""

        self._finalize(cookie_str, captured_mid_flight=False)

    def _finalize(self, cookie_str: str, *, captured_mid_flight: bool):
        """Validate, persist, and emit the verdict. Shared by both the
        mid-flight capture path and the on-close path. `cookie_str` is
        the raw cookie blob already filtered to zacks.com entries by
        `read_cookies_from_firefox_profile`."""
        from ..zacks_scraper import (
            _has_imperva_signature, _cookie_signature, set_zacks_cookies,
        )

        if not cookie_str:
            self.log_msg.emit(
                "Cookie capture: cookies.sqlite had no zacks.com "
                "entries. Did you visit the page?"
            )
            self.finished.emit(False, 0, False, self._pre_sig)
            return

        if not _has_imperva_signature(cookie_str):
            self.log_msg.emit(
                "Cookie capture: read cookies but Imperva tokens "
                "(reese84 / visid_incap) are missing. The JS challenge "
                "may not have completed — try reloading the page in "
                "Firefox before closing."
            )
            self.finished.emit(False, 0, False, self._pre_sig)
            return

        if not set_zacks_cookies(cookie_str):
            self.log_msg.emit(
                "Cookie capture: read OK but failed to write the "
                "cookie file under scanner_data/."
            )
            self.finished.emit(False, 0, False, self._pre_sig)
            return

        n = cookie_str.count(";") + 1 if cookie_str else 0
        post_sig = _cookie_signature(cookie_str)
        is_new = bool(post_sig) and post_sig != self._pre_sig
        when = (
            "while Firefox is still open"
            if captured_mid_flight else "after Firefox closed"
        )
        self.log_msg.emit(
            f"Cookie capture: saved {n} cookies "
            f"({'NEW session' if is_new else 'same session as before'}) "
            f"{when}."
        )
        self.finished.emit(True, n, is_new, self._pre_sig)


class FinvizSnapshotSweepWorker(QThread):
    """Background paced sweep of the finviz attribute grid (v7.0.0).

    Deliberately NOT chained into the market-open auto-update: at 4.0s pacing
    the ~16,000-ticker universe (ETFs included) is ~18 hours, and blocking the Nasdaq calendar
    step behind that would stall the morning chain every day. This runs on its
    own staleness cadence or on demand.
    """

    progress = pyqtSignal(int, int, dict)     # done, total, running summary
    finished_sweep = pyqtSignal(dict)         # final summary
    not_found = pyqtSignal(str)               # ticker finviz definitively lacks

    def __init__(self, symbols, skip=None, parent=None):
        super().__init__(parent)
        self._symbols = list(symbols or [])
        self._skip = set(skip or set())
        self._stop = False

    def stop(self):
        """Cooperative cancel. The sweep flushes what it already fetched."""
        self._stop = True

    def run(self):
        summary = {}
        try:
            from .. import finviz_snapshot_fill as ff
            summary = ff.run_sweep(
                self._symbols,
                skip=self._skip,
                on_not_found=self.not_found.emit,
                progress=lambda d, t, s: self.progress.emit(d, t, s),
                should_stop=lambda: self._stop,
            )
        except Exception as exc:
            # An uncaught exception in QThread.run() can abort the process
            # under PyInstaller windowed mode, so it is reported as a result.
            log.exception("finviz snapshot sweep failed")
            summary = {"error": str(exc)}
        self.finished_sweep.emit(summary)


class RevisionsRefreshWorker(QThread):
    """Background refresh of the estimate-revisions store (v9.0.0, Phase 5):
    the paced sweep (`kind="sweep"`) and the per-run passer refresh
    (`kind="passers"`). One `ty=ea` request per ticker through the shared
    finviz limiter; only the revision history is written."""

    progress = pyqtSignal(int, int, dict)     # done, total, running summary
    finished_refresh = pyqtSignal(dict)       # final summary

    def __init__(self, symbols, kind="sweep", parent=None):
        super().__init__(parent)
        self._symbols = list(symbols or [])
        self.kind = kind
        self._stop = False

    def stop(self):
        """Cooperative cancel: finishes the current ticker; everything
        already fetched is kept."""
        self._stop = True

    # The window's closeEvent stops workers through this name.
    request_stop = stop

    def run(self):
        summary = {}
        try:
            from .. import revisions_sweep as rsw
            summary = rsw.run_refresh(
                self._symbols,
                progress=lambda d, t, s: self.progress.emit(d, t, s),
                should_stop=lambda: self._stop,
            )
        except Exception as exc:
            # An uncaught exception in QThread.run() can abort the process
            # under PyInstaller windowed mode, so it is reported as a result.
            log.exception("estimate revisions refresh failed")
            summary = {"error": str(exc)}
        summary["kind"] = self.kind
        self.finished_refresh.emit(summary)
