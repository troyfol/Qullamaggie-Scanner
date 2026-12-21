"""The OHLCV update (9.4.0: moved out of the app's `UpdateWorker`) — Qt-free.

The incremental launch update, Force OHLCV Refresh, Download Missing and the
Deep OHLCV Refresh all run `OhlcvUpdater`: staleness by each file's last bar
(or every ticker over N sessions for a deep refresh), the batched,
rate-limited download with backoff, the anomaly report, the interior-gap
repair (liquid names first), the null last-bar health check and the
suspect-session re-check.

9.7.0 (BUG-9.6.0-02): a newest bar without a price is missing, not current, so
any later update fetches it again; and an update that ends with many of them
tries once more right away (`_second_try`). A scheduled refresh keeps trying
for a while (`try_empty_again`, refresh.py).

The app's `gui.workers.UpdateWorker` is `QThread` + this class and turns the
four `_emit_*` hooks into its signals, so the app behaves exactly as before.
The command line's `refresh` (and a scheduled refresh job) uses
`OhlcvUpdate`, which collects the same reports into an `UpdateResult`.
"""
from __future__ import annotations

import logging
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Callable, Optional
from zoneinfo import ZoneInfo

import pandas as pd

from . import config
from .data_engine import (
    _last_cached_date, cached_spans, clear_ohlcv_cache, download_many,
    download_one, empty_newest_bars, find_interior_gaps, find_late_starts,
    head_days_available, ipo_explained, keeps_every_day, load_suspect_sessions,
    median_dollar_volume, _head_checks_path,
    rebuild_ticker, record_gap_attempts, reference_sessions, select_head_checks,
    save_suspect_sessions, select_gap_rebuilds, summarize_last_bar_health,
    trading_days_back, update_suspect_sessions, watched_session_days,
    write_anomaly_report,
)

# The app's session logs have always carried these lines as "scanner.gui";
# kept so a moved line reads exactly as before.
log = logging.getLogger("scanner.gui")


def format_session_check(ev) -> str:
    """Log-panel line for one `data_engine.SessionCheck` (v8.0.1)."""
    tot = ev.tickers_on_session
    if ev.kind == "flagged":
        return (
            f"OHLCV health: now watching {ev.session} — {ev.null_at_flag:,} "
            f"null bar(s) of {tot:,} recorded. Later updates re-check exactly "
            f"those tickers and report the result here."
        )
    parts = [f"{ev.repaired:,} now have prices", f"{ev.still_null:,} still null"]
    if ev.no_bar:
        parts.append(f"{ev.no_bar:,} no longer have a bar that day")
    head = (f"OHLCV health: {ev.session} re-checked — {ev.rechecked:,} of its "
            f"flagged bar(s) re-read: " + ", ".join(parts))
    if ev.newly_null:
        head += f"; {ev.newly_null:,} newly null"
    pct = ev.remaining / tot * 100.0 if tot else 0.0
    tail = (f". {ev.remaining:,} of {tot:,} ({pct:.1f}%) remain null (was "
            f"{ev.null_at_flag:,} / {ev.pct_at_flag:.1f}% when flagged)")
    if ev.resolved:
        return head + tail + " → RESOLVED, no longer watched."
    return (head + tail + " → still suspect. Data > Deep OHLCV Refresh "
            "re-requests every ticker once the session has settled.")


PROGRESS_EVERY_SEC = 1.0         # how often the count is reported (9.5.0)


def target_session(now_et: Optional[datetime] = None):
    """The last session an update can have: today after 5 PM ET, else the day
    before, walked back past weekends and NYSE holidays. A nightly run that
    crosses midnight keeps the session it started with (9.6.0: the update
    reads this once, at its start)."""
    now_et = now_et or datetime.now(ZoneInfo("America/New_York"))
    today_et = now_et.date()
    day = today_et if now_et.hour >= 17 else today_et - timedelta(days=1)
    return config.most_recent_trading_day(day)


def empty_bars_waiting() -> int:
    """How many tickers of the newest session an earlier update left without a
    price (the flagged list, 9.7.0); 0 when that session isn't flagged. The
    launch gate of the app and of the daily refresh treats them as an update
    that is due, though no market close has happened since the last one."""
    try:
        entry = load_suspect_sessions().get(target_session().isoformat())
        return len((entry or {}).get("still_null") or ())
    except Exception as exc:              # a reminder list never stops a launch
        log.debug("flagged bars not read: %s", exc)
        return 0


class OhlcvUpdater:
    """Incrementally updates OHLCV parquet files (the body of the app's
    `UpdateWorker`, 9.4.0). Reports through four hooks a subclass overrides:
    `_emit_progress(done, total)`, `_emit_log(msg)`,
    `_emit_error_tickers(list)`, `_emit_finished(updated, errors)`."""

    def _setup_update(self, symbols: list[str], *,
                 backoff_enabled_ref: list | None = None,
                 backoff_threshold: int = 10,
                 backoff_wait: int = 30,
                 max_retries: int = 3,
                 force_days_back: int | None = None,
                 overwrite: bool = False,
                 run_label: str = "OHLCV update"):
        self.symbols = symbols
        # Which action started this run, for the suspect-session record
        # ("flagged … by the launch update") — v8.0.1.
        self.run_label = run_label
        # Sessions an earlier null-bar warning flagged; read at the start of
        # the download pass and reported on per ticker (v8.0.1).
        self._watch_days: tuple = ()
        # Deep refresh (2026-08-29). When set, the per-ticker staleness check
        # is skipped entirely and EVERY symbol is re-pulled over a window of
        # this many trading days. Staleness is judged by a file's last DATE, so
        # a bar that is present but null-priced looks current forever — that is
        # what made the 2026-08-28 null-bar incident unrecoverable from inside
        # the app. None keeps the ordinary incremental behaviour.
        self.force_days_back = force_days_back
        self.overwrite = overwrite
        # Mutable container so the GUI toggle takes effect immediately
        self._backoff_enabled_ref = backoff_enabled_ref or [True]
        self.backoff_threshold = backoff_threshold
        self.backoff_wait = backoff_wait
        self.max_retries = max_retries
        # Phase 4 R16: Event instead of bool for documented thread safety
        self._stop = threading.Event()
        self._failed_tickers: list[str] = []
        # Audit 2026-08-16 (F12): every ScrapeResult of the run, so the
        # validate_ticker anomalies can be persisted at the end instead of
        # being logged at INFO and discarded.
        self._results: list = []
        # 9.7.1: gap repairs where Yahoo sent less history than the cache has.
        self._history_kept: set = set()
        # 9.6.0: the session this run aims for. `_through` caps what the
        # ordinary update writes (None for a deep refresh, which is left as it
        # was); `_judge_through` is the newest session the null-bar check may
        # judge, in both modes. `health` keeps what the check found.
        self._through = None
        self._judge_through = None
        self.health = None
        # 9.7.0. `gave_up`: a rate limit ended the download pass early;
        # `crashed`: it raised. Neither is a finished update, so neither may
        # be stamped as one. `empty_left`: tickers of `_empty_day` that still
        # have no price, most-traded first; `waiting_for_prices`: there are
        # many of them, so it is worth asking again later.
        self.gave_up = False
        self.crashed = False
        self.empty_left: list[str] = []
        self.waiting_for_prices = False
        self._empty_day = None
        self._tried_again = 0
        self._now_priced = 0

    @property
    def empty_day(self):
        """The session `empty_left` is about, as a date (None: none)."""
        return None if self._empty_day is None else self._empty_day.date()

    def request_stop(self):
        self._stop.set()

    def _emit_progress(self, done: int, total: int) -> None:
        pass

    def _emit_log(self, msg: str) -> None:
        pass

    def _emit_error_tickers(self, tickers: list) -> None:
        pass

    def _emit_finished(self, updated: int, errors: int) -> None:
        pass

    def _run_update(self):
        try:
            self._do_update()
        except Exception as exc:
            log.error("UpdateWorker crashed: %s", exc, exc_info=True)
            self.crashed = True
            self._emit_log(f"OHLCV update error: {exc}")
            self._emit_finished(0, 0)

    def _do_update(self):
        if self.force_days_back is not None:
            return self._do_deep_refresh()
        now_et = datetime.now(ZoneInfo("America/New_York"))
        market_closed = now_et.hour >= 17  # 5 PM ET (buffer past 4 PM close)

        # The most recent NYSE trading day we should have data for (5 PM ET
        # buffer past the close; weekends + holidays walked back).
        target_date = target_session(now_et)
        # 9.6.0: nothing after it is written, and the null-bar check judges it.
        self._through = self._judge_through = target_date

        target = pd.Timestamp(target_date)

        self._emit_log(f"Checking OHLCV staleness (latest session {target_date})...")
        log.info("Checking OHLCV staleness for %d tickers "
                 "(target date: %s, market_closed: %s)",
                 len(self.symbols), target_date, market_closed)

        # Audit 2026-08-16 (F2): one footer read per ticker, shared by the
        # staleness test (needs the LAST date) and the interior-gap sweep
        # (needs first + last + row count). Measured 10.6 ms/file cold across
        # 11,854 files, so reading the same footers twice would add ~2 minutes
        # to every launch.
        holed: set = set()
        self._spans = cached_spans(self.symbols, empty_close=holed)

        stale = []
        missing = []
        for sym in self.symbols:
            span = self._spans.get(sym)
            if span is not None:
                last = span[1]
            else:
                # No footer statistics (an older writer) — fall back to the
                # full read rather than treating the ticker as uncached and
                # re-downloading its entire history.
                last = _last_cached_date(sym)
            if last is None:
                missing.append(sym)
            else:
                # Normalize to tz-naive for comparison
                if last.tzinfo is not None:
                    last = last.tz_localize(None)
                if last < target:
                    stale.append(sym)

        # 9.7.0: a bar without a price isn't data. Judged by date alone, the
        # 2026-12-17 bars that came back empty looked current until the next
        # session (BUG-9.6.0-02).
        empty = empty_newest_bars(self.symbols, target, self._spans, holed)
        if empty and not (stale or missing):
            return self._fetch_only_empty(empty)

        to_update = stale + missing + empty
        if not to_update:
            self._emit_log("OHLCV data is up to date.")
            log.info("OHLCV data is up to date.")
            self._emit_finished(0, 0)
            return

        msg = (f"OHLCV update: {len(stale)} stale, {len(missing)} missing"
               + (f", {len(empty)} without a price on {target_date}" if empty else "")
               + f" -> updating {len(to_update)} tickers...")
        self._emit_log(msg)
        log.info(msg)

        updated, errors = self._download_pass(to_update)
        self._finish(updated, errors)

    def _do_deep_refresh(self):
        """Re-pull the last N TRADING days for every cached ticker (2026-08-29).

        Deliberately runs no staleness test. That check compares a file's last
        DATE against the most recent session, so a bar that exists but carries
        null prices is indistinguishable from a healthy one — on 2026-08-29,
        Force OHLCV Refresh re-checked all 14,747 tickers and skipped 12,737 of
        them for exactly that reason, leaving every scan empty with no in-app
        way to recover.

        Scope is always the full cached universe. A narrower "only the tickers
        that look damaged" scope was considered and rejected: null prices are
        only the visible failure: the same provisional responses also carry
        understated Volume on bars whose prices look perfectly fine, and those
        tickers would be skipped by any damage-detecting filter.
        """
        n = max(1, int(self.force_days_back))
        # 9.6.0: the null-bar check judges the last completed session here too;
        # what a deep refresh writes is not capped (left as it was).
        self._judge_through = target_session()
        force_start = trading_days_back(n, sessions=reference_sessions())
        if force_start is None:
            # No reference calendar (fresh install, or SPY not yet cached).
            # Widen to calendar days rather than refuse: the merge path only
            # ever re-requests bars and never shrinks a file, so an overly
            # generous window costs bandwidth and nothing else.
            span = n * 2 + 5
            force_start = (datetime.now() - timedelta(days=span)).date()
            self._emit_log(
                f"Deep refresh: no session calendar cached "
                f"({config.OHLCV_GAP_REFERENCE_TICKER} missing) — using a "
                f"{span}-calendar-day window from {force_start} instead."
            )

        to_update = list(self.symbols)
        if not to_update:
            self._emit_log("Deep refresh: no cached tickers to refresh.")
            log.info("Deep refresh: no cached tickers to refresh.")
            self._emit_finished(0, 0)
            return

        msg = (
            f"Deep OHLCV refresh: {n} market day(s) back (from {force_start}) "
            f"across {len(to_update)} ticker(s), ignoring staleness"
            + (", overwriting cached bars" if self.overwrite else "")
            + "..."
        )
        self._emit_log(msg)
        log.info(msg)

        updated, errors = self._download_pass(to_update, force_start=force_start)
        self._finish(updated, errors)

    # ── Newest bars without a price (9.7.0, BUG-9.6.0-02) ─────────────

    def _fetch_only_empty(self, empty: list[str]) -> None:
        """Every ticker has a bar for the newest session, but these have no
        price on it: fetch them again. A few are simply fetched; for many, a
        test of the most-traded ones first says whether Yahoo has them yet."""
        day = self._through
        msg = (f"OHLCV update: every ticker is at {day}, but {len(empty):,} have no "
               f"price on it -> fetching those again...")
        self._emit_log(msg)
        log.info(msg)
        if len(empty) <= config.OHLCV_NAN_MIN_SAMPLE:
            self._finish(*self._download_pass(empty), try_again=False)
            return
        self._empty_day = pd.Timestamp(day)
        self.empty_left = self._most_traded_first(empty)
        if self._fetch_empty():
            self._finish(self._now_priced, 0, try_again=False)
        else:
            self.waiting_for_prices = not self._stop.is_set()
            self._emit_finished(0, 0)

    def _most_traded_first(self, symbols: list[str]) -> list[str]:
        volume = {}
        for sym in symbols:
            if self._stop.is_set():
                break
            volume[sym] = median_dollar_volume(sym) or 0.0
        return sorted(symbols, key=lambda s: -volume.get(s, 0.0))

    def _second_try(self) -> None:
        """The pass ended with many newest bars empty. Yahoo may have put them
        right meanwhile (2026-12-18: empty until about 01:25, the pass ended
        02:03), so try those tickers once more before judging the run."""
        if self._judge_through is None or self._stop.is_set() or self.gave_up:
            return
        health = summarize_last_bar_health(self._results, through=self._judge_through)
        if not health.is_suspect():
            return
        day = health.session
        empty = [r.symbol for r in self._results
                 if getattr(r, "status", None) == "ok" and r.last_bar_date == day
                 and r.last_bar_nan]
        self._emit_log(f"{len(empty):,} of {health.total:,} tickers came back without a "
                       f"price on {day.date()}: testing whether Yahoo has them now...")
        self._empty_day = day
        self.empty_left = self._most_traded_first(empty)
        self._fetch_empty()

    def _fetch_empty(self) -> bool:
        """Test a few of `empty_left`; when Yahoo has prices, fetch them all.
        Returns whether it had. Never writes a bar after the judged session,
        never overwrites a priced one, and leaves the run's own error list and
        verdict alone."""
        day, todo = self._empty_day, list(self.empty_left)
        sample = todo[:max(1, int(config.OHLCV_EMPTY_RETRY_PROBE))]
        keep = (self._through, self.overwrite, list(self._failed_tickers), self.gave_up)
        self._through, self.overwrite = self._judge_through, False
        try:
            before = len(self._results)
            self._download_pass(sample, label="Test")
            priced = sum(1 for r in self._results[before:] if _priced_on(r, day))
            ready = priced * 2 >= len(sample)
            if ready and not self._stop.is_set():
                rest = todo[len(sample):]
                self._emit_log(f"Yahoo has {day.date()} prices now ({priced} of {len(sample)} "
                               f"tested): fetching {len(rest):,} more ticker(s), the "
                               f"most-traded first...")
                self._download_pass(rest, label="Empty bars")
            elif not ready:
                self._emit_log(f"Yahoo still has no {day.date()} prices "
                               f"({priced} of {len(sample)} tested).")
        finally:
            self._through, self.overwrite, self._failed_tickers, self.gave_up = keep
        self._keep_latest_results()
        have = {r.symbol for r in self._results if _priced_on(r, day)}
        self.empty_left = [s for s in todo if s not in have]
        self._tried_again = max(self._tried_again, len(todo))
        self._now_priced += len(todo) - len(self.empty_left)
        return ready

    def _keep_latest_results(self) -> None:
        """One result a ticker: a second fetch that worked replaces the first in
        place, so the checks judge what is on disk, in the order of the run."""
        at: dict = {}
        out: list = []
        for r in self._results:
            sym = getattr(r, "symbol", None)
            if sym not in at:
                at[sym] = len(out)
                out.append(r)
            elif getattr(r, "status", None) == "ok":
                out[at[sym]] = r
        self._results = out

    def try_empty_again(self) -> bool:
        """A later try at the bars that were still empty (a scheduled refresh,
        every OHLCV_EMPTY_RETRY_EVERY_MIN). Returns whether any got a price;
        `waiting_for_prices` says whether another try is worth it."""
        if not self.empty_left or self._stop.is_set():
            self.waiting_for_prices = False
            return False
        before = self._now_priced
        if self._fetch_empty():
            health = self._report_last_bar_health()
            self._update_suspect_sessions(health)
            self.waiting_for_prices = bool(
                health is not None and health.is_suspect() and self.empty_left)
        return self._now_priced > before

    def _download_pass(self, to_update: list[str], *, force_start=None,
                       label: str = "OHLCV update") -> tuple[int, int]:
        """Run the batched, rate-limited download loop over ``to_update``.

        Shared by the ordinary incremental update and the deep refresh so both
        get the same batching, rate-limit backoff, progress reporting and
        failed-ticker capture. ``force_start`` is forwarded to download_one.
        """
        # Phase 3 I1: parallel download with shared rate limiter. Tickers
        # are processed in BATCH_SIZE chunks so rate-limit backoff can fire
        # between batches without cancelling the current one mid-flight.
        BATCH_SIZE = 200
        WORKERS = 6
        total = len(to_update)
        updated = 0
        errors = 0
        completed = 0
        counted_at = time.monotonic()
        max_retries = self.max_retries
        backoff_threshold = self.backoff_threshold
        backoff_wait_base = self.backoff_wait

        # v8.0.1: every ticker reports the state of its bar on each session a
        # previous run flagged, so `_finish` can confirm the repair (or not).
        try:
            self._watch_days = watched_session_days(load_suspect_sessions())
        except Exception as exc:      # a reminder list must never stop a run
            log.warning("suspect-session list not loaded: %s", exc)
            self._watch_days = ()
        watch = self._watch_days

        def _on_result(res):
            """Invoked from the as_completed loop for each finished ticker.
            Runs in the UpdateWorker thread (not a pool worker), so list
            mutation and signal emission are safe."""
            nonlocal updated, errors, completed, counted_at
            completed += 1
            self._results.append(res)
            if res.status == "ok":
                updated += 1
            elif res.status == "stopped":
                pass  # cancelled via stop_flag — don't count as error
            elif getattr(res, "history_kept", False):
                pass  # 9.7.1: cache kept on purpose, counted in `_finish`
            else:
                errors += 1
                self._failed_tickers.append(res.symbol)

            # 9.5.0: the count moves every second or so (it was every 200
            # tickers, ~100 s); the log line keeps its 200.
            now = time.monotonic()
            if completed % 200 == 0 or completed == total \
                    or now - counted_at >= PROGRESS_EVERY_SEC:
                counted_at = now
                self._emit_progress(completed, total)
            if completed % 200 == 0 or completed == total:
                self._emit_log(
                    f"{label}: {completed}/{total} "
                    f"({updated} ok, {errors} err)"
                )
                log.info("%s: %d/%d (%d ok, %d err)", label,
                         completed, total, updated, errors)

        batch_start = 0
        while batch_start < total:
            if self._stop.is_set():
                self._emit_log(f"{label} stopped at {completed}/{total}")
                break

            batch = to_update[batch_start:batch_start + BATCH_SIZE]
            batch_results = download_many(
                batch,
                max_workers=WORKERS,
                min_interval_sec=config.YFINANCE_PAUSE_SEC,
                progress_cb=_on_result,
                stop_flag=self._stop.is_set,
                force_start=force_start,
                overwrite=self.overwrite,
                watch_dates=watch,
                through=self._through,
            )
            batch_start += len(batch)

            # Rate-limit detection — if a batch had many failures, back off
            # before starting the next one.
            batch_errors = sum(1 for r in batch_results if r.status == "error")
            if (self._backoff_enabled_ref[0]
                    and batch_errors >= backoff_threshold
                    and batch_start < total
                    and not self._stop.is_set()):
                backoff_cleared = False
                for retry in range(1, max_retries + 1):
                    if self._stop.is_set():
                        break
                    wait = backoff_wait_base * retry
                    self._emit_log(
                        f"Rate limited ({batch_errors}/{len(batch)} errors "
                        f"in batch). Backing off {wait}s "
                        f"(retry {retry}/{max_retries})..."
                    )
                    log.warning("Rate limit detected, backing off %ds", wait)

                    # Event.wait() returns early if stop is set — more
                    # responsive than chunked time.sleep().
                    if self._stop.wait(timeout=wait):
                        break

                    # Probe with a single serial download to check if unblocked
                    probe_sym = to_update[batch_start]
                    try:
                        probe = download_one(
                            probe_sym,
                            force_start=force_start,
                            overwrite=self.overwrite,
                            watch_dates=watch,
                            through=self._through,
                        )
                        if probe.status == "ok":
                            # Kept with the rest so the probe ticker counts in
                            # the health checks and the anomaly report too.
                            self._results.append(probe)
                            updated += 1
                            completed += 1
                            batch_start += 1
                            self._emit_log("Rate limit cleared, resuming...")
                            log.info("Rate limit cleared after %ds backoff", wait)
                            backoff_cleared = True
                            break
                    except Exception:
                        pass

                if not backoff_cleared and not self._stop.is_set():
                    self._emit_log(
                        f"Rate limit persists after {max_retries} retries. "
                        f"Stopping update. Will retry remaining on next launch."
                    )
                    log.warning("Rate limit persists, stopping update")
                    # 9.7.0: not a finished update (see `gave_up`). It used to be
                    # stamped as one, so the next launch skipped what was left.
                    self.gave_up = True
                    break

        return updated, errors

    def _finish(self, updated: int, errors: int, *, try_again: bool = True) -> None:
        """End-of-run reporting shared by both update modes: the second try at
        empty newest bars (9.7.0), anomaly persistence, the null last-bar
        health check, the interior gap sweep, and the completion signal."""
        if try_again:
            try:
                self._second_try()
            except Exception as exc:  # a repair must never break the update
                log.warning("second try at the empty bars failed: %s", exc, exc_info=True)

        # Audit 2026-08-16 (F12): persist what `validate_ticker` found instead
        # of logging it at INFO and dropping it on the floor.
        try:
            written = write_anomaly_report(self._results)
            if written:
                self._emit_log(
                    f"OHLCV anomalies: {written} flagged — see "
                    f"{config.OHLCV_ANOMALIES_CSV_NAME}"
                )
        except Exception as exc:      # a report must never break the update
            log.warning("OHLCV anomaly report skipped: %s", exc)

        # Audit 2026-08-16 (F2): repair interior holes. Staleness above is
        # judged only by a file's LAST bar, so a ticker whose most recent bar
        # is current is never re-fetched however many sessions are missing from
        # the middle — and an incremental update could only repair the last few
        # days anyway. Bounded and ledger-guarded; see _repair_interior_gaps.
        gaps_fixed = 0
        if config.OHLCV_GAP_CHECK_ENABLED and not self._stop.is_set():
            try:
                gaps_fixed = self._repair_interior_gaps()
            except Exception as exc:
                log.warning("OHLCV gap sweep skipped: %s", exc, exc_info=True)
        # 9.7.2 (BUG-9.7.1-01): and the days before a file's first one.
        if config.OHLCV_HEAD_CHECK_ENABLED and not self._stop.is_set():
            try:
                self._complete_late_starts()
            except Exception as exc:
                log.warning("late-start check skipped: %s", exc, exc_info=True)

        overwritten = sum(
            getattr(r, "bars_overwritten", 0) or 0 for r in self._results
        )
        refused = sum(
            getattr(r, "null_bars_refused", 0) or 0 for r in self._results
        )
        refused_tickers = sum(
            1 for r in self._results
            if (getattr(r, "null_bars_refused", 0) or 0) > 0
        )
        nonpos = [getattr(r, "nonpositive_bars_refused", 0) or 0 for r in self._results]
        nonpos_bars, nonpos_tickers = sum(nonpos), sum(1 for n in nonpos if n > 0)
        late = [getattr(r, "future_bars_dropped", 0) or 0 for r in self._results]
        late_bars, late_tickers = sum(late), sum(1 for n in late if n > 0)
        kept = {r.symbol for r in self._results if getattr(r, "history_kept", False)}
        kept |= self._history_kept
        msg = (f"OHLCV update complete: {updated} updated, {errors} errors"
               + (f", {gaps_fixed} gap-repaired" if gaps_fixed else "")
               + (f", {overwritten:,} cached bar(s) overwritten"
                  if overwritten else "")
               + (f", {refused:,} null re-sent bar(s) refused across "
                  f"{refused_tickers:,} ticker(s) (cached prices kept)"
                  if refused else "")
               + (f", {nonpos_bars:,} bar(s) with a close <= 0 not written "
                  f"({nonpos_tickers:,} ticker(s))" if nonpos_bars else "")
               + (f", {late_bars:,} bar(s) dated after {self._through} not written "
                  f"({late_tickers:,} ticker(s))" if late_bars else "")
               + (f", {len(kept):,} ticker(s) kept their price history (Yahoo now sends only "
                  f"part of it: {', '.join(sorted(kept)[:8])}{', …' if len(kept) > 8 else ''})"
                  if kept else "")
               + (f", {self._now_priced:,} of {self._tried_again:,} empty bar(s) priced by a "
                  f"second fetch" if self._tried_again and try_again else ""))
        self._emit_log(msg)
        log.info(msg)

        health = self._report_last_bar_health()
        self._update_suspect_sessions(health)
        self.waiting_for_prices = bool(
            self.empty_left and not self._stop.is_set()
            and health is not None and health.is_suspect())

        self._emit_error_tickers(self._failed_tickers)
        self._emit_finished(updated, errors)

    def _report_last_bar_health(self):
        """Warn when this run wrote null-priced bars for most of the tickers
        that traded on the newest session (2026-08-29). Returns the
        `LastBarHealth` it judged (None when it could not judge), which
        `_update_suspect_sessions` uses to start watching a flagged session.

        `validate_ticker` already counted these NaNs, but only per ticker and
        only into a CSV — so the one number that mattered, "what fraction of
        this refresh came back unusable", was never computed and the 2026-08-28
        wipeout ran to completion reporting `0 errors`. Every download did
        succeed; what they returned was null.

        Reported over the tickers this run actually refreshed. A run that
        touches a small subset therefore says nothing about the rest of the
        store — the point is to catch a bad refresh AS IT HAPPENS, while the
        cached bars it just overwrote are still recoverable from the source.
        """
        try:
            # 9.6.0: never a session after the one the run aimed for (a stray
            # post-midnight ex-dividend row hid a 99%-null 2026-12-15).
            health = summarize_last_bar_health(self._results, through=self._judge_through)
        except Exception as exc:      # a report must never break the update
            log.warning("null last-bar check skipped: %s", exc)
            return None
        self.health = health
        if not health.total:
            return health

        session = (
            health.session.date() if hasattr(health.session, "date")
            else health.session
        )
        detail = (
            f"{health.null_count:,}/{health.total:,} "
            f"({health.pct:.1f}%) of tickers with a {session} bar have NULL "
            f"prices on it"
        )
        if health.burst_start is not None:
            detail += (
                f"; worst run of {config.OHLCV_NAN_BURST_WINDOW} consecutive "
                f"tickers {health.burst_pct:.0f}% null, starting at "
                f"{health.burst_start}"
            )
        if health.is_suspect():
            warning = (
                f"WARNING - SUSPECT OHLCV REFRESH: {detail}. "
                f"Every one of those tickers fails the price filters and "
                f"drops out of scans, and RS reads blank if a benchmark is "
                f"among them. The provider was serving an unsettled bar — "
                f"treat EVERY ticker's {session} bar as suspect, not only the "
                f"null ones (their Volume is typically understated too). Every "
                f"later OHLCV update - opening the app is one - fetches the empty "
                f"ones again and re-checks these bars; until they carry prices, a "
                f"reminder shows at each launch. Data > Deep OHLCV Refresh "
                f"re-requests the whole store."
            )
            self._emit_log(warning)
            log.warning(warning)
        else:
            # 9.6.0: emitted, not only logged - a refresh shows the update's
            # emitted lines and silences its INFO log (cli.py), so the refresh
            # log never carried this line.
            self._emit_log(f"Last-bar health: {detail}")
        return health

    def _update_suspect_sessions(self, health) -> None:
        """Record a newly flagged session and re-check the ones already
        flagged (v8.0.1) — see data_engine.update_suspect_sessions. Runs on
        stopped and partial runs too: the bookkeeping is per ticker, so a
        partial run can only ever clear the tickers it actually re-read."""
        try:
            sessions = load_suspect_sessions()
            updated, events = update_suspect_sessions(
                sessions, self._results, health, flagged_by=self.run_label,
            )
            if updated != sessions:
                save_suspect_sessions(updated)
        except Exception as exc:      # a report must never break the update
            log.warning("suspect-session re-check skipped: %s", exc,
                        exc_info=True)
            return
        for ev in events:
            line = format_session_check(ev)
            self._emit_log(line)
            if ev.kind == "rechecked" and not ev.resolved:
                log.warning(line)
            else:
                log.info(line)

    def _repair_interior_gaps(self) -> int:
        """Detect and rebuild tickers with holes inside their own date range.

        Runs AFTER the incremental pass so it judges freshly-updated files, and
        uses `rebuild_ticker` rather than `download_one`: the hole is in the
        middle, and an incremental update starts at `last_date - overlap`, so
        only a full re-pull can close it. `rebuild_ticker` moves the existing
        file aside and restores it on any failure, so a failed repair can never
        leave a ticker with no history at all.

        Every attempt is recorded — including ones that don't help — so a
        source-level hole (a real halt, or bars the provider lacks) is not
        rebuilt again on every launch for the rest of time.
        """
        sessions = reference_sessions()
        if sessions is None or len(sessions) == 0:
            log.info(
                "OHLCV gap sweep skipped — reference ticker %s is not cached "
                "yet (expected on a fresh install)",
                config.OHLCV_GAP_REFERENCE_TICKER,
            )
            return 0

        # Reuse the footers read during the staleness pass. Tickers rebuilt or
        # updated since then have a stale span, which at worst defers their
        # repair by one launch — never a wrong repair, and the alternative is
        # a second full sweep of the cache.
        gaps = find_interior_gaps(
            self.symbols, sessions=sessions,
            spans=getattr(self, "_spans", None),
        )
        if not gaps:
            log.info("OHLCV gap sweep: no interior holes found")
            return 0

        # v9.0.0: liquid names first (README open issue 7).
        todo = select_gap_rebuilds(gaps, liquidity=median_dollar_volume)
        held = len(gaps) - len(todo)
        self._emit_log(
            f"OHLCV gaps: {len(gaps)} ticker(s) have interior holes; "
            f"repairing {len(todo)} this run"
            + (f" ({held} bounded/recently-tried)" if held else "")
        )
        log.info("OHLCV gap sweep: %d holed, %d queued, %d held back",
                 len(gaps), len(todo), held)
        if not todo:
            return 0

        repaired = 0
        attempted: list[str] = []
        for i, sym in enumerate(todo, 1):
            if self._stop.is_set():
                log.info("OHLCV gap sweep stopped at %d/%d", i - 1, len(todo))
                break
            attempted.append(sym)
            try:
                res = rebuild_ticker(sym, through=self._through)
            except Exception as exc:
                log.debug("gap rebuild failed for %s: %s", sym, exc)
                continue
            if res.status == "ok":
                repaired += 1
            elif getattr(res, "history_kept", False):
                self._history_kept.add(sym)
            if i % 25 == 0 or i == len(todo):
                self._emit_log(
                    f"OHLCV gap repair: {i}/{len(todo)} ({repaired} rebuilt)")

        # Record every ticker we actually TRIED, whether or not the rebuild
        # closed the hole — an attempt that didn't help is precisely the case
        # the ledger exists to remember. Tickers we never reached (stop
        # requested) stay unrecorded so the next run picks them up.
        record_gap_attempts(attempted)
        if attempted:
            clear_ohlcv_cache()
        return repaired

    #: 9.7.2: Yahoo requests in a row that failed before the late-start check
    #: stops for the run (a rate limit, no network).
    HEAD_FAILS_IN_A_ROW = 5

    def _complete_late_starts(self) -> int:
        """Complete the price files of trading tickers that start too late
        (9.7.2, BUG-9.7.1-01). Yahoo first serves a renamed ticker under its
        new symbol with a few days and adds the old years later, and the gap
        sweep only looks between a file's first and last day, so such a file
        stayed short: 26 tickers that trade for $10,000+ a day were rebuilt by
        hand on 2026-12-19.

        Each ticker picked (`select_head_checks`) costs one request for the
        days before its first one. With `config.OHLCV_HEAD_MIN_DAYS` priced
        days there, it is rebuilt - and the rebuild kept only when no priced
        day went missing (`keeps_every_day`). Every ticker asked is recorded,
        so it is asked again only after `config.OHLCV_HEAD_RECHECK_DAYS`.
        Returns how many files were completed."""
        sessions = reference_sessions()
        if sessions is None or len(sessions) == 0:
            return 0
        late = find_late_starts(self.symbols, sessions=sessions,
                                spans=getattr(self, "_spans", None))
        if not late:
            return 0
        todo = select_head_checks(late, liquidity=median_dollar_volume,
                                  explained=ipo_explained(late))
        if not todo:
            log.info("late-start check: %d ticker(s) start late, all asked recently", len(late))
            return 0
        self._emit_log(
            f"Price histories that start late: {len(late):,} trading ticker(s); asking "
            f"Yahoo about the days before {len(todo):,} of them this run")
        asked: list[str] = []
        done: list[str] = []
        fails = 0
        for sym in todo:
            if self._stop.is_set():
                break
            try:
                n = head_days_available(sym, before=late[sym], since=sessions[0])
            except Exception as exc:                     # noqa: BLE001
                fails += 1
                log.debug("late-start check: %s not asked - %s", sym, exc)
                if fails >= self.HEAD_FAILS_IN_A_ROW:
                    log.warning("late-start check stopped: %d Yahoo requests in a row "
                                "failed (last: %s)", fails, exc)
                    break
                continue
            fails = 0
            asked.append(sym)
            if n < config.OHLCV_HEAD_MIN_DAYS:
                continue
            try:
                res = rebuild_ticker(sym, through=self._through,
                                     accept=keeps_every_day(config.OHLCV_HEAD_MIN_DAYS))
            except Exception as exc:                     # noqa: BLE001
                log.debug("late-start rebuild failed for %s: %s", sym, exc)
                continue
            if res.status == "ok":
                done.append(sym)
        record_gap_attempts(asked, path=_head_checks_path())
        if done:
            clear_ohlcv_cache()
        msg = (f"Price histories that start late: {len(asked):,} asked, {len(done):,} "
               f"completed" + (f" ({', '.join(done[:10])}{', ...' if len(done) > 10 else ''})"
                               if done else ""))
        self._emit_log(msg)
        log.info(msg)
        return len(done)


def _priced_on(result, day) -> bool:
    """Did this fetch leave the ticker with a price on `day`?"""
    return (getattr(result, "status", None) == "ok"
            and getattr(result, "last_bar_date", None) == day
            and not getattr(result, "last_bar_nan", False))


@dataclass
class UpdateResult:
    updated: int = 0
    errors: int = 0
    failed_tickers: list = field(default_factory=list)
    stopped: bool = False
    crashed: bool = False
    gave_up: bool = False            # a rate limit ended it early (9.7.0)
    lines: list = field(default_factory=list)


class OhlcvUpdate(OhlcvUpdater):
    """`OhlcvUpdater` without Qt: the command line's `refresh ohlcv` and the
    daily refresh. `on_log(msg)` / `on_progress(done, total)` are optional
    callbacks; `run()` returns an `UpdateResult`. Stop with `request_stop()`
    (or share a `threading.Event` through `stop_event`)."""

    def __init__(self, symbols: list[str], *,
                 on_log: Optional[Callable[[str], None]] = None,
                 on_progress: Optional[Callable[[int, int], None]] = None,
                 stop_event: Optional[threading.Event] = None, **kwargs):
        self._setup_update(symbols, **kwargs)
        if stop_event is not None:
            self._stop = stop_event
        self._on_log = on_log
        self._on_progress = on_progress
        self.result = UpdateResult()

    def _emit_progress(self, done: int, total: int) -> None:
        if self._on_progress:
            self._on_progress(done, total)

    def _emit_log(self, msg: str) -> None:
        self.result.lines.append(msg)
        if self._on_log:
            self._on_log(msg)

    def _emit_error_tickers(self, tickers: list) -> None:
        self.result.failed_tickers = list(tickers)

    def _emit_finished(self, updated: int, errors: int) -> None:
        self.result.updated, self.result.errors = int(updated), int(errors)

    def run(self) -> UpdateResult:
        self._run_update()
        self.result.stopped = self._stop.is_set()
        self.result.crashed = self.crashed
        self.result.gave_up = self.gave_up
        return self.result
