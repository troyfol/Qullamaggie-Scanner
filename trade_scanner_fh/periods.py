"""A scan over one or more periods, Qt-free (v9.0.0, Phase 8).

Everything a scan needs beyond the filter panel, moved out of the GUI so the
headless run spec / CLI and the GUI run literally the same code:

* `labeled_timeframes` — the periods a run covers (MainWindow
  `_scan_timeframes`): the ticked 1D / 1W / 1M / 3M / 6M windows smallest
  first, a Custom range last, the date pickers' window when nothing is
  ticked, or the Sequenced Run chunks newest first.
* `latest_data_date` — the newest bar in the cache (MainWindow
  `_latest_data_date`).
* `filtered_symbols` — the universe pre-filters (MainWindow
  `_filtered_symbols`): reference tickers, the greylist, ETF / ADR, IPO mode.
* `run_periods` — the per-period loop `ScanWorker.run` ran: one shared
  `ScanContext`, `run_scan` per period, results sorted (by Rank when scored),
  the Keep-top-N pools kept, and Omit earlier-period hits.
"""
from __future__ import annotations

import logging
import traceback
from dataclasses import dataclass, field
from datetime import date, timedelta
from typing import Callable, Iterable, Optional

import pandas as pd

from . import config, scoring
from .scanner import ScanParams, build_scan_context, chunk_periods, run_scan

log = logging.getLogger("scanner.periods")

# The toolbar's fixed windows: label -> calendar days back from End.
TIMEFRAMES = {"1D": 1, "1W": 7, "1M": 30, "3M": 90, "6M": 180}
DAY_LABELS = {d: lbl for lbl, d in TIMEFRAMES.items()}
SEQUENCE_UNITS = ("days", "weeks", "months")


class NoPeriods(ValueError):
    """The timeframe settings cannot produce a run."""


def window_start(end: date, days: int) -> date:
    """Start date for a `days`-calendar-day lookback ending on `end`,
    floored to the most recent trading session. A raw calendar-day start
    collapses to a single-bar window for short lookbacks on a Monday or
    post-holiday End (e.g. 1D: End=Mon -> Sun; Fri is excluded), which
    scanner's `len(window) < 2` guard rejects for EVERY ticker — an empty
    scan. Flooring to a real trading day (weekend- AND holiday-aware)
    guarantees the window spans >= 2 trading bars. No-op for 1W+ unless the
    start itself lands on a non-trading day."""
    return config.most_recent_trading_day(end - timedelta(days=days))


def labeled_timeframes(*, start: date, end: date, timeframe_days: Iterable[int],
                       custom_range: bool, sequenced_cfg=None,
                       lookback_days: Optional[int] = None) -> list:
    """``[(label, start, end)]`` for a run. `sequenced_cfg` is
    ``(start, end, n, unit)`` when Sequenced Run is on, else None; it takes
    priority over every other setting. Raises NoPeriods when a Sequenced Run
    produces no chunks.

    `lookback_days` (9.3.0, a run spec's `window.lookback_days`): one more
    window, the N calendar days ending at End, counted exactly as the fixed
    timeframes are (1M = 30 days), labelled "ND" and placed after them."""
    labeled: list = []
    if sequenced_cfg is not None:
        seq_start, seq_end, chunk_n, unit = sequenced_cfg
        chunks = chunk_periods(seq_start, seq_end, chunk_n, unit)
        if not chunks:
            raise NoPeriods("Sequenced Run produced no chunks. Check the date "
                            "range and chunk size, then try again.")
        for s, e in chunks:
            labeled.append((f"{s.isoformat()} → {e.isoformat()}", s, e))
        return labeled
    # Smallest -> longest so the most proximal timeframe runs (and displays)
    # first; the Custom range is always last so its hits don't pre-empt the
    # standard periods when the intra-run omit filter is on.
    for days in sorted(set(int(d) for d in timeframe_days)):
        labeled.append((DAY_LABELS.get(days, f"{days}D"),
                        window_start(end, days), end))
    if lookback_days:
        labeled.append((f"{int(lookback_days)}D", window_start(end, int(lookback_days)), end))
    if custom_range:
        labeled.append((f"Custom {start} → {end}", start, end))
    # Nothing ticked -> one scan over the date pickers' window.
    if not labeled:
        labeled.append((f"{start} → {end}", start, end))
    return labeled


def latest_data_date(symbols, load_ohlcv: Optional[Callable] = None) -> date:
    """Most recent bar date across the cache — the 'latest trading day' the
    quick-range buttons, the launch default and a preset load anchor End to.
    Sampled: all actively traded tickers share the calendar, so the max over
    a strided sample of 30 (hitting liquid names, not just the
    alphabetically-first thin ones) is the latest date. Falls back to the
    market calendar when nothing is cached."""
    if load_ohlcv is None:
        from .data_engine import load_ohlcv
    best = None
    syms = list(symbols or [])
    if syms:
        step = max(1, len(syms) // 30)
        for s in syms[::step][:30]:
            try:
                df = load_ohlcv(s)
            except Exception:
                continue
            if df is not None and len(df):
                try:
                    d = pd.Timestamp(df.index.max()).date()
                except Exception:
                    continue
                if best is None or d > best:
                    best = d
    if best is None:
        try:
            best = config.last_market_close().date()
        except Exception:
            best = date.today()
    return best


def filtered_symbols(symbols, universe_df, *, greylist=(), include_etf: bool,
                     include_adr: bool, ipo_max_days: Optional[int] = None,
                     row_count: Optional[Callable] = None) -> list:
    """The universe pre-filters, in the GUI's order: reference tickers out,
    the greylist (scan-only), ETFs / ADRs unless included, and IPO mode
    (`ipo_max_days` set: keep tickers with at most that many bars).
    `row_count(symbol)` -> bars or None (default: the parquet's metadata)."""
    ref_set = set(config.REFERENCE_TICKERS)
    syms = [s for s in symbols if s not in ref_set]
    greylist = set(greylist or ())
    if greylist:
        before = len(syms)
        syms = [s for s in syms if s not in greylist]
        removed = before - len(syms)
        if removed:
            log.info("Greylist filter: omitted %d tickers from this scan", removed)
    if universe_df is not None:
        df = universe_df
        if not include_etf:
            etf = set(df.loc[df["etf"].fillna(False).astype(bool), "symbol"])
            syms = [s for s in syms if s not in etf]
        if not include_adr:
            adr = set(df.loc[df["adr"].fillna(False).astype(bool), "symbol"])
            syms = [s for s in syms if s not in adr]
    if ipo_max_days is not None:
        count = row_count if row_count is not None else parquet_row_count
        kept = []
        for s in syms:
            rc = count(s)
            if rc is not None and rc <= ipo_max_days:
                kept.append(s)
        syms = kept
    return syms


def parquet_row_count(symbol: str) -> Optional[int]:
    """Bars in a ticker's OHLCV parquet (metadata only), None if unreadable."""
    import pyarrow.parquet as pq_reader
    try:
        return pq_reader.read_metadata(
            str(config.PARQUET_DIR / f"{symbol}.parquet")).num_rows
    except Exception:
        return None


def load_greylist(path=None) -> set:
    """The scan-only greylist (one comma-separated line). Empty on a missing,
    locked or unreadable file — the same rule as the GUI's loader."""
    from .tickers import normalize_ticker
    p = path if path is not None else config.DATA_DIR / "greylist.txt"
    try:
        if p.exists():
            text = p.read_text(encoding="utf-8").strip()
            return {normalize_ticker(t) for t in text.split(",") if t.strip()}
    except Exception as exc:
        log.warning("Failed to load greylist: %s", exc)
    return set()


@dataclass
class PeriodsResult:
    """What a multi-period run produced (was `WorkerScanResult`, which the
    GUI still names it).

    Per-period DataFrames are kept separately rather than merged/deduped —
    the GUI's timeframe selector picks one to display, and an export can
    write each as its own sheet.
    """
    period_results: dict = field(default_factory=dict)
    period_order: list = field(default_factory=list)
    errors: list = field(default_factory=list)
    elapsed_sec: float = 0.0
    sequenced: bool = False
    # Lookup mode (v8.0.1): this run was a lookup, and per period what
    # happened to each requested ticker (`ScanResult.outcomes`).
    lookup: bool = False
    period_outcomes: dict = field(default_factory=dict)
    # v9.0.0 (Phase 7): per period, the scored survivors before "Score: keep
    # top N" (only for periods where the cut removed rows). The Score…
    # dialog re-scores from these without re-scanning.
    period_pools: dict = field(default_factory=dict)
    # v9.0.0 (Phase 8): per period, what the run report needs from its
    # ScanResult — funnel ``[(stage, passed, before)]``, notes, errors and
    # elapsed seconds — without holding a second copy of its rows.
    period_reports: dict = field(default_factory=dict)

    def total_unique_symbols(self) -> set:
        """Union of `symbol` across every period's DataFrame."""
        seen: set = set()
        for df in self.period_results.values():
            if df is not None and not df.empty and "symbol" in df.columns:
                seen.update(df["symbol"].tolist())
        return seen


def run_periods(symbols, params_list, *, sequenced: bool = False,
                omit_intra_run: bool = False, lookup: bool = False,
                progress: Optional[Callable] = None,
                say: Optional[Callable] = None,
                should_stop: Optional[Callable] = None,
                context=None) -> PeriodsResult:
    """Run `run_scan` for each ``(label, ScanParams)`` in `params_list`.

    `progress(done, total, text)` per ticker, `say(line)` for the log
    lines, `should_stop()` polled between periods and inside `run_scan`.
    With `omit_intra_run`, tickers that pass an earlier period are dropped
    before the later ones scan (the caller orders `params_list` so the
    "first claim" period is first). A crash mid-run is caught: the periods
    finished so far are returned with the error recorded.

    `context` (v9.0.0, Phase 9): a `ScanContext` the caller already built
    for these params — the backtest scans one variant at many dates and
    builds it once per run. None builds one here, as before."""
    say = say or (lambda _line: None)
    stop = should_stop or (lambda: False)
    symbols = list(symbols)
    res = PeriodsResult(sequenced=sequenced, lookup=lookup)
    n = len(params_list)
    working = list(symbols)

    # Audit 2026-08-12 (EFF-3): build the run-wide lookups ONCE (a sequenced
    # run can be 30 periods). Flags are OR-ed across params_list inside the
    # builder, so one context serves every period. A failure here must not
    # abort the scan: run_scan falls back to building its own.
    scan_context = context
    if scan_context is None:
        try:
            scan_context = build_scan_context([p for _lbl, p in params_list])
        except Exception as exc:
            log.warning("Scan context build failed (%s) — each timeframe will "
                        "build its own", exc)

    try:
        for idx, (label, params) in enumerate(params_list, 1):
            if stop():
                break
            say(f"Timeframe [{idx}/{n}] {label}")
            if omit_intra_run and idx > 1:
                stripped = len(symbols) - len(working)
                if stripped > 0:
                    say(f"  Intra-run filter: scanning {len(working)} of "
                        f"{len(symbols)} tickers ({stripped} hit earlier period(s))")
                if not working:
                    say("  All tickers were claimed by earlier periods — "
                        "skipping this timeframe.")
                    res.period_results[label] = pd.DataFrame()
                    res.period_order.append(label)
                    res.period_outcomes[label] = {}
                    continue

            def cb(done, total, sym, _lbl=label):
                if progress is not None:
                    progress(done, total, f"{_lbl}  {sym}")

            # Phase 4 R2: the cancel token lets run_scan stop inside its
            # per-ticker loop, not just between periods.
            result = run_scan(working, params, progress_cb=cb,
                              cancel_token=stop, context=scan_context,
                              lookup=lookup)
            res.elapsed_sec += result.elapsed_sec
            res.errors.extend(result.errors)
            res.period_outcomes[label] = dict(getattr(result, "outcomes", {}) or {})
            res.period_reports[label] = {
                "funnel": [(st.name, st.passed, st.total_before)
                           for st in result.funnel],
                "notes": list(result.notes),
                "errors": list(result.errors),
                "elapsed": result.elapsed_sec,
            }

            df = result.results_df
            if df is None:
                df = pd.DataFrame()
            # Sorted by % Gain descending so a period is useful the moment it
            # is picked — and, when scored (v9.0.0), by Rank (ties in % Gain
            # order). Unscored: exactly as before.
            if not df.empty and "pct_gain" in df.columns:
                df = scoring.sort_results(df)
            pool = getattr(result, "score_pool", None)
            if pool is not None:
                res.period_pools[label] = scoring.sort_results(pool)
            res.period_results[label] = df
            res.period_order.append(label)

            # Intra-run omission: this period's hits cannot reappear later.
            if omit_intra_run and not df.empty and "symbol" in df.columns:
                hits = set(df["symbol"].tolist())
                if hits:
                    working = [s for s in working if s not in hits]
    except Exception as exc:
        log.error("Scan crashed: %s", exc, exc_info=True)
        say(f"Scan error: {exc} — partial results may be available.")
        res.errors.append({"symbol": "<scan>", "error": str(exc),
                           "traceback": traceback.format_exc()})
    return res


def params_for(rows, start: date, end: date, *, earnings_dates_only=False,
               earnings_data_only=False, match_color_tolerance_days=1,
               score_config=None) -> ScanParams:
    """ScanParams for one period from panel rows (`IndicatorPanel.
    build_scan_params` over `panel_state` rows)."""
    from . import panel_state
    return ScanParams(
        start_date=start, end_date=end,
        earnings_dates_only=earnings_dates_only,
        earnings_data_only=earnings_data_only,
        match_color_tolerance_days=int(match_color_tolerance_days),
        score_config=dict(score_config or {}),
        **panel_state.scan_kwargs(rows),
    )
