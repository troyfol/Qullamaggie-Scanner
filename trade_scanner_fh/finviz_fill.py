"""finviz_fill.py — bulk / gap / spot fills against finviz.

The single source of writes for ``source=finviz`` rows in
``earnings_history.parquet``. Finviz is the TOP-priority per-quarter
earnings source (finviz > zacks > finnhub) — adjusted / non-GAAP EPS
that matches Zacks ~98% to the penny, with finer revenue precision and
real announcement dates + times.

Per-ticker pull pattern
-----------------------
ONE scrape per ticker: ``finviz_client.fetch_earnings`` returns the
``earningsData`` array from the ``ty=ea`` page. We keep the rows that
have an actual (``epsActual`` + ``earningsDate``) — finviz also returns
forward analyst-estimate rows for upcoming quarters which we drop — and
map the adjusted fields into the canonical schema. Surprise is derived
(``actual − estimate``) like the other sources.

Resilience
----------
* Per-flush checkpoint at ``config.FINVIZ_BULK_CHECKPOINT`` for resume.
* Per-ticker failure classification: ``empty`` (no earningsData — ETF /
  fund / brand-new) routes to the finviz blacklist and does NOT count
  toward the block streak; real failures (``rate_limited`` / ``blocked``
  / ``server`` / ``network``) do.
* After ``config.FINVIZ_CONSEC_BLOCK_LIMIT`` consecutive real failures:
  pause with exponential backoff, then rewind to the first ticker in the
  failure window. After ``config.FINVIZ_MAX_BLOCKS_PER_RUN`` blocks,
  invoke the on-block callback (stop / continue).

Pacing
------
Deliberately slow (``config.FINVIZ_MIN_INTERVAL_SEC`` ± jitter, enforced
by ``finviz_client._limiter``) so a full bulk runs safely overnight
without tripping finviz's throttle. Callers MUST pre-union the universe
OHLCV blacklist + ETF/ADR auto-skip into ``blacklist`` so funds never
cost a request — the GUI's ``_combined_finviz_skip_set`` does this.

5-year cap
----------
Same ``config.EARNINGS_HISTORY_YEARS`` cutoff as the other sources so
dedup (finviz > zacks > finnhub) sees identical date ranges.
"""
from __future__ import annotations

import logging
import math
import sys
from dataclasses import dataclass, field
from datetime import datetime
from typing import Optional

import pandas as pd

from . import config
from . import earnings_raw
from . import fill_framework
from . import finviz_client

log = logging.getLogger("scanner.finviz_fill")


# ──────────────────────────────────────────────────────────────────────
# Schema mapping: one earningsData entry → earnings_history row dict
# ──────────────────────────────────────────────────────────────────────

def _report_time_from_hour(hour: Optional[int]) -> str:
    """Map a finviz earningsDate hour to the report_time bucket.
    >=16:00 → after-market-close; <12:00 → before-market-open; else
    Unknown. Midnight (00:00) means finviz had no time → Unknown."""
    if hour is None:
        return "Unknown"
    if hour >= 16:
        return "Close"
    if 0 < hour < 12:
        return "Open"
    return "Unknown"


def _to_float(v) -> Optional[float]:
    if v is None:
        return None
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    # Reject inf / nan so a malformed upstream value can't write a non-finite
    # EPS/revenue into the parquet (audit: parsers accepted inf).
    if not math.isfinite(f):
        return None
    return f


def _record_to_history_dict(
    entry: dict,
    *,
    queried_symbol: str,
    cutoff: pd.Timestamp,
    now: datetime,
) -> Optional[dict]:
    """Translate one finviz ``earningsData`` entry into the canonical
    earnings_history row. Returns None when the entry is a forward
    estimate (no ``epsActual`` / ``earningsDate``), malformed, or its
    period predates the 5-year cap.

    Uses the ADJUSTED fields (``epsActual`` / ``epsEstimate`` /
    ``salesActual`` / ``salesEstimate``); the GAAP ``*Reported*`` fields
    are ignored so the row stays on the same adjusted basis as Zacks /
    Finnhub.
    """
    sym = (queried_symbol or "").upper().strip()
    if not sym or not isinstance(entry, dict):
        return None

    eps_actual = _to_float(entry.get("epsActual"))
    sales_actual = _to_float(entry.get("salesActual"))
    earnings_date = entry.get("earningsDate")
    fiscal_end = entry.get("fiscalEndDate")
    # Past quarters only: must carry at least one ACTUAL, plus a real report
    # date and fiscal period.
    #
    # Audit 2026-08-16: this required an EPS specifically, which discarded
    # revenue-only quarters — real reported revenue the source had already
    # handed us. INT-7's concern was PLACEHOLDER rows (a scheduled quarter with
    # no data at all) claiming a slot and suppressing the gap fill that would
    # replace them; a row carrying revenue is not that. The safety property
    # still holds because `find_smart_refresh_candidates` keys coverage on
    # `reported_eps` — a revenue-only row is not counted as "captured", so it
    # cannot suppress its own repair. `verify_integrity` check #14 already
    # requires BOTH EPS and revenue to be null before calling a row a
    # placeholder, so ingest and integrity now agree instead of contradicting.
    if (eps_actual is None and sales_actual is None) or not earnings_date \
            or not fiscal_end:
        return None

    period_ts = pd.to_datetime(fiscal_end, errors="coerce")
    if pd.isna(period_ts):
        return None
    # Normalize to day-1 of the fiscal-quarter-end month (cross-source key).
    period_ending = period_ts.replace(day=1)
    if period_ending < cutoff:
        return None

    report_dt = pd.to_datetime(earnings_date, errors="coerce")
    if pd.isna(report_dt):
        return None
    report_time = _report_time_from_hour(int(report_dt.hour))
    report_date = report_dt.normalize()

    # PAST quarters only, tested on the date rather than inferred from which
    # field happens to be populated.
    #
    # Audit 2026-08-16: forward analyst-estimate rows used to be excluded as a
    # side effect of requiring `epsActual`. Now that a revenue-only row is a
    # legitimate row, that side effect is gone — a forward entry carrying a
    # `salesActual` would be written as though the quarter had reported. Test
    # the announcement date instead, which is what "past quarter" actually
    # means, and which also stops us manufacturing exactly the rows
    # `verify_integrity` check #12 exists to flag (a future report_date on a
    # row that already has an actual).
    if report_date > pd.Timestamp(now).normalize():
        return None

    eps_est = _to_float(entry.get("epsEstimate"))
    surprise_eps = None
    surprise_eps_pct = None
    if eps_actual is not None and eps_est is not None:
        surprise_eps = eps_actual - eps_est
        if abs(eps_est) > 0:
            surprise_eps_pct = surprise_eps / abs(eps_est) * 100.0

    sales_est = _to_float(entry.get("salesEstimate"))
    surprise_rev = None
    surprise_rev_pct = None
    if sales_actual is not None and sales_est is not None:
        surprise_rev = sales_actual - sales_est
        if abs(sales_est) > 0:
            surprise_rev_pct = surprise_rev / abs(sales_est) * 100.0

    return {
        "ticker": sym,
        "period_ending": period_ending,
        "report_date": report_date,
        "report_time": report_time,
        "estimated_eps": eps_est,
        "reported_eps": eps_actual,
        "surprise_eps": surprise_eps,
        "surprise_eps_pct": surprise_eps_pct,
        "estimated_rev": sales_est,
        "reported_rev": sales_actual,
        "surprise_rev": surprise_rev,
        "surprise_rev_pct": surprise_rev_pct,
        "source": "finviz",
        "updated_at": now,
        "report_date_proxy": False,  # finviz gives real announcement dates
    }


def _next_date_from_entries(entries, today: pd.Timestamp) -> Optional[pd.Timestamp]:
    """Nearest FUTURE ``earningsDate`` across the finviz earningsData
    entries — finviz's next scheduled report date. It rides on a
    forward/analyst-estimate row (no ``epsActual``) that
    ``_record_to_history_dict`` deliberately drops, so it would otherwise
    be lost. Returned so the fill can route it to earnings_dates as
    finviz's ``next_earnings`` contribution WITHOUT polluting the
    per-quarter history with a future NaN-actual row. ``None`` when finviz
    lists no upcoming date (its forward horizon is near-term only)."""
    best: Optional[pd.Timestamp] = None
    for e in (entries or []):
        if not isinstance(e, dict):
            continue
        ed = pd.to_datetime(e.get("earningsDate"), errors="coerce")
        if pd.isna(ed):
            continue
        ed = ed.normalize()
        if ed > today and (best is None or ed < best):
            best = ed
    return best


# ──────────────────────────────────────────────────────────────────────
# Per-ticker fetcher
# ──────────────────────────────────────────────────────────────────────

@dataclass
class _FetchResult:
    """Result of one per-ticker finviz scrape."""
    rows: list[dict] = field(default_factory=list)
    raw_records: list[dict] = field(default_factory=list)
    failure: Optional[str] = None
    is_empty: bool = False   # True when finviz has no earningsData for the ticker
    # Nearest future earningsDate (finviz's next scheduled report), routed
    # to earnings_dates as finviz's next_earnings. None when none upcoming.
    next_date: Optional[pd.Timestamp] = None
    # v7.0.0: attribute grid scavenged from the same page, already stamped
    # with symbol + fetched_at. None when the page carried no grid (a block
    # page or a 404). Independent of `rows` — an ETF yields a snapshot and no
    # earnings.
    snapshot: Optional[dict] = None
    # v9.0.0 (Phase 5): rows in the ticker's estimate-revisions file after
    # this fetch's history was merged in; None when the page carried no
    # `earningsRevisionsData` (not a failure) or the write did not happen.
    revisions_rows: Optional[int] = None
    # 10.0.0: finviz's definitive "no such ticker" page (`is_empty` is then
    # set too; an ETF's page is empty without this).
    not_found: bool = False


def _fetch_one_ticker(
    symbol: str,
    *,
    cutoff: pd.Timestamp,
    now: datetime,
) -> _FetchResult:
    """Scrape one ticker and assemble consumer + raw rows. Never raises."""
    out = _FetchResult()
    sym = (symbol or "").upper().strip()
    if not sym:
        out.failure = "invalid"
        return out

    data = finviz_client.fetch_earnings(sym)

    # Free snapshot scavenge (v7.0.0). The `ty=ea` page carries the full
    # attribute grid, so every earnings request yields one at no extra cost.
    #
    # Harvested BEFORE the earnings result is inspected and stored even when
    # the earnings side came back empty: an ETF has no earningsData at all but
    # does have Beta, Volatility and performance figures worth keeping. Tying
    # the snapshot to earnings success would throw those away.
    #
    # Fully isolated — a snapshot failure must never change what the earnings
    # fill reports, which is the job this function exists to do.
    try:
        _snap = finviz_client.last_snapshot()
        if _snap:
            from . import finviz_snapshot as _fvs
            _snap = dict(_snap)
            _snap[_fvs.SYMBOL_COL] = sym
            _snap[_fvs.FETCHED_COL] = pd.Timestamp.now(tz="UTC")
            out.snapshot = _snap
            # Buffered, not written: merge_rows rewrites the whole parquet,
            # and this runs once per ticker across a ~10k universe.
            _fvs.queue_row(_snap)
    except Exception as exc:
        log.debug("finviz snapshot harvest failed for %s: %s", sym, exc)

    # v9.0.0 (Phase 11): the sector and industry ride on the same page's
    # header. Buffered into their own store (sector_industry.parquet, never
    # the snapshot store); isolated like the snapshot.
    try:
        _cats = finviz_client.last_categories()
        if _cats is not None:                  # {} records a checked marker
            from . import sector_industry as _si
            _si.queue(sym, _cats)
    except Exception as exc:
        log.debug("finviz sector/industry harvest failed for %s: %s", sym, exc)

    # v9.0.0 (Phase 5): the consensus history rides on the same page. Stored
    # per ticker by every `ty=ea` fetch; isolated exactly like the snapshot —
    # it can never change what the earnings fill reports.
    if data is not None:
        out.revisions_rows = store_page_revisions(sym, data)

    if data is None:
        kind = finviz_client.last_failure_kind()
        if kind == finviz_client.FAIL_EMPTY:
            out.is_empty = True
            out.not_found = finviz_client.last_not_found()
        out.failure = kind
        return out
    if not data:
        # 200 with an empty earningsData array — covered but no rows.
        out.is_empty = True
        out.failure = finviz_client.FAIL_EMPTY
        return out

    for entry in data:
        if not isinstance(entry, dict):
            continue
        # Raw audit row — verbatim finviz fields (both bases + dates).
        out.raw_records.append({
            "symbol": sym,
            "fiscal_period": entry.get("fiscalPeriod"),
            "fiscal_end_date": entry.get("fiscalEndDate"),
            "earnings_date": entry.get("earningsDate"),
            "eps_actual": entry.get("epsActual"),
            "eps_estimate": entry.get("epsEstimate"),
            "eps_reported_actual": entry.get("epsReportedActual"),
            "eps_reported_estimate": entry.get("epsReportedEstimate"),
            "sales_actual": entry.get("salesActual"),
            "sales_estimate": entry.get("salesEstimate"),
        })
        row = _record_to_history_dict(
            entry, queried_symbol=sym, cutoff=cutoff, now=now,
        )
        if row is not None:
            out.rows.append(row)

    # Defensive in-ticker dedup: one row per period_ending (finviz
    # shouldn't repeat a fiscal quarter, but keep the latest report_date
    # if it ever does).
    if out.rows:
        seen: dict = {}
        for r in out.rows:
            p = r["period_ending"]
            prior = seen.get(p)
            if prior is None or r["report_date"] >= prior["report_date"]:
                seen[p] = r
        out.rows = list(seen.values())

    # finviz's next scheduled date (from a dropped forward row) → routed
    # to earnings_dates by the fill, never into per-quarter history.
    today = pd.Timestamp(now).normalize()
    out.next_date = _next_date_from_entries(data, today)
    if out.next_date is None:
        # v9.0.0 (README open issue 4): a thin or semi-annual ticker (MOB)
        # carries no forward row, so the entries give no next date. The page's
        # top-level `earningsDate` (finviz's nearest event) still can — but
        # only when it is in the future: when nothing is scheduled finviz puts
        # the most recent report there, which is not a next date.
        out.next_date = _next_date_from_top_level(
            finviz_client.last_earnings_date(), today)
    return out


def store_page_revisions(sym: str, earnings_data) -> Optional[int]:
    """Merge the last page's `earningsRevisionsData` into the ticker's
    revisions file (`revisions_store`). Returns the file's row count, or None
    when the page had no such array or the write failed. Never raises.

    Read from `finviz_client`'s per-fetch state, so call it right after
    `fetch_earnings` and before the next one."""
    try:
        rv = finviz_client.last_revisions()
        if rv is None:
            return None
        from . import revisions_store as rs
        records = rs.normalize_page(rv, earnings_data,
                                    finviz_client.last_annual_data())
        n = rs.save(sym, records)
        return n if n >= 0 else None
    except Exception as exc:
        log.warning("finviz revisions store failed for %s: %s", sym, exc)
        return None


def _next_date_from_top_level(value, today: pd.Timestamp) -> Optional[pd.Timestamp]:
    """The page's top-level `earningsDate`, normalised, when strictly after
    `today`; None otherwise (absent, unparseable, today or past)."""
    ed = pd.to_datetime(value, errors="coerce")
    if pd.isna(ed):
        return None
    ed = pd.Timestamp(ed).normalize()
    return ed if ed > today else None


# ──────────────────────────────────────────────────────────────────────
# Checkpoint persistence (resumable bulk runs) — shared impl in
# fill_framework; thin wrappers keep the module-level names that tests
# (and run_fill_loop's call-time hook resolution) rely on.
# ──────────────────────────────────────────────────────────────────────

_Checkpoint = fill_framework.Checkpoint


def _save_checkpoint(cp: _Checkpoint) -> None:
    fill_framework.save_checkpoint(config.FINVIZ_BULK_CHECKPOINT, cp, log)


def _load_checkpoint() -> Optional[_Checkpoint]:
    return fill_framework.load_checkpoint(config.FINVIZ_BULK_CHECKPOINT, log)


def _clear_checkpoint() -> None:
    fill_framework.clear_checkpoint(config.FINVIZ_BULK_CHECKPOINT, log)


# ──────────────────────────────────────────────────────────────────────
# Persistence — write to earnings_history.parquet (per-source replace)
# ──────────────────────────────────────────────────────────────────────

def _flush_pending_to_disk(
    pending: dict[str, list[dict]],
    *,
    is_final: bool = False,
) -> bool:
    """Merge ``pending`` (ticker → finviz rows) into
    earnings_history.parquet, replacing only the (ticker, source=finviz)
    rows for those tickers. Zacks / Finnhub rows are preserved.

    Returns False if the merge was deferred because the store was unreadable
    (audit 2026-08-12, INT-1); the caller must not advance the checkpoint."""
    return fill_framework.flush_pending_to_disk(
        pending, source="finviz", is_final=is_final,
    )


def _flush_next_dates_to_cache(
    next_pending: dict, now: datetime,
) -> bool:
    """Write finviz forward (next-earnings) dates into earnings_dates as
    ``source='finviz'`` rows (``last_earnings=NaT``, ``next_earnings=date``).
    The reconciler reads these as finviz's NEXT contribution while deriving
    finviz's LAST from the per-quarter history — so finviz's real scheduled
    next date augments nasdaq/yahoo coverage WITHOUT putting future
    NaN-actual rows in the per-quarter history.

    The caller MUST reconcile the affected tickers afterwards: a bare
    next-only row carries ``last=NaT`` until the reconcile rebuilds last
    from history. Mirrors ``nasdaq_fill``'s cache-write + reconcile.

    Returns True when there was nothing to write OR the write succeeded;
    False when the cache write raised — so the caller can KEEP the buffer
    and retry on the next flush rather than silently dropping the dates."""
    if not next_pending:
        return True
    from . import earnings_cache as ec
    rows = [{
        "ticker": t,
        "last_earnings": pd.NaT,
        "next_earnings": pd.Timestamp(d),
        "updated_at": now,
        "source": "finviz",
    } for t, d in next_pending.items()]
    try:
        existing = ec.load_earnings_cache()
        ec._merge_and_save(rows, existing, source="finviz")
        return True
    except Exception as exc:
        log.warning("Finviz next-date cache write failed: %s", exc)
        return False


def _finalize_fill(affected_tickers: list[str]) -> None:
    """End-of-fill: refresh YoY across the parquet + one reconcile."""
    fill_framework.finalize_fill(affected_tickers)
    try:                                   # v9.0.0 Phase 11: buffered sectors
        from . import sector_industry as _si
        _si.flush()
    except Exception as exc:
        log.debug("sector/industry flush at fill end failed: %s", exc)


# ──────────────────────────────────────────────────────────────────────
# Inner loop (shared by bulk / gap / spot)
# ──────────────────────────────────────────────────────────────────────

def _fill_via_finviz(
    tickers: list[str],
    blacklist: set[str],
    *,
    progress_cb=None,
    stop_flag: Optional[list[bool]] = None,
    flush_every: int = config.FILL_FLUSH_EVERY,
    label: str = "Finviz fill",
    on_block_callback=None,
    on_empty_identified=None,
    failed_cb=None,
    resume_from_checkpoint: bool = False,
    keep_place: bool = False,
) -> tuple[int, int]:
    """Common loop body for bulk / gap / spot finviz fills — delegates to
    ``fill_framework.run_fill_loop``, with finviz's next-date pipeline
    riding the after_fetch / persist_extra / after_finalize hooks.

    Args:
        tickers: ordered symbols to process. The caller MUST pre-union
            the universe OHLCV blacklist + ETF/ADR auto-skip + finviz
            blacklist into ``blacklist``; we re-apply defensively.
        on_block_callback: ``(consec_errors, blocks_so_far) -> "continue"|"stop"``.
        on_empty_identified: ``(symbol) -> None`` per ticker finviz
            doesn't cover (no earningsData) — caller adds to the finviz
            blacklist live.
        failed_cb: ``(symbol, kind) -> None`` per-ticker classification.

    Returns ``(filled_count, error_count)``.
    """
    today_ts = pd.Timestamp.today().normalize()
    cutoff = today_ts - pd.DateOffset(years=config.EARNINGS_HISTORY_YEARS)

    next_pending: dict[str, pd.Timestamp] = {}  # finviz next dates buffered for the next durable flush
    next_tickers: set[str] = set()              # cumulative — every ticker that got a next date (for the end reconcile)

    def _capture_next_date(sym, result):
        # Capture finviz's next scheduled date (rides on a dropped forward
        # row) for any successful fetch — buffered for the next durable
        # flush (persist_extra) and tracked cumulatively for the
        # end-of-run reconcile.
        if result.failure is None and result.next_date is not None:
            next_pending[sym] = result.next_date
            next_tickers.add(sym)

    def _persist_next_dates():
        # Durably write finviz next dates BEFORE the checkpoint advances, so
        # a ticker is never recorded as `completed` while its next date
        # lives only in memory (a hard crash + resume would skip it →
        # silent loss of its next_earnings). Clear the buffer only on a
        # successful write so a failed flush retries on the next persist.
        if _flush_next_dates_to_cache(next_pending, datetime.now()):
            next_pending.clear()

    def _reconcile_next_only(affected_total):
        # finviz next dates for tickers that yielded no NEW history row still
        # need a reconcile to fold their next_earnings into the dates row
        # (_finalize_fill only reconciles history-affected tickers). Use the
        # cumulative next_tickers set — next_pending was drained by the flushes.
        next_only = sorted(next_tickers - set(affected_total))
        if next_only:
            try:
                from . import earnings_reconcile  # lazy: cycle-safe
                earnings_reconcile.reconcile_earnings_dates(affected_tickers=next_only)
            except Exception as exc:
                log.warning("Reconcile of finviz next-only tickers failed: %s", exc)

    spec = fill_framework.FillSpec(
        module=sys.modules[__name__],   # hooks resolved through here at call time
        log=log,
        config_prefix="FINVIZ",
        fail_empty=finviz_client.FAIL_EMPTY,
        append_raw_rows=lambda rows, rid: earnings_raw.append_finviz_rows(rows, rid),
        raw_label="Finviz",
        warn_on_fetch_failure=True,
        neutral_failure_kinds=(finviz_client.FAIL_UNCLEAR,),
    )
    return fill_framework.run_fill_loop(
        spec, tickers, blacklist,
        fetch_kwargs={"cutoff": cutoff},
        progress_cb=progress_cb, stop_flag=stop_flag,
        flush_every=flush_every, label=label,
        on_block_callback=on_block_callback,
        on_empty_identified=on_empty_identified,
        failed_cb=failed_cb,
        resume_from_checkpoint=resume_from_checkpoint, keep_place=keep_place,
        after_fetch=_capture_next_date,
        persist_extra=_persist_next_dates,
        after_finalize=_reconcile_next_only,
    )


# ──────────────────────────────────────────────────────────────────────
# Public entrypoints
# ──────────────────────────────────────────────────────────────────────

def bulk_fill_finviz(
    universe_symbols: list[str],
    blacklist: set[str],
    *,
    progress_cb=None,
    stop_flag: Optional[list[bool]] = None,
    # See bulk_fill_finnhub: 100 (vs gap/spot 25) cuts the full-parquet
    # rewrite count ~4× over a multi-hour run; checkpoint/raw cover resume.
    flush_every: int = 100,
    on_block_callback=None,
    on_empty_identified=None,
    failed_cb=None,
    resume_from_checkpoint: bool = True,
) -> tuple[int, int]:
    """Iterate the universe and scrape finviz earnings for each ticker.
    One request per ticker at the deliberately-slow finviz pace — a
    ~10k-ticker (ex-ETF/ADR) universe runs ~11 hours, intended for an
    overnight run. Resumes from checkpoint by default.

    ``blacklist`` MUST already include the universe OHLCV blacklist +
    ETF/ADR auto-skip + finviz blacklist (the GUI assembles this)."""
    return _fill_via_finviz(
        universe_symbols, blacklist,
        progress_cb=progress_cb, stop_flag=stop_flag,
        flush_every=flush_every,
        label="Finviz bulk fill",
        on_block_callback=on_block_callback,
        on_empty_identified=on_empty_identified,
        failed_cb=failed_cb,
        resume_from_checkpoint=resume_from_checkpoint,
        keep_place=True,
    )


def gap_fill_finviz(
    gap_tickers: list[str],
    blacklist: set[str],
    *,
    progress_cb=None,
    stop_flag: Optional[list[bool]] = None,
    flush_every: int = config.FILL_FLUSH_EVERY,
    on_block_callback=None,
    on_empty_identified=None,
    failed_cb=None,
) -> tuple[int, int]:
    """Iterate only ``gap_tickers`` (universe minus tickers already
    carrying any ``source=finviz`` row). Caller computes gaps via
    ``find_finviz_gap_tickers``."""
    return _fill_via_finviz(
        gap_tickers, blacklist,
        progress_cb=progress_cb, stop_flag=stop_flag,
        flush_every=flush_every,
        label="Finviz gap fill",
        on_block_callback=on_block_callback,
        on_empty_identified=on_empty_identified,
        failed_cb=failed_cb,
        resume_from_checkpoint=False,
    )


def spot_fill_finviz(
    symbol: str,
    blacklist: set[str],
    *,
    on_empty_identified=None,
) -> tuple[int, str]:
    """Fetch one ticker on demand. Returns ``(filled_count, status)``
    where status ∈ {"ok", "empty", "blacklisted", "invalid",
    "no_rows_in_window", FAIL_*}."""
    sym = (symbol or "").upper().strip()
    if not sym:
        return 0, "invalid"
    if sym in blacklist:
        return 0, "blacklisted"

    today_ts = pd.Timestamp.today().normalize()
    cutoff = today_ts - pd.DateOffset(years=config.EARNINGS_HISTORY_YEARS)
    now = datetime.now()

    result = _fetch_one_ticker(sym, cutoff=cutoff, now=now)
    if result.is_empty:
        if on_empty_identified is not None:
            try:
                on_empty_identified(sym)
            except Exception:
                pass
        return 0, "empty"
    if result.failure is not None:
        return 0, str(result.failure)
    # Capture finviz's next scheduled date (if any) regardless of whether
    # there were past rows to write — it routes to earnings_dates. Only
    # reconcile when the cache write actually succeeded.
    next_written = (
        result.next_date is not None
        and _flush_next_dates_to_cache({sym: result.next_date}, now)
    )
    if not result.rows:
        if next_written:
            try:
                from . import earnings_reconcile  # lazy: cycle-safe
                earnings_reconcile.reconcile_earnings_dates(affected_tickers=[sym])
            except Exception as exc:
                log.warning("Reconcile of finviz next-only spot failed: %s", exc)
        return 0, "no_rows_in_window"

    run_id = earnings_raw.new_run_id()
    # Audit 2026-08-16 (F9): `is_final=True` here was redundant — _finalize_fill
    # below already does the canonical (sorted + deduped) save. Passing it made
    # a ONE-TICKER lookup rewrite and re-sort the whole ~12 MB store twice and
    # rotate the rolling backup set twice, which is a large part of why three
    # backup slots only ever spanned a single session.
    _flush_pending_to_disk({sym: result.rows})
    if result.raw_records:
        try:
            earnings_raw.append_finviz_rows(result.raw_records, run_id)
        except Exception as exc:
            log.warning("Finviz raw-layer write failed: %s", exc)
    _finalize_fill([sym])
    return len(result.rows), "ok"


# ──────────────────────────────────────────────────────────────────────
# Helpers
# ──────────────────────────────────────────────────────────────────────

def find_finviz_gap_tickers(
    universe_symbols: list[str], blacklist: set[str],
) -> list[str]:
    """Return tickers in ``universe ∩ (not blacklist)`` whose
    ``source=finviz`` row count in earnings_history.parquet is 0."""
    return fill_framework.find_gap_tickers(
        universe_symbols, blacklist, source="finviz",
    )
