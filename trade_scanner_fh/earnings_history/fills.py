"""The Zacks fill (bulk / targeted / spot), its flush and finalize, and smart-refresh candidate selection.

Part of the `earnings_history` package (split from one module in v9.0.0;
every name is still importable as `earnings_history.<name>`).
"""
from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import datetime
from typing import Optional

import pandas as pd

from .. import config
from .. import earnings_raw
from ..zacks_scraper import FAIL_BLOCKED, FAIL_NETWORK

from .schema import COLUMNS, HISTORY_WRITE_LOCK
from .eps_flags import sanitize_eps_artifacts
from .merge import (
    carry_forward_foreign_values,
    coerce_value_dtypes,
    rows_superseded_by,
)
from .store import (
    history_read_failed,
    load_earnings_history,
    save_earnings_history,
)
from .analytics import compute_yoy_columns

log = logging.getLogger("scanner.earnings_history")


# ──────────────────────────────────────────────────────────────────────
# Earnings-dates reconciliation (Zacks-only — Phase 4 will supersede)
# ──────────────────────────────────────────────────────────────────────

def _update_earnings_dates_for_tickers(
    tickers: list[str], history_df: pd.DataFrame, *, today: Optional[pd.Timestamp] = None,
) -> None:
    """Backward-compat shim for the Phase 3 helper.

    Phase 4 added the full Zacks-primary + Yahoo-augmentation reconciler
    (earnings_reconcile.reconcile_earnings_dates). This thin shim
    delegates to it, passing the caller's in-memory history_df through
    so the reconciler doesn't need to round-trip through disk for callers
    that haven't saved yet (notably Phase 3 tests).
    """
    # Lazy import: earnings_reconcile imports this module, so a top-level
    # import would create a cycle.
    from .. import earnings_reconcile
    earnings_reconcile.reconcile_earnings_dates(
        affected_tickers=list(tickers),
        today=today,
        history_df=history_df,
    )


# ──────────────────────────────────────────────────────────────────────
# Bulk + targeted fills via Zacks
# ──────────────────────────────────────────────────────────────────────

def _as_three_arg_failed_cb(failed_cb):
    """Return ``failed_cb`` adapted to ``(symbol, kind, detail)``, or None.

    The fill loop learned to report a per-failure detail string ("HTTP 404",
    "ReadTimeout") alongside the coarse kind. Plenty of existing callers pass a
    two-argument callback, so the arity is resolved once here rather than by
    catching TypeError at each call — which would misread a TypeError thrown
    from inside a three-arg callback as an arity mismatch.

    Anything unintrospectable (a C callable, a mock) is assumed to take the
    new three-argument form and falls back to two on the first TypeError.
    """
    if failed_cb is None:
        return None
    import inspect
    try:
        params = inspect.signature(failed_cb).parameters.values()
    except (TypeError, ValueError):
        return failed_cb
    if any(p.kind is p.VAR_POSITIONAL for p in params):
        return failed_cb
    positional = sum(
        1 for p in params
        if p.kind in (p.POSITIONAL_ONLY, p.POSITIONAL_OR_KEYWORD)
    )
    if positional >= 3:
        return failed_cb
    return lambda sym, kind, _detail, _cb=failed_cb: _cb(sym, kind)


def _row_to_history_dict(row: dict, ticker: str, source: str, now: datetime) -> dict:
    """Convert one zacks_scraper row dict into an earnings_history row.

    Zacks always supplies real announcement dates so ``report_date_proxy``
    is False here. Finnhub-fed rows (Phase 2) will set this True when
    falling back to period_ending.
    """
    out = {
        "ticker": ticker,
        "source": source,
        "updated_at": now,
        "report_date_proxy": False,
    }
    for col in (
        "period_ending", "report_date", "report_time",
        "estimated_eps", "reported_eps", "surprise_eps", "surprise_eps_pct",
        "estimated_rev", "reported_rev", "surprise_rev", "surprise_rev_pct",
    ):
        out[col] = row.get(col)
    return out


def _flush_pending_to_disk(
    pending: dict[str, list[dict]],
    affected_tickers_total: Optional[list[str]] = None,
    *,
    is_final: bool = False,
    source: str = "zacks",
) -> bool:
    """Merge `pending` (ticker → list of row dicts) into the on-disk
    earnings_history.parquet — replacing only the **(ticker, source)**
    rows for tickers in `pending`. Phase 2 changed this from "replace
    by ticker" so Zacks and Finnhub rows for the same ticker can
    coexist on disk.

    Per audit H3, the per-flush reconcile of `earnings_dates.parquet`
    has been dropped. The ZacksFillWorker now runs a single reconcile
    after `_fill_via_zacks` exits (see `_finalize_fill`). Per-flush
    sorting is also skipped (audit L8); a single sorted save fires at
    end-of-fill via `is_final=True` here.

    Args:
        pending: ticker → list of row dicts to merge.
        affected_tickers_total: running list of every ticker touched
            across the fill (kept for caller bookkeeping; not used here).
        is_final: when True, sorts the on-disk parquet canonically.
        source: "zacks" (default — Zacks fill is the only caller in this
            module). The Finnhub fill in finnhub_fill.py has its own
            flush helper; both honor the (ticker, source) soft-PK.

    Returns True when the merge reached disk (or there was nothing to write),
    False when it was DEFERRED because the store existed but was unreadable
    (audit 2026-08-12, INT-1 — callers must not advance the checkpoint).
    """
    if not pending:
        return True

    # Serialize the load → merge → save cycle across all fill workers
    # (Zacks / Finnhub). Without this, two concurrent flushes
    # each load the same snapshot, each append their rows, and the
    # second writer wipes the first writer's appended rows. The lock
    # is re-entrant so callers that wrap multiple flush calls in their
    # own critical section won't self-deadlock.
    with HISTORY_WRITE_LOCK:
        existing = load_earnings_history()
        new_rows: list[dict] = []
        for rows in pending.values():
            new_rows.extend(rows)
        new_df = pd.DataFrame(new_rows, columns=COLUMNS)
        # Ingest-time price-relative EPS artifact guard (reverse-split
        # nano-caps). Catches the $20-$100k band the absolute write-guard
        # misses, at the moment rows arrive.
        new_df = sanitize_eps_artifacts(new_df)
        # Audit 2026-08-16: see fill_framework — coerce all-None value columns
        # off object dtype before they reach the concat.
        new_df = coerce_value_dtypes(new_df)

        # Audit 2026-08-12 (INT-1, CRITICAL): never mistake "could not read the
        # store" for "there is no store". Overwriting on a transient read error
        # destroyed the entire history in testing. Defer instead — `pending` is
        # not cleared during a run, so the next flush rewrites everything.
        if existing is None and history_read_failed():
            log.error(
                "earnings_history.parquet unreadable — deferring merge of %d "
                "row(s) for %d ticker(s) to avoid truncating the store; the "
                "next flush will retry",
                len(new_df), len(pending),
            )
            return False

        if existing is not None and not existing.empty:
            # Drop only the (ticker, source) rows this response supersedes.
            # Other-source rows for these tickers stay. Other tickers stay.
            #
            # Phase 6.5 fix: keyed on new_df["ticker"] (the actual values being
            # written) rather than pending.keys() (the queried symbol). They
            # normally agree for Zacks, but the row's own ticker is the robust
            # invariant.
            #
            # Audit 2026-08-16 (F1): "supersedes" is no longer "every row for
            # this (ticker, source)" — see rows_superseded_by. A short response
            # used to delete the quarters it simply didn't mention.
            mask_replace = rows_superseded_by(existing, new_df, source)
            # Audit 2026-08-16 (F15): a fill may only retract what it owns.
            new_df = carry_forward_foreign_values(
                existing, new_df, source, mask_replace)
            keep = existing.loc[~mask_replace]
            combined = pd.concat([keep, new_df], ignore_index=True)
        else:
            combined = new_df

        save_earnings_history(combined, sort=is_final)
        return True


def _finalize_fill(affected_tickers: list[str]) -> None:
    """End-of-fill cleanup (audit H3 + L8):
      1. Re-load + re-save with sort=True so the on-disk parquet is
         canonical (ticker ASC, period_ending DESC).
      2. Run a single reconcile_earnings_dates against every ticker
         touched during the fill.

    Skipping in-loop reconciles trades freshness during the fill (the
    Days-Since/Days-Until ER filters can be up to one fill stale while
    a multi-hour run is in flight) for orders-of-magnitude less I/O.
    """
    if affected_tickers:
        # Serialize the read→recompute→write against concurrent fills — the
        # matching per-source finalizers (finviz_fill / finnhub_fill) take the
        # same re-entrant lock so no finalize clobbers another worker's rows.
        with HISTORY_WRITE_LOCK:
            existing = load_earnings_history()
            if existing is not None and not existing.empty:
                # Refresh YoY columns across the WHOLE parquet (cheap — pure
                # in-memory groupby) so any newly-arrived prior-year row
                # back-fills its current-year counterpart's yoy_*_pct.
                existing = compute_yoy_columns(existing)
                save_earnings_history(existing, sort=True)
        from .. import earnings_reconcile  # lazy: cycle-safe
        earnings_reconcile.reconcile_earnings_dates(
            affected_tickers=list(set(affected_tickers))
        )


def _has_any_actual(row: dict) -> bool:
    """True when a built row carries a reported EPS **or** a reported revenue.

    The ingest gate for every source (audit 2026-08-16). A quarter with only
    revenue is genuine reported data; a scheduled-but-unreported quarter has
    neither and is still rejected, which is what INT-7 was actually protecting
    against.
    """
    for col in ("reported_eps", "reported_rev"):
        val = row.get(col)
        if val is None:
            continue
        try:
            if not pd.isna(val):
                return True
        except (TypeError, ValueError):
            return True
    return False


def _facade():
    """The `earnings_history` package itself. The Zacks fill resolves
    `ZacksSession`, the clock and its hooks through it at call time, so a
    test's ``monkeypatch.setattr(earnings_history, "ZacksSession", ...)`` (or
    ``"datetime"``) still applies now that the code lives in a submodule."""
    import sys
    return sys.modules[__name__.rpartition(".")[0]]


def _load_zacks_checkpoint():
    from .. import fill_framework
    return fill_framework.load_checkpoint(config.ZACKS_BULK_CHECKPOINT, log)


def _save_zacks_checkpoint(cp) -> None:
    """Persist the zacks resume point. Never raises — a checkpoint failure
    must not end a 6.5-hour fill (audit 2026-08-16, S1).

    v9.0.0: takes a `fill_framework.Checkpoint` (the shared loop's hook
    signature) instead of ``(run_id, completed)``."""
    from .. import fill_framework
    fill_framework.save_checkpoint(config.ZACKS_BULK_CHECKPOINT, cp, log)


def _clear_zacks_checkpoint() -> None:
    from .. import fill_framework
    fill_framework.clear_checkpoint(config.ZACKS_BULK_CHECKPOINT, log)


@dataclass
class _ZacksFetch:
    """One Zacks fetch in the shape `fill_framework.run_fill_loop` reads."""
    rows: list = field(default_factory=list)
    raw_records: list = field(default_factory=list)
    failure: Optional[str] = None
    failure_detail: Optional[str] = None
    is_empty: bool = False   # Zacks never routes a ticker to on_empty_identified


def _fetch_one_zacks_ticker(sym: str, *, now, session, years: int,
                            cutoff: pd.Timestamp) -> _ZacksFetch:
    """Fetch one ticker on the run's shared `ZacksSession`.

    ``now`` (the loop's pre-fetch clock) is unused: rows are stamped AFTER a
    successful fetch, through the package's clock (audit M2 — a multi-hour run
    must not stamp every row with its start time).
    """
    try:
        rows = session.fetch(sym, years=years)
    except Exception as exc:
        log.debug("[%s] unexpected exception: %s", sym, exc)
        rows = None
    if rows is None or len(rows) == 0:
        # Surface the classification so callers can break failures down by
        # cause (ETFs vs Imperva blocks vs network errors). `last_failure_kind`
        # may be None for an unexpected exception or an empty-but-parsed page;
        # those are "unknown". Only `blocked` counts toward the auto-pause
        # (FillSpec.streak_failure_kinds, audit M1), and only `parse_error`
        # feeds the parse-spike alarm (B2).
        return _ZacksFetch(
            failure=session.last_failure_kind or "unknown",
            failure_detail=getattr(session, "last_failure_detail", None),
        )
    fetch_now = _facade().datetime.now()
    hist_rows = [_row_to_history_dict(r, sym, "zacks", fetch_now) for r in rows]
    # Drop rows whose period_ending predates the history cap so the on-disk
    # window matches finviz/finnhub (period_ending based). NaT period_ending is
    # kept here — save_earnings_history drops it later, and the failure mode
    # for an unparseable date shouldn't be a silent extra drop in this path.
    # Audit 2026-08-12 (INT-7) / 2026-08-16: require at least one ACTUAL (EPS
    # or revenue). A scheduled-but-unreported quarter would otherwise claim
    # its slot with nothing in it and suppress its own gap fill; Zacks' sales
    # table runs deeper than its EPS table, and that revenue is real data.
    keep = [
        h for h in hist_rows
        if _has_any_actual(h)
        and (pd.isna(pd.to_datetime(h.get("period_ending"), errors="coerce"))
             or pd.to_datetime(h["period_ending"]) >= cutoff)
    ]
    # Raw capture: the original Zacks row dicts plus ticker (FULL, uncapped —
    # preserves replay depth). earnings_raw stamps fetched_at + run_id.
    return _ZacksFetch(rows=keep, raw_records=[{"ticker": sym, **r} for r in rows])


# `run_fill_loop` calls these hook names on `FillSpec.module`; each resolves
# through the package at call time (see `_facade`).
_ZACKS_HOOKS = {
    "_fetch_one_ticker": "_fetch_one_zacks_ticker",
    "_load_checkpoint": "_load_zacks_checkpoint",
    "_save_checkpoint": "_save_zacks_checkpoint",
    "_clear_checkpoint": "_clear_zacks_checkpoint",
    "_flush_pending_to_disk": "_flush_pending_to_disk",
    "_finalize_fill": "_finalize_fill",
}


class _ZacksHooks:
    def __getattr__(self, name):
        return getattr(_facade(), _ZACKS_HOOKS[name])


def _fill_via_zacks(
    tickers: list[str], blacklist: set[str],
    *,
    progress_cb=None,
    stop_flag: Optional[list[bool]] = None,
    delay_sec: float = 1.5,
    flush_every: int = config.FILL_FLUSH_EVERY,
    years: Optional[int] = None,
    label: str = "Zacks fill",
    consec_error_limit: int = 5,
    on_block_callback=None,
    failed_cb=None,
    resume_from_checkpoint: bool = False,
    keep_place: bool = False,
    on_silent_callback=None,
    outcome: Optional[dict] = None,
) -> tuple[int, int]:
    """Common loop body for both bulk_fill_zacks and targeted_fill_zacks.
    Walks `tickers`, fetches each via a single shared ZacksSession,
    flushes to disk every `flush_every` successful pulls so a long run
    that's interrupted doesn't lose progress.

    v9.0.0: runs on `fill_framework.run_fill_loop`, like finviz and finnhub.
    What is Zacks-specific is declared on the FillSpec: only Imperva blocks
    count toward the streak, a 200-OK response with no usable rows still
    counts as a fill, `failed_cb` gets a detail string, and a block calls the
    callback straight away instead of backing off.

    Imperva auto-pause: when `consec_error_limit` consecutive blocks occur
    with `on_block_callback` configured, invokes the callback — which is
    expected to block the worker thread until the user either refreshes
    cookies (returns "continue") or aborts (returns "stop"); "skip" leaves
    those tickers and goes on (10.0.0: Zacks answered for a well-known company,
    so it is not a block). The callable receives `(consec_count, session)`. When it returns "continue", the loop
    *rewinds to the first ticker in the failure window* and retries the
    entire window — every ticker that failed during the block almost
    certainly failed for the block, not for its own sake. "stop" exits the
    loop cleanly.

    9.7.2 (BUG-9.7.1-03): `on_silent_callback(consec_count, session)` is called
    once `config.ZACKS_SILENT_LIMIT` tickers in a row got no answer at all
    (network timeouts, which don't count as blocks); "stop" ends the fill,
    anything else asks those tickers again.
    """
    from .. import fill_framework
    if years is None:
        # Resolved at CALL time (None sentinel, not a def-time default) so a
        # live Settings → Advanced… change to the earnings-history depth
        # applies without a restart.
        years = config.EARNINGS_HISTORY_YEARS
    # Cap consumer rows on period_ending, same as finviz/finnhub, so the
    # per-(ticker, period_ending) dedup sees an identical date window across
    # sources (the Zacks scraper bounds by `years` on the report date, which
    # is ~one quarter off the period_ending edge). Raw capture stays full.
    cutoff = pd.Timestamp.today().normalize() - pd.DateOffset(years=years)

    spec = fill_framework.FillSpec(
        module=_ZacksHooks(),
        log=log,
        config_prefix="ZACKS",            # unused in callback mode
        fail_empty="not_found",           # unused: Zacks reports no is_empty
        append_raw_rows=earnings_raw.append_zacks_rows,
        raw_label="Zacks",
        streak_failure_kinds=(FAIL_BLOCKED,),
        silent_failure_kinds=(FAIL_NETWORK,),
        empty_success_is_fill=True,
        failed_cb_detail=True,
        block_mode="callback",
        page_format_label="the Zacks",
    )
    with _facade().ZacksSession() as session:
        block_cb = None
        if on_block_callback is not None:
            def block_cb(consec, _blocks):
                return on_block_callback(consec, session)
        silent_cb = None
        if on_silent_callback is not None:
            def silent_cb(consec):
                return on_silent_callback(consec, session)
        return fill_framework.run_fill_loop(
            spec, tickers, blacklist,
            fetch_kwargs={"session": session, "years": years, "cutoff": cutoff},
            progress_cb=progress_cb, stop_flag=stop_flag,
            flush_every=flush_every, label=label,
            on_block_callback=block_cb, failed_cb=failed_cb,
            delay_sec=delay_sec,
            resume_from_checkpoint=resume_from_checkpoint, keep_place=keep_place,
            consec_error_limit=consec_error_limit,
            on_silent_callback=silent_cb,
            silent_limit=config.ZACKS_SILENT_LIMIT,
            outcome=outcome,
        )


def bulk_fill_zacks(
    universe_symbols: list[str], blacklist: set[str],
    *,
    progress_cb=None,
    stop_flag: Optional[list[bool]] = None,
    delay_sec: float = 1.5,
    flush_every: int = config.FILL_FLUSH_EVERY,
    years: Optional[int] = None,  # None → config.EARNINGS_HISTORY_YEARS at call time
    on_block_callback=None,
    consec_error_limit: int = 5,
    failed_cb=None,
    resume_from_checkpoint: bool = True,
    on_silent_callback=None,
    outcome: Optional[dict] = None,
) -> tuple[int, int]:
    """Iterate every ticker in the universe and pull `years` of earnings
    history from Zacks. Returns (filled, errors). Long-running — at the
    1.5s default pacing this is ~6.5 hours for a 15k-ticker universe.
    Use the per-flush save so an interrupted run doesn't lose the
    quarters it already pulled.

    Resumes from `config.ZACKS_BULK_CHECKPOINT` by default (audit 2026-08-16,
    S1) — this was the only fill without one, so a kill meant restarting the
    whole 6.5 hours. Pass ``resume_from_checkpoint=False`` for a forced fresh
    start. A checkpoint older than a day is ignored, so an abandoned run can't
    silently skip most of the universe.

    `on_block_callback`: optional Imperva auto-pause hook (see
    `_fill_via_zacks` for semantics).
    `failed_cb`: optional callable `(symbol: str, kind: str)` invoked
    once per failed ticker. `kind` is one of the FAIL_* sentinels
    (blocked / not_found / http_error / parse_error / unknown) so the
    caller can break down the failure list by cause."""
    return _fill_via_zacks(
        universe_symbols, blacklist,
        progress_cb=progress_cb, stop_flag=stop_flag,
        delay_sec=delay_sec, flush_every=flush_every, years=years,
        label="Zacks bulk fill",
        consec_error_limit=consec_error_limit,
        on_block_callback=on_block_callback,
        failed_cb=failed_cb,
        resume_from_checkpoint=resume_from_checkpoint, keep_place=True,
        on_silent_callback=on_silent_callback, outcome=outcome,
    )


def targeted_fill_zacks(
    gap_tickers: list[str], blacklist: set[str],
    *,
    progress_cb=None,
    stop_flag: Optional[list[bool]] = None,
    delay_sec: float = 1.5,
    flush_every: int = config.FILL_FLUSH_EVERY,
    years: Optional[int] = None,  # None → config.EARNINGS_HISTORY_YEARS at call time
    on_block_callback=None,
    consec_error_limit: int = 5,
    failed_cb=None,
    on_silent_callback=None,
    outcome: Optional[dict] = None,
) -> tuple[int, int]:
    """Iterate only the provided gap_tickers list. The caller computes
    gaps as `universe ∩ (not blacklist)` minus the unique tickers in
    earnings_history.parquet.

    `failed_cb`: optional `(symbol, kind)` callback for per-ticker
    failure classification — see bulk_fill_zacks for details."""
    return _fill_via_zacks(
        gap_tickers, blacklist,
        progress_cb=progress_cb, stop_flag=stop_flag,
        delay_sec=delay_sec, flush_every=flush_every, years=years,
        label="Zacks targeted fill",
        consec_error_limit=consec_error_limit,
        on_block_callback=on_block_callback,
        failed_cb=failed_cb,
        on_silent_callback=on_silent_callback, outcome=outcome,
    )


def find_uncovered_tickers(
    universe_symbols: list[str], blacklist: set[str],
) -> list[str]:
    """Tickers in ``universe ∩ (not blacklist)`` with NO earnings rows from
    **any** source.

    Renamed from ``find_gap_tickers`` in v6.3.3, because it is not a gap fill
    in the sense the three source fills use and the collision was a trap: this
    module and ``fill_framework`` both exported a ``find_gap_tickers`` whose
    signatures differed by one keyword-only argument and whose meanings
    differed entirely (any-source vs one-source). Importing the wrong one
    silently changed what a fill targeted, with no error and no visible cue at
    the call site.

    This is the "has this ticker any earnings data at all?" question. For
    "does SOURCE X cover this ticker?", which is what every per-source Gap
    Fill wants, use ``fill_framework.find_gap_tickers(..., source=...)`` or
    one of the ``find_<source>_gap_tickers`` wrappers.
    """
    have: set[str] = set()
    df = load_earnings_history()
    if df is not None and not df.empty:
        have = set(df["ticker"].astype(str).unique())
    return [t for t in universe_symbols if t not in blacklist and t not in have]


def find_zacks_gap_tickers(
    universe_symbols: list[str], blacklist: set[str],
) -> list[str]:
    """Tickers whose ``source=zacks`` row count is 0 — the same question the
    finviz and finnhub Gap Fills ask about themselves.

    v6.3.3: the Zacks menu action previously used ``find_uncovered_tickers``,
    so a ticker any *other* source covered was never offered to Zacks. Measured
    on the live store at the time: **3,370 tickers (25.1%) had no zacks row and
    were never offered**, because finviz — the top-priority source, run on
    every auto cycle — already covered them. That also starved the cross-source
    disagreement report, which can only compare slots where two sources both
    hold a row.

    The menu's own "No Gaps" message already claimed this per-source meaning
    ("Every ticker in the universe already has Zacks history"), so the wording
    was true of the new behaviour and false of the old.
    """
    from .. import fill_framework
    return fill_framework.find_gap_tickers(
        universe_symbols, blacklist, source="zacks")


def spot_fill_zacks(
    symbol: str, blacklist: set[str], *, years: Optional[int] = None,
) -> tuple:
    """Fetch ONE ticker from Zacks on demand. Returns ``(filled, status)``
    with status ∈ {"ok", "empty", "blacklisted", "invalid", FAIL_*}, matching
    ``finviz_fill.spot_fill_finviz`` / ``finnhub_fill.spot_fill_finnhub``.

    Zacks was the only source without a spot fill, so checking a single
    ticker meant running a targeted fill over a one-element list and reading
    the log. Shares `_row_to_history_dict`, the history cap, the actual-value
    ingest gate and the raw-layer capture with `_fill_via_zacks`, so a spot
    row is indistinguishable on disk from one a bulk run wrote.
    """
    sym = (symbol or "").upper().strip()
    if not sym:
        return 0, "invalid"
    if sym in blacklist:
        return 0, "blacklisted"

    years = int(years) if years else config.EARNINGS_HISTORY_YEARS
    cutoff = pd.Timestamp.today().normalize() - pd.DateOffset(years=years)
    run_id = earnings_raw.new_run_id()

    with _facade().ZacksSession() as session:
        try:
            rows = session.fetch(sym, years=years)
        except Exception as exc:
            log.debug("[%s] zacks spot fill raised: %s", sym, exc)
            return 0, "unknown"
        if not rows:
            # `last_failure_kind` is None when the page parsed but held no
            # usable quarters; report that as "empty" so the caller can treat
            # it the same way it treats an uncovered finviz/finnhub ticker.
            return 0, session.last_failure_kind or "empty"

        now = _facade().datetime.now()
        hist_rows = [_row_to_history_dict(r, sym, "zacks", now) for r in rows]
        keep = [
            h for h in hist_rows
            if _has_any_actual(h)
            and (pd.isna(pd.to_datetime(h.get("period_ending"), errors="coerce"))
                 or pd.to_datetime(h["period_ending"]) >= cutoff)
        ]
        if not keep:
            return 0, "no_rows_in_window"

        try:
            earnings_raw.append_zacks_rows(
                [{"ticker": sym, **r} for r in rows], run_id)
        except Exception as exc:
            log.warning("Zacks spot raw-layer write failed: %s", exc)

        if _flush_pending_to_disk({sym: keep}, [sym], is_final=True) is False:
            return 0, "write_failed"
    _finalize_fill([sym])
    return len(keep), "ok"


# ──────────────────────────────────────────────────────────────────────
# Daily smart-refresh candidate selection (Phase 5 §5.1)
# ──────────────────────────────────────────────────────────────────────

def _newest_known_report(source_dates: Optional[pd.DataFrame], today: pd.Timestamp) -> dict:
    """`{ticker: newest report date any source knows}`, up to `today`: a past
    `last_earnings`, or a scheduled `next_earnings` that has come (and is no
    older than EARNINGS_PASSED_DATE_DAYS)."""
    if source_dates is None or source_dates.empty or "ticker" not in source_dates.columns:
        return {}
    oldest = today - pd.Timedelta(days=config.EARNINGS_PASSED_DATE_DAYS)
    best: dict = {}
    for col in ("last_earnings", "next_earnings"):
        if col not in source_dates.columns:
            continue
        ts = pd.to_datetime(source_dates[col], errors="coerce")
        ok = ts.notna() & (ts <= today) & (ts >= oldest)
        for t, d in zip(source_dates.loc[ok, "ticker"].astype(str), ts[ok]):
            if t not in best or d > best[t]:
                best[t] = d
    return best


def find_quiet_reporters(
    universe_symbols: list[str],
    blacklist: set[str],
    *,
    today: Optional[pd.Timestamp] = None,
    history_df: Optional[pd.DataFrame] = None,
    dates_df: Optional[pd.DataFrame] = None,
) -> list[str]:
    """10.0.1: companies whose next report is overdue by their own rhythm
    without any calendar saying so. `find_smart_refresh_candidates` goes by
    report dates, and the reconcile gives a company no calendar follows the date
    of its own newest stored report: it looked up to date forever.

    The rhythm is the median distance between the last reported periods, so a
    half-yearly reporter isn't overdue after a quarter. Left out: a company
    fetched in the last EARNINGS_QUIET_AGAIN_DAYS days, one with a report coming
    up, one with fewer than three reports, and one silent for so long that it
    has stopped reporting. Sorted by ticker; `asks.quiet` picks a night's share.
    """
    if today is None:
        today = pd.Timestamp.today().normalize()
    if history_df is None:
        history_df = load_earnings_history()
    if history_df is None or history_df.empty:
        return []
    if dates_df is None:
        from .. import earnings_cache as ec
        dates_df = ec.load_earnings_cache()
    wanted = {t for t in universe_symbols if isinstance(t, str) and t} - set(blacklist)
    h = history_df[history_df["ticker"].isin(wanted)]
    when = pd.to_datetime(h["report_date"], errors="coerce")
    real = h[pd.to_numeric(h["reported_eps"], errors="coerce").notna() & (when <= today)]
    if real.empty:
        return []
    days = pd.Timedelta(days=1)
    last = pd.to_datetime(real["report_date"]).groupby(real["ticker"]).max()
    last = last[(last < today - config.EARNINGS_QUIET_OVERDUE_DAYS * days)
                & (last >= today - config.EARNINGS_QUIET_GIVE_UP_DAYS * days)]
    fetched = pd.to_datetime(h["updated_at"], errors="coerce").groupby(h["ticker"]).max()
    recent = set(fetched.index[fetched >= today - config.EARNINGS_QUIET_AGAIN_DAYS * days])
    soon: set = set()
    if dates_df is not None and "next_earnings" in dates_df.columns:
        nxt = pd.to_datetime(dates_df["next_earnings"], errors="coerce")
        soon = set(dates_df.loc[
            nxt.between(today, today + config.EARNINGS_QUIET_NEXT_DATE_DAYS * days), "ticker"])
    last = last[~last.index.isin(recent | soon)]
    if last.empty:
        return []
    periods = pd.DataFrame({"t": real["ticker"], "p": pd.to_datetime(real["period_ending"])})
    periods = periods[periods["t"].isin(last.index)].drop_duplicates().sort_values(["t", "p"])
    periods = periods.groupby("t").tail(5)
    apart = periods.groupby("t")["p"].diff().dt.days.groupby(periods["t"]).agg(["median", "count"])
    apart = apart[apart["count"] >= 2]
    overdue = (today - last.reindex(apart.index)).dt.days \
        > apart["median"].clip(lower=80) + config.EARNINGS_QUIET_OVERDUE_DAYS
    return sorted(str(t) for t in apart.index[overdue])


def find_smart_refresh_candidates(
    universe_symbols: list[str],
    blacklist: set[str],
    *,
    today: Optional[pd.Timestamp] = None,
    history_df: Optional[pd.DataFrame] = None,
    dates_df: Optional[pd.DataFrame] = None,
    source_dates_df: Optional[pd.DataFrame] = None,
) -> list[str]:
    """Return the subset of `universe_symbols` that look "earnings stale"
    — likely to have a reported quarter we haven't captured yet — and so
    should be re-pulled. Source-neutral: the same candidate list drives
    the finviz / zacks / finnhub refresh (a per-ticker decision; whichever
    source lands the quarter resolves it via the priority dedup).

    A ticker is a candidate iff ANY of:

      A. It has no rows in earnings_history.parquet at all (gap fill).
      B. The earnings calendar's `last_earnings` (most-recent PAST report
         date) is NEWER than the most-recent report we've actually
         captured — i.e., a quarter was reported after our latest stored
         report, so we're behind.
      C. The ticker has no `last_earnings` in the calendar at all (nothing
         to reason about) AND our most-recent captured report is more than
         EARNINGS_REFRESH_NOCAL_STALE_DAYS (default 90) days old.

    10.0.0 (BUG-9.7.2-08): for B, "last_earnings" is the newest report date
    ANY source knows, and a scheduled date that has passed counts as one
    (`source_dates_df`, the per-source store). Dillard's report of 2026-11-12
    was scheduled, then vanished from the calendar, and nothing ever asked for
    it. Such a date has to be more than EARNINGS_SAME_REPORT_DAYS after the
    captured one, or it is that same report a few days off.

    Re-poll guard (applies to B and C, not A): a ticker whose last fetch
    (`updated_at`) is within EARNINGS_REFRESH_RECHECK_GUARD_DAYS (default
    5) days is NOT re-queued even if it still looks stale. This bounds the
    daily re-poll on names the calendar says reported but no source
    actually carries yet — without it, Rule B would loop on them forever.

    Uncaptured-fresh bypass: the guard is SKIPPED for a Rule-B ticker whose
    `last_earnings` is within EARNINGS_REFRESH_UNCAPTURED_FRESH_DAYS
    (default 21) days — a recently-reported quarter we haven't captured.
    Sources often publish the actual a day or two after the announcement,
    so without the bypass a ticker fetched in that gap would sit uncaptured
    for a business week. The fresh window caps it: past that, a still-
    uncaptured report (likely uncoverable) falls back to the guarded cadence
    rather than churning every launch.

    Why `last_earnings` and not `next_earnings`: the reconcile clears any
    past `next_earnings` (the `> today` filter), so a stored next date is
    always in the future and can never read as "already happened."
    `last_earnings` is the past-event signal and is ~99% populated.

    "Captured" excludes future-dated rows (`report_date > today`) — e.g.
    Finnhub forward placeholders — so a proxy row can't mask staleness.

    Blacklisted tickers are always excluded.

    Args:
        universe_symbols: full ticker universe (typically all_syms).
        blacklist: set of tickers to skip outright.
        today: reference date for "stale" calcs. None → today's date.
        history_df / dates_df: optional in-memory overrides; mainly used
            by tests to avoid round-tripping through disk.

    Returns:
        Sorted list of candidate ticker symbols.
    """
    if today is None:
        today = pd.Timestamp.today().normalize()
    if history_df is None:
        history_df = load_earnings_history()
    if dates_df is None:
        # Lazy import to avoid pulling earnings_cache at module load
        from .. import earnings_cache as ec
        dates_df = ec.load_earnings_cache()
        if source_dates_df is None:
            source_dates_df = ec.load_source_dates()

    # Per-ticker: latest *real* captured report (future rows excluded) and
    # latest fetch time (for the re-poll guard).
    latest_capture: dict[str, pd.Timestamp] = {}
    latest_fetch: dict[str, pd.Timestamp] = {}
    have_history: set[str] = set()
    if history_df is not None and not history_df.empty:
        h = history_df
        # Audit 2026-08-12 (INT-7): coverage means a row with an ACTUAL, not
        # merely a row. Placeholder rows (reported_eps NaN) previously counted
        # toward both `have_history` (suppressing Rule A) and `latest_capture`
        # (making the quarter look captured, suppressing the uncaptured-fresh
        # retry) — so a placeholder blocked its own repair indefinitely.
        if "reported_eps" in h.columns:
            real = h.loc[pd.to_numeric(h["reported_eps"], errors="coerce").notna()]
        else:
            real = h
        have_history = set(real["ticker"].astype(str).unique())
        rd = pd.to_datetime(real["report_date"], errors="coerce")
        past = real.loc[rd <= today]
        if not past.empty:
            latest_capture = (
                past.groupby("ticker")["report_date"].max().to_dict()
            )
        # The re-poll guard still uses EVERY row's updated_at: we did fetch
        # those tickers recently, so the guard must keep pacing them even when
        # the fetch produced only placeholders. Otherwise a ticker that
        # genuinely has no actuals yet would be re-polled on every pass.
        if "updated_at" in h.columns:
            latest_fetch = (
                h.groupby("ticker")["updated_at"].max().to_dict()
            )

    last_earn: dict[str, pd.Timestamp] = {}
    if dates_df is not None and not dates_df.empty and "last_earnings" in dates_df.columns:
        # Audit L2: dict(zip(...)) is ~10× faster than iterrows().
        last_earn = {
            str(t): le
            for t, le in zip(dates_df["ticker"], dates_df["last_earnings"])
            if isinstance(t, str) and t
        }

    known = _newest_known_report(source_dates_df, today)
    same_report = pd.Timedelta(days=config.EARNINGS_SAME_REPORT_DAYS)

    guard_cut = today - pd.Timedelta(days=config.EARNINGS_REFRESH_RECHECK_GUARD_DAYS)
    nocal_cut = today - pd.Timedelta(days=config.EARNINGS_REFRESH_NOCAL_STALE_DAYS)
    fresh_cut = today - pd.Timedelta(
        days=config.EARNINGS_REFRESH_UNCAPTURED_FRESH_DAYS
    )

    candidates: list[str] = []
    for t in universe_symbols:
        if not isinstance(t, str) or not t or t in blacklist:
            continue

        # Rule A — no earnings history at all
        if t not in have_history:
            candidates.append(t)
            continue

        captured = latest_capture.get(t)
        cap_known = captured is not None and not pd.isna(captured)

        le = last_earn.get(t)
        le_known = le is not None and not pd.isna(le)
        other = known.get(t)
        if other is not None and (not cap_known or other > captured + same_report) \
                and (not le_known or other > le):
            le, le_known = other, True

        # Uncaptured-fresh: the calendar shows a report newer than anything
        # we've captured AND that report is recent (within the fresh window).
        # Sources often publish the actual a day or two after the
        # announcement, so for these we BYPASS the re-poll guard and retry
        # every launch until the actual lands — capped at the fresh window so
        # a permanently-uncoverable name (calendar date no source carries)
        # falls back to the guarded cadence instead of churning forever.
        uncaptured_fresh = (
            le_known
            and (not cap_known or le > captured)
            and le >= fresh_cut
        )

        # Re-poll guard — fetched too recently to expect anything new.
        # Skipped for an uncaptured-fresh report (see above).
        if not uncaptured_fresh:
            fetched = latest_fetch.get(t)
            if fetched is not None and not pd.isna(fetched) and fetched >= guard_cut:
                continue

        # Rule B — calendar reports a quarter newer than anything we hold.
        if le_known:
            if not cap_known or le > captured:
                candidates.append(t)
            continue

        # Rule C — no calendar event; re-check on a fixed quarterly cadence.
        if not cap_known or captured < nocal_cut:
            candidates.append(t)

    return sorted(set(candidates))
