"""fill_framework.py — shared bulk / gap / spot fill orchestration.

Extracted from ``finviz_fill.py`` / ``finnhub_fill.py``, whose checkpoint
trio, per-source parquet flush, end-of-fill finalize, and resilient
fetch loop (per-N flush, consecutive-failure block backoff
``INITIAL * 2**(blocks-1)``, rewind-to-first-failure, resumable
checkpoint) were verbatim duplicates modulo the source string / config
prefix.

Hook resolution contract
------------------------
The per-source modules keep thin module-level wrappers under their
ORIGINAL private names (``_fetch_one_ticker``, ``_load_checkpoint``,
``_save_checkpoint``, ``_flush_pending_to_disk``, ...) because tests
monkeypatch them by module attribute. ``run_fill_loop`` therefore
resolves every hook THROUGH the fill module at call time
(``spec.module._fetch_one_ticker(...)``) — never bind a hook function
at definition/import time or monkeypatching breaks.

Genuinely source-specific behavior stays in the owning module and is
injected per run:

* finviz's next-date pipeline rides the ``after_fetch`` /
  ``persist_extra`` / ``after_finalize`` hooks;
* finnhub's FAIL_AUTH halt is the spec's ``halt_failure_kind`` and its
  ``verify_api_key`` probe is the ``on_block_pause`` hook;
* finnhub's ``delay_sec`` pacing is a plain loop parameter.
"""
from __future__ import annotations

import json
import logging
import time
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from types import ModuleType
from typing import Callable, Optional

import pandas as pd

from . import config
from . import earnings_raw
from . import failure_kinds
from . import net

# Module-level logger. Most functions here take a caller-supplied `log`
# (which shadows this inside those functions, deliberately — each fill worker
# passes its own channel). `flush_pending_to_disk` does NOT take one, and its
# INT-1 deferral branch needs to report, so it uses this. Same channel as
# earnings_history so the message lands in the same file and the GUI panel.
log = logging.getLogger("scanner.earnings_history")


# Failure-kind value every source's client uses for "page fetched but
# un-parseable" (finviz FAIL_PARSE, finnhub FAIL_PARSE, zacks
# FAIL_PARSE_ERROR are all this string). The parse-failure spike alarm
# in `run_fill_loop` keys on it.
PARSE_FAILURE_KIND = "parse_error"


# 10.0.0: the kind every client uses for "no answer at all".
NETWORK_KIND = "network"


def no_answer(kind: Optional[str]) -> bool:
    """Did a request end without the source saying anything about the ticker
    (a timeout, a server error, a throttle, a block)?"""
    return kind == "blocked" or (
        kind is not None and failure_kinds.classify(kind) == failure_kinds.TRANSIENT)


def pause(seconds: float, stopped: Callable[[], bool]) -> bool:
    """Wait `seconds`, or until `stopped()`; returns whether it was stopped.

    10.0.0 (BUG-9.7.2-13): the block pauses were one long sleep, so Cancel
    during one took up to 30 minutes to do anything."""
    left = float(seconds)
    while left > 0:
        if stopped():
            return True
        step = min(config.STOP_CHECK_SEC, left)
        time.sleep(step)
        left -= step
        net.still_waiting()
    return stopped()


# ──────────────────────────────────────────────────────────────────────
# Checkpoint persistence (resumable bulk runs)
# ──────────────────────────────────────────────────────────────────────

@dataclass
class Checkpoint:
    run_id: str
    started_at: str  # ISO datetime
    completed: list[str]


def save_checkpoint(path: Path, cp: Checkpoint, log: logging.Logger) -> None:
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        config.atomic_write_text(
            path,
            json.dumps({
                "run_id": cp.run_id,
                "started_at": cp.started_at,
                "completed": cp.completed,
            }),
        )
    except OSError as exc:
        log.warning("Checkpoint write failed: %s", exc)


# A checkpoint older than this is ignored. Audit 2026-08-12 (INT-10):
# `started_at` was parsed and never used, so a checkpoint from a run abandoned
# months earlier made the next bulk fill a silent no-op for most of the
# universe — and then deleted the evidence by clearing the checkpoint. A resume
# is only useful within the same session or the next, so a day is generous.
CHECKPOINT_MAX_AGE_HOURS = 24


def load_checkpoint(path: Path, log: logging.Logger) -> Optional[Checkpoint]:
    """Load a resume checkpoint, or None if absent / unusable / stale.

    Audit 2026-08-12 (INT-10): hardened three ways —
      * valid JSON of the wrong TYPE (``[]``, ``null``, ``"x"``) raised an
        uncaught AttributeError here (the handler caught only OSError/
        ValueError), which surfaced as an undiagnosable "fill error" from the
        worker's generic handler. Now shape-checked like the other JSON stores
        (see scan_history.load_history / scheduler.load_schedules).
      * a stale checkpoint is now rejected on age.
      * an unparseable ``started_at`` is treated as stale rather than trusted.
    """
    if not path.exists():
        return None
    try:
        d = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        log.warning("Checkpoint read failed: %s", exc)
        return None
    if not isinstance(d, dict):
        log.warning(
            "Checkpoint at %s is %s, not an object — ignoring it and starting "
            "a fresh run", path.name, type(d).__name__,
        )
        return None
    started_at = str(d.get("started_at", ""))
    try:
        age_h = (datetime.now() - datetime.fromisoformat(started_at)) \
            .total_seconds() / 3600.0
    except (TypeError, ValueError):
        log.warning(
            "Checkpoint at %s has an unreadable started_at (%r) — ignoring it "
            "rather than trusting its completed set", path.name, started_at,
        )
        return None
    if age_h > CHECKPOINT_MAX_AGE_HOURS:
        log.warning(
            "Checkpoint at %s is %.1f h old (limit %d h) — ignoring it so the "
            "run does not silently skip its %d recorded ticker(s)",
            path.name, age_h, CHECKPOINT_MAX_AGE_HOURS,
            len(d.get("completed") or []),
        )
        return None
    try:
        return Checkpoint(
            run_id=str(d.get("run_id", "")),
            started_at=started_at,
            completed=[str(t) for t in (d.get("completed") or []) if t],
        )
    except (TypeError, ValueError) as exc:
        log.warning("Checkpoint has an unusable completed list: %s", exc)
        return None


def clear_checkpoint(path: Path, log: logging.Logger) -> None:
    try:
        path.unlink(missing_ok=True)
    except OSError as exc:
        log.debug("Checkpoint clear failed: %s", exc)


# ──────────────────────────────────────────────────────────────────────
# Persistence — write to earnings_history.parquet (per-source replace)
# ──────────────────────────────────────────────────────────────────────

def flush_pending_to_disk(
    pending: dict[str, list[dict]],
    *,
    source: str,
    is_final: bool = False,
) -> bool:
    """Merge ``pending`` (ticker → list of ``source``-tagged rows) into
    earnings_history.parquet, replacing only the (ticker, source) rows
    for those tickers — other sources' rows for the same ticker are
    preserved ((ticker, source) soft-PK).

    Replacement is keyed on ``new_df["ticker"]`` (the actual ticker value
    being written) NOT ``pending.keys()`` (the queried symbol). The two
    used to align by convention, but Finnhub's response symbol can differ
    from what was queried (e.g. ENB → ENB.TO canonicalization), causing
    the pending-key form to miss the existing-row form and pile
    duplicates run-over-run. Using the row's own ticker is correct
    regardless of how it was sourced.

    Returns True when the merge reached disk (or there was nothing to write),
    False when it was DEFERRED because the store was unreadable — callers must
    not advance the checkpoint on False (audit 2026-08-12, INT-1).
    """
    from . import earnings_history as eh

    if not pending:
        return True

    # Same cross-worker R-M-W race fix as earnings_history's own
    # _flush_pending_to_disk: the on-disk save is atomic, but the
    # load → merge → save cycle is not. Acquire the shared lock so
    # concurrent fills serialize their merges instead of overwriting
    # each other's appended rows.
    with eh.HISTORY_WRITE_LOCK:
        existing = eh.load_earnings_history()
        new_rows: list[dict] = []
        for rows in pending.values():
            new_rows.extend(rows)
        new_df = pd.DataFrame(new_rows, columns=eh.COLUMNS)
        # Ingest-time price-relative EPS artifact guard (reverse-split
        # nano-caps): source EPS actuals can carry pre-split / total-NI
        # values for sub-$5 tickers; null them before they hit disk.
        new_df = eh.sanitize_eps_artifacts(new_df)
        # Audit 2026-08-16: a batch whose revenue is entirely None arrives as
        # an OBJECT column and would drag the on-disk float64 column to object
        # on concat (pandas 2.2 warns; pandas 3 does it). Coerce at the origin.
        new_df = eh.coerce_value_dtypes(new_df)

        # Defensive: if any caller violates the (ticker, period_ending)
        # invariant within a single batch, dedup here keeping last.
        # _fetch_one_ticker is supposed to handle this, but a belt-and-
        # suspenders check at the parquet boundary catches anything
        # that slips.
        if not new_df.empty and new_df.duplicated(
            subset=["ticker", "period_ending"], keep=False,
        ).any():
            new_df = new_df.drop_duplicates(
                subset=["ticker", "period_ending"], keep="last",
            ).reset_index(drop=True)

        # Audit 2026-08-12 (INT-1, CRITICAL): refuse to write when the store
        # EXISTS but could not be read. Without this, one transient sharing
        # violation (antivirus, backup agent, cloud sync) replaced the entire
        # 148k-row history with just this flush buffer — measured at 100% loss.
        # Returning leaves `pending` untouched in the caller, so the next flush
        # retries; nothing is lost. Mirrors earnings_cache._merge_and_save.
        if existing is None and eh.history_read_failed():
            log.error(
                "earnings_history.parquet unreadable — deferring merge of %d "
                "row(s) for %d ticker(s) to avoid truncating the store; the "
                "next flush will retry",
                len(new_df), len(pending),
            )
            return False

        if existing is not None and not existing.empty:
            # Audit 2026-08-16 (F1, CRITICAL): this used to drop EVERY
            # (ticker, source) row and write whatever this response returned,
            # so a 200-OK-but-short response silently truncated the ticker's
            # history. `rows_superseded_by` scopes the deletion to the span the
            # response actually covers — while still letting a full response
            # withdraw a restated quarter. Single implementation shared with
            # earnings_history._flush_pending_to_disk (the zacks path).
            mask_replace = eh.rows_superseded_by(existing, new_df, source)
            # Audit 2026-08-16 (F15): a superseded row may be holding a value
            # for ANOTHER source (source=finviz carrying zacks revenue, say),
            # and the donor row was deleted by the merge that created it. A
            # fill may only retract what it owns, so foreign values ride
            # across onto the incoming row.
            new_df = eh.carry_forward_foreign_values(
                existing, new_df, source, mask_replace)
            keep = existing.loc[~mask_replace]
            combined = pd.concat([keep, new_df], ignore_index=True)
        else:
            combined = new_df

        eh.save_earnings_history(combined, sort=is_final)
        return True


def find_gap_tickers(
    universe_symbols: list[str], blacklist: set[str], *, source: str,
) -> list[str]:
    """Return tickers in ``universe ∩ (not blacklist)`` whose
    ``source=<source>`` row count in earnings_history.parquet is 0."""
    from . import earnings_history as eh
    have: set[str] = set()
    df = eh.load_earnings_history()
    if df is not None and not df.empty and "source" in df.columns:
        sub = df.loc[df["source"] == source]
        have = set(sub["ticker"].astype(str).unique())
    return [
        t for t in universe_symbols
        if t not in blacklist and t not in have
    ]


def finalize_fill(affected_tickers: list[str]) -> None:
    """End-of-fill: refresh YoY across the parquet + one reconcile."""
    if not affected_tickers:
        return
    from . import earnings_history as eh
    # Serialize the read→recompute→write against concurrent fills (the
    # launch-time smart refresh runs finviz + zacks workers at once). The
    # per-flush writes already take this lock; the finalize must too, or it
    # reads a stale snapshot and writes back over another worker's rows.
    with eh.HISTORY_WRITE_LOCK:
        existing = eh.load_earnings_history()
        if existing is not None and not existing.empty:
            # Refresh YoY columns across the whole parquet so newly-fetched
            # rows back-fill their current-year counterparts' yoy_*_pct.
            existing = eh.compute_yoy_columns(existing)
            eh.save_earnings_history(existing, sort=True)
    from . import earnings_reconcile  # lazy: cycle-safe
    earnings_reconcile.reconcile_earnings_dates(
        affected_tickers=list(set(affected_tickers))
    )


# ──────────────────────────────────────────────────────────────────────
# The shared fetch loop (bulk / gap)
# ──────────────────────────────────────────────────────────────────────

@dataclass
class FillSpec:
    """Source-level knobs for ``run_fill_loop``.

    ``module`` is the fill module itself — every ``_fetch_one_ticker`` /
    ``_load_checkpoint`` / ``_save_checkpoint`` / ``_clear_checkpoint`` /
    ``_flush_pending_to_disk`` / ``_finalize_fill`` call is resolved
    through it at call time so test monkeypatches keep working.
    """
    module: ModuleType
    log: logging.Logger          # the fill module's logger (keeps attribution)
    config_prefix: str           # "FINVIZ" / "FINNHUB" → <prefix>_CONSEC_BLOCK_LIMIT etc.
    fail_empty: str              # the client's FAIL_EMPTY sentinel (for failed_cb)
    append_raw_rows: Callable[[list[dict], str], None]
    raw_label: str               # "Finviz" / "Finnhub" — raw-layer warning prefix
    halt_failure_kind: Optional[str] = None   # e.g. finnhub FAIL_AUTH — break immediately
    halt_log_message: Optional[str] = None    # log.error format (gets ``label``) on halt
    warn_on_fetch_failure: bool = False       # finviz logs each real per-ticker failure
    # Failure kinds that are a permanent per-TICKER coverage gap rather than
    # the source blocking us (e.g. finnhub FAIL_FORBIDDEN — 403, symbol not in
    # the account's plan). Handled like an empty response: routed to the source
    # skip list via ``on_empty_identified`` and explicitly NOT counted toward
    # the consecutive-block streak, so a handful of out-of-plan symbols can't
    # trigger a backoff pause or a rewind-and-retry of the failure window.
    skip_failure_kinds: tuple[str, ...] = ()
    # v9.0.0 — the knobs that let the Zacks fill run on this loop too.
    #
    # Which real failures count toward the consecutive-block streak. None (the
    # default) counts every one. Zacks counts only confirmed Imperva blocks
    # (audit M1): a not-on-Zacks ticker, a parse error or a network glitch
    # resets the streak, so a long tail of uncovered small caps can't pop the
    # cookie-refresh dialog.
    streak_failure_kinds: Optional[tuple[str, ...]] = None
    # A 200-OK response whose rows were all filtered out (pre-cutoff, no
    # actuals) still counts as a fill: its raw capture is kept and the ticker
    # is reconciled. Zacks has always worked this way.
    empty_success_is_fill: bool = False
    # Call `failed_cb(symbol, kind, detail)` with the result's
    # `failure_detail` ("HTTP 404", "ReadTimeout"); a two-argument callback is
    # adapted once (`earnings_history._as_three_arg_failed_cb`).
    failed_cb_detail: bool = False
    # "backoff": pause INITIAL * 2**(blocks-1), rewind, and consult
    # `on_block_callback` only at MAX_BLOCKS_PER_RUN (finviz / finnhub).
    # "callback": no pause — once the streak reaches `consec_error_limit`, or
    # the list ends in a shorter one (9.5.0: three tickers due with stale
    # cookies, or the last few of a fill whose cookies just ran out, used to
    # fail without a word), call `on_block_callback` straight away ("stop"
    # ends the run, "skip" leaves those tickers and goes on (10.0.0), anything
    # else rewinds and retries the window); with no callback the run simply
    # continues (the Zacks Imperva pause: the callback blocks the worker
    # until the user refreshes the cookies).
    block_mode: str = "backoff"
    # Wording of the parse-failure spike message: "<label> page format".
    page_format_label: str = "the source's"
    # 9.7.2 (BUG-9.7.1-03): failure kinds that mean "no answer at all" (Zacks:
    # network timeouts). They reset the block streak above, so a source that
    # stopped answering was asked ticker after ticker: 78 x 20 s on 2026-12-20.
    # A streak of these reaching `silent_limit` calls `on_silent_callback`.
    silent_failure_kinds: Optional[tuple[str, ...]] = None
    # 10.0.0: failure kinds that are an answer, but not a clear one (finviz: a
    # 404 without its "not found" text). They end a block streak instead of
    # counting toward it, and never reach a skip list.
    neutral_failure_kinds: tuple[str, ...] = ()


# 10.0.1 (BUG-10.0.0-05): the tickers the last fill of each source got a newer
# quarter for. "Filled" only says that the source had data: on 2026-12-24 that
# was 70 tickers at finviz, and 5 of them had a quarter that wasn't on file.
_newer: dict = {}
SAME_QUARTER_DAYS = 45                 # two sources can put a quarter's end a month apart


def take_newer(source: str) -> Optional[list]:
    """The tickers the last fill of `source` got a newer quarter for, sorted;
    None when there was none or it can't be told. Handed out once."""
    return _newer.pop(source, None)


def newest_quarters(tickers) -> Optional[dict]:
    """`{ticker: end of its newest quarter with a reported EPS}` on file, or
    None when the store is there but can't be read."""
    from . import earnings_history as eh
    df = eh.load_earnings_history()
    if df is None or df.empty:
        return None if df is None and eh.history_read_failed() else {}
    df = df[df["ticker"].isin(set(tickers)) & pd.to_numeric(df["reported_eps"], errors="coerce").notna()]
    return pd.to_datetime(df["period_ending"]).groupby(df["ticker"].astype(str)).max().to_dict()


def is_newer(quarter, on_file) -> bool:
    """Is a quarter's end another, later quarter than the newest `on_file`?"""
    return on_file is None or quarter > on_file + pd.Timedelta(days=SAME_QUARTER_DAYS)


def _note_newer(source: str, before: Optional[dict], tickers: list) -> None:
    """After a fill: which of `tickers` have a newer quarter than `before`."""
    after = newest_quarters(tickers) if before is not None and tickers else {}
    if before is not None and after is not None:
        _newer[source] = sorted(t for t, q in after.items() if is_newer(q, before.get(t)))


def run_fill_loop(
    spec: FillSpec,
    tickers: list[str],
    blacklist: set[str],
    *,
    fetch_kwargs: dict,
    progress_cb=None,
    stop_flag: Optional[list[bool]] = None,
    flush_every: int = config.FILL_FLUSH_EVERY,
    label: str,
    on_block_callback=None,
    on_empty_identified=None,
    failed_cb=None,
    delay_sec: float = 0.0,
    resume_from_checkpoint: bool = False,
    keep_place: bool = False,
    after_fetch=None,
    persist_extra=None,
    after_finalize=None,
    on_block_pause=None,
    consec_error_limit: Optional[int] = None,
    on_silent_callback=None,
    silent_limit: Optional[int] = None,
    outcome: Optional[dict] = None,
) -> tuple[int, int]:
    """Common loop body for the per-source bulk / gap fills.

    Args:
        tickers: ordered symbols to process. The caller MUST pre-union
            the source-appropriate blacklists; we re-apply defensively.
        fetch_kwargs: source-specific keyword args forwarded to the fill
            module's ``_fetch_one_ticker`` (cutoff / calendar window);
            ``now`` is supplied per call by the loop.
        on_block_callback: ``(consec_errors, blocks_so_far) -> "continue"|"stop"``.
        on_empty_identified: ``(symbol) -> None`` per ticker the source
            doesn't cover — caller adds to the source blacklist live.
        failed_cb: ``(symbol, kind) -> None`` per-ticker classification.
        delay_sec: extra per-ticker pacing sleep (finnhub).
        after_fetch: ``(symbol, result) -> None`` — invoked right after
            every fetch (finviz next-date capture).
        persist_extra: ``() -> None`` — invoked inside each durable
            persist AFTER history + raw but BEFORE the checkpoint
            advances (finviz next-date flush).
        after_finalize: ``(affected_total) -> None`` — invoked after the
            module's ``_finalize_fill`` (finviz next-only reconcile).
        on_block_pause: ``() -> bool`` — invoked after each block pause;
            returning False halts the run (finnhub key probe).
        consec_error_limit: the streak that triggers a block in
            ``block_mode="callback"`` (clamped to at least 1). Backoff mode
            reads ``<prefix>_CONSEC_BLOCK_LIMIT`` from config instead.
        on_silent_callback: ``(consec_silent) -> "continue"|"stop"`` (9.7.2),
            called once ``silent_limit`` tickers in a row failed with one of
            ``spec.silent_failure_kinds``; "stop" ends the run, anything else
            retries those tickers (after a new connection, say).
        outcome: a dict to fill in as the run goes (10.0.0): how each
            ticker's last request ended - a failure kind, or None for data.

    10.0.0 (BUG-9.7.2-13), for every source:
        * a lost internet connection is waited out (`net.wait_online`) and the
          tickers it cost are asked again; it never counts as a block;
        * a one-off failure (a timeout, a server error) is asked once more at
          the end of the list before it is reported;
        * a stop is honoured during a pause;
        * only a bulk run (``keep_place``) writes the checkpoint, and it is
          cleared only when the list was finished.

    Returns ``(filled_count, error_count)``. ``filled_count`` counts
    every ticker that produced at least one history row written to
    disk; ``error_count`` counts every ticker that failed (including
    empty-response identifications).
    """
    log = spec.log
    mod = spec.module
    keep_place = keep_place or resume_from_checkpoint

    def _stopped() -> bool:
        return bool(stop_flag and stop_flag[0])

    def _cfg(suffix: str):
        # Read block constants through config at call time so tests can
        # override them mid-run, same as the pre-extraction loops.
        return getattr(config, f"{spec.config_prefix}_{suffix}")

    callback_mode = spec.block_mode == "callback"
    if callback_mode:
        # Audit M5: a non-positive limit would fire the block callback every
        # iteration; clamp so a bad caller can't turn the loop into a modal
        # storm.
        consec_error_limit = max(1, int(consec_error_limit or 1))

    # Normalise a detail-carrying failed_cb once (see FillSpec.failed_cb_detail).
    failed3 = None
    if spec.failed_cb_detail and failed_cb is not None:
        from . import earnings_history as _eh
        failed3 = _eh._as_three_arg_failed_cb(failed_cb)

    def _report_failure(sym: str, kind: str, result=None) -> None:
        if failed_cb is None:
            return
        try:
            if failed3 is not None:
                failed3(sym, kind, getattr(result, "failure_detail", None))
            else:
                failed_cb(sym, kind)
        except Exception:
            pass  # never let failed_cb crash the fill

    work = [t for t in tickers if t and t not in blacklist]
    if not work:
        log.info("%s: no tickers to process", label)
        return 0, 0

    # Resume from checkpoint if requested
    run_id = earnings_raw.new_run_id()
    completed: set[str] = set()
    if resume_from_checkpoint:
        cp = mod._load_checkpoint()
        if cp is not None and cp.completed:
            completed = set(cp.completed)
            run_id = cp.run_id or run_id
            log.info("%s: resuming run %s with %d tickers already complete",
                     label, run_id, len(completed))

    log.info("%s: %d tickers to process (run_id=%s)", label, len(work), run_id)

    try:                              # 10.0.1: to tell what this fill brings
        before = newest_quarters(work)
    except Exception as exc:                             # noqa: BLE001
        log.debug("%s: the quarters on file were not read: %s", label, exc)
        before = None

    pending: dict[str, list[dict]] = {}
    raw_pending: list[dict] = []
    # Seed with tickers completed in a PRIOR (interrupted) session so the
    # end-of-run reconcile folds them in too. Without this, a kill+resume bulk
    # left session-1 tickers' history on disk but never reconciled their dates
    # into earnings_dates.parquet (session 2 skips them via `completed` and
    # excluded them from affected_total). reconcile is idempotent, so re-listing
    # already-reconciled names is harmless.
    affected_total: list[str] = list(completed)
    filled = 0
    errors = 0
    consec_errors = 0
    blocks_so_far = 0
    total = len(work)

    # First-failed-index for the current consecutive-failure window —
    # used to rewind on block recovery so the failed window retries
    # under (potentially) fresh state.
    first_fail_idx: Optional[int] = None
    # 9.7.2: the "no answer" streak (spec.silent_failure_kinds), apart from
    # the block streak. Anything else - an answer, a block - ends it.
    silent_kinds = tuple(spec.silent_failure_kinds or ())
    silent_on = bool(silent_kinds) and on_silent_callback is not None and bool(silent_limit)
    consec_silent = 0
    first_silent_idx: Optional[int] = None
    def _save_now() -> None:
        if pending and _persist_progress():
            pending.clear()

    watch = net.LossWatch(pause=lambda s: pause(s, _stopped), before=_save_now)   # 10.0.0

    # Parse-failure spike alarm (B2): fetch attempts vs. parse_error
    # classifications across the run. A spiking fraction means the
    # source changed its page layout (parser break) — see the halt
    # check inside the loop. `spike_halted` keeps the checkpoint from
    # being cleared so the run can resume once the parser is fixed.
    spike_attempts = 0
    spike_parse_fails = 0
    halted = False                    # ended before the list did (a block, a key ...)

    # 10.0.0: how each ticker's last request ended (None = data), for what the
    # source still owes when the run is over (`asks.after_fill`).
    outcome = {} if outcome is None else outcome

    # 10.0.0: one-off failures, asked again at the end of the list.
    held: dict[str, tuple] = {}       # {ticker: (kind, result)}, not reported yet
    second_try = False

    def _may_retry(kind: Optional[str]) -> bool:
        return (not second_try and kind is not None
                and (failure_kinds.classify(kind) == failure_kinds.TRANSIENT
                     or (kind == "blocked" and not callback_mode)))

    def _flush_raw():
        if not raw_pending:
            return
        try:
            spec.append_raw_rows(raw_pending, run_id)
        except Exception as exc:
            log.warning("%s raw-layer write failed: %s", spec.raw_label, exc)
        raw_pending.clear()

    def _persist_progress():
        # Save the consumer parquet, then the raw layer, then any source-
        # specific extras (e.g. finviz next dates — durably written BEFORE
        # the checkpoint advances so a ticker is never recorded as
        # `completed` while side data lives only in memory), then the
        # checkpoint (in that order so the checkpoint never claims
        # tickers whose history rows aren't on disk yet).
        #
        # Audit 2026-08-12 (INT-1): the flush can now DEFER (returning False)
        # when the store is unreadable. Advancing the checkpoint anyway would
        # break the very ordering contract described above — the tickers would
        # be recorded as `completed` while their rows existed only in memory, so
        # a resume after a crash would skip them permanently.
        #
        # v9.0.0: a deferred flush now KEEPS `pending` (the caller only clears
        # it on True), so the next flush retries every row — before, the loop
        # emptied it regardless and a mid-run deferral lost that batch. The raw
        # layer is written either way: it records what the source returned,
        # independent of whether the consumer store could take it.
        wrote = mod._flush_pending_to_disk(pending)
        _flush_raw()
        if wrote is False:
            log.warning(
                "%s: history write deferred — keeping %d pending ticker(s) in "
                "memory for the next flush and holding the checkpoint at %d",
                label, len(pending), len(completed),
            )
            return False
        if persist_extra is not None:
            persist_extra()
        # 10.0.0: a gap or smart fill used to write this file too, over the
        # resume place of a bulk run that had been stopped.
        if keep_place:
            mod._save_checkpoint(Checkpoint(
                run_id=run_id,
                started_at=datetime.now().isoformat(timespec="seconds"),
                completed=sorted(completed),
            ))
        return True

    i = 0
    while True:
        if i >= total:
            # 10.0.0: the end of the list. What failed once for a passing
            # reason is asked again before it is reported as failed.
            again = [s for s in held if s not in completed]
            if second_try or not again or _stopped():
                break
            second_try = True
            log.info("%s: asking %d ticker(s) that failed once again", label, len(again))
            if pause(config.FILL_SECOND_TRY_PAUSE_SEC, _stopped):
                break
            if (any(held[s][0] == NETWORK_KIND for s in again)
                    and not net.wait_online(pause=lambda s: pause(s, _stopped))):
                halted = True
                break
            errors = max(0, errors - len(again))
            consec_errors, first_fail_idx = 0, None
            consec_silent, first_silent_idx = 0, None
            work.extend(again)
            total = len(work)
        if _stopped():
            log.info("%s: stopped at %d/%d", label, i, total)
            break

        sym = work[i]
        if sym in completed:
            i += 1
            continue

        fetch_now = datetime.now()
        result = mod._fetch_one_ticker(sym, now=fetch_now, **fetch_kwargs)

        outcome[sym] = spec.fail_empty if result.is_empty else result.failure
        spike_attempts += 1
        if result.failure == PARSE_FAILURE_KIND:
            spike_parse_fails += 1

        if silent_kinds:
            if result.failure in silent_kinds:
                consec_silent += 1
                if first_silent_idx is None:
                    first_silent_idx = i
            else:
                consec_silent = 0
                first_silent_idx = None

        if after_fetch is not None:
            after_fetch(sym, result)

        if result.failure is None and (result.rows or spec.empty_success_is_fill):
            pending[sym] = result.rows
            for raw in result.raw_records:
                raw_pending.append(raw)
            affected_total.append(sym)
            completed.add(sym)
            filled += 1
            consec_errors = 0
            first_fail_idx = None
        elif result.failure is None and not result.rows:
            # 200 OK but every record was filtered (forward / pre-cutoff).
            completed.add(sym)
            consec_errors = 0
            first_fail_idx = None
        elif result.is_empty:
            # Source doesn't cover the ticker (ETF / fund / IPO) —
            # blacklist via callback; does NOT count toward block streak.
            errors += 1
            completed.add(sym)
            consec_errors = 0
            first_fail_idx = None
            if on_empty_identified is not None:
                try:
                    on_empty_identified(sym)
                except Exception:
                    pass
            _report_failure(sym, spec.fail_empty, result)
        elif (spec.halt_failure_kind is not None
              and result.failure == spec.halt_failure_kind):
            # Bad / revoked key. Halt immediately — no point churning.
            log.error(spec.halt_log_message, label)
            _report_failure(sym, result.failure, result)
            errors += 1
            halted = True
            break
        elif result.failure in spec.skip_failure_kinds:
            # Permanent per-ticker coverage gap the source reports as a hard
            # failure but that will NEVER succeed on retry (e.g. finnhub 403 —
            # symbol not in the account's plan). Route it to the source skip
            # list like an empty response and reset the streak: it's a property
            # of the ticker, NOT the source blocking us, so it must not count
            # toward the consecutive-block limit, trigger a backoff pause, or
            # rewind-and-retry the window. The skip is persisted at run end via
            # the same on_empty_identified → skip-list path as ETF/uncovered.
            errors += 1
            completed.add(sym)
            consec_errors = 0
            first_fail_idx = None
            if on_empty_identified is not None:
                try:
                    on_empty_identified(sym)
                except Exception:
                    pass
            _report_failure(sym, result.failure, result)
        else:
            # Real failure (rate_limited / blocked / server / network /
            # parse / forbidden) — counts toward the block streak, unless the
            # spec names the only kinds that do (Zacks: Imperva blocks).
            errors += 1
            if result.failure not in spec.neutral_failure_kinds and (
                    spec.streak_failure_kinds is None
                    or result.failure in spec.streak_failure_kinds):
                consec_errors += 1
                if first_fail_idx is None:
                    first_fail_idx = i
            else:
                consec_errors = 0
                first_fail_idx = None
            if spec.warn_on_fetch_failure:
                log.warning("%s: %s → fetch failure (kind=%s, consec=%d)",
                            label, sym, result.failure or "unknown", consec_errors)
            if _may_retry(result.failure):
                held[sym] = (result.failure, result)      # asked again at the end
            else:
                held.pop(sym, None)
                _report_failure(sym, result.failure or "unknown", result)

        if progress_cb:
            progress_cb(i + 1, total)

        # Parse-failure spike alarm (B2): a high fraction of parse_error
        # results means the source changed its page layout — a parser
        # break on OUR side, not N bad tickers. Halt loudly instead of
        # churning the rest of the universe. Parse failures never route
        # to on_empty_identified, so the affected tickers are NOT
        # blacklisted; the checkpoint survives (see spike_halted) so the
        # run can resume once the parser is fixed. Thresholds read at
        # call time so tests / Settings overrides apply mid-run.
        if (spike_attempts >= config.PARSE_SPIKE_MIN_SAMPLE
                and spike_parse_fails * 100.0
                >= config.PARSE_SPIKE_FAIL_PCT * spike_attempts):
            log.error(
                "%s: PARSE-FAILURE SPIKE — %d of %d fetches (%.0f%%) were "
                "parse errors; HALTING the run (%s page format has likely "
                "changed; affected tickers were NOT blacklisted)",
                label, spike_parse_fails, spike_attempts,
                spike_parse_fails * 100.0 / spike_attempts,
                spec.page_format_label,
            )
            halted = True
            break

        # Per-N flush. `pending` is cleared only once the flush reached disk:
        # a deferred one keeps it for the next attempt (v9.0.0).
        if len(pending) >= flush_every and _persist_progress():
            log.info(
                "%s: flushed %d ticker(s) (%d/%d processed, "
                "%d filled, %d errors so far)",
                label, len(pending), i + 1, total, filled, errors,
            )
            pending = {}

        if (i + 1) % 200 == 0:
            log.info("%s: %d/%d processed (%d filled, %d errors, %d blocks)",
                     label, i + 1, total, filled, errors, blocks_so_far)

        # 10.0.0 (BUG-9.7.2-13): several requests in a row without an answer.
        # When this PC has no internet, wait for it and ask those again:
        # nobody blocked us, and there is nothing to pause or give up for.
        state = watch.note(i, result.failure == NETWORK_KIND)
        if state == net.STOP:
            halted = True
            break
        if state == net.BACK:
            errors = max(0, errors - (i + 1 - watch.first))
            i = watch.first
            consec_errors, first_fail_idx = 0, None
            consec_silent, first_silent_idx = 0, None
            log.info("%s: the connection is back, asking again from ticker %d", label, i + 1)
            continue

        # 9.7.2 (BUG-9.7.1-03): the source stopped answering. The callback
        # tries once more (a new connection) or ends the run; either way it
        # is no longer 20 s of waiting per ticker for the rest of the list.
        if silent_on and consec_silent >= int(silent_limit):
            log.warning("%s: %d ticker(s) in a row got no answer", label, consec_silent)
            decision = on_silent_callback(consec_silent)
            if decision == "stop":
                log.info("%s: stopped at %d/%d - no answer", label, i + 1, total)
                halted = True
                break
            rewind = consec_silent
            errors = max(0, errors - rewind)
            i = first_silent_idx if first_silent_idx is not None else i
            consec_silent, first_silent_idx = 0, None
            consec_errors, first_fail_idx = 0, None
            log.info("%s: asking the %d ticker(s) that got no answer again (i=%d)",
                     label, rewind, i)
            if progress_cb:
                progress_cb(i, total)
            if delay_sec > 0:
                time.sleep(delay_sec)
            continue

        # Block trigger, callback mode (Zacks): no pause. The callback blocks
        # until the user refreshes the cookies or gives up.
        if callback_mode:
            if on_block_callback is not None and (
                    consec_errors >= consec_error_limit
                    or (consec_errors > 0 and i + 1 >= total)):
                blocks_so_far += 1
                log.warning("%s: %d consecutive failures — invoking block callback",
                            label, consec_errors)
                decision = on_block_callback(consec_errors, blocks_so_far)
                if decision == "stop":
                    log.info("%s: block callback returned 'stop' at %d/%d",
                             label, i + 1, total)
                    halted = True
                    break
                if decision == "skip":
                    # 10.0.0 (BUG-9.7.2-02): not a block - the source answers
                    # for others. These stay failed, and the list goes on.
                    blocks_so_far -= 1
                    consec_errors, first_fail_idx = 0, None
                    if delay_sec > 0:
                        time.sleep(delay_sec)
                    i += 1
                    continue
                # Retry the whole failure window under the fresh cookies:
                # every ticker in it almost certainly failed for the block,
                # not for its own sake. `first_fail_idx` is exact even when a
                # resumed run skips already-completed tickers inside the
                # window (v9.0.0; the old Zacks loop counted back
                # `consec_errors` positions and could land short of it).
                rewind = consec_errors
                errors = max(0, errors - rewind)
                consec_errors = 0
                i = first_fail_idx if first_fail_idx is not None else i
                first_fail_idx = None
                log.info("%s: rewinding %d ticker(s) to retry block window (i=%d)",
                         label, rewind, i)
                if progress_cb:
                    progress_cb(i, total)
                # Audit M3: keep the pacing delay BEFORE the retry, so fresh
                # cookies aren't hammered back-to-back into the same block.
                if delay_sec > 0:
                    time.sleep(delay_sec)
                continue
        # Block trigger, backoff mode (finviz / finnhub)
        elif consec_errors >= _cfg("CONSEC_BLOCK_LIMIT"):
            blocks_so_far += 1
            pause_sec = min(
                _cfg("INITIAL_BLOCK_PAUSE_SEC") * (2 ** (blocks_so_far - 1)),
                _cfg("MAX_BLOCK_PAUSE_SEC"),
            )
            log.warning(
                "%s: %d consecutive failures (block #%d) — pausing %ds",
                label, consec_errors, blocks_so_far, pause_sec,
            )
            if pending and _persist_progress():       # a long wait: save first
                pending = {}
            if pause(pause_sec, _stopped):
                break

            # Source-specific post-pause probe (finnhub API-key check) —
            # False means the run can't usefully continue.
            if on_block_pause is not None and not on_block_pause():
                halted = True
                break

            if blocks_so_far >= _cfg("MAX_BLOCKS_PER_RUN"):
                if on_block_callback is not None:
                    decision = on_block_callback(consec_errors, blocks_so_far)
                    if decision == "stop":
                        log.info("%s: on_block_callback returned 'stop'", label)
                        halted = True
                        break
                else:
                    log.warning(
                        "%s: hit %d blocks with no callback configured — halting",
                        label, blocks_so_far,
                    )
                    halted = True
                    break

            # Rewind to first-in-failure-window. Every ticker in that
            # window almost certainly failed for the block, not for
            # its own sake; retry them all under fresh state.
            rewind_to = first_fail_idx if first_fail_idx is not None else i
            rewind_count = i + 1 - rewind_to
            errors = max(0, errors - rewind_count)
            consec_errors = 0
            first_fail_idx = None
            i = rewind_to
            log.info("%s: rewinding %d ticker(s) to retry block window (i=%d)",
                     label, rewind_count, i)
            if progress_cb:
                progress_cb(i, total)
            if delay_sec > 0:
                time.sleep(delay_sec)
            continue

        if delay_sec > 0:
            time.sleep(delay_sec)
        i += 1

    for s, (kind, res) in held.items():       # failed once, never asked again
        if s not in completed:
            _report_failure(s, kind, res)

    # Final flush (history + extras + checkpoint) + reconcile
    if not _persist_progress():
        log.error(
            "%s: the final history write deferred — %d ticker(s) fetched this "
            "run are in the raw layer but not in earnings_history.parquet",
            label, len(pending),
        )
    mod._finalize_fill(affected_total)
    try:
        _note_newer(spec.config_prefix.lower(), before, affected_total)
    except Exception as exc:                             # noqa: BLE001 - only a count
        log.warning("%s: the newer quarters were not counted: %s", label, exc)
    # A bulk run keeps its own place (the checkpoint); a user who stopped a
    # run did not ask for the rest of it.
    if keep_place:
        owing = []
    else:
        owing = [s for s, kind in outcome.items() if no_answer(kind)]
        if halted and not _stopped():
            owing += [s for s in work if s not in outcome]
    from . import asks
    asks.after_fill(
        spec.config_prefix.lower(), filled=[s for s, k in outcome.items() if k is None],
        answered_for=[s for s, k in outcome.items() if not no_answer(k)], owing=owing)
    if after_finalize is not None:
        after_finalize(affected_total)

    # Only a list that was gone through to its end clears the checkpoint. A
    # stop, a parser break (spike), and since 10.0.0 a block, a rejected key or
    # a source that stopped answering keep it: the next bulk run goes on there.
    if keep_place and not _stopped() and not halted:
        mod._clear_checkpoint()

    newer = _newer.get(spec.config_prefix.lower())
    log.info("%s done: %d filled%s, %d errors, %d blocks", label, filled,
             "" if newer is None else f" ({len(newer):,} with a new quarter)",
             errors, blocks_so_far)
    return filled, errors
