"""One-shot launch migrations, each guarded by a flag file in scanner_data/.

Part of the `earnings_history` package (split from one module in v9.0.0;
every name is still importable as `earnings_history.<name>`).
"""
from __future__ import annotations

import logging
from datetime import datetime
from pathlib import Path

import numpy as np
import pandas as pd

from .. import config
from .. import earnings_raw

from .schema import COLUMNS
from .eps_flags import (
    EPS_FLAG_NONE,
    _period_prices,
    apply_eps_flags,
    sanitize_eps_artifacts,
)
from .merge import dedupe_history
from .store import load_earnings_history, save_earnings_history
from .analytics import compute_yoy_columns

log = logging.getLogger("scanner.earnings_history")


# ──────────────────────────────────────────────────────────────────────
# One-time gap-fill-dedup migration
# ──────────────────────────────────────────────────────────────────────

# Sentinel filename marking that the on-disk earnings_history.parquet
# has been re-deduped under the gap-fill policy. Resolved at call time
# (not import time) so tests can monkeypatch config.DATA_DIR.
_GAP_FILL_MIGRATION_FLAG_NAME = ".gap_fill_dedup_v1.done"


def _migration_flag_path() -> Path:
    return config.DATA_DIR / _GAP_FILL_MIGRATION_FLAG_NAME


def migrate_to_gap_fill_dedup(*, force: bool = False) -> tuple[int, int]:
    """Apply the gap-fill per-(ticker, period_ending) priority dedup to
    the on-disk parquet exactly once. Returns ``(rows_before, rows_after)``.

    Background: prior to the gap-fill rewrite, ``dedupe_history`` ran
    READ-SIDE in ``get_ticker_history`` and applied the binary
    ticker-level rule (drop all Finnhub rows when any Zacks row was
    present). Writes preserved both sources verbatim on disk. After the
    rewrite, dedup happens at WRITE time so the on-disk parquet is
    canonical — but the existing file still carries the pre-rewrite
    overlap. This migration runs once, re-dedups the on-disk file,
    and stamps a flag so subsequent launches no-op.

    Dropped rows are NOT gone forever — the ``earnings_raw/`` audit
    layer preserves every fetched row per source, and the next per-
    source fill replays cleanly.

    ``force=True`` bypasses the flag (useful for tests + the GUI's
    "Verify Integrity → Auto-fix" path).
    """
    flag_path = _migration_flag_path()
    if not force and flag_path.exists():
        return (0, 0)
    df = load_earnings_history()
    if df is None or df.empty:
        try:
            config.atomic_write_text(flag_path, "ok\n")
        except OSError as exc:
            log.warning("migration flag write failed: %s", exc)
        return (0, 0)

    before = len(df)
    cleaned = dedupe_history(df)
    after = len(cleaned)
    if after < before:
        save_earnings_history(cleaned, sort=True, dedup=False)  # already deduped
        log.info(
            "gap_fill_dedup migration: dropped %d lower-priority rows "
            "(%d → %d). Originals preserved in earnings_raw/.",
            before - after, before, after,
        )
    try:
        config.atomic_write_text(flag_path, "ok\n")
    except OSError as exc:
        log.warning("migration flag write failed: %s", exc)
    return (before, after)


# Sentinel marking that the on-disk parquet has had the calendar-vs-fiscal
# duplicate cleanup applied. Separate flag from the gap-fill dedup above so
# existing installs (whose gap-fill flag is already set) still run this
# cleanup exactly once. v2 re-keys the collapse from report_date_proxy to
# source (finnhub-vs-fiscal-accurate), catching non-proxy finnhub rows that
# the v1 proxy-only pass missed; bumping the version re-runs it once more.
_CAL_DEDUP_FLAG_NAME = ".calendar_dedup_v2.done"


def _calendar_migration_flag_path() -> Path:
    return config.DATA_DIR / _CAL_DEDUP_FLAG_NAME


def migrate_calendar_dedup(*, force: bool = False) -> tuple[int, int]:
    """Drop calendar-normed finnhub rows that duplicate a fiscal-accurate
    (finviz/zacks) row in the same CALENDAR quarter, exactly once. Returns
    ``(rows_before, rows_after)``.

    Background: finnhub stores a non-calendar fiscal quarter under the
    calendar-quarter end, while finviz/zacks store it under the true
    fiscal-quarter end. The same earnings event therefore lands at two
    different ``period_ending`` values, so the per-(ticker, period_ending)
    dedup never collapsed them and the on-disk parquet accumulated phantom
    duplicate quarters (e.g. BBCP showed 8 quarters for the last year
    instead of 4). This holds for EVERY finnhub row, not just
    ``report_date_proxy=True`` ones. ``dedupe_history`` now drops the
    covered finnhub rows (see ``_calendar_dup_drop_mask``); this migration
    applies that cleanup to the existing on-disk file one time.

    Dropped rows are NOT lost — the ``earnings_raw/`` audit layer keeps
    every fetched finnhub record, and a future fill replays cleanly.

    ``force=True`` bypasses the flag (used by tests + the GUI's "Verify
    Integrity → Auto-fix" path).
    """
    flag_path = _calendar_migration_flag_path()
    if not force and flag_path.exists():
        return (0, 0)
    df = load_earnings_history()
    if df is None or df.empty:
        try:
            config.atomic_write_text(flag_path, "ok\n")
        except OSError as exc:
            log.warning("calendar_dedup flag write failed: %s", exc)
        return (0, 0)

    before = len(df)
    cleaned = dedupe_history(df)
    after = len(cleaned)
    if after < before:
        # Row set changed → refresh YoY so any row whose prior-year match
        # was a now-dropped duplicate is recomputed against what remains.
        cleaned = compute_yoy_columns(cleaned)
        save_earnings_history(cleaned, sort=True, dedup=False)  # already deduped
        log.info(
            "calendar_dedup migration: dropped %d calendar-vs-fiscal "
            "phantom rows (%d → %d). Originals preserved in earnings_raw/.",
            before - after, before, after,
        )
    try:
        config.atomic_write_text(flag_path, "ok\n")
    except OSError as exc:
        log.warning("calendar_dedup flag write failed: %s", exc)
    return (before, after)


# Sentinel marking that the on-disk parquet has been backfilled with the
# deeper finviz history already sitting in the raw layer (recovered when the
# cap was raised 5y → 10y). Network-free; reuses the raw audit layer.
_FINVIZ_BACKFILL_FLAG_NAME = ".finviz_backfill_v1.done"


def _finviz_backfill_flag_path() -> Path:
    return config.DATA_DIR / _FINVIZ_BACKFILL_FLAG_NAME


def migrate_backfill_finviz_history_from_raw(*, force: bool = False) -> tuple[int, int]:
    """One-time backfill of deeper finviz history from the raw audit layer
    into the consumer parquet, exactly once. Returns ``(rows_before,
    rows_after)``.

    Background: ``EARNINGS_HISTORY_YEARS`` was raised 5 → 10, but the
    on-disk consumer parquet was written under the old 5y cap so its finviz
    history is truncated on the old end. The finviz raw layer
    (``earnings_raw/finviz/``) preserves the FULL fetched history (~10y+),
    so we can recover the extra quarters WITHOUT re-scraping by replaying
    the raw rows through the exact production converter
    (``finviz_fill._record_to_history_dict``) at the new cutoff.

    Merge is add-and-dedup (not replace): existing rows are never dropped
    (so any consumer row whose raw file was pruned survives), the recovered
    older quarters are added, and ``dedupe_history`` collapses overlaps
    (finviz wins per slot; calendar-vs-fiscal collapse still applies).
    ``updated_at`` is preserved from each raw row's ``fetched_at`` so the
    smart-refresh staleness logic isn't reset by the backfill.

    ``force=True`` bypasses the flag (tests / manual re-run).
    """
    flag_path = _finviz_backfill_flag_path()
    if not force and flag_path.exists():
        return (0, 0)

    from .. import earnings_raw, finviz_fill  # lazy: finviz_fill imports us

    existing = load_earnings_history()
    before = 0 if existing is None else len(existing)

    try:
        raw = earnings_raw.read_raw(config.RAW_SOURCE_FINVIZ)
    except Exception as exc:
        log.warning("finviz_backfill: raw read failed: %s", exc)
        raw = None
    if raw is None or raw.empty:
        # Audit 2026-08-12 (INT-9): do NOT stamp the sentinel here. Stamping on
        # the no-data path permanently consumed a ONE-SHOT migration whenever it
        # ran against an empty/unreadable data dir — which already happened: the
        # source tree carried all four sentinels and no history parquet at all.
        # Leaving the sentinel unset lets a later launch (with data present, or
        # with the raw layer repopulated) still do the work. Re-running when
        # there is genuinely nothing to do costs one cheap read.
        log.info(
            "finviz_backfill: no raw finviz captures available — leaving the "
            "migration unstamped so it can run once data is present"
        )
        return (before, before)

    # Latest fetch wins per (symbol, fiscal_end_date) so a re-fetched
    # quarter uses its newest values. NB: column name must be a valid
    # identifier (no leading underscore) so DataFrame.itertuples exposes it
    # as an attribute rather than a positional rename.
    raw = raw.copy()
    raw["fa_ts"] = pd.to_datetime(raw.get("fetched_at"), errors="coerce")
    raw = raw.sort_values("fa_ts").drop_duplicates(
        subset=["symbol", "fiscal_end_date"], keep="last",
    )

    cutoff = pd.Timestamp.today().normalize() - pd.DateOffset(
        years=config.EARNINGS_HISTORY_YEARS,
    )
    now = datetime.now()

    def _nn(v):
        # The raw parquet stores missing values as NaN/NaT, but
        # _record_to_history_dict (built for the finviz API shape) tests
        # ``is None`` — and ``NaN is None`` is False, so a NaN epsActual
        # would slip past its forward-estimate filter and write a
        # reported_eps=NaN row. Convert NaN/NaT → None so the converter
        # filters estimate-only rows exactly like the live fetch path.
        try:
            return None if pd.isna(v) else v
        except (TypeError, ValueError):
            return v

    rebuilt: list[dict] = []
    for r in raw.itertuples(index=False):
        entry = {
            "epsActual": _nn(getattr(r, "eps_actual", None)),
            "epsEstimate": _nn(getattr(r, "eps_estimate", None)),
            "salesActual": _nn(getattr(r, "sales_actual", None)),
            "salesEstimate": _nn(getattr(r, "sales_estimate", None)),
            "earningsDate": _nn(getattr(r, "earnings_date", None)),
            "fiscalEndDate": _nn(getattr(r, "fiscal_end_date", None)),
        }
        hd = finviz_fill._record_to_history_dict(
            entry, queried_symbol=str(getattr(r, "symbol", "") or ""),
            cutoff=cutoff, now=now,
        )
        if hd is None:
            continue
        fa = getattr(r, "fa_ts", None)
        if fa is not None and pd.notna(fa):
            hd["updated_at"] = fa  # preserve real fetch time (staleness)
        rebuilt.append(hd)

    if not rebuilt:
        # Audit 2026-08-12 (INT-9): raw captures existed but none converted, so
        # there was nothing to recover. Unlike the no-raw case above this IS a
        # real answer (the converter saw the data and rejected it), so stamping
        # is legitimate — a re-run would reach the same conclusion.
        try:
            config.atomic_write_text(flag_path, "ok\n")
        except OSError as exc:
            log.warning("finviz_backfill flag write failed: %s", exc)
        return (before, before)

    new_df = pd.DataFrame(rebuilt, columns=COLUMNS)
    # Stamp the replayed rows exactly as a live fill would.
    #
    # This path used to bypass the EPS guard entirely, and that is precisely how
    # ABTC's artifacts came back: the eps_sanitize pass cleaned the store, then
    # a later launch replayed these same raw rows straight past it, through a
    # save that applied only the absolute cap. Because both were one-shot
    # sentinel-gated migrations that stamp independently, a backfill deferred to
    # a later launch (it bails unstamped when no raw captures exist yet) landed
    # AFTER sanitize had permanently retired — and `updated_at` is carried from
    # the raw row, so the result looked like a row an earlier fill had blessed.
    new_df = sanitize_eps_artifacts(new_df)
    if existing is not None and not existing.empty:
        combined = pd.concat([existing, new_df], ignore_index=True)
    else:
        combined = new_df
    combined = dedupe_history(combined)
    combined = compute_yoy_columns(combined)
    after = len(combined)
    save_earnings_history(combined, sort=True, dedup=False)  # already deduped
    log.info(
        "finviz_backfill migration: %d → %d rows (+%d recovered from raw "
        "at the %dy cap).",
        before, after, after - before, config.EARNINGS_HISTORY_YEARS,
    )
    try:
        config.atomic_write_text(flag_path, "ok\n")
    except OSError as exc:
        log.debug("finviz_backfill flag write failed: %s", exc)
    return (before, after)


# ──────────────────────────────────────────────────────────────────────
# 9.1.0: one-time removal of rows whose quarter ends after its report date
# ──────────────────────────────────────────────────────────────────────

_IMPOSSIBLE_PERIODS_FLAG_NAME = ".impossible_periods_v1.done"
IMPOSSIBLE_PERIODS_BACKUP_NAME = "earnings_history.parquet.pre_impossible_periods_v1"
IMPOSSIBLE_PERIODS_CSV_NAME = "impossible_period_rows_removed_v1.csv"


def _impossible_periods_flag_path() -> Path:
    return config.DATA_DIR / _IMPOSSIBLE_PERIODS_FLAG_NAME


def migrate_drop_impossible_periods(*, force: bool = False) -> int:
    """Remove, once, every stored row whose quarter ends after its report
    date (see ``store.impossible_period_mask``). Returns the number removed.

    Signed off by the owner (2026-12-04) as a store change. Before anything
    is written, the parquet is copied to ``IMPOSSIBLE_PERIODS_BACKUP_NAME``
    (never overwritten if it already exists) and every removed row is listed
    in ``IMPOSSIBLE_PERIODS_CSV_NAME``, both in the data folder. Only those
    rows change; the YoY columns are recomputed because a removed row can be
    a neighbour's prior-year quarter. `save_earnings_history` refuses new ones
    from then on, so this never needs to run again.

    Not stamped when there is no readable history (the INT-9 rule: never
    consume a one-shot migration against an empty or unreadable store)."""
    from .store import history_read_failed, impossible_period_mask
    flag = _impossible_periods_flag_path()
    if flag.exists() and not force:
        return 0
    df = load_earnings_history()
    if df is None or df.empty or history_read_failed():
        log.info("impossible-period pass: no readable history - not stamped")
        return 0
    bad = impossible_period_mask(df)
    n = int(bad.sum())
    if n:
        src = config.EARNINGS_HISTORY_PARQUET
        backup = config.DATA_DIR / IMPOSSIBLE_PERIODS_BACKUP_NAME
        if not backup.exists():
            tmp = backup.with_name(backup.name + ".tmp")
            tmp.write_bytes(src.read_bytes())
            tmp.replace(backup)
        removed = df.loc[bad].sort_values(["ticker", "period_ending"])
        config.atomic_write_text(config.DATA_DIR / IMPOSSIBLE_PERIODS_CSV_NAME,
                                 removed.to_csv(index=False))
        kept = df.loc[~bad].reset_index(drop=True)
        # YoY is recomputed only for the tickers that lost a row. A store-wide
        # recompute would also rewrite stored YoY that was already stale
        # (measured on the 2026-12-04 store: ~1,400 values, all with no effect
        # on scans, which recompute YoY themselves) - a change nobody signed
        # off. The next fill's finalize refreshes those as it always has.
        hit = kept["ticker"].isin(set(removed["ticker"]))
        if hit.any():
            redo = compute_yoy_columns(kept.loc[hit].copy())
            for col in ("yoy_eps_pct", "yoy_rev_pct"):
                if col in redo.columns:
                    kept.loc[hit, col] = redo[col].to_numpy()
        save_earnings_history(kept, sort=True, dedup=False)
        by_source = removed["source"].value_counts().to_dict() \
            if "source" in removed.columns else {}
        log.info(
            "impossible-period pass: removed %d row(s) whose quarter ends after "
            "its report date (%s; %d ticker(s)). Backup: %s. List: %s.",
            n, ", ".join(f"{k} {v}" for k, v in sorted(by_source.items())),
            removed["ticker"].nunique(), backup.name, IMPOSSIBLE_PERIODS_CSV_NAME)
    else:
        log.info("impossible-period pass: no such rows")
    try:
        config.atomic_write_text(flag, "ok\n")
    except OSError as exc:
        log.warning("impossible-period flag write failed: %s", exc)
    return n


# Sentinel marking that the on-disk parquet has had the price-relative EPS
# artifact sanitization applied once.
_EPS_SANITIZE_FLAG_NAME = ".eps_sanitize_v1.done"


def _eps_sanitize_flag_path() -> Path:
    return config.DATA_DIR / _EPS_SANITIZE_FLAG_NAME


# NOTE: a `_load_current_prices` helper used to live here, returning each
# ticker's LATEST close. It was the input to the old EPS guard and is the exact
# shape of the basis bug described above `EPS_FLAG_NONE` — a restated historical
# EPS judged against a present-day price. It is deliberately gone rather than
# left unused, so it cannot be reached for again. Use `_period_prices`.


def migrate_sanitize_absurd_eps(*, force: bool = False) -> tuple[int, int]:
    """Stamp ``eps_flag`` across the WHOLE store, price-relative. Returns
    ``(rows_flagged, candidate_tickers_priced)``.

    Each candidate row is compared against the close on its own
    ``period_ending``, so EPS and price carry the same cumulative split factor
    and the ratio is basis-invariant. Rows with no contemporaneous close fall
    back to the absolute cap alone; rows inside it are left unflagged.

    NO VALUE IS ALTERED. This previously nulled the EPS columns on every row it
    judged, which destroyed correct data — a heavily reverse-split nano-cap's
    enormous per-share EPS is the real as-reported figure restated onto the
    current share basis, and its cached price for the same quarter carries the
    identical factor. See the module note above ``EPS_FLAG_NONE``.

    RUNS EVERY LAUNCH — this is no longer a one-shot migration, and that is the
    structural fix for how ABTC's artifacts came back.

    Two sentinel-gated one-shot migrations, where one's output is the other's
    input, only stay correctly ordered WITHIN a single launch. The finviz
    backfill bails without stamping when no raw captures exist yet, so it can
    land on a later launch — after this pass has permanently retired. That is
    exactly what happened: `.eps_sanitize_v1.done` is stamped 19:23 and
    `.finviz_backfill_v1.done` 19:24, in the opposite order to the source, which
    can only mean two different launches.

    Making this recurring removes the hazard outright: whatever any other writer
    reintroduces, the next launch re-stamps it. That is only safe because
    flagging is idempotent and alters no value — it could never have been done
    while this nulled rows. Cost is one OHLCV read per candidate ticker (~537 on
    the current store), not per row.

    The sentinel is still written, as a last-run marker only. ``force`` is
    retained for callers and no longer gates anything.
    """
    flag_path = _eps_sanitize_flag_path()
    df = load_earnings_history()
    if df is None or df.empty:
        # Audit 2026-08-12 (INT-9): do NOT stamp on the no-data path — that
        # permanently consumes a one-shot migration against an empty or
        # unreadable data dir (which has already happened once in this project).
        log.info(
            "eps_sanitize: no history to sanitize — leaving the migration "
            "unstamped so it can run once data is present"
        )
        return (0, 0)

    # Pre-screen candidates (any |reported_eps| above a low bar) so OHLCV is
    # read only for names that could possibly be implausible. Legit EPS rarely
    # exceeds ~$20/share except high-priced stocks, which the price-relative
    # rule then spares.
    ae = pd.to_numeric(df["reported_eps"], errors="coerce").abs()
    cand = ae > 20
    cand_tickers = sorted(set(df.loc[cand, "ticker"].astype(str)))
    prices = pd.Series(np.nan, index=df.index, dtype="float64")
    if cand.any():
        got = _period_prices(df.loc[cand])
        prices.loc[got.index] = got

    before = (
        df["eps_flag"].astype("object").fillna(EPS_FLAG_NONE)
        if "eps_flag" in df.columns
        else pd.Series(EPS_FLAG_NONE, index=df.index, dtype="object")
    )
    df = apply_eps_flags(df, prices=prices)
    n = int((df["eps_flag"] != EPS_FLAG_NONE).sum())

    # Write only on an actual verdict change. Two reasons this matters now the
    # pass is recurring: an unchanged store must not rewrite 12 MB and rotate a
    # backup on every launch, and a row whose verdict CLEARS (its price moved)
    # has to be persisted too — keying the write on "anything is flagged" would
    # silently strand stale flags forever.
    changed = int((before.to_numpy() != df["eps_flag"].to_numpy()).sum())
    if changed:
        df = compute_yoy_columns(df)
        save_earnings_history(df, sort=True, dedup=False)
        log.info(
            "eps_flag pass: %d verdict(s) changed; %d row(s) now flagged "
            "across %d candidate ticker(s). No values were altered.",
            changed, n, len(cand_tickers),
        )
    else:
        log.debug("eps_flag pass: no verdict changed (%d flagged)", n)
    try:
        config.atomic_write_text(flag_path, "ok\n")
    except OSError as exc:
        log.warning("eps_sanitize flag write failed: %s", exc)
    return (n, len(cand_tickers))
