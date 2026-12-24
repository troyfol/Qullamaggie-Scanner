"""
Earnings date cache data layer.

Stores last/next earnings dates per ticker.
Storage: scanner_data/earnings_dates.parquet

Phase 3 of Finnhub augmentation: this module is now schema/IO only.
The bulk (Nasdaq) and targeted (yfinance) fill code has moved to
``nasdaq_fill.py`` and ``yahoo_fill.py`` respectively, and the legacy
"Finnhub-via-/calendar/earnings then fall back to yfinance" branch
has been deleted — Finnhub now has its own dedicated deep-history
module (``finnhub_fill.py``).

Schema (Phase 1 added the ``source`` column; audit 2026-08-12 / INT-4 added
``last_source`` / ``next_source``):

    ticker          string
    last_earnings   datetime64[ns]
    next_earnings   datetime64[ns]
    updated_at      datetime64[ns]
    source          string         "zacks_derived" | "finnhub_derived" |
                                   "nasdaq" | "yahoo" | "zacks+yahoo_aug"
                                   etc. — set by writer.
    last_source     string         RAW origin of last_earnings ("finviz",
                                   "nasdaq", …). NA on rows written before
                                   the column existed.
    next_source     string         RAW origin of next_earnings. NA likewise.

``source`` is a COMPOUND, MUTABLE label the reconciler rewrites on every pass.
It was also the only provenance the reconciler had to read its own inputs back
out of, which destroyed data: ``reconcile`` matched ``source == "finviz"``
exactly, then relabelled that row ``finviz_derived``, so the *second* pass
found no finviz input and NaT'd the forward date finviz alone supplies. The
live store showed 1,500 of 1,505 ``_derived`` rows with no ``next_earnings``.
``last_source`` / ``next_source`` are the immutable per-position origins, so
each pass is idempotent and nasdaq/yahoo attribution survives relabelling.

Source values stamped by the active fill paths:

  * nasdaq_fill.bulk_fill_nasdaq        → "nasdaq"
  * yahoo_fill.targeted_fill_yahoo      → "yahoo"
  * yahoo_fill.spot_fill_yahoo          → "yahoo"
  * earnings_reconcile.reconcile_earnings_dates → "zacks_derived" /
        "zacks+yahoo_aug" / source-passthrough
"""

import logging
import threading

import pandas as pd

from . import config, safe_store

log = logging.getLogger("scanner.earnings")

# Canonical column order for earnings_dates.parquet.
COLUMNS: list[str] = ["ticker", "last_earnings", "next_earnings",
                      "updated_at", "source", "last_source", "next_source"]

# Per-position provenance columns (audit INT-4). Absent on any row written
# before 2026-08-12; readers must treat NA as "fall back to `source`".
POSITION_SOURCE_COLUMNS: tuple[str, str] = ("last_source", "next_source")

# Serializes the load→modify→save cycle on earnings_dates.parquet. Mirrors
# earnings_history.HISTORY_WRITE_LOCK: the launch-time smart refresh runs the
# finviz + zacks fill workers concurrently and both write this cache (finviz
# via _merge_and_save, the reconciler via save_earnings_cache), so without a
# shared lock the second writer's read-modify-write silently drops the first's
# rows. Re-entrant so a single thread re-entering (e.g. a flush nested in a
# reconcile) won't self-deadlock. Import this object — never make a second one.
DATES_WRITE_LOCK = threading.RLock()


# ---------------------------------------------------------------------------
# Load / Save
# ---------------------------------------------------------------------------

def load_earnings_cache() -> pd.DataFrame | None:
    """Read earnings_dates.parquet.  Returns None if file does not exist.

    For backward compat, rows missing the ``source`` column (legacy
    files written before Phase 1) are stamped ``"legacy"``.
    """
    path = config.EARNINGS_PARQUET
    if not path.exists():
        return None
    # Retry once on a read failure: the common cause on Windows is a transient
    # sharing-violation while another thread's os.replace swaps the file in. A
    # genuinely corrupt file still falls through to None after the retry.
    # (10.0.0: the shared retry of safe_store.py.)
    try:
        df = safe_store.read_existing(path)
    except safe_store.StoreUnreadable as exc:
        log.warning("Failed to read earnings_dates.parquet: %s", exc)
        return None
    if df is None:
        return None

    # Ensure datetime columns are tz-naive. Guard the dtype first — a column
    # stored as object/all-null (torn write, legacy/empty file) has no `.dt`
    # accessor, and an unguarded `.dt.tz` would raise and (via the old broad
    # except) blank the whole cache. Mirrors load_earnings_history's guard.
    for col in ("last_earnings", "next_earnings", "updated_at"):
        if col in df.columns and pd.api.types.is_datetime64_any_dtype(df[col]):
            try:
                if df[col].dt.tz is not None:
                    df[col] = df[col].dt.tz_localize(None)
            except (AttributeError, TypeError):
                pass
    if "source" not in df.columns:
        df["source"] = "legacy"
    else:
        df["source"] = df["source"].fillna("legacy")
    # Present-but-null on every pre-INT-4 row. Materialise the columns so
    # readers can test them uniformly; NA keeps meaning "unknown — fall back
    # to the compound `source` label", which is what the reconciler does.
    for col in POSITION_SOURCE_COLUMNS:
        if col not in df.columns:
            df[col] = pd.NA
    return df


def save_earnings_cache(df: pd.DataFrame) -> None:
    """Write earnings_dates.parquet (atomic temp-file rename)."""
    config.atomic_write_parquet(
        df, config.EARNINGS_PARQUET, engine="pyarrow", index=False,
    )


# ---------------------------------------------------------------------------
# Per-source date store (audit 2026-08-16, F4)
# ---------------------------------------------------------------------------
#
# `earnings_dates.parquet` holds ONE row per ticker, so every date source —
# nasdaq, yahoo, and finviz's forward date — wrote into the same row. Whichever
# fill ran last won the value, and the reconciler could only ever read that one
# collapsed row back. The documented priority chain (nasdaq > yahoo > finviz >
# zacks > finnhub) therefore never got a chance to apply to the date-backed
# sources: it was decided by fill order.
#
# The three history-backed sources never had this problem, because
# earnings_history.parquet retains a row per source and the reconciler
# re-derives each source's contribution independently. This gives the date
# sources the same thing: a long-form store keyed (ticker, source), which the
# reconciler reads and collapses into the one-row-per-ticker consumer file.
#
# The consumer file's shape is UNCHANGED, so scanner/GUI readers need no edits.

SOURCE_COLUMNS: list[str] = ["ticker", "source", "last_earnings",
                            "next_earnings", "updated_at"]

# Serializes the load→merge→save cycle on the per-source store, exactly like
# DATES_WRITE_LOCK does for the consumer file.
SOURCE_WRITE_LOCK = threading.RLock()


def load_source_dates() -> pd.DataFrame | None:
    """Read earnings_dates_by_source.parquet. None if it doesn't exist yet
    (a fresh install, or a store written before F4)."""
    path = config.earnings_source_parquet()
    if not path.exists():
        return None
    try:
        df = safe_store.read_existing(path)
    except safe_store.StoreUnreadable as exc:
        log.warning("%s", exc)
        return None
    if df is None:
        return None
    for col in ("last_earnings", "next_earnings", "updated_at"):
        if col in df.columns and pd.api.types.is_datetime64_any_dtype(df[col]):
            try:
                if df[col].dt.tz is not None:
                    df[col] = df[col].dt.tz_localize(None)
            except (AttributeError, TypeError):
                pass
    return df


def save_source_dates(df: pd.DataFrame) -> None:
    keep = [c for c in SOURCE_COLUMNS if c in df.columns]
    out = df[keep + [c for c in df.columns if c not in keep]]
    config.atomic_write_parquet(
        out, config.earnings_source_parquet(), engine="pyarrow", index=False,
    )


def record_source_dates(rows: list[dict], source: str,
                        withdrawn: dict | None = None) -> None:
    """Upsert this source's ``(ticker, last, next)`` observations.

    Keyed on ``(ticker, source)``, so a nasdaq sweep can never overwrite what
    yahoo reported and vice versa — which is the whole point of F4.

    A NULL date does not erase a known one, mirroring `_collapse_by_ticker`:
    finviz writes only a forward date, and NaT there means "this fill didn't
    learn it", never "it was cleared".

    10.0.1 (BUG-10.0.1-01): what a source took back itself is named in
    ``withdrawn``, ``{ticker: last_earnings it no longer lists}``. That date is
    dropped from this source's row, and only when it is still the one stored.
    """
    if not rows:
        return
    new_df = pd.DataFrame(rows)
    if "ticker" not in new_df.columns:
        return
    new_df["source"] = source
    for col in ("last_earnings", "next_earnings", "updated_at"):
        if col in new_df.columns:
            new_df[col] = pd.to_datetime(new_df[col], errors="coerce")
        else:
            new_df[col] = pd.NaT
    new_df = new_df[[c for c in SOURCE_COLUMNS if c in new_df.columns]]

    path = config.earnings_source_parquet()
    with SOURCE_WRITE_LOCK:
        base = load_source_dates()
        if base is None and path.exists():
            # 10.0.0 (BUG-9.7.2-07): there, but unreadable. It used to be
            # replaced by these rows alone.
            safe_store.hold(path, new_df, f"{path.name} can't be read")
            return
        new_df = safe_store.with_held(path, new_df)
        if withdrawn and base is not None and not base.empty:
            gone = (base["source"].astype(str) == source) & (
                base["last_earnings"] == pd.to_datetime(base["ticker"].map(withdrawn)))
            base.loc[gone, "last_earnings"] = pd.NaT
        if base is not None and not base.empty:
            combined = pd.concat([base, new_df], ignore_index=True)
        else:
            combined = new_df
        # Newest row per (ticker, source) wins its identity; each DATE falls
        # back through older rows independently so a partial observation can't
        # blank the other position.
        combined = _collapse_by_keys(combined, ["ticker", "source"])
        try:
            save_source_dates(combined)
        except Exception as exc:
            safe_store.hold(path, new_df, f"{path.name} can't be written ({exc})")
            raise


def _collapse_by_keys(combined: pd.DataFrame, keys: list[str]) -> pd.DataFrame:
    """One row per key tuple, newest wins — except that a NULL date never
    overwrites a known one. Generalisation of `_collapse_by_ticker`."""
    if combined.empty or not combined.duplicated(subset=keys).any():
        return combined.reset_index(drop=True)
    newest = combined.drop_duplicates(subset=keys, keep="last").set_index(keys)
    for col in ("last_earnings", "next_earnings"):
        if col in combined.columns:
            newest[col] = combined.groupby(keys)[col].last().reindex(
                newest.index)
    return newest.reset_index()


def source_dates_lookup(
    source: str, df: pd.DataFrame | None = None,
) -> dict:
    """``{ticker: (last, next)}`` for one source, straight off the per-source
    store. Replaces the label-matching heuristics the reconciler needed when
    every source shared one row."""
    if df is None:
        df = load_source_dates()
    if df is None or df.empty or "source" not in df.columns:
        return {}
    sub = df.loc[df["source"].astype(str) == source]
    if sub.empty:
        return {}
    return {
        str(t): (last, nxt)
        for t, last, nxt in zip(sub["ticker"], sub["last_earnings"],
                                sub["next_earnings"])
        if isinstance(t, str) or t is not None
    }


def get_earnings_dates(
    ticker: str, earnings_df: pd.DataFrame
) -> tuple[pd.Timestamp | None, pd.Timestamp | None]:
    """Return (last_earnings, next_earnings) for a ticker, or (None, None)."""
    if earnings_df is None or earnings_df.empty:
        return None, None
    match = earnings_df.loc[earnings_df["ticker"] == ticker]
    if match.empty:
        return None, None
    row = match.iloc[0]
    last_e = row.get("last_earnings")
    next_e = row.get("next_earnings")
    last_e = None if pd.isna(last_e) else pd.Timestamp(last_e)
    next_e = None if pd.isna(next_e) else pd.Timestamp(next_e)
    return last_e, next_e


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _collapse_by_ticker(combined: pd.DataFrame) -> pd.DataFrame:
    """One row per ticker, newest wins — except that a NULL date never
    overwrites a known one (audit 2026-08-12, INT-4).

    A plain ``keep="last"`` let a raw fill that learned only ONE position erase
    the other. ``finviz_fill`` writes ``last_earnings=NaT`` with the forward
    date, so every finviz fill wiped the ``last_earnings`` a nasdaq sweep had
    put there — and ``find_smart_refresh_candidates`` keys Rule B on
    ``last_earnings``, so losing it demoted the ticker to the slower refresh
    cadence. The selector was degrading itself.

    NaT here means "this fill didn't learn it", never "it was cleared": no code
    path deliberately clears a date, and the reconciler re-derives the whole
    row under its own lock rather than going through this helper.
    """
    if combined.empty or not combined["ticker"].duplicated().any():
        return combined.reset_index(drop=True)
    # Row identity (source, updated_at, …) comes from the newest row; each date
    # falls back through older rows independently. groupby().last() skips nulls,
    # and preserves input order within a group, so "last" is the newest
    # non-null — correct even when a ticker appears three or more times.
    newest = combined.drop_duplicates(
        subset=["ticker"], keep="last").set_index("ticker")
    for col in ("last_earnings", "next_earnings"):
        if col in combined.columns:
            newest[col] = combined.groupby("ticker")[col].last().reindex(
                newest.index)
    return newest.reset_index()


def _merge_and_save(new_rows: list[dict], existing: pd.DataFrame | None,
                    *, source: str | None = None,
                    withdrawn: dict | None = None):
    """Merge new earnings rows with existing cache and save.

    Audit 2026-08-16 (F4): also records the rows in the per-source store when
    ``source`` is given, so the reconciler can tell whose date is whose. The
    consumer-file write is unchanged, which keeps a fill's result visible
    immediately even before the reconcile that follows it. ``withdrawn``: see
    `record_source_dates`.
    """
    if not new_rows:
        return
    if source:
        try:
            record_source_dates(new_rows, source, withdrawn)
        except Exception as exc:      # never let provenance break a fill
            log.warning("per-source date record failed for %s: %s",
                        source, exc)
    new_df = pd.DataFrame(new_rows)
    # Ensure datetime columns
    for col in ("last_earnings", "next_earnings", "updated_at"):
        if col in new_df.columns:
            new_df[col] = pd.to_datetime(new_df[col], errors="coerce")
    # Backfill source if any caller forgot — should not happen post-Phase 1,
    # but defends against tests/fixtures built before the column existed.
    if "source" not in new_df.columns:
        new_df["source"] = "unknown"

    with DATES_WRITE_LOCK:
        # Prefer the freshest on-disk snapshot (read inside the lock) over the
        # caller's possibly-stale `existing`, so a concurrent writer's rows are
        # not lost. Fall back to `existing` only when no file is present yet
        # (first write / in-memory test paths).
        if config.EARNINGS_PARQUET.exists():
            base = load_earnings_cache()
            if base is None:
                # File exists but is unreadable even after the retry — refuse
                # to overwrite it with only the new rows (that would truncate
                # the whole cache). Defer; the next flush retries.
                safe_store.hold(config.EARNINGS_PARQUET, new_df,
                                "earnings_dates.parquet unreadable — deferring the merge "
                                "to avoid truncating the cache")
                return
        else:
            base = existing

        new_df = safe_store.with_held(config.EARNINGS_PARQUET, new_df)
        if base is not None and not base.empty:
            combined = pd.concat([base, new_df])
            combined = _collapse_by_ticker(combined)
        else:
            combined = new_df
        save_earnings_cache(combined)


# Fill orchestration moved out of this module in Phase 3:
#   * Nasdaq calendar bulk → ``nasdaq_fill.bulk_fill_nasdaq``
#   * Yahoo (yfinance) targeted/spot → ``yahoo_fill.targeted_fill_yahoo``
#                                       / ``yahoo_fill.spot_fill_yahoo``
#   * Finnhub deep history → ``finnhub_fill.bulk_fill_finnhub`` /
#                            ``gap_fill_finnhub`` / ``spot_fill_finnhub``
# This module is now schema/IO only.
