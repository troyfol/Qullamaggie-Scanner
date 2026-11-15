"""Shared constants: the column order, source priority, slot-merge column sets and the process-wide write lock.

Part of the `earnings_history` package (split from one module in v9.0.0;
every name is still importable as `earnings_history.<name>`).
"""
from __future__ import annotations

import threading

# Process-wide lock that serializes the read-modify-write cycle on
# earnings_history.parquet. The on-disk write itself is already atomic
# (via config.atomic_write_parquet), but the load → merge → save cycle
# spans multiple operations: without this lock, the Zacks + Finnhub
# fill workers running concurrently can each load the same snapshot,
# each merge their pending rows, and the second writer overwrites the
# first writer's appended rows. The lock is re-entrant so a single
# worker doing multiple flushes (or a finalize-after-flush path) won't
# self-deadlock. Acquired by _flush_pending_to_disk here and by the
# matching flush helper in finnhub_fill.py.
HISTORY_WRITE_LOCK = threading.RLock()

# Canonical column order — used for both schema validation and the column
# layout of newly-built DataFrames.
#
# Phase 1 of Finnhub augmentation added `report_date_proxy` (bool):
# True when `report_date` is a fallback (period_ending used because the
# upstream didn't supply an announcement date). Always False for Zacks
# rows (Zacks gives real announcement dates). Will be True for Finnhub
# /stock/earnings rows that fall outside the calendar's announcement
# window in Phase 2.
COLUMNS: list[str] = [
    "ticker", "period_ending", "report_date", "report_time",
    "estimated_eps", "reported_eps", "surprise_eps", "surprise_eps_pct",
    "estimated_rev", "reported_rev", "surprise_rev", "surprise_rev_pct",
    "source", "updated_at", "report_date_proxy",
    # YoY %: computed at fill-finalize time from same-quarter-prior-year
    # row in this same parquet. NaN when the prior-year row is absent or
    # its denominator value is 0. See `compute_yoy_columns`.
    "yoy_eps_pct", "yoy_rev_pct",
    # Provenance of the two REPORTED actuals (audit 2026-08-16, F13).
    # `source` remains the row's winning source and is still the
    # (ticker, source) flush key; these say where `reported_eps` and
    # `reported_rev` actually came from, which can now differ from each other
    # and from `source`. NA when the row has no such value.
    #
    # The estimate / surprise columns need no provenance column of their own:
    # they are finviz-only by construction (see `strip_foreign_estimates`), so
    # a non-null value there is always finviz.
    #
    # DELIBERATELY APPENDED at the end rather than placed next to `source`:
    # the Morning Scanner repo reads this parquet, and appending leaves every
    # existing column at its existing position.
    "eps_source", "rev_source",
    # Why a row's EPS looked implausible, "" when it did not. Replaces the old
    # behaviour of NULLING those rows — see `flag_eps_basis`. Appended at the
    # end for the same Morning Scanner reason as the two above.
    "eps_flag",
]

# Reported actuals mix freely across sources, per column. All three quote the
# same adjusted / non-GAAP basis (the GAAP EDGAR source was removed
# 2026-05-31), so a quarter may legitimately carry a zacks `reported_eps`
# alongside a finnhub `reported_rev`. Each value is taken from the
# highest-priority row in the slot that actually has it.
#
# The estimate-derived columns are in this list too, but they can only ever
# yield finviz values by the time it runs — `strip_foreign_estimates` has
# already nulled everyone else's.
_MERGEABLE_VALUE_COLS: tuple[str, ...] = (
    "estimated_eps", "reported_eps", "surprise_eps", "surprise_eps_pct",
    "estimated_rev", "reported_rev", "surprise_rev", "surprise_rev_pct",
    "yoy_eps_pct", "yoy_rev_pct",
)

# (provenance column, the reported value it describes).
_REPORTED_SOURCES: tuple[tuple[str, str], ...] = (
    ("eps_source", "reported_eps"),
    ("rev_source", "reported_rev"),
)

# The estimate and the surprise are ONE source's opinion and are inextricably
# paired: the surprise is literally `actual − estimate`, and the surprise
# percentage divides by that same estimate. Mixing providers across the pair
# would state a relationship nobody computed, so the whole estimate-derived
# cluster comes from a single source.
#
# finviz is the choice: it is the top-priority source, it derives its surprise
# from its own actual and estimate, and it covers ~99% of slots. The other
# sources' estimate/surprise values are still SCRAPED — still preserved
# verbatim in the earnings_raw audit layer, and still compared by the
# cross-source disagreement report — they are simply never persisted to the
# consumer parquet. See `strip_foreign_estimates`.
#
# (This is the same six-column set the pre-F13 code called
# `_ESTIMATE_BACKFILL_COLS`; the grouping was already recognised, it just
# wasn't pinned to one provider.)
ESTIMATE_SOURCE = "finviz"
_ESTIMATE_COLUMNS: tuple[str, ...] = (
    "estimated_eps", "surprise_eps", "surprise_eps_pct",
    "estimated_rev", "surprise_rev", "surprise_rev_pct",
)

# Quarterly cadence is ~90 days; allow up to 135 days between consecutive
# period_endings before treating the gap as a "missing quarter" that
# breaks a consecutive-beats streak (per spec §9.1).
_MAX_QUARTER_GAP_DAYS = 135


# ──────────────────────────────────────────────────────────────────────
# Lookup helpers
# ──────────────────────────────────────────────────────────────────────

# Per-(ticker, period_ending) source priority. Lowest integer wins.
# Reorder via tuple position — adding a new source means adding it here.
# Public chain order (most authoritative first):
#   finviz — adjusted / non-GAAP EPS + real announcement dates/times;
#            matches Zacks ~98% to the penny with finer revenue precision
#   zacks  — adjusted / non-GAAP EPS, real announcement dates
#   finnhub — adjusted / non-GAAP EPS (matches Zacks), calendar-quarter normed
# (SEC EDGAR / GAAP source removed 2026-05-31; finviz added top-priority.)
_SOURCE_PRIORITY: dict[str, int] = {
    "finviz": 0,
    "zacks": 1,
    "finnhub": 2,
}
_SOURCE_PRIORITY_FALLBACK = 99
