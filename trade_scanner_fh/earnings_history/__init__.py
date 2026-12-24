"""Per-quarter earnings history data layer (Zacks-fork addition).

Stores **full quarterly history** (EPS + revenue actuals + estimates +
surprises) for every ticker the user has fetched. Mirrors the
earnings_cache.py pattern but with a much wider per-row schema.

Source reporting basis
----------------------
All EPS/revenue sources that write earnings_history.parquet quote the
*adjusted / non-GAAP* (Street) basis, verified empirically against the
live parquet: finviz ``epsActual`` matches Zacks ~98% to the penny, and
Zacks vs Finnhub agree to the penny at the median. The GAAP source (SEC
EDGAR) was removed 2026-05-31 — GAAP figures aren't useful for this
scanner's trading use case — so no basis mixing exists in the parquet.

    Source   | Writes EPS/Rev into     | Basis              | Estimates/surprise?
    ---------|-------------------------|--------------------|--------------------
    finviz   | earnings_history.parquet| adjusted / non-GAAP| yes
    zacks    | earnings_history.parquet| adjusted / non-GAAP| yes
    finnhub  | earnings_history.parquet| adjusted / non-GAAP| yes
    nasdaq   | earnings_dates.parquet  | n/a (dates only)   | no
    yahoo    | earnings_dates.parquet  | n/a (dates only)   | no

Storage:  scanner_data/earnings_history.parquet
Schema (per TINYEARNINGS_FORK.md §3.1):

    ticker             string
    period_ending      datetime64[ns]   fiscal-quarter end
    report_date        datetime64[ns]   announcement date (market-mover)
    report_time        string           Open / Close / Market / Unknown
    estimated_eps      float64
    reported_eps       float64
    surprise_eps       float64          reported − estimated ($)
    surprise_eps_pct   float64          surprise as percent (5.34 = "5.34%")
    estimated_rev      float64          revenue (millions $ as Zacks reports)
    reported_rev       float64
    surprise_rev       float64
    surprise_rev_pct   float64
    source             string           "zacks" | "yahoo" — set by writer
    updated_at         datetime64[ns]   when this row was last (re)written

Sort on save: (ticker ASC, period_ending DESC) so most-recent-quarter is
always first within a ticker's slice.

Public API (mirrors earnings_cache.py):
    load_earnings_history()        -> pd.DataFrame | None
    save_earnings_history(df)      -> None  (atomic)
    get_ticker_history(t, df)      -> pd.DataFrame  (sorted period_ending DESC)
    get_most_recent_quarter(t, df) -> pd.Series | None
    compute_consecutive_beats(...) -> int
    find_cross_source_disagreements(df, ...) -> pd.DataFrame  (report-only)
    report_cross_source_disagreements(df)    -> pd.DataFrame  (+ CSV + log)

Bulk + targeted fills via Zacks:
    bulk_fill_zacks(...)
    targeted_fill_zacks(...)

Both fills update earnings_dates.parquet at every flush so the existing
Days Since / Days Until ER filters stay in sync. Phase 4's
earnings_reconcile.py will supersede this Zacks-only reconcile with full
Zacks-primary + Yahoo-fallback logic.
"""
from __future__ import annotations

import logging
import threading
import time
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Optional

import numpy as np
import pandas as pd

from .. import config
from .. import earnings_raw
from ..zacks_scraper import FAIL_BLOCKED, FAIL_PARSE_ERROR, ZacksSession

log = logging.getLogger("scanner.earnings_history")

from .schema import (  # noqa: E402,F401
    COLUMNS,
    ESTIMATE_SOURCE,
    HISTORY_WRITE_LOCK,
    _ESTIMATE_COLUMNS,
    _MAX_QUARTER_GAP_DAYS,
    _MERGEABLE_VALUE_COLS,
    _REPORTED_SOURCES,
    _SOURCE_PRIORITY,
    _SOURCE_PRIORITY_FALLBACK,
)

from .eps_flags import (  # noqa: E402,F401
    EPS_FLAG_ABS,
    EPS_FLAG_NONE,
    EPS_FLAG_PRICE,
    _EPS_FIELDS,
    _implausible_eps_mask,
    _period_prices,
    apply_eps_flags,
    flag_eps_basis,
    sanitize_eps_artifacts,
)

from .merge import (  # noqa: E402,F401
    _FISCAL_ACCURATE_SOURCES,
    _calendar_dup_drop_mask,
    _merge_slot_values,
    _slot_keys,
    carry_forward_foreign_values,
    coerce_value_dtypes,
    dedupe_history,
    ensure_group_sources,
    rows_superseded_by,
    strip_foreign_estimates,
)

from .disagreements import (  # noqa: E402,F401
    DISAGREEMENT_COLUMNS,
    _comparable_slot_count,
    _comparable_slots,
    _disagreements_csv_path,
    _load_prior_disagreements,
    _merge_disagreement_report,
    _slot_key,
    _structure_scores,
    find_cross_source_disagreements,
    report_cross_source_disagreements,
)

from .store import (  # noqa: E402,F401
    _BACKUP_SUFFIX,
    _READ_ATTEMPTS,
    _READ_BACKOFF_SEC,
    _rotate_history_backup,
    history_backup_paths,
    history_read_failed,
    impossible_period_mask,
    load_earnings_history,
    save_earnings_history,
)

from .analytics import (  # noqa: E402,F401
    compute_consecutive_beats,
    compute_yoy_columns,
    coverage_report,
    get_most_recent_quarter,
    get_ticker_history,
)

from .integrity import (  # noqa: E402,F401
    IntegrityFinding,
    SOURCE_FAILURE_COLUMNS,
    _REQUIRED_COLS,
    _SAMPLE_COLS,
    _earnings_gap_attempts_path,
    _gap_attempt_is_recent,
    _placeholder_mask,
    _quarter_gap_finding,
    _sample_rows,
    clear_earnings_gap_attempts,
    find_quarter_gap_tickers,
    fix_integrity_issues,
    load_earnings_gap_attempts,
    load_source_failures,
    record_earnings_gap_attempts,
    select_quarter_gap_refetches,
    source_failure_csv_path,
    verify_integrity,
    write_source_failures,
)

from .fills import (  # noqa: E402,F401
    _ZACKS_HOOKS,
    _ZacksFetch,
    _ZacksHooks,
    _as_three_arg_failed_cb,
    _clear_zacks_checkpoint,
    _fetch_one_zacks_ticker,
    _fill_via_zacks,
    _finalize_fill,
    _flush_pending_to_disk,
    _has_any_actual,
    _load_zacks_checkpoint,
    _row_to_history_dict,
    _save_zacks_checkpoint,
    _update_earnings_dates_for_tickers,
    bulk_fill_zacks,
    find_quiet_reporters,
    find_smart_refresh_candidates,
    find_uncovered_tickers,
    find_zacks_gap_tickers,
    spot_fill_zacks,
    targeted_fill_zacks,
)

from .migrations import (  # noqa: E402,F401
    _CAL_DEDUP_FLAG_NAME,
    _EPS_SANITIZE_FLAG_NAME,
    _FINVIZ_BACKFILL_FLAG_NAME,
    _GAP_FILL_MIGRATION_FLAG_NAME,
    _IMPOSSIBLE_PERIODS_FLAG_NAME,
    IMPOSSIBLE_PERIODS_BACKUP_NAME,
    IMPOSSIBLE_PERIODS_CSV_NAME,
    _calendar_migration_flag_path,
    _eps_sanitize_flag_path,
    _finviz_backfill_flag_path,
    _impossible_periods_flag_path,
    _migration_flag_path,
    migrate_backfill_finviz_history_from_raw,
    migrate_calendar_dedup,
    migrate_drop_impossible_periods,
    migrate_sanitize_absurd_eps,
    migrate_to_gap_fill_dedup,
)


def __getattr__(name):
    # `_LAST_READ_FAILED` is a module global that `load_earnings_history`
    # rebinds, so a copied value here would go stale; forward it live.
    if name == "_LAST_READ_FAILED":
        from . import store
        return store._LAST_READ_FAILED
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
