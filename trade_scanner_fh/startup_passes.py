"""Store passes the app runs at every launch, before its window (9.4.0:
moved out of `gui.main_window.main()` so the command line's daily refresh
runs exactly the same ones). Qt-free. Every pass is wrapped: a failing pass
is logged and never stops the launch (or the refresh).

`pre_schema_passes` runs before the parquet schema-version check,
`post_schema_passes` after it — the order `main()` has always used.
"""
from __future__ import annotations

import logging

from . import config

_default_log = logging.getLogger("scanner.startup")


def pre_schema_passes(log=None) -> None:
    log = log or _default_log
    # Audit 2026-08-12 (SEC-1): DATA_DIR sits beside the application, so it
    # inherits "Authenticated Users: Modify" on every file the app trusts
    # implicitly. Restrict it to the current user + SYSTEM. Sentinel-gated
    # (walks 14k+ files), never raises.
    try:
        _acl_changed, _acl_detail = config.harden_data_dir_acl()
        if _acl_changed:
            log.info("scanner_data ACL hardened: %s", _acl_detail)
        else:
            log.debug("scanner_data ACL unchanged: %s", _acl_detail)
    except Exception as exc:          # defence in depth — must never block launch
        log.warning("ACL hardening skipped: %s", exc)

    # Audit 2026-08-12 (INT-13): re-derive sector_etf for rows whose sector is
    # now covered by SECTOR_ETF_MAP. `sector_etf == ""` was indistinguishable
    # from "not yet mapped" and was never revisited, so those tickers silently
    # lost sector-relative strength. Network-free (one parquet read + a dict
    # lookup) and self-suppressing once there is nothing left to fix.
    try:
        from . import sector_map as _sector_map
        _remapped = _sector_map.remap_missing_sector_etfs()
        if _remapped:
            log.info("Re-mapped sector_etf for %d ticker(s)", _remapped)
    except Exception as exc:
        log.warning("sector_etf re-map skipped: %s", exc)


def post_schema_passes(log=None) -> None:
    log = log or _default_log
    # 10.0.0: price files a rebuild had moved aside when the program ended.
    try:
        from . import data_engine
        data_engine.restore_rebuild_backups()
    except Exception as exc:
        log.warning("interrupted rebuilds not checked: %s", exc)

    # Prune raw earnings audit files older than the retention window so
    # they don't accumulate forever. Cheap (mtime-only walk); failures
    # are logged but never block startup.
    try:
        from . import earnings_raw
        earnings_raw.prune_old_raw()
    except Exception as exc:
        # Use root logger here — scanner.* loggers may not be configured yet.
        log.debug(
            "Raw-layer prune skipped: %s", exc,
        )

    # One-time migration: re-dedup the on-disk earnings_history.parquet
    # under the new gap-fill per-(ticker, period_ending) source priority.
    # No-op after the first successful run (gated on a sentinel file).
    try:
        from . import earnings_history
        earnings_history.migrate_to_gap_fill_dedup()
    except Exception as exc:
        log.warning(
            "gap_fill_dedup migration skipped: %s", exc,
        )

    # One-time migration: drop calendar-vs-fiscal phantom duplicates —
    # calendar-normed finnhub rows whose calendar quarter is already covered
    # by a fiscal-accurate finviz/zacks row (separate sentinel from the
    # gap-fill dedup above so installs whose gap-fill flag is already set
    # still run this once).
    try:
        from . import earnings_history
        earnings_history.migrate_calendar_dedup()
    except Exception as exc:
        log.warning(
            "calendar_dedup migration skipped: %s", exc,
        )

    # One-time migration: backfill deeper finviz history from the raw layer
    # after the EARNINGS_HISTORY_YEARS cap was raised 5y → 10y. Network-free
    # (replays raw rows through the production converter); no-op after the
    # first successful run (sentinel-gated).
    try:
        from . import earnings_history
        earnings_history.migrate_backfill_finviz_history_from_raw()
    except Exception as exc:
        log.warning(
            "finviz_backfill migration skipped: %s", exc,
        )

    # 9.1.0, one-time (owner sign-off 2026-12-04): remove rows whose quarter
    # ends after its report date, after a dedicated backup + a CSV of what was
    # removed. New ones are refused on every save from now on.
    try:
        from . import earnings_history
        earnings_history.migrate_drop_impossible_periods()
    except Exception as exc:
        log.warning(
            "impossible-period pass skipped: %s", exc,
        )

    # RECURRING (not one-shot): stamp `eps_flag` on rows whose EPS is
    # implausible against the price on their OWN period_ending. Alters no value
    # and writes only when a verdict changes.
    #
    # Still placed after the backfill so a single launch flags the recovered
    # quarters too — but correctness no longer DEPENDS on that ordering, which
    # is the point. When these were two sentinel-gated one-shots, a backfill
    # that deferred to a later launch landed after this pass had permanently
    # retired, and silently reinstated everything it had just cleaned.
    try:
        from . import earnings_history
        earnings_history.migrate_sanitize_absurd_eps()
    except Exception as exc:
        log.warning(
            "eps_flag pass skipped: %s", exc,
        )
