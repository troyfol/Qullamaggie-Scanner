"""History store IO: the retrying read, the canonical atomic save (dedup, flags, prune, disagreement report) and backup rotation.

Part of the `earnings_history` package (split from one module in v9.0.0;
every name is still importable as `earnings_history.<name>`).
"""
from __future__ import annotations

import logging
import time
from pathlib import Path
from typing import Optional

import pandas as pd

from .. import config

from .schema import COLUMNS, HISTORY_WRITE_LOCK
from .eps_flags import EPS_FLAG_NONE, flag_eps_basis
from .merge import (
    coerce_value_dtypes,
    dedupe_history,
    ensure_group_sources,
    strip_foreign_estimates,
)
from .disagreements import report_cross_source_disagreements

log = logging.getLogger("scanner.earnings_history")


# ──────────────────────────────────────────────────────────────────────
# Load / save
# ──────────────────────────────────────────────────────────────────────

# Read-retry budget for the history parquet. Audit 2026-08-12 (INT-1): 2
# attempts 0.2 s apart could not ride out an antivirus scan of an 8 MB file.
_READ_ATTEMPTS = 3
_READ_BACKOFF_SEC = 0.4

# Set by load_earnings_history(): True when the file EXISTS but could not be
# read. Read via history_read_failed() immediately after a load. Not a lock —
# every writer already holds HISTORY_WRITE_LOCK across its load+save pair, so
# the flag cannot be clobbered between the two by another writer.
_LAST_READ_FAILED = False


def history_read_failed() -> bool:
    """True if the most recent ``load_earnings_history()`` failed to READ an
    existing file (as opposed to finding no file at all).

    Audit 2026-08-12 (INT-1): guards the flush paths against replacing the whole
    store with a partial buffer after a transient read error. Mirrors the guard
    that already existed in ``earnings_cache._merge_and_save``.
    """
    return _LAST_READ_FAILED


def load_earnings_history() -> Optional[pd.DataFrame]:
    """Read earnings_history.parquet. Returns None if file missing.
    Datetime columns are normalized to tz-naive so consumer code can mix
    with `datetime.now()` without timezone hassles.

    Backward compat: rows missing the ``report_date_proxy`` column
    (legacy Zacks-only files written before Phase 1) get stamped False
    on read since Zacks always supplied real announcement dates.
    """
    path = config.EARNINGS_HISTORY_PARQUET
    if not path.exists():
        return None
    # Retry on a read failure: the common cause on Windows is a transient
    # sharing-violation while another thread's os.replace swaps the file in, or
    # an antivirus / backup / cloud-sync agent holding the 8 MB file.
    #
    # Audit 2026-08-12 (INT-1, CRITICAL): returning None here is ambiguous —
    # it previously meant BOTH "no store yet" and "store exists but I could not
    # read it", and the flush helpers treated the latter as the former and
    # overwrote the whole store with the current flush buffer (measured: 100%
    # of a 4,003-row store destroyed by one simulated sharing violation).
    # ``history_read_failed()`` now lets callers tell the two apart, and the
    # retry budget is wider (3 attempts, growing backoff) because 0.4 s total
    # was not enough to ride out a real AV scan.
    global _LAST_READ_FAILED
    df = None
    last_exc = None
    for attempt in range(_READ_ATTEMPTS):
        try:
            df = pd.read_parquet(path)
            break
        except Exception as exc:  # noqa: BLE001 - logged after the retries
            last_exc = exc
            if attempt < _READ_ATTEMPTS - 1:
                time.sleep(_READ_BACKOFF_SEC * (attempt + 1))
    if df is None:
        _LAST_READ_FAILED = True
        log.error(
            "Failed to read earnings_history.parquet after %d attempts: %s "
            "(callers MUST NOT treat this as an empty store)",
            _READ_ATTEMPTS, last_exc,
        )
        return None
    _LAST_READ_FAILED = False

    for col in ("period_ending", "report_date", "updated_at"):
        if col in df.columns and pd.api.types.is_datetime64_any_dtype(df[col]):
            try:
                if df[col].dt.tz is not None:
                    df[col] = df[col].dt.tz_localize(None)
            except (AttributeError, TypeError):
                pass
    # Audit 2026-08-16 (F13): back-fill the per-group provenance from `source`
    # on any row written before the columns existed — a pre-F13 row never took
    # part in a cross-source merge, so it owns both of its metric groups.
    df = ensure_group_sources(df)
    # Rows written before `eps_flag` existed are simply unjudged, which is "" —
    # NOT "implausible". Every consumer therefore sees a real column whether or
    # not the store predates it.
    if "eps_flag" not in df.columns:
        df["eps_flag"] = EPS_FLAG_NONE
    else:
        flag = df["eps_flag"].astype("object")
        df["eps_flag"] = flag.where(flag.notna(), EPS_FLAG_NONE)
    if "report_date_proxy" not in df.columns:
        df["report_date_proxy"] = False
    else:
        # `.fillna(False).astype(bool)` triggers a Pandas 2.2 FutureWarning
        # about silent object→bool downcast. Build the bool series via a
        # mask that's explicit about the substitution and skips the
        # deprecated downcast path.
        proxy = df["report_date_proxy"]
        df["report_date_proxy"] = proxy.where(proxy.notna(), False).astype(bool)
    return df


def impossible_period_mask(df: pd.DataFrame) -> pd.Series:
    """Rows whose fiscal quarter ENDS after the day it was reported (9.1.0).

    A reported actual cannot precede the end of its own quarter, so the row is
    wrong in one of its two dates and cannot be placed. Measured cause: Finnhub
    serves a freshly reported quarter of a non-calendar fiscal year with its
    fiscal label read as a calendar quarter (STE's FY2027 Q2, reported
    2026-11-05, came back as period 2027-06-30) and corrects it weeks later; a
    few finviz / Zacks one-offs have one date wrong (STLA: a 2025 quarter with
    a 2017 report date). Such a row sits in a slot no scan can use: the newest
    fiscal quarter reads as missing (N/A).

    `period_ending` is stored as the first day of the quarter-end month, so
    the test can never fire on a real quarter reported in the month it ended.
    A proxy row (report_date = period_ending) never qualifies; a missing date
    is not judged."""
    if df is None or df.empty or "period_ending" not in df.columns \
            or "report_date" not in df.columns:
        return pd.Series(False, index=getattr(df, "index", None), dtype=bool)
    pe = pd.to_datetime(df["period_ending"], errors="coerce")
    rd = pd.to_datetime(df["report_date"], errors="coerce")
    return (pe > rd).fillna(False).astype(bool)


def save_earnings_history(
    df: pd.DataFrame, *, sort: bool = True, dedup: Optional[bool] = None,
) -> None:
    """Atomically write earnings_history.parquet. Drops any rows missing
    both `ticker` and `period_ending` since they're not addressable by
    the lookup helpers.

    Args:
        df: rows to persist.
        sort: when True (default), sort `(ticker ASC, period_ending DESC)`
            before writing — guarantees the most-recent quarter for any
            ticker is the first row of its slice on disk. Bulk fills pass
            `sort=False` for per-flush writes (audit L8) and a single
            sorted save at end-of-fill keeps the on-disk layout canonical.
            Downstream consumers (`get_ticker_history`,
            `compute_consecutive_beats`, scanner lookup) all re-sort
            internally, so the on-disk order doesn't affect correctness.
        dedup: when True, apply ``dedupe_history`` (per-(ticker,
            period_ending) source-priority pick) before writing so the
            on-disk parquet has at most one row per fiscal quarter.
            Defaults to the value of ``sort`` — final / canonical writes
            dedup; per-flush writes don't (kept the same shape as the
            sort gate so a single ``sort=True`` flips both). Pass an
            explicit bool to override. Canonical (dedup=True) saves also
            refresh the report-only cross-source disagreement CSV just
            before deduping (see ``report_cross_source_disagreements``).
    """
    if df is None:
        return
    if df.empty:
        # Audit 2026-08-12 (INT-17): an empty frame used to be an
        # unconditional no-op, so a legitimate repair that empties the store
        # (an integrity auto-fix that drops every row, a prune that removes
        # the last ticker) could not be PERSISTED — the next load returned the
        # stale pre-repair file and the fix appeared to have been ignored.
        # Writing an empty store is only allowed when one already exists;
        # `None` still means "nothing to do", and a first-ever save of an
        # empty frame still creates no file.
        if not config.EARNINGS_HISTORY_PARQUET.exists():
            return
        log.warning(
            "Persisting an EMPTY earnings_history.parquet — every row was "
            "removed by the caller (repair or prune), not by a read failure"
        )
        empty = pd.DataFrame(columns=COLUMNS)
        with HISTORY_WRITE_LOCK:
            _rotate_history_backup()
            config.atomic_write_parquet(
                empty, config.EARNINGS_HISTORY_PARQUET,
                engine="pyarrow", index=False,
            )
        return
    if dedup is None:
        dedup = sort
    out = df.copy()
    # Coerce dtypes consistently
    for col in ("period_ending", "report_date", "updated_at"):
        if col in out.columns:
            out[col] = pd.to_datetime(out[col], errors="coerce")
    # Drop rows that can't be addressed
    out = out.dropna(subset=["ticker", "period_ending"]).reset_index(drop=True)
    # 9.1.0: refuse rows whose quarter ends after its report date, from any
    # source, on every save (see `impossible_period_mask`). The one-time
    # launch pass `migrate_drop_impossible_periods` removed the ones already
    # stored, with a backup and a list.
    bad = impossible_period_mask(out)
    if bad.any():
        examples = ", ".join(
            f"{t} {pd.Timestamp(p).date()} (reported {pd.Timestamp(r).date()})"
            for t, p, r in out.loc[bad, ["ticker", "period_ending", "report_date"]]
            .head(5).itertuples(index=False))
        log.info("earnings_history: refused %d row(s) whose quarter ends after its "
                 "report date: %s", int(bad.sum()), examples)
        out = out.loc[~bad].reset_index(drop=True)
    # Audit 2026-08-16: normalise numeric dtypes before anything compares or
    # concatenates them, so an all-None batch can't cement an object column.
    out = coerce_value_dtypes(out)
    # Audit 2026-08-16 (F13): materialise the per-group provenance before dedup
    # so the merge has something to stamp and legacy / freshly-built rows carry
    # it. Runs on EVERY save, canonical or not, so the columns are never absent
    # from the on-disk schema once this build has written it.
    out = ensure_group_sources(out)
    # Re-prune the rolling history cap on every canonical write. The fill
    # cutoff is evaluated once at fetch time, so a row fetched at the
    # boundary lingers as the daily-advancing cutoff overtakes it; re-pruning
    # here keeps the on-disk window a clean trailing EARNINGS_HISTORY_YEARS.
    #
    # Audit 2026-08-12 (EFF-7): now actually gated on `sort`, matching what
    # this comment always claimed. It previously ran on EVERY per-flush write
    # too — ~600 extra full-frame date coercions and filters per universe fill,
    # for a boundary case that only matters on the canonical write. Rows that
    # age out mid-fill are pruned by the sorted save at _finalize_fill.
    if sort and "period_ending" in out.columns and not out.empty:
        _cap_cutoff = pd.Timestamp.today().normalize() - pd.DateOffset(
            years=config.EARNINGS_HISTORY_YEARS,
        )
        out = out.loc[
            pd.to_datetime(out["period_ending"], errors="coerce") >= _cap_cutoff
        ].reset_index(drop=True)
    if dedup:
        # F4 — report-only cross-source disagreement scan. Runs HERE
        # because the canonical (dedup=True) save is the single choke
        # point every fill's end-of-run write passes through (zacks'
        # _finalize_fill and fill_framework's flush/finalize all land
        # here), and it's the last moment the per-slot loser rows still
        # exist — dedupe_history drops them on the next line. Per-flush
        # saves (dedup=False) skip it. Never allowed to break the
        # parquet save (e.g. the CSV is locked open in Excel).
        try:
            report_cross_source_disagreements(out)
        except Exception as exc:  # noqa: BLE001 — diagnostics must not block saves
            log.warning("Cross-source disagreement report failed: %s", exc)
    # Audit 2026-08-16 (F14): estimate-derived columns are finviz-only.
    # Ordering is load-bearing — AFTER the disagreement report, which
    # legitimately compares every source's surprise figures and is the last
    # consumer of the foreign ones, and BEFORE the merge, so a back-fill can
    # only ever pull finviz values into those columns.
    out = strip_foreign_estimates(out)
    if dedup:
        # Audit 2026-08-16 (F13): merge values onto the slot winner BEFORE the
        # losers are dropped. This is the only moment the loser rows still
        # exist, which is precisely why the read-side-only version could never
        # fire.
        out = dedupe_history(out, merge_sources=True)
    # Sanity STAMP: mark rows whose reported_eps is beyond any verifiable
    # magnitude. Absolute cap only here, and deliberately so — this path runs on
    # every flush, and pricing each row would put an OHLCV read on it. The
    # precise, basis-invariant comparison belongs to the ingest guard
    # (`sanitize_eps_artifacts`) and the whole-store pass
    # (`migrate_sanitize_absurd_eps`), both of which price by period_ending.
    #
    # Rows arriving with a flag already set keep it: this only ever ADDS the
    # absolute-cap verdict to rows nobody has judged yet, so a precise "price"
    # verdict from ingest is never overwritten by the coarse rule here.
    stamped = flag_eps_basis(out)
    if "eps_flag" in out.columns:
        prior = out["eps_flag"].astype("object").fillna(EPS_FLAG_NONE)
        out["eps_flag"] = prior.where(prior != EPS_FLAG_NONE, stamped)
    else:
        out["eps_flag"] = stamped
    if sort:
        out = out.sort_values(["ticker", "period_ending"], ascending=[True, False])
    # Ensure the canonical column order even if caller passed extras
    keep = [c for c in COLUMNS if c in out.columns]
    out = out[keep + [c for c in out.columns if c not in keep]]
    # Low-cardinality string columns → category. `source` has 2 values and
    # `report_time` has ~3; category keeps them compact in memory and is the
    # canonical on-disk dtype. The fill path concats object-dtype rows (which
    # upcasts the column back to object), so coercing HERE — the single write
    # path — is what makes the category dtype persist across fills. pyarrow
    # round-trips it cleanly and all downstream ops (`==`, `.str.*`,
    # `.astype(str)`) tolerate category, so no reader needs to change.
    for col in ("source", "report_time", "eps_source", "rev_source",
                "eps_flag"):
        if col in out.columns:
            out[col] = out[col].astype("category")
    # Audit 2026-08-12 (INT-6): snapshot the current file before a CANONICAL
    # write. There was no automatic backup anywhere in the project — the .bak_*
    # files in scanner_data/ were all made by hand — so any write-path defect
    # was unrecoverable. Canonical (sorted) saves happen a handful of times per
    # fill, not per flush, so the cost is a few 8 MB copies rather than 600.
    if sort:
        _rotate_history_backup()
    config.atomic_write_parquet(
        out, config.EARNINGS_HISTORY_PARQUET, engine="pyarrow", index=False,
    )


_BACKUP_SUFFIX = ".autobak"


def history_backup_paths() -> list[Path]:
    """Existing rolling backups, newest first."""
    d = config.EARNINGS_HISTORY_PARQUET.parent
    stem = config.EARNINGS_HISTORY_PARQUET.name
    found = sorted(
        d.glob(f"{stem}{_BACKUP_SUFFIX}*"),
        key=lambda p: p.name,
    )
    return list(reversed(found))


def _rotate_history_backup() -> None:
    """Copy the live history parquet aside, keeping the newest N snapshots.

    Audit 2026-08-12 (INT-6). Named ``<file>.autobak<N>`` so the rotation is
    obvious on disk and distinct from the hand-made ``.bak_*`` files. Never
    raises: a backup failure must not block the save it protects — losing a
    snapshot is strictly better than refusing to persist new data.
    """
    src = config.EARNINGS_HISTORY_PARQUET
    if not src.exists():
        return
    keep = max(1, int(getattr(config, "HISTORY_BACKUP_COUNT", 3)))
    try:
        import shutil

        # Audit 2026-08-16 (F9): space the snapshots by TIME, not by write.
        # Canonical saves cluster — three sources finalize per smart refresh,
        # plus the launch migrations — so a purely per-write rotation could burn
        # all `keep` slots in one session and leave three snapshots of the same
        # afternoon. Skipping is safe: it PRESERVES the existing (older, and
        # therefore more useful) snapshot rather than overwriting it.
        min_gap_h = float(getattr(
            config, "HISTORY_BACKUP_MIN_INTERVAL_HOURS", 0) or 0)
        if min_gap_h > 0:
            newest = src.with_name(f"{src.name}{_BACKUP_SUFFIX}1")
            try:
                if newest.exists():
                    age_h = (
                        time.time() - newest.stat().st_mtime
                    ) / 3600.0
                    if age_h < min_gap_h:
                        log.debug(
                            "History backup skipped — newest snapshot is only "
                            "%.1f h old (min gap %.1f h)", age_h, min_gap_h,
                        )
                        return
            except OSError:
                pass      # can't stat — fall through and take the snapshot

        # Shift older snapshots down: autobak2 → autobak3, autobak1 → autobak2.
        for n in range(keep - 1, 0, -1):
            older = src.with_name(f"{src.name}{_BACKUP_SUFFIX}{n}")
            newer = src.with_name(f"{src.name}{_BACKUP_SUFFIX}{n + 1}")
            if older.exists():
                if newer.exists():
                    newer.unlink()
                older.rename(newer)
        shutil.copy2(src, src.with_name(f"{src.name}{_BACKUP_SUFFIX}1"))
        # Drop anything beyond the retention window (e.g. after keep shrank).
        for p in config.EARNINGS_HISTORY_PARQUET.parent.glob(
            f"{src.name}{_BACKUP_SUFFIX}*"
        ):
            tail = p.name.rsplit(_BACKUP_SUFFIX, 1)[-1]
            if tail.isdigit() and int(tail) > keep:
                p.unlink()
    except Exception as exc:  # noqa: BLE001 — never block the save
        log.warning("History backup rotation failed (continuing): %s", exc)
