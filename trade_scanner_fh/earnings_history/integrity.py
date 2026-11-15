"""Integrity checks and their fixes, per-source failure reports, and the quarter-gap refetch bookkeeping.

Part of the `earnings_history` package (split from one module in v9.0.0;
every name is still importable as `earnings_history.<name>`).
"""
from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Optional

import pandas as pd

from .. import config

from .schema import _MAX_QUARTER_GAP_DAYS
from .merge import _calendar_dup_drop_mask, dedupe_history
from .store import load_earnings_history

log = logging.getLogger("scanner.earnings_history")


# Diagnostic findings dataclass used by verify_integrity.
@dataclass
class IntegrityFinding:
    check: str           # short identifier, e.g. "duplicate_pk"
    severity: str        # "error" | "warning"
    affected_rows: int   # how many rows the check flagged
    sample: list[dict]   # first ~5 offending rows (column subset, JSON-safe)
    auto_fixable: bool   # whether fix_integrity_issues can resolve it
    description: str     # human-readable explanation


# Subset of columns to capture in samples — keeps the dialog readable
# and keeps sample rows JSON-serializable for "Save report".
_SAMPLE_COLS = ("ticker", "period_ending", "report_date", "source",
                "report_date_proxy", "updated_at")
_REQUIRED_COLS = ("ticker", "period_ending", "report_date", "source",
                  "estimated_eps", "reported_eps", "updated_at")


def _sample_rows(sub: pd.DataFrame, n: int = 5) -> list[dict]:
    """Pull `n` rows (subset of columns) for an integrity finding's
    sample list. Tolerates missing sample columns."""
    cols = [c for c in _SAMPLE_COLS if c in sub.columns]
    if not cols or sub.empty:
        return []
    out: list[dict] = []
    for _, row in sub.head(n).iterrows():
        rec = {}
        for c in cols:
            v = row[c]
            if isinstance(v, pd.Timestamp):
                rec[c] = v.isoformat() if pd.notna(v) else None
            elif pd.isna(v):
                rec[c] = None
            else:
                rec[c] = v if isinstance(v, (str, int, float, bool)) else str(v)
        out.append(rec)
    return out


def verify_integrity(
    history_df: Optional[pd.DataFrame] = None,
) -> list[IntegrityFinding]:
    """Walk earnings_history.parquet checking for known integrity
    issues. Empty list = clean. Each finding has an ``auto_fixable``
    flag — see ``fix_integrity_issues`` for the corresponding repairs.

    Checks (in run order):
      1. duplicate_pk        - same (ticker, period_ending, source)
                                appears > 1× → drop_duplicates(keep='last')
      2. orphan_ticker       - ticker is null/empty → drop
      3. orphan_period       - period_ending is NaT → drop
      4. null_source         - source column null → stamp 'legacy'
      5. proxy_dtype_drift   - report_date_proxy missing or non-bool
                                → coerce to bool
      6. rev_column_dtype    - revenue columns stored as object dtype
                                (typically because every value is None)
                                → astype(float)
      7. schema_missing_cols - REQUIRED column absent → NOT auto-fixable
      8. period_predates_cap - period_ending older than the configured
                                EARNINGS_HISTORY_YEARS cap → drop
                                (warning only — silent fix)
      9. cross_source_slot_overlap - same (ticker, period_ending) carried
                                by >1 source → report-only (dedup picks
                                the priority winner at save time)
     10. calendar_quarter_overlap - finnhub fiscal row collides with a
                                fiscal-accurate source's calendar quarter
                                → report-only (dropped by dedupe_history)
     11. report_before_period_end - report_date < period_ending
                                (impossible) → null report_date, set proxy
     12. future_report_date  - report_date in the future on a row that
                                already has an actual → null report_date,
                                set proxy
     13. absurd_yoy          - |yoy_*_pct| beyond YOY_SANITY_MAX_PCT
                                → null the offending YoY column(s)
     14. placeholder_no_actual - past report_date with no reported EPS
                                → drop the row so the gap fill re-queues it
     15. missing_quarter    - >135-day hole between consecutive quarters
                                inside the recent window → NOT auto-fixable
                                (re-fetch required); this is F1's detector

    Checks 11-14 were added by the 2026-08-12 audit (INT-6 / INT-16): the live
    store passed all ten original checks while holding 3,500 placeholder rows
    and 52 chronologically impossible dates.
    """
    findings: list[IntegrityFinding] = []

    if history_df is None:
        history_df = load_earnings_history()
    if history_df is None or history_df.empty:
        return findings

    # 1 — duplicate (ticker, period_ending, source) PK violations
    if {"ticker", "period_ending", "source"}.issubset(history_df.columns):
        dup_mask = history_df.duplicated(
            subset=["ticker", "period_ending", "source"], keep=False,
        )
        if dup_mask.any():
            findings.append(IntegrityFinding(
                check="duplicate_pk",
                severity="error",
                affected_rows=int(dup_mask.sum()),
                sample=_sample_rows(history_df.loc[dup_mask]),
                auto_fixable=True,
                description=(
                    "Duplicate (ticker, period_ending, source) triplets "
                    "— soft-PK violation. Auto-fix drops duplicates "
                    "keeping the most-recently-updated copy."
                ),
            ))

    # 2 — orphan ticker
    if "ticker" in history_df.columns:
        orph = history_df["ticker"].isna() | (
            history_df["ticker"].astype(str).str.strip() == ""
        )
        if orph.any():
            findings.append(IntegrityFinding(
                check="orphan_ticker",
                severity="error",
                affected_rows=int(orph.sum()),
                sample=_sample_rows(history_df.loc[orph]),
                auto_fixable=True,
                description=(
                    "Rows with null/empty ticker. Auto-fix drops them."
                ),
            ))

    # 3 — orphan period_ending
    if "period_ending" in history_df.columns:
        orph_p = history_df["period_ending"].isna()
        if orph_p.any():
            findings.append(IntegrityFinding(
                check="orphan_period",
                severity="error",
                affected_rows=int(orph_p.sum()),
                sample=_sample_rows(history_df.loc[orph_p]),
                auto_fixable=True,
                description=(
                    "Rows with NaT period_ending. Auto-fix drops them."
                ),
            ))

    # 4 — null source
    if "source" in history_df.columns:
        null_s = history_df["source"].isna() | (
            history_df["source"].astype(str).str.strip() == ""
        )
        if null_s.any():
            findings.append(IntegrityFinding(
                check="null_source",
                severity="warning",
                affected_rows=int(null_s.sum()),
                sample=_sample_rows(history_df.loc[null_s]),
                auto_fixable=True,
                description=(
                    "Rows with null/empty source column. Auto-fix stamps "
                    "them as 'legacy'."
                ),
            ))

    # 5 — proxy dtype drift
    if "report_date_proxy" in history_df.columns:
        proxy_col = history_df["report_date_proxy"]
        # Column is fine if every non-null is a real bool.
        non_null = proxy_col.dropna()
        if not non_null.empty:
            non_bool = sum(1 for v in non_null
                           if not isinstance(v, (bool,)))
            if non_bool > 0:
                findings.append(IntegrityFinding(
                    check="proxy_dtype_drift",
                    severity="warning",
                    affected_rows=int(non_bool),
                    sample=[],
                    auto_fixable=True,
                    description=(
                        "report_date_proxy column has non-bool values. "
                        "Auto-fix coerces to bool."
                    ),
                ))
        # Pure-null proxy column is fine — load_earnings_history fills it.

    # 6 — revenue column object dtype (real-world drift seen on a
    # Finnhub-only fill where every revenue value was None).
    rev_cols = ("estimated_rev", "reported_rev", "surprise_rev",
                "surprise_rev_pct")
    rev_drift_cols = [
        c for c in rev_cols
        if c in history_df.columns
        and history_df[c].dtype == object
    ]
    if rev_drift_cols:
        findings.append(IntegrityFinding(
            check="rev_column_dtype",
            severity="warning",
            affected_rows=len(rev_drift_cols),  # count of columns affected
            sample=[{"column": c} for c in rev_drift_cols],
            auto_fixable=True,
            description=(
                f"Revenue columns stored as object dtype: "
                f"{', '.join(rev_drift_cols)}. Usually means the column "
                f"is all-None and pandas didn't coerce to float64. "
                f"Auto-fix runs pd.to_numeric(errors='coerce')."
            ),
        ))

    # 7 — required columns missing
    missing_req = [c for c in _REQUIRED_COLS if c not in history_df.columns]
    if missing_req:
        findings.append(IntegrityFinding(
            check="schema_missing_cols",
            severity="error",
            affected_rows=len(missing_req),
            sample=[{"column": c} for c in missing_req],
            auto_fixable=False,
            description=(
                f"Required columns absent: {', '.join(missing_req)}. "
                f"Not auto-fixable — implies a non-standard writer "
                f"touched the parquet."
            ),
        ))

    # 8 — period older than 5y cap
    if "period_ending" in history_df.columns:
        cutoff = pd.Timestamp.today().normalize() - pd.DateOffset(
            years=config.EARNINGS_HISTORY_YEARS,
        )
        too_old = (
            pd.to_datetime(history_df["period_ending"], errors="coerce")
            < cutoff
        )
        too_old = too_old.fillna(False)
        if too_old.any():
            findings.append(IntegrityFinding(
                check="period_predates_cap",
                severity="warning",
                affected_rows=int(too_old.sum()),
                sample=_sample_rows(history_df.loc[too_old]),
                auto_fixable=True,
                description=(
                    f"Rows with period_ending older than the "
                    f"{config.EARNINGS_HISTORY_YEARS}-year cap — "
                    f"shouldn't have been written by current fills. "
                    f"Auto-fix drops them."
                ),
            ))

    # 9 — same-period cross-source overlap (dedup not applied)
    # Under the gap-fill policy, tickers MAY carry rows from multiple
    # sources as long as each row covers a different period_ending
    # slot. What's still a violation is two rows for the SAME
    # (ticker, period_ending) coming from different sources — that
    # means write-time dedup didn't run (or was applied with sort=False
    # and the canonical save was skipped). Auto-fix re-runs
    # dedupe_history, which picks the highest-priority source per slot.
    if (
        "source" in history_df.columns
        and "ticker" in history_df.columns
        and "period_ending" in history_df.columns
    ):
        slot_mask = history_df.duplicated(
            subset=["ticker", "period_ending"], keep=False,
        )
        if slot_mask.any():
            # Refine to rows where the duplicates come from different
            # sources — same-source duplicate PKs are already covered by
            # check #1 (duplicate_pk).
            slots = history_df.loc[slot_mask].groupby(
                ["ticker", "period_ending"], dropna=False,
            )["source"].nunique()
            offending_keys = slots[slots > 1].index
            if len(offending_keys) > 0:
                key_pairs = set(offending_keys.tolist())
                row_mask = pd.Series(
                    [(t, p) in key_pairs
                     for t, p in zip(history_df["ticker"],
                                     history_df["period_ending"])],
                    index=history_df.index,
                )
                findings.append(IntegrityFinding(
                    check="cross_source_slot_overlap",
                    severity="warning",
                    affected_rows=int(row_mask.sum()),
                    sample=_sample_rows(history_df.loc[row_mask]),
                    auto_fixable=True,
                    description=(
                        "Two or more sources hold rows for the same "
                        "(ticker, period_ending). Auto-fix re-runs the "
                        "per-slot source-priority dedup "
                        "(finviz > zacks > finnhub) and writes the "
                        "winners back."
                    ),
                ))

    # 10 — calendar-vs-fiscal phantom duplicates. Finnhub stores a quarter
    # under its containing CALENDAR quarter (calendar-normed period_ending,
    # for every finnhub row regardless of report_date_proxy), so the same
    # event lands at a different period_ending than the finviz/zacks
    # fiscal-end row and the per-slot dedup (check #9) can't see it. Flag
    # finnhub rows whose calendar quarter is already covered by a
    # fiscal-accurate (finviz/zacks) row. Auto-fix re-runs dedupe_history,
    # which drops them.
    cal_dups = _calendar_dup_drop_mask(history_df)
    if cal_dups.any():
        findings.append(IntegrityFinding(
            check="calendar_quarter_overlap",
            severity="warning",
            affected_rows=int(cal_dups.sum()),
            sample=_sample_rows(history_df.loc[cal_dups]),
            auto_fixable=True,
            description=(
                "Calendar-normed finnhub rows duplicate a finviz/zacks "
                "row in the same calendar quarter under a shifted "
                "period_ending (non-calendar fiscal year). Auto-fix drops "
                "the finnhub rows; the fiscal-accurate row is kept."
            ),
        ))

    # ── Checks 11-14, added by the 2026-08-12 audit (INT-6 / INT-16) ──────
    # verify_integrity reported the live 148,218-row store as perfectly clean
    # while it held 3,500 placeholder rows, 29 chronologically impossible dates,
    # 23 future report dates and 28 absurd YoY ratios. None of those classes was
    # checked, so the one tool that could surface drift said "healthy".
    _rd = (pd.to_datetime(history_df["report_date"], errors="coerce")
           if "report_date" in history_df.columns else None)
    _pe = (pd.to_datetime(history_df["period_ending"], errors="coerce")
           if "period_ending" in history_df.columns else None)

    # 11 — report_date earlier than period_ending (a company cannot report a
    # quarter before that quarter has ended).
    if _rd is not None and _pe is not None:
        impossible = _rd.notna() & _pe.notna() & (_rd < _pe)
        if impossible.any():
            findings.append(IntegrityFinding(
                check="report_before_period_end",
                severity="error",
                affected_rows=int(impossible.sum()),
                sample=_sample_rows(history_df.loc[impossible]),
                auto_fixable=True,
                description=(
                    "report_date precedes period_ending — chronologically "
                    "impossible, so the announcement date is wrong. Auto-fix "
                    "nulls report_date and marks the row as a proxy date; "
                    "period_ending, EPS and revenue are preserved."
                ),
            ))

    # 12 — report_date in the future while the row carries an actual.
    if _rd is not None:
        today = pd.Timestamp.today().normalize()
        future = _rd.notna() & (_rd > today)
        if "reported_eps" in history_df.columns:
            future &= pd.to_numeric(
                history_df["reported_eps"], errors="coerce",
            ).notna()
        if future.any():
            findings.append(IntegrityFinding(
                check="future_report_date",
                severity="warning",
                affected_rows=int(future.sum()),
                sample=_sample_rows(history_df.loc[future]),
                auto_fixable=True,
                description=(
                    "report_date is in the future on a row that already has a "
                    "reported EPS. Auto-fix nulls report_date and marks the "
                    "row as a proxy date; the figures are preserved."
                ),
            ))

    # 13 — absurd YoY ratios. The MIN_YOY_*_BASE floors bound the DIVISOR but
    # not the resulting ratio, so a tiny base still yields five-figure
    # percentages (live max: 120,240%).
    yoy_cols = [c for c in ("yoy_eps_pct", "yoy_rev_pct")
                if c in history_df.columns]
    if yoy_cols:
        absurd = pd.Series(False, index=history_df.index)
        for c in yoy_cols:
            absurd |= (pd.to_numeric(history_df[c], errors="coerce").abs()
                       > config.YOY_SANITY_MAX_PCT)
        if absurd.any():
            findings.append(IntegrityFinding(
                check="absurd_yoy",
                severity="warning",
                affected_rows=int(absurd.sum()),
                sample=_sample_rows(history_df.loc[absurd]),
                auto_fixable=True,
                description=(
                    f"YoY percentage beyond ±{config.YOY_SANITY_MAX_PCT:,.0f}% "
                    "— a near-zero prior-year base, not real growth. Auto-fix "
                    "nulls the offending YoY column(s); the underlying EPS and "
                    "revenue are preserved."
                ),
            ))

    # 14 — placeholder rows: a PAST report_date carrying NO data at all. These
    # occupy their (ticker, period_ending) slot and, before INT-7, suppressed
    # the gap fill that would have replaced them.
    #
    # A row with revenue but no EPS is NOT a placeholder — it is a partially
    # captured quarter holding genuine data, and dropping it would destroy that
    # revenue history. On the live store 3,142 of the 3,500 EPS-null rows carry
    # real revenue, so keying this on EPS alone made the "auto-fix" a 3,142-row
    # data-loss event. The audit's own fix sketch called for this exclusion
    # ("revenue-only rows … should be excluded from the sweep"); requiring BOTH
    # to be null is what makes the auto-fix safe to offer.
    if _rd is not None and "reported_eps" in history_df.columns:
        today = pd.Timestamp.today().normalize()
        placeholder = _placeholder_mask(history_df, _rd, today)
        if placeholder.any():
            findings.append(IntegrityFinding(
                check="placeholder_no_actual",
                severity="warning",
                affected_rows=int(placeholder.sum()),
                sample=_sample_rows(history_df.loc[placeholder]),
                auto_fixable=True,
                description=(
                    "Row has a past report_date but NO reported EPS and NO "
                    "reported revenue — a scheduled-quarter placeholder that "
                    "should have been replaced by an actual. Auto-fix drops "
                    "these rows so the gap fill re-queues the ticker; the raw "
                    "audit layer keeps the original response. Rows carrying "
                    "revenue are left alone, EPS-null or not."
                ),
            ))

    # 15 — missing quarters inside a ticker's own recent history.
    #
    # Audit 2026-08-16 (F6): none of the fourteen checks above asked whether a
    # ticker's quarters are CONTIGUOUS, so the F1 truncation — which removes
    # quarters one ticker at a time — could run for months without leaving a
    # trace any tool would surface. This is F1's detector.
    #
    # Report-only by design: a missing quarter cannot be repaired by rewriting
    # what is already here. The fix is to re-fill the affected tickers, which
    # the gap/targeted fills already do.
    gap_finding = _quarter_gap_finding(history_df)
    if gap_finding is not None:
        findings.append(gap_finding)

    return findings


# ── Per-source fill-failure reports ────────────────────────────────────

SOURCE_FAILURE_COLUMNS: list = ["ticker", "kind", "group", "detail", "run_at"]


def source_failure_csv_path(source: str) -> Path:
    """scanner_data/<source>_failures.csv — resolved at call time so test
    fixtures that monkeypatch config.DATA_DIR redirect it too."""
    return config.DATA_DIR / config.SOURCE_FAILURE_CSV_TEMPLATE.format(
        source=str(source).strip().lower())


def write_source_failures(
    source: str,
    by_kind: dict,
    details: Optional[dict] = None,
    *,
    run_at=None,
) -> int:
    """Persist one run's per-ticker failures for ``source``. Returns the row
    count written.

    Replaces the file wholesale: a failure report describes ONE run, so
    carrying rows forward would mix a ticker's outcome from two different
    nights. That is the opposite of the disagreement report's merge semantics,
    and the difference is deliberate — a disagreement is a standing property
    of the store, a fetch failure is an event.

    An empty run therefore clears the file, which is honest: nothing failed.
    Never raises; a failed write costs the report, never the fill.
    """
    from .. import failure_kinds as fk
    stamp = (run_at or datetime.now()).isoformat(timespec="seconds")
    details = details or {}
    rows = []
    for kind, tickers in (by_kind or {}).items():
        grp = fk.classify(kind)
        for t in tickers or ():
            rows.append({
                "ticker": str(t), "kind": str(kind), "group": grp,
                "detail": str(details.get(t, "") or ""), "run_at": stamp,
            })
    frame = pd.DataFrame(rows, columns=SOURCE_FAILURE_COLUMNS)
    if len(frame):
        frame = frame.sort_values(["group", "kind", "ticker"], kind="stable")
    try:
        config.atomic_write_csv(frame, source_failure_csv_path(source),
                                index=False)
    except Exception as exc:  # noqa: BLE001 — diagnostics never block a fill
        log.warning("Could not write %s failure report: %s", source, exc)
        return 0
    return len(frame)


def load_source_failures(source: str) -> "tuple[dict, dict, str]":
    """``(by_kind, details, run_at)`` from disk, or empty when absent.

    Lets the GUI show last night's failures after a restart, which is the
    whole reason the report is persisted. A malformed file degrades to
    "no failures recorded" rather than blocking the dialog.
    """
    path = source_failure_csv_path(source)
    if not path.exists():
        return {}, {}, ""
    try:
        # Every column is text. Without this, a detail that happens to look
        # numeric ("404") is inferred as int64 and silently dropped by the
        # string check below — and a ticker like "0700" would lose its
        # leading zero.
        df = pd.read_csv(path, dtype=str, keep_default_na=False)
    except (OSError, UnicodeDecodeError, ValueError, pd.errors.ParserError):
        log.debug("unreadable %s failure report — treating as empty", source)
        return {}, {}, ""
    if df.empty or not {"ticker", "kind"}.issubset(df.columns):
        return {}, {}, ""
    by_kind: dict = {}
    details: dict = {}
    for r in df.itertuples(index=False):
        by_kind.setdefault(str(r.kind), []).append(str(r.ticker))
        d = getattr(r, "detail", "")
        if d is not None and str(d).strip():
            details[str(r.ticker)] = str(d)
    run_at = ""
    if "run_at" in df.columns and len(df):
        first = df["run_at"].iloc[0]
        run_at = "" if first is None or str(first) == "" else str(first)
    return by_kind, details, run_at


# ── Quarter-gap re-fetch ledger ────────────────────────────────────────
#
# Mirrors data_engine's OHLCV gap-attempt ledger deliberately — same file
# shape, same "an unreadable ledger costs a repeated fetch, never data"
# degradation, same recheck-window semantics. Two parallel implementations
# beat one shared abstraction here only because the two stores are refreshed
# by unrelated code paths; if a third appears, fold them together.

def _earnings_gap_attempts_path() -> Path:
    """Resolved at call time so tests that monkeypatch config.DATA_DIR are
    honoured (mirrors the migration-flag path helpers)."""
    return config.DATA_DIR / config.EARNINGS_GAP_ATTEMPTS_FILE


def load_earnings_gap_attempts() -> dict:
    """``{ticker: ISO date of last quarter-gap re-fetch attempt}``. Any
    unreadable or malformed file degrades to "no attempts recorded"."""
    import json
    try:
        data = json.loads(_earnings_gap_attempts_path().read_text(
            encoding="utf-8"))
    except (OSError, UnicodeDecodeError, ValueError):
        return {}
    if not isinstance(data, dict):
        return {}
    return {str(k): str(v) for k, v in data.items() if k}


def record_earnings_gap_attempts(symbols, *, today=None) -> None:
    """Stamp today against each ticker just offered to a re-fetch. Never
    raises — losing the stamp costs a repeated attempt, nothing more."""
    import json
    if not symbols:
        return
    stamp = (today or date.today()).isoformat()
    data = load_earnings_gap_attempts()
    for s in symbols:
        data[str(s)] = stamp
    try:
        config.atomic_write_text(
            _earnings_gap_attempts_path(),
            json.dumps(data, indent=1, sort_keys=True),
        )
    except OSError as exc:
        log.debug("earnings gap attempt ledger write failed: %s", exc)


def clear_earnings_gap_attempts(symbols=None) -> int:
    """Forget attempts so the tickers become eligible again immediately.
    ``None`` clears the whole ledger. Returns how many stamps were removed."""
    import json
    data = load_earnings_gap_attempts()
    if not data:
        return 0
    if symbols is None:
        removed = len(data)
        data = {}
    else:
        wanted = {str(s) for s in symbols}
        removed = sum(1 for k in data if k in wanted)
        data = {k: v for k, v in data.items() if k not in wanted}
    try:
        config.atomic_write_text(
            _earnings_gap_attempts_path(),
            json.dumps(data, indent=1, sort_keys=True),
        )
    except OSError as exc:
        log.debug("earnings gap attempt ledger clear failed: %s", exc)
        return 0
    return removed


def _gap_attempt_is_recent(prior: Optional[str], cutoff: date) -> bool:
    """True when `prior` is a parseable stamp strictly after `cutoff`. An
    unparseable stamp counts as NOT recent, so a corrupted ledger re-offers
    the ticker rather than hiding it forever."""
    if not prior:
        return False
    try:
        return datetime.fromisoformat(str(prior)).date() > cutoff
    except (TypeError, ValueError):
        return False


def find_quarter_gap_tickers(
    history_df: Optional[pd.DataFrame], *, years: Optional[int] = None,
) -> "dict[str, int]":
    """``{ticker: widest gap in days}`` for every ticker with a
    >``_MAX_QUARTER_GAP_DAYS`` hole between consecutive quarters inside the
    recent window. The single source of truth behind both the
    ``missing_quarter`` integrity finding and the GUI's re-fetch action, so
    the list offered can never drift from the list reported.
    """
    if history_df is None or history_df.empty:
        return {}
    if not {"ticker", "period_ending"}.issubset(history_df.columns):
        return {}
    span = years if years is not None else config.EARNINGS_GAP_CHECK_YEARS
    cutoff = pd.Timestamp.today().normalize() - pd.DateOffset(years=span)
    pe = pd.to_datetime(history_df["period_ending"], errors="coerce")
    recent = pd.DataFrame({
        "ticker": history_df["ticker"].astype(str),
        "period_ending": pe,
    }).dropna()
    recent = recent.loc[recent["period_ending"] >= cutoff]
    if recent.empty:
        return {}
    recent = (recent.drop_duplicates()
                    .sort_values(["ticker", "period_ending"], kind="stable"))
    gap_days = recent.groupby("ticker", sort=False)["period_ending"].diff().dt.days
    holed = recent.loc[gap_days > _MAX_QUARTER_GAP_DAYS].copy()
    if holed.empty:
        return {}
    holed["gap_days"] = gap_days.loc[holed.index].astype(int)
    worst = holed.groupby("ticker", sort=False)["gap_days"].max()
    return {str(k): int(v) for k, v in worst.items()}


def select_quarter_gap_refetches(
    gaps: "dict[str, int]",
    *,
    limit: Optional[int] = None,
    recheck_days: Optional[int] = None,
    today=None,
) -> list[str]:
    """Widest-hole-first, skipping anything re-fetched inside the recheck
    window. ``limit=None`` means no cap — a quarter-gap re-fetch is a
    deliberate, user-initiated action against a list the user just saw, not a
    background sweep, so it does not need the OHLCV path's per-run ceiling."""
    if not gaps:
        return []
    days = (recheck_days if recheck_days is not None
            else config.EARNINGS_GAP_RECHECK_DAYS)
    ref = today or date.today()
    cutoff = ref - timedelta(days=int(days))
    attempts = load_earnings_gap_attempts()
    eligible = [
        (sym, width) for sym, width in gaps.items()
        if not _gap_attempt_is_recent(attempts.get(str(sym)), cutoff)
    ]
    eligible.sort(key=lambda kv: (-kv[1], str(kv[0])))
    if limit is not None and limit >= 0:
        eligible = eligible[:int(limit)]
    return [s for s, _ in eligible]


def _quarter_gap_finding(
    history_df: pd.DataFrame, *, years: Optional[int] = None,
    apply_attempt_ledger: bool = True,
) -> Optional[IntegrityFinding]:
    """Flag tickers with a >135-day hole between consecutive quarters inside
    the recent window. Returns None when clean.

    Restricted to the last ``EARNINGS_GAP_CHECK_YEARS`` because legitimate gaps
    dominate the deep history and would bury the signal: measured store-wide,
    2,700 gap events across 1,262 of 4,858 tickers, most of them IPOs, dark
    periods, fiscal-year changes, or the retention cap leaving one very old
    quarter followed by nothing. Inside a 3-year window a hole bracketed by
    real quarters on BOTH sides is a much stronger indication that something
    was lost.

    ``apply_attempt_ledger`` (default on) hides tickers re-fetched within
    ``config.EARNINGS_GAP_RECHECK_DAYS``. Without it the finding is a
    standing ~525-ticker wall that reports the same names every run whether or
    not anything was done about them, so it can never show progress and the
    legitimately-gapped names (dark companies, fiscal-year changes) drown the
    ones actually worth chasing. Pass False for the unfiltered truth.
    """
    gaps = find_quarter_gap_tickers(history_df, years=years)
    if not gaps:
        return None
    span = years if years is not None else config.EARNINGS_GAP_CHECK_YEARS

    resting = 0
    if apply_attempt_ledger:
        eligible = set(select_quarter_gap_refetches(gaps))
        resting = len(gaps) - len(eligible)
        gaps = {t: w for t, w in gaps.items() if t in eligible}
        if not gaps:
            return None

    tickers = sorted(gaps)
    sample = [
        {"ticker": t, "gap_days": int(gaps[t])}
        for t in sorted(gaps, key=lambda k: -gaps[k])[:5]
    ]
    rested_note = (
        f" A further {resting} ticker(s) are resting — they were re-fetched "
        f"within the last {config.EARNINGS_GAP_RECHECK_DAYS} days and are "
        f"hidden until that window expires."
        if resting else ""
    )
    return IntegrityFinding(
        check="missing_quarter",
        severity="warning",
        affected_rows=int(len(tickers)),
        sample=sample,
        auto_fixable=False,
        description=(
            f"{len(tickers)} ticker(s) have a >{_MAX_QUARTER_GAP_DAYS}-day hole "
            f"between consecutive quarters inside the last {span} year(s) — a "
            f"quarter that should be there is missing. NOT auto-fixable: the "
            f"data has to be re-fetched. Use the Re-fetch button below to run "
            f"a targeted finviz + zacks fill against exactly these tickers; "
            f"each one is then rested for "
            f"{config.EARNINGS_GAP_RECHECK_DAYS} days so the list shrinks to "
            f"what you have not yet tried. Some gaps are legitimate (a company "
            f"that went dark, a fiscal-year change), so treat this as a list "
            f"to investigate rather than a defect count.{rested_note}"
        ),
    )


def _placeholder_mask(
    df: pd.DataFrame, report_dates: pd.Series, today: pd.Timestamp,
) -> pd.Series:
    """Rows with a past report_date and no usable data in EITHER metric.

    Single source of truth shared by ``verify_integrity`` check 14 and its
    fixer, so the rows reported can never diverge from the rows deleted.
    """
    mask = (
        report_dates.notna() & (report_dates <= today)
        & pd.to_numeric(df["reported_eps"], errors="coerce").isna()
    )
    if "reported_rev" in df.columns:
        mask &= pd.to_numeric(df["reported_rev"], errors="coerce").isna()
    return mask


def fix_integrity_issues(
    history_df: pd.DataFrame,
    findings: list[IntegrityFinding],
) -> tuple[pd.DataFrame, list[str]]:
    """Apply auto-fixes from a verify_integrity() result. Returns the
    fixed DataFrame plus a list of human-readable messages describing
    what was done. Non-fixable findings are reported but skipped."""
    df = history_df.copy()
    msgs: list[str] = []

    findings_by_check = {f.check: f for f in findings if f.auto_fixable}

    if "duplicate_pk" in findings_by_check:
        before = len(df)
        df = df.sort_values(
            by="updated_at" if "updated_at" in df.columns else "period_ending",
            na_position="first",
        )
        df = df.drop_duplicates(
            subset=["ticker", "period_ending", "source"], keep="last",
        )
        msgs.append(f"duplicate_pk: dropped {before - len(df)} duplicate rows")

    if "orphan_ticker" in findings_by_check:
        before = len(df)
        df = df.loc[df["ticker"].notna()
                    & (df["ticker"].astype(str).str.strip() != "")]
        msgs.append(f"orphan_ticker: dropped {before - len(df)} rows")

    if "orphan_period" in findings_by_check:
        before = len(df)
        df = df.loc[df["period_ending"].notna()]
        msgs.append(f"orphan_period: dropped {before - len(df)} rows")

    if "null_source" in findings_by_check:
        mask = df["source"].isna() | (df["source"].astype(str).str.strip() == "")
        df.loc[mask, "source"] = "legacy"
        msgs.append(f"null_source: stamped {mask.sum()} rows as 'legacy'")

    if "proxy_dtype_drift" in findings_by_check:
        col = df["report_date_proxy"]
        df["report_date_proxy"] = col.where(col.notna(), False).astype(bool)
        msgs.append("proxy_dtype_drift: coerced report_date_proxy to bool")

    if "rev_column_dtype" in findings_by_check:
        coerced = []
        for c in ("estimated_rev", "reported_rev",
                  "surprise_rev", "surprise_rev_pct"):
            if c in df.columns and df[c].dtype == object:
                df[c] = pd.to_numeric(df[c], errors="coerce")
                coerced.append(c)
        msgs.append(
            f"rev_column_dtype: coerced {', '.join(coerced)} to float"
        )

    if "period_predates_cap" in findings_by_check:
        before = len(df)
        cutoff = pd.Timestamp.today().normalize() - pd.DateOffset(
            years=config.EARNINGS_HISTORY_YEARS,
        )
        df = df.loc[
            pd.to_datetime(df["period_ending"], errors="coerce") >= cutoff
        ]
        msgs.append(f"period_predates_cap: dropped {before - len(df)} rows")

    # Both overlap checks are resolved by re-running dedupe_history (which
    # applies per-slot priority dedup AND the calendar-quarter collapse).
    # Run it once if either fired and report each separately.
    if ("cross_source_slot_overlap" in findings_by_check
            or "calendar_quarter_overlap" in findings_by_check):
        before = len(df)
        df = dedupe_history(df)
        dropped = before - len(df)
        if "cross_source_slot_overlap" in findings_by_check:
            msgs.append(
                f"cross_source_slot_overlap: per-slot priority dedup + "
                f"calendar-quarter collapse dropped {dropped} "
                f"redundant rows"
            )
        if "calendar_quarter_overlap" in findings_by_check:
            msgs.append(
                f"calendar_quarter_overlap: dropped calendar-vs-fiscal "
                f"phantom finnhub rows (re-dedup removed {dropped} rows "
                f"total)"
            )

    # ── Fixers for checks 11-14 (2026-08-12 audit) ────────────────────────
    # The date repairs null report_date and flag the row as a proxy rather than
    # dropping it: period_ending, EPS and revenue are still good, and
    # report_date_proxy is the codebase's existing signal for "this
    # announcement date is not trustworthy" (the reconciler already excludes
    # proxy rows from next_earnings).
    _rd_fix = pd.to_datetime(df["report_date"], errors="coerce") \
        if "report_date" in df.columns else None
    _pe_fix = pd.to_datetime(df["period_ending"], errors="coerce") \
        if "period_ending" in df.columns else None

    if "report_before_period_end" in findings_by_check and _rd_fix is not None:
        mask = _rd_fix.notna() & _pe_fix.notna() & (_rd_fix < _pe_fix)
        df.loc[mask, "report_date"] = pd.NaT
        if "report_date_proxy" in df.columns:
            df.loc[mask, "report_date_proxy"] = True
        msgs.append(
            f"report_before_period_end: nulled report_date on "
            f"{int(mask.sum())} impossible row(s) and flagged them as proxy"
        )

    if "future_report_date" in findings_by_check and _rd_fix is not None:
        today = pd.Timestamp.today().normalize()
        mask = _rd_fix.notna() & (_rd_fix > today)
        if "reported_eps" in df.columns:
            mask &= pd.to_numeric(df["reported_eps"], errors="coerce").notna()
        df.loc[mask, "report_date"] = pd.NaT
        if "report_date_proxy" in df.columns:
            df.loc[mask, "report_date_proxy"] = True
        msgs.append(
            f"future_report_date: nulled report_date on {int(mask.sum())} "
            f"row(s) dated in the future and flagged them as proxy"
        )

    if "absurd_yoy" in findings_by_check:
        nulled = 0
        for c in ("yoy_eps_pct", "yoy_rev_pct"):
            if c not in df.columns:
                continue
            m = (pd.to_numeric(df[c], errors="coerce").abs()
                 > config.YOY_SANITY_MAX_PCT)
            nulled += int(m.sum())
            df.loc[m, c] = float("nan")
        msgs.append(f"absurd_yoy: nulled {nulled} out-of-range YoY value(s)")

    if "placeholder_no_actual" in findings_by_check and _rd_fix is not None:
        today = pd.Timestamp.today().normalize()
        before = len(df)
        # Same mask the check used — a row with revenue is NOT a placeholder
        # and must survive. Keying this on EPS alone would have dropped 3,142
        # rows of real revenue history on the live store.
        #
        # `_rd_fix` is deliberately the PRE-FIX snapshot of report_date, taken
        # before the two nullers above ran. verify_integrity counted against
        # those same original dates, so using them here is what guarantees the
        # number reported equals the number deleted — the property the user is
        # consenting to when they accept the fix.
        df = df.loc[~_placeholder_mask(df, _rd_fix, today)]
        msgs.append(
            f"placeholder_no_actual: dropped {before - len(df)} "
            f"no-data row(s); the gap fill will re-queue those tickers"
        )

    # Surface non-fixable findings so the caller can show them in the UI.
    for f in findings:
        if not f.auto_fixable:
            msgs.append(
                f"{f.check}: NOT auto-fixable — {f.description} "
                f"({f.affected_rows} rows/cols affected)"
            )

    return df.reset_index(drop=True), msgs
