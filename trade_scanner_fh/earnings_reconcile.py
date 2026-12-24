"""earnings_reconcile.py — multi-source unifier for earnings_dates.parquet.

Multi-source priority chain (current ordering):

    last_earnings: nasdaq > yahoo > finviz > zacks > finnhub, among the
                   sources that know the newest report (10.0.0)
    next_earnings: same chain. Finnhub future rows must NOT carry
                   report_date_proxy=True.

Position of the ordering vs prior versions:
  * Nasdaq + Yahoo (live calendar feeds) outrank zacks/finnhub.
    Calendar sources publish real announcement dates; history-derived
    dates lag actual announcements by anywhere from minutes to weeks.
  * Zacks history is the next fallback when calendar sources don't
    cover a ticker — its `report_date` is the real announcement.
  * Finnhub is the last resort — only used when nothing else covers
    the ticker.
  (SEC EDGAR source removed 2026-05-31.)

`> today` filter is applied consistently to next_earnings so a stale
date from any source is cleared (Phase 1 stale-Yahoo bug fix
generalized to all sources).

Source label on the consolidated row reflects WHICH source produced
which position:

    same source for last+next  →  "{src}_derived"  (e.g. "zacks_derived")
    different sources          →  "{last_src}+{next_src}_aug"
                                  (e.g. "nasdaq+yahoo_aug",
                                   "zacks+finnhub_aug")
    only last                  →  "{src}_derived"
    only next                  →  "{src}_derived"
    neither                    →  ticker skipped

Public API:
    reconcile_earnings_dates(affected_tickers=None) -> (z, y, aug)
"""
from __future__ import annotations

import logging
from datetime import datetime
from typing import Optional

import pandas as pd

from . import config  # noqa: F401  (re-exported for tests' monkeypatching)
from . import earnings_cache as ec
from . import earnings_history as eh

log = logging.getLogger("scanner.earnings_reconcile")


# ──────────────────────────────────────────────────────────────────────
# Per-source extraction helpers
# ──────────────────────────────────────────────────────────────────────

# Sources eligible for the last_earnings position, in priority order.
# Live calendar feeds (nasdaq, yahoo) outrank history-derived sources;
# among history-derived, finviz > zacks > finnhub (matching the
# earnings_history dedup priority). Finviz carries real announcement
# dates + times so it leads the history group.
_LAST_PRIORITY = ("nasdaq", "yahoo", "finviz", "zacks", "finnhub")
# Sources eligible for the next_earnings position, in priority order.
# Finnhub future rows must NOT be proxy=True.
_NEXT_PRIORITY = ("nasdaq", "yahoo", "finviz", "zacks", "finnhub")

# When the source label collapses to "{src}_derived" / "{src}":
_SAME_SRC_LABEL = {
    "finviz": "finviz_derived",
    "zacks": "zacks_derived",
    "finnhub": "finnhub_derived",
    "nasdaq": "nasdaq",
    "yahoo": "yahoo",
}


def _extract_history_lookups(
    history_df: Optional[pd.DataFrame],
    source: str,
    today: pd.Timestamp,
) -> dict[str, tuple[pd.Timestamp, pd.Timestamp]]:
    """Return per-ticker ``(last, next)`` from history rows for a single
    source. Last = max(report_date ≤ today). Next = min(report_date >
    today) excluding Finnhub's proxy rows (period_ending stand-ins are
    NOT real announcement dates and must not be promoted to
    next_earnings)."""
    out: dict[str, tuple[pd.Timestamp, pd.Timestamp]] = {}
    if history_df is None or history_df.empty:
        return out
    if "source" not in history_df.columns:
        return out
    sub = history_df.loc[history_df["source"] == source]
    if sub.empty:
        return out

    for ticker, grp in sub.groupby("ticker"):
        rd = pd.to_datetime(grp["report_date"], errors="coerce")
        past = rd.loc[rd <= today]
        future = rd.loc[rd > today]
        # Finnhub: drop proxy rows from the future-set so a period_end
        # placeholder doesn't get promoted to next_earnings.
        if source == "finnhub" and "report_date_proxy" in grp.columns:
            future_idx = future.index
            mask = ~grp.loc[future_idx, "report_date_proxy"].fillna(False).astype(bool)
            future = future.loc[mask]
        last_ts = past.max() if not past.empty else pd.NaT
        next_ts = future.min() if not future.empty else pd.NaT
        out[str(ticker)] = (last_ts, next_ts)
    return out


def _extract_dates_lookup(
    dates_df: Optional[pd.DataFrame],
    source: str,
) -> dict[str, tuple[pd.Timestamp, pd.Timestamp]]:
    """Return per-ticker ``(last, next)`` from dates rows for a single
    source. ``source="yahoo"`` ALSO collects rows whose source is
    "legacy" / "unknown" / any prior reconciler output that isn't
    "nasdaq" — pre-Phase-3 fills lacked precise source tags but were
    overwhelmingly Yahoo-derived in practice.

    **Audit 2026-08-12 (INT-4).** Each position is now matched on its own
    immutable origin column (``last_source`` / ``next_source``) when the row
    carries one. The old exact ``source ==`` match read the same mutable label
    the reconciler had just rewritten: ``finviz_fill`` writes the forward date
    as ``source="finviz"``, pass #1 relabelled that row ``finviz_derived``, and
    pass #2 — finding no ``source == "finviz"`` row — NaT'd a date that exists
    nowhere else (finviz history holds only past quarters). Matching per
    position makes every pass idempotent, and stops a ``nasdaq+yahoo_aug`` row
    from laundering nasdaq's date into the yahoo bucket on the next sweep.

    Rows predating the columns (NA) keep the legacy whole-row semantics, so
    nothing already on disk changes meaning.
    """
    out: dict[str, tuple[pd.Timestamp, pd.Timestamp]] = {}
    if dates_df is None or dates_df.empty:
        return out
    if "source" not in dates_df.columns:
        return out

    if source == "yahoo":
        # Conservative bucket: rows whose source is "yahoo", "legacy",
        # or a prior reconcile output that included yahoo as a
        # contributor (e.g. "yahoo+nasdaq_aug", "zacks+yahoo_aug",
        # "finnhub+yahoo_aug"). The yahoo+ label is sufficient evidence
        # that yahoo's raw fill supplied at least one position on this
        # row, so the row's last/next values are usable yahoo data.
        # Prior reconcile outputs WITHOUT yahoo (zacks_derived,
        # finnhub_derived, nasdaq) are excluded — their data came from
        # other sources and must re-derive through their own chain step
        # rather than being laundered through the yahoo step.
        src_str = dates_df["source"].fillna("legacy").astype(str).str.lower()
        label_match = (
            (src_str == "yahoo")
            | (src_str == "legacy")
            | (src_str == "unknown")
            | src_str.str.contains("yahoo", na=False)
        )
    else:
        label_match = dates_df["source"] == source

    # A row also qualifies when either position explicitly names this source,
    # even though the compound label no longer does — that is the whole point
    # of INT-4. Selected here, then applied per position below.
    has_positions = all(
        c in dates_df.columns for c in ("last_source", "next_source")
    )
    if has_positions:
        last_owned = dates_df["last_source"].astype("string") == source
        next_owned = dates_df["next_source"].astype("string") == source
        sub = dates_df.loc[label_match | last_owned.fillna(False)
                           | next_owned.fillna(False)]
    else:
        sub = dates_df.loc[label_match]

    if sub.empty:
        return out

    # Collapse duplicates by ticker — keep the most recently-updated row.
    if "updated_at" in sub.columns:
        sub = sub.sort_values("updated_at", ascending=False)
    sub = sub.drop_duplicates(subset=["ticker"], keep="first")

    label_of = label_match.reindex(sub.index, fill_value=False)
    for idx, row in sub.iterrows():
        t = str(row["ticker"])
        last = row.get("last_earnings")
        nxt = row.get("next_earnings")
        if has_positions:
            # An explicit origin decides the position outright. A NULL origin
            # is a pre-INT-4 row, which keeps the old whole-row semantics: the
            # value counts only if the compound label matched.
            by_label = bool(label_of.loc[idx])
            last_src = row.get("last_source")
            nxt_src = row.get("next_source")
            last = (last if str(last_src) == source else pd.NaT) \
                if pd.notna(last_src) else (last if by_label else pd.NaT)
            nxt = (nxt if str(nxt_src) == source else pd.NaT) \
                if pd.notna(nxt_src) else (nxt if by_label else pd.NaT)
        out[t] = (last, nxt)
    return out


# ──────────────────────────────────────────────────────────────────────
# Priority-chain pickers
# ──────────────────────────────────────────────────────────────────────

def _pick_last(
    ticker: str,
    lookups: dict[str, dict[str, tuple[pd.Timestamp, pd.Timestamp]]],
) -> tuple[Optional[pd.Timestamp], Optional[str]]:
    """The newest report any source knows, as the first source in
    _LAST_PRIORITY gives it.
    ``lookups`` is keyed by source name (one of the priority entries).

    10.0.0 (BUG-9.7.2-08): the priority used to decide alone, so a calendar
    that had lost a company's latest report (Nasdaq: DDS, GSHD) hid it from
    every other source, for the date filters and for the due rule. Now the
    priority chooses among the sources that know the newest report: dates up
    to EARNINGS_SAME_REPORT_DAYS apart are the same one."""
    found = []
    for src in _LAST_PRIORITY:
        entry = lookups.get(src, {}).get(ticker)
        if entry is not None and pd.notna(entry[0]):
            found.append((pd.Timestamp(entry[0]), src))
    if not found:
        return None, None
    newest = max(ts for ts, _src in found)
    same = pd.Timedelta(days=config.EARNINGS_SAME_REPORT_DAYS)
    return next((ts, src) for ts, src in found if newest - ts <= same)


def _pick_next(
    ticker: str,
    today: pd.Timestamp,
    lookups: dict[str, dict[str, tuple[pd.Timestamp, pd.Timestamp]]],
) -> tuple[Optional[pd.Timestamp], Optional[str]]:
    """Walk _NEXT_PRIORITY and return the first non-null next_earnings
    that is strictly > today (Phase 1 stale-date fix, generalized)."""
    for src in _NEXT_PRIORITY:
        entry = lookups.get(src, {}).get(ticker)
        if entry is None:
            continue
        next_ts = entry[1]
        if pd.notna(next_ts) and pd.Timestamp(next_ts) > today:
            return pd.Timestamp(next_ts), src
    return None, None


def _source_label(last_src: Optional[str], next_src: Optional[str]) -> str:
    """Compound source label — backwards-compatible with Phase 1 outputs:
    ``"zacks_derived"``, ``"zacks+yahoo_aug"``, etc.

    * Same source for both → ``"{src}_derived"`` (or just ``"nasdaq"``
      / ``"yahoo"`` for date-only sources, matching Phase 1 conventions).
    * Different sources → ``"{last_src}+{next_src}_aug"``.
    * Only one position filled → ``_SAME_SRC_LABEL[src]``.
    * Neither → ``"unknown"`` (caller should skip the row).
    """
    if last_src and next_src:
        if last_src == next_src:
            return _SAME_SRC_LABEL.get(last_src, last_src)
        return f"{last_src}+{next_src}_aug"
    if last_src:
        return _SAME_SRC_LABEL.get(last_src, last_src)
    if next_src:
        return _SAME_SRC_LABEL.get(next_src, next_src)
    return "unknown"


# Sources whose data lives in earnings_history.parquet. Used by the
# (z, y, aug) classifier below to preserve Phase 1 counter semantics.
_HISTORY_SOURCES = {"finviz", "zacks", "finnhub"}


def _classify(last_src: Optional[str], next_src: Optional[str]) -> str:
    """Return one of ``"z"`` / ``"y"`` / ``"aug"`` for the
    backward-compat counters returned by reconcile_earnings_dates.

    Phase 1 semantics preserved + extended:
      * "z" — every position that's filled comes from a history source
        (zacks or finnhub). No mixing with dates_df sources.
      * "y" — no history source involved at all. Pure dates passthrough
        (nasdaq, yahoo, or legacy).
      * "aug" — mixed: at least one position from history, the other
        from dates. The Phase 1 "zacks+yahoo_aug" case lives here.
    """
    last_h = last_src in _HISTORY_SOURCES
    next_h = next_src in _HISTORY_SOURCES
    last_present = last_src is not None
    next_present = next_src is not None

    if last_h and (next_h or not next_present):
        return "z"
    if next_h and not last_present:
        # next from history, last empty (rare edge case)
        return "z"
    if last_h or next_h:
        # one position from history, the other from dates
        return "aug"
    # Neither position from history — pure dates passthrough.
    return "y"


def describe_reconcile_counts(z: int, y: int, aug: int) -> str:
    """The (z, y, aug) counters in plain English, for the log and the
    Reconcile menu action (2026-10-18). The bare letters meant nothing to a
    new user; the counters themselves are unchanged (`_classify`)."""
    total = z + y + aug
    return (
        f"Earnings dates reconciled for {total:,} ticker(s): "
        f"{z:,} from past earnings reports (Finviz / Zacks / Finnhub), "
        f"{y:,} from the earnings calendars (Nasdaq / Yahoo), "
        f"{aug:,} using both (one date from each)."
    )


# ──────────────────────────────────────────────────────────────────────
# reconcile_earnings_dates
# ──────────────────────────────────────────────────────────────────────

def reconcile_earnings_dates(
    affected_tickers: Optional[list[str]] = None,
    *,
    today: Optional[pd.Timestamp] = None,
    history_df: Optional[pd.DataFrame] = None,
    dates_df: Optional[pd.DataFrame] = None,
) -> tuple[int, int, int]:
    """Rebuild earnings_dates.parquet using the Phase 4 priority chain
    (see module docstring).

    Args:
        affected_tickers: when given, only these tickers are
            recomputed (their existing rows are replaced; all other
            rows are preserved). When None, every ticker known to any
            source is considered.
        today: override reference date for past/future classification.
            Defaults to ``pd.Timestamp.today().normalize()``.
        history_df / dates_df: optional in-memory overrides used by
            tests + the Phase 3 shim to avoid round-tripping through
            disk. None → load from disk.

    Returns:
        ``(z_count, y_count, aug_count)`` — backward-compat counters.
        See ``_classify`` for the exact semantics.
    """
    # 10.0.0 (BUG-9.7.2-07): a file that is there but can't be read is not an
    # empty one. Without the history or the calendar dates every ticker would
    # be rebuilt from what is left, so nothing is changed and the next pass
    # does it.
    if history_df is None:
        history_df = eh.load_earnings_history()
        if history_df is None and eh.history_read_failed() \
                and config.EARNINGS_HISTORY_PARQUET.exists():
            log.error("reconcile skipped: earnings_history.parquet can't be read")
            return 0, 0, 0
    _dates_supplied = dates_df is not None
    if dates_df is None:
        dates_df = ec.load_earnings_cache()
        if dates_df is None and config.EARNINGS_PARQUET.exists():
            log.error("reconcile skipped: earnings_dates.parquet can't be read")
            return 0, 0, 0

    if today is None:
        today = pd.Timestamp.today().normalize()
    now = pd.Timestamp(datetime.now())

    # Audit 2026-08-16 (F4): prefer the per-source date store. Before it, every
    # date source wrote into the SAME one-row-per-ticker record, so the last
    # fill to run won the value and the reconciler could only read that
    # collapsed row back — the priority chain below never actually applied to
    # nasdaq / yahoo / finviz-next. `_extract_dates_lookup`'s label matching
    # existed only to guess whose date it was looking at.
    #
    # Falls back to that legacy path when the per-source store is absent (a
    # pre-F4 data directory), so nothing on disk changes meaning.
    src_dates = ec.load_source_dates()
    if src_dates is None and not _dates_supplied and config.earnings_source_parquet().exists():
        log.error("reconcile skipped: %s can't be read", config.earnings_source_parquet().name)
        return 0, 0, 0
    have_src = src_dates is not None and not src_dates.empty

    def _dates_for(source: str) -> dict:
        """Per-source lookup, falling back to the legacy label matching when
        this source has nothing in the new store yet.

        The fallback is PER SOURCE, not per store: during a transition the new
        store fills up one fill at a time, so after the first yahoo fill it
        exists but knows nothing about nasdaq. Gating on the store as a whole
        would silently discard nasdaq's dates until its next sweep. Anyone
        starting from a wiped data directory never sees either path differ.
        """
        if have_src:
            found = ec.source_dates_lookup(source, src_dates)
            if found:
                return found
        return _extract_dates_lookup(dates_df, source)

    # finviz is a hybrid source: its LAST comes from the per-quarter
    # history (real announcement dates), but its NEXT comes from the dates
    # cache — finviz_fill writes the forward `earningsDate` there as a
    # source="finviz" row, because the per-quarter history holds only PAST
    # quarters (forward/estimate rows are dropped at fill time). Merge the
    # two so finviz contributes a next_earnings without ever putting a
    # future NaN-actual row into the per-quarter history.
    fv_hist = _extract_history_lookups(history_df, "finviz", today)
    fv_dates = _dates_for("finviz")
    finviz_lookup: dict[str, tuple[pd.Timestamp, pd.Timestamp]] = {}
    for t in set(fv_hist) | set(fv_dates):
        h_last, h_next = fv_hist.get(t, (pd.NaT, pd.NaT))
        d_last, d_next = fv_dates.get(t, (pd.NaT, pd.NaT))
        last = h_last if pd.notna(h_last) else d_last
        # Prefer the cache's forward date for NEXT; fall back to any future
        # history row (normally none for finviz). _pick_next still applies
        # the > today filter, so a stale cached date can't leak through.
        nxt = d_next if pd.notna(d_next) else h_next
        finviz_lookup[t] = (last, nxt)

    # Per-source raw-data lookups
    lookups = {
        "finviz":  finviz_lookup,
        "zacks":   _extract_history_lookups(history_df, "zacks", today),
        "finnhub": _extract_history_lookups(history_df, "finnhub", today),
        "nasdaq":  _dates_for("nasdaq"),
        "yahoo":   _dates_for("yahoo"),
    }

    # Candidates: every ticker present in any lookup.
    all_known = (set(lookups["finviz"]) | set(lookups["zacks"])
                 | set(lookups["finnhub"]) | set(lookups["nasdaq"])
                 | set(lookups["yahoo"]))
    if affected_tickers is None:
        candidates = all_known
    else:
        candidates = set(affected_tickers)

    z_count = 0
    y_count = 0
    aug_count = 0
    new_rows: list[dict] = []

    for t in sorted(candidates):
        last_ts, last_src = _pick_last(t, lookups)
        next_ts, next_src = _pick_next(t, today, lookups)
        if last_ts is None and next_ts is None:
            # No usable data anywhere for this ticker — skip rather than
            # write a NaT/NaT row.
            continue

        new_rows.append({
            "ticker": t,
            "last_earnings": last_ts if last_ts is not None else pd.NaT,
            "next_earnings": next_ts if next_ts is not None else pd.NaT,
            "updated_at": now,
            "source": _source_label(last_src, next_src),
            # Audit INT-4: the immutable per-position origins. `source` above
            # is a compound label this function rewrites every pass; these are
            # what the NEXT pass reads its own inputs back out of.
            "last_source": last_src if last_src else pd.NA,
            "next_source": next_src if next_src else pd.NA,
        })

        kind = _classify(last_src, next_src)
        if kind == "z":
            z_count += 1
        elif kind == "y":
            y_count += 1
        else:
            aug_count += 1

    new_df = pd.DataFrame(new_rows) if new_rows else None
    affected_set = None if affected_tickers is None else set(affected_tickers)

    # Merge under the shared cache lock: rows for processed tickers replace any
    # existing entries; rows for tickers OUTSIDE the candidate set are
    # preserved. When we loaded the cache from disk (production), re-read the
    # freshest snapshot inside the lock so rows a concurrent writer added for
    # non-candidate tickers since our load aren't dropped. When the caller
    # supplied dates_df (tests / in-memory), honor it verbatim.
    with ec.DATES_WRITE_LOCK:
        if _dates_supplied:
            base = dates_df
        else:
            latest = ec.load_earnings_cache()
            if latest is None and config.EARNINGS_PARQUET.exists():
                log.error("reconcile not saved: earnings_dates.parquet can't be read")
                return 0, 0, 0
            base = latest if latest is not None else dates_df

        # Which existing rows to drop before appending the recomputed ones:
        #  - targeted reconcile: the FULL affected set, so a targeted ticker
        #    that now yields NO usable date has its stale row REMOVED rather
        #    than silently preserved (audit M24);
        #  - full sweep: only the tickers we produced fresh rows for.
        if affected_set is not None:
            drop = affected_set
        elif new_df is not None:
            drop = set(new_df["ticker"])
        else:
            drop = set()

        had_base = base is not None and not base.empty
        if new_df is None:
            # No fresh rows. Only write if we're actually removing a stale row
            # for a targeted ticker that yielded nothing — otherwise leave the
            # cache untouched (preserves the empty-input / unknown-ticker
            # no-op behavior).
            if (not had_base or not drop
                    or not bool(base["ticker"].isin(drop).any())):
                log.debug("reconcile: nothing to write — earnings_dates untouched")
                return z_count, y_count, aug_count
            combined = base.loc[~base["ticker"].isin(drop)].reset_index(drop=True)
        elif had_base:
            keep = base.loc[~base["ticker"].isin(drop)]
            combined = pd.concat([keep, new_df], ignore_index=True)
        else:
            combined = new_df
        ec.save_earnings_cache(combined)
    log.info("%s", describe_reconcile_counts(z_count, y_count, aug_count))
    return z_count, y_count, aug_count


# Phase 6.5: `fill_yahoo_gaps` was removed. After Phase 4/5.5 every
# fill auto-reconciles, so calling targeted_fill_yahoo directly with a
# pre-computed gap list (the path Phase 3 already exposed via the
# "Targeted Fill Earnings Dates (Yahoo)" menu action) is functionally
# equivalent without the triple-reconcile this function used to chain.
