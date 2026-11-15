"""Per-slot dedup and merge: the source priority chain, calendar-duplicate drops, value mixing across sources, and the span rule a fill's response supersedes.

Part of the `earnings_history` package (split from one module in v9.0.0;
every name is still importable as `earnings_history.<name>`).
"""
from __future__ import annotations

import logging
from typing import Optional

import numpy as np
import pandas as pd

from .schema import (
    COLUMNS,
    ESTIMATE_SOURCE,
    _ESTIMATE_COLUMNS,
    _MERGEABLE_VALUE_COLS,
    _REPORTED_SOURCES,
    _SOURCE_PRIORITY,
    _SOURCE_PRIORITY_FALLBACK,
)

log = logging.getLogger("scanner.earnings_history")


def coerce_value_dtypes(df: pd.DataFrame) -> pd.DataFrame:
    """Force the numeric value columns to a real numeric dtype.

    Fill rows are built as dicts, so a column whose every value is ``None`` for
    this batch — a finnhub-only fill has no revenue at all, ever — arrives as
    OBJECT dtype. Concatenating that onto the float64 column already on disk is
    what pandas 2.2 warns about ("concatenation with empty or all-NA entries is
    deprecated ... this will no longer exclude all-NA columns when determining
    the result dtypes"), and in pandas 3 it resolves to an object column on
    disk. That is the exact drift ``verify_integrity`` check #6 was written to
    report — "typically because every value is None" — so this fixes the cause
    rather than waiting to detect the symptom.

    Only object-dtype columns are touched, so a well-formed frame pays nothing.
    """
    for col in _MERGEABLE_VALUE_COLS:
        if col in df.columns and df[col].dtype == object:
            df[col] = pd.to_numeric(df[col], errors="coerce")
    return df


def strip_foreign_estimates(df: pd.DataFrame) -> pd.DataFrame:
    """Null every estimate-derived column on rows whose ``source`` is not
    ``ESTIMATE_SOURCE`` (audit 2026-08-16, F14).

    The estimate and its surprise are one provider's opinion and are
    inextricably paired, so the whole cluster comes from a single source and
    the columns mean the same thing on every row of the store. Other sources
    keep supplying these figures — they stay in the ``earnings_raw`` audit
    layer and are still visible to the cross-source disagreement report — they
    just never reach the consumer parquet.

    Applied on EVERY save, canonical or not, so a single-source zacks row can't
    smuggle one in either. Foreign values already on disk are cleaned by the
    first save that touches them, so no migration is needed.

    Mutates and returns ``df`` — callers already hold a copy.
    """
    import numpy as np

    if "source" not in df.columns or df.empty:
        return df
    cols = [c for c in _ESTIMATE_COLUMNS if c in df.columns]
    if not cols:
        return df
    foreign = df["source"].astype(str).str.lower() != ESTIMATE_SOURCE
    if foreign.any():
        df.loc[foreign, cols] = np.nan
    return df


def ensure_group_sources(df: pd.DataFrame) -> pd.DataFrame:
    """Materialise ``eps_source`` / ``rev_source`` — the origin of this row's
    ``reported_eps`` / ``reported_rev``.

    Defaults to ``source``: a row that never took part in a cross-source merge
    got its reported values from its own source. Rows written before the
    columns existed are covered by the same rule. A row with no reported value
    gets NA rather than a source, because there is no value to attribute.

    Always leaves the columns as plain object dtype. They are coerced to
    ``category`` once, at the single write path in ``save_earnings_history`` —
    doing it here instead would make every later assignment a categorical
    set-item, and a value outside the existing categories raises
    (``TypeError: Cannot setitem on a Categorical with a new category``). That
    is not hypothetical: it is exactly what a cross-source merge does.

    Mutates and returns ``df`` — callers already hold a copy.
    """
    if "source" not in df.columns:
        return df
    base = df["source"].astype(str)
    for col, anchor in _REPORTED_SOURCES:
        if col not in df.columns:
            cur = pd.Series(pd.NA, index=df.index, dtype="object")
        else:
            cur = df[col].astype("object")
        # Plain masked assignment rather than `.where`: on object dtype the
        # latter emits the Pandas 2.2 "Downcasting behavior in ... 'where'"
        # FutureWarning, which this codebase already sidesteps elsewhere (see
        # the report_date_proxy handling in load_earnings_history).
        blank = cur.isna() | (cur.astype(str).str.strip() == "")
        if blank.any():
            cur = cur.copy()
            cur[blank] = base[blank]
        if anchor in df.columns:
            absent = pd.to_numeric(df[anchor], errors="coerce").isna()
            if absent.any():
                cur = cur.copy()
                cur[absent] = pd.NA
        df[col] = cur
    return df


# Sources whose ``period_ending`` is the TRUE fiscal-quarter end (day-1 of
# the fiscal-end month). Finnhub is deliberately EXCLUDED: its
# ``/stock/earnings`` ``period`` is the calendar-quarter-end of the calendar
# quarter that *contains* the fiscal-quarter end, so its ``period_ending`` is
# calendar-normed and can disagree with the fiscal grid for non-calendar
# fiscal years. This is true for EVERY finnhub row regardless of
# ``report_date_proxy`` (the proxy flag only records whether a real
# announcement date was found — it does NOT track the period_ending norming).
_FISCAL_ACCURATE_SOURCES: frozenset = frozenset({"finviz", "zacks"})


def _calendar_dup_drop_mask(df: pd.DataFrame) -> pd.Series:
    """Boolean mask: True for rows to DROP as calendar-vs-fiscal phantom
    duplicates. A row from a calendar-normed source (any source NOT in
    ``_FISCAL_ACCURATE_SOURCES`` — currently only finnhub) is a phantom
    duplicate when a fiscal-accurate source (finviz/zacks) already holds a
    row for the same ``(ticker, CALENDAR quarter)``.

    Why this is needed (the calendar-vs-fiscal bug)
    ----------------------------------------------
    Finviz/Zacks store a quarter under its true fiscal-quarter end
    (``period_ending`` = day-1 of the fiscal-end month). Finnhub's
    ``/stock/earnings`` ``period`` is the calendar-quarter-end of the
    calendar quarter that *contains* that fiscal-end, normalized to day-1
    (Mar/Jun/Sep/Dec). For a non-calendar fiscal year (e.g. BBCP, FY ends
    Oct-31) the same earnings event therefore lands at two different
    ``period_ending`` values — finviz 2025-04-01 vs finnhub 2025-06-01 —
    so the per-(ticker, period_ending) dedup can't see they're the same
    event. But both *always* fall in the same CALENDAR quarter (Q2 2025
    here), because finnhub buckets the fiscal quarter into its containing
    calendar quarter and the fiscal-end month is by definition inside that
    quarter. So a calendar-quarter key reunites them — for ALL finnhub
    rows, not just ``report_date_proxy=True`` ones (a finnhub row gets
    proxy=False whenever /calendar/earnings supplied a real announcement
    date, but its period_ending is still calendar-normed).

    Safety
    ------
    Only NON-fiscal-accurate rows (finnhub) are ever flagged, and only
    when a fiscal-accurate row covers the same calendar quarter. Finviz/
    Zacks rows are never dropped here, so a genuine stub / fiscal-year-
    change quarter — which would appear as TWO same-source fiscal-accurate
    rows in one calendar quarter — is always safe. A finnhub row with no
    fiscal-accurate cover in its calendar quarter (genuine gap-fill) is
    kept. Companies report one fiscal quarter per calendar quarter, so a
    finnhub row sharing a calendar quarter with a finviz/zacks row is the
    SAME event and is correctly collapsed to the higher-priority source.
    """
    if df is None or df.empty or "source" not in df.columns:
        return pd.Series(False, index=getattr(df, "index", pd.RangeIndex(0)))
    src = df["source"].astype(str).str.lower()
    accurate = src.isin(_FISCAL_ACCURATE_SOURCES)
    pe = pd.to_datetime(df["period_ending"], errors="coerce")
    valid = pe.notna()
    if not ((~accurate) & valid).any():
        return pd.Series(False, index=df.index)
    # (ticker, calendar quarter) key. Default "Q" freq is calendar
    # quarters (Q-DEC), which is exactly the bucketing we want.
    cal_q = (
        df["ticker"].astype(str) + "|" + pe.dt.to_period("Q").astype(str)
    )
    covered_keys = set(cal_q[valid & accurate])
    if not covered_keys:
        return pd.Series(False, index=df.index)
    return (~accurate) & valid & cal_q.isin(covered_keys)


def _merge_slot_values(df: pd.DataFrame) -> pd.DataFrame:
    """Fill each slot's winner from the best available same-slot value, one
    COLUMN at a time (audit 2026-08-16, F13/F14).

    ``df`` must already be sorted winner-first within each
    ``(ticker, period_ending)`` group and carry a RangeIndex.

    Reported actuals mix freely, per column. Every source quotes the same
    adjusted / non-GAAP basis, so a quarter may legitimately end up with a
    zacks ``reported_eps``, a finnhub ``reported_rev`` and finviz estimate /
    surprise figures. Each value is taken from the highest-priority row in the
    slot that has it — which is just a within-slot back-fill, because the rows
    are already in priority order.

    The estimate-derived columns are the exception: they fill only from a
    finviz donor, so one source's estimate can never cross onto another row.
    A row's OWN estimate is left alone here — removing a legacy non-finviz
    estimate is ``strip_foreign_estimates``' job at save time, and doing it
    here would also change what a scan displays relative to what is on disk.

    ``eps_source`` / ``rev_source`` are computed from the PRE-merge nulls, so
    they name the row that actually supplied each reported value.
    """
    keys = ["ticker", "period_ending"]
    if not set(keys).issubset(df.columns) or df.empty:
        return df

    # Provenance first — from the pre-merge nulls, before the back-fill blurs
    # which row held what.
    #
    # The donor contributes its own `<x>_source`, NOT its `source`. Those differ
    # precisely when the donor already carries a value inherited from a third
    # source, which is the steady state after the first merge: a row can sit on
    # disk as source=finviz / rev_source=zacks, and re-deriving from `source`
    # would relabel zacks' revenue as finviz on the very next save. Every save
    # re-runs this, so that mislabelling would compound silently.
    df = ensure_group_sources(df)
    for src_col, anchor in _REPORTED_SOURCES:
        if anchor not in df.columns or "source" not in df.columns:
            continue
        has = pd.to_numeric(df[anchor], errors="coerce").notna()
        if not has.any():
            df[src_col] = pd.NA
            continue
        donors = (
            df.loc[has, keys + [src_col]]
              .groupby(keys, sort=False).head(1)
              .set_index(keys)
        )
        want = pd.MultiIndex.from_frame(df[keys])
        df[src_col] = donors[src_col].astype("object").reindex(want).to_numpy()

    # Values — highest-priority non-null per column within the slot.
    est_cols = [c for c in _ESTIMATE_COLUMNS if c in df.columns]
    plain_cols = [c for c in _MERGEABLE_VALUE_COLS
                  if c in df.columns and c not in est_cols]

    if plain_cols:
        grp = df.groupby(keys, sort=False)
        for c in plain_cols:
            df[c] = grp[c].bfill()

    if est_cols and "source" in df.columns:
        # The estimate-derived columns fill only from a finviz DONOR. Stripping
        # the whole frame here instead would be wrong in two ways: it is a
        # write-time concern (save_earnings_history owns it), and this function
        # also runs on the READ path, where nulling a legacy row's own zacks
        # estimate would silently change what a scan shows versus what is
        # actually on disk. Masking the donor pool gets the guarantee that
        # matters — a foreign estimate can never CROSS onto another row, where
        # the save-time strip would no longer recognise it as foreign because
        # the receiving row's `source` is finviz.
        import numpy as np  # noqa: F401 - Series.where uses NaN by default

        finviz_only = df["source"].astype(str).str.lower() == ESTIMATE_SOURCE
        visible = pd.DataFrame(
            {c: df[c].where(finviz_only) for c in est_cols}, index=df.index,
        )
        donated = visible.groupby([df[k] for k in keys], sort=False).bfill()
        for c in est_cols:
            gap = df[c].isna()
            if gap.any():
                df.loc[gap, c] = donated.loc[gap, c]
    return df


def dedupe_history(
    history_df: Optional[pd.DataFrame],
    *,
    merge_sources: bool = False,
) -> pd.DataFrame:
    """Per-(ticker, period_ending) priority dedup: for each fiscal-
    quarter slot the highest-priority source wins. Priority order is
    defined by ``_SOURCE_PRIORITY`` (currently finviz > zacks > finnhub).
    Within the same source, the most-recently-updated row wins.

    Gap-fill semantics: a ticker can carry rows from multiple sources
    as long as each row covers a different period_ending. E.g., Zacks
    covers Q1-Q4 2025 + Q1 2026 and Finnhub additionally provides Q3
    2024 → both source sets survive because they fill different slots.
    For the same slot, the highest-priority source's row replaces the
    lower-priority ones. Every source writes the same adjusted /
    non-GAAP basis (the GAAP EDGAR source was removed 2026-05-31), so
    there is no cross-basis mixing to reconcile.

    ``merge_sources``: before the losing rows are dropped, fill each
    value column on the slot winner from the highest-priority same-slot
    row that has it, and stamp ``eps_source`` / ``rev_source`` with where
    the reported actuals came from. See ``_merge_slot_values``.

    Audit 2026-08-16 (F13): this is now ON for the write-time canonical
    dedup too. It used to be read-side only, which made it dead code —
    the canonical save deleted the loser rows before any reader could
    inherit from them (measured: 0 of 215,469 on-disk slots carried more
    than one source). The cost was 1,562 finviz quarters showing an EPS
    and a blank revenue, 1,069 of which had revenue sitting unused in a
    zacks row that the dedup was about to discard.

    Returns an empty COLUMNS-shaped frame on None / empty input.
    """
    if history_df is None or history_df.empty:
        return pd.DataFrame(columns=COLUMNS)
    df = history_df.copy()
    if "source" not in df.columns:
        # Pre-Phase-2 file with no source column — nothing to dedup on.
        return df.reset_index(drop=True)

    src_str = df["source"].astype(str).str.lower()
    df["_prio"] = src_str.map(_SOURCE_PRIORITY).fillna(_SOURCE_PRIORITY_FALLBACK)

    sort_cols = ["ticker", "period_ending", "_prio"]
    if "updated_at" in df.columns:
        sort_cols.append("updated_at")
        # ticker ASC, period_ending ASC, _prio ASC (lower wins so the
        # highest-priority source floats to the top of each group),
        # updated_at DESC so the most-recently-updated row beats older
        # writes from the same source. drop_duplicates(keep="first")
        # then picks the winner per (ticker, period_ending).
        ascending = [True, True, True, False]
    else:
        ascending = [True, True, True]

    df = df.sort_values(sort_cols, ascending=ascending, kind="stable")
    df = df.reset_index(drop=True)

    if merge_sources:
        df = _merge_slot_values(df)

    df = (
        df.drop_duplicates(subset=["ticker", "period_ending"], keep="first")
          .drop(columns="_prio")
          .reset_index(drop=True)
    )

    # Cross-source calendar-quarter collapse: after the exact-slot dedup,
    # drop calendar-normed finnhub rows whose calendar quarter is already
    # covered by a fiscal-accurate (finviz/zacks) row. This removes the
    # calendar-vs-fiscal phantom duplicates that the (ticker,
    # period_ending) key can't catch. See ``_calendar_dup_drop_mask``.
    cal_dups = _calendar_dup_drop_mask(df)
    if cal_dups.any():
        df = df.loc[~cal_dups].reset_index(drop=True)

    keep = [c for c in COLUMNS if c in df.columns]
    extra = [c for c in df.columns if c not in keep]
    return df[keep + extra].reset_index(drop=True)


def rows_superseded_by(
    existing: Optional[pd.DataFrame],
    new_df: Optional[pd.DataFrame],
    source: str,
) -> pd.Series:
    """Boolean mask over ``existing``: which stored rows this fill response
    is entitled to replace.

    Audit 2026-08-16 (F1, CRITICAL). Both flush paths used to drop EVERY
    ``(ticker, source)`` row and write whatever the current response returned,
    with no comparison against what was already stored. A 200-OK-but-SHORT
    response — a partially-rendered finviz page, a CDN-cached stub, a trimmed
    finnhub array, a zacks page carrying fewer table rows — therefore truncated
    that ticker's history permanently and silently. The INT-1 guard does not
    cover this: it refuses to write when the store is UNREADABLE, which is a
    different failure. Nothing compared row counts, nothing checked coverage,
    and `verify_integrity` had no regression check, so this could run for months
    without leaving a trace.

    The rule
    --------
    **A response is authoritative over the span it covers, and only that span.**
    Stored rows whose ``period_ending`` is strictly OLDER than the response's
    oldest quarter are retained; everything from that quarter forward is
    replaced.

    That single rule handles both cases without branching:

    * a full response (reaches at least as far back as the store) supersedes
      everything, so a genuine RESTATEMENT that withdraws a quarter still
      removes it — the behaviour the old replace-everything semantics existed
      to provide, and the reason a naive merge-by-key would be wrong;
    * a short response supersedes only the recent window it actually covers,
      so the older quarters survive.

    The rolling ``EARNINGS_HISTORY_YEARS`` cap still governs the retained rows:
    ``save_earnings_history`` re-prunes on every canonical write, so this can
    never grow the store past its configured window.

    Fallbacks, both conservative:
      * no ``period_ending`` column on either side → the historical
        replace-by-``(ticker, source)`` behaviour, unchanged;
      * a ticker whose response carries no usable ``period_ending`` at all →
        supersede only EXACT ``(ticker, period_ending)`` matches, so an
        unparseable response can't delete anything it didn't name.
    """
    import numpy as np

    idx = getattr(existing, "index", pd.RangeIndex(0))
    empty = pd.Series(False, index=idx)
    if existing is None or existing.empty or new_df is None or new_df.empty:
        return empty
    if not {"ticker", "source"}.issubset(existing.columns):
        return empty

    # Scope first, convert second. `existing` is the WHOLE store (215k rows on
    # the live tree) and this runs once per flush, so the string/datetime
    # coercions are confined to the in-scope subset — at most this flush's
    # tickers. `source` is category dtype on disk and `.isin` is hash-based, so
    # neither comparison materialises a 215k-element string array.
    inc_tickers = set(new_df["ticker"].dropna().astype(str).unique())
    if not inc_tickers:
        return empty
    in_scope = (
        existing["ticker"].isin(inc_tickers) & (existing["source"] == source)
    )
    in_scope = np.asarray(in_scope, dtype=bool)
    scope_pos = np.flatnonzero(in_scope)
    if scope_pos.size == 0:
        return empty

    if ("period_ending" not in existing.columns
            or "period_ending" not in new_df.columns):
        return pd.Series(in_scope, index=idx)

    inc_t = new_df["ticker"].astype(str)
    inc_pe = pd.to_datetime(new_df["period_ending"], errors="coerce")
    # min() skips NaT, so a ticker whose rows are all unparseable yields NaT.
    oldest = {
        t: v for t, v in inc_pe.groupby(inc_t).min().items() if pd.notna(v)
    }

    sub = existing.iloc[scope_pos]
    sub_t = sub["ticker"].astype(str).to_numpy()
    sub_pe = pd.to_datetime(sub["period_ending"], errors="coerce").to_numpy()
    nat = np.datetime64("NaT")
    thr = np.array(
        [oldest.get(t, nat) for t in sub_t], dtype="datetime64[ns]",
    )

    sup = np.zeros(scope_pos.size, dtype=bool)
    has_thr = ~np.isnat(thr)
    comparable = has_thr & ~np.isnat(sub_pe)
    sup[comparable] = sub_pe[comparable] >= thr[comparable]

    if (~has_thr).any():
        pairs = set(zip(inc_t.to_numpy(), inc_pe.to_numpy()))
        for j in np.flatnonzero(~has_thr):
            sup[j] = (sub_t[j], sub_pe[j]) in pairs

    retained = int(scope_pos.size - sup.sum())
    if retained:
        # This is F1 firing. Loud on purpose: under the old semantics these
        # rows were deleted, so a steady stream here means a source is
        # regularly serving less than it used to and wants investigating.
        shrunk = sorted({
            str(t) for t, keep in zip(sub_t, ~sup) if keep
        })
        log.warning(
            "%s: response covered less history than the store for %d "
            "ticker(s) — retaining %d older row(s) that the pre-F1 "
            "replace-everything write would have deleted (%s%s)",
            source, len(shrunk), retained, ", ".join(shrunk[:8]),
            ", …" if len(shrunk) > 8 else "",
        )

    out = np.zeros(len(existing), dtype=bool)
    out[scope_pos] = sup
    return pd.Series(out, index=idx)


def _slot_keys(df: pd.DataFrame) -> pd.DataFrame:
    """Normalised ``(ticker, period_ending)`` key frame, index-aligned to
    ``df``. Fill rows arrive as dicts and can carry an object-dtype
    ``period_ending``, so both sides are coerced before they are matched."""
    return pd.DataFrame(
        {
            "ticker": df["ticker"].astype(str),
            "period_ending": pd.to_datetime(df["period_ending"],
                                            errors="coerce"),
        },
        index=df.index,
    )


def carry_forward_foreign_values(
    existing: Optional[pd.DataFrame],
    new_df: Optional[pd.DataFrame],
    source: str,
    superseded: Optional[pd.Series],
) -> pd.DataFrame:
    """Preserve reported values a superseded row was holding on ANOTHER
    source's behalf (audit 2026-08-16, F15).

    The problem this closes
    -----------------------
    ``source`` does two jobs, and after F13 they disagree. It names the row's
    winning source AND it is the ``(ticker, source)`` key the flush supersedes
    on — but a merged row's values may belong to a different source, recorded
    in ``eps_source`` / ``rev_source``. So a row can sit on disk as
    ``source=finviz`` while carrying zacks revenue, and the next finviz fill
    supersedes it by ``source`` and takes the zacks revenue with it. The donor
    zacks row is long gone: the merge that created the value deleted it.

    Measured before the fix: finviz fill (EPS only) → zacks fill (revenue
    merged in, ``reported_rev=1000``) → finviz fill again → ``reported_rev``
    back to NaN. Since finviz is the primary and most frequently refreshed
    source, every merged value would have eroded on its next refresh.

    The rule
    --------
    A fill may only retract what it OWNS. When a superseded row holds a
    reported value whose ``*_source`` is some other source, and the incoming
    response has no value of its own for that slot, the value and its
    provenance are carried onto the incoming row.

    The two cases this deliberately does NOT cover:

    * the incoming response HAS its own value — the priority chain applies
      normally and the incoming (higher-priority) value wins;
    * the superseded row's ``*_source`` equals this fill's source — the source
      is retracting its own figure, which is a legitimate correction.
    """
    if (existing is None or new_df is None or new_df.empty
            or superseded is None):
        return new_df
    if not bool(superseded.any()):
        return new_df
    keys = ["ticker", "period_ending"]
    if not (set(keys) | {"source"}).issubset(existing.columns):
        return new_df
    if not set(keys).issubset(new_df.columns):
        return new_df

    dying = existing.loc[superseded]
    if dying.empty:
        return new_df

    out = ensure_group_sources(new_df.copy())
    dying = ensure_group_sources(dying.copy())
    dying_keys = _slot_keys(dying)
    out_keys = _slot_keys(out)
    carried = 0

    for src_col, anchor in _REPORTED_SOURCES:
        if anchor not in dying.columns or anchor not in out.columns:
            continue
        owner = dying[src_col].astype("object")
        foreign = (
            pd.to_numeric(dying[anchor], errors="coerce").notna()
            & owner.notna()
            & (owner.astype(str) != str(source))
        )
        if not foreign.any():
            continue
        donors = (
            pd.concat([dying_keys, dying[[anchor, src_col]]], axis=1)
              .loc[foreign]
              .groupby(keys, sort=False).head(1)
              .set_index(keys)
        )
        gap = pd.to_numeric(out[anchor], errors="coerce").isna()
        if not gap.any():
            continue
        want = pd.MultiIndex.from_frame(out_keys.loc[gap])
        payload = donors.reindex(want)
        got = payload[anchor].notna().to_numpy()
        if not got.any():
            continue
        rows = out.index[gap][got]
        out.loc[rows, anchor] = payload[anchor].to_numpy()[got]
        out.loc[rows, src_col] = payload[src_col].to_numpy()[got]
        carried += int(got.sum())

    if carried:
        log.info(
            "%s: carried %d value(s) forward from superseded row(s) that were "
            "holding them on another source's behalf", source, carried,
        )
    return out
