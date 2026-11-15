"""Read-side analytics over the history: per-ticker slices, YoY columns, consecutive beats and the coverage report.

Part of the `earnings_history` package (split from one module in v9.0.0;
every name is still importable as `earnings_history.<name>`).
"""
from __future__ import annotations

import logging
from typing import Optional

import numpy as np
import pandas as pd

from .. import config

from .schema import COLUMNS, _MAX_QUARTER_GAP_DAYS
from .merge import dedupe_history
from .store import load_earnings_history

log = logging.getLogger("scanner.earnings_history")


def get_ticker_history(ticker: str, history_df: Optional[pd.DataFrame]) -> pd.DataFrame:
    """Return all quarters for one ticker, sorted period_ending DESC.
    Empty DataFrame if the ticker isn't present (or history_df is None).

    Phase 2: dedup by (ticker, period_ending) preferring Zacks > Finnhub
    so consec-beats / surprise-pct filters never see the same quarter
    twice."""
    if history_df is None or history_df.empty:
        return pd.DataFrame(columns=COLUMNS)
    sub = history_df.loc[history_df["ticker"] == ticker]
    if sub.empty:
        return sub
    sub = dedupe_history(sub)
    return sub.sort_values("period_ending", ascending=False).reset_index(drop=True)


def get_most_recent_quarter(
    ticker: str, history_df: Optional[pd.DataFrame],
) -> Optional[pd.Series]:
    """Return the most-recent quarter row for `ticker`, or None."""
    sub = get_ticker_history(ticker, history_df)
    if sub.empty:
        return None
    return sub.iloc[0]


def compute_yoy_columns(history_df: Optional[pd.DataFrame]) -> pd.DataFrame:
    """Add / refresh `yoy_eps_pct` and `yoy_rev_pct` columns on every row.

    For each (ticker, period_ending) pair, locates the row whose
    period_ending is exactly 1 calendar year earlier (using the day-1
    normalized convention: e.g. 2026-03-01 → 2025-03-01). Then:

        yoy_eps_pct = (cur.reported_eps - prior.reported_eps)
                      / |prior.reported_eps| * 100
        yoy_rev_pct = (cur.reported_rev - prior.reported_rev)
                      / |prior.reported_rev| * 100

    The standard "% growth" formula handles negative-prior cases
    correctly: prior=-0.50, cur=+0.10 → yoy = (0.60)/0.50 = +120%
    (a positive improvement). NaN when prior row missing, prior value
    is NaN/zero, or current value is NaN.

    Idempotent — call once at fill-finalize time. New row construction
    in `_record_to_history_dict` / `_row_to_history_dict` does NOT need
    to set these columns; this helper fills them post-flush. Safe to
    invoke on the entire parquet (operates per-ticker via groupby).
    """
    if history_df is None or history_df.empty:
        return history_df
    df = history_df.copy()
    if "period_ending" not in df.columns or "ticker" not in df.columns:
        return df

    import numpy as np

    period_ts = pd.to_datetime(df["period_ending"], errors="coerce")

    # Vectorized prior-year self-join (audit H1 — replaces an O(n) Python
    # row loop over the whole ~138k-row parquet that ran on every scan setup
    # and every fill finalize). Semantics are preserved exactly:
    #   * prior-year period is `period - DateOffset(years=1)` per row (same
    #     leap-year / day-1 behavior as the old scalar subtraction);
    #   * when a (ticker, period) repeats, the LAST occurrence wins as the
    #     prior-year source (matches the old period_to_idx last-assignment);
    #   * non-numeric / NaN current-or-prior values, a missing prior row, and
    #     a prior magnitude below the MIN_YOY_* floor all yield NaN.
    has_eps = "reported_eps" in df.columns
    has_rev = "reported_rev" in df.columns
    cur_eps = (pd.to_numeric(df["reported_eps"], errors="coerce")
               if has_eps else pd.Series(np.nan, index=df.index))
    cur_rev = (pd.to_numeric(df["reported_rev"], errors="coerce")
               if has_rev else pd.Series(np.nan, index=df.index))

    # Prior side: one row per (ticker, period_ending), last-wins on dups.
    prior_tbl = pd.DataFrame({
        "ticker": df["ticker"].to_numpy(),
        "p": period_ts.to_numpy(),
        "prior_eps": cur_eps.to_numpy(),
        "prior_rev": cur_rev.to_numpy(),
    }).dropna(subset=["p"]).drop_duplicates(subset=["ticker", "p"], keep="last")

    # Current side: each row's prior-year join key. Rows with a NaT period get
    # a NaT key, which never matches (so they stay NaN — same as the old skip).
    cur = pd.DataFrame({
        "ticker": df["ticker"].to_numpy(),
        "prior_p": (period_ts - pd.DateOffset(years=1)).to_numpy(),
        "cur_eps": cur_eps.to_numpy(),
        "cur_rev": cur_rev.to_numpy(),
    })
    merged = cur.merge(
        prior_tbl, left_on=["ticker", "prior_p"], right_on=["ticker", "p"],
        how="left", sort=False,
    )
    # Left merge against a (ticker, p)-deduped table is 1:1 per left row and
    # preserves left order, so the result aligns positionally with df.
    merged.index = df.index

    def _yoy(cur_v, prior_v, min_base):
        ok = (cur_v.notna() & prior_v.notna() & (prior_v.abs() >= min_base))
        out = pd.Series(
            np.where(ok, (cur_v - prior_v) / prior_v.abs() * 100.0, np.nan),
            index=df.index, dtype="float64",
        )
        # Audit 2026-08-12 (INT-16): the min_base floor bounds the DIVISOR but
        # not the RATIO — a base just above the floor still produced five-figure
        # percentages (live max 120,240%). Null anything beyond the sanity bound
        # rather than persisting a meaningless number that then drives filters.
        return out.where(out.abs() <= config.YOY_SANITY_MAX_PCT)

    df["yoy_eps_pct"] = _yoy(merged["cur_eps"], merged["prior_eps"],
                             config.MIN_YOY_EPS_BASE)
    df["yoy_rev_pct"] = _yoy(merged["cur_rev"], merged["prior_rev"],
                             config.MIN_YOY_REV_BASE)
    return df


def compute_consecutive_beats(
    ticker_history: Optional[pd.DataFrame],
    metric: str,
    threshold_pct: float,
) -> int:
    """Walk newest → oldest, counting quarters where surprise % strictly
    exceeds `threshold_pct`. A miss / NaN / missing quarter (>135-day gap
    between consecutive `period_ending`s) breaks the streak immediately.

    Iteration order is by `report_date DESC` to match the table's
    Q-1..Q-N column display — Q-1 is whichever quarter announced most
    recently. But the cadence-gap test uses `period_ending` (the
    fiscal-quarter end), NOT `report_date`. Reasoning:

      - The "missing quarter" semantic is about the underlying business
        cycle: did the company actually deliver a quarter of results?
      - `period_ending` is rigid (always at quarter boundaries); a
        > 135-day gap there means a quarter was genuinely skipped.
      - `report_date` slides around (announcement timing varies with
        audit/filing calendars). A late announcement can produce a
        report_date gap > 135 days even when the underlying quarters
        happened on schedule — that would falsely break a real streak.

    Concretely: a ticker that beats every quarter for 5 quarters but
    delays Q3's announcement by 6 weeks would have `report_date` gaps
    of ~88 / ~88 / 132 / 175 / 88 days. The 175-day report_date gap
    would falsely truncate the streak under the prior implementation.
    Under period_ending the gaps are all ~91 days, no false break.

    Args:
        ticker_history: a slice of earnings_history.parquet for one ticker
            (or None / empty → returns 0).
        metric: "eps" or "rev" — selects which surprise column to use.
        threshold_pct: surprise must be > this. Strict >, so threshold=0
            means only positive surprises count.

    Returns:
        Length of the trailing-most beat streak. 0 when most recent
        quarter is a miss / NaN / threshold-tied.
    """
    if ticker_history is None or ticker_history.empty:
        return 0
    surp_col = f"surprise_{metric}_pct"
    if surp_col not in ticker_history.columns:
        return 0

    df = ticker_history.sort_values("report_date", ascending=False).reset_index(drop=True)
    n = len(df)
    if n == 0:
        return 0

    # Vectorized per-row "is this a beat?" test (audit L7). NaN surprises
    # become False so they break the streak rather than poisoning it.
    surp = pd.to_numeric(df[surp_col], errors="coerce")
    is_beat = (surp > threshold_pct).fillna(False)

    # Cadence gap: positive number of days between row i and row i+1
    # under report_date DESC. `diff(-1)` computes df[i] - df[i+1] —
    # positive for the natural "newer minus older" ordering. We use
    # `period_ending` (fiscal-quarter end), not `report_date`, because
    # the missing-quarter semantic is about the business cycle (see
    # docstring above for the late-filing failure mode under
    # report_date).
    if "period_ending" in df.columns:
        peds = pd.to_datetime(df["period_ending"], errors="coerce")
    else:
        # Backwards-compat: legacy histories without period_ending fall
        # back to report_date. Logged once per ticker if it happens.
        log.debug(
            "compute_consecutive_beats: history missing period_ending — "
            "falling back to report_date for cadence."
        )
        peds = pd.to_datetime(df["report_date"], errors="coerce")
    if n > 1:
        gaps = peds.diff(-1).dt.days  # length n; last entry is NaN
        # cadence_ok_at[i] is True for i=0 (no prior) or if the gap from
        # row i-1 to row i is within tolerance. Build by aligning gaps[:-1].
        cadence_ok = pd.Series([True] * n)
        cadence_ok.iloc[1:] = (gaps.iloc[:-1].values <= _MAX_QUARTER_GAP_DAYS)
        # NaN period_ending at row i → break (cadence_ok at that row is False)
        cadence_ok &= peds.notna().values
    else:
        cadence_ok = pd.Series([True])

    ok = is_beat & cadence_ok
    if ok.all():
        return n
    # First False in `ok` = first row that breaks the streak. The streak
    # is everything strictly before that row, so its index equals the
    # streak length.
    first_break = int((~ok).idxmax())
    return first_break


# ──────────────────────────────────────────────────────────────────────
# Phase 6.5 diagnostics — pure read-side helpers
# ──────────────────────────────────────────────────────────────────────

def coverage_report(
    universe_symbols: list[str],
    blacklist: set[str],
    *,
    history_df: Optional[pd.DataFrame] = None,
) -> dict:
    """Partition the universe by which earnings sources cover each ticker.

    Under the gap-fill source policy, a single ticker can carry rows
    from multiple sources (finviz/zacks/finnhub) covering different
    fiscal-quarter slots. The report tracks per-source coverage (with
    overlap) plus the canonical "no coverage from anywhere" gap.

    Returns a dict shaped:

        {
          "total_universe":   int,
          "blacklisted":      int,
          "in_scope":         int,
          # Per-source coverage — sets may overlap
          "zacks":            {"count": int, "tickers": list[str]},
          "finnhub":          {"count": int, "tickers": list[str]},
          # Tickers with no rows from ANY source
          "no_coverage":      {"count": int, "tickers": list[str]},
          # Most-recent period_ending per source
          "most_recent_zacks_quarter":   pd.Timestamp | None,
          "most_recent_finnhub_quarter": pd.Timestamp | None,
          # Back-compat (Zacks/Finnhub 2-source partition)
          "zacks_only":       {"count": int, "tickers": list[str]},
          "finnhub_only":     {"count": int, "tickers": list[str]},
          "both":             {"count": int, "tickers": list[str]},
          "neither":          {"count": int, "tickers": list[str]},  # alias of no_coverage
        }
    """
    if history_df is None:
        history_df = load_earnings_history()

    in_scope = [t for t in universe_symbols if t and t not in blacklist]
    blacklisted = [t for t in universe_symbols if t and t in blacklist]

    per_source: dict[str, set[str]] = {
        "finviz": set(), "zacks": set(), "finnhub": set(),
    }
    last_per_source: dict[str, Optional[pd.Timestamp]] = {
        "finviz": None, "zacks": None, "finnhub": None,
    }

    if history_df is not None and not history_df.empty:
        srcs = history_df["source"].astype(str).fillna("").str.lower()
        for src_key in per_source.keys():
            mask = srcs.str.contains(src_key, na=False)
            if not mask.any():
                continue
            sub = history_df.loc[mask]
            per_source[src_key] |= set(sub["ticker"].astype(str).unique())
            periods = pd.to_datetime(sub["period_ending"], errors="coerce")
            latest = periods.max()
            if pd.notna(latest):
                last_per_source[src_key] = latest

    in_scope_set = set(in_scope)
    for k in per_source:
        per_source[k] &= in_scope_set
    have_finviz = per_source["finviz"]
    have_zacks = per_source["zacks"]
    have_finnhub = per_source["finnhub"]
    no_coverage = in_scope_set - have_finviz - have_zacks - have_finnhub

    # Back-compat 2-source partition (Zacks vs Finnhub).
    both_zf = have_zacks & have_finnhub
    zacks_only = have_zacks - have_finnhub
    finnhub_only = have_finnhub - have_zacks

    def _bucket(s: set[str]) -> dict:
        return {"count": len(s), "tickers": sorted(s)}

    return {
        "total_universe":  len(universe_symbols),
        "blacklisted":     len(blacklisted),
        "in_scope":        len(in_scope),
        "finviz":          _bucket(have_finviz),
        "zacks":           _bucket(have_zacks),
        "finnhub":         _bucket(have_finnhub),
        "no_coverage":     _bucket(no_coverage),
        "most_recent_finviz_quarter":  last_per_source["finviz"],
        "most_recent_zacks_quarter":   last_per_source["zacks"],
        "most_recent_finnhub_quarter": last_per_source["finnhub"],
        # Back-compat
        "zacks_only":      _bucket(zacks_only),
        "finnhub_only":    _bucket(finnhub_only),
        "both":            _bucket(both_zf),
        "neither":         _bucket(no_coverage),
    }
