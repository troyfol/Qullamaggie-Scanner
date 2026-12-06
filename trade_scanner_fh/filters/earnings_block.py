"""The shared earnings-history compute step (a registry group hook).

One block serves the eight current-quarter families, the eight quarter-series
families and the earnings-date match colouring, because all of them read the
same point-in-time slice of one ticker's history:

* `past_pref` — quarters with `report_date <= end_ts`, newest first, real
  announcements preferred over finnhub calendar proxies (keep-if-orphan);
* `mr` — its first row, the most recent quarter, for the current-quarter
  columns;
* the beats streaks and their Q-X blocks, then every series filter;
* `_earnings_aligned_dates` — indicator dates (gap / surge) that land on any
  report date, for the match colouring;
* v9.0.0: the current quarter's analyst estimates and the Phase 4
  earnings-derived metrics (`earnings_metrics.populate`).

Moved verbatim from `scanner._compute_ticker` (v9.0.0). The quarter-series
helpers stay in `scanner` (tests call them by that name) and are looked up
there at call time, so a monkeypatch of any of them still applies.
"""
from __future__ import annotations

import numpy as np
import pandas as pd

from .. import config
from . import earnings_current, earnings_metrics, quarter_series

# Indicator date columns considered for earnings-alignment. Excludes
# `gain_start_date`: it is always populated (the first bar of the window), so
# including it linked earnings columns whenever the window started on a
# report. The genuine "this indicator landed on an earnings date" signal lives
# in the gap / surge columns, populated only when their filter is on.
ALIGN_DATE_COLUMNS = (
    "up_gap_start_date",
    "down_gap_start_date", "max_gap_date",
    "min_gap_date", "surge_start_date", "surge_end_date",
)


def _calendar_last_report(ctx, ticker_hist):
    """The calendar's last report date AS OF the scan end, or None (no
    calendar loaded, or nothing on or before `end_ts`). The same resolution
    Days Since ER uses, so the two columns can never disagree about it."""
    if not ctx.earnings_lookup:
        return None
    last_e, next_e = ctx.earnings_lookup.get(ctx.symbol, (None, None))
    if last_e is None and next_e is None:
        return None
    from ..scanner import _resolve_report_dates_as_of
    last_r, _next = _resolve_report_dates_as_of(last_e, next_e, ctx.end_ts, ticker_hist,
                                                after_close_cutoff=ctx.after_close_cutoff)
    return None if last_r is None else pd.Timestamp(last_r).normalize()


def compute_group(ctx) -> None:
    lookup = ctx.history_lookup
    if not lookup:
        return
    ticker_hist = lookup.get(ctx.symbol)
    if ticker_hist is None or ticker_hist.empty:
        return
    from .. import scanner as S
    params, row, end_ts = ctx.params, ctx.row, ctx.end_ts

    # Cross-check indicator dates against this ticker's FULL report history
    # (before the past-slice filter, so older earnings still match).
    report_dates_all = {
        pd.Timestamp(d).normalize()
        for d in ticker_hist["report_date"]
        if d is not None and not pd.isna(d)
    }
    aligned_dates: set = set()
    # Fuzzy matching: an indicator date X within `match_color_tolerance_days`
    # of report date Y maps both to ONE canonical (the report date) so the
    # pair renders in one colour. Ties go to the earliest report.
    canonical_map: dict = {}
    tolerance = max(0, int(params.match_color_tolerance_days))
    sorted_reports = sorted(report_dates_all)
    for col_key in ALIGN_DATE_COLUMNS:
        v = row.get(col_key)
        if v is None or pd.isna(v):
            continue
        v_norm = pd.Timestamp(v).normalize()
        best_report = None
        best_dist = None
        for r in sorted_reports:
            d = abs((v_norm - r).days)
            if d > tolerance:
                continue
            if best_dist is None or d < best_dist:
                best_dist = d
                best_report = r
        if best_report is None:
            continue
        aligned_dates.add(v_norm)
        aligned_dates.add(best_report)
        canon_iso = best_report.date().isoformat()
        canonical_map[v_norm.date().isoformat()] = canon_iso
        canonical_map[canon_iso] = canon_iso

    # Most-recent quarter where report_date <= end_ts, report_date DESC
    # everywhere (table Q-1 and the streak counter agree).
    # 9.3.0 (BUG-9.2.0-04): "public at End's close" — on a backdated scan a
    # report dated End counts only when it came before the open.
    past = ticker_hist.loc[S.known_mask(
        ticker_hist["report_date"],
        ticker_hist["report_time"].tolist() if "report_time" in ticker_hist.columns else None,
        end_ts, after_close_cutoff=ctx.after_close_cutoff)]
    # v9.0.0 (Phase 9): a YoY whose prior-year quarter was reported AFTER End
    # was not knowable at End — blank it (see `scanner._with_yoy_basis`).
    basis = S.YOY_BASIS_COL
    if not past.empty and basis in past.columns:
        late = pd.to_datetime(past[basis], errors="coerce") > end_ts
        if late.any():
            past = past.copy()
            for col in ("yoy_eps_pct", "yoy_rev_pct"):
                if col in past.columns:
                    past.loc[late, col] = np.nan
    if not past.empty:
        past_desc = past.sort_values("report_date", ascending=False)
        # Prefer REAL announcement rows for ALL earnings columns: a finnhub
        # calendar proxy (stamped ~30 d off the real date) must not out-sort
        # the real row or double-count a quarter. Keep-if-orphan.
        if "report_date_proxy" in past_desc.columns:
            _real = past_desc.loc[
                ~past_desc["report_date_proxy"].fillna(False).astype(bool)
            ]
            past_pref = _real if not _real.empty else past_desc
        else:
            past_pref = past_desc
        mr = past_pref.iloc[0]

        # v9.0.0 (README open issue 13): the calendar knows of a report NEWER
        # than every captured quarter — the quarter happened but no source has
        # its numbers yet (the MOB class; 171 tickers on the 2026-11-06 store,
        # median gap one quarter). Showing the older quarter as "current" was
        # wrong: the current quarter's values are unknown. So the Last Report
        # Date shows the calendar's date and the current-quarter values are
        # blank — in the row itself, so the funnel and the Display Only flags
        # see exactly what the table shows (invariants 6-7). Clamped to
        # `end_ts` by `_resolve_report_dates_as_of`. A gap of a few days is
        # the same report dated differently, not a missing quarter.
        calendar_last = _calendar_last_report(ctx, ticker_hist)
        uncaptured = False
        if calendar_last is not None and not pd.isna(mr.get("report_date")):
            lag = (calendar_last - pd.Timestamp(mr.get("report_date")).normalize()).days
            uncaptured = lag > config.CALENDAR_FALLBACK_MIN_DAYS

        # Current-quarter columns: each only when its own family is live
        # (Off / Filter / Display Only, Option B).
        individual_active = False
        est_sides: set = set()
        for spec in earnings_current.SPECS:
            if spec.is_live(params):
                row[spec.key] = (np.nan if uncaptured else
                                 mr.get(earnings_current.SOURCE_COLUMN[spec.key][0]))
                individual_active = True
                est_sides.add(earnings_current.SOURCE_COLUMN[spec.key][1])
        # v9.0.0 (Phase 4.5): the side's analyst estimate beside its current
        # values, blank under the same calendar rule; hidden by default.
        for side in ("eps", "rev"):
            if side in est_sides:
                row[f"estimated_{side}"] = (np.nan if uncaptured else
                                            mr.get(f"estimated_{side}"))
        # last_report_date whenever any current-quarter family is live
        # (v8.0.2), hidden by default through Hide Q Columns.
        if individual_active:
            if uncaptured:
                row["last_report_date"] = calendar_last
                row["_last_period_ending"] = None
                row["_last_report_uncaptured"] = True
            else:
                row["last_report_date"] = mr.get("report_date")
                # Table-internal: the fiscal quarter for the Curr cells' tooltip.
                row["_last_period_ending"] = mr.get("period_ending")

        # Beats streaks over the past slice only (point-in-time). The Q Cap
        # is pool-defining for the STREAK; how many Q-X blocks the table
        # draws is `q_block_count` (the highest active cap), deliberately a
        # different number.
        eps_cap = params.consec_eps_beats_quarter_cap
        rev_cap = params.consec_rev_beats_quarter_cap
        n_blocks = S.q_block_count(params)
        eps_pool = past_pref if eps_cap <= 0 else past_pref.head(eps_cap)
        rev_pool = past_pref if rev_cap <= 0 else past_pref.head(rev_cap)
        for spec, pool, metric, side in (
                (quarter_series.CONSEC_EPS_BEATS, eps_pool, "surprise_eps_pct", "eps"),
                (quarter_series.CONSEC_REV_BEATS, rev_pool, "surprise_rev_pct", "rev")):
            if not spec.is_live(params):
                continue
            series = S._beats_series(pool, metric, params, spec.prefix)
            row[spec.prefix] = 0 if series is None else series.length
            S._write_period_stats(row, spec.prefix, series)
            S._write_run_dates(row, spec.prefix, series, columns=False)
            S._write_run_quarters(row, spec.prefix, past_pref, series)
            S._write_q_blocks(row, past_pref, side, n_blocks)

        # Every other quarter-series filter reads the same `past_pref`.
        S._populate_quarter_series(row, params, past_pref)
        # v9.0.0 (Phase 4): the earnings-derived metrics — the same slice.
        earnings_metrics.populate(ctx, past_pref)

    # Matched dates as ISO strings; the canonical map only when a fuzzy
    # match actually happened (keeps the exact-match row payload lean).
    if aligned_dates:
        row["_earnings_aligned_dates"] = sorted(
            d.date().isoformat() for d in aligned_dates
        )
        if any(k != v for k, v in canonical_map.items()):
            row["_earnings_aligned_canon"] = canonical_map
