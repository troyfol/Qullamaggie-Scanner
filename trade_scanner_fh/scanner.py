"""
Scanner — Funnel-Style Filtering Pipeline
============================================
Computes all active indicators across the ticker universe for a
user-defined date window, filters stage by stage, and logs the
funnel counts at every step.

Public API
    run_scan(params: ScanParams, progress_cb=None) -> ScanResult
    ScanParams   — dataclass holding every tunable + on/off toggle
    ScanResult   — dataclass with results table, funnel log, errors
"""

import logging
import time
import traceback
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field, make_dataclass
from datetime import date, timedelta
from typing import Callable, Literal, Optional

import numpy as np
import pandas as pd

from . import config, indicators, scoring
from .data_engine import load_ohlcv
from .filters import registry as _reg
from .filters.spec import NEEDS_BENCHMARKS, NEEDS_DATES, NEEDS_SECTOR, ComputeContext

log = logging.getLogger("scanner.scan")

# Default stop distances for the informational ATR Stop / ADR Stop columns
# (stop = Close - multiplier x ATR / $ADR; column only, no stage). Declared
# with the registry entries that use them; re-exported under the old names.
from .filters.volatility import ADR_STOP_MULTIPLIER, ATR_STOP_MULTIPLIER  # noqa: E402,F401


# ============================================================================
# Sequenced-run period chunker
# ============================================================================

def chunk_periods(
    start_date: date, end_date: date, chunk_n: int,
    unit: Literal["days", "weeks", "months"],
) -> list[tuple[date, date]]:
    """Split [start_date, end_date] into chunks of `chunk_n` `unit`s,
    starting from end_date and walking BACKWARDS. The last (oldest) chunk
    is allowed to be smaller than chunk_n if the range doesn't divide
    evenly — caller behavior choice (b).

    Returns a list of (chunk_start, chunk_end) date pairs in newest-first
    order. Both endpoints are inclusive.

    Example:
        chunk_periods(date(2025,1,1), date(2025,12,31), 2, "months")
        → [(2025-11-01, 2025-12-31),
           (2025-09-01, 2025-10-31),
           (2025-07-01, 2025-08-31),
           (2025-05-01, 2025-06-30),
           (2025-03-01, 2025-04-30),
           (2025-01-01, 2025-02-28)]
    """
    if start_date > end_date:
        return []
    if chunk_n <= 0:
        raise ValueError("chunk_n must be positive")
    if unit not in ("days", "weeks", "months"):
        raise ValueError(f"unsupported unit: {unit!r}")

    chunks: list[tuple[date, date]] = []
    current_end = end_date

    while current_end >= start_date:
        if unit == "days":
            tentative_start = current_end - timedelta(days=chunk_n - 1)
        elif unit == "weeks":
            tentative_start = current_end - timedelta(days=chunk_n * 7 - 1)
        else:  # months — calendar-aware
            target_year = current_end.year
            target_month = current_end.month - (chunk_n - 1)
            while target_month < 1:
                target_month += 12
                target_year -= 1
            tentative_start = date(target_year, target_month, 1)

        chunk_start = max(tentative_start, start_date)
        chunks.append((chunk_start, current_end))
        if chunk_start <= start_date:
            break
        current_end = chunk_start - timedelta(days=1)

    return chunks


# ============================================================================
# Scan parameters — every toggle + threshold in one place
# ============================================================================

class _ScanParamsMethods:
    """The methods `ScanParams` carries. Its FIELDS are generated from the
    filter registry (`filters/`) - see `_make_scan_params` below."""

    def finviz_filter(self, field_name: str) -> dict:
        """One finviz filter's settings, with inert defaults when unset."""
        spec = (self.finviz_filters or {}).get(field_name) or {}
        return {
            "enabled": bool(spec.get("enabled", False)),
            "display_only": bool(spec.get("display_only", False)),
            "min": spec.get("min"),
            "max": spec.get("max"),
        }

    def active_finviz_filters(self) -> list:
        """`[(field_name, settings)]` for filters that should gate rows.

        Display-only is excluded here by design - like every other filter,
        display-only computes and colours but never removes a row.
        """
        out = []
        for name in (self.finviz_filters or {}):
            spec = self.finviz_filter(name)
            if spec["enabled"] and not spec["display_only"]:
                out.append((name, spec))
        return out

    def shown_finviz_fields(self) -> list:
        """Every finviz field whose COLUMN was asked for, sorted.

        A row asks for its column by being set to Filter or Display Only;
        `run_scan` joins exactly these fields from the snapshot store and
        nothing else (v8.0.0).
        """
        out = []
        for name in (self.finviz_filters or {}):
            spec = self.finviz_filter(name)
            if spec["enabled"] or spec["display_only"]:
                out.append(name)
        return sorted(out)

    def max_trailing_bars(self) -> int:
        """How many bars BEFORE ``start_date`` any indicator can still read.

        `_compute_ticker` runs two frames: `window` ([start_date, end_date])
        and `full_to_end` (everything up to end_date), and every `full_to_end`
        indicator takes a trailing slice of its own lookback. The split-seam
        quarantine uses this to decide whether a discontinuity can touch the
        scan.

        Each family declares its reach in the registry. The v8.2.0 classic
        lookbacks (SMA, STI, ADR, ATR, BBW, ATR ratio, volume, RS) count
        UNCONDITIONALLY; every other family counts only when it will run
        (`enabled or display_only`, the condition `_compute_ticker` uses). A
        5Y z-score reaches 1,260 bars, and counting that on every scan would
        quarantine five years of split seams for users who never enabled it.
        Calendar periods convert at 252 sessions a year, which over-states -
        the safe direction.
        """
        return _reg.max_trailing_bars(self)


def _make_scan_params():
    """Build `ScanParams` from the registry's field declarations, in the
    v8.2.0 field order.

    Every toggle and threshold for the funnel lives on it:
    `{prefix}_enabled` / `{prefix}_display_only` (mutually exclusive in the
    GUI, independent here - `_compute_ticker` tests `enabled OR display_only`,
    `_build_filter_stages` tests `enabled AND NOT display_only`), each
    family's parameters, the run-wide window and toolbar settings, and the
    one `finviz_filters` dict. `end_date` defaults to today, per instance, so
    a bare `ScanParams()` never anchors to a stale date.
    """
    fields = []
    for name, annotation, default, factory in _reg.scanparams_fields():
        if factory is not None:
            fields.append((name, annotation, field(default_factory=factory)))
        else:
            fields.append((name, annotation, field(default=default)))
    cls = make_dataclass(
        "ScanParams", fields, bases=(_ScanParamsMethods,),
        namespace={"__doc__": "All tunable scanner parameters with sensible "
                              "defaults (fields generated from the filter "
                              "registry)."},
    )
    cls.__module__ = __name__
    return cls


ScanParams = _make_scan_params()


# ============================================================================
# Scan result
# ============================================================================

@dataclass
class FunnelStage:
    name: str
    passed: int
    total_before: int


@dataclass
class ScanResult:
    params: ScanParams
    results_df: pd.DataFrame = field(default_factory=pd.DataFrame)
    funnel: list[FunnelStage] = field(default_factory=list)
    errors: list[dict] = field(default_factory=list)
    elapsed_sec: float = 0.0
    # Period-level advisories: things the user should know about HOW this
    # period was computed, as opposed to an error (which belongs in `errors`)
    # or a row count (which belongs in the funnel). The first of these is the
    # price z-score reporting that the cache could not reach as far back as
    # the chosen comparison period. Rendered under the funnel in the log
    # panel, once per period.
    notes: list[str] = field(default_factory=list)
    # Lookup mode (v8.0.1) only: what happened to each requested ticker —
    # OUTCOME_PASSED, "failed: <stage>", OUTCOME_NO_DATA, ... — so the
    # per-ticker report can say why a ticker is missing instead of leaving a
    # silent gap. Empty for ordinary scans.
    outcomes: dict = field(default_factory=dict)
    # v9.0.0 (Phase 7): the scored survivors BEFORE "Score: keep top N" cut
    # them (None when nothing was cut), so the Score… dialog can re-score
    # on screen and bring cut rows back without re-scanning.
    score_pool: Optional[pd.DataFrame] = None

    def funnel_summary(self) -> str:
        parts = []
        for stage in self.funnel:
            parts.append(f"{stage.name}: {stage.passed}")
        return " -> ".join(parts)


# ============================================================================
# Lookup mode (v8.0.1)
# ============================================================================
#
# A lookup is an ordinary scan over a typed list of tickers instead of the
# cached universe: same stores, same panel, same timeframes. Two things differ
# and both are decided here, in one place, so the GUI cannot drift from them:
#   * the parameters (`lookup_params`) — Top X% never applies, and the
#     display-only mode turns every switched-on filter into display-only;
#   * `run_scan(lookup=True)` records an outcome per requested ticker and
#     keeps benchmark tickers the user asked for.

OUTCOME_PASSED = "passed"
OUTCOME_NO_DATA = "no data in the window"
OUTCOME_QUARANTINED = "split-seam quarantine"
OUTCOME_STOPPED = "not evaluated (stopped)"
FAILED_PREFIX = "failed: "
ERROR_PREFIX = "error: "


def lookup_params(params: ScanParams, *, display_only: bool):
    """A copy of `params` adjusted for a lookup, plus notes for the report.

    * Top X Percentile is switched off in both modes (user decision
      2026-10-01): it ranks a ticker's gain against the whole scan's
      distribution, and a lookup does not compute the whole scan — over three
      tickers it would only rank them against each other.
    * `display_only=True` makes every switched-on filter display-only, so
      nothing is filtered out and failing values are coloured instead. Every
      stage in `_build_filter_stages` is gated on `enabled and not
      display_only`, Period Avg / Max included (they only run while their
      parent filter gates), so flipping the pairs is complete. Min Price has
      no display-only form and is switched off instead; Close is always shown.
      Finviz rows carry their own enabled / display_only flags.
    """
    import dataclasses
    p = dataclasses.replace(params)
    p.finviz_filters = {k: dict(v) for k, v in (params.finviz_filters or {}).items()
                        if isinstance(v, dict)}
    notes: list = []
    if p.top_pct_enabled:
        p.top_pct_enabled = False
        notes.append(
            f"Top {p.top_pct_cutoff:g}% Gain not applied — it ranks a ticker "
            f"against the whole scan, which a lookup does not run.")
    # v9.0.0 (Phase 7): the same for the composite score. The settings stay
    # on (run_scan then shows Score and Rank as N/A rather than leaving the
    # columns out).
    if scoring.config_of(p).enabled:
        notes.append(
            "Score and Rank not computed (shown N/A) — the score ranks a "
            "ticker against the scan's survivors, which a lookup does not run.")
    if not display_only:
        return p, notes
    if p.min_price_enabled:
        p.min_price_enabled = False
        notes.append(
            f"Min Price (${p.min_price_floor:g}) not applied — it has no "
            f"display-only form; Close is always shown.")
    for f in dataclasses.fields(p):
        if not f.name.endswith("_display_only"):
            continue
        base = f.name[:-len("_display_only")]
        if getattr(p, f"{base}_enabled", False):
            setattr(p, f.name, True)
    for spec in p.finviz_filters.values():
        if spec.get("enabled"):
            spec["display_only"] = True
    return p, notes


# ============================================================================
# Internal: compute all indicator values for one ticker
# ============================================================================

def _compute_ticker(
    symbol: str,
    params: ScanParams,
    benchmark_data: dict[str, pd.DataFrame] | None = None,
    sector_lookup: dict[str, str] | None = None,
    earnings_lookup: dict[str, tuple] | None = None,
    earnings_history_lookup: dict[str, pd.DataFrame] | None = None,
    split_anchors: dict[str, pd.Timestamp] | None = None,
    sector_info: dict[str, tuple] | None = None,
) -> Optional[dict]:
    """
    Load OHLCV, slice to the date window, compute all indicators.
    Returns a dict of computed values or None if data is unusable.
    Raises on unexpected errors (caught by the caller).
    """
    df = load_ohlcv(symbol)
    if df is None or df.empty:
        return None

    # R10: copy before tz-mutation so we never modify the cached DataFrame.
    #
    # Audit 2026-08-12 (EFF-4): this is now a genuine no-op safety net rather
    # than the hot path it used to be. `load_ohlcv` strips the timezone once at
    # read time, so this branch no longer fires. Previously EVERY cached file had
    # a `datetimetz America/New_York` index, making this a full-frame copy for
    # every ticker on every timeframe (~840 MB of copy churn per universe scan)
    # while reading as a rare defensive path. Kept in case a caller ever hands
    # in a tz-aware frame from somewhere other than the cache.
    if getattr(df.index, "tz", None) is not None:
        df = df.copy()
        df.index = df.index.tz_localize(None)

    # Slice to date window
    start_ts = pd.Timestamp(params.start_date)
    end_ts = pd.Timestamp(params.end_date)
    window = df.loc[start_ts:end_ts]

    if window.empty or len(window) < 2:
        return None

    # Lookback-dependent indicators (SMA, STI, etc.) need history before the
    # window, so use the full df up to end_date for those.
    full_to_end = df.loc[:end_ts]

    # Always compute these — required regardless of filter toggles:
    #   symbol            identity
    #   close / price     min-price filter (#12) + results display
    #   pct_gain          multi-timeframe dedupe sort + top-percentile filter (#5)
    #   gain_start_date   results display (date of the first close used for pct_gain)
    close_val = window["Close"].iloc[-1]
    pct, gain_start = indicators.pct_gain_over_period(window)
    row = {
        "symbol": symbol,
        "close": close_val,
        "price": close_val,
        "pct_gain": pct,
        "gain_start_date": gain_start,
    }

    # Post-split-anchored momentum (additive — `pct_gain` above is untouched).
    #
    # Part of the ALWAYS-ON bundle, paired with `pct_gain` exactly as
    # `gain_start_date` is. RESULT_COLUMNS renders a column only when the key is
    # present in the frame, so gating these behind a toggle would make them
    # vanish from a filterless scan — and the whole point of carrying both
    # measurements is being able to see them side by side without configuring
    # anything. N/A unless a split falls inside the scan window.
    split_anchor = (split_anchors or {}).get(symbol.upper())
    ps_pct, ps_start = indicators.pct_gain_post_split(window, split_anchor)
    row["pct_gain_post_split"] = ps_pct
    row["post_split_start_date"] = ps_start
    # v9.0.0 (Phase 7): the window's total volume, hidden. A ticker that did
    # not trade at all in the window gets no composite score (owner decision:
    # its flat, unchanged price reads as the "quietest" stock on every
    # volatility factor). Always present, so a re-score on screen of an
    # unscored scan drops the same rows a scored scan would.
    vol = window["Volume"].to_numpy() if "Volume" in window.columns else None
    row[scoring.VOLUME_COL] = float(np.nansum(vol)) if vol is not None else np.nan

    # Phase 3 I2 + Phase 8 §8.5: every indicator below is gated on
    # `_enabled OR _display_only`. Display-only computes the value
    # (so it shows in results) but `_build_filter_stages` skips the
    # threshold filter for it. A scan with no filters at all still
    # skips every unused computation.
    #
    # v9.0.0: each family's compute step is its registry entry
    # (`filters/`); `compute_family` applies the live gate.
    ctx = ComputeContext(
        symbol=symbol, params=params, window=window, full=full_to_end,
        end_ts=end_ts, close=close_val, row=row, benchmarks=benchmark_data,
        sector_lookup=sector_lookup, earnings_lookup=earnings_lookup,
        history_lookup=earnings_history_lookup, split_anchor=split_anchor,
        sector_info=sector_info,
        # 9.3.0 (BUG-9.2.0-04): a bar after End = End is in the past.
        after_close_cutoff=bool(len(df)) and df.index[-1] > end_ts,
    )

    # Families in the v8.2.0 compute order (it fixes the result frame's
    # column order), then the two shared groups: the earnings dates (as of
    # end_ts) and the earnings-history block - the current-quarter columns,
    # beats + Q-X blocks, every quarter-series filter and the match
    # colouring, all from one point-in-time slice
    # (`filters/earnings_block.py`).
    for _key in _reg.compute_order():
        if _key.startswith("@"):
            _reg.compute_group(_key, ctx)
        else:
            _reg.compute_family(_key, ctx)

    # Phase 8 §8.5 (revised): compute per-cell pass/fail for every
    # filter currently in display-only mode. The display-only filter
    # stages are SKIPPED in the funnel (`_build_filter_stages`) so
    # tickers aren't dropped, but the table still wants to mark cells
    # that would have failed in red. Stash the result for the widget.
    fails = _compute_display_only_fails(params, row)
    if fails:
        row["_display_only_fails"] = fails

    return row


# ============================================================================
# Quarter-series filters (earnings-filters-spec Parts 1 + 2)
# ============================================================================

# The four Accelerating Quarters filters, as
# (param prefix, `earnings_series.METRIC_COLUMNS` key). One algorithm,
# four instantiations — the only thing that varies is which metric
# column the series is built over.
_ACCEL_FILTERS: tuple[tuple[str, str], ...] = (
    ("accel_eps_surp", "eps_surp"),
    ("accel_rev_surp", "rev_surp"),
    ("accel_eps_yoy", "eps_yoy"),
    ("accel_rev_yoy", "rev_yoy"),
)

# The two Consecutive YoY Growth filters, as
# (param prefix, history column).
# Most Q-X blocks a filter may draw per side. Beats has always capped its
# display here; the growth filters (v8.0.0) share the ceiling.
MAX_BEATS_QUARTERS = 20

# The per-quarter fields each side's Q-X block carries, as
# (block column suffix, earnings_history column).
_Q_BLOCK_FIELDS: dict = {
    "eps": (("report_date_eps", "report_date"),
            ("reported_eps", "reported_eps"),
            ("surprise_eps_dollar", "surprise_eps"),
            ("surprise_eps_pct", "surprise_eps_pct"),
            ("yoy_eps_pct", "yoy_eps_pct"),
            # v9.0.0 (Phase 4.5): hidden by default (Hide Q Columns).
            ("estimated_eps", "estimated_eps")),
    "rev": (("report_date_rev", "report_date"),
            ("reported_rev", "reported_rev"),
            ("surprise_rev_dollar", "surprise_rev"),
            ("surprise_rev_pct", "surprise_rev_pct"),
            ("yoy_rev_pct", "yoy_rev_pct"),
            ("estimated_rev", "estimated_rev")),
}


def _write_q_blocks(row: dict, past_pref, side: str, n: int) -> None:
    """Write Q-1..Q-n of one side's quarter blocks from `past_pref`.

    Q-k is the k-th most recent REPORT (the frame is report_date DESC), the
    order the table has always used. Each block carries its own date key
    (`q{k}_report_date_eps` / `_rev`) so the EPS and Rev blocks can be
    coloured independently even though one report covers both. Idempotent:
    beats and growth both call this for the same side with the same `n`
    (`q_block_count`) and simply agree on the values.
    """
    if n <= 0:
        return
    fields = _Q_BLOCK_FIELDS[side]
    for k, (_, q) in enumerate(past_pref.head(n).iterrows(), 1):
        for suffix, col in fields:
            row[f"q{k}_{suffix}"] = q.get(col)
        # Table-internal (v8.0.2): the quarter's fiscal period for the hover
        # tooltip. One key per quarter — EPS and Rev share the report.
        row[f"_q{k}_period_ending"] = q.get("period_ending")


def _write_run_dates(row: dict, prefix: str, series, *, columns: bool) -> None:
    """A run's first / last quarter: report dates and fiscal quarters (v8.0.2).

    `columns=True` (growth + accelerating rows) writes the visible
    `{prefix}_start_date` / `{prefix}_end_date` columns — the user's rule that
    every earnings filter produces a date column; they are hidden by default
    through Hide Q Columns. The beats rows already show their quarters' dates
    in the Q-X blocks, so for them (`columns=False`) the report dates go to
    table-internal `_{prefix}_start_date` / `_end_date` keys for the hover
    tooltip only. Both get `_{prefix}_start_period` / `_end_period`.

    Always writes every key, None when there is no run, so the columns exist
    whenever the filter ran.
    """
    ok = series is not None and getattr(series, "length", 0) > 0
    start = series.start_report_date if ok else None
    end = series.end_report_date if ok else None
    if columns:
        row[f"{prefix}_start_date"] = start
        row[f"{prefix}_end_date"] = end
    else:
        row[f"_{prefix}_start_date"] = start
        row[f"_{prefix}_end_date"] = end
    row[f"_{prefix}_start_period"] = series.start_period if ok else None
    row[f"_{prefix}_end_period"] = series.end_period if ok else None


def _run_quarter_indices(past_pref, periods) -> list:
    """The Q-k numbers (1-based, report order) of the quarters in `periods`.

    Bridges the two orders the earnings code keeps: a series walks FISCAL
    quarters, the Q-X blocks list REPORTS. Matching on the normalised
    `period_ending` — the key `build_quarter_points` itself dedupes on —
    puts each counted quarter in the right block whatever order it was
    reported in, and leaves bridged quarters (absent from `periods`) out.
    """
    if not periods or past_pref is None or "period_ending" not in past_pref:
        return []
    wanted = {pd.Timestamp(p).normalize() for p in periods}
    pe = pd.to_datetime(past_pref["period_ending"].head(MAX_BEATS_QUARTERS),
                        errors="coerce")
    return [k for k, p in enumerate(pe, 1)
            if pd.notna(p) and pd.Timestamp(p).normalize() in wanted]


def _write_run_quarters(row: dict, prefix: str, past_pref, series) -> None:
    """Record which Q-X blocks `series` counted, as `_{prefix}_qs`.

    Table-internal (leading underscore, never in RESULT_COLUMNS). The colour
    rules' "is counted in the run of" test reads it, which is what lets a
    rule shade the quarters a streak or run actually used — Q-2..Q-4 when a
    growth run stepped over an N/A Q-1 — instead of assuming Q-1..Q-length.
    """
    periods = () if series is None else getattr(series, "periods", ())
    if series is not None and getattr(series, "length", 0) <= 0:
        periods = ()
    row[f"_{prefix}_qs"] = _run_quarter_indices(past_pref, periods)


def _beats_series(pool, metric_col: str, params, prefix: str):
    """The resolved beats run for one ticker, or None when the pool is empty.

    Split out of `_beats_run` so the caller can read the Period Avg / Period
    Max window off the same object that produced the length. `_beats_run`
    remains the int-returning front door: a pile of tests compare it against a
    bare number, and the streak column itself only ever wanted the count.
    """
    from . import earnings_series as es
    points = es.build_quarter_points(pool, metric_col, keep_valueless=True)
    return es.run_series(
        points,
        threshold=getattr(params, f"{prefix}_threshold_pct"),
        min_count=getattr(params, f"{prefix}_min"),
        inclusive=False,
        max_bridged=config.SERIES_MAX_BRIDGED_BEATS,
        selection=getattr(params, f"{prefix}_selection"),
        backward_only=getattr(params, f"{prefix}_backward_only"),
    )


def _write_period_stats(row: dict, prefix: str, series) -> None:
    """Write `{prefix}_period_avg` / `_period_max` for a resolved series.

    Always writes both keys, even when the answer is NaN. The columns are
    meant to be present whenever their parent filter ran - including in
    display-only mode and including when the threshold spinboxes are left at
    0 - so the results table must see a populated key to emit them at all
    (`_build_dynamic_columns` filters on `k in df.columns`).

    NaN is the N/A case: no pool for the metric (`series is None`) or a
    zero-length run, which carries an empty `values` window.
    """
    from . import earnings_series as es
    values = () if series is None else series.values
    row[f"{prefix}_period_avg"] = es.series_avg(values)
    row[f"{prefix}_period_max"] = es.series_max(values)


def _beats_run(
    pool, metric_col: str, params, prefix: str,
) -> int:
    """Consecutive-beats streak length, via the shared series primitive.

    Replaces the old direct call to `compute_consecutive_beats` so that beats,
    growth and acceleration all resolve through one implementation and the
    Series / Backward Only controls mean the same thing on all three.

    Two settings make the default identical to the historical behaviour:

      * ``keep_valueless=True`` — a quarter present in the history with a NaN
        surprise is a MISS, not a hole. `surprise_*_pct` is null often enough
        that treating those as absent would move 2.56% of EPS streaks (AFRM
        would report a live 13-quarter streak on a ticker whose newest quarter
        has no surprise figure at all).
      * ``inclusive=False`` — beats has always been a strict `>`, so a
        dead-on-estimate quarter breaks the streak.

    `pool` arrives already sliced to the Q Cap by the caller, so no
    `quarter_cap` is passed here — doing both would cap twice.

    Residual difference from `compute_consecutive_beats`: the cadence test is
    `_period_steps` month arithmetic rather than a >135-day span. Measured
    across the live store that moves 6 of 5,931 tickers per metric (0.10%),
    all of them 52/53-week filers whose period_ending drifts — the case
    `_period_steps` exists to handle correctly.
    """
    res = _beats_series(pool, metric_col, params, prefix)
    return 0 if res is None else res.length


_GROWTH_FILTERS: tuple[tuple[str, str], ...] = (
    ("consec_eps_growth", "yoy_eps_pct"),
    ("consec_rev_growth", "yoy_rev_pct"),
)

# Every filter row that carries a Q Cap, by param prefix.
_Q_CAP_FILTERS: tuple[str, ...] = (
    ("consec_eps_beats", "consec_rev_beats")
    + tuple(prefix for prefix, _ in _GROWTH_FILTERS)
    + tuple(prefix for prefix, _ in _ACCEL_FILTERS)
)


def q_block_count(params: "ScanParams") -> int:
    """How many Q-X blocks each side draws (v8.0.2): the HIGHEST Q Cap among
    the active quarter filters — enabled or display-only, all eight rows —
    where 0 (no cap) is the highest of all; never more than
    MAX_BEATS_QUARTERS. 0 when no quarter filter is active.

    One count for EPS and Rev alike (the user's rule, 2026-10-02). Before
    this each filter drew its own cap per side, and "no cap" meant 20 blocks
    on a beats row but only back to the run's oldest counted quarter on a
    growth row, so the table's quarter depth depended on which filter asked.

    DISPLAY ONLY: every filter still evaluates over its own cap, so a preset
    selects exactly the tickers it did before.
    """
    caps = [int(getattr(params, f"{prefix}_quarter_cap") or 0)
            for prefix in _Q_CAP_FILTERS
            if getattr(params, f"{prefix}_enabled")
            or getattr(params, f"{prefix}_display_only")]
    if not caps:
        return 0
    if min(caps) <= 0:
        return MAX_BEATS_QUARTERS
    return min(max(caps), MAX_BEATS_QUARTERS)


def _fmt_series_span(start, end) -> str:
    """Render an accelerating series' start and end *fiscal quarters* as
    one condensed cell, e.g. ``2024-06 -> 2025-03``.

    Fiscal period, not report date. The series is built in fiscal order,
    and `period_ending` is monotonic with that order by construction —
    `report_date` is not. Three real cases in the live store prove the
    difference: a genuinely late filing can announce a Q4 after the
    following Q1 (JOB, BYSI, LHX all do), and one ticker carries a
    plainly corrupt report_date (CXAI stamps its 2026-06 quarter
    2012-08-14). Rendering report dates made those spans read backwards
    even though the underlying series was correct. The report dates are
    still carried on the row as `_{prefix}_start_date` / `_end_date` and
    still anchor the cell's earnings match-colour — they are just not
    what the cell shows.

    Year-month rather than a "Q1/Q2" label: `period_ending` is day-1 of
    the fiscal-quarter month, and an off-cycle filer's fiscal quarter
    number does not track the calendar quarter, so a quarter number here
    would be wrong for exactly the filers most likely to be scanned.

    ASCII arrow rather than U+2192: the same string travels to the
    results table, the clipboard, XLSX and a `to_csv` that sets no
    encoding, and an arrow that survives all four is worth more than a
    prettier one that may not.
    """
    def _one(v):
        if v is None or pd.isna(v):
            return "?"
        return pd.Timestamp(v).strftime("%Y-%m")
    return f"{_one(start)} -> {_one(end)}"


def _fmt_series_values(start: float, end: float) -> str:
    """Render V(start) and V(end) as one condensed cell, e.g.
    ``+12.50% -> +33.00%``. Signed so a contraction series reads
    correctly at a glance."""
    return f"{start:+.2f}% -> {end:+.2f}%"


def _populate_quarter_series(row: dict, params: "ScanParams", past_pref) -> None:
    """Compute every enabled quarter-series filter for one ticker and
    write its columns onto `row`.

    `past_pref` is the scanner's point-in-time-correct earnings slice
    (report_date <= end_ts, real announcements preferred over finnhub
    calendar proxies, sorted report_date DESC) — the same frame the
    beats streak reads, so all multi-quarter earnings filters agree on
    which quarters exist.

    Column shape per Accelerating filter (three condensed columns,
    populated only when that filter is enabled or in display-only):

        {prefix}_len    quarter count of the resolved series
        {prefix}_span   "<start report date> -> <end report date>"
        {prefix}_vals   "<V(start)> -> <V(end)>"

    plus two underscore-prefixed raw timestamps (`_{prefix}_start_date`
    / `_{prefix}_end_date`) that the results table uses to anchor the
    span cell's earnings match-colour. They are table-internal and never
    appear in RESULT_COLUMNS.

    When no candidate series reaches Minimum Series Count, the best
    sub-threshold candidate is still reported, so display-only mode
    shows how far the ticker actually got and the `_len` filter has a
    value to reject.
    """
    from . import earnings_series as es

    for prefix, metric_col in _GROWTH_FILTERS:
        if not (getattr(params, f"{prefix}_enabled")
                or getattr(params, f"{prefix}_display_only")):
            continue
        cap = getattr(params, f"{prefix}_quarter_cap")
        points = es.build_quarter_points(
            past_pref, metric_col, quarter_cap=cap,
        )
        # `run_series` directly rather than the `consecutive_growth_run`
        # wrapper: identical arguments (the wrapper is a thin pass-through
        # pinned to min_count=1), but it hands back the resolved object so the
        # Period Avg / Max window comes off the same run that produced the
        # length instead of being recomputed.
        growth = es.run_series(
            points,
            threshold=getattr(params, f"{prefix}_threshold_pct"),
            min_count=1,
            inclusive=True,
            max_bridged=config.SERIES_MAX_BRIDGED_GROWTH,
            selection=getattr(params, f"{prefix}_selection"),
            backward_only=getattr(params, f"{prefix}_backward_only"),
            trailing_missing=es.trailing_missing_quarters(
                past_pref, points, quarter_cap=cap),
        )
        length = 0 if growth is None else growth.length
        row[prefix] = length
        _write_period_stats(row, prefix, growth)
        # v8.0.0: the growth filters show their quarters the way the beats
        # filters always have. Span / V condense the run like the
        # accelerating filters' cells. The Q-X block COUNT is shared by every
        # active quarter filter (`q_block_count`, v8.0.2); before, an
        # uncapped growth row drew only back to its run's oldest counted
        # quarter while an uncapped beats row drew 20.
        if length > 0:
            row[f"{prefix}_span"] = _fmt_series_span(
                growth.start_period, growth.end_period)
            row[f"{prefix}_vals"] = _fmt_series_values(
                growth.start_value, growth.end_value)
            row[f"_{prefix}_start_date"] = growth.start_report_date
            row[f"_{prefix}_end_date"] = growth.end_report_date
        else:
            row[f"{prefix}_span"] = None
            row[f"{prefix}_vals"] = None
        _write_run_dates(row, prefix, growth, columns=True)
        _write_run_quarters(row, prefix, past_pref, growth)
        side = "eps" if "_eps_" in prefix else "rev"
        _write_q_blocks(row, past_pref, side, q_block_count(params))

    for prefix, metric_key in _ACCEL_FILTERS:
        if not (getattr(params, f"{prefix}_enabled")
                or getattr(params, f"{prefix}_display_only")):
            continue
        cap = getattr(params, f"{prefix}_quarter_cap")
        points = es.build_quarter_points(
            past_pref, es.METRIC_COLUMNS[metric_key], quarter_cap=cap,
        )
        result = es.accelerating_series(
            points,
            min_start_pct=getattr(params, f"{prefix}_min_start_pct"),
            min_step_pct=getattr(params, f"{prefix}_min_step_pct"),
            min_count=getattr(params, f"{prefix}_min_count"),
            selection=getattr(params, f"{prefix}_selection"),
            backward_only=getattr(params, f"{prefix}_backward_only"),
            max_bridged=config.SERIES_MAX_BRIDGED_ACCEL,
            trailing_missing=es.trailing_missing_quarters(
                past_pref, points, quarter_cap=cap),
        )
        _write_run_quarters(row, prefix, past_pref, result)
        _write_run_dates(row, prefix, result, columns=True)
        if result is None:
            # No quarter in the pool carries this metric at all. Leave
            # `_len` as NaN rather than 0: 0 would read as "a series of
            # length zero was measured", and the filter's `>= min_count`
            # test rejects NaN just as firmly.
            row[f"{prefix}_len"] = float("nan")
            # Still write the stat keys so the columns render as N/A
            # alongside the blank `_len` rather than vanishing for the
            # whole scan when no ticker resolved a series.
            _write_period_stats(row, prefix, None)
            continue
        row[f"{prefix}_len"] = result.length
        _write_period_stats(row, prefix, result)
        row[f"{prefix}_span"] = _fmt_series_span(
            result.start_period, result.end_period,
        )
        row[f"{prefix}_vals"] = _fmt_series_values(
            result.start_value, result.end_value,
        )
        row[f"_{prefix}_start_date"] = result.start_report_date
        row[f"_{prefix}_end_date"] = result.end_report_date


# ── What was public at End's close (9.3.0, BUG-9.2.0-04) ──────────────────
# A report dated End is public by End's close only when it came before the
# open. On a BACKDATED scan or a backtest date (the store has a bar after End:
# the next session has happened) a same-day report at any other time — after
# the close, during the session, or unknown (conservatively) — counts from
# the next session. A LIVE scan (End is the newest bar) reads every report the
# store holds: an evening or next-morning scan still sees tonight's reporters
# (owner's choice, 2026-12-05). The reaction maths already starts an
# after-close report's reaction the next session (indicators._reaction_on_closes).

def _before_open(report_time) -> bool:
    return isinstance(report_time, str) and report_time.strip().lower() == "open"


def known_mask(report_dates, report_times, end_ts, *, after_close_cutoff: bool):
    """Boolean array: which reports were public at End's close. Dates after
    End never are; with `after_close_cutoff`, a report dated End is only when
    its time is "Open". `report_times` may be None (no column: Unknown)."""
    rd = pd.to_datetime(pd.Series(report_dates).reset_index(drop=True), errors="coerce")
    if getattr(rd.dt, "tz", None) is not None:
        rd = rd.dt.tz_localize(None)
    end = pd.Timestamp(end_ts)
    known = (rd <= end).to_numpy(dtype=bool)
    if not after_close_cutoff or not known.any():
        return known
    same_day = (rd.dt.normalize() == end.normalize()).to_numpy(dtype=bool)
    if not same_day.any():
        return known
    if report_times is None:
        before_open = np.zeros(len(rd), dtype=bool)
    else:
        before_open = np.array([_before_open(t) for t in report_times], dtype=bool)
    return known & (~same_day | before_open)


def _quarter_end(period_ending):
    """`period_ending` is stored as day 1 of the quarter's last month."""
    p = pd.Timestamp(period_ending)
    return None if pd.isna(p) else (p.normalize() + pd.offsets.MonthEnd(0))


def _newest_real_report(ticker_hist, known_real_dates):
    """(report date, quarter end) of the newest real report known at End, or
    None. Two quarters reported on one date: the later quarter."""
    if known_real_dates is None or known_real_dates.empty or "period_ending" not in ticker_hist:
        return None
    newest = known_real_dates.max()
    ends = [_quarter_end(ticker_hist.at[i, "period_ending"])
            for i in known_real_dates.index[known_real_dates == newest]]
    ends = [e for e in ends if e is not None]
    if not ends:
        return None
    return pd.Timestamp(newest), max(ends)


def _same_report(cal_date, newest_real) -> bool:
    """A calendar date that is `newest_real` dated differently (9.4.0)."""
    h_date, q_end = newest_real
    c = pd.Timestamp(cal_date).normalize()
    return (abs((c - h_date.normalize()).days) <= config.CALENDAR_SAME_REPORT_DAYS
            and q_end < c)


def _resolve_report_dates_as_of(last_e, next_e, end_ts, ticker_hist, *,
                                after_close_cutoff: bool = False):
    """Resolve a ticker's (last report, next report) pair **as of the scan
    end date** rather than as of today.

    `earnings_dates.parquet` holds the two dates that bracket *now*. Every
    other earnings path in the scanner is clamped to `end_ts` so a
    historical replay is point-in-time correct; this pair was not, and the
    asymmetry was silent rather than loud. With a scan ending in the past,
    the store's `last_earnings` is typically still in the *future* relative
    to `end_ts`, so `(end_ts - last_e).days` went negative — and the
    days-since filter's floor of 0 then dropped the row. Measured on the
    live store, an `end_date` of 2025-06-01 put 86.1% of tickers into that
    state and left the default "Days Since ER 0-90" passing 6.2% of them.

    Resolution is by classification, not by patching one case: of the dates
    we hold, anything on or before `end_ts` has happened and anything after
    it has not. The last report is the newest of the former, the next
    report the oldest of the latter. That subsumes the previous
    "next_earnings is now in the past" promotion.

    The per-quarter history then contributes, because it carries real
    announcement dates going back years and so *can* answer "what was the
    last report before this date". finnhub calendar proxies are skipped
    where real rows exist — a proxy is stamped to a quarter end ~30 days
    off the true announcement, the wrong basis for a day count. For the
    LAST report, "real rows exist" means real rows known at `end_ts`
    (v9.0.0, Phase 9): a later real report must not decide a backdated
    answer.

    The two sides use history differently, on purpose, and both choices
    were measured against the live store rather than assumed:

    * **next report — narrow.** Take the earliest future date across both
      sources. On a backdated scan the calendar's `next_earnings`
      describes *today's* calendar and is typically years past `end_ts`,
      while the history holds the report that actually came next. Safe to
      apply unconditionally: the history contains **zero** non-proxy rows
      dated after today, so on a current-date scan this cannot change any
      ticker's answer.
    * **last report — calendar first, history where it knows better**
      (9.4.0, BUG-9.3.0-02; was "fill only"). The calendar decides unless
      the newest REAL history report known at `end_ts` is (a) the same
      report dated differently — a calendar date within
      `CALENDAR_SAME_REPORT_DAYS` of it, after its quarter ended (89
      tickers on the 2026-12-06 store, mostly Nasdaq listing the day before
      a release finviz dates before the next open) — or (b) a newer quarter
      than the calendar's last date (130 tickers: the calendar never caught
      up; the 98 of 2026-09). The history's row then decides, with its time.
      Before 9.4.0, Days Since ER and the current-quarter columns could
      describe different reports. Where the calendar has nothing at or
      before `end_ts`, the history fills in as before.

    9.3.0 (BUG-9.2.0-04): with `after_close_cutoff` (a bar after End), a
    date equal to End counts as known only for a report before the open (the
    history rows of that date; the calendar carries no time, so a calendar
    date with no "Open" row of the same date is not known) — it is then the
    NEXT report (Days Until ER 0) rather than the last one.

    Returns `(last_report, next_report)`, either of which may be None.
    """
    have_hist = (ticker_hist is not None and not getattr(ticker_hist, "empty", True)
                 and "report_date" in ticker_hist)
    end_day = pd.Timestamp(end_ts).normalize()
    open_days: set = set()
    if after_close_cutoff and have_hist and "report_time" in ticker_hist.columns:
        rd0 = pd.to_datetime(ticker_hist["report_date"], errors="coerce")
        same = rd0.dt.normalize() == end_day
        if same.any():
            if any(_before_open(t) for t in ticker_hist.loc[same, "report_time"]):
                open_days.add(end_day)

    def _known(d) -> bool:
        if d > end_ts:
            return False
        if after_close_cutoff and pd.Timestamp(d).normalize() == end_day:
            return end_day in open_days
        return True

    cands = [d for d in (last_e, next_e) if d is not None and not pd.isna(d)]

    hist_dates = None
    hist_known = None
    newest_real = None          # (date, quarter end) of the newest REAL report known at End
    if have_hist:
        rd_all = pd.to_datetime(ticker_hist["report_date"], errors="coerce")
        if "report_date_proxy" in ticker_hist.columns:
            real = ~ticker_hist["report_date_proxy"].fillna(False).astype(bool)
        else:
            real = pd.Series(True, index=ticker_hist.index)
        src = rd_all[real] if real.any() else rd_all
        rd = src.dropna()
        if not rd.empty:
            hist_dates = rd
        # The LAST side decides "real rows exist" among the rows known at
        # end_ts only (v9.0.0, Phase 9): a real report AFTER End must not
        # hide the proxies that were all there was at End — the backtest's
        # truncation canary found days-since N/A on the full store where the
        # store cut at End gave a value (BAESY, ORKT). On a current-date scan
        # no real row lies after End, so nothing changes there.
        known = pd.Series(known_mask(
            rd_all, ticker_hist["report_time"].tolist() if "report_time" in ticker_hist.columns
            else None, end_ts, after_close_cutoff=after_close_cutoff), index=rd_all.index)
        kn = rd_all[known & real] if bool((known & real).any()) else rd_all[known]
        kn = kn.dropna()
        if not kn.empty:
            hist_known = kn
        newest_real = _newest_real_report(ticker_hist, rd_all[known & real].dropna())

    # 9.4.0 (BUG-9.3.0-02): the calendar no longer wins the last report outright.
    # A calendar date that is the newest real report dated differently (within
    # CALENDAR_SAME_REPORT_DAYS, after that report's quarter ended) is replaced by
    # it — its date AND time (the after-close rule) — on both sides, so it can't
    # also show as an upcoming report. A calendar last date older than a quarter
    # the history already holds is stale: the history's report is the last one.
    # Otherwise the calendar stands (a finviz date weeks after the calendar's for
    # the same quarter looks wrong more often than not). Real rows only: a
    # finnhub proxy never overrides the calendar.
    if newest_real is not None:
        cands = [d for d in cands if not _same_report(d, newest_real)]
    last_r = max((d for d in cands if _known(d)), default=None)
    future_dates = [d for d in cands if not _known(d)]
    if newest_real is not None and last_r is not None:
        h_date, q_end = newest_real
        if q_end >= pd.Timestamp(last_r).normalize() and h_date > pd.Timestamp(last_r):
            last_r = h_date

    if hist_known is not None and last_r is None:
        last_r = hist_known.max()
    if hist_dates is not None:
        after = hist_dates.loc[[not _known(d) for d in hist_dates]]
        if not after.empty:
            future_dates.append(after.min())

    next_r = min(future_dates) if future_dates else None
    return last_r, next_r


def _score_stage(current: pd.DataFrame, cfg, result, lookup: bool) -> pd.DataFrame:
    """v9.0.0 (Phase 7): score the period's survivors and, with Keep top N,
    cut them as a funnel stage. A lookup is never scored (Score / Rank N/A,
    see `lookup_params`). A failure here must not cost the scan its rows."""
    if lookup:
        return scoring.mark_lookup(current)
    try:
        scored, info = scoring.score_frame(current, cfg)
    except Exception as exc:
        log.warning("Score skipped: %s", exc, exc_info=True)
        return current
    log.info("  %s", info.log_line())
    if not cfg.keep_top_n:
        return scored
    if not info.active:
        result.notes.append(
            f"Score: keep top {cfg.keep_top_n} skipped — none of the score's "
            f"factors is in this scan, so no row has a score.")
        return scored
    before = len(scored)
    kept = scoring.keep_top(scored, cfg.keep_top_n)
    if len(kept) < before:
        result.score_pool = scored.reset_index(drop=True)
    result.funnel.append(FunnelStage(f"Score: keep top {cfg.keep_top_n}",
                                     len(kept), before))
    log.info("  Score: keep top %d: %d -> %d", cfg.keep_top_n, before, len(kept))
    tie = scoring.cut_ties(scored, kept)
    if tie is not None:
        log.info("  Score: %d rows tied at rank %d, %d kept (by %% Gain, then "
                 "ticker)", tie[1], tie[0], tie[2])
    return kept


def _late_compute(frame: pd.DataFrame, params: ScanParams, group: str,
                  context: "ScanContext", result: "ScanResult",
                  cancel_token=None) -> pd.DataFrame:
    """Fill one late group's columns (and its Display Only flags) for the
    rows of `frame`, on the scan thread pool. A ticker that raises gets an
    error entry and blank cells, like a Phase A failure would."""
    if frame.empty or "symbol" not in frame.columns:
        return frame
    end_ts = pd.Timestamp(params.end_date)
    specs = [s for s in _reg.late_specs(group) if s.is_live(params)]
    need_full = any("full" in s.needs for s in specs)

    def one(sym):
        if cancel_token and cancel_token():
            return {}, {}, None
        row = {"symbol": sym}
        try:
            full = None
            if need_full:
                df = load_ohlcv(sym)
                if df is not None and not df.empty:
                    if getattr(df.index, "tz", None) is not None:
                        df = df.copy()
                        df.index = df.index.tz_localize(None)
                    full = df.loc[:end_ts]
            ctx = ComputeContext(symbol=sym, params=params, window=None, full=full,
                                 end_ts=end_ts, close=None, row=row)
            _reg.compute_late(group, ctx)
            fails: dict = {}
            for s in specs:
                _reg.family_flags(s.key, params, row, fails)
        except Exception as exc:
            log.debug("Late compute %s failed for %s: %s", group, sym, exc)
            return {}, {}, {"symbol": sym, "error": f"{group}: {exc}",
                            "traceback": traceback.format_exc()}
        row.pop("symbol", None)
        return row, fails, None

    symbols = frame["symbol"].tolist()
    workers = max(1, int(config.SCAN_MAX_WORKERS))
    with ThreadPoolExecutor(max_workers=workers, thread_name_prefix="late") as pool:
        done = list(pool.map(one, symbols))
    out = frame.copy()
    new = pd.DataFrame([r for r, _f, _e in done], index=frame.index)
    for col in new.columns:
        out[col] = new[col]
    result.errors.extend(e for _r, _f, e in done if e)
    if any(f for _r, f, _e in done):
        prev = (out["_display_only_fails"] if "_display_only_fails" in out.columns
                else pd.Series([None] * len(out), index=out.index))
        merged = []
        for old, (_r, f, _e) in zip(prev, done):
            d = dict(old) if isinstance(old, dict) else {}
            d.update(f)
            merged.append(d or np.nan)
        out["_display_only_fails"] = pd.Series(merged, index=out.index, dtype=object)
    log.info("  %s: filled for %d ticker(s)", group, len(symbols))
    return out


def _compute_display_only_fails(
    params: "ScanParams", row: dict,
) -> dict[str, bool]:
    """For every filter currently in display-only mode, evaluate
    whether `row`'s value WOULD have failed the filter. Returns a
    `{column_key: True}` dict for cells that would have been filtered
    out. Cells the filter would have admitted (or whose data is
    absent) are NOT in the dict - the widget treats absence as
    "render in default color."

    Generated from the registry: each family's flag comes from the SAME
    declaration (its `Check`, or its flag hook) that builds its funnel stage
    in `_build_filter_stages`, so the two cannot drift (invariant 7). Finviz
    rows are flagged after the snapshot join
    (`_apply_finviz_display_only_fails`).
    """
    return _reg.display_only_fails(params, row)


# ============================================================================
# Funnel filter stages
# ============================================================================

def _build_filter_stages(params: ScanParams) -> list[tuple[str, Callable]]:
    """
    Build an ordered list of (stage_name, filter_func) pairs.
    Each filter_func takes a DataFrame of computed values and returns
    a boolean mask. Only families in Filter mode (enabled and not
    display-only) contribute.

    Generated from the registry in the v8.2.0 funnel order (Min Price first,
    to drop penny stocks fast, ... the quarter-series filters, then their
    Period Avg / Max second gates). Top X Percentile and the split-seam
    quarantine are applied by `run_scan` itself.
    """
    return _reg.build_stages(params)


# ============================================================================
# Scan context — the per-run setup, hoisted out of the timeframe loop
# ============================================================================

@dataclass
class ScanContext:
    """Read-only lookups shared by every timeframe of one scan run.

    Audit 2026-08-12 (EFF-3): ``ScanWorker.run`` calls ``run_scan`` once per
    timeframe label, and ``run_scan`` rebuilt ALL of this each time — a full
    148k-row ``earnings_history.parquet`` read, ``dedupe_history`` (copy +
    sort + a 6-column groupby-bfill + drop_duplicates), ``compute_yoy_columns``
    (another copy plus a DateOffset shift and merge), another sort, and a
    ``groupby("ticker")`` materialising ~6,300 sub-frames. A 5-checkbox scan
    did that 5×; a SEQUENCED run is far worse — ``chunk_periods`` can emit 30
    chunks for a 5-year/2-month config, i.e. 30 identical rebuilds.

    None of it depends on the date window, only on which filters are enabled,
    so it is built once per run and passed in. Everything here is treated as
    immutable by the compute path — which is also what makes EFF-1's thread
    pool safe.
    """
    sector_lookup: dict[str, str] = field(default_factory=dict)
    # v9.0.0 (Phase 11): {TICKER: (sector, industry)} for the Sector and
    # Industry families (sector_industry.resolve).
    sector_info: dict[str, tuple] = field(default_factory=dict)
    earnings_lookup: dict[str, tuple] = field(default_factory=dict)
    earnings_history_lookup: dict[str, pd.DataFrame] = field(
        default_factory=dict)
    # {ticker -> newest seam ex-date} for tickers whose cached series is
    # discontinuous at a split ex-date; the date is None for an undated entry
    # (a pre-6.1.2 or hand-written line), which counts as always in force.
    # Loaded here rather than in `run_scan` so a sequenced run reads the file
    # once instead of once per chunk. See config.SPLIT_SEAM_SKIP_FILE.
    seam_quarantine: dict[str, Optional[pd.Timestamp]] = field(
        default_factory=dict)

    @property
    def seam_skip(self) -> frozenset[str]:
        """Quarantined tickers with the dates dropped."""
        return frozenset(self.seam_quarantine)
    # {ticker -> most recent qualifying split ex-date}, for the post-split
    # momentum columns. Precomputed so the scan path never widens its parquet
    # read (EFF-5). See config.SPLIT_ANCHORS_PARQUET.
    split_anchors: dict[str, pd.Timestamp] = field(default_factory=dict)


def _needs(params_list: list[ScanParams], need: str) -> bool:
    """Does any LIVE family (Filter or Display Only) in any of these scans
    declare `need`? v9.0.0: the scan's optional loads are gated on the
    registry's declared data needs, so a new family that needs a store gets it
    by declaring so — and Display Only always counts."""
    return any(
        need in spec.needs and spec.is_live(p)
        for p in params_list for spec in _reg.STANDARD_SPECS
    )


def _needs_sector(params_list: list[ScanParams]) -> bool:
    # v9.0.0 fix: this checked only `rs_sector_enabled`, so RS vs Sector in
    # Display Only never got a sector map and its column stayed empty — the
    # same trap audit BUG-7 fixed for the date columns below.
    return _needs(params_list, NEEDS_SECTOR)


def _needs_earnings_dates(params_list: list[ScanParams]) -> bool:
    # Audit BUG-7: display-only counts too — the per-ticker block is gated on
    # a non-empty lookup, so without these flags a display-only user gets
    # empty days_since_er / days_until_er columns. v9.0.0: the current-quarter
    # families declare the dates too (their calendar fallback, README open
    # issue 13).
    return _needs(params_list, NEEDS_DATES)


def seam_relevance_cutoff(params: ScanParams) -> Optional[pd.Timestamp]:
    """Earliest date whose price bars this scan can still read.

    A seam on or after this date can corrupt a value the scan computes; one
    before it cannot, because no frame handed to an indicator reaches back that
    far. It is ``start_date`` less ``params.max_trailing_bars()`` sessions,
    since `_compute_ticker` also runs the trailing-lookback indicators on
    everything up to ``end_date``.

    Walks the real session calendar when one is cached and falls back to a
    calendar-day estimate otherwise; the fallback is deliberately GENEROUS
    (1.6 calendar days per session against the true ~1.45) so an approximation
    error widens the protected span rather than narrowing it. Returns None when
    even that cannot be formed, which callers read as "quarantine everything" —
    the safe direction.
    """
    bars = max(1, int(params.max_trailing_bars()))
    start = pd.Timestamp(params.start_date)
    try:
        from .data_engine import reference_sessions
        sessions = reference_sessions()
    except Exception:
        sessions = None
    if sessions is not None and len(sessions):
        idx = sessions.searchsorted(start, side="left")
        pos = int(idx) - bars
        if pos >= 0:
            return pd.Timestamp(sessions[pos]).normalize()
        # The window starts before the cached calendar does, so there is no
        # session that far back to point at — nothing can be aged out.
        return None
    return (start - pd.Timedelta(days=int(bars * 1.6))).normalize()


YOY_BASIS_COL = "_yoy_prior_report"


def _with_yoy_basis(history_df: pd.DataFrame) -> pd.DataFrame:
    """Each row's PRIOR-YEAR row's report date — the row `compute_yoy_columns`
    divides by — as `_yoy_prior_report` (v9.0.0, Phase 9).

    YoY is computed once over the whole history, so a quarter's YoY could rest
    on a prior-year row the store says was reported AFTER a backdated scan's
    End (a back-filled quarter: GLXY's 2024-03 row carries 2025-11-10, after
    its 2025-03 report). The point-in-time slice blanks those
    (`earnings_block`); the backtest's truncation canary found it. Same join
    as `compute_yoy_columns`: prior period = period - 1 year, last row wins."""
    if history_df is None or history_df.empty or "period_ending" not in history_df \
            or "report_date" not in history_df:
        return history_df
    period = pd.to_datetime(history_df["period_ending"], errors="coerce")
    prior = pd.DataFrame({
        "ticker": history_df["ticker"].to_numpy(),
        "p": period.to_numpy(),
        "r": pd.to_datetime(history_df["report_date"], errors="coerce").to_numpy(),
    }).dropna(subset=["p"]).drop_duplicates(subset=["ticker", "p"], keep="last")
    cur = pd.DataFrame({"ticker": history_df["ticker"].to_numpy(),
                        "prior_p": (period - pd.DateOffset(years=1)).to_numpy()})
    merged = cur.merge(prior, left_on=["ticker", "prior_p"], right_on=["ticker", "p"],
                       how="left", sort=False)
    out = history_df.copy()
    out[YOY_BASIS_COL] = merged["r"].to_numpy()
    return out


def build_scan_context(params_list: list[ScanParams]) -> ScanContext:
    """Build the shared lookups once for a whole multi-timeframe run.

    Flags are OR-ed across ``params_list`` so a context built for the run
    satisfies every timeframe in it, not just the first.
    """
    ctx = ScanContext()

    # ── Split-adjustment seam quarantine ──
    # Cheap (one small text file) and unconditional: the exclusion is a data
    # -integrity guard, not a filter the user opted into.
    from .data_engine import load_split_anchors, load_split_seam_quarantine
    ctx.seam_quarantine = load_split_seam_quarantine()
    if ctx.seam_quarantine:
        log.info("Split-seam quarantine: %d ticker(s) on the list",
                 len(ctx.seam_quarantine))

    # ── Split anchors for the post-split momentum columns ──
    ctx.split_anchors = load_split_anchors()
    if ctx.split_anchors:
        log.info("Split anchors loaded for %d ticker(s)",
                 len(ctx.split_anchors))
    else:
        log.info("No split_anchors.parquet — post-split columns will mirror "
                 "their un-anchored counterparts")

    # ── Sector → O(1) ticker → sector ETF (RS vs Sector) and (sector,
    # industry) (the Sector / Industry families) ──
    # v9.0.0 (Phase 11): resolved over three layers — the sector map, finviz's
    # own sector and industry (wins when present), and the owner's overrides
    # (win over both; a free-text sector leaves the RS ETF alone). See
    # sector_industry.py. With neither of the new files present this is
    # exactly the sector map's ETF, as before.
    if _needs_sector(params_list):
        from .sector_map import load_sector_map
        from . import sector_industry
        sector_map_df = load_sector_map()
        resolved = sector_industry.resolve(sector_map_df, sector_industry.load_store(),
                                           sector_industry.load_overrides())
        if not resolved:
            log.warning("No sector data — RS Sector will pass all")
        ctx.sector_lookup = {t: r.etf for t, r in resolved.items() if r.etf}
        ctx.sector_info = {t: (r.sector, r.industry) for t, r in resolved.items()
                           if r.sector or r.industry}

    # ── earnings_history → per-ticker frame ──
    # Audit H2: always load when the parquet exists, not just when a Phase 7
    # filter is on — per spec §9.2 step 2 the seven single-quarter columns must
    # surface even on a filterless scan. A missing parquet leaves the lookup
    # empty (expected on a fresh install), so no warning.
    from .earnings_history import (
        load_earnings_history, dedupe_history, compute_yoy_columns,
    )
    history_df = load_earnings_history()
    if history_df is not None and not history_df.empty:
        # Per-(ticker, period_ending) dedup is a READ-side responsibility — the
        # on-disk parquet legitimately carries multiple source rows per quarter
        # (zacks + finnhub). Without this each fiscal quarter appeared twice in
        # the per-ticker slice, so the most-recent-quarter columns and the Q-i
        # beats display picked up the wrong source row and shifted by a
        # quarter. `merge_sources=True` fills any value the winner lacks from
        # the highest-priority same-slot row that has it. On a store written by
        # the current build this is a no-op — the canonical save already merged
        # and collapsed each slot — but it still covers a frame read mid-fill,
        # between a per-flush write and the finalize.
        history_df = dedupe_history(history_df, merge_sources=True)
        # Recompute YoY on the deduped frame so EPS YoY derives from the
        # reported_eps actually displayed rather than the pre-dedup value.
        history_df = compute_yoy_columns(history_df)
        history_df = _with_yoy_basis(history_df)
        # Audit M4: report_date DESC so per-ticker slices line up with what
        # compute_consecutive_beats and the table's Q-i ordering both use.
        history_df = history_df.sort_values(
            ["ticker", "report_date"], ascending=[True, False],
        )
        for tk, sub in history_df.groupby("ticker", sort=False):
            ctx.earnings_history_lookup[str(tk)] = sub.reset_index(drop=True)
        log.info("Loaded earnings_history for %d tickers",
                 len(ctx.earnings_history_lookup))

    # ── earnings_dates → (last, next) per ticker ──
    if _needs_earnings_dates(params_list):
        from .earnings_cache import load_earnings_cache
        earnings_df = load_earnings_cache()
        if earnings_df is None or earnings_df.empty:
            log.warning(
                "No earnings_dates.parquet — earnings filters will pass all")
        else:
            for t, last_e, next_e in zip(
                earnings_df["ticker"],
                earnings_df["last_earnings"],
                earnings_df["next_earnings"],
            ):
                le = None if pd.isna(last_e) else pd.Timestamp(last_e)
                ne = None if pd.isna(next_e) else pd.Timestamp(next_e)
                ctx.earnings_lookup[str(t)] = (le, ne)

    return ctx


# ============================================================================
# Main scan entry point
# ============================================================================

def _needs_benchmarks(params: ScanParams) -> bool:
    """Does any live column read the benchmark OHLCV (SPY / ONEQ / sectors)?

    "Live" is `enabled OR display_only`, the same condition `_compute_ticker`
    uses to decide whether to compute each of these columns. Before v8.0.0
    the loader checked only the three RS `_enabled` flags, which broke two
    things silently:

    * Beta (calc) regresses against SPY and was not in the check at all, so
      it was never computed unless an RS filter happened to be on. As a
      FILTER that was worse than a missing column: the stage fails closed on
      a missing column, so every scan returned zero results.
    * An RS row in Display Only mode (with no RS filter enabled) never got
      its column either.
    """
    # v9.0.0: from the registry's declared needs (`NEEDS_BENCHMARKS`), so a
    # new family that reads a benchmark gets it by declaring so. On v8.2.0's
    # families this is exactly the old list: RS S&P / NASDAQ / Sector and
    # Beta (calc).
    return _needs([params], NEEDS_BENCHMARKS)


def _apply_finviz_display_only_fails(df: pd.DataFrame,
                                     params: ScanParams) -> pd.DataFrame:
    """Merge display-only red-on-fail flags for the finviz rows into
    `_display_only_fails`.

    `_compute_display_only_fails` runs per ticker inside `_compute_ticker`,
    before the snapshot store is joined, so it cannot see finviz values. Until
    v8.0.0 nothing else looked either, and a finviz row in Display Only mode
    painted nothing red. This runs on the joined frame instead, with the same
    rule as every other display-only range: a cell whose value falls outside
    the row's band is flagged; a blank cell is not (absent data is not a
    fail — the same convention `_flag_min` / `_flag_max` follow).

    Bounds are the ones `_finviz_scan_params` emitted, so a side left at its
    limit is None and flags nothing on that side. The two yes/no rows ride in
    as min == max == 1.0 / 0.0 and therefore flag the opposite answer.
    """
    if df is None or df.empty:
        return df
    for name in (params.finviz_filters or {}):
        spec = params.finviz_filter(name)
        if not spec["display_only"] or name not in df.columns:
            continue
        lo, hi = spec["min"], spec["max"]
        if lo is None and hi is None:
            continue
        vals = pd.to_numeric(df[name], errors="coerce")
        bad = pd.Series(False, index=df.index)
        if lo is not None:
            bad |= vals < float(lo)
        if hi is not None:
            bad |= vals > float(hi)
        bad &= vals.notna()
        if not bad.any():
            continue
        if "_display_only_fails" not in df.columns:
            df["_display_only_fails"] = None
        for idx in df.index[bad]:
            existing = df.at[idx, "_display_only_fails"]
            flags = dict(existing) if isinstance(existing, dict) else {}
            flags[name] = True
            df.at[idx, "_display_only_fails"] = flags
    return df


def run_scan(
    symbols: list[str],
    params: ScanParams,
    progress_cb: Optional[Callable[[int, int, str], None]] = None,
    cancel_token: Optional[Callable[[], bool]] = None,
    context: Optional[ScanContext] = None,
    lookup: bool = False,
) -> ScanResult:
    """
    Run the full scan pipeline:
      1. Compute all indicator values for every symbol
      2. Apply funnel filters stage by stage
      3. Return ScanResult with results table, funnel log, errors

    ``lookup`` (v8.0.1): `symbols` is a list the user typed. Every symbol gets
    an entry in ``result.outcomes`` saying where it ended up, benchmark
    tickers the user asked for are kept rather than excluded, and Top X% is
    never applied (see `lookup_params`).

    progress_cb(done, total, symbol) is called after each ticker computation.
    cancel_token() is polled in the per-ticker compute loop; returning True
    interrupts the scan mid-flight and returns partial results (Phase 4 R2).

    ``context`` carries the run-wide lookups (EFF-3). Defaults to building one
    for this ``params`` alone, so every existing caller and test is unaffected;
    ``ScanWorker`` builds it once and passes it to every timeframe.
    """
    t0 = time.time()
    result = ScanResult(params=params)

    log.info("=" * 60)
    log.info("Scan started: %d tickers, window %s to %s",
             len(symbols), params.start_date, params.end_date)
    log.info("=" * 60)

    # ── Pre-load benchmark OHLCV (SPY + sector ETFs) ──
    # Phase 2 I3: tz-strip + end-date slice done ONCE here, not per-ticker.
    # Copy before mutating so a future LRU cache (Phase 3 I11) stays intact.
    end_ts = pd.Timestamp(params.end_date)
    benchmark_data: dict[str, pd.DataFrame] = {}
    if _needs_benchmarks(params):
        for ref in config.REFERENCE_TICKERS:
            ref_df = load_ohlcv(ref)
            if ref_df is None:
                continue
            if ref_df.index.tz is not None:
                ref_df = ref_df.copy()
                ref_df.index = ref_df.index.tz_localize(None)
            benchmark_data[ref] = ref_df.loc[:end_ts]
        log.info("Loaded %d/%d benchmark tickers for RS / Beta",
                 len(benchmark_data), len(config.REFERENCE_TICKERS))

    # ── Run-wide lookups (EFF-3) ──
    # Built once per RUN, not once per timeframe. `build_scan_context` carries
    # the full rationale for each lookup.
    if context is None:
        context = build_scan_context([params])
    sector_lookup = context.sector_lookup
    earnings_lookup = context.earnings_lookup
    earnings_history_lookup = context.earnings_history_lookup

    # ── Split-seam quarantine ──
    # Dropped BEFORE compute so the excluded tickers never reach an indicator,
    # and recorded as a funnel stage so the exclusion is visible rather than
    # silent. Their series steps by the split ratio at the ex-date, which pins
    # any window spanning it at roughly -100%.
    #
    # v6.1.2: scoped to seams this scan can actually READ. The exclusion used
    # to be whole-ticker and permanent, but `_compute_ticker` only ever sees
    # `[start_date, end_date]` plus `max_trailing_bars()` of history before it,
    # so a seam older than that cannot reach a single indicator. On the shipped
    # store 26 of 64 quarantined tickers were in exactly that position — GBCS's
    # seam is 1,238 bars back — costing candidates while protecting nothing.
    # Ageing out is automatic: as the window rolls forward, each seam leaves
    # the reach on its own with no rebuild and no list edit.
    #
    # v9.0.0 (Phase 9 follow-up): the reach has an END as well. A backdated
    # scan reads nothing after `end_date`, so a seam dated after it cannot
    # reach an indicator either — and dropping the ticker for it let a later
    # corporate action decide a past scan (the truncation canary on the swept
    # store: NCL, seam 2025-10-07, and TJGC, 2026-05-26, vanished from a
    # 2025-06-13 scan). The file keeps only each ticker's NEWEST seam, so an
    # older seam may still sit inside the window: such a ticker stays dropped
    # whenever it has any split ex-date in [cutoff, end_date] — splits known
    # by End, so the test itself looks at nothing later. A current-date scan
    # is unchanged (no seam can postdate the newest bar).
    if context.seam_quarantine:
        cutoff = seam_relevance_cutoff(params)
        try:
            end = pd.Timestamp(params.end_date).normalize()
            if end.tzinfo is not None:
                end = end.tz_localize(None)
        except (TypeError, ValueError):
            end = None
        before = len(symbols)

        def _split_in_reach(sym: str) -> bool:
            from .data_engine import split_event_dates
            try:
                events = split_event_dates(sym)
            except Exception:  # noqa: BLE001 - unreadable: keep the drop
                return True
            return any(cutoff <= ev <= end for ev in events)

        def _quarantined(sym: str) -> bool:
            when = context.seam_quarantine.get(sym.upper(), "absent")
            if when == "absent":
                return False
            # Undated entry: no date to compare, so it stays unconditional.
            if when is None or cutoff is None:
                return True
            if when < cutoff:
                return False
            if end is None or when <= end:
                return True
            return _split_in_reach(sym)

        if lookup:
            for s in symbols:
                if _quarantined(s):
                    result.outcomes[s] = OUTCOME_QUARANTINED
        symbols = [s for s in symbols if not _quarantined(s)]
        dropped = before - len(symbols)
        if dropped:
            result.funnel.append(
                FunnelStage("Split-seam quarantine", len(symbols), before))
        spared = len(context.seam_quarantine) - dropped
        log.info(
            "Split-seam quarantine dropped %d/%d ticker(s); %d listed "
            "ticker(s) not in reach of this window (seams before %s or "
            "after %s)",
            dropped, before, max(0, spared),
            cutoff.date() if cutoff is not None else "n/a",
            end.date() if end is not None else "n/a",
        )

    # ── Phase A: Compute indicators for all tickers ──
    #
    # Audit 2026-08-12 (EFF-1): this loop was strictly single-threaded over the
    # whole universe, once per timeframe, while a working thread-pool pattern
    # already existed in the same package (data_engine.prefetch_ohlcv). Parquet
    # reads and most numpy/pandas kernels release the GIL, so this is the
    # largest scan-latency lever available.
    #
    # Safety: `_compute_ticker` returns a plain dict and never mutates its
    # inputs — the frames from `load_ohlcv` and every lookup above are treated
    # as read-only, and no indicator writes to a passed-in frame (verified: no
    # `inplace=True` and no column assignment on `df`/`window`/`full_to_end`
    # anywhere in scanner.py or indicators.py). `load_ohlcv`'s cache is under
    # its own lock. Results are collected in SYMBOL ORDER so output is
    # bit-identical to the serial version.
    rows: list[dict] = []
    cancelled_at: Optional[int] = None
    total = len(symbols)
    workers = max(1, int(config.SCAN_MAX_WORKERS))

    def _compute_one(item: tuple[int, str]):
        """Runs on a pool thread. Returns (index, row, error) — exceptions are
        captured rather than raised so one bad ticker can't kill the batch,
        matching the serial loop's per-ticker try/except."""
        i, sym = item
        if cancel_token and cancel_token():
            return (i, None, None)
        try:
            return (i, _compute_ticker(
                sym, params, benchmark_data, sector_lookup, earnings_lookup,
                earnings_history_lookup, context.split_anchors,
                context.sector_info,
            ), None)
        except Exception as exc:
            log.debug("Error computing %s: %s", sym, exc)
            return (i, None, {
                "symbol": sym,
                "error": str(exc),
                "traceback": traceback.format_exc(),
            })

    # Batched so Stop stays responsive (Phase 4 R2 checked the token every
    # ticker). The in-worker check above short-circuits already-queued items,
    # so the effective cancel latency is one in-flight ticker per thread.
    batch = max(workers * 8, 32)
    with ThreadPoolExecutor(max_workers=workers,
                            thread_name_prefix="scan") as pool:
        for start in range(0, total, batch):
            if cancel_token and cancel_token():
                cancelled_at = start + 1
                log.info("Scan cancelled after %d/%d tickers", start, total)
                break
            chunk = list(enumerate(symbols[start:start + batch], start + 1))
            # pool.map yields in INPUT order, which is what keeps `rows`
            # deterministic and identical to the serial path.
            for i, row, err in pool.map(_compute_one, chunk):
                if row is not None:
                    rows.append(row)
                elif err is not None:
                    result.errors.append(err)
                if progress_cb and (i % 200 == 0 or i == total):
                    progress_cb(i, total, symbols[i - 1])

    if lookup:
        # A ticker with no row either raised (recorded in `errors`), was cut
        # off by Stop, or had nothing to compute in this window (no bars, too
        # few bars, a dead stub) — `_compute_ticker` returns None for those.
        got = {r.get("symbol") for r in rows}
        errs = {e.get("symbol"): e.get("error", "") for e in result.errors
                if isinstance(e, dict)}
        stopped = cancelled_at is not None or bool(cancel_token and cancel_token())
        for s in symbols:
            if s in got:
                continue
            if s in errs:
                result.outcomes[s] = f"{ERROR_PREFIX}{errs[s]}"
            elif stopped:
                result.outcomes[s] = OUTCOME_STOPPED
            else:
                result.outcomes[s] = OUTCOME_NO_DATA

    if not rows:
        log.warning("No tickers produced computable results.")
        result.elapsed_sec = time.time() - t0
        return result

    computed = pd.DataFrame(rows)
    # Exclude reference/benchmark tickers from results — unless this is a
    # lookup, where every symbol is one the user typed on purpose.
    if not lookup:
        ref_set = set(config.REFERENCE_TICKERS)
        computed = computed[~computed["symbol"].isin(ref_set)].reset_index(drop=True)
    total_computed = len(computed)
    log.info("Computed indicators for %d tickers (%d errors, %d no data)",
             total_computed, len(result.errors),
             len(symbols) - total_computed - len(result.errors))

    result.funnel.append(FunnelStage("Universe (computed)", total_computed, len(symbols)))

    # ── Finviz snapshot join ──
    # Left-joined onto the computed frame, not fetched per ticker: the store
    # is written by two background producers (the free scavenge off the
    # earnings fill and the paced sweep) and a scan only READS it. A ticker
    # with no snapshot row gets NaN across every finviz column, which fails
    # any finviz filter and renders blank — the same contract every other
    # data-backed filter here has.
    #
    # These values are point-in-time and identical across every period of a
    # multi-timeframe run. That is the user's explicit decision: no history is
    # kept for them, so filtering on them means filtering on the most recent
    # values. It is why they are joined here rather than computed per period.
    #
    # Only the fields a panel row asked for are joined (v8.0.0). The results
    # table renders any column present in the frame, so joining the whole
    # store put ~90 FV columns on every scan regardless of the panel. When no
    # finviz row is on, the store is not even read.
    shown_fv = set(params.shown_finviz_fields())
    if not computed.empty and shown_fv:
        try:
            from . import finviz_snapshot as _fvs
            snap = _fvs.load_store()
            if not snap.empty:
                wanted = [c for c in snap.columns
                          if c != _fvs.SYMBOL_COL and c in shown_fv]
                # Never let the join clobber a column the scan computed
                # itself — `sales`, `income` and the perf names could collide
                # with future scanner columns, and the computed value wins.
                wanted = [c for c in wanted if c not in computed.columns]
                if wanted:
                    snap = snap[[_fvs.SYMBOL_COL] + wanted].copy()
                    snap[_fvs.SYMBOL_COL] = (
                        snap[_fvs.SYMBOL_COL].astype(str).str.upper())
                    computed = computed.merge(
                        snap, how="left",
                        left_on="symbol", right_on=_fvs.SYMBOL_COL)
                    if _fvs.SYMBOL_COL != "symbol":
                        computed = computed.drop(columns=[_fvs.SYMBOL_COL])
                    matched = int(computed[wanted].notna().any(axis=1).sum())
                    log.info("Finviz snapshot joined (%d field(s)): %d of %d "
                             "tickers carry attributes",
                             len(wanted), matched, len(computed))
        except Exception as exc:
            # A missing or unreadable snapshot store must never stop a scan.
            log.warning("Finviz snapshot join skipped: %s", exc)
        try:
            computed = _apply_finviz_display_only_fails(computed, params)
        except Exception as exc:
            # Colouring is advisory; it must never cost the scan its results.
            log.warning("Finviz display-only flags skipped: %s", exc)

    # ── Phase B: Funnel filter stages ──
    stages = _build_filter_stages(params)

    # v9.0.0 (Phase 5): late groups (the estimate revisions) are filled for
    # the rows still alive right before their first stage — or, Display Only,
    # after the funnel — instead of for every ticker in Phase A.
    late_pending = {g: _reg.late_stage_names(g, params)
                    for g in _reg.late_groups_live(params)}

    current = computed.copy()
    for stage_name, filter_fn in stages:
        for g in [g for g, names in late_pending.items() if stage_name in names]:
            current = _late_compute(current, params, g, context, result,
                                    cancel_token)
            del late_pending[g]
        before = len(current)
        try:
            mask = filter_fn(current)
            # NaN values should fail the filter
            mask = mask.fillna(False)
            # Audit 2026-08-12 (EFF-10): no `.copy()` — boolean-mask indexing
            # already returns a new frame, so the extra copy duplicated the
            # whole result set once per stage (~15 stages on a full scan).
            kept = current[mask]
            if lookup:
                for s in set(current["symbol"]) - set(kept["symbol"]):
                    result.outcomes[s] = f"{FAILED_PREFIX}{stage_name}"
            current = kept
        except Exception as exc:
            log.warning("Filter '%s' raised error: %s — skipping", stage_name, exc)
            continue
        result.funnel.append(FunnelStage(stage_name, len(current), before))
        log.info("  %s: %d -> %d", stage_name, before, len(current))

    # ── #5 Top percentile (universe-wide, applied after other filters) ──
    # Never in a lookup: `computed` is then the typed list, not the universe,
    # so the cutoff would rank the tickers against each other. `lookup_params`
    # switches it off and says so; this guard keeps any other caller honest.
    if (params.top_pct_enabled and not lookup
            and "pct_gain" in current.columns and len(current) > 0):
        before = len(current)
        cleaned = computed["pct_gain"].dropna().values  # FULL universe distribution
        if cleaned.size == 0:
            # No finite pct_gain anywhere (e.g. every ticker lacked lookback) —
            # np.nanpercentile([]) is undefined and would silently empty the
            # results. Skip the stage and say so rather than zeroing the scan.
            log.warning("Top-percentile stage skipped — no finite pct_gain "
                        "values in the universe distribution.")
        else:
            cutoff_value = np.nanpercentile(cleaned, 100 - params.top_pct_cutoff)
            current = current[current["pct_gain"] >= cutoff_value].copy()
            result.funnel.append(
                FunnelStage(f"Top {params.top_pct_cutoff}% Gain", len(current), before)
            )
            log.info("  Top %.0f%% Gain (cutoff=%.1f%%): %d -> %d",
                     params.top_pct_cutoff, cutoff_value, before, len(current))

    for g in list(late_pending):
        current = _late_compute(current, params, g, context, result, cancel_token)
        del late_pending[g]

    # ── v9.0.0 (Phase 7): composite score ──
    # Over this period's survivors, after every stage, Top X% and the late
    # columns (a Display Only revision factor is filled just above).
    score_cfg = scoring.config_of(params)
    if score_cfg.enabled:
        current = _score_stage(current, score_cfg, result, lookup)

    # ── Period notes ──
    # Counted over `computed` (every ticker the scan evaluated) rather than
    # `current` (those that survived): the advisory is about how much history
    # this PERIOD had to work with, which is a property of the data behind the
    # scan, not of whichever rows happened to pass the other filters.
    if (params.price_zscore_enabled or params.price_zscore_display_only) \
            and "_price_zscore_truncated" in computed.columns:
        trunc = computed["_price_zscore_truncated"].fillna(False).astype(bool)
        n_trunc = int(trunc.sum())
        if n_trunc:
            bars = pd.to_numeric(
                computed.loc[trunc, "_price_zscore_bars"], errors="coerce")
            median_bars = int(bars.median()) if bars.notna().any() else 0
            label = params.price_zscore_period.upper()
            result.notes.append(
                f"Price Z-Score [{label}]: {n_trunc} of {len(computed)} "
                f"tickers had less history than the comparison period "
                f"requires — mean computed over the history that exists "
                f"(median {median_bars} sessions). Cached depth is "
                f"OHLCV_HISTORY_YEARS={config.OHLCV_HISTORY_YEARS}y, so a "
                f"backdated end date leaves proportionally less room."
            )

    # ── Final ──
    if lookup:
        for s in current["symbol"]:
            result.outcomes[s] = OUTCOME_PASSED
    result.funnel.append(FunnelStage("Final", len(current), len(current)))
    result.results_df = current.reset_index(drop=True)
    result.elapsed_sec = time.time() - t0
    for _note in result.notes:
        log.info("NOTE: %s", _note)

    log.info("=" * 60)
    log.info("Scan complete: %d results in %.1fs", len(current), result.elapsed_sec)
    log.info("Funnel: %s", result.funnel_summary())
    log.info("Errors: %d tickers", len(result.errors))
    log.info("=" * 60)

    return result
