"""EPS plausibility flags: why a row's EPS looked implausible, judged against the close on its own period_ending.

Part of the `earnings_history` package (split from one module in v9.0.0;
every name is still importable as `earnings_history.<name>`).
"""
from __future__ import annotations

from typing import Optional

import numpy as np
import pandas as pd

from .. import config


# EPS columns that move together when a row's reported_eps is implausible.
_EPS_FIELDS: tuple[str, ...] = (
    "estimated_eps", "reported_eps", "surprise_eps",
    "surprise_eps_pct", "yoy_eps_pct",
)

# ── EPS plausibility flags ─────────────────────────────────────────────
#
# WHY THESE ARE FLAGS AND NOT DELETIONS
#
# A heavily reverse-split nano-cap stores an enormous per-share EPS, and that
# value is ARITHMETICALLY CORRECT: it is the as-reported figure restated onto
# the current share basis. ABTC's 2019 quarter reads -7800 because -$0.26 was
# restated through a cumulative 30,000x of subsequent reverse splits, and the
# cached price for that same quarter reads $96,000 — the identical factor.
# Nulling those rows destroys real data, and de-adjusting them back to the
# as-reported basis would BREAK YoY, which is only comparable because every
# quarter is restated onto one common basis.
#
# THE BASIS BUG THIS REPLACES
#
# The previous guard compared a restated EPS against `_load_current_prices` —
# TODAY's close. EPS at factor F(t) against a price at factor 1 is not a
# comparison at all, and it fails toward destroying data: ABTC scored
# 7800 / 7.12 = 1096x and was judged an artifact.
#
# Because EPS and price carry the SAME factor, |eps| / price is basis-INVARIANT
# when both are taken at the same date. Comparing against the close on the
# row's own period_ending therefore needs no magnitude threshold to work, and
# it spares the two populations a size cut-off cannot tell apart:
#   * ABTC 2019   -7800 vs a $96,000 restated close -> 0.08x, sane
#   * BRK-A       ~9,000 EPS on a ~$700,000 share   -> 0.01x, sane
# while still catching a genuine artifact (a $600 EPS on a $5 stock).
EPS_FLAG_NONE = ""
EPS_FLAG_PRICE = "price"      # |eps| >> the close on this row's period_ending
EPS_FLAG_ABS = "abs"          # beyond MAX_PLAUSIBLE_EPS and unverifiable

# OHLCV covers OHLCV_HISTORY_YEARS; earnings run far deeper, so most rows have
# no contemporaneous close. Those are left UNFLAGGED rather than judged against
# a price from the wrong era — "cannot verify" is not "implausible".


def _implausible_eps_mask(
    df: pd.DataFrame, *, price_by_ticker: Optional[dict] = None,
) -> pd.Series:
    """Boolean mask of rows whose ``reported_eps`` is a reverse-split
    adjustment artifact rather than a real per-share figure:

      * |reported_eps| > ``config.MAX_PLAUSIBLE_EPS`` (absolute cap — no real
        stock has a quarterly EPS this large), OR
      * when a current share price is supplied for the ticker,
        |reported_eps| > ``config.EPS_PRICE_IMPLAUSIBLE_MULT`` × price (a real
        stock's quarterly EPS is a small fraction of its price; a sub-$5
        nano-cap "earning" $600/share is impossible).

    ``price_by_ticker``: optional ``{ticker: close}``. Omit it to apply the
    absolute cap only.

    Retained as the boolean view over ``flag_eps_basis`` for callers that only
    need "is this row suspect". NOTE that a flagged row is no longer emptied —
    see the module note above ``EPS_FLAG_NONE``.
    """
    if df is None or df.empty or "reported_eps" not in df.columns:
        return pd.Series(False, index=getattr(df, "index", pd.RangeIndex(0)))
    prices = None
    if price_by_ticker:
        prices = pd.to_numeric(
            df["ticker"].astype(str).map(price_by_ticker), errors="coerce",
        )
    return flag_eps_basis(df, prices=prices) != EPS_FLAG_NONE


def _period_prices(df: pd.DataFrame) -> pd.Series:
    """Close on each row's ``period_ending``, aligned to ``df.index``.

    NaN where the ticker has no cached OHLCV or the period predates it. One
    parquet read per candidate TICKER, not per row.

    ``Series.asof`` takes the last close at or before the period end, which is
    the price basis in force for that quarter — and, crucially, one carrying the
    same cumulative split factor as the EPS it will be compared against.
    """
    empty = pd.Series(np.nan, index=df.index, dtype="float64")
    if df.empty or "ticker" not in df.columns or "period_ending" not in df.columns:
        return empty
    ends = pd.to_datetime(df["period_ending"], errors="coerce")
    if getattr(ends.dtype, "tz", None) is not None:
        ends = ends.dt.tz_localize(None)
    out = empty.copy()
    for ticker, idx in df.groupby(df["ticker"].astype(str)).groups.items():
        path = config.PARQUET_DIR / f"{ticker}.parquet"
        if not path.exists():
            continue
        try:
            close = pd.read_parquet(path, columns=["Close"])["Close"]
        except Exception:
            continue
        if close.empty:
            continue
        if getattr(close.index, "tz", None) is not None:
            close.index = close.index.tz_localize(None)
        # A cache file with a non-datetime index cannot be asked "what was the
        # price on this date". Leave those rows unpriced rather than raising —
        # this runs on the ingest path, and one odd parquet must not take a
        # whole flush down with it.
        if not isinstance(close.index, pd.DatetimeIndex):
            continue
        close = close.sort_index()
        want = ends.loc[idx].dropna()
        if want.empty:
            continue
        got = close.asof(pd.DatetimeIndex(want.to_numpy()))
        out.loc[want.index] = np.asarray(got, dtype="float64")
    return out


def flag_eps_basis(
    df: pd.DataFrame, *, prices: Optional[pd.Series] = None,
) -> pd.Series:
    """Per-row EPS plausibility flag: ``""``, ``"price"`` or ``"abs"``.

    ``prices`` is a per-row close aligned to ``df.index`` (from
    ``_period_prices``). Rows without one are judged by the absolute cap alone,
    and rows within it are left unflagged — see the note above on why "cannot
    verify" must not read as "implausible".
    """
    if df is None or df.empty or "reported_eps" not in df.columns:
        idx = getattr(df, "index", pd.RangeIndex(0))
        return pd.Series(EPS_FLAG_NONE, index=idx, dtype="object")

    ae = pd.to_numeric(df["reported_eps"], errors="coerce").abs()
    flags = pd.Series(EPS_FLAG_NONE, index=df.index, dtype="object")

    if prices is not None:
        px = pd.to_numeric(prices, errors="coerce")
        usable = px.notna() & (px > 0) & ae.notna()
        # Basis-invariant: both sides carry the same cumulative split factor.
        flags[usable & (ae > config.EPS_PRICE_IMPLAUSIBLE_MULT * px)] = \
            EPS_FLAG_PRICE
    else:
        usable = pd.Series(False, index=df.index)

    # Absolute cap only where the precise test could not run. A priced row has
    # already been judged on the basis-invariant comparison, and overriding
    # that with a magnitude rule would reintroduce exactly the false positives
    # this replaces (BRK-A's real thousands-per-share among them).
    flags[~usable & ae.notna() & (ae > config.MAX_PLAUSIBLE_EPS)] = EPS_FLAG_ABS
    return flags


def apply_eps_flags(
    df: pd.DataFrame, *, prices: Optional[pd.Series] = None,
) -> pd.DataFrame:
    """Return a copy of ``df`` with ``eps_flag`` set. Values are NEVER altered:
    revenue, dates and every EPS field are left exactly as supplied."""
    if df is None or df.empty:
        return df
    out = df.copy()
    out["eps_flag"] = flag_eps_basis(out, prices=prices)
    return out


def sanitize_eps_artifacts(df: pd.DataFrame) -> pd.DataFrame:
    """INGEST-time EPS plausibility STAMP for the fill flush paths
    (finviz / zacks / finnhub). Sets ``eps_flag``; changes no value.

    Compares each row against the close on its OWN ``period_ending`` rather
    than today's, so the EPS and the price carry the same cumulative split
    factor and the ratio means something. Reads OHLCV only for candidate
    tickers (|eps| > 20), so an ordinary flush with no large-EPS rows does zero
    parquet reads.

    Name kept for its callers; it no longer sanitizes in the destructive sense.
    """
    if df is None or df.empty or "reported_eps" not in df.columns:
        return df
    ae = pd.to_numeric(df["reported_eps"], errors="coerce").abs()
    cand = ae > 20
    prices = _period_prices(df.loc[cand]) if cand.any() else None
    if prices is not None:
        full = pd.Series(np.nan, index=df.index, dtype="float64")
        full.loc[prices.index] = prices
        prices = full
    return apply_eps_flags(df, prices=prices)
