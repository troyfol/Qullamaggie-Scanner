"""Estimate-revision metrics (v9.0.0, Phase 5) — pure, Qt-free.

Reads one ticker's `revisions_store` records and answers, point-in-time as of
a scan End:

* the TARGET period: FY = the current unreported fiscal year, NQ = the next
  unreported quarter. Resolved from finviz's own `relative_fiscal_period` on
  each series' as-of record (the latest record at or before the date): the
  candidates are the series whose as-of record says 1; the one with the most
  recent as-of record wins (finviz rolls the next period to 1 the day after
  the prior report, while the reported period's last record still says 1).
* revision % over W calendar days = (mean@End - mean@(End - W)) / |mean then|
  x 100, the SAME fiscal period at both dates.
* forward P/E at a date = price / FY adjusted-EPS mean (the FY current at
  that date), and the ratio now / Lookback sessions earlier.

N/A (never a guess):
* no target period, or no record at or before End - W;
* |mean then| below the base (EPS; sales: mean then <= 0);
* Max fetch age — End more than that many days after the last fetch that
  covered the series (a store not refreshed; a backdated End inside the
  fetched history is never stale);
* Max record age — finviz's as-of record at End (or at End - W) older than
  that many days (coverage dropped; finviz writes records at irregular gaps,
  median 1-25 days by ticker, so this is not a daily test);
* per-share values near a split (owner decision 2026-11-24): finviz restates
  its history only partly after a split — open periods for the year before
  the ex-date, with stray unrestated days, reported periods usually not at
  all — so an EPS revision is N/A when a split ex-date lies in
  [as-of record date then, End + SPLIT_RESTATE_DAYS], and the forward P/E is
  N/A at a date whose record is on or before a split ex-date. Sales are not
  per share and need no guard.
  9.4.0: for a whole-number FORWARD split the EPS revision no longer needs
  the guard — `normalise_forward_splits` finds finviz's basis flips in the
  mean itself and undoes them, so the revision neither goes N/A nor looks
  past a backdated End (a jump near the ratio but not on it is N/A). Reverse
  splits, 3-for-2s, spin-offs and the forward P/E keep the guard.
"""
from __future__ import annotations

import threading
from collections import OrderedDict
from dataclasses import dataclass, field
from typing import Optional

import numpy as np
import pandas as pd

from . import revisions_store as rs

# Finviz restated open periods' history from one year before the ex-date
# (365 d, +-1 d on six probe tickers) — plus a week of margin.
SPLIT_RESTATE_DAYS = 372

HORIZON_FY = "FY"
HORIZON_NQ = "NQ"

# N/A reasons (cell tooltips).
NA_NO_DATA = "no revision history"
NA_NO_TARGET = "no current period in the history"
NA_NO_THEN = "no record old enough"
NA_FETCH_AGE = "stale fetch"
NA_RECORD_AGE = "record too old"
NA_BASE = "mean below base"
NA_SPLIT = "split"
NA_MEAN = "mean not positive"
NA_PRICE = "no price"
NA_HISTORY = "history too short"

_SCAN_COLUMNS = ("fiscal_period", "estimate_type", "estimate_date",
                 "relative_fiscal_period", "n_estimates", "up_revisions",
                 "down_revisions", "mean", "price", "fetched_at")

_EPOCH = np.datetime64("1970-01-01", "D")


def day(ts) -> int:
    """A date as integer days since 1970-01-01."""
    return int((np.datetime64(pd.Timestamp(ts).normalize().date(), "D") - _EPOCH)
               .astype(np.int64))


def to_date(d: int) -> pd.Timestamp:
    return pd.Timestamp(_EPOCH + np.timedelta64(int(d), "D"))


@dataclass
class Series:
    period: str
    days: np.ndarray        # int64, ascending
    rel: np.ndarray         # int16
    mean: np.ndarray        # float64
    n: np.ndarray           # float64 (NaN = missing)
    up: np.ndarray
    down: np.ndarray
    price: np.ndarray
    last_fetch: Optional[int]   # day of the newest fetch that covered it
    # 9.4.0: days of a jump near a forward split's ratio that could not be
    # told from a real revision; a revision window spanning one is N/A.
    ambiguous: np.ndarray = field(default_factory=lambda: np.empty(0, dtype=np.int64))

    def asof(self, d: int) -> int:
        """Index of the latest record at or before day `d`, or -1."""
        return int(np.searchsorted(self.days, d, side="right")) - 1


@dataclass
class TickerRevisions:
    """One ticker's history, split into series by (type, horizon)."""
    series: dict = field(default_factory=dict)   # (type, "Q"|"FY") -> [Series]

    def of(self, typ: str, fy: bool) -> list:
        return self.series.get((typ, "FY" if fy else "Q"), [])

    @property
    def empty(self) -> bool:
        return not self.series


def build(frame: Optional[pd.DataFrame]) -> TickerRevisions:
    """Store frame -> per-series arrays (sorted by date within each). The
    reference path (tests, and the fallback for a file that is not in the
    store's canonical order); a scan loads through `_read_fast`."""
    if frame is None or frame.empty:
        return TickerRevisions()
    f = frame.sort_values(["estimate_type", "fiscal_period", "estimate_date"],
                          kind="mergesort")

    def num(col):
        return pd.to_numeric(f[col], errors="coerce").to_numpy(dtype="float64",
                                                              na_value=np.nan)
    fetched = pd.to_datetime(f["fetched_at"], utc=True, errors="coerce")
    fetch_days = fetched.dt.tz_localize(None).to_numpy(dtype="datetime64[D]")
    return _assemble(
        f["estimate_type"].to_numpy(dtype=object),
        f["fiscal_period"].to_numpy(dtype=object),
        (f["estimate_date"].to_numpy(dtype="datetime64[D]") - _EPOCH).astype(np.int64),
        f["relative_fiscal_period"].to_numpy(dtype=np.int16),
        num("mean"), num("n_estimates"), num("up_revisions"),
        num("down_revisions"), num("price"),
        np.where(np.isnat(fetch_days), np.iinfo(np.int64).min,
                 (fetch_days - _EPOCH).astype(np.int64)))


def _assemble(types, periods, days, rel, mean, n, up, down, price,
              fetch_days) -> TickerRevisions:
    """Arrays in (type, period, date) order -> series. `fetch_days` uses
    int64-min for a missing fetch time."""
    out = TickerRevisions()
    if len(days) == 0:
        return out
    starts = np.flatnonzero(np.r_[True, (types[1:] != types[:-1])
                                  | (periods[1:] != periods[:-1])])
    ends = np.r_[starts[1:], len(days)]
    missing = np.iinfo(np.int64).min
    for a, b in zip(starts, ends):
        typ, per = types[a], str(periods[a])
        last = int(fetch_days[a:b].max())
        s = Series(per, days[a:b], rel[a:b], mean[a:b], n[a:b], up[a:b],
                   down[a:b], price[a:b], None if last == missing else last)
        key = (typ, "FY" if per.endswith("FY") else "Q")
        out.series.setdefault(key, []).append(s)
    return out


def _read_fast(path) -> Optional[TickerRevisions]:
    """One file -> series via pyarrow straight to numpy (no DataFrame, no
    re-sort: `revisions_store.save` always writes the canonical order). None
    when the file is not in that order (the caller falls back to `build`)."""
    import pyarrow.parquet as pq
    # ParquetFile.read, not read_table: no dataset layer (~0.4 ms a file).
    t = pq.ParquetFile(path).read(columns=list(_SCAN_COLUMNS))
    if t.num_rows == 0:
        return TickerRevisions()

    def col(name):
        return t.column(name).to_numpy()
    types = col("estimate_type").astype(object)
    periods = col("fiscal_period").astype(object)
    days = (col("estimate_date").astype("datetime64[D]") - _EPOCH).astype(np.int64)
    same = (types[1:] == types[:-1]) & (periods[1:] == periods[:-1])
    if np.any(same & (np.diff(days) < 0)):
        return None
    fetched = t.column("fetched_at").cast("int64").to_numpy(zero_copy_only=False)
    fetched = np.asarray(fetched, dtype="float64")
    fetch_days = np.where(np.isnan(fetched), np.iinfo(np.int64).min,
                          np.floor_divide(np.nan_to_num(fetched), 86_400e9)).astype(np.int64)

    def num(name):
        return np.asarray(t.column(name).to_numpy(zero_copy_only=False), dtype="float64")
    return _assemble(types, periods, days,
                     np.asarray(col("relative_fiscal_period"), dtype=np.int16),
                     num("mean"), num("n_estimates"), num("up_revisions"),
                     num("down_revisions"), num("price"), fetch_days)


def known_by(tr: TickerRevisions, d: int) -> bool:
    """Any record dated on or before day `d` — what a store cut off at `d`
    still holds. v9.0.0 (Phase 9 follow-up, truncation canary): a ticker
    whose history starts after a backdated End said "no current period in the
    history" where the truncated store said "no revision history"; the value
    was N/A either way, but the reason disclosed history from the future."""
    return any(len(s.days) and int(s.days[0]) <= d
               for group in tr.series.values() for s in group)


def target(tr: TickerRevisions, typ: str, fy: bool, d: int):
    """`(Series, index)` of the target period as of day `d`, or None."""
    best = None
    for s in tr.of(typ, fy):
        i = s.asof(d)
        if i < 0 or int(s.rel[i]) != 1:
            continue
        cand = (int(s.days[i]), s.period, s, i)
        if best is None or cand[:2] > best[:2]:
            best = cand
    return None if best is None else (best[2], best[3])


def split_between(split_days: Optional[np.ndarray], lo: int, hi: Optional[int]) -> bool:
    """Any split ex-date in [lo, hi] (hi None = open-ended)."""
    if split_days is None or len(split_days) == 0:
        return False
    i = int(np.searchsorted(split_days, lo, side="left"))
    if i >= len(split_days):
        return False
    return hi is None or int(split_days[i]) <= hi


@dataclass
class Revision:
    pct: float = float("nan")
    up: float = float("nan")
    down: float = float("nan")
    n: float = float("nan")
    age: float = float("nan")         # days from the End record to End
    period: Optional[str] = None
    then_day: Optional[int] = None    # as-of record day at End - W
    now_day: Optional[int] = None     # as-of record day at End
    fetch_day: Optional[int] = None
    reason: Optional[str] = None      # N/A reason, None when pct is a value


def revision(tr: Optional[TickerRevisions], typ: str, fy: bool, end_day: int,
             window: int, *, base: float, max_fetch_age: int,
             max_record_age: int, per_share: bool,
             split_days: Optional[np.ndarray] = None) -> Revision:
    out = Revision()
    if tr is None or tr.empty or not known_by(tr, end_day):
        out.reason = NA_NO_DATA
        return out
    tg = target(tr, typ, fy, end_day)
    if tg is None:
        out.reason = NA_NO_TARGET
        return out
    s, i1 = tg
    r1 = int(s.days[i1])
    out.period, out.now_day, out.fetch_day = s.period, r1, s.last_fetch
    out.up, out.down, out.n = float(s.up[i1]), float(s.down[i1]), float(s.n[i1])
    out.age = float(end_day - r1)
    if s.last_fetch is not None and end_day - s.last_fetch > max_fetch_age:
        out.reason = NA_FETCH_AGE
        return out
    if end_day - r1 > max_record_age:
        out.reason = NA_RECORD_AGE
        return out
    d0 = end_day - int(window)
    i0 = s.asof(d0)
    if i0 < 0:
        out.reason = NA_NO_THEN
        return out
    # The record AT End - W may be old: finviz writes no record while nothing
    # changes (RDY 2026Q3: one on 07-22, the next on 10-05 with the same mean),
    # so the latest record at or before the date IS the consensus then. Only
    # the End record is held to Max record age (dropped coverage).
    r0 = int(s.days[i0])
    out.then_day = r0
    m0, m1 = float(s.mean[i0]), float(s.mean[i1])
    if not (np.isfinite(m0) and np.isfinite(m1)):
        out.reason = NA_NO_THEN
        return out
    if per_share:
        if abs(m0) < base or m0 == 0:      # a zero base cannot divide, Base 0 or not
            out.reason = NA_BASE
            return out
        if split_between(split_days, r0, end_day + SPLIT_RESTATE_DAYS):
            out.reason = NA_SPLIT
            return out
        if len(s.ambiguous) and np.any((s.ambiguous > r0) & (s.ambiguous <= r1)):
            out.reason = NA_SPLIT
            return out
    elif m0 <= 0:
        out.reason = NA_BASE
        return out
    out.pct = (m1 - m0) / abs(m0) * 100.0
    return out


@dataclass
class ForwardPE:
    pe: float = float("nan")
    ratio: float = float("nan")
    pe_then: float = float("nan")
    period: Optional[str] = None
    period_then: Optional[str] = None
    now_day: Optional[int] = None
    then_day: Optional[int] = None
    reason: Optional[str] = None


def _close_at(close_days: np.ndarray, closes: np.ndarray, d: int) -> float:
    i = int(np.searchsorted(close_days, d, side="right")) - 1
    return float(closes[i]) if i >= 0 else float("nan")


def _pe_at(tr, d, close_days, closes, max_record_age):
    """(pe, series, index, reason). The price is the app's close AT `d`
    rescaled to finviz's basis by the record's own price over the app's close
    on the record's date — split-adjusted, not dividend-adjusted, like the
    consensus it is divided by, but as of `d` rather than the record."""
    tg = target(tr, rs.TYPE_ADJ_EPS, True, d)
    if tg is None:
        return float("nan"), None, -1, NA_NO_TARGET
    s, i = tg
    r = int(s.days[i])
    if max_record_age is not None and d - r > max_record_age:
        return float("nan"), s, i, NA_RECORD_AGE
    m = float(s.mean[i])
    if not np.isfinite(m) or m <= 0:
        return float("nan"), s, i, NA_MEAN
    fv_px = float(s.price[i])
    app_rec = _close_at(close_days, closes, r)
    app_now = _close_at(close_days, closes, d)
    if not (np.isfinite(fv_px) and fv_px > 0 and np.isfinite(app_rec)
            and app_rec > 0 and np.isfinite(app_now) and app_now > 0):
        return float("nan"), s, i, NA_PRICE
    return app_now * (fv_px / app_rec) / m, s, i, None


def forward_pe(tr: Optional[TickerRevisions], close: Optional[pd.Series], *,
               lookback: int, max_fetch_age: int, max_record_age: int,
               split_days: Optional[np.ndarray] = None) -> ForwardPE:
    """Forward P/E at the last bar of `close` (the scan End) and its ratio to
    the forward P/E `lookback` sessions earlier."""
    out = ForwardPE()
    if tr is None or tr.empty:
        out.reason = NA_NO_DATA
        return out
    if close is None or len(close) == 0:
        out.reason = NA_PRICE
        return out
    idx = close.index
    close_days = (np.asarray(idx.values, dtype="datetime64[D]") - _EPOCH).astype(np.int64)
    closes = np.asarray(close.to_numpy(dtype="float64", na_value=np.nan))
    d1 = int(close_days[-1])
    if not known_by(tr, d1):
        out.reason = NA_NO_DATA
        return out
    pe1, s1, i1, why = _pe_at(tr, d1, close_days, closes, max_record_age)
    if s1 is not None:
        out.period, out.now_day = s1.period, int(s1.days[i1])
        if s1.last_fetch is not None and d1 - s1.last_fetch > max_fetch_age:
            out.reason = NA_FETCH_AGE
            return out
    if why is not None:
        out.reason = why
        return out
    if split_between(split_days, out.now_day, None):
        out.reason = NA_SPLIT
        return out
    out.pe = pe1
    if len(close_days) <= lookback:
        out.reason = NA_HISTORY
        return out
    d0 = int(close_days[-1 - int(lookback)])
    # No record-age test at the earlier date: the latest record at or before
    # it is the consensus then (see `revision`).
    pe0, s0, i0, why0 = _pe_at(tr, d0, close_days, closes, None)
    if s0 is not None:
        out.period_then, out.then_day = s0.period, int(s0.days[i0])
    if why0 is not None:
        out.reason = NA_HISTORY if why0 == NA_NO_TARGET else why0
        return out
    if split_between(split_days, out.then_day, None):
        out.reason = NA_SPLIT
        return out
    out.pe_then = pe0
    out.ratio = pe1 / pe0
    return out


# ─────────────────────────────────────────────────────────────────────────
# Loading (lazy, per ticker, LRU in the style of the OHLCV cache)
# ─────────────────────────────────────────────────────────────────────────

CACHE_MAX = 512
_cache: "OrderedDict[str, tuple[int, TickerRevisions]]" = OrderedDict()
_cache_lock = threading.Lock()


def load(symbol: str) -> Optional[TickerRevisions]:
    """The ticker's revisions, or None when it has no file. Keyed on the
    file's mtime, so a write (fill, sweep, passer refresh) is seen by the
    next scan without an explicit invalidation."""
    sym = (symbol or "").upper()
    mtime = rs.file_mtime_ns(sym)
    if mtime is None:
        return None
    with _cache_lock:
        hit = _cache.get(sym)
        if hit is not None and hit[0] == mtime:
            _cache.move_to_end(sym)
            return hit[1]
    try:
        tr = _read_fast(rs.path_for(sym))
    except FileNotFoundError:
        return None
    except Exception:
        tr = None
    if tr is None:                 # unreadable fast, or not in canonical order
        tr = build(rs.load(sym, _SCAN_COLUMNS))
    with _cache_lock:
        _cache[sym] = (mtime, tr)
        _cache.move_to_end(sym)
        while len(_cache) > CACHE_MAX:
            _cache.popitem(last=False)
    return tr


def clear_cache() -> None:
    with _cache_lock:
        _cache.clear()
        _split_cache.clear()
        _basis_cache.clear()
        _norm_cache.clear()


# The split guard's dates: every corporate action in the ticker's OHLCV split
# column (`data_engine.split_event_dates`, any ratio — 3-for-2 splits and
# distributions included, the conservative direction for this guard), read
# per ticker and keyed on the OHLCV file's mtime, so an update that adds a
# split is seen at once. Always current; no sidecar to go stale.
_split_cache: "OrderedDict[str, tuple[int, np.ndarray]]" = OrderedDict()


@dataclass
class SplitBasis:
    """A ticker's corporate actions for the EPS-revision split rule (9.4.0)."""
    guard_days: np.ndarray          # every event that is NOT a forward share split
    forward: tuple = ()             # ((day, ratio), ...) forward share splits


def _is_forward_share_split(ratio: float) -> bool:
    from .data_engine import is_share_split
    return ratio > 1.0 and is_share_split(ratio)


_basis_cache: "OrderedDict[str, tuple[int, SplitBasis]]" = OrderedDict()
_norm_cache: "OrderedDict[str, tuple[int, int, TickerRevisions]]" = OrderedDict()


def split_basis(symbol: str) -> SplitBasis:
    """The guard's dates (reverse splits, 3-for-2s, spin-offs — every event
    that is not a whole-number forward split) and the forward share splits
    whose basis flips `normalise_forward_splits` undoes. Keyed on the OHLCV
    file's mtime."""
    from . import data_engine
    sym = (symbol or "").upper()
    try:
        mtime = data_engine._parquet_path(sym).stat().st_mtime_ns
    except OSError:
        return SplitBasis(np.empty(0, dtype=np.int64))
    with _cache_lock:
        hit = _basis_cache.get(sym)
        if hit is not None and hit[0] == mtime:
            return hit[1]
    events = data_engine.split_event_ratios(sym)
    fwd = tuple((day(d), r) for d, r in events if _is_forward_share_split(r))
    guard = np.array(sorted(day(d) for d, r in events if not _is_forward_share_split(r)),
                     dtype=np.int64)
    basis = SplitBasis(guard, fwd)
    with _cache_lock:
        _basis_cache[sym] = (mtime, basis)
        while len(_basis_cache) > CACHE_MAX * 8:
            _basis_cache.popitem(last=False)
    return basis


# 9.4.0 (owner decision 2026-12-11, from the split-basis feasibility test):
# finviz restates a series only partly after a split — from about a year
# before the ex-date, with stray unrestated days (NFLX 2025FY: x0.1 on
# 2024-11-18, then back and forth). Its stored `price` is on today's basis for
# every record, so it cannot tell the two apart; the MEAN's own jump can. A
# consecutive change within FLIP_TOL of a forward split's ratio (or inverse),
# while that split's window covers the record, is a basis flip and is undone.
# Measured on 100 forward-split tickers, 2023-08..2026-12: 96% of the
# revisions the guard blanked recovered; |revision| >= 50% in 3.7% of them vs
# 5.3% of the same tickers' guard-valued revisions. Reverse splits and
# spin-offs keep the guard (residual excess there: yfinance's reverse-split
# ratios are unreliable).
FLIP_TOL = 0.0296              # log(1.03)
FLIP_LOOSE = 0.2231            # log(1.25): near a ratio but not within FLIP_TOL
FLIP_MIN_JUMP = 0.3365         # log(1.4): smaller jumps are never ambiguous
FLIP_WINDOW_BEFORE = 400       # days before the ex-date (finviz restates ~365)
FLIP_WINDOW_AFTER = 30
PER_SHARE_TYPES = (rs.TYPE_ADJ_EPS, rs.TYPE_GAAP_EPS)


def _normalise_series(s: Series, forward: tuple) -> Series:
    m = s.mean
    n = len(m)
    mult = np.ones(n, dtype="float64")
    amb = []
    cum = 1.0
    for i in range(1, n):
        a, b = m[i - 1], m[i]
        f = 1.0
        if np.isfinite(a) and np.isfinite(b) and a != 0 and b != 0 and (a > 0) == (b > 0):
            jump = float(np.log(b / a))
            d = int(s.days[i])
            best = None
            for ex, r in forward:
                if ex - FLIP_WINDOW_BEFORE <= d <= ex + FLIP_WINDOW_AFTER:
                    for sign in (1.0, -1.0):
                        dist = abs(jump - sign * float(np.log(r)))
                        if best is None or dist < best[0]:
                            best = (dist, r ** sign)
            if best is not None:
                if best[0] < FLIP_TOL:
                    f = best[1]
                elif best[0] < FLIP_LOOSE and abs(jump) > FLIP_MIN_JUMP:
                    amb.append(d)
        cum *= f
        mult[i] = cum
    if cum == 1.0 and np.all(mult == 1.0):
        mean = m
    else:
        mean = m / mult * mult[-1]          # every record on the newest record's basis
    return Series(s.period, s.days, s.rel, mean, s.n, s.up, s.down, s.price, s.last_fetch,
                  np.array(amb, dtype=np.int64))


def normalise_forward_splits(tr: Optional[TickerRevisions], forward: tuple) -> Optional[TickerRevisions]:
    """`tr` with every per-share series put on one basis across forward-split
    flips (pure). Sales series are not per share and are left alone."""
    if tr is None or tr.empty or not forward:
        return tr
    out = TickerRevisions()
    for key, group in tr.series.items():
        typ = key[0]
        out.series[key] = ([_normalise_series(s, forward) for s in group]
                           if typ in PER_SHARE_TYPES else group)
    return out


def normalised(symbol: str, tr: Optional[TickerRevisions], basis: SplitBasis) -> Optional[TickerRevisions]:
    """`normalise_forward_splits` for one ticker, cached on both files' mtimes."""
    if tr is None or not basis.forward:
        return tr
    from . import data_engine
    sym = (symbol or "").upper()
    try:
        rev_m = rs.file_mtime_ns(sym) or 0
        oh_m = data_engine._parquet_path(sym).stat().st_mtime_ns
    except OSError:
        return normalise_forward_splits(tr, basis.forward)
    with _cache_lock:
        hit = _norm_cache.get(sym)
        if hit is not None and hit[0] == rev_m and hit[1] == oh_m:
            return hit[2]
    out = normalise_forward_splits(tr, basis.forward)
    with _cache_lock:
        _norm_cache[sym] = (rev_m, oh_m, out)
        while len(_norm_cache) > CACHE_MAX:
            _norm_cache.popitem(last=False)
    return out


def split_days(symbol: str) -> np.ndarray:
    """Sorted integer days of the ticker's corporate actions."""
    from . import data_engine
    sym = (symbol or "").upper()
    try:
        mtime = data_engine._parquet_path(sym).stat().st_mtime_ns
    except OSError:
        return np.empty(0, dtype=np.int64)
    with _cache_lock:
        hit = _split_cache.get(sym)
        if hit is not None and hit[0] == mtime:
            return hit[1]
    days = np.array(sorted(day(d) for d in data_engine.split_event_dates(sym)),
                    dtype=np.int64)
    with _cache_lock:
        _split_cache[sym] = (mtime, days)
        while len(_split_cache) > CACHE_MAX * 8:
            _split_cache.popitem(last=False)
    return days
