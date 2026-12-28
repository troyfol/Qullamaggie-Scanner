"""
Data Engine — OHLCV Download, Parquet Cache, Incremental Updates, Validation
=============================================================================

Public API
    download_all(symbols, progress_cb=None)   -> ScrapeReport   (serial; legacy)
    download_many(symbols, ...)               -> list[ScrapeResult]  (parallel)
    download_one(symbol)                      -> ScrapeResult
    load_ohlcv(symbol)                        -> pd.DataFrame | None
    prefetch_ohlcv(symbols, ...)              -> int   (cache warmer; F5)
    validate_ticker(symbol, df)               -> list[str]   (anomaly messages)

ScrapeReport / ScrapeResult are dataclasses with structured metadata.
"""

import logging
import re
import threading
import time
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Callable, NamedTuple, Optional

import numpy as np
import pandas as pd
import pyarrow.parquet as pq_reader
import yfinance as yf
from yfinance.exceptions import YFPricesMissingError, YFTzMissingError

from . import config, net

log = logging.getLogger("scanner.data")


# ── Result types ───────────────────────────────────────────────────────

@dataclass
class ScrapeResult:
    symbol: str
    rows_received: int = 0
    status: str = "ok"          # "ok", "no_data", "error"
    anomalies: list[str] = field(default_factory=list)
    error_msg: str = ""
    was_incremental: bool = False
    # Health of the LAST bar actually written, captured while the merged frame
    # is still in memory so the end-of-run report costs no extra I/O (2026-08-29).
    # `last_bar_nan` means every one of Open/High/Low/Close is null on that bar —
    # the auto_adjust signature described in config.OHLCV_NAN_LAST_BAR_WARN_PCT,
    # which renders the ticker invisible to every scan filter.
    last_bar_date: Optional[pd.Timestamp] = None
    last_bar_nan: bool = False
    # Bars whose cached value was replaced because the caller asked for an
    # explicit overwrite (deep refresh). 0 on every normal incremental update.
    bars_overwritten: int = 0
    # Re-sent bars with a null Close that were NOT allowed to replace a cached
    # bar carrying real prices (v8.0.1, see `_keep_priced_cached_bars`).
    null_bars_refused: int = 0
    # Incoming bars with a close at or below zero, not written (9.1.0, see
    # `_drop_nonpositive_closes`).
    nonpositive_bars_refused: int = 0
    # Incoming bars dated after the session the update aimed for, not written
    # (9.6.0, see `_drop_bars_after`).
    future_bars_dropped: int = 0
    # A full download came back far shorter than the cached history, so the
    # cached one was kept (9.7.1, see `_history_lost`). With status "no_data"
    # nothing was written; with "ok" the new bars were added to the old ones.
    history_kept: bool = False
    # 10.0.0: Yahoo answered, and had no bar for the days asked for (a halted or
    # delisted ticker). Not an error, and not an update either.
    nothing_new: bool = False
    # 10.0.0: with status "error", Yahoo didn't answer (so nothing is known about
    # the ticker); `no_connection`: not even a refusal came (no internet, a timeout).
    no_answer: bool = False
    no_connection: bool = False
    # 10.0.0: days that were filled from another source (price_fill.py) and now
    # carry Yahoo's own daily bar.
    settled_days: list = field(default_factory=list)
    # State of each date the caller asked to watch, read from the frame as it
    # was written: True = null Close, False = priced, None = no bar that day
    # (v8.0.1 suspect-session re-check). Empty unless `watch_dates` was given.
    watched_bars: dict = field(default_factory=dict)


@dataclass
class ScrapeReport:
    total: int = 0
    ok: int = 0
    no_data: int = 0
    errors: int = 0
    results: list[ScrapeResult] = field(default_factory=list)

    def summary(self) -> str:
        return (
            f"Scrape complete: {self.total} tickers | "
            f"{self.ok} ok, {self.no_data} no data, {self.errors} errors"
        )


# ── Helpers ────────────────────────────────────────────────────────────

_SAFE_TICKER_RE = re.compile(r"[^A-Z0-9.\-]")

# Columns persisted to ohlcv/<TICKER>.parquet. `Dividends` is fetched (so
# download_one can detect an ex-dividend date and re-anchor the adjustment
# basis — audit INT-3) but deliberately NOT stored, keeping the on-disk schema
# identical to every file already in the cache.
_STORED_COLUMNS = ["Open", "High", "Low", "Close", "Volume", "Stock Splits"]

# Columns the scanner actually reads. Audit 2026-08-12 (EFF-5): `Stock Splits`
# is never touched at scan time, and projecting it away measured 10.4 ms →
# 1.9 ms per file (155 s → 28 s across the universe).
_SCAN_COLUMNS = ["Open", "High", "Low", "Close", "Volume"]

# Relative tolerance for the whole-number test in `is_share_split`.
SPLIT_INVERSE_TOL = 0.01


def is_share_split(ratio) -> bool:
    """True when a yfinance ``Stock Splits`` value describes a real SHARE
    split rather than a spinoff / special distribution.

    yfinance files several kinds of corporate action in the one `Stock Splits`
    column. A genuine split exchanges N shares for 1 (or 1 for N), so either
    the ratio or its inverse lands on a whole number:

        1-for-20 reverse -> 0.05   (1/r = 20)      -> True
        2-for-1 forward  -> 2.0    (r   = 2)       -> True

    A spinoff carries the price-adjustment factor of the distribution, which
    lands nowhere near a whole number. Measured over the cached 5-year window
    (2,420 reverse events), 69 fail this test — every one a distribution
    rather than a split:

        GSK  0.8000 (1/r = 1.250)  Haleon demerger
        UL   0.8880 (1/r = 1.126)  Unilever demerger
        HON  0.9535 (1/r = 1.049)  Solstice separation
        SLG  0.9700 (1/r = 1.031)  share count flat across the date
        OUT  0.9760 (1/r = 1.025)  share count flat across the date

    A magnitude cut-off cannot substitute for this: only 11 of the 69 have a
    ratio >= 0.9, so thresholding on size misses most of them.

    KNOWN LIMITATION — an N-for-M split with M > 1 (a 3-for-2 forward, or the
    rare 2-for-3 reverse) also fails, because neither 1.5 nor 0.667 is a whole
    number. That is deliberately conservative: a rejected event simply isn't
    used as an anchor, which is safe. ALM's 2025-07-07/08 pair looks like exactly
    this case, so treat a rejection as "needs review", not "proven not a split".
    """
    try:
        r = float(ratio)
    except (TypeError, ValueError):
        return False
    if not np.isfinite(r) or r <= 0.0 or r == 1.0:
        return False
    for cand in (r, 1.0 / r):
        if cand < 1.0:
            continue
        nearest = round(cand)
        if nearest >= 2 and abs(cand - nearest) / nearest <= SPLIT_INVERSE_TOL:
            return True
    return False


def _parquet_path(symbol: str) -> Path:
    """Return the canonical parquet path for a ticker symbol.

    The ticker is whitelisted to ``[A-Z0-9.\\-]`` before being
    interpolated into the path so that a value containing ``..``, ``/``,
    ``\\``, null bytes, or other separators can't escape PARQUET_DIR.
    Real yfinance symbols only ever contain these characters; the
    whitelist is a defensive boundary against a future caller passing
    in a tainted value.
    """
    clean = _SAFE_TICKER_RE.sub("", symbol.upper()) or "INVALID"
    return config.PARQUET_DIR / f"{clean}.parquet"


def _last_cached_date(symbol: str) -> Optional[pd.Timestamp]:
    """Return the most recent date in a ticker's cached parquet, or None.

    Audit 2026-08-12 (EFF-2): this used to `pd.read_parquet` the WHOLE file to
    read one timestamp. UpdateWorker calls it once per universe symbol at
    launch, serially — measured at 10.4 ms/file, so ~155 s of I/O and ~650 MB of
    decompression per launch across 14.9k tickers, purely to compare a max date.

    Parquet footers carry per-column min/max statistics, so the answer is
    available without touching a single data page. Falls back to the full read
    when statistics are absent (older writers) so behaviour is unchanged for
    any file the fast path can't answer. Mirrors the metadata-only pattern
    already used for row counts in main_window.
    """
    p = _parquet_path(symbol)
    if not p.exists():
        return None
    try:
        md = pq_reader.read_metadata(p)
    except Exception:
        md = None
    if md is not None:
        try:
            if md.num_rows == 0:
                return None
            # The Date index is written as a column; find it by name.
            schema = md.schema.to_arrow_schema()
            idx = schema.get_field_index("Date")
            if idx >= 0:
                best = None
                for rg in range(md.num_row_groups):
                    st = md.row_group(rg).column(idx).statistics
                    if st is None or not st.has_min_max:
                        best = None
                        break
                    if best is None or st.max > best:
                        best = st.max
                if best is not None:
                    return pd.Timestamp(best)
        except Exception:
            pass   # fall through to the full read
    try:
        df = pd.read_parquet(p)
        if df.empty:
            return None
        return pd.Timestamp(df.index.max())
    except Exception:
        return None


def _footer_span(path: Path) -> Optional[tuple[pd.Timestamp, pd.Timestamp, int]]:
    """``(first_date, last_date, row_count)`` read from the parquet FOOTER only.

    Same metadata-only trick as ``_last_cached_date``: per-column min/max
    statistics plus ``num_rows`` answer the question without touching a single
    data page, which is what makes the gap sweep affordable across ~12k files.
    Returns None when the file is empty, has no ``Date`` column, or was written
    without statistics.
    """
    md = _read_footer(path)
    return None if md is None else _span_of_footer(md)


def _read_footer(path: Path):
    try:
        return pq_reader.read_metadata(path)
    except Exception:
        return None


def _footer_has_empty_close(md) -> bool:
    """Does the file hold a Close without a value anywhere? (9.7.0) From the
    footer's null count, so it costs nothing on top of the span. A file written
    without that statistic says yes: the caller then looks at the bar itself."""
    try:
        idx = md.schema.to_arrow_schema().get_field_index("Close")
        if idx < 0:
            return False
        for rg in range(md.num_row_groups):
            st = md.row_group(rg).column(idx).statistics
            if st is None or not st.has_null_count or st.null_count > 0:
                return True
        return False
    except Exception:
        return True


def _span_of_footer(md) -> Optional[tuple[pd.Timestamp, pd.Timestamp, int]]:
    try:
        if md.num_rows == 0:
            return None
        idx = md.schema.to_arrow_schema().get_field_index("Date")
        if idx < 0:
            return None
        lo = hi = None
        for rg in range(md.num_row_groups):
            st = md.row_group(rg).column(idx).statistics
            if st is None or not st.has_min_max:
                return None
            if lo is None or st.min < lo:
                lo = st.min
            if hi is None or st.max > hi:
                hi = st.max
        if lo is None or hi is None:
            return None
        return (_naive_day(lo), _naive_day(hi), int(md.num_rows))
    except Exception:
        return None


def _naive_day(value) -> pd.Timestamp:
    """Normalise a parquet-statistics timestamp to a tz-naive calendar day.

    Every cached file carries a `datetimetz America/New_York` index, and
    pyarrow hands back its statistics as tz-AWARE UTC — so comparing one
    directly against the tz-naive reference index raises
    "Cannot compare tz-naive and tz-aware datetime-like objects". Same hazard
    `_bars_after` exists to handle on the download path.

    Converting to UTC and dropping the zone is safe for the calendar-day
    comparison this feeds: daily bars are stamped midnight ET, and ET is always
    a NEGATIVE offset, so the UTC instant lands later the same day and the date
    is unchanged.
    """
    ts = pd.Timestamp(value)
    if ts.tzinfo is not None:
        ts = ts.tz_convert(None)
    return ts.normalize()


def reference_sessions(
    symbol: Optional[str] = None,
) -> Optional[pd.DatetimeIndex]:
    """Trading-session calendar taken from a ticker already in the cache.

    Deliberately NOT derived from ``config._NYSE_HOLIDAYS``: that table starts
    at 2024 while OHLCV history reaches ``OHLCV_HISTORY_YEARS`` back, so every
    pre-2024 year would contribute ~10 phantom "missing" sessions. A liquid
    reference that trades every session is the ground truth we already hold —
    and SPY is a REFERENCE_TICKER, so it is always present and always refreshed.

    Returns a normalised, sorted DatetimeIndex, or None when the reference
    isn't cached (a fresh install) — in which case the caller skips the sweep.
    """
    sym = symbol or config.OHLCV_GAP_REFERENCE_TICKER
    p = _parquet_path(sym)
    if not p.exists():
        return None
    try:
        df = pd.read_parquet(p, columns=["Close"])
    except Exception as exc:
        log.debug("gap sweep: reference %s unreadable — %s", sym, exc)
        return None
    if df.empty:
        return None
    idx = df.index
    if getattr(idx, "tz", None) is not None:
        idx = idx.tz_localize(None)
    return pd.DatetimeIndex(idx).normalize().sort_values()


def trading_days_back(n: int, *, sessions: Optional[pd.DatetimeIndex] = None) -> Optional[date]:
    """Calendar date of the session ``n`` TRADING days back. ``n=1`` is the most
    recent session, ``n=5`` the fifth-most-recent (2026-08-29).

    Reads the calendar from the reference ticker's own index for the same
    reason the gap sweep does — `config._NYSE_HOLIDAYS` starts at 2024, so a
    table-derived walk would drift on any longer window. Returns None when the
    reference isn't cached, letting the caller fall back rather than guess.

    Pass ``sessions`` to reuse one calendar read across a whole universe; the
    deep refresh resolves the window ONCE and hands every ticker the same date.
    """
    if n < 1:
        raise ValueError(f"n must be >= 1, got {n}")
    idx = sessions if sessions is not None else reference_sessions()
    if idx is None or len(idx) == 0:
        return None
    # Clamp rather than raise: asking for more history than the reference holds
    # should widen the window to everything available, not fail the refresh.
    pos = max(0, len(idx) - n)
    return idx[pos].date()


def still_trading(symbols, *, sessions: Optional[pd.DatetimeIndex] = None,
                  spans: Optional[dict] = None, recent: Optional[int] = None) -> set:
    """The `symbols` whose newest cached bar is one of the reference's last
    `recent` sessions (`config.TRADING_RECENT_SESSIONS`) - the tickers that
    still trade (9.7.2). Empty when the reference isn't cached. ``spans``:
    precomputed `cached_spans` output, else the footers are read."""
    sess = sessions if sessions is not None else reference_sessions()
    if sess is None or len(sess) == 0:
        return set()
    n = int(config.TRADING_RECENT_SESSIONS if recent is None else recent)
    floor = sess[max(0, len(sess) - max(1, n))]
    syms = [s for s in symbols if s]
    if spans is None:
        spans = cached_spans(syms)
    return {s for s in syms if spans.get(s) is not None and spans[s][1] >= floor}


class LastBarHealth(NamedTuple):
    """Null-price rate on the most recent session covered by a set of results.

    `burst_pct` is the worst null rate over any `OHLCV_NAN_BURST_WINDOW`
    consecutive on-session results, in processing order, and `burst_start`
    the symbol that window opens on (v8.0.0). Both stay at their defaults when
    the run is shorter than the window.
    """
    session: Optional[pd.Timestamp]
    null_count: int
    total: int
    pct: float
    burst_pct: float = 0.0
    burst_start: Optional[str] = None

    def is_suspect(self) -> bool:
        """Should this run be reported as a bad refresh?"""
        if (self.total >= config.OHLCV_NAN_MIN_SAMPLE
                and self.pct >= config.OHLCV_NAN_LAST_BAR_WARN_PCT):
            return True
        return self.burst_pct >= config.OHLCV_NAN_BURST_WARN_PCT


def summarize_last_bar_health(results, session=None, *, through=None) -> LastBarHealth:
    """How many of ``results`` ended with a null-priced bar on ``session``.

    Denominator is deliberately "tickers whose last bar falls ON that session",
    not "all tickers refreshed": thousands of cached names are delisted or
    illiquid and legitimately have no bar for any given day. Counting those as
    healthy would dilute the rate toward zero and mask exactly the systemic
    failure this exists to catch.

    ``session`` defaults to the most recent bar date seen across the results,
    counting only dates on or before ``through`` (the last completed session)
    when it is given. 9.6.0: a nightly run goes past midnight, and a ticker
    going ex-dividend that day comes back with a price-less row dated after
    the session; the newest date was then that stray day ("5 of 5 null",
    under the minimum sample), and on 2026-12-15 a 99%-null session went
    unreported. A run with nothing on or before ``through`` has nothing to
    judge.
    """
    considered = [
        r for r in results if getattr(r, "last_bar_date", None) is not None
    ]
    if through is not None and session is None:
        cut = _naive_day(through)
        considered = [r for r in considered if _naive_day(r.last_bar_date) <= cut]
    if not considered:
        return LastBarHealth(None, 0, 0, 0.0)
    sess = (
        max(r.last_bar_date for r in considered)
        if session is None else _naive_day(session)
    )
    on_session = [r for r in considered if r.last_bar_date == sess]
    if not on_session:
        return LastBarHealth(sess, 0, 0, 0.0)
    flags = [bool(getattr(r, "last_bar_nan", False)) for r in on_session]
    nulls = sum(flags)

    # Worst window, O(n) with a running sum. Order is the order the results
    # arrived in, which is the refresh's own (alphabetical) sweep order.
    burst_pct, burst_start = 0.0, None
    win = int(config.OHLCV_NAN_BURST_WINDOW)
    if win > 0 and len(flags) >= win:
        running = sum(flags[:win])
        best, best_at = running, 0
        for i in range(win, len(flags)):
            running += flags[i] - flags[i - win]
            if running > best:
                best, best_at = running, i - win + 1
        burst_pct = best / win * 100.0
        burst_start = getattr(on_session[best_at], "symbol", None)

    return LastBarHealth(
        sess, nulls, len(on_session), nulls / len(on_session) * 100.0,
        burst_pct, burst_start,
    )


# ── Suspect-session watch (v8.0.1) ─────────────────────────────────────
#
# The newest-session warning above says a run came back null-heavy, once, in
# one log line. Nothing afterwards said whether the flagged bars were ever
# repaired — the next update's refetch overlap usually does repair them, but
# silently — nor noticed when they were not. A flagged session is now written
# down with the tickers whose bar was null, every later run reports the state
# of exactly those bars, and the session stays on the list (and on screen at
# launch) until they carry prices or the user dismisses it.

_SUSPECT_FILE_VERSION = 1


def _suspect_sessions_path() -> Path:
    """Resolved at call time so tests that monkeypatch config.DATA_DIR are
    honoured (same pattern as the gap-attempt ledger)."""
    return config.DATA_DIR / config.OHLCV_SUSPECT_SESSIONS_FILE


def _clean_suspect_entry(key, entry) -> Optional[dict]:
    """A validated copy of one stored session, or None if unusable."""
    try:
        day = pd.Timestamp(str(key))
    except (TypeError, ValueError):
        return None
    if not isinstance(entry, dict) or pd.isna(day):
        return None

    def _int(name):
        try:
            return max(0, int(entry.get(name) or 0))
        except (TypeError, ValueError):
            return 0

    def _float(name):
        try:
            v = float(entry.get(name) or 0.0)
        except (TypeError, ValueError):
            return 0.0
        return v if np.isfinite(v) else 0.0

    still = entry.get("still_null")
    return {
        "flagged_at": str(entry.get("flagged_at") or ""),
        "flagged_by": str(entry.get("flagged_by") or ""),
        "tickers_on_session": _int("tickers_on_session"),
        "null_at_flag": _int("null_at_flag"),
        "pct_at_flag": _float("pct_at_flag"),
        "burst_pct": _float("burst_pct"),
        "burst_start": (str(entry["burst_start"])
                        if entry.get("burst_start") else None),
        "still_null": sorted({str(s) for s in still if s}
                             if isinstance(still, list) else set()),
        "last_checked_at": (str(entry["last_checked_at"])
                            if entry.get("last_checked_at") else None),
    }


def load_suspect_sessions() -> dict:
    """``{"YYYY-MM-DD": entry}`` for every session still flagged. A missing,
    unreadable or malformed file degrades to "nothing flagged" — this is a
    reminder list, and losing it costs a reminder, never data."""
    import json
    try:
        data = json.loads(_suspect_sessions_path().read_text(encoding="utf-8"))
    except FileNotFoundError:
        return {}
    except (OSError, UnicodeDecodeError, ValueError) as exc:
        log.warning("suspect-session list unreadable, ignoring it: %s", exc)
        return {}
    sessions = data.get("sessions") if isinstance(data, dict) else None
    if not isinstance(sessions, dict):
        return {}
    out = {}
    for key, entry in sessions.items():
        clean = _clean_suspect_entry(key, entry)
        if clean is None:
            log.warning("suspect-session list: dropped unreadable entry %r",
                        key)
            continue
        out[pd.Timestamp(str(key)).date().isoformat()] = clean
    return out


def save_suspect_sessions(sessions: dict) -> bool:
    """Atomic write. Returns False (and logs) instead of raising."""
    import json
    payload = {"version": _SUSPECT_FILE_VERSION,
               "sessions": {k: sessions[k] for k in sorted(sessions)}}
    try:
        config.atomic_write_text(_suspect_sessions_path(),
                                 json.dumps(payload, indent=1))
        return True
    except OSError as exc:
        log.warning("suspect-session list write failed: %s", exc)
        return False


def watched_session_days(sessions: dict) -> tuple:
    """The flagged sessions as tz-naive days, for `download_one(watch_dates=)`."""
    return tuple(sorted(pd.Timestamp(k) for k in sessions))


def suspect_session_resolved(entry: dict) -> bool:
    """Both conditions in config.OHLCV_SUSPECT_RESOLVED_* hold."""
    remaining = len(entry.get("still_null") or ())
    on_session = int(entry.get("tickers_on_session") or 0)
    flagged = int(entry.get("null_at_flag") or 0)
    return (remaining * 100.0 < on_session * config.OHLCV_SUSPECT_RESOLVED_PCT
            and remaining * 100.0
            <= flagged * config.OHLCV_SUSPECT_RESOLVED_SHARE_PCT)


class SessionCheck(NamedTuple):
    """What one run learned about one flagged session.

    kind "flagged": this run raised the warning and started the watch.
    kind "rechecked": this run read at least one of the session's null bars
    (``rechecked``) — ``repaired`` now carry prices, ``still_null`` do not,
    ``no_bar`` no longer have a bar on that date at all — or found a ticker
    newly null on it (``newly_null``). ``remaining`` is the size of the list
    afterwards; ``resolved`` says the session came off it.
    """
    session: str
    kind: str
    rechecked: int = 0
    repaired: int = 0
    still_null: int = 0
    no_bar: int = 0
    newly_null: int = 0
    remaining: int = 0
    tickers_on_session: int = 0
    null_at_flag: int = 0
    pct_at_flag: float = 0.0
    resolved: bool = False


def _bar_state(result, day: pd.Timestamp):
    """"null" / "priced" / "absent" for `day` in what `result` wrote, or None
    when this run says nothing about it (not written, not watched)."""
    if getattr(result, "status", None) != "ok":
        return None
    watched = getattr(result, "watched_bars", None) or {}
    if day in watched:
        state = watched[day]
        return "absent" if state is None else ("null" if state else "priced")
    if getattr(result, "last_bar_date", None) == day:
        return "null" if getattr(result, "last_bar_nan", False) else "priced"
    return None


def update_suspect_sessions(sessions: dict, results, health=None, *,
                            flagged_by: str = "", now=None):
    """Fold one run into the flagged-session list. Pure: returns
    ``(new_sessions, [SessionCheck, ...])`` and touches no file.

    1. When ``health`` is suspect and its session is not already listed, the
       session is added (the "flagged" event).
    2. For every listed session, each ticker this run WROTE reports that
       session's bar: a listed ticker whose bar now has a price comes off the
       list; one still null stays; an unlisted ticker whose bar is null goes on.
       Tickers the run did not write say nothing and stay as they were — which
       is what keeps a partial run from clearing a session it never re-read.
    3. A previously listed session the run learned something about is judged
       with `suspect_session_resolved` and dropped when it passes. A session
       flagged by this very run is never judged in the same run.
    """
    stamp = (now or datetime.now().astimezone()).isoformat(timespec="seconds")
    out = {k: dict(v, still_null=list(v.get("still_null") or ()))
           for k, v in sessions.items()}
    new_keys: set = set()
    if (health is not None and getattr(health, "session", None) is not None
            and health.is_suspect()):
        key = _naive_day(health.session).date().isoformat()
        if key not in out:
            out[key] = {
                "flagged_at": stamp, "flagged_by": flagged_by,
                "tickers_on_session": int(health.total),
                "null_at_flag": int(health.null_count),
                "pct_at_flag": round(float(health.pct), 2),
                "burst_pct": round(float(health.burst_pct), 2),
                "burst_start": health.burst_start,
                "still_null": [], "last_checked_at": None,
            }
            new_keys.add(key)

    results = list(results)
    events: list = []
    for key in sorted(out):
        entry = out[key]
        day = pd.Timestamp(key)
        still = set(entry["still_null"])
        rechecked = repaired = still_null = no_bar = newly = 0
        for r in results:
            state = _bar_state(r, day)       # None for anything not written
            if state is None:
                continue
            sym = str(getattr(r, "symbol", ""))
            if sym in still:
                rechecked += 1
                if state == "null":
                    still_null += 1
                else:
                    still.discard(sym)
                    if state == "priced":
                        repaired += 1
                    else:
                        no_bar += 1
            elif state == "null":
                still.add(sym)
                newly += 1
        entry["still_null"] = sorted(still)
        common = dict(
            remaining=len(still),
            tickers_on_session=int(entry.get("tickers_on_session") or 0),
            null_at_flag=int(entry.get("null_at_flag") or 0),
            pct_at_flag=float(entry.get("pct_at_flag") or 0.0),
        )
        if key in new_keys:
            events.append(SessionCheck(key, "flagged", **common))
            continue
        if rechecked == 0 and newly == 0:
            continue                    # learned nothing: no verdict
        entry["last_checked_at"] = stamp
        resolved = suspect_session_resolved(entry)
        events.append(SessionCheck(
            key, "rechecked", rechecked=rechecked, repaired=repaired,
            still_null=still_null, no_bar=no_bar, newly_null=newly,
            resolved=resolved, **common,
        ))
        if resolved:
            del out[key]
    return out, events


def describe_suspect_session(key: str, entry: dict) -> str:
    """One-line reminder for a still-flagged session (launch log, tooltip,
    dismiss dialog)."""
    remaining = len(entry.get("still_null") or ())
    on_session = int(entry.get("tickers_on_session") or 0)
    pct = remaining / on_session * 100.0 if on_session else 0.0
    flagged_at = str(entry.get("flagged_at") or "")[:16].replace("T", " ")
    by = entry.get("flagged_by") or "an OHLCV update"
    checked = entry.get("last_checked_at")
    checked_txt = (f"last re-checked {str(checked)[:16].replace('T', ' ')}"
                   if checked else "not re-checked yet")
    return (
        f"{key}: {remaining:,} of {on_session:,} tickers ({pct:.1f}%) still "
        f"have a null bar — {int(entry.get('null_at_flag') or 0):,} when "
        f"flagged {flagged_at} by the {by}; {checked_txt}"
    )


def cached_spans(symbols: list[str], *, empty_close: Optional[set] = None) -> dict:
    """``{symbol: (first, last, rows) | None}`` — ONE footer read per symbol.

    The launch path needs a file's last date (staleness) and its first date +
    row count (interior gaps), and all three come out of the same footer. Read
    once and share: the sweep measured 10.6 ms/file COLD across 11,854 files
    (~125 s), which is disk seek, not parsing — paying it twice would put two
    minutes on every launch for nothing.

    ``empty_close`` (9.7.0): a set to add the symbols to whose file holds a
    Close without a value, from the same footer. `empty_newest_bars` then only
    opens those.
    """
    out: dict = {}
    for sym in symbols:
        p = _parquet_path(sym)
        md = _read_footer(p) if p.exists() else None
        out[sym] = None if md is None else _span_of_footer(md)
        if empty_close is not None and md is not None and _footer_has_empty_close(md):
            empty_close.add(sym)
    return out


def newest_close_is_empty(symbol: str) -> bool:
    """Is the ticker's newest cached bar there but without a price? (9.7.0)"""
    try:
        df = pd.read_parquet(_parquet_path(symbol), columns=["Close"])
    except Exception:
        return False
    return bool(len(df) and pd.isna(df["Close"].iloc[-1]))


def empty_newest_bars(symbols, day, spans: dict, empty_close: set) -> list[str]:
    """The tickers whose newest bar is `day`'s and has no price (9.7.0).

    Staleness is judged by a file's last DATE, so such a ticker looked current
    until the next session: the 2026-12-17 bars that came back empty stayed
    empty all of the next day (BUG-9.6.0-02). The update now fetches them
    again. ``spans`` / ``empty_close`` come from `cached_spans`."""
    want = _naive_day(day)
    return [s for s in symbols
            if s in empty_close and spans.get(s) is not None
            and _naive_day(spans[s][1]) == want and newest_close_is_empty(s)]


def find_interior_gaps(
    symbols: list[str],
    *,
    sessions: Optional[pd.DatetimeIndex] = None,
    spans: Optional[dict] = None,
) -> dict[str, int]:
    """Map ``{symbol: missing_session_count}`` for tickers with holes strictly
    INSIDE their own first→last range (audit 2026-08-16, F2).

    A ticker is compared only against the reference sessions that fall within
    its OWN span, so a recent IPO or a delisted name is judged on the window it
    actually covers rather than being flagged for the history it never had.

    Counting is by row COUNT against expected sessions rather than by set
    difference, because the footer gives us the count for free. A file whose
    dates extend outside the reference span yields a negative difference and is
    simply not flagged.

    ``spans``: precomputed ``cached_spans`` output. Supply it to reuse the
    footer reads the caller already did rather than paying for them twice.

    9.7.2 (BUG-9.7.1-06): a file that starts BEFORE the reference's first
    session is counted from that session on. The reference is re-downloaded
    and trimmed to five years while older files keep their first months, and
    those rows (which the reference has no sessions for) offset the file's real
    holes: 34 trading tickers hid 102 missing days that way on 2026-12-21. Only
    such files have their dates read; the rest is still footers only.
    """
    sess = sessions if sessions is not None else reference_sessions()
    if sess is None or len(sess) == 0:
        return {}
    first = sess[0]
    out: dict[str, int] = {}
    for sym in symbols:
        if spans is not None:
            span = spans.get(sym)
        else:
            p = _parquet_path(sym)
            span = _footer_span(p) if p.exists() else None
        if span is None:
            continue
        lo, hi, rows = span
        if lo < first <= hi:
            inside = _rows_from(sym, first, hi)
            if inside is None:
                continue
            lo, rows = first, inside
        expected = int(sess.searchsorted(hi, "right")
                       - sess.searchsorted(lo, "left"))
        missing = expected - rows
        if missing > 0:
            out[sym] = missing
    return out


def _rows_from(symbol: str, start: pd.Timestamp, end: pd.Timestamp) -> Optional[int]:
    """How many of the cached file's rows are dated from `start` through `end`
    (calendar days), reading its Date column only; None when it can't be read
    (9.7.2). `end` is the span's last day: the update reuses spans read before
    it wrote tonight's bar, and that bar must not offset a missing day."""
    try:
        import pyarrow.parquet as pq
        col = pq.read_table(_parquet_path(symbol), columns=["Date"]).column(0)
        idx = pd.DatetimeIndex(col.to_pandas())
    except Exception as exc:                              # noqa: BLE001
        log.debug("gap sweep: %s dates unreadable - %s", symbol, exc)
        return None
    if idx.tz is not None:
        idx = idx.tz_convert(None)
    days = idx.normalize()
    return int(((days >= pd.Timestamp(start).normalize())
                & (days <= pd.Timestamp(end).normalize())).sum())


# ── Gap-rebuild attempt ledger ─────────────────────────────────────────

def _gap_attempts_path() -> Path:
    """Resolved at call time so tests that monkeypatch config.DATA_DIR are
    honoured (mirrors the migration-flag path helpers)."""
    return config.DATA_DIR / config.OHLCV_GAP_ATTEMPTS_FILE


def _head_checks_path() -> Path:
    """The late-start check's ledger (9.7.2), same shape as the gap one."""
    return config.DATA_DIR / config.OHLCV_HEAD_CHECKS_FILE


def load_gap_attempts(path: Optional[Path] = None) -> dict:
    """``{ticker: ISO date of last rebuild attempt}``. Any unreadable or
    malformed file degrades to "no attempts recorded" — the ledger is an
    optimisation, and losing it costs a repeated rebuild, never data.
    ``path``: another ledger of the same shape (9.7.2: the late-start one)."""
    import json
    try:
        raw = (path or _gap_attempts_path()).read_text(encoding="utf-8")
        data = json.loads(raw)
    except (OSError, UnicodeDecodeError, ValueError):
        return {}
    if not isinstance(data, dict):
        return {}
    return {str(k): str(v) for k, v in data.items() if k}


def record_gap_attempts(symbols: list[str], *, today=None,
                        path: Optional[Path] = None) -> None:
    """Stamp today against each symbol we just tried to repair. Never raises."""
    import json
    if not symbols:
        return
    stamp = (today or datetime.now().date()).isoformat()
    target = path or _gap_attempts_path()
    data = load_gap_attempts(target)
    for s in symbols:
        data[str(s)] = stamp
    try:
        config.atomic_write_text(
            target, json.dumps(data, indent=1, sort_keys=True))
    except OSError as exc:
        log.debug("gap attempt ledger write failed: %s", exc)


def median_dollar_volume(symbol: str, bars: Optional[int] = None) -> Optional[float]:
    """Median Close × Volume over the last `bars` cached sessions, or None
    when the file can't be read. Reads two columns of one parquet."""
    n = config.OHLCV_GAP_LIQUIDITY_BARS if bars is None else int(bars)
    try:
        df = pd.read_parquet(_parquet_path(symbol), columns=["Close", "Volume"])
    except Exception:
        return None
    tail = df.tail(n)
    if tail.empty:
        return None
    dv = (tail["Close"].astype("float64") * tail["Volume"].astype("float64")).dropna()
    return float(dv.median()) if not dv.empty else None


def select_gap_rebuilds(
    gaps: dict,
    *,
    limit: Optional[int] = None,
    recheck_days: Optional[int] = None,
    today=None,
    liquidity=None,
) -> list[str]:
    """Worst-first, bounded, and skipping anything attempted recently.

    The recheck window is what stops a permanent source-level hole — a real
    trading halt, or bars the provider simply doesn't have — from being
    rebuilt on every single launch forever. The bound is what stops the first
    run after this ships from queueing thousands of full re-pulls.

    ``liquidity`` (v9.0.0, README open issue 7): a ``symbol -> float | None``
    callable (`median_dollar_volume`). When given, names at or above
    ``config.OHLCV_GAP_LIQUID_DOLLAR_VOL`` go first, worst-first within each
    tier. Measured on the 2026-11-06 store: 921 holed tickers, 267 of them
    liquid with a median of ONE missing session (provider holes a rebuild
    fixes); the 654 illiquid ones average ~42 "missing" sessions that are
    mostly days with no trades, which no rebuild can fix. Ranked by count
    alone they took every top slot, so the liquid names needed 5 runs at 200
    a run. Unknown liquidity ranks as illiquid.
    """
    if not gaps:
        return []
    cap = (limit if limit is not None
           else config.OHLCV_GAP_MAX_REBUILDS_PER_RUN)
    days = (recheck_days if recheck_days is not None
            else config.OHLCV_GAP_RECHECK_DAYS)
    ref = today or datetime.now().date()
    cutoff = ref - timedelta(days=int(days))

    attempts = load_gap_attempts()
    eligible = []
    for sym, missing in gaps.items():
        prior = attempts.get(str(sym))
        if prior:
            try:
                if datetime.fromisoformat(prior).date() > cutoff:
                    continue          # tried recently — let it rest
            except (TypeError, ValueError):
                pass                  # unparseable stamp → treat as eligible
        eligible.append((sym, missing))

    if liquidity is None:
        eligible.sort(key=lambda kv: (-kv[1], str(kv[0])))
    else:
        floor = config.OHLCV_GAP_LIQUID_DOLLAR_VOL

        def _tier(sym) -> int:
            try:
                dv = liquidity(sym)
            except Exception:
                dv = None
            return 0 if dv is not None and dv >= floor else 1
        tiers = {sym: _tier(sym) for sym, _ in eligible}
        eligible.sort(key=lambda kv: (tiers[kv[0]], -kv[1], str(kv[0])))
    if cap is not None and cap >= 0:
        eligible = eligible[:int(cap)]
    return [s for s, _ in eligible]


# ── Histories that start too late (9.7.2, BUG-9.7.1-01) ─────────────────

def find_late_starts(symbols, *, sessions: Optional[pd.DatetimeIndex] = None,
                     spans: Optional[dict] = None) -> dict:
    """``{symbol: first cached day}`` for the tickers that still trade and
    whose file starts at least `config.OHLCV_HEAD_LATE_DAYS` after the
    reference's first session. The gap sweep judges a file only between its
    own first and last day, so one that Yahoo first served short (a renamed
    symbol, backfilled with its old years later) stayed short for good."""
    sess = sessions if sessions is not None else reference_sessions()
    if sess is None or len(sess) == 0:
        return {}
    late_from = sess[0] + pd.Timedelta(days=int(config.OHLCV_HEAD_LATE_DAYS))
    syms = [s for s in symbols if s]
    if spans is None:
        spans = cached_spans(syms)
    trading = still_trading(syms, sessions=sess, spans=spans)
    return {s: spans[s][0] for s in syms if s in trading and spans[s][0] >= late_from}


def ipo_explained(late: dict, *, within_days: int = 14) -> set:
    """The `late` tickers whose first cached day is within `within_days` after
    finviz's IPO date - most likely a real new listing. Only ORDERS the check:
    a renamed ticker can carry its rename as IPO date (SONN, 2026-12-19)."""
    if not late:
        return set()
    try:
        from . import finviz_snapshot as fvs
        df = fvs.load_store()
        ipo = pd.to_datetime(df.set_index(fvs.SYMBOL_COL)["ipo_date"], errors="coerce")
    except Exception as exc:                              # noqa: BLE001
        log.debug("late-start check: no IPO dates - %s", exc)
        return set()
    out = set()
    for sym, first in late.items():
        when = ipo.get(sym)
        if when is None or pd.isna(when):
            continue
        when = _naive_day(when)
        if when <= first <= when + pd.Timedelta(days=within_days):
            out.add(sym)
    return out


def select_head_checks(late: dict, *, limit: Optional[int] = None,
                       recheck_days: Optional[int] = None, today=None,
                       liquidity=None, explained: Optional[set] = None) -> list[str]:
    """Which late starters to ask Yahoo about this run: none asked within
    `config.OHLCV_HEAD_RECHECK_DAYS`, liquid first, then those the IPO date
    doesn't explain, shortest file first; at most
    `config.OHLCV_HEAD_MAX_CHECKS_PER_RUN`."""
    if not late:
        return []
    cap = config.OHLCV_HEAD_MAX_CHECKS_PER_RUN if limit is None else limit
    days = config.OHLCV_HEAD_RECHECK_DAYS if recheck_days is None else recheck_days
    cutoff = (today or datetime.now().date()) - timedelta(days=int(days))
    asked = load_gap_attempts(_head_checks_path())
    eligible = []
    for sym, first in late.items():
        prior = asked.get(str(sym))
        if prior:
            try:
                if datetime.fromisoformat(prior).date() > cutoff:
                    continue
            except (TypeError, ValueError):
                pass
        eligible.append((sym, first))
    explained = explained or set()
    floor = config.OHLCV_GAP_LIQUID_DOLLAR_VOL

    def rank(item):
        sym, first = item
        dv = None
        if liquidity is not None:
            try:
                dv = liquidity(sym)
            except Exception:                             # noqa: BLE001
                dv = None
        liquid = dv is not None and dv >= floor
        return (0 if liquid else 2) + (1 if sym in explained else 0), -first.value, str(sym)
    eligible.sort(key=rank)
    if cap is not None and cap >= 0:
        eligible = eligible[:int(cap)]
    return [s for s, _ in eligible]


def head_days_available(symbol: str, *, before: pd.Timestamp, since: pd.Timestamp) -> int:
    """How many priced days Yahoo has for `symbol` from `since` up to the day
    before `before` (both calendar days). Raises when the request fails."""
    df = _download_raw(symbol, start=pd.Timestamp(since).date().isoformat(),
                       end=pd.Timestamp(before).date().isoformat())
    days = _priced_days(df)
    return int((days < pd.Timestamp(before).normalize()).sum())


def keeps_every_day(min_gain: int):
    """A `rebuild_ticker` acceptance test (9.7.2): keep the new file only when
    it lost none of the old one's priced days (inside the depth a full pull
    asks for) and has at least `min_gain` more of them. Returns why not, or
    None."""
    def accept(old_df: pd.DataFrame, new_df: pd.DataFrame) -> Optional[str]:
        floor = pd.Timestamp(datetime.now().date()) - timedelta(
            days=365 * config.OHLCV_HISTORY_YEARS - 15)
        had = _priced_days(old_df)
        had = had[had >= floor]
        got = _priced_days(new_df)
        lost = len(had.difference(got))
        if lost:
            return f"Yahoo's answer lacks {lost:,} of the cached days"
        if len(got[got >= floor]) < len(had) + int(min_gain):
            return "Yahoo's answer is not longer"
        return None
    return accept


def _bars_after(index: pd.Index, cutoff: pd.Timestamp) -> "pd.Series | list":
    """Boolean mask of `index` entries strictly after `cutoff`.

    `_last_cached_date` returns a tz-AWARE timestamp from its full-read
    fallback but a tz-NAIVE one from the parquet-statistics fast path, while a
    freshly downloaded index is always tz-aware. Normalising both sides keeps
    the comparison from raising depending on which branch happened to run.
    """
    idx = index
    if getattr(idx, "tz", None) is not None:
        idx = idx.tz_localize(None)
    cut = pd.Timestamp(cutoff)
    if cut.tzinfo is not None:
        cut = cut.tz_localize(None)
    return idx > cut


class PriceRequestFailed(RuntimeError):
    """Yahoo did not answer a price request (10.0.0). `connection`: it failed
    before an answer came (no internet, a timeout), not with a refusal."""

    def __init__(self, message: str, *, connection: bool = False):
        super().__init__(message)
        self.connection = connection


# What Yahoo's own error text says when it simply has nothing.
_NOTHING_THERE = re.compile(r"no data found|doesn'?t exist|not found|delisted", re.I)


def ask_yahoo(symbol: str, start: str, end: str, **kwargs) -> pd.DataFrame:
    """yfinance's price history, telling "Yahoo has nothing" (an empty frame)
    from "Yahoo didn't answer" (`PriceRequestFailed`).

    By default yfinance returns the same empty frame for both, so with the
    internet gone every ticker counted as updated (10.0.0, BUG-9.7.2-06)."""
    ticker = yf.Ticker(symbol)
    try:
        return ticker.history(start=start, end=end, raise_errors=True, **kwargs)
    except YFTzMissingError:
        _raise_unless_unknown(ticker, symbol)
        return pd.DataFrame()
    except YFPricesMissingError as exc:
        info = str(getattr(exc, "debug_info", "") or "")
        said = info.partition("Yahoo error =")[2] or info.partition("Yahoo status_code")[2]
        if not said or _NOTHING_THERE.search(said):
            return pd.DataFrame()
        raise PriceRequestFailed(f"Yahoo answered{info}") from exc
    except Exception as exc:
        raise PriceRequestFailed(f"{type(exc).__name__}: {exc}",
                                 connection=net.is_connection_error(exc)) from exc


def _raise_unless_unknown(ticker, symbol: str) -> None:
    """yfinance looks up a ticker's time zone first, and "no time zone" means
    either that Yahoo doesn't know the ticker or that the lookup failed. Ask
    once more to know which: raises `PriceRequestFailed` for the second."""
    try:
        answer = ticker._data.get(url=f"https://query2.finance.yahoo.com/v8/finance/chart/{symbol}",
                                  params={"range": "1d", "interval": "1d"}, timeout=10).json()
    except AttributeError:                       # another yfinance: can't tell
        return
    except Exception as exc:
        raise PriceRequestFailed(f"{type(exc).__name__}: {exc}",
                                 connection=net.is_connection_error(exc)) from exc
    chart = answer.get("chart") if isinstance(answer, dict) else None
    error = (chart or {}).get("error") or {}
    if chart is None or (error and not _NOTHING_THERE.search(
            f"{error.get('code')} {error.get('description')}")):
        raise PriceRequestFailed(f"Yahoo answered {error or answer!r}"[:300])
    known = ((chart.get("result") or [{}])[0] or {}).get("meta") or {}
    if known.get("exchangeTimezoneName"):
        raise PriceRequestFailed("the time-zone lookup failed, though Yahoo knows the ticker")


def _on_days(index: pd.Index, days):
    """Boolean mask of the `index` entries dated on one of `days`."""
    idx = pd.DatetimeIndex(index)
    idx = (idx.tz_localize(None) if idx.tz is not None else idx).normalize()
    return idx.isin(pd.DatetimeIndex([pd.Timestamp(d) for d in days]).normalize())


def _without_days(df: pd.DataFrame, days) -> pd.DataFrame:
    return df.loc[~_on_days(df.index, days)] if len(days) else df


def _download_raw(symbol: str, start: str, end: str) -> pd.DataFrame:
    """
    Download OHLCV from yfinance for a single ticker between start and end.
    Returns a DataFrame indexed by Date with columns:
        Open, High, Low, Close, Volume
    Raises `PriceRequestFailed` when Yahoo didn't answer.
    """
    df = ask_yahoo(symbol, start, end, auto_adjust=True)

    if df.empty:
        return df

    # Keep OHLCV + both corporate-action columns.
    #
    # Audit 2026-08-12 (INT-3): `Dividends` used to be dropped here, which is
    # why dividend-driven re-adjustment went undetected for the life of the
    # cache. It is retained through the download so download_one can spot an
    # ex-dividend date and re-anchor, and is dropped again before the parquet is
    # written (see _STORED_COLUMNS) so the on-disk schema is unchanged.
    keep = ["Open", "High", "Low", "Close", "Volume", "Stock Splits", "Dividends"]
    keep = [c for c in keep if c in df.columns]
    df = df[keep].copy()

    # Ensure the index is a DatetimeIndex named "Date"
    df.index = pd.to_datetime(df.index)
    df.index.name = "Date"

    return df


# ── Validation ─────────────────────────────────────────────────────────

def validate_ticker(symbol: str, df: pd.DataFrame) -> list[str]:
    """
    Run data-quality checks on a ticker's OHLCV DataFrame.
    Returns a list of human-readable anomaly strings (empty = clean).
    """
    issues: list[str] = []

    if df.empty:
        issues.append("DataFrame is empty")
        return issues

    # 1. NaN / null values
    nan_counts = df.isna().sum()
    for col, cnt in nan_counts.items():
        if cnt > 0:
            issues.append(f"{cnt} NaN values in {col}")

    # 2. Non-positive prices. A traded security cannot print <= 0: zeros are
    #    missing-data placeholders the provider sent instead of a gap, and
    #    negatives come from a split/dividend back-adjustment overshooting the
    #    price. Neither is salvageable downstream — every indicator that
    #    touches such a bar produces garbage — so they are reported ahead of
    #    the softer statistical checks below.
    price_cols = [c for c in ("Open", "High", "Low", "Close") if c in df.columns]
    if price_cols:
        prices = df[price_cols].apply(pd.to_numeric, errors="coerce")
        neg_bars = int((prices < 0).any(axis=1).sum())
        zero_bars = int((prices == 0).any(axis=1).sum())
        if neg_bars > 0:
            issues.append(f"{neg_bars} bar(s) with negative price(s)")
        if zero_bars > 0:
            issues.append(f"{zero_bars} bar(s) with zero price(s)")

    # 3. OHLC bound violations — High must bound the bar from above and Low
    #    from below. Compared against a relative tolerance because the
    #    provider's adjusted prices are rounded, which puts Close a few 1e-6
    #    above High often enough that an exact comparison fires on ~21% of the
    #    store and buries the real artifacts (see OHLC_INVARIANT_TOL_PCT).
    if {"Open", "High", "Low", "Close"}.issubset(df.columns):
        o, h, l, c = (
            pd.to_numeric(df[col], errors="coerce")
            for col in ("Open", "High", "Low", "Close")
        )
        level = pd.concat([o, h, l, c], axis=1).abs().max(axis=1)
        tol = level * (config.OHLC_INVARIANT_TOL_PCT / 100.0)
        bad = (
            (l - h > tol) | (o - h > tol) | (c - h > tol)
            | (l - o > tol) | (l - c > tol)
        ).fillna(False)
        if bad.any():
            dates_str = ", ".join(str(d.date()) for d in df.index[bad][:5])
            issues.append(
                f"{int(bad.sum())} bar(s) violating OHLC bounds "
                f"(first: {dates_str})"
            )

    # 4. Duplicate dates
    dup_count = df.index.duplicated().sum()
    if dup_count > 0:
        issues.append(f"{dup_count} duplicate date(s)")

    # 5. Zero-volume bars
    if "Volume" in df.columns:
        zero_vol = (df["Volume"] == 0).sum()
        if zero_vol > 0:
            issues.append(f"{zero_vol} zero-volume bar(s)")

    # 6. Price jumps exceeding threshold
    if "Close" in df.columns and len(df) > 1:
        close = df["Close"].dropna()
        pct_change = close.pct_change().abs() * 100
        big_jumps = pct_change[pct_change > config.PRICE_JUMP_PCT]
        if len(big_jumps) > 0:
            dates_str = ", ".join(
                str(d.date()) for d in big_jumps.index[:5]
            )
            issues.append(
                f"{len(big_jumps)} price jump(s) > {config.PRICE_JUMP_PCT}% "
                f"(first: {dates_str})"
            )

    # 7. Missing trading days (gaps > 4 calendar days ≈ long weekends ok)
    if len(df) > 1:
        date_diffs = pd.Series(df.index).diff().dt.days
        # Weekends = 3 days gap is normal; flag runs > threshold
        big_gaps = date_diffs[date_diffs > config.MAX_MISSING_DAYS_FLAG + 2]
        if len(big_gaps) > 0:
            issues.append(f"{len(big_gaps)} suspicious date gap(s) in history")

    return issues


def _reject_conflicting_bars(
    symbol: str, old_df: pd.DataFrame, new_df: pd.DataFrame,
) -> pd.DataFrame:
    """Drop incoming bars that contradict an already-cached bar for the same
    date (audit 2026-08-12 INT-11; extended 2026-08-16 F5).

    Two independent tests, either of which rejects the bar:

    * **Close disagreement** beyond ``config.PRICE_JUMP_PCT`` — a wholesale bad
      response.
    * **Volume regression** beyond ``config.OHLCV_VOLUME_REGRESSION_PCT`` — the
      incoming bar reports materially LESS volume than the cached one. Settled
      daily volume is revised up, not down, so this means the incoming bar is
      the more provisional of the two. Checking Close alone missed exactly the
      field the refetch-overlap was introduced to repair (Volume was wrong on
      60/60 sampled tickers; see OHLCV_VOLUME_REGRESSION_PCT). Rejecting the
      whole bar also protects its High/Low, which are wrong in the same bars.

    Only bars whose date ALREADY exists in the cache are considered — a normal
    incremental update appends new dates and is untouched. Overlap happens when
    a provider re-sends the boundary bar, which is exactly where a bad response
    used to overwrite good data permanently.

    Conservative by construction: a disagreement is resolved in favour of the
    data already on disk, and anything unexpected (missing columns, empty
    overlap, a comparison that raises) returns ``new_df`` unchanged so this can
    never make an update fail.
    """
    try:
        if "Close" not in old_df.columns or "Close" not in new_df.columns:
            return new_df
        overlap = new_df.index.intersection(old_df.index)
        if overlap.empty:
            return new_df
        old_close = pd.to_numeric(old_df.loc[overlap, "Close"], errors="coerce")
        new_close = pd.to_numeric(new_df.loc[overlap, "Close"], errors="coerce")
        base = old_close.abs()
        diff_pct = ((new_close - old_close).abs() / base.where(base > 0)) * 100.0
        bad_close = (diff_pct > config.PRICE_JUMP_PCT).fillna(False)

        # F5 — volume regression. Only fires when BOTH sides carry a usable
        # positive volume, so a missing or zero cached volume can never reject
        # a good incoming bar.
        #
        # 9.6.0: and only when the cached bar HAS a Close. A null-priced cached
        # bar (Volume filled, the provider's unsettled-bar signature) is the
        # thing the refetch overlap exists to repair; when the settled volume
        # came back more than 10% lower, this test kept the empty bar against
        # every re-send, night after night (89 tickers' 2026-12-15 bars).
        bad_volume = pd.Series(False, index=overlap)
        if "Volume" in old_df.columns and "Volume" in new_df.columns:
            old_vol = pd.to_numeric(old_df.loc[overlap, "Volume"], errors="coerce")
            new_vol = pd.to_numeric(new_df.loc[overlap, "Volume"], errors="coerce")
            floor = old_vol * (1.0 - config.OHLCV_VOLUME_REGRESSION_PCT / 100.0)
            bad_volume = (
                old_close.notna() & old_vol.notna() & new_vol.notna()
                & (old_vol > 0) & (new_vol < floor)
            ).fillna(False)

        conflicting = overlap[(bad_close | bad_volume).to_numpy()]
        if len(conflicting) == 0:
            return new_df
        reasons = []
        if bad_close.any():
            reasons.append(f"close >{config.PRICE_JUMP_PCT:.0f}%")
        if bad_volume.any():
            reasons.append(
                f"volume >{config.OHLCV_VOLUME_REGRESSION_PCT:.0f}% below cache"
            )
        log.warning(
            "%s — %d re-sent bar(s) contradict the cache (%s); keeping the "
            "cached value(s) for %s",
            symbol, len(conflicting), " / ".join(reasons),
            ", ".join(str(d.date()) for d in conflicting[:5]),
        )
        return new_df.drop(index=conflicting)
    except Exception as exc:      # never let a guard break an update
        log.debug("%s — bar-conflict check skipped: %s", symbol, exc)
        return new_df


def _keep_priced_cached_bars(
    symbol: str, old_df: pd.DataFrame, new_df: pd.DataFrame,
) -> tuple[pd.DataFrame, int]:
    """Drop incoming bars whose Close is null where the cache already holds a
    bar with a real Close for the same date (v8.0.1). Returns the filtered
    frame and how many bars were refused.

    `_reject_conflicting_bars` measures disagreement as a percentage of the
    cached Close, and a null on either side makes that percentage null, which
    it reads as "no conflict". Half of that is wanted: a NULL cached bar must
    lose to a real incoming one, because that is how the refetch overlap
    repairs a null-priced session on the next update. The other half was a
    hole: a null re-send of a date already held with real prices also passed,
    and the `keep="last"` merge adopted it, wiping good prices for every date
    in the overlap window. Verified 2026-09-27 on a scratch file — a cached
    Close of 100.0 came back NaN with overwrite off and on.

    A null bar carries nothing a priced one lacks, so this applies in BOTH
    modes: a deliberate deep-refresh overwrite is a request for better data,
    never for less. The cached bar is kept whole (Volume included) rather than
    patched field by field. A null bar on a date the cache does not hold is
    left alone: the newest-session health check depends on seeing it.
    """
    try:
        if ("Close" not in old_df.columns or "Close" not in new_df.columns
                or new_df.empty or old_df.empty):
            return new_df, 0
        old_close = pd.to_numeric(old_df["Close"], errors="coerce")
        old_close = old_close[~old_close.index.duplicated(keep="last")]
        old_close = old_close.reindex(new_df.index)
        new_close = pd.to_numeric(new_df["Close"], errors="coerce")
        refuse = (new_close.isna() & old_close.notna()).to_numpy()
        n = int(refuse.sum())
        if n == 0:
            return new_df, 0
        # Debug only: a bad-source evening would otherwise log a line for
        # thousands of tickers. The run total is reported by UpdateWorker.
        log.debug(
            "%s — refused %d null re-sent bar(s), cached prices kept: %s",
            symbol, n,
            ", ".join(str(d.date()) for d in new_df.index[refuse][:5]),
        )
        return new_df.loc[~refuse], n
    except Exception as exc:      # never let a guard break an update
        log.debug("%s — null-bar guard skipped: %s", symbol, exc)
        return new_df, 0


def _drop_nonpositive_closes(symbol: str, new_df: pd.DataFrame) -> tuple[pd.DataFrame, int]:
    """Drop INCOMING bars whose Close is at or below zero (9.1.0). Returns the
    filtered frame and how many bars were refused.

    A close of zero or less is not a price. Measured on the 2026-11-06 store:
    77 tickers carried negative closes (38,260 bars: PADEF, whose source
    serves values from -1e32 up, and junk foreign OTC listings whose dividend
    adjustment ran below zero) and 5 carried zero closes (DEC 551 bars). The
    owner chose (2026-12-04) to refuse only these: an upper bound was measured
    and dropped, because a serial reverse-splitter's split-adjusted history is
    legitimately enormous (BINI ~4e15, WHLR ~6e12).

    Incoming only, so a cached file is never shrunk (the never-truncate
    guard): bars already on disk stay until the ticker is next fully
    re-downloaded. A null Close is not judged here; the null-bar paths own it.
    """
    if new_df is None or new_df.empty or "Close" not in new_df.columns:
        return new_df, 0
    close = pd.to_numeric(new_df["Close"], errors="coerce")
    bad = (close <= 0).fillna(False).to_numpy()
    n = int(bad.sum())
    if not n:
        return new_df, 0
    log.debug("%s — refused %d incoming bar(s) with a close <= 0", symbol, n)
    return new_df.loc[~bad], n


def _drop_bars_after(symbol: str, new_df: pd.DataFrame, through) -> tuple[pd.DataFrame, int]:
    """Drop INCOMING bars dated after ``through``, the session the update aimed
    for (9.6.0). Returns the filtered frame and how many bars were dropped.

    A nightly update runs past midnight. When a ticker goes ex-dividend (or
    splits) that day, the provider answers with a row for the new day before
    it has traded: no prices, the action filled in. Saved, it made the ticker
    look current, so the next night skipped it, and it fooled the newest-session
    health check (2026-12-16 and 2026-12-17). The split/dividend check runs
    BEFORE this on the untrimmed answer, so the re-anchor still happens; the
    next update asks for the day again once it has traded.

    Incoming only: rows already on disk are never removed (the never-shrink
    rule). ``through`` None keeps every row (the deep refresh, a plain call).
    """
    if through is None or new_df is None or new_df.empty:
        return new_df, 0
    late = _bars_after(new_df.index, pd.Timestamp(through))
    n = int(late.sum())
    if not n:
        return new_df, 0
    log.debug("%s — %d incoming bar(s) dated after %s not written", symbol, n,
              pd.Timestamp(through).date())
    return new_df.loc[~late], n


def _watched_bar_states(combined: pd.DataFrame, watch_dates) -> dict:
    """``{day: True | False | None}`` for each watched day in the frame being
    written — null Close, priced, or no bar at all (v8.0.1)."""
    if not watch_dates or "Close" not in combined.columns:
        return {}
    idx = combined.index
    if getattr(idx, "tz", None) is not None:
        idx = idx.tz_convert(None)
    days = pd.DatetimeIndex(idx).normalize()
    close = pd.to_numeric(combined["Close"], errors="coerce").to_numpy()
    # Last occurrence wins, matching the merge's own dedup rule.
    pos = {d: i for i, d in enumerate(days)}
    out = {}
    for d in watch_dates:
        day = _naive_day(d)
        i = pos.get(day)
        out[day] = None if i is None else bool(pd.isna(close[i]))
    return out


# ── A full download that is shorter than the cache (9.7.1) ─────────────

def _priced_days(df: pd.DataFrame) -> pd.DatetimeIndex:
    """The calendar days on which `df` has a price above zero. (Yahoo once sent
    NFE 326 negative closes; a clean answer without those days is no loss.)"""
    if df is None or df.empty or "Close" not in df.columns:
        return pd.DatetimeIndex([])
    idx = pd.DatetimeIndex(df.index[(df["Close"] > 0).to_numpy()])
    return (idx.tz_localize(None) if idx.tz is not None else idx).normalize()


def _history_lost(old_df: pd.DataFrame, new_df: pd.DataFrame) -> "Optional[tuple[int, int]]":
    """``(days cached, days sent)`` when writing `new_df` over `old_df` would
    lose history, else None.

    Only days a full pull asks for count (OHLCV_HISTORY_YEARS back), up to the
    cache's last one, so the routine trim to that window is not a loss. Counted
    rather than judged by the first day: an answer that starts right but has
    most of the middle missing, or most of its prices empty, is as bad."""
    floor = pd.Timestamp(datetime.now().date()) - timedelta(
        days=365 * config.OHLCV_HISTORY_YEARS - 15)
    had = _priced_days(old_df)
    had = had[had >= floor]
    if not len(had):
        return None
    sent = _priced_days(new_df)
    sent = sent[(sent >= floor) & (sent <= had.max())]
    if (len(had) - len(sent) >= config.OHLCV_HISTORY_KEEP_MIN_DAYS
            and len(sent) < len(had) * config.OHLCV_HISTORY_KEEP_SHARE):
        return len(had), len(sent)
    return None


def _rescale_to(old_df: pd.DataFrame, new_df: pd.DataFrame,
                splits: float) -> Optional[pd.DataFrame]:
    """`old_df` on the price basis of `new_df`, or None when that can't be told.

    A split or dividend after the last cached bar moves every cached price by
    ONE factor, and the update asks again for the last cached days, so the
    factor is the ratio of the closes both have. `splits` is the product of the
    new split ratios: volume moves by it alone, and the factor has to fit it
    (what is left over is the dividend's share)."""
    both = pd.concat([old_df["Close"].rename("old"), new_df["Close"].rename("new")],
                     axis=1, join="inner").dropna()
    both = both[(both["old"] > 0) & (both["new"] > 0)]
    if both.empty or not splits > 0:
        return None
    ratio = both["new"] / both["old"]
    factor = float(ratio.median())
    if ratio.max() > ratio.min() * 1.05 or not 0.5 <= factor * splits <= 1.1:
        return None
    out = old_df.copy()
    for col in ("Open", "High", "Low", "Close"):
        if col in out.columns:
            out[col] = out[col] * factor
    if "Volume" in out.columns and splits != 1.0:
        out["Volume"] = (out["Volume"] * splits).round().astype(old_df["Volume"].dtype)
    return out


class BasisMove(NamedTuple):
    """The cached closes up to `until` are on another price basis than Yahoo's."""
    factor: float                   # Yahoo's close / the cached one
    until: pd.Timestamp             # the last cached day on the old basis
    days: int                       # how many of the days asked again show it


def _basis_moved(old_df: Optional[pd.DataFrame], new_df: pd.DataFrame, last_date,
                 filled_days=()) -> Optional[BasisMove]:
    """10.0.2 (BUG-10.0.1-04, -06): have the cached prices missed a split or a
    dividend, or taken one Yahoo has withdrawn since?

    The update acts on a split or dividend dated after the last cached bar. One
    that Yahoo sends late falls on a day the file already has (often as an empty
    bar), and one it takes back leaves nothing to see at all: either way the
    older prices stayed on the wrong basis for good, a false jump that no filter
    can tell from a real one. ETHA's 1-for-3 of 2026-10-06 was one of 75.

    What they have in common: Yahoo's closes for the days asked again differ
    from the cached ones by ONE factor, from the oldest of those days on. Two
    such days are proof. A single one counts when a split or dividend in the
    answer explains its factor, or when its volume moved by the inverse factor
    (JZ, whose split Yahoo withdrew together with the days around it); without
    that it is one corrected print.

    Left out: the last cached bar (still provisional) and days another source
    filled (their closes differ a little by nature)."""
    if (old_df is None or old_df.empty or new_df.empty
            or "Close" not in old_df.columns or "Close" not in new_df.columns):
        return None

    def _closes(df: pd.DataFrame) -> pd.Series:
        c = pd.to_numeric(_without_days(df, filled_days)["Close"], errors="coerce")
        idx = pd.DatetimeIndex(c.index)
        c.index = (idx.tz_localize(None) if idx.tz is not None else idx).normalize()
        return c[c > 0]

    old, new = _closes(old_df), _closes(new_df)
    both = pd.concat([old[~old.index.duplicated(keep="last")].rename("old"),
                      new[~new.index.duplicated(keep="last")].rename("new")],
                     axis=1, join="inner").sort_index()
    both = both[both.index < _naive_day(last_date)]
    if both.empty:
        return None
    lr = np.log(both["new"] / both["old"])
    first = float(lr.iloc[0])
    if abs(first) <= config.OHLCV_BASIS_TOL:
        return None
    # How far apart the days of one basis may be: far less than the factor
    # itself, so that a small dividend's days don't run into the days after it.
    spread = max(min(0.002, abs(first) / 3), 0.02 * abs(first))
    off = (lr - first).abs() > spread
    n = int(off.to_numpy().argmax()) if off.any() else len(lr)
    if (n < 2 and not _explained(first, both, new_df)
            and not _volume_moved_too(first, both.index[0], old_df, new_df)):
        return None
    return BasisMove(float(np.exp(lr.iloc[:n].median())), both.index[n - 1], n)


def _explained(log_factor: float, both: pd.DataFrame, new_df: pd.DataFrame) -> bool:
    """Does a split or dividend in the answer, dated after the oldest common day,
    move prices by this factor?"""
    idx = pd.DatetimeIndex(new_df.index)
    later = (idx.tz_localize(None) if idx.tz is not None else idx).normalize() > both.index[0]
    close = float(both["new"].iloc[0])
    wants = []
    if "Stock Splits" in new_df.columns:
        r = pd.to_numeric(new_df["Stock Splits"], errors="coerce")[later]
        wants += [-np.log(float(x)) for x in r[r > 0]]
    if "Dividends" in new_df.columns:
        d = pd.to_numeric(new_df["Dividends"], errors="coerce")[later]
        wants += [np.log(close / (close + float(x))) for x in d[d > 0]]
    return any(abs(log_factor - w) <= 0.1 * abs(w) for w in wants if w)


def _volume_moved_too(log_factor: float, day, old_df: pd.DataFrame,
                      new_df: pd.DataFrame) -> bool:
    """Did that day's volume move by the inverse of the price factor, as only a
    split's does? Factors under 1.5 are left out: a volume is corrected by as much
    every day."""
    if abs(log_factor) < np.log(1.5):
        return False

    def _volume(df: pd.DataFrame) -> float:
        if "Volume" not in df.columns:
            return 0.0
        idx = pd.DatetimeIndex(df.index)
        at = (idx.tz_localize(None) if idx.tz is not None else idx).normalize() == day
        v = pd.to_numeric(df["Volume"], errors="coerce")[at]
        return float(v.iloc[-1]) if len(v) and v.iloc[-1] > 0 else 0.0

    old, new = _volume(old_df), _volume(new_df)
    return bool(old and new and abs(np.log(new / old) + log_factor) <= 0.1 * abs(log_factor))


def _rescale_until(old_df: pd.DataFrame, move: BasisMove) -> pd.DataFrame:
    """`old_df` with the bars up to `move.until` on Yahoo's price basis (for a
    file whose history Yahoo no longer sends in full). A factor a dividend can't
    explain is a split's, and that one moves the volume too."""
    out = old_df.copy()
    idx = pd.DatetimeIndex(out.index)
    old = np.asarray((idx.tz_localize(None) if idx.tz is not None else idx).normalize()
                     <= move.until)
    for col in ("Open", "High", "Low", "Close"):
        if col in out.columns:
            out[col] = out[col].where(~old, out[col] * move.factor)
    if "Volume" in out.columns and not 0.5 <= move.factor <= 1.1:
        volume = out["Volume"].astype(float)
        out["Volume"] = (volume.where(~old, volume / move.factor)
                         .round().astype(old_df["Volume"].dtype))
    return out


def _read_or_none(path: Path) -> Optional[pd.DataFrame]:
    """The cached frame, or None when the file is missing or unreadable (then
    there is nothing to protect)."""
    try:
        return pd.read_parquet(path) if path.exists() else None
    except Exception as exc:                              # noqa: BLE001
        log.warning("%s is unreadable, so a full download replaces it: %s", path.name, exc)
        return None


# ── Single-ticker download ─────────────────────────────────────────────

def download_one(
    symbol: str,
    *,
    force_start: Optional[date] = None,
    overwrite: bool = False,
    watch_dates=(),
    through: Optional[date] = None,
    ask_again=(),
    filled_days=(),
) -> ScrapeResult:
    """
    Download (or incrementally update) OHLCV for one ticker.
    Saves/appends to a parquet file. Returns a ScrapeResult.

    ``ask_again`` (10.0.0): earlier days that have no price in the file, or one
    from another source. The request reaches back to the first of them, so an
    empty day older than the refetch overlap no longer stays empty for good.
    ``filled_days`` are the ones among them another source filled
    (price_fill.py): Yahoo's own bar replaces those whatever its volume, and
    they come back in ``settled_days``.

    ``through`` (9.6.0) is the last session the update aims for: incoming bars
    dated after it are not written (`_drop_bars_after`; counted in
    ``future_bars_dropped``). None writes whatever the provider sent.

    ``force_start`` (deep refresh, 2026-08-29) re-requests every bar from that
    date forward regardless of what is already cached, replacing the usual
    ``last_date - OHLCV_REFETCH_OVERLAP_DAYS`` window. It exists because
    staleness is judged by a file's last DATE: when a bar is present but its
    prices are null, the ticker looks current and no ordinary refresh — not
    even Force OHLCV Refresh — will ever re-fetch it.

    ``overwrite`` bypasses `_reject_conflicting_bars` so a cached bar loses to
    the incoming one. That guard exists to protect settled bars from
    provisional re-sends, which is the right default; but it resolves every
    disagreement in favour of the cache, so a deliberate repair of a bad cached
    bar would be silently discarded without it. Only ever set by an explicit
    user-initiated deep refresh, and the count of replaced bars is reported.

    A forced window NEVER shrinks a file: the merge branch is taken whenever a
    cached file exists, and the write is refused outright if the merged frame
    somehow came out shorter than what was already on disk.

    In either mode a re-sent bar with a null Close never replaces a cached bar
    that has one (v8.0.1, `_keep_priced_cached_bars`; counted in
    ``null_bars_refused``).

    ``watch_dates`` (v8.0.1) are sessions flagged by an earlier null-bar
    warning. The state of each one in the frame as written is reported in
    ``watched_bars`` so the run can confirm, ticker by ticker, whether the
    flagged bars now carry prices. Read from the in-memory frame: no extra I/O.
    """
    result = ScrapeResult(symbol=symbol)
    pq = _parquet_path(symbol)

    try:
        last_date = _last_cached_date(symbol)

        if force_start is not None and last_date is not None:
            # Deep refresh over an existing file. `last_date` stays non-None so
            # the merge branch below is the one that runs — this must never
            # reach the `combined = new_df` replace path, which would truncate
            # the ticker's history to the requested window.
            start = pd.Timestamp(force_start).strftime("%Y-%m-%d")
            result.was_incremental = True
        elif last_date is not None:
            # Incremental: re-request a short tail of already-cached bars along
            # with the new ones.
            #
            # This used to start at `last_date + 1 day`, which meant the last
            # cached date was never asked for again — and the provider's most
            # recent daily bar is still provisional for hours after the close.
            # Whatever a post-close refill captured that evening was therefore
            # PERMANENT. Measured 2026-08-13 on 60 random tickers against the
            # bars written by the 2026-08-12 17:21-19:10 refill: Volume
            # differed on 60/60 (52 understated — median 1.2%, p90 22.6%, IP
            # 2,894,764 vs 4,992,100), High on 30/60, Low on 31/60, and 854
            # tickers store-wide ended up with Open outside [Low, High]. That
            # corrupts RVOL, ADR% and ATR on the most recent session.
            #
            # Overlapping the window lets the finalized bars replace the
            # provisional ones. Safe by construction: `_reject_conflicting_bars`
            # still refuses any re-sent bar disagreeing by more than
            # PRICE_JUMP_PCT, and the `keep="last"` dedup below adopts
            # normal-sized corrections.
            start = (
                last_date
                - timedelta(days=config.OHLCV_REFETCH_OVERLAP_DAYS)
            ).strftime("%Y-%m-%d")
            if len(ask_again):
                first = min(pd.Timestamp(d) for d in ask_again)
                start = min(start, first.strftime("%Y-%m-%d"))
            result.was_incremental = True
        else:
            # Full pull: go back OHLCV_HISTORY_YEARS
            start = (
                datetime.now() - timedelta(days=365 * config.OHLCV_HISTORY_YEARS)
            ).strftime("%Y-%m-%d")

        end = (datetime.now() + timedelta(days=1)).strftime("%Y-%m-%d")

        new_df = _download_raw(symbol, start, end)

        if new_df.empty and last_date is None:
            result.status = "no_data"
            result.rows_received = 0
            log.debug("%s — no data returned", symbol)
            return result

        # If incremental data contains a stock split OR a dividend, the cached
        # prices are stale. Re-download the full history so yfinance returns
        # properly adjusted prices everywhere.
        #
        # Audit 2026-08-12 (INT-3): dividends were NOT detected here, and the
        # `Dividends` column was dropped in _download_raw before it could be
        # inspected. Because `auto_adjust=True` back-adjusts for dividends as
        # well as splits, every ex-dividend date left a PERMANENT price
        # discontinuity inside the cached file: bars written before that update
        # kept the old adjustment basis while newly-appended bars used the new
        # one. Measured on 20 dividend payers — 19 drifted >0.5% from a fresh
        # pull (mean 0.79%, worst VZ at 1.76%), with the seam locatable to an
        # exact date (e.g. CSCO +0.374% before 2026-07-06, exact after). Any
        # SMA / ADR% / ATR / RS window spanning a seam mixed two price bases.
        #
        # Detecting dividends re-anchors the same way splits already did, and
        # the existing cache SELF-HEALS: the next dividend for each payer
        # triggers one full re-download, so within ~a quarter every affected
        # ticker is corrected with no bulk operation and no data deletion.
        corp_action = None
        rescaled = None                 # 9.7.1: the cache, on the new price basis
        if last_date is not None and not new_df.empty:
            # Only actions AFTER the last cached bar are new. The refetch
            # overlap above deliberately re-downloads bars already on disk, so
            # without this filter a dividend sitting inside the overlap window
            # would re-trigger the full-history re-anchor on every run until it
            # aged out — turning one 5-year re-download per ex-date into one
            # per day for OHLCV_REFETCH_OVERLAP_DAYS days, across every payer.
            is_new = _bars_after(new_df.index, last_date)
            if len(filled_days):
                # The file's bar for these came without Yahoo's daily one, so
                # a split or dividend on them is new here as well.
                is_new = is_new | _on_days(new_df.index, filled_days)
            unseen = new_df.loc[is_new]
            if ("Stock Splits" in unseen.columns
                    and (unseen["Stock Splits"] != 0).any()):
                corp_action = ("split", unseen.loc[
                    unseen["Stock Splits"] != 0
                ].index.tolist())
            elif ("Dividends" in unseen.columns
                    and (unseen["Dividends"] != 0).any()):
                corp_action = ("dividend", unseen.loc[
                    unseen["Dividends"] != 0
                ].index.tolist())
        # 10.0.2: one that came late, or was taken back. `kept` is the frame the
        # merge below needs anyway, so this costs no second read.
        kept = moved = None
        if corp_action is None and last_date is not None and not new_df.empty:
            kept = _read_or_none(pq)
            moved = _basis_moved(kept, new_df, last_date, filled_days)
            if moved is not None:
                corp_action = ("price basis", [moved.until])
        if corp_action is not None:
            kind, action_dates = corp_action
            if moved is not None:
                log.info(
                    "%s — cached prices up to %s are on another basis (Yahoo's are x%.4g on "
                    "%d day(s)): a late or withdrawn split or dividend, re-downloading full "
                    "history", symbol, moved.until.date(), moved.factor, moved.days,
                )
            else:
                log.info(
                    "%s — %s detected on %s, re-downloading full history "
                    "(re-anchors the adjustment basis)",
                    symbol, kind,
                    ", ".join(str(d.date()) for d in action_dates),
                )
            full_start = (
                datetime.now() - timedelta(days=365 * config.OHLCV_HISTORY_YEARS)
            ).strftime("%Y-%m-%d")
            full_df = _download_raw(symbol, full_start, end)
            cached = _read_or_none(pq)
            lost = _history_lost(cached, full_df)
            if lost is None:
                new_df = full_df
                # Treat as a full pull from here on
                last_date = None
                result.was_incremental = False
            else:
                # 9.7.1 (BUG-9.7.0-01): FULC's split on 2026-12-15 replaced
                # 1,314 days with 2. Keep the cache, moved to the new price
                # basis, and add the new bars to it.
                result.history_kept = True
                result.error_msg = (f"Yahoo sent {lost[1]:,} of the {lost[0]:,} cached days; "
                                    f"the cached history was kept")
                if moved is not None:
                    rescaled = _rescale_until(cached, moved)
                else:
                    ratios = (unseen["Stock Splits"] if "Stock Splits" in unseen.columns
                              else pd.Series(dtype=float))
                    rescaled = _rescale_to(cached, new_df, float(ratios[ratios > 0].prod()))
                if rescaled is None:
                    # No day in common to take the factor from: mixing two
                    # price bases would fake a jump, so nothing is written.
                    result.status = "no_data"
                    log.warning("%s — %s; its %s can't be applied to it, so the new bars "
                                "were not added", symbol, result.error_msg, kind)
                    return result
                log.warning("%s — %s and moved to the new price basis (%s)",
                            symbol, result.error_msg, kind)

        # 9.6.0: nothing dated after the session the update aimed for (after
        # the split/dividend check above, which must see the whole answer).
        new_df, result.future_bars_dropped = _drop_bars_after(symbol, new_df, through)

        # 9.1.0: never write a close at or below zero (incoming bars only).
        new_df, result.nonpositive_bars_refused = _drop_nonpositive_closes(symbol, new_df)

        # Merge with existing cache if incremental
        prior_rows = None
        if last_date is not None and pq.exists():
            old_df = (rescaled if rescaled is not None
                      else kept if kept is not None else pd.read_parquet(pq))
            prior_rows = len(old_df)
            # v8.0.1: before either merge rule below — a null re-send must not
            # displace real cached prices, overwrite requested or not.
            new_df, result.null_bars_refused = _keep_priced_cached_bars(
                symbol, old_df, new_df,
            )
            if not new_df.empty:
                # Audit 2026-08-12 (INT-11): gate the MERGE, not just the log.
                # `keep="last"` meant a bad yfinance response silently
                # overwrote a good cached bar and became load-bearing forever
                # — OHLCV parquets carry no source or fetch-time column, so a
                # cemented bad bar can't be identified or re-fetched
                # afterwards (the persisted CSCO 2026-06-12 anomaly is a live
                # instance). When a re-sent bar disagrees with the cached one
                # by more than PRICE_JUMP_PCT, keep the CACHED bar and warn.
                # Genuine corrections arrive via the split/dividend re-anchor
                # above, which replaces the whole file rather than one bar.
                if overwrite:
                    # Explicit user-initiated repair: the incoming bar wins.
                    # Counted (not just allowed) so the run can report how much
                    # cached data it actually displaced.
                    result.bars_overwritten = int(
                        len(new_df.index.intersection(old_df.index))
                    )
                else:
                    # A filled bar never outvotes Yahoo's own.
                    new_df = _reject_conflicting_bars(
                        symbol, _without_days(old_df, filled_days), new_df)
                combined = pd.concat([old_df, new_df])
                combined = combined[~combined.index.duplicated(keep="last")]
                combined.sort_index(inplace=True)
            else:
                combined = old_df
                result.nothing_new = not result.null_bars_refused
        elif last_date is not None and not pq.exists():
            # The cache existed when we read its last date (top of this fn)
            # but has since vanished — a concurrent rebuild_ticker unlink,
            # antivirus, or a mid-flight failure. Writing only the incremental
            # tail (new_df starts at last_date+1) would truncate the ticker's
            # full history to a few recent bars. Re-pull the full window so the
            # written file always holds complete history, never a slice.
            log.warning(
                "%s — cache disappeared mid-update; re-fetching full history",
                symbol,
            )
            full_start = (
                datetime.now() - timedelta(days=365 * config.OHLCV_HISTORY_YEARS)
            ).strftime("%Y-%m-%d")
            new_df = _download_raw(symbol, full_start, end)
            new_df, result.future_bars_dropped = _drop_bars_after(symbol, new_df, through)
            new_df, refused = _drop_nonpositive_closes(symbol, new_df)
            result.nonpositive_bars_refused = refused
            last_date = None
            result.was_incremental = False
            combined = new_df
        else:
            combined = new_df

        if combined.empty:
            result.status = "no_data"
            return result

        # Drop the corporate-action helper column before persisting so the
        # on-disk schema is exactly what it has always been (audit INT-3).
        combined = combined[[c for c in _STORED_COLUMNS if c in combined.columns]]

        # Never shrink a file (2026-08-29). `prior_rows` is set only on the
        # merge path, where `concat` + dedup cannot produce fewer rows than the
        # frame it started from — so this can only fire if a future change
        # routes a windowed pull into the replace path, which would truncate
        # five years of history to whatever window was requested. The
        # corporate-action re-anchor legitimately rewrites a file and is
        # exempt: it resets `last_date` to None, so `prior_rows` stays None.
        if prior_rows is not None and len(combined) < prior_rows:
            result.status = "error"
            result.error_msg = (
                f"refusing write: merge produced {len(combined)} rows from a "
                f"cached {prior_rows} — would truncate history"
            )
            log.error("%s — %s", symbol, result.error_msg)
            return result

        # Last-bar health, captured here because the merged frame is already in
        # memory — the end-of-run null-bar report costs no extra I/O. Keyed on
        # Close specifically: that is the field every scan reads for the
        # min-price filter, so a null one makes the ticker invisible to the
        # whole funnel regardless of what the other three hold.
        if len(combined):
            result.last_bar_date = _naive_day(combined.index[-1])
            if "Close" in combined.columns:
                result.last_bar_nan = bool(pd.isna(combined["Close"].iloc[-1]))
        result.watched_bars = _watched_bar_states(combined, watch_dates)

        # Validate
        result.anomalies = validate_ticker(symbol, combined)
        if result.anomalies:
            log.info("%s — anomalies: %s", symbol, "; ".join(result.anomalies))

        # Save via the atomic helper so a crash mid-write can't leave
        # half-written parquet that breaks the next load. The rest of
        # the project follows this invariant ("atomic writes everywhere"
        # per the project memory); this call site was the lone holdout.
        config.atomic_write_parquet(combined, pq, engine="pyarrow")
        result.rows_received = len(new_df) if not new_df.empty else 0
        result.status = "ok"
        if len(filled_days):
            got = _priced_days(new_df)
            result.settled_days = [d for d in map(pd.Timestamp, filled_days) if d in got]

    except Exception as exc:
        result.status = "error"
        result.no_answer = isinstance(exc, PriceRequestFailed)
        result.no_connection = bool(getattr(exc, "connection", False))
        result.error_msg = str(exc)
        log.warning("%s — error: %s", symbol, exc)

    return result


# ── Bulk download ──────────────────────────────────────────────────────

def download_all(
    symbols: list[str],
    progress_cb: Optional[Callable[[int, int, ScrapeResult], None]] = None,
) -> ScrapeReport:
    """
    Download OHLCV for every symbol in the list (sequentially with polite
    pauses). Calls progress_cb(done, total, result) after each ticker.

    Returns a ScrapeReport summarising the run.
    """
    report = ScrapeReport(total=len(symbols))
    log.info("Starting bulk download for %d tickers …", len(symbols))

    for i, sym in enumerate(symbols, 1):
        res = download_one(sym)
        report.results.append(res)

        if res.status == "ok":
            report.ok += 1
        elif res.status == "no_data":
            report.no_data += 1
        else:
            report.errors += 1

        if progress_cb:
            progress_cb(i, report.total, res)

        # Log periodic progress
        if i % 100 == 0 or i == report.total:
            log.info(
                "Progress: %d / %d  (ok=%d, no_data=%d, err=%d)",
                i, report.total, report.ok, report.no_data, report.errors,
            )

        # Polite pause
        if i < report.total:
            time.sleep(config.YFINANCE_PAUSE_SEC)

    log.info(report.summary())
    return report


# ── Parallel download primitive (Phase 3 I1) ──────────────────────────

class _RateLimiter:
    """Thread-safe leaky-bucket rate limiter. Enforces a minimum time
    between acquire() calls across all threads so concurrent workers can
    share a global rate cap without tripping yfinance rate limits."""

    def __init__(self, min_interval_sec: float):
        self._min_interval = float(min_interval_sec)
        self._lock = threading.Lock()
        self._next_allowed = 0.0

    def acquire(self) -> None:
        with self._lock:
            now = time.monotonic()
            wait = self._next_allowed - now
            if wait > 0:
                time.sleep(wait)
                now = time.monotonic()
            self._next_allowed = now + self._min_interval


def download_many(
    symbols: list[str],
    *,
    max_workers: int = 6,
    min_interval_sec: Optional[float] = None,
    progress_cb: Optional[Callable[[ScrapeResult], None]] = None,
    stop_flag: Optional[Callable[[], bool]] = None,
    force_start: Optional[date] = None,
    overwrite: bool = False,
    watch_dates=(),
    through: Optional[date] = None,
    ask_again: Optional[dict] = None,
    filled_days: Optional[dict] = None,
) -> list[ScrapeResult]:
    """Download OHLCV for multiple tickers in parallel with a shared rate
    limit. progress_cb is invoked in completion order as each result
    arrives; the returned list is also in completion order.

    ``force_start`` / ``overwrite`` / ``watch_dates`` / ``through`` are
    forwarded verbatim to download_one — see its docstring. All default off,
    so every existing caller keeps the ordinary incremental behaviour.
    ``ask_again`` / ``filled_days`` (10.0.0) are ``{ticker: days}``.

    max_workers threads each call download_one; a shared rate limiter
    enforces ≤ 1 request per min_interval_sec (defaults to
    config.YFINANCE_PAUSE_SEC) across all threads, so total rate matches
    the serial path while network latency overlaps.

    stop_flag is a callable returning True to request cancellation — pending
    futures are cancelled, in-flight downloads are allowed to finish.
    """
    min_interval = (
        min_interval_sec if min_interval_sec is not None
        else config.YFINANCE_PAUSE_SEC
    )
    limiter = _RateLimiter(min_interval)

    def _work(sym: str) -> ScrapeResult:
        if stop_flag and stop_flag():
            return ScrapeResult(symbol=sym, status="stopped")
        limiter.acquire()
        if stop_flag and stop_flag():
            return ScrapeResult(symbol=sym, status="stopped")
        more = {k: v[sym] for k, v in (("ask_again", ask_again), ("filled_days", filled_days))
                if v and v.get(sym)}
        return download_one(sym, force_start=force_start, overwrite=overwrite,
                            watch_dates=watch_dates, through=through, **more)

    results: list[ScrapeResult] = []
    with ThreadPoolExecutor(max_workers=max_workers) as ex:
        futures = {ex.submit(_work, sym): sym for sym in symbols}
        for fut in as_completed(futures):
            try:
                res = fut.result()
            except Exception as exc:
                sym = futures[fut]
                res = ScrapeResult(symbol=sym, status="error", error_msg=str(exc))
            results.append(res)
            if progress_cb:
                progress_cb(res)
            if stop_flag and stop_flag():
                # Cancel any not-yet-started futures; in-flight ones finish
                for f in futures:
                    if not f.done():
                        f.cancel()
                break
    return results


# ── Load cached data ───────────────────────────────────────────────────

def _cache_key(symbol: str) -> tuple[str, int]:
    """Return (symbol, mtime_ns) — cache key that invalidates whenever the
    underlying parquet is rewritten (e.g. by a fresh incremental update)."""
    p = _parquet_path(symbol)
    if not p.exists():
        return (symbol, 0)
    try:
        return (symbol, p.stat().st_mtime_ns)
    except OSError:
        return (symbol, 0)


def _read_scan_frame(p: Path) -> pd.DataFrame:
    """Read one OHLCV parquet in the shape the scanner wants.

    Three audit fixes land here, all in the hottest read path in the app:

    * EFF-5 — project to the five columns the scanner reads. `Stock Splits` is
      stored but never used at scan time; dropping it measured 10.4 ms → 1.9 ms
      per file, i.e. ~155 s → ~28 s of pure I/O across 14.9k tickers.
    * EFF-4 — strip the timezone ONCE, here. Every cached file has a
      `datetimetz America/New_York` index, so the "defensive" tz branch in
      scanner._compute_ticker fired on 100% of tickers and full-copied every
      frame, per timeframe. Handing it a naive index makes that branch dead.
    * EFF-6 — downcast OHLC to float32. Every consumer takes means, ratios or
      comparisons; none needs float64, and this halves the cached footprint.

    Volume stays integral (int64 → int32 would risk overflow on high-volume
    names; float32 would lose exactness on large share counts).
    """
    try:
        df = pd.read_parquet(p, columns=_SCAN_COLUMNS)
    except Exception:
        # pyarrow raises rather than projecting when a requested column is
        # absent, so a file that predates the current writer — or any partial
        # frame — would be swallowed by the caller's except and reported as
        # "corrupt", silently dropping that ticker from every scan. Fall back to
        # the full read and keep whatever OHLCV columns are actually present.
        # Only odd files pay the double read; the 14.9k well-formed ones don't.
        df = pd.read_parquet(p)
        present = [c for c in _SCAN_COLUMNS if c in df.columns]
        if present:
            df = df[present]
    if getattr(df.index, "tz", None) is not None:
        df.index = df.index.tz_localize(None)
    for col in ("Open", "High", "Low", "Close"):
        if col in df.columns and df[col].dtype == "float64":
            df[col] = df[col].astype("float32")
    return df


# Sized above a full US common-stock universe (~12k) plus the reference
# benchmarks + sector ETFs, so a single scan over the whole universe doesn't
# evict entries it will re-read within the same pass.
#
# Audit 2026-08-12 (EFF-6): keyed by SYMBOL, with the mtime stored alongside the
# frame. The old design keyed the lru_cache on (symbol, mtime_ns), which
# guaranteed freshness but meant a re-downloaded ticker ADDED an entry while the
# stale-mtime entry stayed resident — verified at 4 cached frames for one ticker
# after 3 refreshes, and a 1.61 GB ceiling at the 24k cap. Keying by symbol makes
# a refresh REPLACE, so the cap is a true per-ticker bound.
_OHLCV_CACHE_MAX = 24000
_ohlcv_cache: "OrderedDict[str, tuple[int, Optional[pd.DataFrame]]]" = OrderedDict()
_ohlcv_cache_lock = threading.Lock()
_ohlcv_hits = 0
_ohlcv_misses = 0


def _load_ohlcv_cached(key: tuple[str, int]) -> Optional[pd.DataFrame]:
    """Cached parquet read, keyed by symbol and validated against mtime.

    Takes the same ``(symbol, mtime_ns)`` tuple the previous lru_cache version
    did, so existing callers and tests are unaffected.
    """
    global _ohlcv_hits, _ohlcv_misses
    symbol, mtime = key
    with _ohlcv_cache_lock:
        hit = _ohlcv_cache.get(symbol)
        if hit is not None and hit[0] == mtime:
            _ohlcv_cache.move_to_end(symbol)
            _ohlcv_hits += 1
            return hit[1]
    p = _parquet_path(symbol)
    if not p.exists():
        frame = None
    else:
        try:
            frame = _read_scan_frame(p)
        except Exception:
            log.warning("Corrupt parquet for %s — returning None", symbol)
            frame = None
    with _ohlcv_cache_lock:
        _ohlcv_misses += 1
        # Replaces any stale-mtime entry for this symbol instead of adding to it.
        _ohlcv_cache[symbol] = (mtime, frame)
        _ohlcv_cache.move_to_end(symbol)
        while len(_ohlcv_cache) > _OHLCV_CACHE_MAX:
            _ohlcv_cache.popitem(last=False)
    return frame


class OhlcvCacheInfo(NamedTuple):
    """Field-for-field replacement for ``functools._CacheInfo``, in the same
    ORDER as well — callers that unpack positionally must not silently swap
    maxsize and currsize when the lru_cache went away (audit EFF-6)."""
    hits: int
    misses: int
    maxsize: int
    currsize: int


def ohlcv_cache_info() -> OhlcvCacheInfo:
    """Cache statistics, drop-in compatible with the old
    ``_load_ohlcv_cached.cache_info()`` for the diagnostics panel and tests."""
    with _ohlcv_cache_lock:
        return OhlcvCacheInfo(
            _ohlcv_hits, _ohlcv_misses, _OHLCV_CACHE_MAX, len(_ohlcv_cache),
        )


def cached_symbols() -> set[str]:
    """Every symbol with an OHLCV parquet on disk, from ONE directory listing.

    Audit 2026-08-12 (EFF-8): the launch path called
    ``(PARQUET_DIR / f"{s}.parquet").exists()`` once per universe symbol —
    15,948 individual stat calls, repeated a second time in ``_on_update_done``
    — on the GUI thread. A single glob answers the same question with one
    directory enumeration.
    """
    try:
        return {p.stem for p in config.PARQUET_DIR.glob("*.parquet")}
    except OSError as exc:
        log.warning("Could not enumerate %s: %s", config.PARQUET_DIR, exc)
        return set()


def load_ohlcv(symbol: str) -> Optional[pd.DataFrame]:
    """Load cached OHLCV parquet for a symbol. Returns None if not found.

    Phase 3 I11: results are cached across calls and validated by mtime, so
    multi-scan sessions avoid re-reading the same parquet. Callers MUST
    copy() before mutating the returned DataFrame — mutations leak into
    the cache otherwise.

    The returned frame is tz-NAIVE and carries only OHLCV (audit EFF-4 / EFF-5).
    """
    return _load_ohlcv_cached(_cache_key(symbol))


def clear_ohlcv_cache() -> None:
    """Drop every cached OHLCV frame. Call after bulk operations that rewrite
    many parquets, or to release memory."""
    global _ohlcv_hits, _ohlcv_misses
    with _ohlcv_cache_lock:
        _ohlcv_cache.clear()
        _ohlcv_hits = 0
        _ohlcv_misses = 0


def prefetch_ohlcv(
    symbols: list[str],
    *,
    max_workers: int = 4,
    stop_flag: Optional[threading.Event] = None,
    progress_cb: Optional[Callable[[int, int], None]] = None,
) -> int:
    """Warm the load_ohlcv LRU cache for `symbols` on a thread pool (F5).

    A cold first scan is ~85% parquet I/O (~8.7 ms/ticker); pre-loading the
    cache in the background hides that cost. Pure cache warmer — no network,
    no writes, and results are discarded (the lru_cache retains them keyed
    by (symbol, mtime_ns), so a later load_ohlcv is a hit unless the parquet
    was rewritten in between).

    Args:
        symbols: tickers to warm. An empty list is a no-op returning 0.
        max_workers: thread-pool width (parquet reads release the GIL).
        stop_flag: optional threading.Event — checked between submissions
            and again at the start of each worker, so setting it aborts
            promptly (already-loading symbols finish; the rest are skipped).
        progress_cb: optional callable(done, total), invoked in completion
            order as each symbol finishes (warmed, skipped, or failed).
            Called from this (caller's) thread, not the workers.

    Returns:
        Number of symbols actually warmed (parquet existed and loaded
        cleanly). Missing/corrupt parquets and unexpected per-symbol load
        errors are swallowed (debug-logged) and simply not counted.
    """
    if not symbols:
        return 0

    def _warm(sym: str) -> bool:
        if stop_flag is not None and stop_flag.is_set():
            return False
        try:
            return load_ohlcv(sym) is not None
        except Exception as exc:
            log.debug("prefetch_ohlcv: load failed for %s — %s", sym, exc)
            return False

    total = len(symbols)
    warmed = 0
    done = 0
    with ThreadPoolExecutor(max_workers=max_workers) as ex:
        futures = []
        for sym in symbols:
            if stop_flag is not None and stop_flag.is_set():
                break
            futures.append(ex.submit(_warm, sym))
        for fut in as_completed(futures):
            if fut.result():  # _warm never raises
                warmed += 1
            done += 1
            if progress_cb:
                progress_cb(done, total)
    return warmed


# ── OHLCV anomaly report (audit 2026-08-16, F12) ───────────────────────

ANOMALY_COLUMNS = ["ticker", "anomaly", "detected_at", "source"]

# Two independent producers write this file: `validate_ticker` during a
# download run, and the launch-time split sweep for the bad bars it finds while
# classifying split ex-dates. Each replaces only ITS OWN rows, so the one that
# runs second cannot erase the other's findings — the same trap that destroyed
# the cross-source disagreement report before v5.5.1, arriving here the moment
# a second producer existed. Rows written before the column existed are
# attributed to the download validator, which was the only producer then.
ANOMALY_SOURCE_DOWNLOAD = "download"
ANOMALY_SOURCE_SPLIT_SWEEP = "split_sweep"


def anomalies_csv_path() -> Path:
    """scanner_data/ohlcv_anomalies.csv — resolved at call time so test
    fixtures that monkeypatch config.DATA_DIR redirect it too (mirrors
    earnings_history._disagreements_csv_path)."""
    return config.DATA_DIR / config.OHLCV_ANOMALIES_CSV_NAME


def _merge_anomaly_rows(rows: list[dict], source: str) -> int:
    """Replace this ``source``'s rows in the anomaly CSV, keeping every other
    source's. Returns the row count written for ``source``.

    Never raises: a report must not be able to break the run that produced it.
    """
    frames = []
    try:
        path = anomalies_csv_path()
        if path.exists():
            existing = pd.read_csv(path)
            if "source" not in existing.columns:
                existing["source"] = ANOMALY_SOURCE_DOWNLOAD
            existing = existing[existing["source"].astype(str) != source]
            if not existing.empty:
                frames.append(existing.reindex(columns=ANOMALY_COLUMNS))
    except Exception as exc:
        # An unreadable file must not cost the caller its findings — start
        # fresh rather than abandoning the write.
        log.warning("Could not merge existing OHLCV anomaly report: %s", exc)
        frames = []
    if rows:
        frames.append(pd.DataFrame(rows, columns=ANOMALY_COLUMNS))
    if not frames:
        return 0
    try:
        config.atomic_write_csv(
            pd.concat(frames, ignore_index=True), anomalies_csv_path(),
            index=False,
        )
    except Exception as exc:      # a report must never break an update
        log.warning("OHLCV anomaly report write failed: %s", exc)
        return 0
    return len(rows)


def write_anomaly_report(results, *, now=None) -> int:
    """Persist the ``validate_ticker`` findings from a download run.

    Before this, ``ScrapeResult.anomalies`` was populated, logged at INFO and
    then discarded — ``UpdateWorker`` only propagated ``error_tickers`` (hard
    download failures), so the ONE OHLCV integrity check in the project could
    not reach the user, could not be persisted, and could not be trended. That
    is why the store-wide holes in F2 had to be found by ad-hoc probing rather
    than by the tool built to find them.

    One row per (ticker, anomaly). Returns the row count written. The file is
    left ALONE when a run produced no anomalies at all, so a scan that touched
    two tickers can't erase a full sweep's findings — the same trap that
    destroyed the cross-source disagreement report before v5.5.1.
    """
    rows = []
    stamp = (now or datetime.now()).isoformat(timespec="seconds")
    for res in results or []:
        for msg in getattr(res, "anomalies", None) or []:
            rows.append({"ticker": res.symbol, "anomaly": msg,
                         "detected_at": stamp,
                         "source": ANOMALY_SOURCE_DOWNLOAD})
    if not rows:
        log.debug("OHLCV anomaly report: nothing flagged — leaving %s as-is",
                  config.OHLCV_ANOMALIES_CSV_NAME)
        return 0
    written = _merge_anomaly_rows(rows, ANOMALY_SOURCE_DOWNLOAD)
    if not written:
        return 0
    log.warning(
        "%d OHLCV anomal%s across %d ticker(s) — see %s",
        len(rows), "y" if len(rows) == 1 else "ies",
        len({r["ticker"] for r in rows}), config.OHLCV_ANOMALIES_CSV_NAME,
    )
    return len(rows)


def write_split_bad_bar_report(findings, *, now=None) -> int:
    """Persist the ``transient`` seam findings as OHLCV anomalies.

    A ``transient`` finding is a bar (or two) whose price is simply wrong,
    caught because it happens to sit next to a split ex-date and to fake a
    perfect match with the split ratio. Before v6.1.2 those tickers were
    QUARANTINED — dropped from every scan indefinitely — which is both the
    wrong remedy and an invisible one. They belong with the other bad-bar
    findings, where they are reported and not acted on.

    Rewrites only this producer's rows; see ``_merge_anomaly_rows``. Unlike the
    download report an EMPTY result is still written, because the sweep always
    covers the whole store: "nothing transient this launch" is a real finding
    and must clear last launch's rows rather than leave them standing.
    """
    stamp = (now or datetime.now()).isoformat(timespec="seconds")
    rows = [
        {
            "ticker": f.symbol,
            "anomaly": (
                f"bad bar(s) at split ex-date {f.ex_date.date()}: close "
                f"stepped x{f.step:.4g} against a {f.ratio:.6g} split but the "
                f"series level is unchanged (x{f.level_ratio:.4g}) — a print "
                f"error, not an adjustment seam"
            ),
            "detected_at": stamp,
            "source": ANOMALY_SOURCE_SPLIT_SWEEP,
        }
        for f in findings or []
        if getattr(f, "verdict", None) == "transient"
    ]
    _merge_anomaly_rows(rows, ANOMALY_SOURCE_SPLIT_SWEEP)
    if rows:
        log.info(
            "Split sweep: %d transient bad-bar finding(s) across %d ticker(s) "
            "reported to %s (NOT quarantined)",
            len(rows), len({r["ticker"] for r in rows}),
            config.OHLCV_ANOMALIES_CSV_NAME,
        )
    return len(rows)


# ── Parquet schema stamp (Phase 4 R18) ──────────────────────────────────

def stamp_schema_version() -> None:
    """Write the current PARQUET_SCHEMA_VERSION to the sidecar file. Safe
    to call repeatedly — overwrites with the same value."""
    try:
        config.PARQUET_DIR.mkdir(parents=True, exist_ok=True)
        # Audit 2026-08-12 (INT-17): atomic, like every other store in the
        # project. A crash mid-write left a truncated sidecar, which
        # read_schema_version then reports as a version MISMATCH against a
        # cache that is actually fine.
        config.atomic_write_text(
            config.PARQUET_SCHEMA_FILE, str(config.PARQUET_SCHEMA_VERSION),
        )
    except OSError as exc:
        log.debug("Could not write schema version file: %s", exc)


def read_schema_version() -> Optional[int]:
    """Return the schema version stamped in the sidecar, or None if absent
    or unreadable."""
    try:
        raw = config.PARQUET_SCHEMA_FILE.read_text(encoding="utf-8").strip()
        return int(raw)
    except (OSError, ValueError):
        return None


SCHEMA_OK = "ok"            # stamp matches, or there was nothing to stamp
SCHEMA_OLDER = "older"      # cache predates this build
SCHEMA_NEWER = "newer"      # cache was written by a NEWER build — the risky one


def check_schema_version() -> tuple[str, Optional[int], int]:
    """Inspect the parquet cache's schema version.

    Returns ``(status, stamped, expected)`` where status is one of
    ``SCHEMA_OK`` / ``SCHEMA_OLDER`` / ``SCHEMA_NEWER``. Stamps the current
    version if none is recorded (assumes an existing cache matches the current
    code — zero-migration default).

    Audit 2026-08-16 (F11): this used to log a WARNING into
    ``scanner_data/logs/`` and let the app carry on reading, merging and
    WRITING the cache as though nothing were wrong. Returning the verdict lets
    the caller put it in front of the user. The two directions are separated
    because they are not equally dangerous: an OLDER cache is a migration
    question, while a NEWER one means a future build already wrote this cache
    and today's code may not understand its columns — writing to it is how you
    lose the newer data.
    """
    expected = config.PARQUET_SCHEMA_VERSION
    stamped = read_schema_version()
    if stamped is None:
        if config.PARQUET_DIR.exists() and any(config.PARQUET_DIR.glob("*.parquet")):
            log.info("Parquet cache has no schema stamp; treating as v%d.",
                     expected)
        stamp_schema_version()
        return (SCHEMA_OK, None, expected)
    if stamped == expected:
        return (SCHEMA_OK, stamped, expected)
    status = SCHEMA_NEWER if stamped > expected else SCHEMA_OLDER
    log.warning(
        "Parquet cache is schema v%d but this build expects v%d (%s) — "
        "some tickers may need a cache rebuild.", stamped, expected, status,
    )
    return (status, stamped, expected)


# ── Manual ticker-cache rebuild (Phase 4 R9) ────────────────────────────

def restore_rebuild_backups() -> list:
    """10.0.0: put back the price files a rebuild had moved aside when the
    program ended in the middle of it (a restart in the night). The ticker had
    no prices at all then, and its history came back only as far as Yahoo still
    serves it. Where the new file did arrive, the old one goes - unless the new
    one is far shorter (BUG-9.7.0-01) or can't be read. Only for a start: no
    rebuild may be running. Returns the tickers put back."""
    back = []
    folder = config.PARQUET_DIR
    for bak in sorted(folder.glob("*.parquet.rebuild_bak")) if folder.exists() else []:
        p = bak.with_name(bak.name[: -len(".rebuild_bak")])
        try:
            if p.exists():
                old_df, new_df = _read_or_none(bak), _read_or_none(p)
                if old_df is None or (new_df is not None
                                      and _history_lost(old_df, new_df) is None):
                    bak.unlink()
                    continue
            bak.replace(p)
            back.append(p.stem)
        except OSError as exc:
            log.warning("the backup of an interrupted rebuild was left where it is: %s (%s)",
                        bak, exc)
    if back:
        clear_ohlcv_cache()
        log.info("Put back the price files of %d interrupted rebuild(s): %s", len(back),
                 ", ".join(back[:20]))
    return back


def rebuild_ticker(symbol: str, *, through: Optional[date] = None,
                   accept=None) -> ScrapeResult:
    """Re-download a ticker's full price history from scratch. Use when a past
    stock split left cached prices unadjusted, or to recover from a corrupt
    cache for a single ticker. ``through`` is passed to download_one (9.6.0:
    the update's gap repair runs after midnight too).

    Download-then-swap: the existing parquet is moved ASIDE (not deleted) so
    that download_one does a full pull; on success the backup is dropped, and
    on ANY failure the original is restored. This guarantees a failed rebuild
    (network error / rate-limit / no data) never leaves the ticker with NO
    cached history — the previous (delete-then-download) order could.

    9.7.1 (BUG-9.7.0-01): an answer far shorter than the cached history counts
    as a failure too (`_history_lost`). Yahoo serves only the last day or so of
    a ticker that stopped trading or changed its symbol, and that single row
    used to replace years of prices. The result then says ``history_kept``.

    9.7.2: ``accept(old_df, new_df)`` may refuse the new file too (it returns
    why, or None to keep it); the old one is then put back the same way. The
    late-start check keeps a rebuild only when no priced day went missing."""
    p = _parquet_path(symbol)
    bak = None
    if p.exists():
        bak = p.with_suffix(p.suffix + ".rebuild_bak")
        try:
            if bak.exists():
                bak.unlink()
            p.rename(bak)  # move aside so download_one does a FULL pull
            log.info("Moved cached parquet aside for rebuild: %s", symbol)
        except OSError as exc:
            log.warning("Could not move %s aside for rebuild: %s", p, exc)
            bak = None
    # Invalidate LRU entry for this (symbol, mtime) key path
    clear_ohlcv_cache()
    result = download_one(symbol, through=through)

    if bak is not None:
        lost = refused = None
        if result.status == "ok" and p.exists():
            old_df, new_df = _read_or_none(bak), _read_or_none(p)
            lost = _history_lost(old_df, new_df)
            if lost is not None:
                result.status, result.history_kept = "no_data", True
                result.rows_received = 0
                result.error_msg = (f"Yahoo sent {lost[1]:,} of the {lost[0]:,} cached days; "
                                    f"the cached history was kept")
            elif accept is not None and old_df is not None and new_df is not None:
                refused = accept(old_df, new_df)
                if refused:
                    result.status, result.rows_received = "no_data", 0
                    result.error_msg = f"{refused}; the cached file was kept"
        if result.status == "ok" and p.exists():
            # Fresh file written — drop the backup.
            try:
                bak.unlink()
            except OSError:
                pass
        else:
            # Rebuild produced no usable file — restore the original so the
            # ticker isn't left without any cached history.
            try:
                if p.exists():
                    p.unlink()
                bak.rename(p)
                if lost is not None:
                    log.warning("Rebuild of %s: %s", symbol, result.error_msg)
                elif refused:
                    log.info("Rebuild of %s: %s", symbol, result.error_msg)
                else:
                    log.warning(
                        "Rebuild of %s did not produce data (status=%s) — restored "
                        "the prior cache", symbol, result.status,
                    )
                clear_ohlcv_cache()
            except OSError as exc:
                log.error(
                    "Could not restore %s after a failed rebuild: %s", p, exc,
                )
    return result


# ── Split-adjustment seam detection ─────────────────────────────────────
#
# A back-adjusted series is CONTINUOUS across a split ex-date: close[ex] /
# close[ex-1] reflects only that day's ordinary move. When that step instead
# equals the split ratio, the pre-split bars were never adjusted and the file
# carries a raw discontinuity — a false ~-100% move for any window spanning it.
#
# Measured over the cached 5-year window: 2,140 of 2,420 reverse events (88.4%)
# are properly adjusted; 57 events across 55 tickers carry a seam. See
# config.SPLIT_SEAM_SKIP_FILE for why those are a source defect and must not be
# rebuilt.


class SeamFinding(NamedTuple):
    symbol: str
    ex_date: pd.Timestamp
    ratio: float
    step: float
    verdict: str
    # Median close AFTER the event / median close BEFORE it, both excluding the
    # ex-date bar. ~1.0 means the series level never changed, so whatever the
    # adjacent step showed was a transient print, not an adjustment basis.
    level_ratio: float = float("nan")
    # |log(step)| as a multiple of the ticker's own 90th-percentile absolute
    # log return around the event. Small = the step is inside ordinary noise.
    isolation: float = float("nan")


def _seam_verdict(step: float, ratio: float) -> str:
    """Classify one ex-date's price step. ``UNADJUSTED`` when the step tracks
    the split ratio or its inverse, ``adjusted`` when it tracks 1.0,
    ``ambiguous`` when it is near neither.

    Both directions are wrong files (10.0.2, BUG-10.0.1-05). The older prices of
    a 1-for-10 (ratio 0.1) that were never converted step UP x10, the inverse;
    ones converted twice step down x0.1. Up to 10.0.1 only the second kind was
    seen, so a file that had missed its split passed as fine."""
    if not (np.isfinite(step) and np.isfinite(ratio)) or step <= 0 or ratio <= 0:
        return "bad_price"
    tol = np.log(config.SPLIT_SEAM_TOL)
    near_ratio = min(abs(np.log(step / ratio)), abs(np.log(step * ratio))) <= tol
    near_one = abs(np.log(step)) <= tol
    if near_ratio and near_one:
        # The two hypotheses' tolerance bands OVERLAP whenever the ratio sits
        # within SPLIT_SEAM_TOL**2 of 1.0 — i.e. for a 2-for-1 or a 1-for-2,
        # where "stepped by the ratio" and "stepped by an ordinary day's move"
        # are only a factor of two apart. Letting the closer hypothesis win
        # would decide such a call on noise: BDPT stepped x1.43 across a
        # 2-for-1, equally consistent with an unadjusted split and with a
        # routine nano-cap move. Refuse to decide instead — the cost of an
        # "ambiguous" is that a ticker stays scannable, which is the safe
        # direction for an exclusion list.
        return "ambiguous"
    if near_ratio:
        return "UNADJUSTED"
    if near_one:
        return "adjusted"
    return "ambiguous"


def _level_ratio(close: pd.Series, pos: int, n_bars: int) -> float:
    """Median close AFTER the ex-date bar / median close BEFORE it.

    The ex-date bar is excluded from both sides because it can legitimately sit
    on either basis (GTIC's 1-for-100 leaves it on the old one). Medians, not
    means: one absurd print is precisely what this has to survive.

    NaN when either side has no usable bar, which callers treat as "no opinion"
    rather than as evidence.
    """
    lo = close.iloc[max(0, pos - n_bars):pos]
    hi = close.iloc[pos + 1:pos + 1 + n_bars]
    lo = lo[np.isfinite(lo) & (lo > 0)]
    hi = hi[np.isfinite(hi) & (hi > 0)]
    if lo.empty or hi.empty:
        return float("nan")
    before = float(lo.median())
    after = float(hi.median())
    if before <= 0 or after <= 0:
        return float("nan")
    return after / before


def _step_isolation(close: pd.Series, pos: int, step: float,
                    n_bars: int = 30) -> float:
    """``|log(step)|`` as a multiple of the ticker's own 90th-percentile
    absolute log return over the surrounding +/- ``n_bars`` sessions.

    The two bars the step itself spans are removed, so a ticker cannot be
    judged normal on the strength of the very move under test. Returns +inf
    when the neighbourhood is too thin or too flat to give a scale — an
    unmeasurable neighbourhood must not silently spare a seam.
    """
    if not (np.isfinite(step) and step > 0):
        return float("nan")
    seg = close.iloc[max(0, pos - n_bars):pos + n_bars + 1]
    lr = np.log(seg.where(seg > 0)).diff()
    # Drop the returns into the two candidate boundary bars.
    lr = lr.drop(close.index[max(0, pos):min(len(close), pos + 2)],
                 errors="ignore")
    lr = lr[np.isfinite(lr) & (lr != 0)]
    if len(lr) < 5:
        return float("inf")
    scale = float(np.percentile(np.abs(lr), 90))
    if not np.isfinite(scale) or scale <= 0:
        return float("inf")
    return abs(float(np.log(step))) / scale


def _early_seam(close: pd.Series, pos: int, ratio: float):
    """``(step, "UNADJUSTED", level, isolation)`` when the prices change basis a
    few bars BEFORE the ex-date at ``pos``, else None (10.0.2, BUG-10.0.1-05).

    A refresh of the last days only brought those over to the new basis and left
    the older ones: NBIZ's 1-for-4 of 2026-09-22 steps x3.8 on 09-18. More bars
    are looked at than for the ex-date itself, so more is asked of them: a ratio
    no ordinary day reaches, a level that stays, and a step that stands out."""
    if abs(np.log(ratio)) < config.SPLIT_SEAM_WEAK_LOG_RATIO:
        return None
    first = max(0, pos - config.SPLIT_SEAM_EARLY_BARS - 1)
    seg = close.iloc[first:pos].dropna()
    seg = seg[seg > 0]
    tol = np.log(config.SPLIT_SEAM_TOL)
    for (_, a), (ts, b) in zip(seg.iloc[:-1].items(), seg.iloc[1:].items()):
        step = float(b) / float(a)
        if abs(np.log(step * ratio)) > tol:
            continue
        at = close.index.get_loc(ts)
        level = _level_ratio(close, at, config.SPLIT_SEAM_LEVEL_BARS)
        # Twice the room of the step: a price often falls on after a reverse split.
        if not (np.isfinite(level) and abs(np.log(level * ratio)) <= 2 * tol):
            continue
        isolation = _step_isolation(close, at, step)
        if isolation >= config.SPLIT_SEAM_MIN_ISOLATION:
            return step, "UNADJUSTED", level, isolation
    return None


def find_seams_in_frame(symbol: str, df: pd.DataFrame) -> list[SeamFinding]:
    """Seam findings for one already-loaded OHLCV frame.

    Only events that pass ``is_share_split`` are tested: a spinoff's
    distribution factor is not a share ratio, and for factors near 1.0 the
    "stepped by the ratio" and "stepped by 1.0" hypotheses are not separable
    anyway.

    A step that matches the split ratio is NECESSARY but not sufficient for the
    ``UNADJUSTED`` verdict. Two further tests were added in v6.1.2 after a
    full-store audit found the step test alone condemning tickers whose series
    is fine:

    ``transient`` — the level test. A basis change moves the whole series and
    keeps it moved; a bad print moves one bar. HBIA sits flat at $99.01, dips
    to $49.505 for a single zero-volume bar and is back at $99.01 on the
    ex-date, which reads as a textbook x2.0000 match to its 2-for-1. When the
    median level before and after the event agree to within SPLIT_SEAM_TOL the
    finding is reclassified ``transient`` — a bad-bar problem, reported to the
    OHLCV anomaly CSV where the other bad-bar findings live, and not a reason
    to stop scanning the ticker.

    ``ambiguous`` by isolation — for ratios inside SPLIT_SEAM_WEAK_LOG_RATIO
    the step is only a -50% / -67% day, which a nano-cap produces unaided, so
    the step must additionally be an outlier against the ticker's own
    volatility. PPCB, which oscillates 0.010 <-> 0.015, was condemned on a
    x0.36 smaller than its ordinary daily range.
    """
    if df is None or df.empty or "Stock Splits" not in df.columns:
        return []
    if "Close" not in df.columns:
        return []
    close = pd.to_numeric(df["Close"], errors="coerce")
    splits = pd.to_numeric(df["Stock Splits"], errors="coerce").fillna(0.0)
    n = len(df)
    out: list[SeamFinding] = []
    empty = close.isna().to_numpy()

    def _priced(i: int, way: int) -> int:
        """The bar at ``i``, or the nearest one before (-1) or after (+1) it that
        is not empty: the ex-date's own bar often is (EMBJ's 4-for-1 of
        2026-11-16), and the step across it is the one to judge."""
        for k in range(config.SPLIT_SEAM_LEVEL_BARS):
            j = i + way * k
            if 0 <= j < n and not empty[j]:
                return j
        return i

    def _step(a: int, b: int) -> float:
        """Close ratio between bar ``a`` and bar ``b``, or NaN if unusable."""
        if a < 0 or b >= n:
            return float("nan")
        lo, hi = close.iloc[a], close.iloc[b]
        if not np.isfinite(lo) or not np.isfinite(hi) or lo <= 0 or hi <= 0:
            return float("nan")
        return float(hi) / float(lo)

    for pos, (ts, ratio) in enumerate(zip(df.index, splits.to_numpy())):
        if not is_share_split(ratio):
            continue
        if pos == 0:
            continue          # no prior bar to compare against
        r = float(ratio)
        # BOTH boundaries are tested. The adjustment does not always change
        # basis exactly on the stamped ex-date: GTIC's 1-for-100 leaves the
        # ex-date bar on the old basis and steps the session after. Checking
        # only pos-1 -> pos would read that file as cleanly adjusted.
        here = _priced(pos, +1)
        candidates = [_step(_priced(pos - 1, -1), here),
                      _step(here, _priced(here + 1, +1))]
        verdicts = [(_seam_verdict(s, r), s) for s in candidates
                    if np.isfinite(s)]
        if not verdicts:
            out.append(SeamFinding(symbol, ts, r, float("nan"), "bad_price"))
            continue
        for want in ("UNADJUSTED", "adjusted"):
            hit = next((v for v in verdicts if v[0] == want), None)
            if hit is not None:
                verdict, step = hit[0], hit[1]
                break
        else:
            verdict, step = "ambiguous", verdicts[0][1]

        early = None if verdict == "UNADJUSTED" else _early_seam(close, pos, r)
        if early is not None:
            out.append(SeamFinding(symbol, ts, r, *early))
            continue
        level = _level_ratio(close, pos, config.SPLIT_SEAM_LEVEL_BARS)
        isolation = float("nan")
        if verdict == "UNADJUSTED":
            if np.isfinite(level) and level > 0 and (
                    abs(np.log(level)) <= np.log(config.SPLIT_SEAM_TOL)):
                # Same level after the event as before it: no basis changed,
                # one or two bars are simply wrong.
                verdict = "transient"
            else:
                isolation = _step_isolation(close, pos, step)
                weak = abs(np.log(r)) < config.SPLIT_SEAM_WEAK_LOG_RATIO
                if weak and np.isfinite(isolation) and (
                        isolation < config.SPLIT_SEAM_MIN_ISOLATION):
                    # Indistinguishable from an ordinary bad day for THIS
                    # ticker. Refuse to decide — that leaves it scannable,
                    # which is the safe direction for an exclusion list.
                    verdict = "ambiguous"
        out.append(SeamFinding(symbol, ts, r, step, verdict, level, isolation))
    return out


class SplitAnchor(NamedTuple):
    symbol: str
    last_ex_date: pd.Timestamp
    cum_factor: float
    n_events: int


class SplitSweep(NamedTuple):
    seams: list[SeamFinding]
    anchors: list[SplitAnchor]
    scanned: int


def find_split_anchors_in_frame(
    symbol: str, df: pd.DataFrame,
) -> Optional[SplitAnchor]:
    """The momentum anchor for one frame: the most recent qualifying split
    ex-date, plus the cumulative factor across every qualifying event.

    The anchor is the ex-date bar ITSELF, not the bar after it — that bar is
    already quoted on the post-split share basis, so it is the first price a
    "% gain since the split" should measure from.

    Returns None when the ticker has no qualifying event, which is how ~82% of
    the universe stays out of the sidecar entirely.
    """
    if df is None or df.empty or "Stock Splits" not in df.columns:
        return None
    splits = pd.to_numeric(df["Stock Splits"], errors="coerce").fillna(0.0)
    keep = [(ts, float(r)) for ts, r in zip(df.index, splits.to_numpy())
            if is_share_split(r)]
    if not keep:
        return None
    cum = 1.0
    for _, r in keep:
        cum *= r
    return SplitAnchor(symbol, pd.Timestamp(keep[-1][0]), cum, len(keep))


def sweep_split_artifacts(
    symbols: Optional[list[str]] = None,
    *,
    max_workers: int = 16,
) -> SplitSweep:
    """ONE pass over the cache producing both split artifacts.

    Reads only Close and Stock Splits per file. Deliberately combined: the seam
    audit and the anchor sidecar need the same two columns from the same 14.6k
    files, and that sweep measured ~50 s — doing it twice would double the cost
    of the launch hook for no benefit.
    """
    if symbols is None:
        symbols = sorted(cached_symbols())

    def _one(sym: str):
        p = _parquet_path(sym)
        if not p.exists():
            return ([], None)
        try:
            df = pd.read_parquet(p, columns=["Close", "Stock Splits"])
        except Exception:
            return ([], None)
        if df.empty:
            return ([], None)
        if getattr(df.index, "tz", None) is not None:
            df.index = df.index.tz_localize(None)
        df = df.sort_index()
        return (find_seams_in_frame(sym, df),
                find_split_anchors_in_frame(sym, df))

    seams: list[SeamFinding] = []
    anchors: list[SplitAnchor] = []
    scanned = 0
    with ThreadPoolExecutor(max_workers=max(1, int(max_workers))) as ex:
        for found, anchor in ex.map(_one, symbols):
            scanned += 1
            seams.extend(found)
            if anchor is not None:
                anchors.append(anchor)
    return SplitSweep(seams, anchors, scanned)


def find_adjustment_seams(
    symbols: Optional[list[str]] = None,
    *,
    max_workers: int = 16,
) -> list[SeamFinding]:
    """Seam findings only. Prefer ``sweep_split_artifacts`` when the anchors
    are wanted too, so the cache is read once rather than twice."""
    return sweep_split_artifacts(symbols, max_workers=max_workers).seams


def rebuild_split_seam_skip(
    symbols: Optional[list[str]] = None,
    *,
    findings: Optional[list[SeamFinding]] = None,
) -> tuple[int, int]:
    """Regenerate ``config.SPLIT_SEAM_SKIP_FILE`` from the cache.

    Returns ``(tickers_written, events_found)``. Written one ticker per line
    with a header comment; the file is GENERATED, so it is safe to delete and
    is rewritten wholesale rather than merged.

    ``findings`` lets a caller that already swept the cache
    (``sweep_split_artifacts``) hand the results in rather than paying for a
    second full pass.
    """
    if findings is None:
        findings = find_adjustment_seams(symbols)
    bad = [f for f in findings if f.verdict == "UNADJUSTED"]
    # Newest seam per ticker: a scan only has to care about the most recent
    # one, because any older seam is further from the window still.
    newest: dict[str, pd.Timestamp] = {}
    for f in bad:
        cur = newest.get(f.symbol)
        if cur is None or f.ex_date > cur:
            newest[f.symbol] = f.ex_date
    tickers = sorted(newest)

    lines = [
        "# GENERATED by data_engine.rebuild_split_seam_skip() — do not hand-edit.",
        "# Tickers whose cached price series is discontinuous at a split ex-date.",
        "# A rebuild helps when the older prices were never converted (they step by",
        "# the inverse of the split ratio). A ticker that is still listed after one",
        "# is wrong at the source: DO NOT REBUILD it again.",
        "# Excluded at scan time only; downloads keep refreshing them.",
        "# TICKER<TAB>newest seam ex-date. The scan drops a ticker only when",
        "# that date can actually reach the window it is scanning.",
        "# events=" + str(len(bad)) + "  tickers=" + str(len(tickers)),
    ]
    lines.extend(f"{t}\t{newest[t].date().isoformat()}" for t in tickers)
    try:
        config.SPLIT_SEAM_SKIP_FILE.parent.mkdir(parents=True, exist_ok=True)
        # Atomic: the scan path reads this file, and the rebuild runs on a
        # background thread at launch, so a torn read is otherwise reachable.
        config.atomic_write_text(
            config.SPLIT_SEAM_SKIP_FILE, "\n".join(lines) + "\n")
    except OSError as exc:
        log.error("Could not write %s: %s", config.SPLIT_SEAM_SKIP_FILE, exc)
        return (0, len(bad))

    log.info("split-seam skip list rebuilt: %d ticker(s), %d event(s)",
             len(tickers), len(bad))
    return (len(tickers), len(bad))


def load_split_seam_quarantine() -> dict[str, Optional[pd.Timestamp]]:
    """``{ticker -> newest seam ex-date}``, or ``{ticker -> None}`` for a line
    that carries no date.

    Empty when the file is absent, so a store that has never run the builder
    simply scans everything. ``None`` means "undated, therefore always in
    force": it is what a pre-6.1.2 file or a hand-written line yields, and the
    scan-time check treats it as unconditionally quarantined rather than
    guessing a date it does not have.
    """
    path = config.SPLIT_SEAM_SKIP_FILE
    if not path.exists():
        return {}
    try:
        text = path.read_text(encoding="utf-8")
    except OSError as exc:
        log.warning("Could not read %s: %s", path, exc)
        return {}
    out: dict[str, Optional[pd.Timestamp]] = {}

    def _add(tok: str, when: Optional[str]) -> None:
        tok = tok.strip().upper()
        if not tok:
            return
        stamp: Optional[pd.Timestamp] = None
        if when:
            try:
                stamp = pd.Timestamp(when.strip())
            except (ValueError, TypeError):
                stamp = None
        prev = out.get(tok, "missing")
        # An undated entry wins: it is the broader claim, so a file mixing the
        # two formats quarantines unconditionally rather than half-way.
        if prev == "missing":
            out[tok] = stamp
        elif prev is not None and stamp is None:
            out[tok] = None
        elif prev is not None and stamp is not None and stamp > prev:
            out[tok] = stamp

    for raw in text.splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        if "\t" in line:
            tok, _, when = line.partition("\t")
            _add(tok, when)
            continue
        # tolerate a comma-separated line, matching blacklist.txt's shape
        for tok in line.split(","):
            _add(tok, None)
    return out


def load_split_seam_skip() -> frozenset[str]:
    """Quarantined tickers, dates discarded. Kept for callers that only need
    the membership test."""
    return frozenset(load_split_seam_quarantine())


# ── Split anchor sidecar ────────────────────────────────────────────────
#
# The scan path CANNOT read `Stock Splits` itself: `_read_scan_frame` projects
# to five columns precisely because carrying the sixth measured 10.4 ms → 1.9 ms
# per file, i.e. ~155 s → ~28 s across the universe (EFF-5). Re-widening that
# read to find split dates would hand back the entire saving on every scan.
#
# So the dates are precomputed ONCE per launch into a small parquet — ~2.7k
# rows, one per ticker that actually has a split — and the scan path does a
# dict lookup instead of a wider read.

_ANCHOR_COLUMNS = ["ticker", "last_ex_date", "cum_factor", "n_events"]


def write_split_anchors(anchors: list[SplitAnchor]) -> int:
    """Persist the anchor sidecar. Returns the row count written."""
    df = pd.DataFrame(
        [(a.symbol, a.last_ex_date, a.cum_factor, a.n_events)
         for a in anchors],
        columns=_ANCHOR_COLUMNS,
    )
    if not df.empty:
        df = df.sort_values("ticker").reset_index(drop=True)
    try:
        config.SPLIT_ANCHORS_PARQUET.parent.mkdir(parents=True, exist_ok=True)
        config.atomic_write_parquet(
            df, config.SPLIT_ANCHORS_PARQUET, engine="pyarrow")
    except Exception as exc:
        log.error("Could not write %s: %s", config.SPLIT_ANCHORS_PARQUET, exc)
        return 0
    return len(df)


def load_split_anchors() -> dict[str, pd.Timestamp]:
    """``{ticker: last qualifying split ex-date}``.

    Empty when the sidecar is absent — a store that has never run the launch
    hook simply gets the un-anchored columns, which is the documented fallback
    rather than an error.
    """
    path = config.SPLIT_ANCHORS_PARQUET
    if not path.exists():
        return {}
    try:
        df = pd.read_parquet(path, columns=["ticker", "last_ex_date"])
    except Exception as exc:
        log.warning("Could not read %s: %s", path, exc)
        return {}
    if df.empty:
        return {}
    dates = pd.to_datetime(df["last_ex_date"], errors="coerce")
    if getattr(dates.dtype, "tz", None) is not None:
        dates = dates.dt.tz_localize(None)
    out: dict[str, pd.Timestamp] = {}
    for t, d in zip(df["ticker"].astype(str), dates):
        if pd.notna(d):
            out[t.upper()] = pd.Timestamp(d)
    return out


def split_event_dates(symbol: str, *, share_splits_only: bool = False) -> tuple:
    """Every corporate-action date in the ticker's cached OHLCV `Stock Splits`
    column, oldest first (no file / no column / none: empty).

    v9.0.0 (Phase 5): the estimate-revision split guard takes EVERY event
    (`share_splits_only=False`) — 3-for-2 splits and distributions included,
    which `is_share_split` deliberately rejects for the momentum anchor.
    Finviz restates per-share estimates for any split it recognises, so the
    guard must err toward N/A, the opposite of the anchor's safe direction.
    Reads only that one column.
    """
    p = _parquet_path(symbol)
    if not p.exists():
        return ()
    try:
        df = pd.read_parquet(p, columns=["Stock Splits"])
    except Exception:
        return ()
    if df.empty:
        return ()
    idx = pd.DatetimeIndex(df.index)
    if idx.tz is not None:
        idx = idx.tz_localize(None)
    splits = pd.to_numeric(df["Stock Splits"], errors="coerce").fillna(0.0).to_numpy()
    keep = (lambda r: is_share_split(r)) if share_splits_only else (
        lambda r: np.isfinite(r) and r > 0.0 and r != 1.0)
    return tuple(sorted(pd.Timestamp(ts).normalize()
                        for ts, r in zip(idx, splits) if keep(float(r))))


def split_event_ratios(symbol: str) -> tuple:
    """Every corporate action in the ticker's cached OHLCV `Stock Splits`
    column as ``(normalized date, ratio)``, oldest first (9.4.0: the
    estimate-revision split basis tells forward share splits from the rest).
    Same events as `split_event_dates` (any ratio > 0 other than 1)."""
    p = _parquet_path(symbol)
    if not p.exists():
        return ()
    try:
        df = pd.read_parquet(p, columns=["Stock Splits"])
    except Exception:
        return ()
    if df.empty:
        return ()
    idx = pd.DatetimeIndex(df.index)
    if idx.tz is not None:
        idx = idx.tz_localize(None)
    splits = pd.to_numeric(df["Stock Splits"], errors="coerce").fillna(0.0).to_numpy()
    return tuple(sorted((pd.Timestamp(ts).normalize(), float(r))
                        for ts, r in zip(idx, splits)
                        if np.isfinite(r) and r > 0.0 and r != 1.0))


def rebuild_split_artifacts(
    symbols: Optional[list[str]] = None,
) -> dict:
    """Rebuild BOTH split artifacts from one sweep of the cache.

    This is the launch hook's entry point. Returns a summary dict for logging.
    Full rebuild rather than incremental: the sweep is seconds, it runs once per
    launch, and an incremental path would need a staleness story for every
    interrupted run.
    """
    t0 = time.time()
    sweep = sweep_split_artifacts(symbols)
    tickers, events = rebuild_split_seam_skip(symbols, findings=sweep.seams)
    rows = write_split_anchors(sweep.anchors)
    # Bad bars found en route go to the anomaly report, not the skip list.
    transient = write_split_bad_bar_report(sweep.seams)
    elapsed = time.time() - t0
    summary = {
        "scanned": sweep.scanned,
        "anchors": rows,
        "seam_tickers": tickers,
        "seam_events": events,
        "transient_events": transient,
        "elapsed_sec": round(elapsed, 1),
    }
    log.info(
        "Split artifacts rebuilt: %d file(s) swept, %d anchor(s), "
        "%d seam ticker(s)/%d event(s), %d transient bad-bar event(s), %.1fs",
        sweep.scanned, rows, tickers, events, transient, elapsed,
    )
    return summary
