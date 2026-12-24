"""Prices for days Yahoo's daily history came back without (10.0.0) - Qt-free.

Yahoo's daily history sometimes has no prices for a session for hours or days
(2026-12-22: 6,115 of 6,229 liquid tickers), while two other Yahoo services
do. Both were compared with settled daily bars on 2026-12-23:

* the quote service (200 tickers a request) for the NEWEST session: 40 of 40
  equal to the daily bar;
* the hourly bars for an OLDER day: 60 of 60 available, close within 0.04%
  (median) / 0.22% (90th percentile), volume 4-8% low.

What is filled is remembered (`price_fills.json`, `{day: {ticker: source}}`):
the update asks for those days again until Yahoo's own daily bar has a price,
and that one then replaces the filled one (`data_engine.download_one`,
``filled_days``). After PRICE_FILL_KEEP_DAYS the filled bar stays for good.

Only a bar that is already in the file, without a price, is ever filled: the
daily request that wrote it has also brought that day's split or dividend.
"""
from __future__ import annotations

import json
import logging
import threading
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Callable, Iterable, Optional
from zoneinfo import ZoneInfo

import pandas as pd

from . import config

log = logging.getLogger("scanner.price_fill")
_ET = ZoneInfo("America/New_York")
_PRICES = ("Open", "High", "Low", "Close")
_ledger_lock = threading.Lock()


# ── What was filled ────────────────────────────────────────────────────

def ledger_path() -> Path:
    return config.DATA_DIR / config.PRICE_FILLS_FILE


def load_ledger() -> dict:
    """`{"filled": {day: {ticker: source}}, "tried": {day: {ticker: n}}}`."""
    out: dict = {"filled": {}, "tried": {}}
    try:
        raw = json.loads(ledger_path().read_text(encoding="utf-8"))
    except FileNotFoundError:
        return out
    except (OSError, ValueError) as exc:
        log.warning("%s unreadable, starting a new one: %s", ledger_path().name, exc)
        return out
    for part in out:
        for day, tickers in (raw.get(part) or {}).items() if isinstance(raw, dict) else ():
            try:
                date.fromisoformat(day)
            except (TypeError, ValueError):
                continue
            if isinstance(tickers, dict) and tickers:
                out[part][day] = {str(t): v for t, v in tickers.items()}
    return out


def _save(ledger: dict) -> None:
    ages = {"filled": config.PRICE_FILL_KEEP_DAYS, "tried": config.PRICE_EMPTY_LOOKBACK_DAYS + 5}
    keep = {part: {d: t for d, t in sorted(days.items())
                   if t and d >= (date.today() - timedelta(days=ages[part])).isoformat()}
            for part, days in ledger.items()}
    try:
        config.atomic_write_text(ledger_path(), json.dumps(keep, indent=1) + "\n")
    except OSError as exc:
        log.warning("%s not written: %s", ledger_path().name, exc)


def update_ledger(*, filled: Iterable = (), settled: Iterable = (), tried: Iterable = ()) -> None:
    """`filled`: (ticker, day, source); `settled` / `tried`: (ticker, day)."""
    filled, settled, tried = list(filled), list(settled), list(tried)
    if not (filled or settled or tried):
        return
    with _ledger_lock:
        led = load_ledger()
        for sym, day in settled:
            for part in ("filled", "tried"):
                led[part].get(_iso(day), {}).pop(sym, None)
        for sym, day in tried:
            n = led["tried"].setdefault(_iso(day), {})
            n[sym] = int(n.get(sym, 0) or 0) + 1
        for sym, day, source in filled:
            led["filled"].setdefault(_iso(day), {})[sym] = source
            led["tried"].get(_iso(day), {}).pop(sym, None)
        _save(led)


def _iso(day) -> str:
    return pd.Timestamp(day).date().isoformat()


def filled_days(ledger: Optional[dict] = None) -> dict:
    """`{ticker: [day, ...]}` of the filled bars still waiting for Yahoo's own."""
    led = load_ledger() if ledger is None else ledger
    out: dict = {}
    for day, tickers in led["filled"].items():
        for sym in tickers:
            out.setdefault(sym, []).append(pd.Timestamp(day))
    return out


# ── Finding and writing the bars ───────────────────────────────────────

def _days_of(index) -> pd.DatetimeIndex:
    idx = pd.DatetimeIndex(index)
    return (idx.tz_localize(None) if idx.tz is not None else idx).normalize()


def empty_days(symbol: str, *, since) -> list:
    """The days from `since` on for which the cached file has a bar without a
    price, reading its Close column only."""
    from .data_engine import _parquet_path
    try:
        df = pd.read_parquet(_parquet_path(symbol), columns=["Close"])
    except Exception as exc:                              # noqa: BLE001
        log.debug("%s: empty days not read - %s", symbol, exc)
        return []
    days = _days_of(df.index)
    hit = df["Close"].isna().to_numpy() & (days >= pd.Timestamp(since)).astype(bool)
    return list(days[hit])


def write_bars(symbol: str, bars: dict) -> list:
    """Put `{day: {"Open", "High", "Low", "Close", "Volume"}}` into bars of the
    cached file that have no price. A priced bar is never touched, and no row
    is added. Returns the days written."""
    from .data_engine import _parquet_path
    path = _parquet_path(symbol)
    try:
        df = pd.read_parquet(path)
    except Exception as exc:                              # noqa: BLE001
        log.warning("%s: not filled, its file can't be read - %s", symbol, exc)
        return []
    days = _days_of(df.index)
    done = []
    for day, bar in bars.items():
        want = pd.Timestamp(day).normalize()
        at = (days == want).nonzero()[0]
        if len(at) != 1 or not pd.isna(df["Close"].iloc[at[0]]) or not _sane(bar):
            continue
        for col in _PRICES:
            df.iloc[at[0], df.columns.get_loc(col)] = float(bar[col])
        if "Volume" in df.columns:
            have = pd.to_numeric(df["Volume"], errors="coerce").iloc[at[0]]
            new = float(bar.get("Volume") or 0)
            if pd.isna(have) or new > float(have):        # volume is only revised up
                df.iloc[at[0], df.columns.get_loc("Volume")] = (
                    int(new) if pd.api.types.is_integer_dtype(df["Volume"]) else new)
        done.append(want)
    if done:
        config.atomic_write_parquet(df, path, engine="pyarrow")
    return done


def _sane(bar: dict) -> bool:
    try:
        o, h, l, c = (float(bar[k]) for k in _PRICES)
    except (KeyError, TypeError, ValueError):
        return False
    if not all(x == x and 0 < x < float("inf") for x in (o, h, l, c)):
        return False
    slack = h * config.OHLC_INVARIANT_TOL_PCT / 100.0
    return l <= min(o, c) + slack and h >= max(o, c) - slack


# ── The newest session, from the quote service ─────────────────────────

def _quote_page(symbols: list) -> list:
    """One quote-service answer. Raises when the request fails."""
    from yfinance.data import YfData
    data = YfData().get_raw_json(
        "https://query1.finance.yahoo.com/v7/finance/quote?",
        params={"symbols": ",".join(symbols), "formatted": "false"})
    return list(((data or {}).get("quoteResponse") or {}).get("result") or [])


def quote_bar(q: dict, day) -> Optional[dict]:
    """The session's bar out of one quote, or None: the quote must be of that
    session, after its close, with all prices."""
    try:
        at = datetime.fromtimestamp(int(q["regularMarketTime"]), _ET)
    except (KeyError, TypeError, ValueError, OSError):
        return None
    if at.date() != pd.Timestamp(day).date() or q.get("marketState") == "REGULAR":
        return None
    bar = {"Open": q.get("regularMarketOpen"), "High": q.get("regularMarketDayHigh"),
           "Low": q.get("regularMarketDayLow"), "Close": q.get("regularMarketPrice"),
           "Volume": q.get("regularMarketVolume")}
    return bar if _sane(bar) else None


def fill_from_quotes(symbols: Iterable[str], day, *, pause: Callable[[float], bool],
                     progress: Optional[Callable[[int, int], None]] = None) -> dict:
    """Fill `day`'s empty bars, `config.PRICE_QUOTE_BATCH` tickers a request.
    Returns `{ticker: bar}` of what was written."""
    todo = list(dict.fromkeys(symbols))
    size = max(1, int(config.PRICE_QUOTE_BATCH))
    done: dict = {}
    fails = 0
    for i in range(0, len(todo), size):
        part = todo[i:i + size]
        for attempt in (1, 2):
            try:
                answer = _quote_page(part)
                fails = 0
                break
            except Exception as exc:                      # noqa: BLE001
                log.warning("quote service: request %d failed (%s: %s)", i // size + 1,
                            type(exc).__name__, exc)
                answer = []
                fails += 1
                if attempt == 1 and pause(5.0):
                    break
        for q in answer:
            sym = str(q.get("symbol") or "").upper()
            bar = quote_bar(q, day) if sym in part else None
            if bar and write_bars(sym, {day: bar}):
                done[sym] = bar
        if progress:
            progress(min(i + size, len(todo)), len(todo))
        if fails >= 4 or pause(config.YFINANCE_PAUSE_SEC):    # two batches failed twice
            break
    update_ledger(filled=[(s, day, "quote") for s in done])
    return done


# ── Older days, from the hourly bars ───────────────────────────────────

def _hourly(symbol: str, start: date, end: date) -> pd.DataFrame:
    """Regular-session hourly bars (split-adjusted). Raises when the request
    fails; empty when Yahoo has none."""
    from .data_engine import ask_yahoo
    return ask_yahoo(symbol, start.isoformat(), end.isoformat(), interval="60m",
                     auto_adjust=False, prepost=False)


def daily_from_hourly(hourly: pd.DataFrame) -> pd.DataFrame:
    """One row a session: first open, highest high, lowest low, last close,
    summed volume."""
    if hourly is None or hourly.empty:
        return pd.DataFrame(columns=[*_PRICES, "Volume"])
    df = hourly.dropna(subset=["Close"])
    idx = pd.DatetimeIndex(df.index)
    idx = idx.tz_convert(_ET) if idx.tz is not None else idx
    days = idx.tz_localize(None).normalize()
    return df.groupby(days).agg(Open=("Open", "first"), High=("High", "max"), Low=("Low", "min"),
                                Close=("Close", "last"), Volume=("Volume", "sum"),
                                bars=("Close", "size"))


def bars_on_cached_basis(daily: pd.DataFrame, cached: pd.DataFrame, days: Iterable) -> dict:
    """The wanted `days` of `daily`, moved to the price basis of the cached
    file (which is adjusted for later dividends too). The factor comes from
    the days both have a close for; without one, or when those days disagree
    by more than PRICE_FILL_MAX_SPREAD_PCT, nothing is returned."""
    if daily.empty:
        return {}
    close = pd.Series(pd.to_numeric(cached["Close"], errors="coerce").to_numpy(),
                      index=_days_of(cached.index))
    close = close[~close.index.duplicated(keep="last")]
    both = pd.concat([close.rename("have"), daily["Close"].rename("hour")], axis=1,
                     join="inner").dropna()
    both = both[(both["have"] > 0) & (both["hour"] > 0)]
    if both.empty:
        return {}
    ratio = both["have"] / both["hour"]
    if (ratio.max() / ratio.min() - 1.0) * 100.0 > config.PRICE_FILL_MAX_SPREAD_PCT:
        return {}
    factor = float(ratio.median())
    out = {}
    for day in days:
        want = pd.Timestamp(day).normalize()
        if want not in daily.index:
            continue
        row = daily.loc[want]
        out[want] = {**{c: float(row[c]) * factor for c in _PRICES}, "Volume": float(row["Volume"])}
    return out


def fill_from_hourly(symbol: str, days: Iterable) -> list:
    """Fill `days` of one ticker from its hourly bars. Returns the days that
    were written; raises when the request fails."""
    from .data_engine import _parquet_path
    want = sorted(pd.Timestamp(d).normalize() for d in days)
    if not want:
        return []
    start = (want[0] - timedelta(days=config.PRICE_FILL_COMPARE_DAYS)).date()
    end = (want[-1] + timedelta(days=config.PRICE_FILL_COMPARE_DAYS)).date()
    daily = daily_from_hourly(_hourly(symbol, start, end))
    done = []
    if not daily.empty:
        cached = pd.read_parquet(_parquet_path(symbol), columns=["Close"])
        done = write_bars(symbol, bars_on_cached_basis(daily, cached, want))
    left = [d for d in want if d not in done]
    update_ledger(filled=[(symbol, d, "hourly") for d in done], tried=[(symbol, d) for d in left])
    return done
