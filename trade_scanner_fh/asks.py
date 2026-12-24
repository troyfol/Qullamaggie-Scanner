"""When to ask a source again for a ticker it had nothing for (10.0.0) - Qt-free.

One "empty" answer used to put a ticker on that source's skip list for at least
90 days. That is right for a fund or a shell, and wrong for a company that was
listed last month or reported last week: of 11 such tickers asked by hand on
2026-12-23, four had results at Finviz by then.

So an empty answer is only noted here, and the ticker is asked again after 1,
3, 7 and 14 days, as long as there is a reason to expect something
(`hopeful`: a calendar has a report date near today, or its price history
started in the last months). After `config.ASK_AGAIN_TIMES` empty answers, or
without such a reason, it goes to the skip list as before.

    source_asks.json     {source: {ticker: [empty answers, last asked]}}
"""
from __future__ import annotations

import json
import logging
import threading
from datetime import date, timedelta
from pathlib import Path
from typing import Iterable, Optional

import pandas as pd

from . import config

log = logging.getLogger("scanner.asks")

_lock = threading.RLock()
_dates_key: Optional[tuple] = None
_dated: frozenset = frozenset()


def path() -> Path:
    return config.DATA_DIR / config.SOURCE_ASKS_FILE


def load() -> dict:
    try:
        raw = json.loads(path().read_text(encoding="utf-8"))
    except FileNotFoundError:
        return {}
    except (OSError, ValueError) as exc:
        log.warning("%s unreadable, starting a new one: %s", path().name, exc)
        return {}
    out: dict = {}
    for source, entries in (raw.items() if isinstance(raw, dict) else ()):
        for sym, v in (entries.items() if isinstance(entries, dict) else ()):
            try:
                n, day = int(v[0]), date.fromisoformat(v[1])
            except (TypeError, ValueError, IndexError, KeyError):
                continue
            out.setdefault(source, {})[str(sym)] = [n, day.isoformat()]
    return out


def _save(data: dict) -> None:
    oldest = (date.today() - timedelta(days=config.SKIP_RECHECK_DAYS)).isoformat()
    keep = {s: {t: v for t, v in sorted(e.items()) if v[1] >= oldest} for s, e in data.items()}
    try:
        config.atomic_write_text(path(), json.dumps(keep, separators=(",", ":")) + "\n")
    except OSError as exc:
        log.warning("%s not written: %s", path().name, exc)


def wait_days(n: int) -> int:
    """Days to wait after the n-th empty answer in a row."""
    steps = config.ASK_AGAIN_DAYS
    return steps[min(max(1, n), len(steps)) - 1]


def empty_answer(source: str, ticker: str, *, today: Optional[date] = None) -> bool:
    """Note that `source` had nothing for `ticker`. True: it now belongs on the
    source's skip list; False: ask it again (`waiting` says when)."""
    day = today or date.today()
    with _lock:
        data = load()
        entries = data.setdefault(source, {})
        n, last = entries.get(ticker, [0, ""])
        if last != day.isoformat():            # asked twice in one day counts once
            n += 1
        settled = n >= config.ASK_AGAIN_TIMES or not hopeful(ticker, today=day)
        if settled:
            entries.pop(ticker, None)
        else:
            entries[ticker] = [n, day.isoformat()]
        _save(data)
    return settled


def answered(source: str, tickers: Iterable[str]) -> None:
    """The source has data for these now: their count starts over."""
    with _lock:
        data = load()
        entries = data.get(source) or {}
        gone = [t for t in tickers if t in entries]
        if gone:
            for t in gone:
                entries.pop(t)
            _save(data)


def waiting(source: str, *, today: Optional[date] = None) -> set:
    """Tickers it is too early to ask `source` about again."""
    day = today or date.today()
    return {t for t, (n, last) in (load().get(source) or {}).items()
            if date.fromisoformat(last) + timedelta(days=wait_days(n)) > day}


def asked_before(source: str) -> set:
    """Tickers this source had nothing for at least once, and that are not on
    its skip list."""
    return set(load().get(source) or {})


# ── Is there a reason to expect something? ─────────────────────────────

def hopeful(ticker: str, *, today: Optional[date] = None) -> bool:
    day = pd.Timestamp(today or date.today())
    try:
        return ticker in _with_a_date(day) or _new_listing(ticker, day)
    except Exception as exc:                              # noqa: BLE001
        log.debug("hopeful(%s): %s", ticker, exc)
        return False


def _with_a_date(day: pd.Timestamp) -> frozenset:
    """Tickers a calendar has a report date for, not long ago or soon."""
    global _dates_key, _dated
    from . import earnings_cache as ec
    p = config.earnings_source_parquet()
    try:
        key = (str(p), p.stat().st_mtime_ns, day)
    except OSError:
        return frozenset()
    if key != _dates_key:
        df = ec.load_source_dates()
        if df is None:
            return frozenset()
        near = pd.Series(False, index=df.index)
        for col in ("last_earnings", "next_earnings"):
            if col in df.columns:
                near |= df[col].between(day - pd.Timedelta(days=config.ASK_AGAIN_REPORT_DAYS),
                                        day + pd.Timedelta(days=config.ASK_AGAIN_REPORT_DAYS))
        _dates_key, _dated = key, frozenset(df.loc[near, "ticker"].astype(str))
    return _dated


def _new_listing(ticker: str, day: pd.Timestamp) -> bool:
    from .data_engine import _footer_span, _parquet_path
    p = _parquet_path(ticker)
    span = _footer_span(p) if p.exists() else None
    return (span is not None and span[0] >= day - pd.Timedelta(days=config.ASK_AGAIN_NEW_DAYS)
            and span[1] >= day - pd.Timedelta(days=10))
