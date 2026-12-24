"""When to ask a source again for a ticker it had nothing for (10.0.0) - Qt-free.

One "empty" answer used to put a ticker on that source's skip list for at least
90 days. That is right for a fund or a shell, and wrong for a company that was
listed last month or reported last week: of 11 such tickers asked by hand on
2026-12-23, four had results at Finviz by then.

So an empty answer is only noted here, and the ticker is asked again after 1,
3, 7 and 14 days, as long as there is a reason to expect something
(`hopeful`: a calendar has a report date near today, or its price history
started in the last months). After `config.ASK_AGAIN_TIMES` empty answers, or
without such a reason, it goes to the skip list as before - unless it has
reported lately according to any source (`reporting`): such a company is never
skip-listed, only asked less often. On 2026-12-23 zacks.com served empty tables
for 63 of 119 companies, Nike and Costco among them, in the middle of an update
of its own.

The other file is about answers that never came: a ticker a source was not
reached for (blocked, timed out, the run ended before it) is owed one, and is
asked first the next time (`ask_list`). Without that, a quarter Finviz had in
the meantime was no longer "due", and Zacks never got asked for it again.

    source_asks.json     {source: {ticker: [empty answers, last asked]}}
    source_owed.json     {source: {ticker: owed since}}
"""
from __future__ import annotations

import json
import logging
import threading
from datetime import date, timedelta
from pathlib import Path
from typing import Iterable, Optional

import pandas as pd

from . import config, refresh_state

log = logging.getLogger("scanner.asks")

_lock = threading.RLock()
_dates_key: Optional[tuple] = None
_dated: frozenset = frozenset()
_history_key: Optional[tuple] = None
_reporters: dict = {}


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
    return bool(settle(source, [ticker], today=today))


def settle(source: str, tickers: Iterable[str], *, today: Optional[date] = None) -> set:
    """`empty_answer` for many: those that now belong on the skip list."""
    day = today or date.today()
    out: set = set()
    with _lock:
        data = load()
        entries = data.setdefault(source, {})
        for ticker in dict.fromkeys(tickers):
            n, last = entries.get(ticker, [0, ""])
            if last != day.isoformat():        # asked twice in one day counts once
                n += 1
            if (n >= config.ASK_AGAIN_TIMES or not hopeful(ticker, today=day)) \
                    and not reporting(ticker, today=day):
                entries.pop(ticker, None)
                out.add(ticker)
            else:
                entries[ticker] = [n, day.isoformat()]
        _save(data)
    return out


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


def forget(source: str, tickers: Iterable[str]) -> None:
    """The owner put these on the source's skip list by hand (10.0.1): they
    aren't asked again, and nothing is owed. Never raises."""
    after_fill(source, answered_for=(), filled=list(tickers))


def waiting(source: str, *, today: Optional[date] = None) -> set:
    """Tickers it is too early to ask `source` about again."""
    day = today or date.today()
    return {t for t, (n, last) in (load().get(source) or {}).items()
            if date.fromisoformat(last) + timedelta(days=wait_days(n)) > day}


def asked_before(source: str) -> set:
    """Tickers this source had nothing for at least once, and that are not on
    its skip list."""
    return set(load().get(source) or {})


# ── Answers that never came ────────────────────────────────────────────

def owed_path() -> Path:
    return config.DATA_DIR / config.SOURCE_OWED_FILE


def _load_owed() -> dict:
    try:
        raw = json.loads(owed_path().read_text(encoding="utf-8"))
    except FileNotFoundError:
        return {}
    except (OSError, ValueError) as exc:
        log.warning("%s unreadable, starting a new one: %s", owed_path().name, exc)
        return {}
    out: dict = {}
    for source, entries in (raw.items() if isinstance(raw, dict) else ()):
        for sym, day in (entries.items() if isinstance(entries, dict) else ()):
            try:
                out.setdefault(source, {})[str(sym)] = date.fromisoformat(day).isoformat()
            except (TypeError, ValueError):
                continue
    return out


def owed(source: str, *, today: Optional[date] = None) -> list:
    """Tickers `source` still owes an answer for, the longest waiting first."""
    oldest = ((today or date.today()) - timedelta(days=config.OWED_KEEP_DAYS)).isoformat()
    entries = _load_owed().get(source) or {}
    return sorted((t for t, day in entries.items() if day >= oldest),
                  key=lambda t: (entries[t], t))


def after_fill(source: str, *, answered_for: Iterable[str], filled: Iterable[str] = (),
               owing: Iterable[str] = (), today: Optional[date] = None) -> None:
    """A fill of `source` ended: `answered_for` got some answer, `filled` got
    data, `owing` got none. Never raises."""
    try:
        answered(source, filled)
        day = (today or date.today()).isoformat()
        done, open_ = set(answered_for) | set(filled), list(dict.fromkeys(owing))
        with _lock:
            data = _load_owed()
            was = data.get(source) or {}
            now = {t: d for t, d in was.items() if t not in done}
            for t in open_:
                now.setdefault(t, day)
            if now != was:
                data[source] = dict(sorted(now.items()))
                config.atomic_write_text(owed_path(),
                                         json.dumps(data, separators=(",", ":")) + "\n")
    except Exception as exc:                              # noqa: BLE001
        log.warning("%s: what is still to be asked was not written down: %s", source, exc)


# ── What to ask a source ───────────────────────────────────────────────

def ask_list(source: str, due: Iterable[str], *, skip: Iterable[str] = (),
             universe: Optional[Iterable[str]] = None, today: Optional[date] = None) -> list:
    """What to ask `source` in this refresh: what it still owes, the `due`
    tickers it needn't be left alone about, and those it had nothing for whose
    wait is over. Companies it has quarters of come first, so a run that ends
    early ends on the least likely ones."""
    skip = set(skip)
    entries = load().get(source) or {}
    wait = waiting(source, today=today)
    known = set(universe) if universe is not None else None

    def wanted(t):
        return t not in skip and t not in wait and (known is None or t in known)
    late = [t for t in owed(source, today=today) if wanted(t)][:config.OWED_MAX_PER_RUN]
    out = dict.fromkeys(late + [t for t in due if t not in skip and t not in wait])
    again = [t for t in entries if wanted(t) and t not in out]
    out.update(dict.fromkeys(most_traded(again, config.ASK_AGAIN_MAX_PER_RUN)))
    have = _reported().get(source, frozenset())
    return [t for t in out if t in have] + [t for t in out if t not in have]


def most_traded(tickers: Iterable[str], cap: int) -> list:
    """At most `cap` of `tickers`, by dollar volume."""
    from .data_engine import median_dollar_volume
    names = list(tickers)
    if len(names) > cap:
        names = sorted(names, key=lambda t: -(median_dollar_volume(t) or 0.0))[:cap]
    return names


def quiet(universe: Iterable[str], skips: dict, *, due: Iterable[str] = (),
          today: Optional[date] = None) -> list:
    """10.0.1: this refresh's share of the companies whose next report is overdue
    while no calendar has a date for it (`earnings_history.find_quiet_reporters`):
    the most traded first, of those that still trade. `skips`: what each source
    that is about to run leaves out. A ticker is only worth a place when one of
    them would really be asked; those a source had nothing for come back on
    their own (`ask_list`)."""
    cap = int(config.EARNINGS_QUIET_MAX_PER_RUN)
    if cap <= 0 or not skips:
        return []
    from .data_engine import still_trading
    from .earnings_history import find_quiet_reporters
    left_out = [set(skip) | asked_before(source) for source, skip in skips.items()]
    names = [t for t in find_quiet_reporters(
                 list(universe), set(due), today=pd.Timestamp(today) if today else None)
             if any(t not in s for s in left_out)]
    trading = still_trading(names) if names else ()
    return most_traded([t for t in names if t in trading], cap)


def doubtful(source: str, path, label: str, *, universe: Iterable[str], cap: int,
             today: Optional[date] = None) -> list:
    """Entries of a source's skip list to ask it about again: at least
    `config.SKIP_DOUBT_AGE_DAYS` old, not the owner's own, and of a company
    that has reported lately according to another source. Most traded first.

    10.0.1: Zacks' share classes whatever their age, once: it was asked about
    BRK-B, which it writes BRK.B, and put them there itself."""
    from .skiplists import BlacklistManager
    day = today or date.today()
    cutoff = day - timedelta(days=config.SKIP_DOUBT_AGE_DAYS)
    uni = set(universe)
    renamed = source == "zacks" and not refresh_state.get_stamp(refresh_state.ZACKS_SHARE_CLASSES)
    old = [t for t, (added, reason) in BlacklistManager(path, label=label).load_entries().items()
           if reason != "manual" and (added is None or added <= cutoff
                                      or (renamed and config.is_share_class(t)))
           and t in uni and reporting(t, today=day)]
    from .data_engine import still_trading
    trading = still_trading(old) if old else ()
    return most_traded([t for t in old if t in trading], cap)


# ── Is there a reason to expect something? ─────────────────────────────

def _reported() -> dict:
    """`{source: tickers it has a reported quarter of}`, under "" each ticker's
    newest report date, and under "dated" the newest one that is a real date
    (Finnhub often has only the quarter's end, which can still be to come).
    Read once per version of the history file."""
    global _history_key, _reporters
    from . import earnings_history as eh
    p = config.EARNINGS_HISTORY_PARQUET
    try:
        key = (str(p), p.stat().st_mtime_ns, p.stat().st_size)
    except OSError:
        return {}
    with _lock:
        if key != _history_key:
            df = eh.load_earnings_history()
            if df is None or df.empty:
                return {}
            real = df[pd.to_numeric(df["reported_eps"], errors="coerce").notna()
                      | pd.to_numeric(df["reported_rev"], errors="coerce").notna()]
            out = {s: frozenset(g.astype(str))
                   for s, g in real["ticker"].groupby(real["source"].astype(str))}
            when = pd.to_datetime(real["report_date"], errors="coerce")
            out[""] = when.groupby(real["ticker"].astype(str)).max().dropna().to_dict()
            if "report_date_proxy" in real:
                when = when[~real["report_date_proxy"].eq(True)]
            out["dated"] = when.groupby(real["ticker"].astype(str)).max().dropna().to_dict()
            _history_key, _reporters = key, out
        return _reporters


def reporting(ticker: str, *, today: Optional[date] = None) -> bool:
    """Has it reported in the last `config.SKIP_DOUBT_REPORT_DAYS` days,
    according to any source?"""
    try:
        last = _reported().get("", {}).get(ticker)
    except Exception as exc:                              # noqa: BLE001
        log.debug("reporting(%s): %s", ticker, exc)
        return False
    day = pd.Timestamp(today or date.today())
    return last is not None and last >= day - pd.Timedelta(days=config.SKIP_DOUBT_REPORT_DAYS)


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
