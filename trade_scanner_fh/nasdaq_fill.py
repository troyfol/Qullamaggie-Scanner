"""nasdaq_fill.py — bulk earnings_dates.parquet fill via the
finance-calendars Nasdaq API. Phase 3 source separation: extracted
out of earnings_cache.py so each upstream owns its own fill module.

Writes ONLY ``earnings_dates.parquet`` (last/next dates). Never
writes per-quarter rows — that's the Zacks/Finnhub responsibility.
Source stamp on every consumer row is ``"nasdaq"``.

Pacing: one HTTP call per calendar day in the [today−days_back,
today+days_forward] window, weekdays only. Default 90/90 yields
~131 calls at 1s pacing → ~2 minutes.

9.4.0 (BUG-9.3.0-01): Nasdaq publishes its calendar about eight weeks ahead
and answers `"data": null` for every later date. finance-calendars turned
that into a TypeError, so each sweep counted ~25 of its ~130 days as failed,
tripped the 10% success limit, was never marked done and re-ran at every
launch (every 9.x launch log, 2026-12-03 → 06). `fetch_calendar_day` now
does the request itself — same URL and headers as the library — with a
timeout (the library has none, so a stalled connection could hang a sweep),
reads a null calendar as "not published yet", and only a real fetch problem
counts as an error.

9.7.2 (BUG-9.7.1-02): the request no longer sends finance-calendars' headers.
Their User-Agent is a 2020 Chrome 83 on Linux, and since the night of
2026-12-17 Nasdaq takes such a request and never answers (the connection and
TLS are fine, then nothing): the sweep failed every night while nasdaq.com
opened in a browser on the same PC. It now goes out through curl_cffi with the
browser profile the Zacks requests use (`config.BROWSER_IMPERSONATE`), whose
TLS handshake, User-Agent and client hints all name the same Chrome.
"""
from __future__ import annotations

import logging
import time
from datetime import date, datetime, timedelta
from typing import Optional

import pandas as pd

from . import config
from . import earnings_cache as ec
from . import earnings_raw
from . import net
from .fill_framework import pause

log = logging.getLogger("scanner.nasdaq_fill")

CALENDAR_URL = "https://api.nasdaq.com/api/calendar/earnings"
FETCH_TIMEOUT_SEC = 30
FETCH_RETRY_WAIT_SEC = 5.0


class CalendarFetchError(RuntimeError):
    """A calendar day could not be read (network, HTTP status, bad reply)."""


# What the page that calls this API sends besides the browser's own headers.
# No User-Agent: the curl_cffi profile supplies one that matches its handshake.
_HEADERS = {
    "accept": "application/json, text/plain, */*",
    "origin": "https://www.nasdaq.com",
    "referer": "https://www.nasdaq.com/",
}

# 9.7.2: why the last day of the last sweep could not be read ("ReadTimeout:
# ...", "HTTP 403"), for the warning when the sweep gives up. "" when none.
last_failure = ""


def _request_day(day: date, timeout: float):
    from curl_cffi import requests
    r = requests.get(CALENDAR_URL, headers=_HEADERS,
                     params={"date": day.strftime("%Y-%m-%d")}, timeout=timeout,
                     impersonate=config.BROWSER_IMPERSONATE)
    if r.status_code != 200:
        raise CalendarFetchError(f"HTTP {r.status_code}")
    try:
        return r.json()
    except ValueError as exc:
        raise CalendarFetchError(f"not JSON ({exc})") from exc


def describe_failure(text: str) -> str:
    """The warning's words for why Nasdaq's days could not be read (9.7.2)."""
    t = str(text or "")
    if "timed out" in t.lower() or "timeout" in t.lower():
        return "Nasdaq took the requests and sent nothing back"
    if t.startswith("HTTP "):
        return f"Nasdaq refused the requests ({t})"
    return "Nasdaq didn't answer" + (f" ({t[:80]})" if t else "")


def fetch_calendar_day(day: date, *, timeout: float = FETCH_TIMEOUT_SEC,
                       retries: int = 1) -> Optional[pd.DataFrame]:
    """One day of Nasdaq's earnings calendar, indexed by symbol (the shape
    finance-calendars returns), or None when Nasdaq has published nothing
    for that date. Raises CalendarFetchError when the day can't be read; a
    network error is retried `retries` times first."""
    attempt = 0
    while True:
        try:
            payload = _request_day(day, timeout)
            break
        except CalendarFetchError:
            raise
        except Exception as exc:                     # network: retry once
            if attempt >= retries:
                raise CalendarFetchError(f"{type(exc).__name__}: {exc}") from exc
            attempt += 1
            time.sleep(FETCH_RETRY_WAIT_SEC)
    data = payload.get("data") if isinstance(payload, dict) else None
    if data is None:
        return None                                   # not published (yet)
    if not isinstance(data, dict):
        raise CalendarFetchError(f"unexpected reply: data is {type(data).__name__}")
    rows = data.get("rows")
    if rows is None:
        return None
    cols = data.get("headers")
    df = pd.DataFrame(rows, columns=list(cols) if isinstance(cols, dict) else cols)
    if len(df) and "symbol" in df.columns:
        df = df.set_index("symbol")
    return df


def _moved_on(ticker_dates: dict, read_days: set, today: date) -> dict:
    """`{ticker: stored last report date}` of the dates Nasdaq moved on (10.0.1,
    BUG-10.0.1-01). It lists an estimated date, and when that passes without a
    report puts a later one in its place, a week on as a rule. The passed one
    stayed in the store as the last report: BHP had "reported" on 2026-12-22.

    Taken back is what this sweep shows itself: the day was read again and no
    longer names the ticker, which now has a date at most
    EARNINGS_MOVED_DATE_DAYS later. A real report whose numbers any source has
    keeps its date through the per-quarter history."""
    stored = ec.source_dates_lookup("nasdaq")
    out: dict = {}
    for ticker, listed in ticker_dates.items():
        last = stored.get(ticker, (None, None))[0]
        if last is None or pd.isna(last):
            continue
        day = pd.Timestamp(last).date()
        if day > today or day not in read_days or day in listed:
            continue
        coming = [d for d in listed if d > today]
        if coming and (min(coming) - day).days <= config.EARNINGS_MOVED_DATE_DAYS:
            out[ticker] = pd.Timestamp(last)
    return out


def bulk_fill_nasdaq(
    universe_symbols: list[str],
    blacklist: set[str],
    *,
    progress_cb=None,
    stop_flag: Optional[list[bool]] = None,
    days_back: int = 90,
    days_forward: int = 90,
    delay: float = 1.0,
    on_give_up=None,
) -> tuple[int, int]:
    """Populate earnings_dates.parquet by sweeping the Nasdaq earnings
    calendar one day at a time via the finance-calendars package.

    Cross-references results against ``universe_symbols`` so only known
    tickers are stored. Much faster than per-ticker yfinance calls.

    Returns ``(filled_count, error_count)``. Days Nasdaq has not published
    yet are not errors (9.4.0): they are counted and logged apart.

    9.7.0: ``config.NASDAQ_CONSEC_FAIL_LIMIT`` days in a row that can't be
    read end the sweep. The days left untried count as errors, so it can't
    pass for a finished one, and ``on_give_up(failed_in_a_row, untried)`` is
    called for the caller to say so.
    """
    global last_failure
    last_failure = ""
    universe_set = set(universe_symbols) - blacklist
    today = date.today()
    start = today - timedelta(days=days_back)
    end = today + timedelta(days=days_forward)

    # Build list of weekdays to scrape
    dates: list[date] = []
    current = start
    while current <= end:
        if current.weekday() < 5:  # Mon–Fri
            dates.append(current)
        current += timedelta(days=1)

    total = len(dates)
    log.info("Nasdaq bulk fill: scraping %d calendar days", total)

    # Collect (ticker → [dates]) plus raw-layer audit rows.
    ticker_dates: dict[str, list[date]] = {}
    raw_rows: list[dict] = []
    errors = 0
    in_a_row = 0
    limit = int(config.NASDAQ_CONSEC_FAIL_LIMIT)
    ended_before: Optional[date] = None      # the first day never asked about
    unpublished: list[date] = []
    read_days: set[date] = set()             # days Nasdaq named companies for
    run_id = earnings_raw.new_run_id()

    def _stopped() -> bool:
        return bool(stop_flag and stop_flag[0])
    # 10.0.0: a lost internet connection is waited out, and its days asked again.
    watch = net.LossWatch(pause=lambda s: pause(s, _stopped))
    i = -1
    while i + 1 < total:
        i += 1
        day = dates[i]
        if stop_flag and stop_flag[0]:
            log.info("Nasdaq bulk fill stopped at day %d/%d", i, total)
            ended_before = day
            break
        if limit > 0 and in_a_row >= limit:
            untried = total - i
            log.warning("Nasdaq bulk fill: %d calendar days in a row could not be "
                        "read - giving up, %d of %d day(s) not tried",
                        in_a_row, untried, total)
            errors += untried
            ended_before = day
            if on_give_up:
                on_give_up(in_a_row, untried)
            break

        failed = False
        try:
            df = fetch_calendar_day(day)
            in_a_row = 0
            if df is None:
                unpublished.append(day)
            elif not df.empty:
                read_days.add(day)
                # finance-calendars indexes by 'symbol'.
                for sym in df.index:
                    sym_upper = str(sym).upper()
                    if sym_upper in universe_set:
                        ticker_dates.setdefault(sym_upper, []).append(day)
                        raw_rows.append({
                            "ticker": sym_upper,
                            "calendar_date": pd.Timestamp(day),
                        })
        except Exception as exc:
            log.info("Nasdaq calendar %s could not be read: %s", day.isoformat(), exc)
            last_failure = str(exc)
            errors += 1
            in_a_row += 1
            failed = True

        if progress_cb:
            progress_cb(i + 1, total)

        state = watch.note(i, failed)
        if state == net.BACK:
            again = i + 1 - watch.first
            errors, in_a_row, i = errors - again, 0, watch.first - 1
            continue
        if state == net.STOP and not _stopped():
            # It stayed away for hours: the days left count as not read.
            in_a_row = max(in_a_row, limit)

        time.sleep(delay)

    # Persist raw capture before collapsing — replay-friendly audit trail.
    if raw_rows:
        try:
            earnings_raw.append_nasdaq_rows(raw_rows, run_id)
        except Exception as exc:
            log.warning("Nasdaq raw-layer write failed: %s", exc)

    # Convert collected (ticker → [dates]) into last/next consumer rows.
    now = datetime.now()
    new_rows: list[dict] = []
    # 9.7.0: days are asked oldest first, so a sweep that ended before today
    # may hold a ticker's older report and not its newest. It didn't learn
    # `last_earnings` then (NaT never overwrites a known date).
    knows_last = ended_before is None or ended_before > today
    for ticker, er_dates in ticker_dates.items():
        er_sorted = sorted(er_dates)
        past = [d for d in er_sorted if d <= today]
        future = [d for d in er_sorted if d > today]
        last_e = pd.Timestamp(past[-1]) if past and knows_last else pd.NaT
        next_e = pd.Timestamp(future[0]) if future else pd.NaT
        if pd.isna(last_e) and pd.isna(next_e):
            continue
        new_rows.append({
            "ticker": ticker,
            "last_earnings": last_e,
            "next_earnings": next_e,
            "updated_at": now,
            "source": "nasdaq",
        })

    moved = _moved_on(ticker_dates, read_days, today)
    existing = ec.load_earnings_cache()
    ec._merge_and_save(new_rows, existing, source="nasdaq", withdrawn=moved)
    if moved:
        names = sorted(moved)
        log.info("Nasdaq bulk fill: %d passed report date(s) moved on by Nasdaq, no longer "
                 "taken for a report: %s%s", len(names), ", ".join(names[:15]),
                 f" and {len(names) - 15} more" if len(names) > 15 else "")

    # Reconcile so the freshly-written nasdaq-source rows get folded
    # into the priority chain alongside any existing Zacks/Finnhub
    # history. Without this, later Yahoo (or Yahoo spot) fills could
    # overwrite the nasdaq rows by-ticker before any reconciler had a
    # chance to consolidate them — see audit-fix note in PR.
    if new_rows:
        try:
            from . import earnings_reconcile  # lazy: cycle-safe
            earnings_reconcile.reconcile_earnings_dates(
                affected_tickers=[r["ticker"] for r in new_rows]
            )
        except Exception as exc:
            log.warning("Reconcile after Nasdaq bulk failed: %s", exc)

    filled = len(new_rows)
    if unpublished:
        log.info("Nasdaq bulk fill: %d day(s) not published yet (%s .. %s) - "
                 "not errors", len(unpublished), unpublished[0].isoformat(),
                 unpublished[-1].isoformat())
    log.info("Nasdaq bulk fill: %d tickers updated, %d day-fetch errors",
             filled, errors)
    return filled, errors
