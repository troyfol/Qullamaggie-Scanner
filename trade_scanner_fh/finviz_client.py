"""Finviz earnings client — HTTP scrape of the per-ticker earnings tab.

Endpoint
--------
``https://finviz.com/quote.ashx?t={SYM}&ty=ea`` (equivalent to the
``/stock?t=SYM&ta=1&p=d&ty=ea`` URL the site links to). The page embeds
a JSON array under the ``"earningsData"`` key — one object per fiscal
quarter (past quarters carry actuals; future quarters carry only forward
analyst estimates):

    {"ticker":"AAOI","fiscalPeriod":"2026Q1",
     "earningsDate":"2026-05-07T16:30:00","fiscalEndDate":"2026-03-31",
     "epsActual":-0.07,"epsEstimate":-0.049,            # adjusted / non-GAAP
     "epsReportedActual":-0.19,"epsReportedEstimate":-0.095,  # GAAP
     "salesActual":151.144,"salesEstimate":156.9765, ...}

We take the **adjusted** fields (``epsActual`` / ``epsEstimate`` /
``salesActual`` / ``salesEstimate``) — validated to match Zacks ~98% to
the penny — and ignore the GAAP ``*Reported*`` fields. The fill module
maps these into the canonical earnings_history schema.

No API key. Finviz bot-filters generic clients, so we fetch through
``curl_cffi`` with Chrome TLS impersonation — the same technique the
Zacks scraper uses. A process-wide rate limiter paces requests well
under finviz's tolerance (see ``config.FINVIZ_MIN_INTERVAL_SEC``).

Failure kinds
-------------
Each call sets ``_LAST_FAILURE_KIND`` so the fill loop can distinguish a
coverage miss (``empty`` — no ``earningsData``, e.g. an ETF) from a real
block (``rate_limited`` / ``blocked`` / ``server_error`` / ``network``)
that should drive the auto-pause / back-off retry.
"""
from __future__ import annotations

import json
import logging
import random
import threading
import time
from typing import Optional
from urllib.parse import quote

from curl_cffi import requests as creq

from . import config

log = logging.getLogger("scanner.finviz")

_EARNINGS_URL = "https://finviz.com/quote.ashx?t={sym}&ty=ea"

# Failure-kind sentinels. Read via last_failure_kind() after each call.
FAIL_EMPTY = "empty"              # 200 OK but no earningsData — ticker not covered (ETF/fund/new)
FAIL_RATE_LIMITED = "rate_limited"  # 429 — finviz throttle
FAIL_BLOCKED = "blocked"          # 200 but bot-block / challenge page (no quote content)
FAIL_FORBIDDEN = "forbidden"      # 403 — access denied
FAIL_SERVER = "server_error"      # 5xx — transient upstream failure
FAIL_NETWORK = "network"          # connection / timeout / DNS / non-200
FAIL_PARSE = "parse_error"        # earningsData found but un-parseable JSON
FAIL_TOO_LARGE = "too_large"      # response exceeded FINVIZ_MAX_RESPONSE_BYTES
FAIL_UNCLEAR = "unclear_404"      # a 404 without finviz's "not found" text

_LAST_FAILURE_KIND: Optional[str] = None


def last_failure_kind() -> Optional[str]:
    """Return the FAIL_* sentinel for the most recent fetch, or None on
    success. Volatile — read it before the next call."""
    return _LAST_FAILURE_KIND


def _set_failure(kind: Optional[str]) -> None:
    global _LAST_FAILURE_KIND
    _LAST_FAILURE_KIND = kind


# 10.0.0: did finviz say, in so many words, that it has no such ticker?
_last_not_found = False


def last_not_found() -> bool:
    """True when the last fetch got finviz's definitive "no such ticker" page
    (`finviz_snapshot.is_ticker_not_found`). Valid until the next fetch."""
    return _last_not_found


# Snapshot scavenged from the most recent successful fetch. Same
# module-state idiom as `last_failure_kind()` above, chosen so
# `fetch_earnings` keeps its exact signature and return type — a pile of tests
# and both fill paths depend on it returning just the earnings list.
#
# The point: the `&ty=ea` page ALREADY contains the full snapshot grid, so
# every earnings request can yield a complete set of finviz attributes for
# free. Not reading it would mean paying for the same bytes twice.
_last_snapshot: "dict | None" = None


def last_snapshot() -> "dict | None":
    """Snapshot parsed from the last fetch, or None if that page had none.

    Valid only until the next `fetch_earnings` call, exactly like
    `last_failure_kind()`. Callers read it immediately or not at all.
    """
    return _last_snapshot


def _set_snapshot(value) -> None:
    global _last_snapshot
    _last_snapshot = value


# v9.0.0 (Phase 11): the sector and industry from the same page's header
# (`sector_industry.parse_categories`), valid until the next fetch exactly
# like `last_snapshot()`.
_last_categories: "dict | None" = None


def last_categories() -> "dict | None":
    """{"sector", "industry"} from the last fetch's page header; ``{}`` when
    the page was served but names neither (a fund); None when no page was
    fetched."""
    return _last_categories


def _set_categories(value) -> None:
    global _last_categories
    _last_categories = value


def is_configured() -> bool:
    """True — finviz needs no API key (HTTP scrape). Present for parity
    with finnhub_client.is_configured so callers can gate uniformly."""
    return True


# ──────────────────────────────────────────────────────────────────────
# Rate limiter (process-wide singleton, with jitter)
# ──────────────────────────────────────────────────────────────────────

class _RateLimiter:
    """Fixed minimum interval plus a small random jitter so the request
    cadence isn't a perfectly regular metronome."""

    def __init__(self, min_interval_sec: float, jitter_sec: float = 0.0):
        self._min_interval = float(min_interval_sec)
        self._jitter = max(0.0, float(jitter_sec))
        self._lock = threading.Lock()
        self._next_allowed = 0.0

    def acquire(self) -> None:
        with self._lock:
            now = time.monotonic()
            wait = self._next_allowed - now
            if wait > 0:
                time.sleep(wait)
                now = time.monotonic()
            interval = self._min_interval
            if self._jitter:
                interval += random.uniform(-self._jitter, self._jitter)
                interval = max(0.5, interval)
            self._next_allowed = now + interval


_limiter = _RateLimiter(
    config.FINVIZ_MIN_INTERVAL_SEC, config.FINVIZ_JITTER_SEC,
)

# A browser-shaped header set on top of curl_cffi's Chrome TLS fingerprint.
_HEADERS = {
    "Accept": ("text/html,application/xhtml+xml,application/xml;q=0.9,"
               "image/avif,image/webp,*/*;q=0.8"),
    "Accept-Language": "en-US,en;q=0.9",
    "Referer": "https://finviz.com/",
    "Upgrade-Insecure-Requests": "1",
}


# ──────────────────────────────────────────────────────────────────────
# earningsData extraction
# ──────────────────────────────────────────────────────────────────────

_KEY = '"earningsData":'


_TOP_DATE_KEY = '"earningsDate":'
_ROUTE_DATA_MARKER = 'route-init-data'

# v9.0.0 (README open issue 4): the page's TOP-LEVEL `earningsDate` — the
# first key of the route-init-data object, before `earningsData` — is finviz's
# nearest event: the next scheduled report when one is scheduled, else the most
# recent. Captured per fetch, like the snapshot, for the fill's next-date
# fallback.
_last_earnings_date: Optional[str] = None


def last_earnings_date() -> Optional[str]:
    """The top-level `earningsDate` of the most recent successful earnings
    page (raw ISO string), or None."""
    return _last_earnings_date


def _extract_top_level_earnings_date(html: str) -> Optional[str]:
    """The `earningsDate` that precedes the `earningsData` array — the
    route-init-data object's own key, not an entry's. None when absent or
    unreadable; a layout that moves the key after the array also yields None
    (the fallback just doesn't fire), never a wrong date."""
    end = html.find(_KEY)
    if end == -1:
        return None
    block = html.rfind(_ROUTE_DATA_MARKER, 0, end)
    i = html.rfind(_TOP_DATE_KEY, 0, end)
    if block == -1 or i == -1 or i < block:
        return None
    pos = json.decoder.WHITESPACE.match(html, i + len(_TOP_DATE_KEY)).end()
    try:
        value, _ = json.JSONDecoder().raw_decode(html, pos)
    except json.JSONDecodeError:
        return None
    return value if isinstance(value, str) and value.strip() else None


def _extract_named_array(html: str, name: str) -> Optional[list]:
    """Pull the JSON array stored under ``"<name>":`` out of the page HTML.
    Returns the parsed list (possibly empty) on success, or None when the
    key isn't present at all.

    Uses ``json.JSONDecoder().raw_decode`` starting at the array's opening
    bracket — a real JSON scanner that correctly handles brackets / escapes
    inside string values (naive bracket-counting would miscount a ``]``
    embedded in a string). Raises ``ValueError`` when the array can't be
    parsed.

    v9.0.0: generalized from the earningsData-only extractor; the `ty=ea`
    page's route-init-data object carries `earningsData`,
    `earningsAnnualData`, `earningsRevisionsData` and `priceReactionData`
    side by side, and `raw_decode` reads any of them.
    """
    i = html.find(f'"{name}":')
    if i == -1:
        return None
    start = html.find("[", i)
    if start == -1:
        raise ValueError(f"{name} key without an opening bracket")
    try:
        parsed, _end = json.JSONDecoder().raw_decode(html, start)
    except json.JSONDecodeError as exc:
        raise ValueError(f"{name} not parseable: {exc}")
    if not isinstance(parsed, list):
        raise ValueError(f"{name} is not a list")
    return parsed


def _extract_earnings_data(html: str) -> Optional[list]:
    """The ``earningsData`` array (see `_extract_named_array`). Raises
    ``ValueError`` (caught by the caller → FAIL_PARSE) when unparseable."""
    return _extract_named_array(html, "earningsData")


# v9.0.0 (Phase 5): the consensus history and the annual rows ride on the same
# page. Captured per fetch, in the module-state idiom of the snapshot and the
# top-level date, so `fetch_earnings` keeps its signature. Never a failure:
# a page without them (or with an unreadable one) leaves None, and the
# earnings result is unaffected.
REVISIONS_KEY = "earningsRevisionsData"
ANNUAL_KEY = "earningsAnnualData"
_last_revisions: Optional[list] = None
_last_annual: Optional[list] = None


def last_revisions() -> Optional[list]:
    """`earningsRevisionsData` of the most recent successful earnings page
    (verbatim finviz dicts), or None when that page had none. Valid only
    until the next `fetch_earnings` call."""
    return _last_revisions


def last_annual_data() -> Optional[list]:
    """`earningsAnnualData` of the most recent successful earnings page, or
    None. Carries the fiscal-year rows' `fiscalEndDate`."""
    return _last_annual


def _extract_optional_array(html: str, name: str) -> Optional[list]:
    try:
        return _extract_named_array(html, name)
    except ValueError as exc:
        log.debug("finviz: %s unreadable (%s) — ignored", name, exc)
        return None


def fetch_earnings(symbol: str, *, timeout: float = 25.0) -> Optional[list[dict]]:
    """Fetch + parse the finviz earnings tab for one ticker.

    Returns a list of ``earningsData`` entry dicts (verbatim finviz
    fields) on success — possibly ``[]`` when finviz covers the ticker
    but has no earnings rows. Returns ``None`` on any hard failure, with
    ``last_failure_kind()`` set to a FAIL_* sentinel.

    A 200 page with no ``earningsData`` key at all is classified as
    ``FAIL_EMPTY`` (uncovered — ETF/fund/brand-new) when the page still
    looks like a real finviz quote page, else ``FAIL_BLOCKED`` (a
    challenge / throttle page that happens to return 200).
    """
    # Audit 2026-08-12 (SEC-3): allowlist at the builder, not just at ingest.
    # The symbol is interpolated into the URL, where requests' safe-parameter
    # encoding does not apply — `AAPL/../../admin` previously survived the
    # universe denylist and reached finviz verbatim. Defence in depth: spot
    # fill takes a hand-typed symbol that never passed through the universe
    # filter at all. quote() then encodes whatever the allowlist permits
    # (`$` and `^` are legal in a query value but must not be raw).
    global _last_earnings_date, _last_revisions, _last_annual, _last_not_found
    _last_not_found = False
    _set_snapshot(None)
    _set_categories(None)
    _last_earnings_date = None
    _last_revisions = None
    _last_annual = None
    sym = config.url_safe_ticker(symbol)
    if not sym:
        log.warning("finviz: refusing implausible symbol %r", symbol)
        _set_failure(FAIL_NETWORK)
        return None

    url = _EARNINGS_URL.format(sym=quote(sym, safe=""))
    _limiter.acquire()
    try:
        r = creq.get(url, impersonate="chrome", headers=_HEADERS,
                     timeout=timeout)
    except Exception as exc:
        log.debug("finviz network error for %s: %s", sym, exc)
        _set_failure(FAIL_NETWORK)
        return None

    sc = r.status_code
    if sc == 429:
        log.warning("finviz rate-limited (429) on %s", sym)
        _set_failure(FAIL_RATE_LIMITED)
        return None
    if sc == 403:
        _set_failure(FAIL_FORBIDDEN)
        return None
    if 500 <= sc < 600:
        _set_failure(FAIL_SERVER)
        return None
    if sc == 404:
        # Ticker not on finviz (delisted / junk symbol). The redirect
        # ``/quote.ashx?t=SYM`` → ``/quote?t=SYM`` lands on a 404 "not
        # found" stub. Classify as a coverage miss (EMPTY), NOT a network
        # failure: this lets the fill loop blacklist the symbol and, more
        # importantly, keeps a cluster of dead tickers from counting toward
        # the consecutive-block streak and tripping the auto-backoff.
        #
        # 10.0.0 (BUG-9.7.2-11): only with the page's own "not found" text. A
        # bare 404 (a routing blip) says nothing about the ticker, and used to
        # put it on the skip list for 90 days.
        from .finviz_snapshot import is_ticker_not_found
        _last_not_found = is_ticker_not_found(sc, r.text or "")
        if not _last_not_found:
            log.warning("finviz: 404 without its 'not found' text for %s - not taken as "
                        "an answer", sym)
        _set_failure(FAIL_EMPTY if _last_not_found else FAIL_UNCLEAR)
        return None
    if sc != 200:
        log.debug("finviz returned %d on %s", sc, sym)
        _set_failure(FAIL_NETWORK)
        return None

    body = r.text or ""
    if len(body.encode("utf-8", "ignore")) > config.FINVIZ_MAX_RESPONSE_BYTES:
        _set_failure(FAIL_TOO_LARGE)
        return None

    # Free scavenge. Deliberately BEFORE the earnings parse and wrapped so a
    # snapshot problem can never affect the earnings result: earnings is the
    # job this function exists to do, and the attributes are a bonus riding
    # along on bytes already paid for.
    try:
        from . import finviz_snapshot as _fvs
        snap = _fvs.parse_snapshot(body)
        _set_snapshot(snap or None)
    except Exception as exc:
        log.debug("finviz snapshot scavenge failed for %s: %s", sym, exc)
        _set_snapshot(None)
    try:                                   # v9.0.0 Phase 11: sector / industry
        from . import sector_industry as _si
        _set_categories(_si.parse_categories(body))   # {} = page, none listed
    except Exception as exc:
        log.debug("finviz category scavenge failed for %s: %s", sym, exc)
        _set_categories(None)

    try:
        data = _extract_earnings_data(body)
    except ValueError as exc:
        log.debug("finviz parse error for %s: %s", sym, exc)
        _set_failure(FAIL_PARSE)
        return None
    if data is not None:
        _last_earnings_date = _extract_top_level_earnings_date(body)
        _last_revisions = _extract_optional_array(body, REVISIONS_KEY)
        _last_annual = _extract_optional_array(body, ANNUAL_KEY)

    if data is None:
        # No earningsData key. Three-way classification (B2 resilience):
        # FAIL_EMPTY ("covered but no earnings" — ETF/fund, safe to
        # blacklist) requires BOTH independent quote-page markers to
        # agree: the snapshot table CSS class AND the ticker echo in the
        # page's self-referential quote links. A page that half-looks
        # like a quote (exactly one marker on a realistic body) is a
        # finviz REDESIGN suspect — degrade to a LOUD parse_error so the
        # fill loop's spike alarm halts the run instead of silently
        # blacklisting ticker after ticker. Anything else (tiny /
        # markerless) is a bot-challenge page (blocked).
        has_snapshot = "snapshot-td" in body
        has_ticker_echo = f"t={sym}" in body
        big = len(body) > 50_000
        if has_snapshot and has_ticker_echo and big:
            _set_failure(FAIL_EMPTY)
        elif (has_snapshot or has_ticker_echo) and big:
            log.warning(
                "finviz: page for %s looks like a quote page but the %s "
                "marker is missing (len=%d) — possible redesign; treating "
                "as parse_error, NOT empty",
                sym, "snapshot-td" if not has_snapshot else "ticker-echo",
                len(body),
            )
            _set_failure(FAIL_PARSE)
        else:
            log.warning("finviz: no earningsData + non-quote page for %s "
                        "(len=%d) — treating as blocked", sym, len(body))
            _set_failure(FAIL_BLOCKED)
        return None

    _set_failure(None)
    return data
