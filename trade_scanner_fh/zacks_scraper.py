"""zacks_scraper.py — Zacks earnings scraper (HTTP-only, no browser).

Original TinyEarn © 2018-2020 Hussien Hussien, MIT licensed.
https://github.com/hussien-hussien/TinyEarn

Modified for trade_scanner_fh:
- **Dropped Selenium / Firefox / geckodriver entirely** — and also dropped
  the Playwright migration the fork spec originally called for. Live
  testing showed Zacks fronts the page with Imperva, which fingerprints
  the *TLS handshake* (JA3/JA4) and HTTP/2 frame ordering — meaning
  every browser-engine approach (headless and headful Chromium / Firefox
  / patchright / playwright-stealth) gets caught at the TLS layer before
  any browser-level evasion has a chance to matter. plain `requests` is
  also caught by the same TLS check.
- **Solved with `curl_cffi`** — a libcurl-backed `requests` drop-in that
  emits a TLS Hello byte-for-byte identical to real Chrome on Windows.
  Imperva's TLS-fingerprint check sees a real-Chrome JA3, lets the
  request through, and the page returns the embedded
  `document.obj_data = {…}` JavaScript object literal containing both
  the EPS and Sales tables already populated. We extract that blob and
  parse it directly — far simpler, faster, and more robust than
  scraping a rendered DOM.
- URL updated: `/earnings-announcements` was 301-redirected to
  `/earnings-calendar` in a Zacks restructure (sometime ≤ 2026).
- Time-of-day column normalization (Zacks now ships it as the 7th cell
  of every earnings/sales row).
- Surprise % is returned in **percent units** (5.34 = "5.34%"); the
  original TinyEarn divided by 100. This matches the beat-threshold
  semantics in TINYEARNINGS_FORK.md §7.3.
"""
from __future__ import annotations

import html as _html
import json
import logging
import math
import re
from typing import Optional
from urllib.parse import quote, urljoin, urlsplit

import pandas as pd
# curl_cffi.requests is API-compatible with `requests` — same Session,
# Session.get(), .text, .status_code — but uses libcurl with Chrome's TLS
# fingerprint to bypass Imperva's bot-detection at the handshake layer.
from curl_cffi import requests

from . import config

# Audit M1: substring fingerprints unique to the Imperva interstitial
# ("Pardon Our Interruption" page). Live Zacks pages always include
# `_Incapsula_Resource` as part of their bot-detection script, so those
# strings are NOT distinguishing — only the page-level "Pardon Our
# Interruption" header text and the explicit Incapsula incident error
# message identify the interstitial. We check these only AFTER
# `_extract_obj_data` returns nothing, since a real page always has
# obj_data and we never need to look further.
_INTERSTITIAL_MARKERS = (
    "Pardon Our Interruption",
    "Request unsuccessful. Incapsula incident ID",
)
# 10.0.0 (BUG-9.7.2-02): a page this short that carries the bot check's script
# and no `obj_data` is the check itself (219 characters on 2026-12-23), whatever
# its wording. Real pages are 140,000 characters and up.
_CHALLENGE_SCRIPT = "_Incapsula_Resource"
_CHALLENGE_MAX_CHARS = 20_000

# 10.0.0 (BUG-9.7.2-02): for a symbol Zacks doesn't know, zacks.com sends the
# request on to its search page, and THAT page is behind the bot check. The
# scraper followed, got the check, and called it a block; five such symbols in
# a row (preferreds, foreign shares) ended the whole Zacks run, in the app and
# in a scheduled refresh alike. The redirect is the answer; it isn't followed.
_SEARCH_PATH = "/search.php"
_MAX_REDIRECTS = 4
UNKNOWN_SYMBOL = "Zacks does not know this symbol"

# Failure-kind sentinels recorded on `ZacksSession.last_failure_kind`
# after each `fetch()` call. None = success.
FAIL_BLOCKED = "blocked"
FAIL_NOT_FOUND = "not_found"
FAIL_HTTP_ERROR = "http_error"
FAIL_PARSE_ERROR = "parse_error"

# 2026-09-18: `http_error` was a single bucket collapsing five unrelated
# outcomes, all logged at DEBUG so none of them reached the GUI. A run
# reporting "38 HTTP / network error(s) (transient)" was therefore asserting
# something nobody had measured — a rejected symbol is permanent, a 404 is
# permanent, a 429 means back off, and only a RequestException is actually
# transient. These split that bucket; `FAIL_HTTP_ERROR` stays as the
# catch-all so any path not yet classified still lands somewhere known.
FAIL_REJECTED_SYMBOL = "rejected_symbol"   # our own allowlist refused it
FAIL_NETWORK = "network"                   # timeout / DNS / reset — transient
FAIL_HTTP_4XX = "http_4xx"                 # 404 / 403 / 410 — permanent-ish
FAIL_HTTP_429 = "http_429"                 # rate-limited — slow down
FAIL_HTTP_5XX = "http_5xx"                 # server-side — retryable
FAIL_OVERSIZED = "oversized"               # body past the sanity cap

# Kinds that mean "stop asking for this ticker" vs "try again later". Used by
# the GUI to phrase the summary honestly instead of calling everything
# transient.
TRANSIENT_FAIL_KINDS = frozenset({FAIL_NETWORK, FAIL_HTTP_5XX, FAIL_HTTP_429})
PERMANENT_FAIL_KINDS = frozenset({FAIL_REJECTED_SYMBOL, FAIL_HTTP_4XX})

# curl_cffi browser-impersonation profile. chrome131 is widely tested and
# stable; bump to a newer profile (chrome146 etc.) only if Zacks's Imperva
# starts flagging chrome131. Available profiles change with curl_cffi
# version — see `curl_cffi.requests.impersonate.BrowserTypeLiteral`.
# 9.7.2: shared with the Nasdaq calendar (config.BROWSER_IMPERSONATE).
_IMPERSONATE_PROFILE = config.BROWSER_IMPERSONATE

log = logging.getLogger("scanner.zacks")

_BASE_URL = "https://www.zacks.com/stock/research/{ticker}/earnings-calendar"


def zacks_symbol(symbol: str) -> str:
    """The way Zacks writes `symbol`: BRK.B, where this app has BRK-B (10.0.1).
    Asked for BRK-B, Zacks said it didn't know it."""
    return symbol.replace("-", ".") if config.is_share_class(symbol) else symbol

# Headers added to the profile's own. 9.7.2 (BUG-9.7.1-03): none. This used to
# set a Chrome 127 on Windows User-Agent and a Firefox-style Accept over a
# profile whose handshake and client hints say Chrome 131 on macOS - one
# request naming two browsers, which is what bot protection looks for. The
# profile alone sends a complete, consistent Chrome (User-Agent, Accept,
# Accept-Language, Accept-Encoding, sec-ch-ua, sec-fetch-*); measured
# 2026-12-21 against an echo service, and Zacks pages come back with it.
_DEFAULT_HEADERS: dict = {}

# obj_data keys → spec columns
_EPS_KEY = "earnings_announcements_earnings_table"
_REV_KEY = "earnings_announcements_sales_table"

# Cookie storage. Originally keyring-backed, but Windows Credential
# Manager has a per-secret size limit (~1.5 KB practical) that the Zacks
# cookie blob (~2 KB) trips. Falling back to a file under scanner_data/.
# Cookies are session tokens — equivalent in sensitivity to what the
# user's browser already stores on disk — not API keys, so file storage
# is appropriate.
_COOKIES_FILENAME = "zacks_cookies.txt"


def _cookies_path():
    """Compute the cookie-file path lazily so tests can monkeypatch
    config.DATA_DIR to a temp directory."""
    return config.DATA_DIR / _COOKIES_FILENAME


# At-rest encryption for the cookie file (audit: session tokens were stored
# plaintext). Wrapped with Windows DPAPI (CryptProtectData, user scope) so the
# blob is only decryptable by the same Windows user on the same machine. A
# marker prefix lets reads distinguish encrypted from legacy-plaintext files,
# so pre-existing plaintext cookies keep working and survive the upgrade. If
# DPAPI is unavailable (non-Windows / pywin32 missing) the value degrades to
# plaintext — never a hard failure.
_DPAPI_PREFIX = "DPAPI1:"


def _dpapi_protect(plain: str) -> str:
    try:
        import base64
        import win32crypt
        blob = win32crypt.CryptProtectData(
            plain.encode("utf-8"), "zacks_cookies", None, None, None, 0,
        )
        return _DPAPI_PREFIX + base64.b64encode(blob).decode("ascii")
    except Exception as exc:  # noqa: BLE001 - degrade to plaintext, never fail
        # Audit 2026-08-12 (SEC-7): this was a `log.debug`, so a missing or
        # broken pywin32 silently wrote SESSION TOKENS IN PLAINTEXT under the
        # SEC-1 ACLs with nothing visible to the user. The spec hidden-imports
        # win32crypt precisely to prevent this, so reaching here means
        # something is genuinely wrong and the user needs to know. Still
        # degrades rather than failing — refusing to persist would break the
        # Zacks fill outright — but it is now LOUD, and the "scanner.*" logger
        # routes it to the GUI log panel.
        log.warning(
            "DPAPI unavailable (%s) — Zacks cookies will be stored as "
            "PLAINTEXT in %s. Check the pywin32 install.",
            exc, _COOKIES_FILENAME,
        )
        return plain


def _dpapi_unprotect(stored: str) -> Optional[str]:
    try:
        import base64
        import win32crypt
        blob = base64.b64decode(stored[len(_DPAPI_PREFIX):].encode("ascii"))
        _desc, data = win32crypt.CryptUnprotectData(blob, None, None, None, 0)
        return data.decode("utf-8")
    except Exception as exc:  # noqa: BLE001
        log.warning("Could not decrypt stored Zacks cookies: %s", exc)
        return None

# Time-of-day mapping: Zacks free-text → normalized {Open, Close, Market, Unknown}.
# Lookup is case-insensitive after stripping; anything unrecognized → "Unknown".
_TIME_MAP = {
    "before open":         "Open",
    "after close":         "Close",
    "during market hours": "Market",
    "time not supplied":   "Unknown",
}


# ──────────────────────────────────────────────────────────────────────
# Cell parsers
# ──────────────────────────────────────────────────────────────────────

_HTML_TAG_RE = re.compile(r"<[^>]+>")


_WHITESPACE_RE = re.compile(r"\s+")


def _strip_html(s: object) -> str:
    """Strip HTML tags and HTML entities common in Zacks cells.
    Returns a plain string ('' for None / NaN).

    Audit L4: previously hand-handled only `&nbsp;` and `\\xa0`. Switched
    to `html.unescape` which covers the full entity table — `&amp;`,
    `&lt;`, numeric escapes, etc. — so a Zacks formatting change that
    introduces new entities won't silently corrupt cell values.
    """
    if s is None or (isinstance(s, float) and math.isnan(s)):
        return ""
    txt = _HTML_TAG_RE.sub("", str(s))
    txt = _html.unescape(txt)
    txt = txt.replace("\xa0", " ")
    return txt.strip()


def _normalize_time(raw: object) -> str:
    """Map a raw Zacks time-of-day cell to {Open, Close, Market, Unknown}.

    Audit L5: collapses runs of whitespace (incl. tabs / newlines /
    nbsp post-_strip_html) into a single space so "Before  Open" and
    "Before\\u00a0Open" both normalize to "Open".
    """
    s = _strip_html(raw).lower()
    if not s:
        return "Unknown"
    s = _WHITESPACE_RE.sub(" ", s)
    return _TIME_MAP.get(s, "Unknown")


def _clean_value(s: object) -> Optional[float]:
    """Parse a Zacks numeric cell into a float. None on '--', '—', empty,
    or unparseable. Strips $, %, commas, surrounding HTML and whitespace.
    Preserves displayed magnitude (does NOT divide percent by 100)."""
    text = _strip_html(s)
    if not text or text in ("--", "—") or text.lower() == "nan":
        return None
    text = text.replace("$", "").replace("%", "").replace(",", "").replace(" ", "")
    if not text:
        return None
    try:
        v = float(text)
    except ValueError:
        return None
    # Reject inf / -inf / nan ("1e999", "inf", …) so a malformed cell can't
    # write a non-finite EPS/revenue into the parquet (audit: _clean_value
    # accepts inf). The downstream EPS-artifact guard only caps magnitude.
    if not math.isfinite(v):
        return None
    return v


def _parse_zacks_date(s: object) -> Optional[pd.Timestamp]:
    """Parse a Zacks date cell into a tz-naive Timestamp, None on failure."""
    text = _strip_html(s)
    if not text or text == "--":
        return None
    ts = pd.to_datetime(text, errors="coerce")
    if pd.isna(ts):
        return None
    try:
        if getattr(ts, "tz", None) is not None:
            ts = ts.tz_localize(None)
    except (AttributeError, TypeError):
        pass
    return ts


# ──────────────────────────────────────────────────────────────────────
# obj_data extraction (JS object literal → Python dict)
# ──────────────────────────────────────────────────────────────────────

_OBJ_DATA_START_RE = re.compile(r"document\.obj_data\s*=\s*\{")


def _extract_obj_data(html: str) -> Optional[dict]:
    """Locate the `document.obj_data = {…};` assignment in the page HTML
    and return the parsed dict. Returns None if not found / unparseable."""
    m = _OBJ_DATA_START_RE.search(html)
    if not m:
        return None

    # Walk braces with proper string-aware tracking so a `}` inside a JSON
    # string (Zacks cells contain HTML) doesn't terminate prematurely.
    start = m.end() - 1  # position of opening '{'
    depth = 0
    in_str = False
    escape = False
    end: Optional[int] = None
    n = len(html)
    for i in range(start, n):
        c = html[i]
        if escape:
            escape = False
            continue
        if in_str:
            if c == "\\":
                escape = True
            elif c == '"':
                in_str = False
            continue
        if c == '"':
            in_str = True
        elif c == "{":
            depth += 1
        elif c == "}":
            depth -= 1
            if depth == 0:
                end = i + 1
                break
    if end is None:
        return None

    raw = html[start:end]
    try:
        return json.loads(raw)
    except json.JSONDecodeError as exc:
        log.debug("obj_data parse failed: %s", exc)
        return None


# B2 resilience: drift-tolerant fallback matcher. The strict extractor
# above keys on the exact `document.obj_data = {` form; a Zacks JS
# refactor (window.obj_data, var obj_data, document["obj_data"] = ...,
# "obj_data": {...} inside a bigger literal) would silently break it even
# though the payload itself is unchanged. This regex accepts any
# `obj_data`-ish token followed by an assignment-or-key separator and an
# opening brace.
_OBJ_DATA_FALLBACK_RE = re.compile(r"""obj_data['"\]\s]*[=:]\s*\{""")

# Bare token used by fetch() to tell a page-format break ("obj_data is
# there but neither parser can read it" → FAIL_PARSE_ERROR) from a real
# coverage gap (no obj_data anywhere → FAIL_NOT_FOUND).
_OBJ_DATA_TOKEN = "obj_data"


def _extract_obj_data_fallback(html: str) -> Optional[dict]:
    """Fallback for `_extract_obj_data` tolerant of assignment-form drift
    (B2 resilience). Tries every obj_data-ish assignment in the page and
    hands the opening brace to `json.JSONDecoder.raw_decode`, which scans
    a single JSON value and tolerates arbitrary trailing script text — so
    no end-detection (brace walk) is needed at all. Returns the first
    candidate that parses to a dict, else None."""
    decoder = json.JSONDecoder()
    for m in _OBJ_DATA_FALLBACK_RE.finditer(html):
        start = m.end() - 1  # position of opening '{'
        try:
            parsed, _end = decoder.raw_decode(html, start)
        except json.JSONDecodeError as exc:
            log.debug("fallback obj_data candidate at %d unparseable: %s",
                      m.start(), exc)
            continue
        if isinstance(parsed, dict):
            return parsed
    return None


# ──────────────────────────────────────────────────────────────────────
# Row → spec-schema dict
# ──────────────────────────────────────────────────────────────────────

def _row_to_dict(row: list, *, kind: str) -> Optional[dict]:
    """Convert one obj_data table row (list of 7 cells) into a fragment of
    the §2.2 output dict. `kind` ∈ {"eps", "rev"} sets which numeric fields
    are populated. Returns None if the row is too malformed to use."""
    if not isinstance(row, list) or len(row) < 6:
        return None
    report_date = _parse_zacks_date(row[0])
    period_ending = _parse_zacks_date(row[1])
    if report_date is None and period_ending is None:
        return None

    out: dict = {
        "report_date": report_date,
        "period_ending": period_ending,
        "report_time": _normalize_time(row[6]) if len(row) >= 7 else "Unknown",
    }
    est = _clean_value(row[2])
    rep = _clean_value(row[3])
    surp = _clean_value(row[4])
    surp_pct = _clean_value(row[5])
    if kind == "eps":
        out["estimated_eps"]    = est
        out["reported_eps"]     = rep
        out["surprise_eps"]     = surp
        out["surprise_eps_pct"] = surp_pct
    else:
        out["estimated_rev"]    = est
        out["reported_rev"]     = rep
        out["surprise_rev"]     = surp
        out["surprise_rev_pct"] = surp_pct
    return out


def _merge_and_filter(
    eps_rows: list[dict], rev_rows: list[dict], cutoff: pd.Timestamp,
    stats: Optional[dict] = None,
) -> list[dict]:
    """Merge EPS and Revenue rows on `period_ending`, drop anything whose
    `report_date` is older than `cutoff`, and emit one dict per quarter
    newest-first with all 11 spec fields populated (None for missing values).

    Audit 2026-08-16: the join key moved from ``report_date`` to
    ``period_ending``. Two reasons:

    * ``period_ending`` is the QUARTER'S identity everywhere else in this
      codebase — ``dedupe_history``, ``verify_integrity`` and every scan lookup
      key on ``(ticker, period_ending)``, and the other two sources normalise
      to it explicitly. Zacks was the one place where an announcement date was
      load-bearing for identity rather than for display.
    * Keying on ``report_date`` silently LOST a quarter whenever two were
      announced on the same day — a catch-up filing after a delinquency, which
      does happen — because ``by_date[rd] = dict(r)`` overwrote the first with
      the second.

    Verified safe against the cached real AAPL page before making the change:
    both tables carry ``period_ending`` in cell[1] (55/55 EPS rows and 67/67
    SALES rows non-null) and they agree on it for all 55 shared report dates.
    Zacks emits the period as ``"12/2025"``, which is why every parsed value
    already lands on day 1 — the cross-source day-1 convention comes from the
    source format, not from normalisation code.

    The ``report_date`` cutoff is deliberately UNCHANGED, so which rows survive
    is exactly what it was; only the identity key moved.

    ``stats``: optional dict the caller can pass to collect drop counts
    (``no_period`` / ``no_report_date`` / ``pre_cutoff`` / ``collisions``).
    Populated in place; the return value is unchanged so existing callers and
    tests are unaffected.
    """
    counts = {"no_period": 0, "no_report_date": 0,
              "pre_cutoff": 0, "collisions": 0}
    by_period: dict[pd.Timestamp, dict] = {}

    def _keep(r: dict) -> Optional[pd.Timestamp]:
        """Return the row's merge key, or None when it must be dropped."""
        rd = r.get("report_date")
        if rd is None:
            # A row parsed by _row_to_dict on the strength of its
            # period_ending alone. Historically dropped here silently; now
            # counted so we can tell whether the permissive branch in
            # _row_to_dict ever actually fires on live pages.
            counts["no_report_date"] += 1
            return None
        if rd < cutoff:
            counts["pre_cutoff"] += 1
            return None
        pe = r.get("period_ending")
        if pe is None:
            counts["no_period"] += 1
            return None
        return pe

    for r in eps_rows:
        pe = _keep(r)
        if pe is None:
            continue
        if pe in by_period:
            counts["collisions"] += 1
        by_period[pe] = dict(r)

    for r in rev_rows:
        pe = _keep(r)
        if pe is None:
            continue
        if pe in by_period:
            for k in ("estimated_rev", "reported_rev",
                      "surprise_rev", "surprise_rev_pct"):
                if k in r:
                    by_period[pe][k] = r[k]
            if by_period[pe].get("report_date") is None and r.get("report_date"):
                by_period[pe]["report_date"] = r["report_date"]
        else:
            by_period[pe] = dict(r)

    if stats is not None:
        stats.update(counts)

    fields = (
        "period_ending", "report_date", "report_time",
        "estimated_eps", "reported_eps", "surprise_eps", "surprise_eps_pct",
        "estimated_rev", "reported_rev", "surprise_rev", "surprise_rev_pct",
    )
    return [
        {k: by_period[pe].get(k) for k in fields}
        for pe in sorted(by_period.keys(), reverse=True)
    ]


# ──────────────────────────────────────────────────────────────────────
# Cookie injection (escape hatch for Imperva IP-flag situations)
# ──────────────────────────────────────────────────────────────────────
#
# When curl_cffi's TLS fingerprint match isn't enough — typically because
# the runtime IP has accumulated suspicion from prior attempts — Imperva
# serves the "Pardon Our Interruption" interstitial on every URL. The
# robust fix is to give the scraper cookies that Imperva already considers
# valid, harvested from a real browser session that completed the JS
# challenge. From a flagged IP those cookies still work because the
# reese84 + visid_incap pair is the trust proof.
#
# Procedure for the user:
#   1. Open zacks.com/stock/research/AAPL/earnings-calendar in normal Chrome
#   2. F12 → Application → Cookies → https://www.zacks.com → select all
#   3. Copy as cookie-header format (key=value; key=value; ...) OR paste the
#      raw "Cookie:" header value
#   4. Pass into set_zacks_cookies(...) — stored in OS credential manager.
#
# Cookies typically last hours-to-days. When they expire, scraping reverts
# to "interstitial" responses; the user re-runs the export procedure.

def get_zacks_cookies() -> Optional[str]:
    """Return the stored Zacks cookie string, or None if not configured."""
    path = _cookies_path()
    try:
        if not path.exists():
            return None
        v = path.read_text(encoding="utf-8").strip()
        if not v:
            return None
        # DPAPI-encrypted (new) → decrypt; otherwise legacy plaintext → as-is.
        if v.startswith(_DPAPI_PREFIX):
            return _dpapi_unprotect(v)
        return v
    except OSError as exc:
        log.debug("Cookie file read failed: %s", exc)
        return None


def set_zacks_cookies(cookie_string: str) -> bool:
    """Persist a `key=value; key=value; …` cookie string under
    scanner_data/. Pass an empty string to clear. Returns True on success.
    Uses an atomic temp+rename write to avoid corruption mid-update.

    Audit L3: `unlink(missing_ok=True)` lets a "clear when not present"
    call succeed quietly instead of being caught by the outer
    OSError handler and logged as a write failure.
    """
    path = _cookies_path()
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        if cookie_string and cookie_string.strip():
            config.atomic_write_text(path, _dpapi_protect(cookie_string.strip()))
        else:
            path.unlink(missing_ok=True)
        return True
    except OSError as exc:
        log.warning("Could not write Zacks cookies file: %s", exc)
        return False


def zacks_cookies_age_sec() -> Optional[float]:
    """Seconds since the saved cookies were written, or None when there are
    none (9.7.2). Zacks's token lasts about 20 minutes, so older ones get
    renewed before a fill's first request instead of after 5 blocked ones."""
    import time as _time
    try:
        return max(0.0, _time.time() - _cookies_path().stat().st_mtime)
    except OSError:
        return None


def has_zacks_cookies() -> bool:
    """True iff a non-empty cookie string is stored."""
    return bool(get_zacks_cookies())


# ──────────────────────────────────────────────────────────────────────
# Persistent-profile Firefox launcher
# ──────────────────────────────────────────────────────────────────────
#
# The pieces; `zacks_browser.renew_cookies` (9.5.0) puts them together.
#
# - One persistent Firefox profile lives at
#   `scanner_data/firefox_zacks_profile/`. It survives across runs AND
#   exe rebuilds (per the user's standing instruction that scanner_data/
#   is sacred), so any login / CAPTCHA the user solves once carries
#   through forever.
# - On profile creation we drop a `user.js` that suppresses every
#   Firefox first-run dialog. Subsequent launches see the saved state
#   and start straight on the URL.
# - cookies.sqlite is read via stdlib sqlite3 — Firefox does NOT
#   encrypt cookies on disk (Chrome does, but we don't need Chrome
#   here). That eliminates the browser_cookie3 dependency that was
#   silently missing from the bundled exe.

# Profile dir lives under scanner_data/. Sacred per-user data — never
# nuked by exe rebuilds.
_ZACKS_PROFILE_DIRNAME = "firefox_zacks_profile"

# Hard-coded URL the cookie-refresh launches into. AAPL/earnings-calendar
# is the canonical "warm" page for triggering Imperva's JS challenge —
# any path that returns a real Zacks page (with `document.obj_data`)
# would work; we pick AAPL because it always exists.
_ZACKS_REFRESH_URL = "https://www.zacks.com/stock/research/AAPL/earnings-calendar"

# Trimmed user.js — only suppresses the dialogs that block JS execution
# on a fresh profile. Once Firefox has run on the persistent profile a
# few times, prefs.js holds these values too, but having user.js means
# the values are reasserted every launch — defense against a Firefox
# update introducing a new nag pref the saved prefs.js wouldn't cover.
_USER_JS_CONTENT = """\
// Auto-generated by trade_scanner_fh/zacks_scraper.py — do not edit.
// First-run experience.
user_pref("browser.startup.homepage_override.mstone", "ignore");
user_pref("browser.startup.firstrunSkipsHomepage", true);
user_pref("startup.homepage_welcome_url", "");
user_pref("startup.homepage_welcome_url.additional", "");
user_pref("browser.aboutwelcome.enabled", false);
user_pref("trailhead.firstrun.didSeeAboutWelcome", true);
// Default-browser nag.
user_pref("browser.shell.checkDefaultBrowser", false);
// Telemetry consent.
user_pref("toolkit.telemetry.reportingpolicy.firstRun", false);
user_pref("datareporting.policy.dataSubmissionPolicyAcceptedVersion", 2);
user_pref("datareporting.policy.firstRunURL", "");
// Update prompts. Audit 2026-08-12 (SEC-7) suggested re-enabling updates for
// this long-lived profile. NOT DONE, deliberately: an update prompt is a modal
// that blocks the page, and this profile exists solely to run one Imperva JS
// challenge unattended — a blocked launch breaks the cookie refresh silently.
// The residual risk is small because the profile is isolated (dedicated dir,
// -no-remote, never the user's real profile) and only ever visits zacks.com.
// Revisit if the profile is ever pointed at general browsing.
user_pref("app.update.enabled", false);
user_pref("app.update.auto", false);
// Tab-close confirmation when Firefox exits.
user_pref("browser.tabs.warnOnClose", false);
user_pref("browser.tabs.warnOnCloseOtherTabs", false);
user_pref("browser.warnOnQuit", false);
user_pref("browser.warnOnQuitShortcut", false);
// Sign-in-to-sync nag.
user_pref("identity.fxaccounts.toolbar.enabled", false);
// Pop-up blocker (Imperva sometimes opens iframes via window.open).
// Audit 2026-08-12 (SEC-7) suggested dropping this. NOT DONE: the pref was
// added in response to observed challenge behaviour, and re-enabling the
// blocker can only be validated against a live Imperva challenge, which this
// environment cannot exercise. Breaking the Zacks fill to harden a profile
// that only ever loads zacks.com is the wrong trade.
user_pref("dom.disable_open_during_load", false);
// 9.5.0: the window works out of sight (zacks_browser). Firefox holds back a
// page whose window it takes for covered - off the desktop, behind others, a
// locked screen - and the challenge never finishes.
user_pref("widget.windows.window_occlusion_tracking.enabled", false);
// Force a clean launch — ignore saved sessionstore + ignore homepage so
// the URL we pass on the cmdline is the ONLY page Firefox loads.
// browser.startup.page values: 0 = blank, 1 = homepage, 3 = restore tabs.
// Without this, a profile that has accumulated sessionstore data
// restores its prior tabs and treats our cmdline URL as secondary
// (or drops it entirely on some Firefox versions).
user_pref("browser.startup.page", 0);
user_pref("browser.startup.homepage", "about:blank");
user_pref("browser.sessionstore.resume_session_once", false);
user_pref("browser.sessionstore.resume_from_crash", false);
// 9.7.2: no page cache on disk. This profile loads one page a few times a day,
// and its cache2 folder had grown to 979 MB in 52,681 files (2026-12-21).
user_pref("browser.cache.disk.enable", false);
"""

# 9.7.2: the profile's disk-cache folder, emptied before Firefox starts on it.
_PROFILE_CACHE_DIR = "cache2"


def clear_profile_cache(profile) -> int:
    """Delete the Zacks profile's page cache (9.7.2). Call only while no
    Firefox runs on the profile. Returns how many files went; never raises."""
    import shutil
    from pathlib import Path
    cache = Path(profile) / _PROFILE_CACHE_DIR
    if not cache.is_dir():
        return 0
    n = sum(1 for p in cache.rglob("*") if p.is_file())
    shutil.rmtree(cache, ignore_errors=True)
    if n:
        log.info("Zacks Firefox profile: page cache removed (%d files)", n)
    return n

# Domain we filter to. Imperva sets cookies on the apex domain
# `.zacks.com`; we also accept the bare `zacks.com` form.
_ZACKS_DOMAIN_SUFFIX = "zacks.com"

# Cookie names that signal Imperva's JS challenge completed.
_REQUIRED_IMPERVA_COOKIES = ("reese84", "visid_incap")


def get_zacks_profile_dir():
    """Resolve the persistent Firefox-profile path. Lazy lookup so tests
    can monkeypatch config.DATA_DIR."""
    return config.DATA_DIR / _ZACKS_PROFILE_DIRNAME


# 10.0.0 (BUG-9.7.2-01): the only hosts this Firefox may reach. One Zacks page
# pulled in some 300 connections to advertisers within half a minute - about as
# many as this kind of home router allows a PC - and new connections failed for
# the next 90 seconds, Zacks's own included. With only Zacks's content it takes
# 13, and the check passes just the same. The captcha hosts are for its user:
# they are asked for only when the page shows one.
_BROWSER_HOSTS = ("zacks.com", "hcaptcha.com", "recaptcha.net", "www.google.com",
                  "www.gstatic.com")


def _only_these_hosts(hosts) -> str:
    """The proxy rule (PAC) that lets Firefox reach `hosts` and nothing else."""
    test = "||".join(f"h=='{h}'||dnsDomainIs(h,'.{h}')" for h in hosts)
    return ("data:text/javascript,function FindProxyForURL(u,h){return (" + test
            + ")?'DIRECT':'PROXY 127.0.0.1:9';}")


_USER_JS_CONTENT += (
    "// 10.0.0: load Zacks's own content only, not the advertisers'.\n"
    'user_pref("network.proxy.type", 2);\n'
    f'user_pref("network.proxy.autoconfig_url", "{_only_these_hosts(_BROWSER_HOSTS)}");\n'
    'user_pref("network.proxy.failover_direct", false);\n'
    'user_pref("network.proxy.allow_bypass", false);\n'
)


def ensure_zacks_profile_dir():
    """Create the profile dir + write user.js. Idempotent — safe to
    call every launch. Returns the resolved profile path."""
    profile = get_zacks_profile_dir()
    profile.mkdir(parents=True, exist_ok=True)
    try:
        (profile / "user.js").write_text(_USER_JS_CONTENT, encoding="utf-8")
    except OSError as exc:
        log.debug("Could not write user.js to %s: %s", profile, exc)
    return profile


def _has_imperva_signature(cookie_str: str) -> bool:
    """True iff the cookie string contains at least one of the cookies
    Imperva sets after a successful JS challenge. Used to reject
    profiles whose only cookies are stale `cookie_disclosure` /
    analytics entries with no actual auth tokens."""
    if not cookie_str:
        return False
    lower = cookie_str.lower()
    return any(needle in lower for needle in _REQUIRED_IMPERVA_COOKIES)


def _has_complete_imperva_tokens(cookie_str: str) -> bool:
    """Stricter check than `_has_imperva_signature` — requires BOTH
    `reese84` AND a `visid_incap_*` cookie. Used by the polling capture
    path inside `FirefoxCookieWaitWorker` to avoid grabbing cookies
    mid-challenge: Imperva sets `visid_incap` early in the JS challenge
    flow but only emits `reese84` once the challenge completes
    successfully, so requiring both is the right gate for "challenge
    finished — safe to capture."""
    if not cookie_str:
        return False
    lower = cookie_str.lower()
    return "reese84" in lower and "visid_incap" in lower


def _cookie_signature(cookie_str: str) -> str:
    """Return a stable identifier for the freshness-relevant subset of
    an Imperva cookie blob. Two cookie strings with the same signature
    represent the same Imperva session — used to detect "we read the
    same stale cookies again, browser hasn't refreshed."""
    if not cookie_str:
        return ""
    parts = []
    for kv in cookie_str.split(";"):
        kv = kv.strip()
        name, _, val = kv.partition("=")
        n_lower = name.strip().lower()
        if n_lower == "reese84" or n_lower.startswith("visid_incap"):
            parts.append(f"{n_lower}={val.strip()[:60]}")
    return "|".join(sorted(parts))


def _firefox_executable():
    """Auto-detect firefox.exe on Windows from the standard install
    locations. Returns None if not found."""
    from pathlib import Path
    candidates = [
        Path(r"C:\Program Files\Mozilla Firefox\firefox.exe"),
        Path(r"C:\Program Files (x86)\Mozilla Firefox\firefox.exe"),
    ]
    for p in candidates:
        if p.exists():
            return p
    return None


def read_cookies_from_firefox_profile(profile_dir) -> str:
    """Read cookies for `*.zacks.com` from the profile's cookies.sqlite,
    formatted as a `name=value; name=value; …` string suitable for
    `set_zacks_cookies()`. Returns "" on any failure or if the DB has
    no matching cookies.

    Uses stdlib sqlite3 with `file:?mode=ro&immutable=1` so reads work
    even if Firefox is still running. Filters out expired cookies.
    Firefox does not encrypt cookies on disk — no decryption needed.
    """
    import sqlite3
    import time as _time
    from pathlib import Path
    db = Path(profile_dir) / "cookies.sqlite"
    if not db.exists():
        return ""
    db_uri = f"file:{db.as_posix()}?mode=ro&immutable=1"
    try:
        conn = sqlite3.connect(db_uri, uri=True, timeout=2.0)
    except sqlite3.Error as exc:
        log.debug("sqlite3.connect(%s) failed: %s", db_uri, exc)
        return ""
    try:
        # `expiry` is unix seconds - or, since a 2025 Firefox, unix
        # MILLISECONDS, which made every cookie look unexpired here until
        # 9.5.0; 0 means session cookie. Imperva's
        # reese84 has a real expiry, so we filter on it; session
        # cookies pass through (they may include short-lived tokens
        # that are still valid for the API call).
        now = int(_time.time())
        rows = conn.execute(
            # Audit 2026-08-12 (SEC-7): take ONLY the cookies the Imperva
            # challenge actually needs. This used to select every
            # %zacks.com% cookie and persist all of them — 8,647 bytes for
            # what should be ~2 — so if the user ever logged into a Zacks
            # account in this profile, the session/auth cookies were
            # persisted too. `_REQUIRED_IMPERVA_COOKIES` is the same set the
            # code already validates against downstream.
            """
            SELECT name, value, host
            FROM moz_cookies
            WHERE host LIKE '%zacks.com%'
              AND (expiry = 0 OR
                   (CASE WHEN expiry > 100000000000 THEN expiry / 1000
                         ELSE expiry END) > ?)
              AND (name = 'reese84' OR name LIKE 'visid_incap%'
                   OR name LIKE 'incap_ses%' OR name LIKE 'nlbi%')
            """,
            (now,),
        ).fetchall()
    except sqlite3.Error as exc:
        log.debug("cookies.sqlite query failed: %s", exc)
        return ""
    finally:
        try:
            conn.close()
        except Exception:
            pass

    parts = []
    for name, value, host in rows:
        if not name or value is None:
            continue
        h = (host or "").lstrip(".")
        if not h.endswith(_ZACKS_DOMAIN_SUFFIX):
            continue
        v = str(value).strip()
        if v.startswith('"') and v.endswith('"'):
            v = v[1:-1]
        parts.append(f"{name}={v}")
    return "; ".join(parts)


# Window helpers, for `zacks_browser`.

def _enum_visible_windows():
    """Yield (hwnd, pid, title, class_name) for every visible top-level
    window on Windows."""
    try:
        import win32gui
        import win32process
    except ImportError:
        return
    found = []

    def _enum(hwnd, _):
        if not win32gui.IsWindowVisible(hwnd):
            return True
        try:
            title = win32gui.GetWindowText(hwnd)
            cls = win32gui.GetClassName(hwnd)
            _, wpid = win32process.GetWindowThreadProcessId(hwnd)
            found.append((hwnd, wpid, title, cls))
        except Exception:
            pass
        return True

    try:
        win32gui.EnumWindows(_enum, None)
    except Exception:
        pass
    yield from found


def _move_and_maximize_windows(hwnds, *, geometry) -> int:
    """Position every hwnd at `geometry`'s top-left, then maximize
    so the window fills that monitor. Returns count of windows
    successfully manipulated. `geometry` = (x, y, w, h) in physical
    pixels of the target monitor."""
    try:
        import win32gui
        import win32con
    except ImportError:
        return 0
    n = 0
    x, y, w, h = geometry
    for hwnd in hwnds:
        try:
            # SWP_SHOWWINDOW = 0x0040. Move to the target monitor's
            # top-left corner with the monitor's full dimensions, then
            # explicitly maximize — this guarantees Firefox fills the
            # right monitor regardless of how it spawned.
            win32gui.SetWindowPos(hwnd, 0, x, y, w, h, 0x0040)
            win32gui.ShowWindow(hwnd, win32con.SW_MAXIMIZE)
            n += 1
        except Exception as exc:
            log.debug("SetWindowPos / ShowWindow failed: %s", exc)
    return n


def launch_firefox_for_zacks_cookies(*, url: str = _ZACKS_REFRESH_URL):
    """Start Firefox on the persistent Zacks profile, pointed at `url`
    (default = the AAPL earnings calendar — a reliable Imperva-challenged
    page). `zacks_browser` puts its window out of sight, reads and tries the cookies
    it is given and closes it. Returns the spawned PID, or None if it did not
    start."""
    import subprocess

    firefox = _firefox_executable()
    if firefox is None:
        log.warning("Firefox not found at C:\\Program Files\\Mozilla Firefox\\ (or x86 "
                    "variant). Install Firefox or paste cookies manually via "
                    "Data → Set Zacks Cookies...")
        return None

    profile = ensure_zacks_profile_dir()
    # 9.7.2: the only caller (zacks_browser._renew) has closed any Firefox on
    # this profile first, so its page cache can go (user.js keeps it off now).
    clear_profile_cache(profile)
    # `-new-window <url>` is the explicit form: Firefox treats it as the
    # ONLY page to load, defeating both the saved homepage and any
    # session-restore data the profile carries. Passing the URL as a
    # trailing positional (the prior approach) caused some Firefox
    # versions to silently drop it when sessionstore was active.
    args = [
        str(firefox),
        "-no-remote",            # don't connect to a running personal Firefox
        "-profile", str(profile),
        "-new-window", url,
    ]
    creationflags = 0
    try:
        creationflags = (
            subprocess.CREATE_NEW_PROCESS_GROUP
            | getattr(subprocess, "DETACHED_PROCESS", 0)
        )
    except AttributeError:
        pass
    try:
        proc = subprocess.Popen(args, creationflags=creationflags)
    except OSError as exc:
        log.warning("Failed to launch Firefox: %s", exc)
        return None
    log.info("Firefox started on the Zacks profile (pid=%d): %s", proc.pid, url)
    return proc.pid


def _is_bot_check(text: str) -> bool:
    """Is this page Imperva's check instead of Zacks's? Only asked about a
    page without readable `obj_data`: real pages carry its script too."""
    text = text or ""
    return any(m in text for m in _INTERSTITIAL_MARKERS) or (
        len(text) < _CHALLENGE_MAX_CHARS and _CHALLENGE_SCRIPT in text
        and _OBJ_DATA_TOKEN not in text)


def _parse_cookie_string(cookie_string: str) -> dict[str, str]:
    """Parse a 'key=value; key=value; ...' header value into a dict.
    Tolerant of whitespace + missing semicolons + duplicate keys (last wins)."""
    out: dict[str, str] = {}
    if not cookie_string:
        return out
    for part in cookie_string.replace("\n", ";").split(";"):
        part = part.strip()
        if not part or "=" not in part:
            continue
        k, _, v = part.partition("=")
        out[k.strip()] = v.strip()
    return out


# ──────────────────────────────────────────────────────────────────────
# HTTP session — keeps a single Connection alive across many fetches
# ──────────────────────────────────────────────────────────────────────

class ZacksSession:
    """Context manager wrapping a requests.Session for HTTP keep-alive
    across many ticker fetches.

    Use in bulk loops to share the underlying TCP connection (and any
    Imperva-set cookies) across calls:

        with ZacksSession() as session:
            for sym in tickers:
                rows = session.fetch(sym)
                ...

    For one-off lookups, the standalone `fetch_earnings_history()` builds
    and disposes its own session internally."""

    def __init__(self, *, timeout_sec: float = 20.0, cookies: Optional[str] = None):
        self._timeout = float(timeout_sec)
        # 9.5.0: cookies to use instead of the saved ones (a trial of new ones).
        self._cookies = cookies
        self._session: Optional[requests.Session] = None
        # Audit M1: classification of the last fetch() failure so the
        # bulk-fill loop can drive the auto-pause heuristic only when
        # the failure was a real Imperva block, not "ticker not on Zacks"
        # / network glitch / parse hiccup. None when last fetch succeeded.
        self.last_failure_kind: Optional[str] = None
        # Human-readable specifics for the last failure ("HTTP 404",
        # "ConnectTimeout", "body 41.2 MB"). The kind says which bucket; this
        # says what actually happened, and is what the GUI shows per ticker.
        self.last_failure_detail: Optional[str] = None
        # HTTP status of the last response, when there was one.
        self.last_status_code: Optional[int] = None
        # Audit 2026-08-16: per-fetch merge drop counts (see
        # _merge_and_filter's `stats`). Volatile — read it after each fetch().
        self.last_merge_stats: dict = {}

    def _set_failure(self, kind: Optional[str], detail: Optional[str] = None):
        """Record one fetch outcome. `kind` buckets it for the tally and the
        auto-pause / auto-blacklist heuristics; `detail` carries the specifics
        a human needs ("HTTP 404", "ReadTimeout"). Passing kind=None clears
        both, which is what a successful fetch does."""
        self.last_failure_kind = kind
        self.last_failure_detail = detail
        if kind is None:
            self.last_status_code = None

    def __enter__(self) -> "ZacksSession":
        self._open()
        return self

    def reconnect(self) -> int:
        """A new connection with the saved cookies (9.7.2, BUG-9.7.1-03): what
        a fill tries when Zacks stops answering. The keep-alive connection is
        dropped, so the next request opens a fresh one. Returns how many
        cookies the new session carries."""
        if self._session is not None:
            try:
                self._session.close()
            except Exception:
                pass
        self._open()
        try:
            return len(self._session.cookies)
        except Exception:
            return 0

    def _open(self) -> None:
        # impersonate=<chrome version> is the secret sauce — libcurl
        # mirrors Chrome's exact TLS Hello so Imperva's JA3 fingerprint
        # check sees a real browser and doesn't gate behind a JS
        # challenge.
        self._session = requests.Session(impersonate=_IMPERSONATE_PROFILE)
        self._session.headers.update(_DEFAULT_HEADERS)

        # Layer 2 (escape hatch): if the user has injected real-browser
        # cookies via set_zacks_cookies(), pre-populate the session jar.
        # Imperva treats requests-with-valid-reese84 as authenticated even
        # from a flagged IP, so this gets through in cases where TLS
        # impersonation alone isn't enough.
        cookie_str = self._cookies if self._cookies is not None else get_zacks_cookies()
        if cookie_str:
            jar = _parse_cookie_string(cookie_str)
            for name, value in jar.items():
                # curl_cffi's Session.cookies.set follows requests semantics
                self._session.cookies.set(name, value, domain=".zacks.com", path="/")
            log.debug("ZacksSession started with %d injected cookies", len(jar))

    def __exit__(self, *exc) -> None:
        if self._session is not None:
            try:
                self._session.close()
            except Exception:
                pass
            self._session = None

    def refresh_cookies(self) -> int:
        """Reload cookies from disk into the live session jar. Used by
        the auto-pause/resume flow when the user pastes a fresh cookie
        string after Imperva starts blocking mid-run.

        Returns the number of cookies loaded (0 if cookies weren't
        configured or session isn't entered)."""
        if self._session is None:
            return 0
        cookie_str = get_zacks_cookies()
        if not cookie_str:
            return 0
        jar = _parse_cookie_string(cookie_str)
        # curl_cffi's cookies.clear() takes no args and wipes the whole
        # jar — desirable here because stale Imperva-issued cookies in
        # the live session could otherwise outvote the new ones.
        try:
            self._session.cookies.clear()
        except Exception:
            pass
        for name, value in jar.items():
            self._session.cookies.set(name, value, domain=".zacks.com", path="/")
        log.info("ZacksSession refreshed with %d cookies", len(jar))
        return len(jar)

    def _get(self, url: str):
        """`(response, "")`, or `(None, where)` when zacks.com sends the
        request on to its search page (`_SEARCH_PATH`), off zacks.com, or in
        circles. Other redirects within zacks.com are followed."""
        for _ in range(_MAX_REDIRECTS + 1):
            resp = self._session.get(url, timeout=self._timeout, allow_redirects=False)
            if resp.status_code not in (301, 302, 303, 307, 308):
                return resp, ""
            target = urljoin(url, resp.headers.get("Location") or "")
            parts = urlsplit(target)
            host = (parts.hostname or "").lower()
            if parts.scheme != "https" or not (
                    host == _ZACKS_DOMAIN_SUFFIX or host.endswith("." + _ZACKS_DOMAIN_SUFFIX)):
                return None, host or "another address"
            if parts.path.lower() == _SEARCH_PATH:
                return None, _SEARCH_PATH
            url = target
        return None, "one address after another"

    def fetch(self, symbol: str, years: int = 5) -> Optional[list[dict]]:
        """Scrape one ticker's earnings history. Returns a list of quarter
        dicts in newest-first order, or None on any failure (timeout, HTTP
        error, parse error, Imperva block, ticker not on Zacks). Never raises.

        Audit M1: on each call, sets `self.last_failure_kind` to a
        FAIL_* sentinel (or None on success) so the bulk-fill loop can
        distinguish Imperva blocks (count toward auto-pause) from
        coverage gaps (don't count).

        10.0.0: FAIL_NOT_FOUND means Zacks said so - it sent the symbol on to
        its search page (`UNKNOWN_SYMBOL`), or served empty tables.
        """
        if self._session is None:
            raise RuntimeError(
                "ZacksSession not entered — wrap calls in `with ZacksSession() as s:`"
            )
        # Audit 2026-08-12 (SEC-3): allowlist before the symbol reaches the
        # URL PATH, where a traversal segment would resolve server-side and
        # where requests does no encoding for us. Spot fill passes a hand-typed
        # symbol straight in, so the universe filter is not sufficient here.
        safe_symbol = config.url_safe_ticker(symbol)
        if not safe_symbol:
            log.warning("[%s] refusing implausible symbol", symbol)
            self._set_failure(FAIL_REJECTED_SYMBOL, "symbol failed allowlist")
            return None
        url = _BASE_URL.format(ticker=quote(zacks_symbol(safe_symbol), safe=""))
        cutoff = pd.Timestamp.today().normalize() - pd.DateOffset(years=years)

        try:
            resp, elsewhere = self._get(url)
        except requests.RequestsError as exc:
            # NOT `requests.RequestException`. This module's `requests` is
            # curl_cffi's drop-in, which exports the base as `RequestsError`
            # — the class is *internally* named RequestException, which is
            # exactly why the wrong spelling read as correct. Evaluating a
            # missing attribute in an `except` clause raises AttributeError at
            # the moment an error actually occurs, so every network failure
            # escaped this handler unclassified and landed in the fill loop's
            # catch-all "unknown" bucket instead of being counted as network.
            # Caught 2026-09-18 while splitting the http_error bucket.
            # INFO, not DEBUG: this is the only record that the request was
            # even attempted, and the per-kind tally alone can't tell a DNS
            # failure from a read timeout.
            log.info("[%s] network error: %s: %s",
                     symbol, type(exc).__name__, exc)
            self._set_failure(FAIL_NETWORK, type(exc).__name__)
            return None

        if elsewhere == _SEARCH_PATH:
            log.debug("[%s] sent on to the search page: not a Zacks symbol", symbol)
            self._set_failure(FAIL_NOT_FOUND, UNKNOWN_SYMBOL)
            return None
        if elsewhere:
            log.info("[%s] sent on to %s", symbol, elsewhere)
            self._set_failure(FAIL_HTTP_ERROR, f"sent on to {elsewhere}")
            return None

        if resp.status_code != 200:
            code = int(resp.status_code)
            self.last_status_code = code
            if code in (403, 405) and _is_bot_check(resp.text):
                log.info("[%s] HTTP %d with the bot check", symbol, code)
                self._set_failure(FAIL_BLOCKED, f"Imperva, HTTP {code}")
                return None
            if code == 429:
                kind = FAIL_HTTP_429
            elif 400 <= code < 500:
                kind = FAIL_HTTP_4XX
            elif code >= 500:
                kind = FAIL_HTTP_5XX
            else:
                kind = FAIL_HTTP_ERROR
            log.info("[%s] HTTP %d (%s)", symbol, code, kind)
            self._set_failure(kind, f"HTTP {code}")
            return None

        text = resp.text
        # Cap the body before the char-by-char brace-walk in _extract_obj_data
        # so a hostile / MITM'd Imperva response (this source is explicitly
        # treated as attacker-controllable) can't drive a multi-hundred-MB
        # buffer + a hundreds-of-millions-iteration scan (audit M23). Real
        # Zacks pages are tens of KB; 25 MB never trips on a legit page.
        if len(text) > config.ZACKS_MAX_RESPONSE_BYTES:
            log.warning("[%s] response too large (%d chars) — rejecting",
                        symbol, len(text))
            self._set_failure(
                FAIL_OVERSIZED, f"body {len(text) / 1_048_576:.1f} MB")
            return None
        obj_data = _extract_obj_data(text)
        if not obj_data:
            # Audit M1: with no obj_data, decide whether this is "ticker
            # not on Zacks" (legit empty) or "Imperva served the
            # interstitial". The Pardon-Our-Interruption / Incapsula
            # incident markers only appear on the block page; live
            # Zacks pages always have obj_data, so we never reach here
            # for them.
            if _is_bot_check(text):
                log.debug("[%s] Imperva interstitial detected", symbol)
                self._set_failure(FAIL_BLOCKED, "Imperva interstitial")
                return None
            # B2 resilience: not a block page — before classifying, try
            # the drift-tolerant fallback extractor in case Zacks changed
            # the obj_data assignment syntax out from under the strict
            # regex / brace walk.
            obj_data = _extract_obj_data_fallback(text)
            if obj_data:
                log.warning(
                    "[%s] obj_data recovered via fallback parser — Zacks "
                    "page syntax has drifted (update _OBJ_DATA_START_RE)",
                    symbol,
                )
            elif obj_data is not None:
                # Parsed but EMPTY: the page carries a literal
                # `obj_data = {}` — perfectly readable, Zacks just has no
                # tables for this ticker. Fall through to the
                # FAIL_NOT_FOUND check below so the ticker stays
                # auto-blacklistable and never counts toward the
                # parse-spike alarm (only a genuinely-unparseable page is
                # a parser break).
                pass
            elif _OBJ_DATA_TOKEN in text:
                # obj_data exists on the page but neither parser could
                # read it → a page-format break, NOT a coverage gap.
                # Keeping these out of FAIL_NOT_FOUND matters: the GUI
                # auto-blacklists not_found tickers after each run, and
                # a parser break must never poison the skip list.
                log.warning("[%s] obj_data present but unparseable — "
                            "page-format break suspected", symbol)
                self._set_failure(FAIL_PARSE_ERROR, "obj_data unparseable")
                return None
            else:
                # 10.0.0 (BUG-9.7.2-03): a symbol Zacks doesn't know is sent
                # to the search page, one it has no numbers for gets empty
                # tables. A page without any is not an answer about the
                # ticker: it used to be "not found", and skip-listed it.
                log.info("[%s] a page without obj_data (%d characters)", symbol, len(text))
                if text.strip():
                    self._set_failure(FAIL_PARSE_ERROR, "no obj_data on page")
                else:
                    self._set_failure(FAIL_NETWORK, "an empty page")
                return None

        eps_raw = obj_data.get(_EPS_KEY) or []
        rev_raw = obj_data.get(_REV_KEY) or []
        if not eps_raw and not rev_raw:
            self._set_failure(FAIL_NOT_FOUND, "no EPS or revenue tables")
            return None

        eps_rows = [d for r in eps_raw if (d := _row_to_dict(r, kind="eps")) is not None]
        rev_rows = [d for r in rev_raw if (d := _row_to_dict(r, kind="rev")) is not None]

        merge_stats: dict = {}
        merged = _merge_and_filter(eps_rows, rev_rows, cutoff, merge_stats)
        self.last_merge_stats = merge_stats
        # Anything other than the ordinary pre-cutoff trim is worth surfacing:
        # a row dropped for a missing date is invisible everywhere else (it
        # doesn't reach failed_cb and doesn't feed the parse-spike alarm), so
        # it would look exactly like the F1 truncation it is not.
        odd = {k: v for k, v in merge_stats.items()
               if k != "pre_cutoff" and v}
        if odd:
            log.warning("[%s] merge dropped/collided rows: %s", symbol, odd)
        log.debug("[%s] fetched %d quarters (within %d-yr window)",
                  symbol, len(merged), years)
        self._set_failure(None)
        return merged


def fetch_earnings_history(
    symbol: str, *, years: int = 5, timeout_sec: float = 20.0,
) -> Optional[list[dict]]:
    """Standalone one-off fetch — wraps a fresh `ZacksSession` internally.
    Use the session form for bulk loops."""
    try:
        with ZacksSession(timeout_sec=timeout_sec) as session:
            return session.fetch(symbol, years=years)
    except Exception as exc:
        log.debug("[%s] fetch_earnings_history failed: %s", symbol, exc)
        return None
