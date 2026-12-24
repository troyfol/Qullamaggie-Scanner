"""Each ticker's sector and industry (v9.0.0, Phase 11) — Qt-free.

Three layers, each later one winning:

1. ``sector_map.parquet`` — the sector the app has always had (FinanceDatabase,
   finnhub or yfinance labels). Read through its sector ETF, so every label
   lands on one of the 11 sector names below.
2. ``sector_industry.parquet`` — finviz's own sector and industry, read from
   the quote-page header that both finviz fetches already download (the
   earnings fill's ``&ty=ea`` page and the snapshot sweep). No extra request.
   When finviz has a sector it wins (owner, 2026-12-02), so a stock's sector
   and industry always agree.
3. ``sector_overrides.csv`` — the owner's own sector / industry per ticker.
   Never written by a fill. A sector that is one of the 11 also moves the ETF
   RS vs Sector compares against; free text is a custom group that RS ignores
   (it keeps the scraped sector's ETF).

The scan reads `resolve()`: the Sector and Industry filters and columns, and
the RS vs Sector ETF.
"""
from __future__ import annotations

import csv
import html as _html
import io
import logging
import re
import threading
from dataclasses import dataclass
from typing import Optional

import pandas as pd

from . import config, safe_store

log = logging.getLogger("scanner.sector_industry")

STORE_NAME = "sector_industry.parquet"
OVERRIDES_NAME = "sector_overrides.csv"

# finviz's 11 sectors and the SPDR sector ETF each compares against.
SECTOR_ETF = {
    "Basic Materials": "XLB", "Communication Services": "XLC",
    "Consumer Cyclical": "XLY", "Consumer Defensive": "XLP", "Energy": "XLE",
    "Financial": "XLF", "Healthcare": "XLV", "Industrials": "XLI",
    "Real Estate": "XLRE", "Technology": "XLK", "Utilities": "XLU",
}
SECTORS = tuple(SECTOR_ETF)
ETF_SECTOR = {etf: name for name, etf in SECTOR_ETF.items()}

SYMBOL, SECTOR, INDUSTRY, FETCHED = "symbol", "sector", "industry", "fetched_at"
COLUMNS = (SYMBOL, SECTOR, INDUSTRY, FETCHED)
OVERRIDE_HEADER = ("ticker", "sector", "industry")
CATEGORIES_KEY = "_categories"          # carried on a snapshot row, popped before the store

_LOCK = threading.RLock()


def store_path():
    return config.data_path(STORE_NAME)


def overrides_path():
    return config.data_path(OVERRIDES_NAME)


# ─────────────────────────────────────────────────────────────────────────
# Parsing the quote-page header
# ─────────────────────────────────────────────────────────────────────────

_BLOCK_RE = re.compile(r'<div class="quote-header_categories">(.*?)</div>', re.S | re.I)
_A_RE = re.compile(r"<a\b([^>]*)>", re.S | re.I)
_HREF_RE = re.compile(r'href="([^"]*)"', re.I)
_TITLE_RE = re.compile(r'title="([^"]*)"', re.I)
_KIND_RE = re.compile(r"[?&]f=(sec|industry)_[^&\"]*", re.I)


def parse_categories(html: str) -> dict:
    """``{"sector": ..., "industry": ...}`` from a finviz quote page's header
    links (``f=sec_*`` and ``f=industry_*``, each with the name as its
    title). ``{}`` when the page has neither — an ETF page lists its fund
    category instead, a block page has no header at all."""
    if not html:
        return {}
    m = _BLOCK_RE.search(html)
    if not m:
        return {}
    out: dict = {}
    for attrs in _A_RE.findall(m.group(1)):
        href, title = _HREF_RE.search(attrs), _TITLE_RE.search(attrs)
        if not href or not title:
            continue
        kind = _KIND_RE.search(href.group(1))
        name = _html.unescape(title.group(1)).strip()
        if kind and name:
            out.setdefault(SECTOR if kind.group(1).lower() == "sec" else INDUSTRY, name)
    return out


# ─────────────────────────────────────────────────────────────────────────
# The store: one row per symbol, newest wins
# ─────────────────────────────────────────────────────────────────────────

def load_store() -> pd.DataFrame:
    """The store, or an empty frame. Never raises: losing it must never stop
    a scan (the scan then falls back to sector_map)."""
    path = store_path()
    try:
        df = safe_store.read_existing(path)
        if df is None:
            return pd.DataFrame(columns=list(COLUMNS))
    except Exception as exc:                       # noqa: BLE001
        log.warning("sector/industry store unreadable (%s) — using sector_map only", exc)
        return pd.DataFrame(columns=list(COLUMNS))
    if SYMBOL not in df.columns:
        return pd.DataFrame(columns=list(COLUMNS))
    return df


def _blank_to_none(col: pd.Series) -> pd.Series:
    """Strings kept (stripped); NaN, None and blank become None."""
    return col.map(lambda x: x.strip() or None if isinstance(x, str) else None)


def _has_values(df: pd.DataFrame) -> pd.Series:
    return df[SECTOR].notna() | df[INDUSTRY].notna()


def merge_rows(rows) -> int:
    """Merge rows into the store (newest wins per symbol). MERGE, never
    replace: two producers write here independently.

    A row with neither a sector nor an industry is a CHECKED marker: finviz
    served the stock's page and it lists no sector or industry (a fund's page
    names its category instead). It is stored so `missing_symbols` stops
    asking for that page (v9.0.0, Phase 11 follow-up), but it never replaces
    a row that has values: a page that happens to lack the header must not
    erase what an earlier fetch learned."""
    if rows is None:
        return 0
    inc = pd.DataFrame(rows) if not isinstance(rows, pd.DataFrame) else rows.copy()
    if inc.empty or SYMBOL not in inc.columns:
        return 0
    for c in COLUMNS:
        if c not in inc.columns:
            inc[c] = None
    inc = inc[list(COLUMNS)].copy()
    inc[SYMBOL] = inc[SYMBOL].astype(str).str.upper().str.strip()
    inc[SECTOR] = _blank_to_none(inc[SECTOR])
    inc[INDUSTRY] = _blank_to_none(inc[INDUSTRY])
    inc = inc[inc[SYMBOL] != ""]
    if inc.empty:
        return 0
    inc = inc.drop_duplicates(subset=[SYMBOL], keep="last")
    with _LOCK:
        path = store_path()
        try:
            old = safe_store.read_existing(path)
        except safe_store.StoreUnreadable as exc:
            safe_store.hold(path, inc, exc)          # 10.0.0 (BUG-9.7.2-07)
            return 0
        if old is None or SYMBOL not in old.columns:
            old = pd.DataFrame(columns=list(COLUMNS))
        inc = safe_store.with_held(path, inc).drop_duplicates(subset=[SYMBOL], keep="last")
        if not old.empty:
            known = set(old.loc[_has_values(old.assign(
                **{SECTOR: _blank_to_none(old[SECTOR]),
                   INDUSTRY: _blank_to_none(old[INDUSTRY])})), SYMBOL]
                .astype(str).str.upper())
            inc = inc[_has_values(inc) | ~inc[SYMBOL].isin(known)]
            if inc.empty:
                return 0
            old = old[~old[SYMBOL].isin(inc[SYMBOL])]
            both = pd.concat([old[list(COLUMNS)], inc], ignore_index=True)
        else:
            both = inc.reset_index(drop=True)
        both = both.sort_values(SYMBOL, kind="mergesort").reset_index(drop=True)
        try:
            store_path().parent.mkdir(parents=True, exist_ok=True)
            config.atomic_write_parquet(both, store_path(), index=False)
        except Exception as exc:                   # noqa: BLE001
            safe_store.hold(path, inc, f"Could not write the sector/industry store: {exc}")
            return 0
    return int(len(inc))


_pending: list = []
FLUSH_EVERY = 50                 # as the snapshot's buffer: one rewrite per 50 tickers


def queue(symbol: str, categories: Optional[dict], fetched_at=None) -> int:
    """Buffer one ticker's categories; the snapshot flush writes them.

    ``categories`` is None when no page was fetched (nothing to record) and
    ``{}`` when finviz served the page but it names no sector or industry,
    which is recorded as a checked marker (see `merge_rows`)."""
    if not symbol or categories is None:
        return 0
    with _LOCK:
        _pending.append({SYMBOL: str(symbol).upper().strip(),
                         SECTOR: categories.get(SECTOR), INDUSTRY: categories.get(INDUSTRY),
                         FETCHED: fetched_at if fetched_at is not None
                         else pd.Timestamp.now(tz="UTC")})
        full = len(_pending) >= FLUSH_EVERY
    return flush() if full else 0


def flush() -> int:
    global _pending
    with _LOCK:
        if not _pending:
            return 0
        batch, _pending = _pending, []
    try:
        return merge_rows(batch)
    except Exception as exc:                       # noqa: BLE001
        log.error("sector/industry flush failed (%d rows lost): %s", len(batch), exc)
        return 0


def pending_count() -> int:
    return len(_pending)


def missing_symbols(universe, *, skip=None) -> list:
    """Universe members with no row in the store at all: finviz has never
    been asked for their sector and industry. Checked markers count as
    present. Universe order is kept, duplicates and `skip` dropped.

    v9.0.0 (Phase 11 follow-up): the finviz attribute refresh and gap fill
    add these to what they fetch, so one run fills industry for the whole
    universe instead of waiting for each ticker's snapshot to age."""
    skip = {str(s).upper() for s in (skip or ())}
    df = load_store()
    have = (set(df[SYMBOL].astype(str).str.upper())
            if not df.empty and SYMBOL in df.columns else set())
    out, seen = [], set()
    for s in universe or ():
        if not s or not str(s).strip():
            continue
        s = str(s).upper().strip()
        if s in skip or s in have or s in seen:
            continue
        seen.add(s)
        out.append(s)
    return out


# ─────────────────────────────────────────────────────────────────────────
# Overrides: the owner's own sector / industry
# ─────────────────────────────────────────────────────────────────────────

def load_overrides() -> dict:
    """``{TICKER: (sector, industry)}`` from sector_overrides.csv ("" = keep
    the scraped value). A hand-edited file is read leniently: blank lines and
    lines starting with # are skipped, a malformed line is logged and
    skipped, a later line for the same ticker wins. Never raises."""
    path = overrides_path()
    out: dict = {}
    try:
        if not path.exists():
            return out
        text = path.read_text(encoding="utf-8-sig")
    except Exception as exc:                       # noqa: BLE001
        log.warning("sector overrides unreadable (%s) — none applied", exc)
        return out
    lines = [ln for ln in text.splitlines() if ln.strip() and not ln.lstrip().startswith("#")]
    if not lines:
        return out
    reader = csv.reader(lines)
    first = True
    for n, row in enumerate(reader, 1):
        cells = [c.strip() for c in row]
        if first:
            first = False
            if [c.lower() for c in cells[:3]] == list(OVERRIDE_HEADER):
                continue
        if not cells or not cells[0]:
            continue
        if len(cells) < 2:
            log.warning("sector overrides line %d: %r has no sector or industry — skipped",
                        n, ",".join(row))
            continue
        tk = cells[0].upper()
        sec = cells[1] if len(cells) > 1 else ""
        ind = cells[2] if len(cells) > 2 else ""
        if not sec and not ind:
            continue
        out[tk] = (sec, ind)
    return out


def save_overrides(overrides: dict) -> None:
    """Write sector_overrides.csv (sorted by ticker, atomic)."""
    buf = io.StringIO()
    w = csv.writer(buf, lineterminator="\n")
    w.writerow(OVERRIDE_HEADER)
    for tk in sorted(overrides):
        sec, ind = overrides[tk]
        if (sec or "").strip() or (ind or "").strip():
            w.writerow([tk.upper().strip(), (sec or "").strip(), (ind or "").strip()])
    path = overrides_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    config.atomic_write_text(path, buf.getvalue())


def set_override(ticker: str, sector: str = "", industry: str = "") -> None:
    with _LOCK:
        ov = load_overrides()
        tk = ticker.upper().strip()
        if (sector or "").strip() or (industry or "").strip():
            ov[tk] = ((sector or "").strip(), (industry or "").strip())
        else:
            ov.pop(tk, None)
        save_overrides(ov)


def remove_overrides(tickers) -> int:
    with _LOCK:
        ov = load_overrides()
        n = 0
        for t in tickers:
            if ov.pop(str(t).upper().strip(), None) is not None:
                n += 1
        if n:
            save_overrides(ov)
        return n


# ─────────────────────────────────────────────────────────────────────────
# Resolution
# ─────────────────────────────────────────────────────────────────────────

def canonical_sector(name) -> Optional[str]:
    """One of the 11 sector names for `name` (any case; GICS and finnhub
    spellings through config.SECTOR_ETF_MAP: "Information Technology" ->
    "Technology"), or None for anything else."""
    if name is None:
        return None
    s = str(name).strip()
    if not s:
        return None
    for sec in SECTORS:
        if sec.lower() == s.lower():
            return sec
    etf = config.SECTOR_ETF_MAP.get(s)
    if etf is None:
        for k, v in config.SECTOR_ETF_MAP.items():
            if k.lower() == s.lower():
                etf = v
                break
    return ETF_SECTOR.get(etf) if etf else None


@dataclass(frozen=True)
class Resolved:
    sector: str               # what the Sector filter and column see ("" = none)
    industry: str             # "" = none
    etf: str                  # RS vs Sector's ETF ("" = none)
    sector_source: str        # "override" | "finviz" | "sector map" | ""
    industry_source: str      # "override" | "finviz" | ""
    custom_sector: bool = False


def resolve(sector_map: Optional[pd.DataFrame] = None,
            finviz: Optional[pd.DataFrame] = None,
            overrides: Optional[dict] = None) -> dict:
    """``{TICKER: Resolved}`` for every ticker any layer knows."""
    base: dict = {}
    if sector_map is not None and len(sector_map) and "ticker" in sector_map.columns:
        etfs = (sector_map["sector_etf"] if "sector_etf" in sector_map.columns
                else pd.Series([None] * len(sector_map), index=sector_map.index))
        labels = (sector_map["sector"] if "sector" in sector_map.columns
                  else pd.Series([None] * len(sector_map), index=sector_map.index))
        for t, e, lab in zip(sector_map["ticker"], etfs, labels):
            etf = "" if e is None or (isinstance(e, float) and pd.isna(e)) else str(e).strip()
            sec = ETF_SECTOR.get(etf) or canonical_sector(lab) or ""
            base[str(t).upper()] = (sec, etf)
    fv: dict = {}
    if finviz is not None and len(finviz) and SYMBOL in finviz.columns:
        for t, s, i in zip(finviz[SYMBOL], finviz.get(SECTOR, [None] * len(finviz)),
                           finviz.get(INDUSTRY, [None] * len(finviz))):
            s = None if s is None or (isinstance(s, float) and pd.isna(s)) else str(s).strip()
            i = None if i is None or (isinstance(i, float) and pd.isna(i)) else str(i).strip()
            fv[str(t).upper()] = (s or None, i or None)
    ov = overrides or {}
    out: dict = {}
    for t in set(base) | set(fv) | set(ov):
        sec, etf = base.get(t, ("", ""))
        s_src = "sector map" if sec else ""
        fs, fi = fv.get(t, (None, None))
        fc = canonical_sector(fs)
        if fc:
            sec, etf, s_src = fc, SECTOR_ETF[fc], "finviz"
        ind, i_src = (fi, "finviz") if fi else ("", "")
        custom = False
        if t in ov:
            os_, oi = ov[t]
            if os_:
                oc = canonical_sector(os_)
                if oc:
                    sec, etf = oc, SECTOR_ETF[oc]
                else:
                    sec, custom = os_, True        # RS keeps the scraped ETF
                s_src = "override"
            if oi:
                ind, i_src = oi, "override"
        out[t] = Resolved(sector=sec, industry=ind, etf=etf, sector_source=s_src,
                          industry_source=i_src, custom_sector=custom)
    return out


def load_resolved() -> dict:
    """`resolve()` over the three files on disk."""
    from .sector_map import load_sector_map
    return resolve(load_sector_map(), load_store(), load_overrides())


def known_sectors(resolved: Optional[dict] = None) -> list:
    """The 11 sectors, then every custom sector in use, A-Z."""
    custom = sorted({r.sector for r in (resolved or {}).values()
                     if r.custom_sector and r.sector}, key=str.lower)
    if resolved is None:
        custom = sorted({s for s, _i in load_overrides().values()
                         if s and canonical_sector(s) is None}, key=str.lower)
    return list(SECTORS) + custom


def known_industries(resolved: Optional[dict] = None) -> list:
    """Every industry finviz or an override names, A-Z."""
    if resolved is None:
        names = {str(x).strip() for x in load_store().get(INDUSTRY, pd.Series(dtype=object))
                 if isinstance(x, str) and x.strip()}
        names |= {i for _s, i in load_overrides().values() if i}
    else:
        names = {r.industry for r in resolved.values() if r.industry}
    return sorted(names, key=str.lower)
