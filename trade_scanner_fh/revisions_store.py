"""Analyst estimate revisions store (v9.0.0, Phase 5).

Finviz's consensus history — the `earningsRevisionsData` array on the
`quote.ashx?t=SYM&ty=ea` page every finviz earnings fetch already downloads —
kept per ticker under ``scanner_data/estimate_revisions/<TICKER>.parquet``.
`earnings_history.parquet` is untouched; nothing here is duplicated into
`earnings_raw/`.

One record per (fiscal period, estimate type, estimate date):

    fiscal_period            "2026Q3" / "2026FY" (finviz's label)
    period_ending            day-1 of the fiscal-end month, from the page's
                             earningsData / earningsAnnualData `fiscalEndDate`
                             (the cross-source key earnings_history uses)
    estimate_type            E adjusted EPS, R GAAP EPS, S sales
    estimate_date            the record's date (finviz writes records at
                             irregular gaps, median 1-25 days by ticker)
    relative_fiscal_period   1 = the next period to report (quarter) / the
                             current unreported fiscal year; rolls the day
                             after the prior report
    n_estimates, up_revisions, down_revisions
                             analyst count; up / down revisions over a
                             75-day window (Phase 0 probe)
    mean, high, low          consensus
    price                    the close on the record's date, split-adjusted
                             but NOT dividend-adjusted
    fetched_at               UTC time of the fetch that supplied the record

Merge, never replace: a fetch supersedes only the span it covers, per series
(fiscal_period, estimate_type) — existing records of that series between the
new records' first and last date are dropped (finviz no longer lists them),
everything outside that span, and every series the fetch did not carry, is
kept. Writes are atomic (`config.atomic_write_parquet`) and serialised by a
process-wide lock; a single app instance is enforced elsewhere
(`single_instance.py`).

Splits: finviz restates this history only partly after a split (open periods,
for the year before the ex-date, with stray unrestated days; reported periods
usually not at all). The store keeps what finviz sends; the scan never
differences per-share values near a split (`revisions_metrics`).
"""
from __future__ import annotations

import logging
import os
import re
import threading
import time
from pathlib import Path
from typing import Iterable, Optional

import numpy as np
import pandas as pd

from . import config

log = logging.getLogger("scanner.revisions")

TYPE_ADJ_EPS = "E"
TYPE_GAAP_EPS = "R"
TYPE_SALES = "S"
TYPES = (TYPE_ADJ_EPS, TYPE_GAAP_EPS, TYPE_SALES)

COLUMNS = (
    "fiscal_period", "period_ending", "estimate_type", "estimate_date",
    "relative_fiscal_period", "n_estimates", "up_revisions", "down_revisions",
    "mean", "high", "low", "price", "fetched_at",
)
KEY = ("fiscal_period", "estimate_type", "estimate_date")
SERIES = ("fiscal_period", "estimate_type")

_DTYPES = {
    "fiscal_period": "object",
    "period_ending": "datetime64[ns]",
    "estimate_type": "object",
    "estimate_date": "datetime64[ns]",
    "relative_fiscal_period": "int16",
    "n_estimates": "Int16",
    "up_revisions": "Int16",
    "down_revisions": "Int16",
    "mean": "float64",
    "high": "float64",
    "low": "float64",
    "price": "float64",
    "fetched_at": "datetime64[ns, UTC]",
}

# finviz field -> store column
_FIELDS = {
    "fiscalPeriod": "fiscal_period",
    "estimateType": "estimate_type",
    "estimateDate": "estimate_date",
    "relativeFiscalPeriod": "relative_fiscal_period",
    "estimates": "n_estimates",
    "upRevisions": "up_revisions",
    "downRevisions": "down_revisions",
    "mean": "mean",
    "high": "high",
    "low": "low",
    "price": "price",
}

_SAFE_TICKER_RE = re.compile(r"[^A-Z0-9.\-]")
_WRITE_LOCK = threading.Lock()


# ─────────────────────────────────────────────────────────────────────────
# Paths
# ─────────────────────────────────────────────────────────────────────────

def revisions_dir() -> Path:
    """Resolved at call time, so a test's redirect applies."""
    return config.ESTIMATE_REVISIONS_DIR


def path_for(symbol: str) -> Path:
    """The ticker's parquet. Whitelisted like the OHLCV path
    (`data_engine._parquet_path`) so a tainted symbol cannot escape the
    folder."""
    clean = _SAFE_TICKER_RE.sub("", (symbol or "").upper()) or "INVALID"
    return revisions_dir() / f"{clean}.parquet"


# ─────────────────────────────────────────────────────────────────────────
# Frames
# ─────────────────────────────────────────────────────────────────────────

def empty_frame(columns: Optional[Iterable[str]] = None) -> pd.DataFrame:
    cols = list(columns) if columns else list(COLUMNS)
    return pd.DataFrame({c: pd.Series(dtype=_DTYPES[c]) for c in cols})


def _canonical(df: pd.DataFrame) -> pd.DataFrame:
    """Column order, dtypes, one row per key, sorted by series then date."""
    out = df.reindex(columns=list(COLUMNS))
    for c, dt in _DTYPES.items():
        if c == "fetched_at":
            out[c] = pd.to_datetime(out[c], utc=True, errors="coerce").astype(dt)
        elif dt.startswith("datetime"):
            out[c] = pd.to_datetime(out[c], errors="coerce").astype(dt)
        elif dt != "object" and str(out[c].dtype) != dt:
            out[c] = out[c].astype(dt)
    out = out.drop_duplicates(list(KEY), keep="last")
    out = out.sort_values(["estimate_type", "fiscal_period", "estimate_date"],
                          kind="mergesort")
    return out.reset_index(drop=True)


def _fiscal_end_map(*arrays) -> dict:
    """fiscalPeriod -> day-1 of its fiscal-end month (first seen wins)."""
    ends: dict = {}
    for arr in arrays:
        for e in arr or ():
            if not isinstance(e, dict):
                continue
            fp, fe = e.get("fiscalPeriod"), e.get("fiscalEndDate")
            if not fp or not fe or fp in ends:
                continue
            ts = pd.to_datetime(fe, errors="coerce")
            if not pd.isna(ts):
                ends[str(fp)] = pd.Timestamp(ts).normalize().replace(day=1)
    return ends


def normalize_page(
    revisions,
    earnings_data=None,
    annual_data=None,
    *,
    fetched_at=None,
) -> pd.DataFrame:
    """finviz `earningsRevisionsData` (+ the page's earningsData /
    earningsAnnualData for the fiscal-end dates) -> store records.

    Drops records without a fiscal period, a known estimate type, a date or a
    relative period; non-finite numbers become NaN. Never raises on content.
    """
    recs = [r for r in (revisions or ()) if isinstance(r, dict)]
    if not recs:
        return empty_frame()
    raw = pd.DataFrame.from_records(recs)
    df = pd.DataFrame(index=raw.index)
    for src, dst in _FIELDS.items():
        df[dst] = raw[src] if src in raw.columns else None
    df["fiscal_period"] = df["fiscal_period"].map(
        lambda v: str(v).strip() or None if isinstance(v, str) else None)
    df["estimate_type"] = df["estimate_type"].map(
        lambda v: v if v in TYPES else None)
    df["estimate_date"] = pd.to_datetime(
        df["estimate_date"], errors="coerce", utc=True).dt.tz_localize(None).dt.normalize()
    for c in ("relative_fiscal_period", "n_estimates", "up_revisions",
              "down_revisions", "mean", "high", "low", "price"):
        v = pd.to_numeric(df[c], errors="coerce").astype("float64")
        df[c] = v.where(np.isfinite(v))
    keep = (df["fiscal_period"].notna() & df["estimate_type"].notna()
            & df["estimate_date"].notna() & df["relative_fiscal_period"].notna())
    df = df.loc[keep].copy()
    if df.empty:
        return empty_frame()
    for c in ("n_estimates", "up_revisions", "down_revisions"):
        v = df[c]
        df[c] = v.where(v.isna() | ((v >= -32768) & (v <= 32767))).round()
    ends = _fiscal_end_map(earnings_data, annual_data)
    df["period_ending"] = pd.to_datetime(df["fiscal_period"].map(ends))
    ts = pd.Timestamp.now(tz="UTC") if fetched_at is None else pd.Timestamp(fetched_at)
    if ts.tzinfo is None:
        ts = ts.tz_localize("UTC")
    df["fetched_at"] = ts.tz_convert("UTC")
    return _canonical(df)


# ─────────────────────────────────────────────────────────────────────────
# Merge
# ─────────────────────────────────────────────────────────────────────────

def merge(existing: Optional[pd.DataFrame], new: Optional[pd.DataFrame]) -> pd.DataFrame:
    """Merge `new` into `existing` by the span rule (module docstring)."""
    if new is None or new.empty:
        return _canonical(existing) if existing is not None and not existing.empty \
            else empty_frame()
    if existing is None or existing.empty:
        return _canonical(new)
    spans = (new.groupby(list(SERIES), sort=False)["estimate_date"]
             .agg(["min", "max"]).reset_index())
    ex = existing.reset_index(drop=True)
    joined = ex[list(SERIES) + ["estimate_date"]].merge(
        spans, on=list(SERIES), how="left")
    inside = (joined["min"].notna()
              & (joined["estimate_date"] >= joined["min"])
              & (joined["estimate_date"] <= joined["max"])).to_numpy()
    kept = ex.loc[~inside]
    return _canonical(pd.concat([kept, new], ignore_index=True))


# ─────────────────────────────────────────────────────────────────────────
# IO
# ─────────────────────────────────────────────────────────────────────────

class StoreReadError(RuntimeError):
    """An existing file could not be read (never raised by `load`)."""


def _read(path: Path, columns=None) -> pd.DataFrame:
    try:
        return pd.read_parquet(path, columns=list(columns) if columns else None)
    except FileNotFoundError:
        raise
    except Exception as exc:
        raise StoreReadError(f"{path.name}: {exc}") from exc


def load(symbol: str, columns: Optional[Iterable[str]] = None) -> pd.DataFrame:
    """The ticker's records (empty frame when there is no file or it is
    unreadable — a scan never fails on this store)."""
    path = path_for(symbol)
    try:
        return _read(path, columns)
    except FileNotFoundError:
        return empty_frame(columns)
    except StoreReadError as exc:
        log.warning("estimate revisions unreadable, treated as empty: %s", exc)
        return empty_frame(columns)


def save(symbol: str, records: Optional[pd.DataFrame]) -> int:
    """Merge `records` (from `normalize_page`) into the ticker's file and
    write it atomically. Returns the file's row count afterwards.

    An empty `records` (the page carried no history) still marks the fetch:
    an existing file is kept as is and touched, a missing one is written
    empty, so the sweep's staleness order sees the ticker as fetched.

    An existing file that cannot be read is moved aside
    (``<TICKER>.unreadable-<epoch>.parquet``), never overwritten, and logged.
    """
    path = path_for(symbol)
    with _WRITE_LOCK:
        existing = None
        if path.exists():
            try:
                existing = _read(path)
            except FileNotFoundError:
                existing = None
            except StoreReadError as exc:
                aside = path.with_name(
                    f"{path.stem}.unreadable-{int(time.time())}.parquet")
                try:
                    path.replace(aside)
                    log.warning("estimate revisions: %s — moved to %s", exc, aside.name)
                except OSError as mv_exc:
                    log.error("estimate revisions: %s and could not be moved "
                              "aside (%s) — not written", exc, mv_exc)
                    return -1
        if (records is None or records.empty) and existing is not None:
            try:
                os.utime(path, None)
            except OSError:
                pass
            return len(existing)
        merged = merge(existing, records)
        path.parent.mkdir(parents=True, exist_ok=True)
        config.atomic_write_parquet(merged, path, engine="pyarrow", index=False)
        return len(merged)


def last_fetch_times() -> dict:
    """{TICKER: last fetch epoch seconds} from the files' modification times —
    one directory scan, no parquet reads (the sweep orders by this)."""
    out: dict = {}
    root = revisions_dir()
    try:
        with os.scandir(root) as it:
            for entry in it:
                name = entry.name
                if not name.endswith(".parquet") or ".unreadable-" in name:
                    continue
                try:
                    out[name[:-len(".parquet")].upper()] = entry.stat().st_mtime
                except OSError:
                    continue
    except FileNotFoundError:
        return {}
    return out


def file_mtime_ns(symbol: str) -> Optional[int]:
    try:
        return path_for(symbol).stat().st_mtime_ns
    except OSError:
        return None
