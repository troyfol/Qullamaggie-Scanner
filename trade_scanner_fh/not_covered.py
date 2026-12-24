"""What each source had nothing for, and putting it on that source's skip list
(10.0.1) - Qt-free.

The owner asked for it on 2026-12-24: the end-of-refresh account names the
tickers a source doesn't cover, but adding them to its skip list meant going
through the app's menus, by whole groups. Now the finished-jobs window has a
button per source (`gui/report_window.py`), and the app the same list under
Data > Not-Covered Tickers (`gui/not_covered_dialog.py`).

Where the tickers come from:

* a finished run: the refresh writes every ticker a source had nothing for in
  its report (`not_covered`, since 10.0.1). For an older run it is the
  source's failure file, when that is from the same run, else the first 25 of
  each kind the report names;
* in the app: each source's last fill (its failure file) and the tickers it had
  nothing for that are to be asked again (`asks`).

A company that does report is listed too, but never ticked for you: on
2026-12-24 zacks.com had empty tables for 65 of those, because its own data was
incomplete. What is added here is the owner's own choice (`skiplists.MANUAL`):
no refresh asks about it again, until it is taken off the list.
"""
from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import Iterable, Optional

from . import failure_kinds, skiplists

log = logging.getLogger("scanner.gui")

SOURCES = ("zacks", "finviz", "finnhub", "ohlcv")
NAMES = {"zacks": "Zacks", "finviz": "Finviz", "finnhub": "Finnhub", "ohlcv": "Prices"}
LIST_NAMES = {"zacks": "Zacks skip list", "finviz": "Finviz skip list",
              "finnhub": "Finnhub skip list", "ohlcv": "ticker blacklist"}
WHAT_IT_DOES = {
    "zacks": "Only Zacks earnings fills skip a ticker on this list. Prices, the other "
             "sources and scans still have it.",
    "finviz": "Only Finviz earnings fills skip a ticker on this list. Prices, Finviz "
              "attributes, the other sources and scans still have it.",
    "finnhub": "Only Finnhub earnings fills skip a ticker on this list. Prices, the other "
               "sources and scans still have it.",
    "ohlcv": "The ticker blacklist counts for EVERY source: no more prices, earnings or "
             "attributes for a ticker on it. A failed price request alone is no reason; "
             "look at the date of its last price.",
}
NO_PRICES = "no prices came"
_KIND_SAID = {"not_found": "not found", "empty": "nothing on file there",
              "forbidden": "not in the plan", "http_4xx": "page refused",
              "rejected_symbol": "not a symbol to ask for"}
_DETAIL_SAID = {"Zacks does not know this symbol": "doesn't know the symbol",
                "no EPS or revenue tables": "no earnings numbers"}

YOURS, APPS = "yours", "app's"          # who put a ticker on the list


@dataclass(frozen=True)
class Row:
    ticker: str
    said: str                            # the source's answer, in words
    on_list: str = ""                    # "", APPS or YOURS
    reported: Optional[date] = None      # its newest report with a real date, any source
    lately: bool = False                 # ... is recent: it does report
    last_price: Optional[date] = None    # (prices only)

    @property
    def can_add(self) -> bool:
        return self.on_list != YOURS

    @property
    def suggested(self) -> bool:
        """Ticked from the start: nothing speaks against it."""
        return not self.on_list and not self.lately


def _said(kind: str, detail: str = "") -> str:
    detail = (detail or "").strip()
    if detail in _DETAIL_SAID:
        return _DETAIL_SAID[detail]
    if detail and detail != kind:
        return detail
    return _KIND_SAID.get(kind, kind.replace("_", " "))


def _permanent(by_kind: dict, details: Optional[dict] = None) -> dict:
    """`{ticker: what the source said}` of the kinds that are an answer."""
    details = details or {}
    return {str(t): _said(kind, details.get(t, ""))
            for kind, tickers in (by_kind or {}).items()
            if failure_kinds.classify(kind) == failure_kinds.PERMANENT
            for t in tickers or ()}


# ── a finished run ──────────────────────────────────────────────────────────

def _sources_of(step: dict) -> dict:
    counts = step.get("counts") or {}
    found = counts.get("sources") or ({counts["source"]: counts} if counts.get("source") else {})
    return {k: v for k, v in found.items() if isinstance(v, dict)}


def _same_run(run_at: str, record: dict) -> bool:
    try:
        at = datetime.fromisoformat(run_at)
        begun = datetime.fromisoformat(str(record.get("started")))
        done = datetime.fromisoformat(str(record.get("finished")))
    except (TypeError, ValueError):
        return False
    return begun <= at <= done + timedelta(minutes=5)


def of_run(entry: dict) -> dict:
    """`{source: {ticker: what it said}}` of one finished run (an entry of
    `job_report.unseen`), only sources that had something not covered."""
    out: dict = {}
    record, report = entry.get("record") or {}, entry.get("output") or {}
    for step in report.get("steps") or []:
        if not isinstance(step, dict):
            continue
        for name, src in _sources_of(step).items():
            if name not in SOURCES:
                continue
            full = src.get("not_covered")
            if isinstance(full, dict):
                got = {str(t): _said(str(d), str(d)) for t, d in full.items()}
            else:
                got = _permanent(src.get("failures") or {})
                if got:                          # a run of before 10.0.1
                    from .earnings_history import load_source_failures
                    by_kind, details, run_at = load_source_failures(name)
                    if _same_run(run_at, record):
                        got = _permanent(by_kind, details) or got
            if got:
                out.setdefault(name, {}).update(got)
        if step.get("name") == "ohlcv":
            failed = (step.get("counts") or {}).get("failed")
            if isinstance(failed, list) and failed:
                out["ohlcv"] = {str(t): NO_PRICES for t in failed}
    return {s: out[s] for s in SOURCES if s in out}


# ── what the app shows ──────────────────────────────────────────────────────

def latest(*, price_errors: Iterable[str] = ()) -> dict:
    """The same for the app: each source's last fill, the tickers it is still
    to be asked about again, and the last price update's failures
    (`price_errors`, else those of the newest finished refresh)."""
    from . import asks
    from .earnings_history import load_source_failures
    out: dict = {}
    for name in ("zacks", "finviz", "finnhub"):
        by_kind, details, _run_at = load_source_failures(name)
        got = {t: "had nothing yet" for t in asks.asked_before(name)}
        got.update(_permanent(by_kind, details))
        if got:
            out[name] = got
    failed = [str(t) for t in price_errors] or _last_price_errors()
    if failed:
        out["ohlcv"] = {t: NO_PRICES for t in failed}
    return out


def _last_price_errors(days: int = 7) -> list:
    from . import job_report
    try:
        runs = job_report.unseen(since=datetime.now() - timedelta(days=days))
    except Exception as exc:                              # noqa: BLE001
        log.debug("last price failures not read: %s", exc)
        return []
    for entry in reversed(runs):
        got = [s for s in (entry.get("output") or {}).get("steps") or []
               if isinstance(s, dict) and s.get("name") == "ohlcv" and s.get("status") != "skipped"]
        if got:
            return list(of_run(entry).get("ohlcv") or {})
    return []


# ── one source's list ───────────────────────────────────────────────────────

def rows(source: str, tickers: dict) -> list:
    """The tickers with what helps to decide: the ones to add first, then the
    companies that do report, then those on the list already."""
    from . import asks
    path, fmt, label = skiplists.FILES[source]
    entries = skiplists.BlacklistManager(path(), fmt=fmt, label=label).load_entries()
    reports = {}
    if source != "ohlcv":
        try:
            reports = asks._reported().get("dated", {})
        except Exception as exc:                          # noqa: BLE001
            log.debug("report dates not read: %s", exc)
    out = []
    for raw, said in tickers.items():
        t = skiplists.normalize_ticker(raw)
        if not t:
            continue
        mark = ""
        if t in entries:
            mark = YOURS if fmt == "csv" or entries[t][1] == skiplists.MANUAL else APPS
        if source == "ohlcv":
            out.append(Row(t, said, mark, last_price=_last_price(t)))
            continue
        last = reports.get(t)
        out.append(Row(t, said, mark, last.date() if last is not None else None,
                       lately=asks.reporting(t)))
    return sorted(out, key=lambda r: (bool(r.on_list), r.lately, r.ticker))


def _last_price(ticker: str) -> Optional[date]:
    from .data_engine import _footer_span, _parquet_path
    try:
        p = _parquet_path(ticker)
        span = _footer_span(p) if p.exists() else None
        return span[1].date() if span else None
    except Exception as exc:                              # noqa: BLE001
        log.debug("last price of %s: %s", ticker, exc)
        return None


def suggested(source: str, row: Row) -> bool:
    """Ticked from the start? Never for prices: that list counts everywhere."""
    return source != "ohlcv" and row.suggested


def add(source: str, tickers: Iterable[str]) -> tuple:
    """Put `tickers` on `source`'s skip list as the owner's own choice.
    `(new, already there by the app and the owner's now)`; raises OSError when the
    file can't be written, with nothing changed."""
    from . import asks
    new, taken = skiplists.add_manual(source, tickers)
    if source != "ohlcv":
        asks.forget(source, new + taken)
    log.info("%s: %d ticker(s) added by hand%s", LIST_NAMES[source], len(new),
             f", {len(taken)} of the app's kept there for good" if taken else "")
    return new, taken
