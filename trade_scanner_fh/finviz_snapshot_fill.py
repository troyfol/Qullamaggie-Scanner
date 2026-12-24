"""The weekly finviz sweep (7.0.0; one sweep for everything since 10.0.0).

One request per ticker, to the `ty=ea` quote page, brings everything finviz has
on it: the attribute grid, the sector and industry, the estimate revisions, and
the reported quarters. Up to 9.7.2 two sweeps asked for the same page (and its
plain twin) one after the other, 13 + 5 hours a week, and neither looked at the
quarters: a report the calendars had lost was never noticed (RR, SIFY, VERU,
BUG-9.7.2-08). `run_sweep` now takes all of it, and stores the quarters of a
ticker only when they say something the store doesn't know (`KnownQuarters`).

**It is deliberately NOT chained into the market-open auto-update.** At the
default 4.0s pacing the in-scope universe takes hours, so it runs
weekly-by-staleness or on demand, never as a prerequisite.

A lost internet connection is waited out (`net.LossWatch`), a throttling finviz
is paused for and finally left alone, and a page layout that stopped making
sense ends the run. Whatever was not reached is still stale, so the next run
takes it first.

Skip-list policy, which differs from every other source here: a ticker is
auto-added ONLY when finviz answers with its definitive 404 + ``Ticker "X" not
found`` page, or when the OHLCV blacklist already excludes it. A 429, a 403 or
a challenge page means we were BLOCKED, which says nothing about coverage —
treating those as "uncovered" is how a skip list silently fills with perfectly
good tickers during a throttle.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import datetime
from typing import Callable, Iterable, Optional

import pandas as pd

from . import config, fill_framework, finviz_client, finviz_snapshot, net

log = logging.getLogger("scanner.finviz_snapshot_fill")

# Outcome codes, mirroring finviz_client's vocabulary so the two read alike.
OK = "ok"
NOT_FOUND = "not_found"          # definitive: safe to skip-list
BLOCKED = "blocked"              # 429 / 403 / 5xx / challenge — never skip-list
NETWORK = "network"
EMPTY = "empty_grid"             # 200 but no snapshot grid — layout suspect

_BLOCK_KINDS = frozenset({
    finviz_client.FAIL_RATE_LIMITED, finviz_client.FAIL_BLOCKED,
    finviz_client.FAIL_FORBIDDEN, finviz_client.FAIL_SERVER,
})


# ── What the page's quarters add ──────────────────────────────────────────

@dataclass
class KnownQuarters:
    """The recent quarters the earnings store has, to tell a page with news
    from the thousands that repeat it. Storing every page would rewrite
    148,000 rows, and the raw layer, each week for nothing."""

    rows: dict = field(default_factory=dict)   # {ticker: {period: (eps, rev, eps source, rev source)}}

    @classmethod
    def load(cls) -> Optional["KnownQuarters"]:
        """None when the store is there but can't be read: then nothing can be
        called new, and nothing could be stored."""
        from . import earnings_history as eh
        out = cls()
        df = eh.load_earnings_history()
        if df is None or df.empty:
            return None if df is None and eh.history_read_failed() else out
        since = pd.Timestamp.today().normalize() - pd.DateOffset(years=config.FINVIZ_SWEEP_NEWS_YEARS)
        df = df[df["period_ending"] >= since]
        src = df["source"].astype(str)
        eps_src = df["eps_source"].fillna(src).astype(str) if "eps_source" in df else src
        rev_src = df["rev_source"].fillna(src).astype(str) if "rev_source" in df else src
        for t, p, e, r, es, rs in zip(df["ticker"].astype(str), df["period_ending"],
                                      df["reported_eps"], df["reported_rev"], eps_src, rev_src):
            out.rows.setdefault(t, {})[p] = (e, r, es, rs)
        return out

    def news(self, ticker: str, rows: list) -> str:
        """What `rows` (a page's quarters, `finviz_fill` rows) add to the
        store, in a few words; "" when they add nothing."""
        known = self.rows.get(ticker) or {}
        since = pd.Timestamp.today().normalize() - pd.DateOffset(years=config.FINVIZ_SWEEP_NEWS_YEARS)
        for r in sorted(rows, key=lambda r: r["period_ending"], reverse=True):
            p = r["period_ending"]
            if p < since:
                break
            have = known.get(p)
            if have is None:
                if p > r["report_date"]:       # refused by the store: an impossible period
                    continue
                return f"new quarter {p:%Y-%m}"
            for name, value, mine, source in (("EPS", r["reported_eps"], have[0], have[2]),
                                              ("revenue", r["reported_rev"], have[1], have[3])):
                if value is None:
                    continue
                if pd.isna(mine):
                    return f"{name} for {p:%Y-%m}"
                if source == "finviz" and abs(value - mine) > max(0.005, 0.005 * abs(mine)):
                    return f"restated {name} for {p:%Y-%m}"
        return ""

    def newer(self, ticker: str, rows: list) -> bool:
        """10.0.1: do `rows` have a later quarter than the newest on file?"""
        mine = [p for p, have in (self.rows.get(ticker) or {}).items() if not pd.isna(have[0])]
        theirs = [r["period_ending"] for r in rows if r["reported_eps"] is not None
                  and r["period_ending"] <= r["report_date"]]
        return bool(theirs) and fill_framework.is_newer(max(theirs), max(mine, default=None))


# ── Who is due ────────────────────────────────────────────────────────────

@dataclass
class Due:
    todo: list                       # every ticker to ask, most out of date first
    revisions: set                   # ... whose estimate revisions are due
    sector_only: int = 0             # ... asked only for a sector / industry
    revisions_only: int = 0          # ... asked only for their revisions


def due(universe, *, skip: set, revisions_skip: Optional[set] = None,
        rechecks: Iterable[str] = (), gap: bool = False) -> Due:
    """The tickers one sweep asks: a stale or missing attribute row, no sector
    row yet, stale estimate revisions (`revisions_skip` given), and the old
    "not found" entries in `rechecks`, in that order. `gap`: only what has no
    row at all."""
    from . import revisions_sweep, sector_industry
    uni = [str(s).upper().strip() for s in universe if s and str(s).strip()]
    base = (finviz_snapshot.missing_symbols(uni, skip=skip) if gap
            else finviz_snapshot.stale_symbols(uni, skip=skip))
    have = set(base)
    try:
        sector = [s for s in sector_industry.missing_symbols(uni, skip=skip) if s not in have]
    except Exception as exc:                             # noqa: BLE001
        log.debug("sector/industry due list failed: %s", exc)
        sector = []
    have.update(sector)
    stale: list = []
    if revisions_skip is not None and not gap:
        try:
            # Only of tickers still in the universe: the history store also
            # covers names that stopped trading long ago.
            stale = revisions_sweep.stale_symbols(
                sorted(revisions_sweep.covered_symbols() & set(uni)),
                max_age_days=config.ESTIMATE_REVISIONS_REFETCH_DAYS, skip=revisions_skip)
        except Exception as exc:                         # noqa: BLE001
            log.warning("estimate revisions due list failed: %s", exc)
    extra = [s for s in stale if s not in have]
    have.update(extra)
    todo = base + sector + extra + [s for s in rechecks if s not in have]
    return Due(todo, set(stale), len(sector), len(extra))


# ── The sweep ─────────────────────────────────────────────────────────────

@dataclass
class Page:
    """One ticker's `ty=ea` page: its outcome and what was on it."""
    status: str
    rows: list = field(default_factory=list)          # past quarters, `finviz_fill` rows
    raw: list = field(default_factory=list)
    next_date: Optional[pd.Timestamp] = None
    unreadable: bool = False                          # served, but not understood


def fetch_page(symbol: str, *, cutoff: Optional[pd.Timestamp] = None) -> Page:
    """Fetch one ticker's page. The attributes, the sector and the revisions
    are buffered for their own stores by the shared fetch
    (`finviz_fill._fetch_one_ticker`); the quarters come back in the Page."""
    from . import finviz_fill
    now = datetime.now()
    if cutoff is None:
        cutoff = pd.Timestamp(now).normalize() - pd.DateOffset(years=config.EARNINGS_HISTORY_YEARS)
    r = finviz_fill._fetch_one_ticker(symbol, cutoff=cutoff, now=now)
    if r.not_found:
        return Page(NOT_FOUND)
    if r.failure in _BLOCK_KINDS:
        return Page(BLOCKED)
    if r.failure is None or r.is_empty or r.failure == finviz_client.FAIL_PARSE:
        bad = r.failure == finviz_client.FAIL_PARSE or not r.snapshot
        return Page(OK if r.snapshot else EMPTY, r.rows, r.raw_records, r.next_date, bad)
    return Page(NETWORK)              # no answer, an unclear 404, an oversized page


class _Quarters:
    """Stores the quarters (and next report dates) a sweep comes across."""

    def __init__(self, no_quarters: Optional[set], on_covered: Optional[Callable]):
        self.off = {s.upper() for s in (no_quarters or ())}
        self.known = KnownQuarters.load() if no_quarters is not None else None
        self.on_covered = on_covered
        self.pending: dict = {}
        self.raw: list = []
        self.next_dates: dict = {}
        self.changed: set = set()
        self.newer: set = set()                    # ... of them, those with a later quarter
        self.dated: set = set()
        self.run_id = None

    def take(self, sym: str, page: Page) -> None:
        if self.known is None or sym in self.off:
            return
        if page.next_date is not None:
            self.next_dates[sym] = page.next_date
            self.dated.add(sym)
        if page.rows:
            if self.on_covered is not None:
                self.on_covered(sym)
            what = self.known.news(sym, page.rows)
            if what:
                log.info("finviz sweep: %s has a %s", sym, what)
                self.pending[sym] = page.rows
                self.raw.extend(page.raw)
                self.changed.add(sym)
                if self.known.newer(sym, page.rows):
                    self.newer.add(sym)
        if len(self.pending) >= config.FILL_FLUSH_EVERY:
            self.save()

    def save(self) -> None:
        from . import earnings_raw, finviz_fill
        if self.pending and fill_framework.flush_pending_to_disk(self.pending, source="finviz"):
            self.pending = {}
        if self.raw:
            self.run_id = self.run_id or earnings_raw.new_run_id()
            try:
                earnings_raw.append_finviz_rows(self.raw, self.run_id)
            except Exception as exc:                     # noqa: BLE001
                log.warning("Finviz raw-layer write failed: %s", exc)
            self.raw = []
        if self.next_dates and finviz_fill._flush_next_dates_to_cache(self.next_dates, datetime.now()):
            self.next_dates = {}

    def finish(self) -> None:
        if self.known is None:
            return
        self.save()
        if self.pending:
            log.error("finviz sweep: the quarters of %d ticker(s) could not be stored "
                      "(earnings_history.parquet can't be read); the next run asks again",
                      len(self.pending))
            self.changed -= set(self.pending)
            self.newer -= set(self.pending)
        fill_framework.finalize_fill(sorted(self.changed))
        rest = sorted(self.dated - self.changed)
        if rest:
            from .earnings_reconcile import reconcile_earnings_dates
            reconcile_earnings_dates(affected_tickers=rest)


def run_sweep(
    symbols: list,
    *,
    skip: Optional[set] = None,
    revisions_due: Iterable[str] = (),
    no_quarters: Optional[set] = None,
    on_not_found: Optional[Callable] = None,
    on_covered: Optional[Callable] = None,
    progress: Optional[Callable] = None,
    should_stop: Optional[Callable] = None,
    max_consecutive_blocks: Optional[int] = None,
) -> dict:
    """Sweep `symbols` and report a summary dict.

    `skip` is the combined skip set the caller assembles — the snapshot skip
    list UNION the OHLCV blacklist, per the rule that anything OHLCV gave up
    on is not worth a finviz request either.

    `no_quarters`: tickers whose quarters are not wanted (funds, foreign
    shares, blacklisted ones); None leaves the earnings stores alone
    altogether. `on_covered(sym)` is called for a ticker that has quarters, so
    the caller can take it off the earnings skip list. `on_not_found(sym)` is
    called only for the definitive 404, and is how the caller grows the
    attribute skip list.

    A ticker that got no usable answer is asked once more at the end. The
    summary's ``finished`` is True only when the whole list was gone through;
    ``why`` says why not (``throttled``, ``layout``, ``offline``).
    """
    from . import revisions_store
    skip = {s.upper() for s in (skip or set())}
    limit = (config.FINVIZ_CONSEC_BLOCK_LIMIT if max_consecutive_blocks is None
             else max_consecutive_blocks)
    stopped = should_stop or (lambda: False)
    revisions_due = {s.upper() for s in revisions_due}
    todo = [s.upper().strip() for s in symbols if s and str(s).strip()]
    todo = [s for s in todo if s not in skip]

    summary = {"requested": len(todo), "ok": 0, "not_found": 0, "blocked": 0, "network": 0,
               "empty_grid": 0, "written": 0, "quarters": 0, "stopped": False,
               "aborted": False, "finished": False}
    if not todo:
        summary["finished"] = True
        return summary

    def hold(seconds) -> bool:
        return fill_framework.pause(seconds, stopped)

    def end(why: str) -> None:
        summary["aborted"], summary["why"] = True, why

    quarters = _Quarters(no_quarters, on_covered)

    def save() -> None:
        """Before a long wait: a stop during it keeps everything fetched."""
        finviz_snapshot.flush_queue()
        quarters.save()

    watch = net.LossWatch(pause=hold, before=save)
    blocks_in_a_row = block_events = unreadable = 0
    wait = config.FINVIZ_INITIAL_BLOCK_PAUSE_SEC
    again: dict = {}                     # {ticker: outcome}, asked once more at the end
    second_try = False
    i = 0
    try:
        while True:
            if i >= len(todo):
                if second_try or not again:
                    summary["finished"] = True
                    break
                second_try = True
                log.info("finviz sweep: asking %d ticker(s) without a usable answer again",
                         len(again))
                for outcome in again.values():
                    summary[outcome] -= 1
                todo += list(again)
                again = {}
                if hold(config.FILL_SECOND_TRY_PAUSE_SEC):
                    summary["stopped"] = True
                    break
            if stopped():
                summary["stopped"] = True
                break
            sym = todo[i]
            page = fetch_page(sym)
            summary[page.status] += 1
            unreadable += page.unreadable

            if page.status in (OK, EMPTY):
                blocks_in_a_row = 0
                quarters.take(sym, page)
                if sym in revisions_due and not page.rows:
                    # Nothing to keep; mark the attempt (staleness order).
                    revisions_store.save(sym, None)
            elif page.status == NOT_FOUND:
                # Definitive non-coverage. Does NOT count toward the block
                # streak — a cluster of dead tickers must not look like a
                # throttle and trip the backoff.
                blocks_in_a_row = 0
                if on_not_found is not None:
                    on_not_found(sym)
            elif not second_try:
                again[sym] = page.status

            state = watch.note(i, page.status == NETWORK)
            if state == net.STOP:
                summary["stopped"] = stopped()
                if not stopped():
                    end("offline")
                break
            if state == net.BACK:             # the connection was gone, and is back
                for s in todo[watch.first:i + 1]:
                    if again.pop(s, None) or second_try:
                        summary[NETWORK] -= 1
                i = watch.first
                continue

            if (i + 1 >= config.PARSE_SPIKE_MIN_SAMPLE
                    and unreadable * 100.0 >= config.PARSE_SPIKE_FAIL_PCT * (i + 1)):
                log.error("finviz sweep: %d of %d pages could not be read - finviz has likely "
                          "changed its page; stopping (nothing was skip-listed for it)",
                          unreadable, i + 1)
                end("layout")
                break

            if page.status == BLOCKED:
                blocks_in_a_row += 1
                if blocks_in_a_row >= limit:
                    block_events += 1
                    if block_events > config.FINVIZ_MAX_BLOCKS_PER_RUN:
                        # Finviz is throttling persistently. Continuing makes
                        # the block longer and puts the earnings fill — which
                        # shares the same origin — at risk. Abort and let the
                        # next sweep resume from staleness.
                        log.warning("finviz sweep: %d block events — aborting this run.",
                                    block_events)
                        end("throttled")
                        break
                    log.warning("finviz sweep: %d consecutive blocks — pausing %ds "
                                "(block event %d/%d)", blocks_in_a_row, wait, block_events,
                                config.FINVIZ_MAX_BLOCKS_PER_RUN)
                    save()
                    if hold(wait):
                        summary["stopped"] = True
                        break
                    blocks_in_a_row = 0
                    wait = min(wait * 2, config.FINVIZ_MAX_BLOCK_PAUSE_SEC)

            i += 1
            if progress is not None and (i % 25 == 0 or i == len(todo)):
                try:
                    progress(i, len(todo), {**summary, "written": summary["ok"],
                                            "quarters": len(quarters.changed)})
                except Exception:                        # noqa: BLE001
                    pass
    finally:
        # Always flush: a stopped or crashed sweep must keep the requests it
        # already spent.
        finviz_snapshot.flush_queue()
        try:
            quarters.finish()
        except Exception as exc:                         # noqa: BLE001
            log.error("finviz sweep: storing the quarters failed: %s", exc, exc_info=True)
        summary["written"] = summary["ok"]
        summary["quarters"] = len(quarters.changed)
        summary["newer_quarters"], summary["newer"] = len(quarters.newer), sorted(quarters.newer)
    return summary
