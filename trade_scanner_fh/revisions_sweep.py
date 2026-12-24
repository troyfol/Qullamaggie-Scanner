"""Estimate-revisions refresh (v9.0.0, Phase 5) — Qt-free engine.

Since 10.0.0 the weekly finviz sweep (`finviz_snapshot_fill`) brings the
revisions along with everything else on the page. This loop serves what asks
for them alone:

* the paced refresh (`Data -> Refresh Estimate Revisions...`,
  `refresh revisions`), staleness-ordered over the finviz-covered tickers;
* the per-run PASSER REFRESH, which refetches the tickers a scan's
  non-revision funnel kept, when their revisions are older than the row's
  Max fetch age.

Every fetch is the `ty=ea` page through `finviz_client.fetch_earnings`, so it
shares the process-wide finviz limiter (and pacing) with the earnings fill;
the plain quote page carries no estimate arrays (v9 Phase 0 probe), so there
is no lighter page to use. Only the revision history is stored —
`earnings_history.parquet` and the snapshot store are not written here.

Resumable by construction: each ticker's file is (re)written as it is
fetched, and the sweep orders by file age, so a stopped or aborted run picks
up with whatever is still stalest. Blocks pause, back off and finally abort,
like the attribute sweep, so a throttle never escalates.
"""
from __future__ import annotations

import dataclasses
import logging
import time
from typing import Callable, Iterable, Optional

from . import config, finviz_client, net, revisions_store as rs

log = logging.getLogger("scanner.revisions_sweep")

OK = "ok"
NETWORK = "network"              # no answer at all
NO_HISTORY = "no_history"        # page fine, no earningsRevisionsData
NOT_COVERED = "not_covered"      # finviz has no earnings page for it
BLOCKED = "blocked"
ERROR = "error"

_BLOCK_KINDS = {
    finviz_client.FAIL_RATE_LIMITED, finviz_client.FAIL_BLOCKED,
    finviz_client.FAIL_FORBIDDEN, finviz_client.FAIL_SERVER,
}


class _Stopped(Exception):
    pass


def covered_symbols() -> set:
    """Tickers finviz covers for earnings: any finviz row in the history
    store (source, or a merged EPS / revenue source), plus every ticker that
    already has a revisions file."""
    out = set(rs.last_fetch_times())
    try:
        from . import earnings_history as eh
        df = eh.load_earnings_history()
    except Exception as exc:
        log.warning("covered_symbols: earnings history unreadable: %s", exc)
        return out
    if df is None or df.empty:
        return out
    mask = None
    for col in ("source", "eps_source", "rev_source"):
        if col in df.columns:
            m = df[col].astype(str) == "finviz"
            mask = m if mask is None else (mask | m)
    if mask is not None:
        out |= {str(t).upper() for t in df.loc[mask, "ticker"].unique()}
    return out


def fetch_ages_days(symbols: Iterable[str], *, now: Optional[float] = None) -> dict:
    """{TICKER: days since its last revisions fetch, or None if never}."""
    now = time.time() if now is None else now
    times = rs.last_fetch_times()
    out = {}
    for s in symbols:
        t = times.get(str(s).upper())
        out[str(s).upper()] = None if t is None else (now - t) / 86400.0
    return out


def stale_symbols(symbols: Iterable[str], *, max_age_days: float,
                  skip: Optional[set] = None, now: Optional[float] = None) -> list:
    """`symbols` whose revisions were never fetched or are older than
    `max_age_days`, stalest first (never-fetched first, then by age)."""
    skip = {str(s).upper() for s in (skip or ())}
    ages = fetch_ages_days([s for s in symbols if str(s).upper() not in skip], now=now)
    stale = [(s, a) for s, a in ages.items() if a is None or a > max_age_days]
    stale.sort(key=lambda sa: (sa[1] is not None, -(sa[1] or 0.0), sa[0]))
    return [s for s, _a in stale]


def fetch_one(symbol: str) -> str:
    """Fetch one ticker's page and merge its revision history. Returns an
    outcome code; never raises."""
    from . import finviz_fill
    sym = (symbol or "").upper().strip()
    try:
        data = finviz_client.fetch_earnings(sym)
    except Exception as exc:
        log.debug("revisions fetch %s raised: %s", sym, exc)
        return ERROR
    _harvest_categories(sym)
    if data is None:
        kind = finviz_client.last_failure_kind()
        if kind == finviz_client.FAIL_EMPTY:
            rs.save(sym, None)          # mark the attempt (staleness order)
            return NOT_COVERED
        return (BLOCKED if kind in _BLOCK_KINDS
                else NETWORK if kind == finviz_client.FAIL_NETWORK else ERROR)
    n = finviz_fill.store_page_revisions(sym, data)
    if n is None:
        if finviz_client.last_revisions() is None:
            rs.save(sym, None)
            return NO_HISTORY
        return ERROR
    return OK


def _harvest_categories(sym: str) -> None:
    """Keep the sector and industry from the page just fetched (v9.0.0,
    Phase 11 follow-up). The revisions page is the same `ty=ea` quote page the
    earnings fill reads, header included; before this the sweep threw them
    away. Buffered into `sector_industry` (flushed at the end of the run);
    never raises."""
    try:
        cats = finviz_client.last_categories()
        if cats is not None:
            from . import sector_industry as _si
            _si.queue(sym, cats)
    except Exception as exc:                            # noqa: BLE001
        log.debug("revisions sweep sector/industry harvest failed for %s: %s", sym, exc)


def run_refresh(
    symbols: list,
    *,
    progress: Optional[Callable] = None,
    should_stop: Optional[Callable] = None,
    max_consecutive_blocks: Optional[int] = None,
    sleep: Callable = time.sleep,
) -> dict:
    """Refresh `symbols` in order. `progress(done, total, summary)` every 25
    tickers and at the end; `should_stop()` is polled before every fetch and
    during a pause. Returns the summary dict; ``finished`` says whether the
    whole list was gone through, ``why`` why not. 10.0.0: a lost internet
    connection is waited out and its tickers are asked again."""
    if max_consecutive_blocks is None:
        max_consecutive_blocks = config.FINVIZ_CONSEC_BLOCK_LIMIT
    todo = []
    seen = set()
    for s in symbols or ():
        s = str(s).upper().strip()
        if s and s not in seen:
            seen.add(s)
            todo.append(s)
    summary = {"requested": len(todo), "done": 0, OK: 0, NO_HISTORY: 0,
               NOT_COVERED: 0, BLOCKED: 0, NETWORK: 0, ERROR: 0, "stopped": False,
               "aborted": False, "finished": not todo}
    if not todo:
        return summary

    def stopped() -> bool:
        return should_stop is not None and should_stop()

    def hold(seconds: float) -> bool:
        slept = 0.0
        while slept < seconds:
            if stopped():
                return True
            step = min(2.0, seconds - slept)
            sleep(step)
            slept += step
        return stopped()

    watch = net.LossWatch(pause=hold)
    consecutive = 0
    block_events = 0
    pause = config.FINVIZ_INITIAL_BLOCK_PAUSE_SEC
    try:
        i = 0
        while i < len(todo):
            if stopped():
                summary["stopped"] = True
                break
            sym = todo[i]
            outcome = fetch_one(sym)
            summary[outcome] += 1
            i += 1
            summary["done"] = i
            state = watch.note(i - 1, outcome == NETWORK)
            if state == net.STOP:
                summary["stopped"] = stopped()
                if not summary["stopped"]:
                    summary.update(aborted=True, why="offline")
                raise _Stopped
            if state == net.BACK:
                summary[NETWORK] -= i - watch.first
                i = summary["done"] = watch.first
                continue
            if outcome == BLOCKED:
                consecutive += 1
                if consecutive >= max_consecutive_blocks:
                    block_events += 1
                    if block_events > config.FINVIZ_MAX_BLOCKS_PER_RUN:
                        log.warning("revisions refresh: %d block events — aborting",
                                    block_events)
                        summary.update(aborted=True, why="throttled")
                        raise _Stopped
                    log.warning("revisions refresh: %d consecutive blocks — pausing "
                                "%ds (block event %d/%d)", consecutive, pause,
                                block_events, config.FINVIZ_MAX_BLOCKS_PER_RUN)
                    if hold(pause):
                        summary["stopped"] = True
                        raise _Stopped
                    consecutive = 0
                    pause = min(pause * 2, config.FINVIZ_MAX_BLOCK_PAUSE_SEC)
            else:
                consecutive = 0
            if progress is not None and (i % 25 == 0 or i == len(todo)):
                try:
                    progress(i, len(todo), dict(summary))
                except Exception:
                    pass
        else:
            summary["finished"] = True
    except _Stopped:
        pass
    finally:
        try:
            from . import sector_industry as _si
            _si.flush()
        except Exception as exc:                        # noqa: BLE001
            log.debug("sector/industry flush after the revisions refresh failed: %s", exc)
    return summary


def eta_hours(n: int) -> float:
    """Rough wall time for `n` fetches at the shared finviz pacing."""
    return n * config.FINVIZ_MIN_INTERVAL_SEC / 3600.0


# ─────────────────────────────────────────────────────────────────────────
# The per-run passer refresh's scan-side helpers (v9.0.0, Phase 8: moved
# from gui/revisions_refresh so the headless run spec / CLI share them)
# ─────────────────────────────────────────────────────────────────────────

def _frev():
    from .filters import revisions as frev
    return frev


def live_specs(params_list) -> list:
    return [s for s in _frev().SPECS
            if any(s.is_live(p) for _lbl, p in params_list)]


def without_revisions(p):
    """`p` with every revision family off (the pre-pass funnel) — and the
    composite score off (v9.0.0, Phase 7): Keep top N on the pre-pass would
    rank without the revision factors and cut passers before their
    revisions were refreshed."""
    off = {}
    for s in _frev().SPECS:
        off[s.enabled_attr] = False
        off[s.display_attr] = False
    off["score_config"] = {}
    return dataclasses.replace(p, **off)


def max_fetch_age(params_list) -> int:
    """The strictest Max fetch age across the live revision families."""
    ages = [int(getattr(p, f"{s.prefix}_max_fetch_age"))
            for s in live_specs(params_list) for _lbl, p in params_list
            if s.is_live(p)]
    return min(ages) if ages else config.ESTIMATE_REVISIONS_STALE_DAYS
