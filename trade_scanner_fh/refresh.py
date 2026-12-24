"""Data refreshes without the app window (9.4.0) — Qt-free.

`Trade_Scanner_CLI refresh <target>` and a scheduled refresh job run these;
so does the app itself when a scheduled refresh is handed to it while it is
open, and the app's Command tab. Every target mirrors the Data-menu action it
is named after, using the same fill functions:

* `daily` — what the app does when you open it: the store passes, the
  universe (7-day guard), the OHLCV update (skipped when no close has
  happened since the last one), the split artifacts, the Nasdaq calendar
  sweep (once a day; the Yahoo slice after it), the earnings smart refresh
  (finviz, then zacks). If the newest session came back without prices, another
  try at those tickers, repeated for a while in a background job (9.7.0).
  Then, when due, the weekly Finviz sweep the app OFFERS at launch (attributes,
  estimate revisions and new quarters from one page per ticker, ~11 h) — owner
  decision 2026-12-11; `--no-sweeps` leaves it out. 10.0.0: when Yahoo has no
  prices of the newest session yet, the calendar and the earnings go first; a
  Zacks step that had to stop is tried once more at the end.
* `universe`, `ohlcv` (`--force`, `--missing-only`, `--deep N`), `splits`,
  `nasdaq`, `yahoo-dates`, `earnings` (the smart refresh), `zacks` /
  `finviz` / `finnhub` (`--mode bulk|gap`, or `--tickers`), `reconcile`,
  `sector-map` (`--mode bulk|gap`), `attributes` (`--mode stale|gap`),
  `revisions`.

Nobody can answer a dialog here, so where the app would ask:
* an earnings smart refresh over ZACKS_SMART_REFRESH_BULK_THRESHOLD tickers
  is skipped and reported (`--allow-bulk` runs it);
* a Zacks block gets new cookies from Firefox, out of sight, and carries on
  (9.5.0, `zacks_browser`; before, it stopped Zacks). When that doesn't work
  - a CAPTCHA nobody answers, no Firefox - Zacks alone stops and is reported;
* no Zacks cookies / no Finnhub key: that source is skipped and reported;
* a store whose schema version doesn't match this build is refused.

The caller holds the store's one-copy guard (`single_instance.hold`); this
module never takes it. Progress goes to `refresh_state` (status file), a
stop request is honoured at the next ticker, and every line goes to
`logs/refresh_<stamp>.log`.
"""
from __future__ import annotations

import logging
import threading
import time
import traceback
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
from typing import Callable, Optional

from . import app_prefs, config, failure_kinds, job_progress, net, refresh_state, skiplists
from .awake import keep_awake

log = logging.getLogger("scanner.refresh")

EXIT_OK, EXIT_ERROR, EXIT_REFUSED, EXIT_STORE = 0, 1, 3, 4
STATUS_EVERY_SEC = 2.0
STOP_POLL_SEC = 2.0
STEP_LOOK_SEC = 5.0              # how often a running step is looked at
ZACKS_DELAY_SEC = 1.5            # the app's ZacksFillWorker defaults
ZACKS_CONSEC_ERROR_LIMIT = 5
BACKOFF_THRESHOLD, BACKOFF_WAIT, MAX_RETRIES = 10, 30, 3   # the app's session defaults
RUN_LABEL = "scheduled refresh"  # names the run in the suspect-session record


class RefreshError(Exception):
    def __init__(self, message: str, code: int = EXIT_ERROR):
        super().__init__(message)
        self.code = code


@dataclass
class Target:
    name: str
    title: str
    help: str
    modes: tuple = ()


TARGETS = {t.name: t for t in (
    Target("daily", "Daily refresh",
           "what the app does at launch, then the weekly sweeps when due"),
    Target("universe", "Universe refresh", "the ticker universe (7-day guard; --force)"),
    Target("ohlcv", "OHLCV update",
           "prices: the launch update (--force, --missing-only, --deep N, --tickers)"),
    Target("splits", "Split artifacts", "rebuild the split seam list and momentum anchors"),
    Target("nasdaq", "Nasdaq calendar", "the Nasdaq earnings-calendar sweep (+-90 days)"),
    Target("yahoo-dates", "Yahoo dates", "the daily Yahoo slice of report dates"),
    Target("earnings", "Earnings smart refresh",
           "finviz + zacks for the tickers due (--allow-bulk, --with-finnhub)"),
    Target("zacks", "Zacks earnings", "Zacks fill (--mode bulk|gap|smart, or --tickers)",
           ("bulk", "gap", "smart")),
    Target("finviz", "Finviz earnings", "Finviz fill (--mode bulk|gap|smart, or --tickers)",
           ("bulk", "gap", "smart")),
    Target("finnhub", "Finnhub earnings", "Finnhub fill (--mode bulk|gap|smart, or --tickers)",
           ("bulk", "gap", "smart")),
    Target("reconcile", "Reconcile dates", "rebuild earnings_dates.parquet from every source"),
    Target("sector-map", "Sector map", "the sector map (--mode bulk|gap)", ("bulk", "gap")),
    Target("attributes", "Finviz sweep",
           "finviz attributes, sector, industry, estimate revisions and new quarters "
           "(--mode stale|gap; ~4 s a ticker)", ("stale", "gap")),
    Target("revisions", "Estimate revisions", "the estimate-revisions sweep (~4 s a ticker)"),
)}

# What each source's skip list is, where it lives, and how it is combined.
_SKIP_FILES = skiplists.FILES


@dataclass
class Options:
    force: bool = False
    mode: str = ""
    tickers: tuple = ()
    deep_days: int = 0
    overwrite: bool = True
    missing_only: bool = False
    allow_bulk: bool = False
    with_finnhub: bool = False
    sweeps: bool = True


@dataclass
class Step:
    name: str
    title: str
    status: str = "pending"      # ok | skipped | warning | failed | stopped
    summary: str = ""
    counts: dict = field(default_factory=dict)
    seconds: float = 0.0

    def as_dict(self) -> dict:
        return {"name": self.name, "title": self.title, "status": self.status,
                "summary": self.summary, "counts": self.counts,
                "seconds": round(self.seconds, 1)}


# ── decisions shared with the app ─────────────────────────────────────────

def nasdaq_sweep_ok(outcome, errors: int) -> tuple:
    """Did a Nasdaq calendar sweep do its job? `(ok, why_not)` — the rule the
    app's daily stamp uses (v9.0.0, README open issue 1): the sweep did not
    crash and failed on no more than NASDAQ_SWEEP_MAX_FAIL_FRACTION of the
    days it tried. With no outcome, only an error-free result counts."""
    if not outcome:
        if errors:
            return False, f"{errors} day fetch(es) failed"
        return True, ""
    if outcome.get("crashed"):
        return False, "the sweep crashed"
    total = int(outcome.get("total") or 0)
    errs = int(outcome.get("errors") or 0)
    if total <= 0:
        return False, "no calendar day was fetched"
    if errs > config.NASDAQ_SWEEP_MAX_FAIL_FRACTION * total:
        return False, f"{errs:,} of {total:,} calendar days failed"
    return True, ""


def trim_all_blocked(candidates, blocked_sets) -> tuple:
    """`(kept, trimmed)`: drop candidates every RUNNING source has
    permanently skip-listed (see the app's `_trim_all_blocked_candidates`)."""
    sets = [set(s) for s in blocked_sets]
    if not sets:
        return list(candidates), 0
    blocked = set(sets[0])
    for s in sets[1:]:
        blocked &= s
    if not blocked:
        return list(candidates), 0
    kept = [t for t in candidates if t not in blocked]
    return kept, len(candidates) - len(kept)


# ── one run ───────────────────────────────────────────────────────────────

class Run:
    def __init__(self, target: str, opts: Options, *,
                 on_line: Optional[Callable[[str], None]] = None,
                 job: Optional[str] = None, tracker=None):
        self.target = target
        # 9.5.0: the background job this refresh runs for (its progress file),
        # or None for a typed command / the app's own Command tab.
        self.tracker = tracker if tracker is not None else job_progress.current()
        self.opts = opts
        self.job = job
        self.on_line = on_line
        self.steps: list = []
        self.lines: list = []
        self.warnings: list = []
        self.stop_event = threading.Event()
        self.stop_flag = [False]
        self.started = datetime.now()
        self._universe = None
        self._skips: dict = {}
        self._reasons: dict = {}         # {list: {ticker: reason}} added by this run
        self._dropped: dict = {}         # {list: {tickers}} taken off it
        self._dirty: set = set()
        self._status_at = 0.0
        self._step: Optional[Step] = None
        self._lock = threading.Lock()
        self._parts: dict = {}
        # 9.7.0: the price update, its step, and what it warned about empty
        # bars - a later step of the same run may put them right.
        self.prices = None
        self.prices_step: Optional[Step] = None
        self.prices_warning: Optional[str] = None
        self.prices_whole = False        # it covered the launch update's tickers
        # 10.0.0: when Zacks had to be stopped (time.monotonic()), its warnings
        # and its step; a later step asks it for the rest.
        self.zacks_stopped_at: Optional[float] = None
        self.zacks_warnings: list = []
        self.zacks_step: Optional[Step] = None
        # 10.0.0: when the step last gave a sign of life, and the threads of
        # steps that were given up (`_watched`).
        self.beat_at = time.monotonic()
        self._given_up: set = set()

    # -- reporting --
    def beat(self) -> None:
        """A sign of life: a line, a count, a log entry, a wait on purpose."""
        if threading.get_ident() not in self._given_up:
            self.beat_at = time.monotonic()

    def say(self, msg: str) -> None:
        self.beat()
        self.lines.append(msg)
        log.info("%s", msg)
        if self.tracker:
            self.tracker.line(msg)
        if self.on_line:
            try:
                self.on_line(msg)
            except Exception:
                pass

    def warn(self, msg: str) -> None:
        self.warnings.append(msg)
        self.say(f"WARNING: {msg}")

    def unwarn(self, msg: Optional[str]) -> None:
        """Take a warning back: the run has put right what it was about."""
        if msg in self.warnings:
            self.warnings.remove(msg)

    def status(self, *, force: bool = False, **fields) -> None:
        now = time.monotonic()
        if not force and now - self._status_at < STATUS_EVERY_SEC:
            return
        self._status_at = now
        try:
            refresh_state.write_status(
                target=self.target, title=TARGETS[self.target].title, job=self.job,
                started=self.started.isoformat(timespec="seconds"), **fields)
        except Exception as exc:
            log.debug("refresh status not written: %s", exc)

    def progress(self, done, total, *, detail: Optional[str] = None) -> None:
        self.beat()
        if threading.get_ident() in self._given_up:
            return
        step = self._step.title if self._step else None
        self.status(step=step, done=int(done), total=int(total))
        if self.tracker:
            self.tracker.count(done, total, detail)

    def parts(self, totals: dict) -> None:
        """Several sources are about to count at once: `{source: total}`."""
        with self._lock:
            self._parts = {k: [0, int(n)] for k, n in totals.items()}

    def part_progress(self, key: str) -> Callable:
        """The progress callback of one source (9.5.0). Two sources running at
        once used to report through one count, which jumped between them; now
        the count is their sum and the detail names each."""
        def cb(done, total):
            with self._lock:
                if key not in self._parts:
                    parts = {key: [int(done), int(total)]}
                else:
                    self._parts[key] = [int(done), int(total)]
                    parts = {k: list(v) for k, v in self._parts.items()}
            detail = ", ".join(f"{k} {d:,} of {n:,}" for k, (d, n) in parts.items()) \
                if len(parts) > 1 else ""
            self.progress(sum(d for d, _n in parts.values()),
                          sum(n for _d, n in parts.values()), detail=detail)
        return cb

    def part_done(self, key: str) -> None:
        """A source finished, was skipped or gave up: it counts no further."""
        with self._lock:
            if key in self._parts:
                self._parts[key][0] = self._parts[key][1]

    # -- stopping --
    def request_stop(self) -> None:
        self.stop_event.set()
        self.stop_flag[0] = True

    def stopped(self) -> bool:
        if threading.get_ident() in self._given_up:
            return True
        if not self.stop_event.is_set() and self.stop_asked():
            self.request_stop()
        return self.stop_event.is_set()

    def stop_asked(self) -> bool:
        """`refresh stop`, the app's "Stop it and open the app", or Stop in the
        progress window (9.5.0)."""
        return refresh_state.stop_requested() or bool(
            self.tracker and self.tracker.stop_requested())

    # -- data --
    def universe_df(self):
        if self._universe is None:
            from .ticker_universe import load_universe
            try:
                self._universe = load_universe()
            except FileNotFoundError:
                self._universe = False
        return self._universe if self._universe is not False else None

    def reload_universe(self) -> None:
        self._universe = None

    def universe_symbols(self) -> list:
        df = self.universe_df()
        if df is None or "symbol" not in df.columns:
            return []
        return [s for s in df["symbol"].tolist() if isinstance(s, str) and s.strip()]

    def etf_adr(self, *, adr: bool = True) -> set:
        """The universe's funds and foreign companies' shares; `adr=False`: only
        the funds."""
        df = self.universe_df()
        if df is None or df.empty:
            return set()
        import pandas as pd
        mask = pd.Series(False, index=df.index)
        for col in ("etf", "adr") if adr else ("etf",):
            if col in df.columns:
                mask |= df[col].fillna(False).astype(bool)
        return {s.upper().strip() for s in df.loc[mask, "symbol"]
                if isinstance(s, str) and s.strip()}

    def left_out(self, source: str) -> set:
        """The tickers no fill asks `source` about, by what they are. 10.0.1
        (BUG-10.0.0-03): Finviz is asked about ADRs."""
        return self.etf_adr(adr=source not in config.EARNINGS_ADR_SOURCES)

    def skip(self, name: str) -> set:
        if name not in self._skips:
            from .skiplists import BlacklistManager
            path, fmt, label = _SKIP_FILES[name]
            self._skips[name] = set(BlacklistManager(path(), fmt=fmt, label=label).load())
        return self._skips[name]

    def add_skip(self, name: str, ticker: str, reason: str) -> None:
        t = (ticker or "").upper().strip()
        with self._lock:                  # two sources may add at once
            if t and t not in self.skip(name):
                self._skips[name].add(t)
                self._reasons.setdefault(name, {})[t] = reason
                self._dirty.add(name)

    def redate_skip(self, name: str, ticker: str, reason: str) -> None:
        """It stays on the list, as asked again today."""
        with self._lock:
            self._reasons.setdefault(name, {})[ticker] = reason
            self._dirty.add(name)

    def drop_skip(self, name: str, ticker: str) -> None:
        """The source has something for it after all."""
        with self._lock:
            self.skip(name).discard(ticker)
            self._reasons.get(name, {}).pop(ticker, None)
            self._dropped.setdefault(name, set()).add(ticker)
            self._dirty.add(name)

    def save_skips(self) -> None:
        """Write this run's additions and removals, and nothing else: the
        entries on disk keep their dates and reasons (10.0.0)."""
        from .skiplists import add_entries, manual_entries, remove_entries
        for name in sorted(self._dirty):
            path, _fmt, label = _SKIP_FILES[name]
            reasons = self._reasons.pop(name, {})
            dropped = self._dropped.pop(name, set())
            try:
                if dropped:               # not what the owner added meanwhile
                    remove_entries(path(), label, dropped - manual_entries(path(), label))
                if reasons:
                    self.say(f"{label}: {add_entries(path(), label, reasons):,} ticker(s) added")
            except Exception as exc:
                self.warn(f"could not save the {label}: {exc}")
        self._dirty.clear()

    def combined(self, source: str) -> set:
        """The skip set a fill of `source` uses (the app's combined sets)."""
        if source == "finviz_snapshot":
            return {t.upper() for t in self.skip("finviz_snapshot") | self.skip("ohlcv") if t}
        return set(self.skip(source)) | set(self.skip("ohlcv")) | self.left_out(source)

    # -- steps --
    def step(self, name: str, title: str, fn, *args, **kwargs):
        st = Step(name, title)
        self.steps.append(st)
        if self.stopped():
            st.status, st.summary = "stopped", "not started (stop requested)"
            return None
        self._step = st
        self._parts = {}
        if self.tracker:
            self.tracker.begin(title)
        self.say(f"── {title} ──")
        self.status(force=True, step=title, done=None, total=None)
        t0 = time.monotonic()
        try:
            out = self._watched(fn, st, *args, **kwargs)
            if st.status == "pending":
                st.status = "stopped" if self.stopped() else "ok"
        except RefreshError:
            raise
        except StepHung as exc:
            st.status, st.summary = "failed", str(exc)
            self.warn(f"{title}: {exc}")
            out = None
        except Exception as exc:                          # noqa: BLE001
            st.status, st.summary = "failed", f"{type(exc).__name__}: {exc}"
            self.say(f"{title} FAILED: {exc}")
            log.error("refresh step %s failed:\n%s", name, traceback.format_exc())
            out = None
        st.seconds = time.monotonic() - t0
        if st.summary:
            self.say(f"{title}: {st.summary}")
        if self.tracker:
            self.tracker.end(title, st.status, st.summary)
        self._step = None
        return out

    def _watched(self, fn, st: Step, *args, **kwargs):
        """Run a step on a thread of its own and keep an eye on it. One that
        gives no sign of life for STEP_SILENT_LIMIT_MIN is told to stop and left
        behind, so a source that hangs doesn't cost the rest of the night
        (10.0.0, BUG-9.7.2-14)."""
        got: dict = {}

        def work():
            try:
                got["out"] = fn(self, st, *args, **kwargs)
            except BaseException as exc:                  # noqa: BLE001 - raised below
                got["exc"] = exc
        t = threading.Thread(target=work, name=f"refresh-{st.name}", daemon=True)
        limit = float(config.STEP_SILENT_LIMIT_MIN) * 60.0
        self.beat()
        looked = time.monotonic()
        t.start()
        while True:
            t.join(STEP_LOOK_SEC)
            if not t.is_alive():
                break
            now = time.monotonic()
            if now - looked > 10 * STEP_LOOK_SEC:
                self.beat()                   # the PC was asleep, not the step
            looked = now
            if limit > 0 and now - self.beat_at > limit:
                self._give_up(t)
                raise StepHung(f"no sign of life for {limit / 60:.0f} minutes - going on "
                               f"without it; it runs again next time")
        if "exc" in got:
            raise got["exc"]
        return got.get("out")

    def _give_up(self, thread: threading.Thread) -> None:
        """Tell the step's thread to stop, should it ever wake up, without
        stopping the refresh: what comes next gets a new stop signal."""
        self._given_up.add(thread.ident)
        self.request_stop()
        self.stop_event, self.stop_flag = threading.Event(), [False]


class StepHung(RuntimeError):
    """A step gave no sign of life for too long."""


class _Pulse(logging.Handler):
    """Every line in the log is a sign of life of the step that wrote it."""

    def __init__(self, run: Run):
        super().__init__(logging.INFO)
        self._refresh = run

    def emit(self, record) -> None:
        self._refresh.beat()


# ── the steps ─────────────────────────────────────────────────────────────

def _legacy(key: str):
    return app_prefs.value(refresh_state.LEGACY_KEYS[key])


def _schema(run: Run, st: Step):
    from .data_engine import SCHEMA_OK, check_schema_version
    status, stamped, expected = check_schema_version()
    if status != SCHEMA_OK:
        raise RefreshError(
            f"the price store is schema v{stamped} but this build expects v{expected} "
            f"({status}); open the app, which asks how to proceed", EXIT_STORE)
    st.summary = f"price store schema v{expected}"
    st.status = "ok"


def _passes(run: Run, st: Step):
    from . import startup_passes
    plog = logging.getLogger("scanner.startup")
    startup_passes.pre_schema_passes(plog)
    _schema(run, Step("schema", "schema"))
    startup_passes.post_schema_passes(plog)
    st.summary = "store passes run (ACL, sector ETF re-map, raw prune, migrations, EPS flags)"


def _universe(run: Run, st: Step):
    from .ticker_universe import SOURCE_NAMES, incomplete_sources, refresh_universe
    first = not Path(config.TICKER_CSV).exists()
    df = refresh_universe(force=bool(run.opts.force or first), skip_validation=True,
                          pause=run.stop_event.wait)
    run.reload_universe()
    st.counts = {"tickers": int(len(df)) if df is not None else 0}
    st.summary = f"{st.counts['tickers']:,} tickers" + (" (first download)" if first else "")
    missing = incomplete_sources()        # 10.0.0
    if missing:
        names = ", ".join(SOURCE_NAMES.get(k, k) for k in missing)
        st.counts["incomplete"] = sorted(missing)
        st.status, st.summary = "warning", f"{st.summary}; without {names}"
        run.warn(f"the ticker list was made without {names} ({'; '.join(missing.values())}): "
                 f"its tickers stay as they were, and it is fetched again tomorrow")


def last_bar_counts(health) -> Optional[dict]:
    """The null-bar check's verdict as plain counts (9.6.0), or None when it
    judged nothing: `{"session", "null", "on_session", "pct"}`."""
    if health is None or not getattr(health, "total", 0) or health.session is None:
        return None
    sess = health.session
    return {"session": str(sess.date() if hasattr(sess, "date") else sess),
            "null": int(health.null_count), "on_session": int(health.total),
            "pct": round(float(health.pct), 1)}


def _ohlcv(run: Run, st: Step, *, gate: bool):
    from .data_engine import cached_symbols
    from .ohlcv_update import OhlcvUpdate, empty_bars_waiting
    o = run.opts
    kwargs = dict(backoff_enabled_ref=[app_prefs.flag(app_prefs.BACKOFF_ENABLED, True)],
                  backoff_threshold=BACKOFF_THRESHOLD, backoff_wait=BACKOFF_WAIT,
                  max_retries=MAX_RETRIES, run_label=RUN_LABEL)
    if o.deep_days:
        syms = sorted(cached_symbols())
        kwargs.update(force_days_back=int(o.deep_days), overwrite=bool(o.overwrite),
                      run_label="Deep OHLCV Refresh")
    elif o.tickers:
        syms = [t.upper() for t in o.tickers]
    elif o.missing_only:
        cached = cached_symbols()
        syms = [s for s in run.universe_symbols()
                if s not in cached and s not in run.skip("ohlcv")]
        if not syms:
            st.status, st.summary = "skipped", "every ticker already has cached data"
            return None
    else:
        if gate and not o.force:
            last_iso = refresh_state.effective_stamp(refresh_state.OHLCV, _legacy(refresh_state.OHLCV))
            due, last, close = refresh_state.ohlcv_due(last_iso)
            waiting = 0 if due else empty_bars_waiting()
            if waiting:                  # 9.7.0: no new close, but bars without prices
                run.say(f"{waiting:,} ticker(s) still have no price on the newest session.")
            elif not due:
                st.status = "skipped"
                st.summary = (f"current (last completed update "
                              f"{last.isoformat(timespec='minutes')}, last market close "
                              f"{close.isoformat(timespec='minutes')})")
                return None
        all_syms = run.universe_symbols()
        if not all_syms:
            raise RefreshError("no universe file; run `refresh universe` first", EXIT_ERROR)
        black = run.skip("ohlcv")
        syms = [s for s in all_syms if s not in black]
        have = set(syms)
        for ref in config.REFERENCE_TICKERS:
            if ref not in have and ref not in black:
                syms.insert(0, ref)
    upd = OhlcvUpdate(syms, on_log=run.say, on_progress=run.progress,
                      stop_event=run.stop_event, **kwargs)
    res = upd.run()
    st.counts = {"updated": res.updated, "errors": res.errors,
                 "failed": res.failed_tickers[:50]}
    health = last_bar_counts(getattr(upd, "health", None))
    if health:
        st.counts["last_bar"] = health      # 9.6.0: what the null-bar check judged
    st.summary = f"{res.updated:,} updated, {res.errors:,} errors"
    run.prices, run.prices_step = upd, st
    # Only a run over the launch update's tickers (or a deep refresh of every
    # cached one) says "the prices are current": a few tickers, or the missing
    # ones, must not make the app's next launch skip its update.
    run.prices_whole = not (o.tickers or o.missing_only)
    left = len(getattr(upd, "empty_left", ()) or ())
    if any(ln.startswith("WARNING - SUSPECT OHLCV REFRESH") for ln in res.lines) \
            or getattr(upd, "waiting_for_prices", False):
        n = health["null"] if health else left
        run.prices_warning = (f"{n:,} ticker(s) came back without a price on the newest "
                              f"session; every later update fetches them again")
        run.warn(run.prices_warning)
        st.status = "warning"
    if res.crashed:
        st.status = "failed"
    elif res.stopped:
        st.status = "stopped"
    elif getattr(res, "gave_up", False):
        # 9.7.0: not stamped as done, so the next launch or refresh carries on.
        st.status = "warning"
        st.counts["gave_up"] = True
        st.summary += "; gave up early (Yahoo's rate limit)"
        run.warn("the price update gave up: Yahoo kept refusing (a rate limit). It isn't "
                 "marked done, so the next refresh, or opening the app, carries on with "
                 "the rest")
    elif getattr(res, "incomplete", ""):
        # 10.0.0 (BUG-9.7.2-06): Yahoo didn't answer, or had no bar of the
        # newest session. That used to count as updated, and as done.
        st.status = "warning"
        st.counts["incomplete"] = res.incomplete
        st.summary += f"; NOT complete - {res.incomplete}"
        run.unwarn(run.prices_warning)
        run.prices_warning = (f"the price update is not complete: {res.incomplete}. It isn't "
                              f"marked done, so the next refresh, or opening the app, carries on")
        run.warn(run.prices_warning)
    else:
        _prices_done(run)
    return res


def _prices_done(run: Run) -> None:
    """The prices are current: the app's next launch needs no update."""
    if run.prices_whole:
        refresh_state.set_stamp(refresh_state.OHLCV,
                                datetime.now().astimezone().isoformat(timespec="seconds"))


def _prices_can_wait(run: Run) -> bool:
    """Is it too early for the newest prices (10.0.0)? Some nights Yahoo's daily
    history gets them hours late; a two-hour download then brought empty bars,
    and the calendar and the earnings waited behind it. A few well-known tickers
    are asked first, and when they have no price yet the other steps go first."""
    from .ohlcv_update import newest_session_ready
    last_iso = refresh_state.effective_stamp(refresh_state.OHLCV, _legacy(refresh_state.OHLCV))
    if not run.opts.force and not refresh_state.ohlcv_due(last_iso)[0]:
        return False                     # nothing to download, or only empty bars
    try:
        if newest_session_ready() is not False:
            return False
    except Exception as exc:              # noqa: BLE001 - then the update finds out
        log.warning("the newest session was not tested: %s", exc)
        return False
    run.say("Yahoo has no prices of the newest session yet: the calendar and the earnings "
            "go first, then the prices.")
    return True


def _empty_prices(run: Run, st: Step, *, wait: bool):
    """9.7.0 (BUG-9.6.0-02): what the update could not get - the newest session
    came back without prices for many tickers, and since 10.0.0 also a session
    Yahoo had no bars of at all, and tickers it didn't answer for. Ask again now
    - the calendar and the earnings have run meanwhile - and with `wait` (a
    background job) every OHLCV_EMPTY_RETRY_EVERY_MIN for up to
    OHLCV_EMPTY_RETRY_MAX_HOURS (owner, 2026-12-19). What is left then waits
    for the next update, which fetches it whatever the clock says."""
    upd, first = run.prices, run.prices.work_left
    upd._stop = run.stop_event            # a step that hung gave the run a new one
    day = upd.empty_day
    what = f"{day} price" if day else "price"
    every = max(1.0, float(config.OHLCV_EMPTY_RETRY_EVERY_MIN) * 60.0)
    until = time.monotonic() + (float(config.OHLCV_EMPTY_RETRY_MAX_HOURS) * 3600.0 if wait else 0.0)
    tries = 0

    def got():
        return max(0, first - upd.work_left)
    while True:
        tries += 1
        upd.try_again()
        if not upd.work_left or run.stopped() or time.monotonic() + every > until:
            break
        at = datetime.now() + timedelta(seconds=every)
        run.say(f"{upd.work_left:,} ticker(s) still have no {what}: testing Yahoo again at "
                f"{at:%H:%M}.")
        run.progress(got(), first, detail=f"Yahoo has none yet, next test at {at:%H:%M}")
        run.stop_event.wait(every)
        if run.stopped():
            break
        run.progress(got(), first, detail="")            # the note is over
    left = upd.work_left if upd.work_left else len(upd.empty_left)
    st.counts = {"session": str(day), "repaired": max(0, first - left), "left": left, "tries": tries}
    health = last_bar_counts(getattr(upd, "health", None))
    if health:
        st.counts["last_bar"] = health
    st.summary = f"{max(0, first - left):,} of {first:,} missing {what}(s) came in"
    if first > left and not run.stopped():
        from .data_engine import rebuild_split_artifacts
        try:                              # they were built from the empty bars
            rebuild_split_artifacts()
        except Exception as exc:          # noqa: BLE001
            log.warning("split artifacts not rebuilt after the retry: %s", exc)
    if run.stopped():
        return
    if upd.work_left:
        st.status = "warning"
        run.unwarn(run.prices_warning)
        run.prices_warning = (
            f"{left:,} ticker(s) have no {what}: Yahoo still had none after {tries} more "
            f"tr{'y' if tries == 1 else 'ies'}. Opening the app, or the next refresh, fetches "
            f"them again; until then those tickers drop out of scans")
        run.warn(run.prices_warning)
        return
    run.unwarn(run.prices_warning)
    if run.prices_step is not None and run.prices_step.status == "warning":
        run.prices_step.status = "ok"
    _prices_done(run)


def _retry_empty_prices(run: Run) -> None:
    if run.prices is not None and run.prices.work_left:
        run.step("empty-prices", "Empty prices", _empty_prices, wait=bool(run.job))


def _splits(run: Run, st: Step):
    from .data_engine import rebuild_split_artifacts
    s = rebuild_split_artifacts()
    st.counts = {k: s.get(k) for k in ("anchors", "seam_tickers") if k in s}
    st.summary = (f"{s.get('anchors', 0):,} anchor(s), "
                  f"{s.get('seam_tickers', 0):,} quarantined ticker(s)")


def _nasdaq(run: Run, st: Step, *, scheduled: bool) -> bool:
    from . import nasdaq_fill
    if scheduled and not run.opts.force:
        if not app_prefs.flag(app_prefs.NASDAQ_AUTO_REFRESH, config.NASDAQ_AUTO_REFRESH_ENABLED):
            st.status, st.summary = "skipped", "the daily Nasdaq refresh is switched off in the app"
            return False
        if not refresh_state.daily_due(refresh_state.NASDAQ, config.NASDAQ_REFRESH_DAYS,
                                       _legacy(refresh_state.NASDAQ)):
            st.status, st.summary = "skipped", "already done today"
            return False
    syms = run.universe_symbols()
    if not syms:
        st.status, st.summary = "skipped", "no universe"
        return False
    seen = {"total": 0}
    gave_up: list = []
    nasdaq_fill.last_failure = ""         # this sweep's, not an earlier one's

    def prog(d, t):
        seen["total"] = int(t)
        run.progress(d, t)
    try:
        filled, errors = nasdaq_fill.bulk_fill_nasdaq(
            syms, set(run.skip("ohlcv")), progress_cb=prog, stop_flag=run.stop_flag,
            on_give_up=lambda in_a_row, untried: gave_up.append((in_a_row, untried)))
        crashed = False
    except Exception:
        filled, errors, crashed = 0, 0, True
    ok, why = nasdaq_sweep_ok({"total": seen["total"], "errors": errors, "crashed": crashed}, errors)
    st.counts = {"tickers": filled, "day_errors": errors, "days": seen["total"]}
    st.summary = f"{filled:,} tickers updated, {errors:,} day(s) failed"
    if gave_up:                           # 9.7.0 (BUG-9.6.0-01)
        in_a_row, untried = gave_up[0]
        st.counts.update(day_errors=errors - untried, not_tried=untried)
        st.summary = (f"{filled:,} tickers updated; gave up after {in_a_row} days in a row "
                      f"that Nasdaq didn't answer ({untried:,} of {seen['total']:,} not tried)")
        # 9.7.2: say how it failed - "sent nothing back" is the case where
        # Nasdaq holds a request it doesn't like (BUG-9.7.1-02).
        why = nasdaq_fill.describe_failure(getattr(nasdaq_fill, "last_failure", ""))
    if run.stopped():
        st.status = "stopped"
    elif ok:
        refresh_state.set_stamp(refresh_state.NASDAQ)
    else:
        st.status = "warning"
        run.warn(f"the Nasdaq sweep did not count as done ({why}); it runs again next time")
    return True


def _yahoo(run: Run, st: Step):
    from . import yahoo_fill
    cap = int(config.YAHOO_DATES_REFRESH_CAP)
    if cap <= 0:
        st.status, st.summary = "skipped", "switched off (YAHOO_DATES_REFRESH_CAP = 0)"
        return
    black = set(run.skip("ohlcv"))
    cands = yahoo_fill.find_stale_yahoo_dated_tickers(run.universe_symbols(), black, cap=cap)
    if not cands:
        st.status, st.summary = "skipped", "no Yahoo-dated ticker due"
        return
    filled, errors = yahoo_fill.targeted_fill_yahoo(cands, black, progress_cb=run.progress,
                                                    stop_flag=run.stop_flag)
    if not filled and errors >= config.NONE_ANSWERED_WARN_MIN and not run.stopped():
        st.status = "warning"
        run.warn(f"Yahoo gave no report date for any of {errors:,} ticker(s)")
    st.counts = {"due": len(cands), "updated": filled, "no_data": errors}
    st.summary = f"{len(cands)} due, {filled} updated, {errors} without data"


def _warn_unanswered(run: Run, name: str, failed: dict, filled: int, errors: int,
                     out: dict) -> None:
    """Warn when a source answered for nothing, or for only some. 9.5.0: one
    that answered nothing is not "ok"; a ticker it doesn't cover is an answer.
    9.7.2: nor is one that answered for a handful - 16 of 94 on 2026-12-20, and
    the step said "ok". 10.0.0: every source, not only Zacks."""
    from .fill_framework import no_answer
    if not filled:
        why = _failure_kinds(failed, lambda k: k not in _NOT_COVERED)
        if why:
            kind = max(why, key=why.get)
            run.warn(f"{name} answered for none of {errors:,} ticker(s) ({why[kind]:,} x "
                     f"{kind.replace('_', ' ')})")
            out["no_answer"] = True
        return
    # 9.7.2 (BUG-9.7.1-03): timeouts, server errors, rate limits and blocks - not a
    # ticker the source doesn't cover, not a page it changed.
    why = _failure_kinds(failed, no_answer)
    short, asked = sum(why.values()), filled + errors
    if (short >= config.NO_ANSWER_WARN_MIN
            and short >= config.NO_ANSWER_WARN_SHARE * asked):
        kind = max(why, key=why.get)
        run.warn(f"{name} answered for only {filled:,} of {asked:,} ticker(s) "
                 f"({why[kind]:,} x {kind.replace('_', ' ')}); the others are "
                 f"asked again next time")
        out["no_answer"] = True


def _source_fill(run: Run, key: str, symbols: list, skip: set, *, mode: str,
                 doubts: tuple = ()) -> dict:
    """One source's fill over `symbols`; returns its counts. `doubts`: those of
    them that are on the source's skip list and asked about again."""
    out = {"source": key, "tickers": len(symbols), "filled": 0, "errors": 0}
    failed: dict = {}                     # {ticker: (kind, detail)}, the latest of each

    def failed_cb(sym, kind, detail=None):
        failed[str(sym)] = (str(kind), str(detail) if detail else "")
    from . import fill_framework
    fill_framework.take_newer(key)        # an earlier fill's
    try:
        return _run_source(run, key, symbols, skip, mode, out, failed, failed_cb, doubts)
    finally:
        newer = fill_framework.take_newer(key)
        if newer is not None:             # 10.0.1 (BUG-10.0.0-05)
            out["newer"] = newer
        _report_failures(run, key, out, failed)


# The failures that are an answer: the source has nothing for the ticker.
_NOT_COVERED = frozenset({"not_found", "empty"})


def _failure_kinds(failed: dict, keep) -> dict:
    """``{kind: count}`` of the failures whose kind `keep` accepts."""
    out: dict = {}
    for kind, _detail in failed.values():
        if keep(kind):
            out[kind] = out.get(kind, 0) + 1
    return out


def _report_failures(run: Run, key: str, out: dict, failed: dict) -> None:
    """9.7.0: what the app does after every fill and a refresh never did: the
    per-ticker failure report behind Data > Show Last <Source> Failures. Like
    there, a list of typed tickers (`--tickers`) leaves the last one alone."""
    by_kind: dict = {}
    for sym, (kind, _detail) in failed.items():
        by_kind.setdefault(kind, []).append(sym)
    if by_kind:
        out["failures"] = {k: sorted(v)[:25] for k, v in by_kind.items()}
        out["failure_counts"] = {k: len(v) for k, v in by_kind.items()}
        # 10.0.1: every ticker the source doesn't cover, for the finished-jobs
        # window's skip-list button (`failures` names the first 25 of a kind).
        nothing = {t: d or k for t, (k, d) in sorted(failed.items())
                   if failure_kinds.classify(k) == failure_kinds.PERMANENT}
        if nothing:
            out["not_covered"] = nothing
    if run.opts.tickers or out.get("skipped"):
        return
    try:
        from .earnings_history import write_source_failures
        write_source_failures(key, by_kind, {s: d for s, (_k, d) in failed.items() if d})
    except Exception as exc:              # noqa: BLE001 - a report never costs the fill
        log.warning("%s failure report not written: %s", key, exc)


def _zacks_not_covered(run: Run, failed: dict, outcome: dict, doubts: tuple) -> None:
    """What Zacks had nothing for: the skip list, or another day (`asks`), and
    a word about companies whose tables are only empty for now (10.0.0,
    BUG-9.7.2-03)."""
    from . import asks
    from .zacks_scraper import FAIL_NOT_FOUND, UNKNOWN_SYMBOL
    nothing = {t: d for t, (k, d) in failed.items() if k == FAIL_NOT_FOUND}
    again = set(doubts)
    for t in asks.settle("zacks", [t for t in nothing if t not in again]):
        run.add_skip("zacks", t, "not_found")
    for t in again:                       # on the list, and asked about again
        if t in nothing:
            run.redate_skip("zacks", t, "not_found")
        elif outcome.get(t, "not asked") is None:
            run.drop_skip("zacks", t)
    if any(t in nothing or outcome.get(t, "not asked") is None
           for t in again if config.is_share_class(t)):
        refresh_state.set_stamp(refresh_state.ZACKS_SHARE_CLASSES)
    empty = [t for t, d in nothing.items() if d != UNKNOWN_SYMBOL and asks.reporting(t)]
    answered = sum(1 for k in outcome.values() if k is None) + len(nothing)
    if len(empty) >= config.ZACKS_EMPTY_WARN_MIN \
            and len(empty) >= config.ZACKS_EMPTY_WARN_SHARE * max(1, answered):
        run.warn(f"Zacks had empty tables for {len(empty):,} companies that do report "
                 f"({', '.join(sorted(empty)[:3])}, ...), probably an update of its own; "
                 f"they are asked again in the next days")


def _run_source(run: Run, key: str, symbols: list, skip: set, mode: str, out: dict,
                failed: dict, failed_cb, doubts: tuple = ()) -> dict:
    if key == "zacks":
        from .earnings_history import bulk_fill_zacks, targeted_fill_zacks
        from .zacks_scraper import FAIL_BLOCKED, has_zacks_cookies
        if not has_zacks_cookies():
            run.warn("no Zacks cookies set - Zacks skipped (set them in the app: "
                     "Data > Set Zacks Cookies)")
            out["skipped"] = "no cookies"
            return out
        from .zacks_browser import BlockHandler, SilentHandler, renew_if_stale
        from .zacks_scraper import FAIL_NETWORK
        on_block = BlockHandler(should_stop=run.stopped, say=run.say)
        on_silent = SilentHandler(should_stop=run.stopped, say=run.say)

        def block_cb(*args):
            answer = on_block(*args)
            if answer == "continue":      # the blocked ones are asked again
                for t in [t for t, (k, _d) in failed.items() if k == FAIL_BLOCKED]:
                    failed.pop(t)
            return answer

        def silent_cb(count, session):
            answer = on_silent(count, session)
            if answer == "continue":      # 9.7.2: those `count` are asked again
                for t in [t for t, (k, _d) in failed.items() if k == FAIL_NETWORK][-int(count):]:
                    failed.pop(t)
            return answer
        # 9.7.2 (BUG-9.7.1-03): new cookies first when the saved ones are stale,
        # instead of after 5 blocked requests (and only when Zacks is asked).
        fresh = (renew_if_stale(should_stop=run.stopped, say=run.say)
                 if any(s not in skip for s in symbols) else None)
        if fresh is not None and fresh.ok:
            out["cookies_renewed"] = 1
        fn = bulk_fill_zacks if mode == "bulk" else targeted_fill_zacks
        outcome: dict = {}
        try:
            filled, errors = fn(symbols, skip, stop_flag=run.stop_flag,
                                progress_cb=on_silent.progress(
                                    on_block.progress(run.part_progress(key))),
                                delay_sec=ZACKS_DELAY_SEC,
                                consec_error_limit=ZACKS_CONSEC_ERROR_LIMIT,
                                on_block_callback=block_cb, failed_cb=failed_cb,
                                on_silent_callback=silent_cb, outcome=outcome)
        except Exception:
            _dates_after_a_crash(symbols)
            raise
        _zacks_not_covered(run, failed, outcome, doubts)
        if on_block.renewed:
            out["cookies_renewed"] = out.get("cookies_renewed", 0) + on_block.renewed
        if on_block.gave_up:
            run.warn(f"Zacks blocked the run and was stopped with {on_block.left:,} ticker(s) "
                     f"left: {on_block.gave_up}. In the app, Data > Refresh Zacks Cookies "
                     f"gets new ones")
            out["blocked"] = True
            out["not_asked"] = on_block.left
        elif on_silent.gave_up:
            # 9.7.2 (BUG-9.7.1-03): stopped instead of waiting on every ticker.
            run.warn(f"Zacks stopped answering after {filled:,} ticker(s) and was stopped; "
                     f"{on_silent.left:,} ticker(s) got no answer and are asked again "
                     f"next time")
            out["silent"] = True
            out["not_asked"] = on_silent.left
        elif errors and not (on_block.stopped or run.stopped()):
            _warn_unanswered(run, "Zacks", failed, filled, errors, out)
        out.update(filled=filled, errors=errors)
        return out
    import importlib
    from . import earnings_sources
    src = earnings_sources.get(key)
    fill = importlib.import_module(f".{src.fill_module}", __package__)

    from . import asks

    def empty_cb(sym):                    # 10.0.0: not on the first empty answer
        if asks.empty_answer(key, sym):
            run.add_skip(key, sym, "empty")

    def block_cb(consec, blocks_so_far):
        run.warn(f"{src.name}: {blocks_so_far} block pause(s) - halted")
        out["blocked"] = True
        return "stop"
    kwargs = dict(progress_cb=run.part_progress(key), stop_flag=run.stop_flag,
                  on_block_callback=block_cb, failed_cb=failed_cb,
                  **{src.empty_kwarg: empty_cb})
    if mode == "bulk":
        filled, errors = getattr(fill, f"bulk_fill_{key}")(symbols, skip, **kwargs)
    else:
        filled, errors = getattr(fill, f"gap_fill_{key}")(symbols, skip, **kwargs)
    if errors and not (out.get("blocked") or run.stopped()):
        _warn_unanswered(run, src.name, failed, filled, errors, out)      # 10.0.0
    out.update(filled=filled, errors=errors)
    return out


def _fell_short(counts: dict) -> bool:
    """Did a source's fill end without asking for everything, or without an
    answer for much of it? Its step is a warning then."""
    return any(counts.get(k) for k in ("blocked", "silent", "skipped", "no_answer"))


def _dates_after_a_crash(symbols: list) -> None:
    """The app's Zacks worker does this too: a fill that raised had saved rows
    as it went, but never reached the step that takes their report dates."""
    try:
        from .earnings_reconcile import reconcile_earnings_dates
        reconcile_earnings_dates(affected_tickers=list(symbols))
    except Exception as exc:              # noqa: BLE001 - never masks the crash
        log.debug("report dates after the crashed fill: %s", exc)


def _finnhub_ready(run: Run) -> bool:
    from .finnhub_client import get_api_key
    if get_api_key():
        return True
    run.warn("no Finnhub API key set - Finnhub skipped (Data > Set Finnhub API Key)")
    return False


def _smart_candidates(run: Run, sources: tuple) -> list:
    from .earnings_history import find_smart_refresh_candidates
    cand_skip = set(run.skip("ohlcv")) | set.intersection(*(run.left_out(s) for s in sources))
    candidates = find_smart_refresh_candidates(run.universe_symbols(), cand_skip)
    kept, trimmed = trim_all_blocked(candidates, [run.combined(s) for s in sources])
    if trimmed:
        run.say(f"Earnings smart refresh: skipped {trimmed:,} no-history ticker(s) every "
                f"running source ({' + '.join(sources)}) has blacklisted.")
    return kept


def _quiet(run: Run, sources: tuple, due: list) -> list:
    """10.0.1 (BUG-10.0.0-04): the companies whose next report is overdue while no
    calendar has a date for it (`asks.quiet`)."""
    from . import asks
    try:
        return asks.quiet(run.universe_symbols(), {s: run.combined(s) for s in sources}, due=due)
    except Exception as exc:                  # noqa: BLE001 - never costs the refresh
        log.warning("companies without a report date were not looked for: %s", exc)
        return []


def _ask_list(run: Run, key: str, due: list) -> tuple:
    """`(tickers, skip set, doubts)` for one source: the due ones, what it owes
    from an earlier night, those whose wait is over, and for Zacks a few of its
    skip list that shouldn't be there (`asks`; Finviz's are asked by the weekly
    sweep)."""
    from . import asks
    skip = run.combined(key)
    syms = asks.ask_list(key, due, skip=skip, universe=run.universe_symbols())
    doubts: list = []
    if key == "zacks" and int(config.ZACKS_DOUBT_MAX_PER_RUN) > 0:
        path, _fmt, label = _SKIP_FILES["zacks"]
        try:
            keep = set(run.skip("ohlcv")) | run.etf_adr() | set(syms)
            doubts = [t for t in asks.doubtful("zacks", path(), label,
                                               universe=set(run.universe_symbols()) - keep,
                                               cap=int(config.ZACKS_DOUBT_MAX_PER_RUN))]
        except Exception as exc:          # noqa: BLE001 - never costs the refresh
            log.warning("the Zacks skip list was not re-checked: %s", exc)
    return syms + doubts, skip - set(doubts), tuple(doubts)


def _earnings(run: Run, st: Step, *, sources: Optional[tuple] = None):
    if sources is None:
        sources = ("finviz", "zacks") + (
            ("finnhub",) if (run.opts.with_finnhub or config.FINNHUB_IN_AUTO_REFRESH) else ())
    if "finnhub" in sources and not _finnhub_ready(run):
        sources = tuple(s for s in sources if s != "finnhub")
    if not run.universe_symbols():
        st.status, st.summary = "skipped", "no universe"
        return
    candidates = _smart_candidates(run, sources)
    limit = int(config.ZACKS_SMART_REFRESH_BULK_THRESHOLD)
    if len(candidates) > limit and not run.opts.allow_bulk:
        st.status = "warning"
        st.summary = f"{len(candidates):,} tickers due - over the {limit:,} limit, skipped"
        run.warn(f"the earnings smart refresh found {len(candidates):,} tickers due (a "
                 f"bulk-sized run, usually a first fill or a recovery); skipped. Run "
                 f"`refresh earnings --allow-bulk`, or answer the app's prompt")
        return
    quiet = _quiet(run, sources, candidates)
    plan = {k: _ask_list(run, k, candidates + quiet) for k in sources}
    if not any(syms for syms, _skip, _d in plan.values()):
        st.status, st.summary = "ok", "no ticker due"
        return
    run.say(f"Earnings smart refresh: {len(candidates):,} due"
            + (f", {len(quiet):,} overdue without a report date" if quiet else "")
            + " - " + ", then ".join(
        f"{k} ({len(plan[k][0]):,})" for k in sources) + ".")
    results: dict = {}
    run.parts({k: len(plan[k][0]) for k in sources})
    # 10.0.0 (BUG-9.7.2-01): one after another. They used to run side by side,
    # and Zacks's browser page took the connections Finviz was using.
    for key in sources:
        syms, skip, doubts = plan[key]
        if not syms or run.stopped():
            results[key] = {"source": key, "tickers": len(syms), "filled": 0, "errors": 0}
            run.part_done(key)
            continue
        before = len(run.warnings)
        try:
            results[key] = _source_fill(run, key, syms, skip, mode="targeted", doubts=doubts)
        except Exception as exc:                         # noqa: BLE001
            results[key] = {"source": key, "error": f"{type(exc).__name__}: {exc}"}
            log.error("smart refresh %s failed:\n%s", key, traceback.format_exc())
        finally:
            run.part_done(key)
        if key == "zacks" and (results[key].get("blocked") or results[key].get("silent")):
            run.zacks_stopped_at, run.zacks_step = time.monotonic(), st
            run.zacks_warnings = run.warnings[before:]
    run.save_skips()
    st.counts = {"due": len(candidates), "sources": results}
    if quiet:
        st.counts["quiet"] = len(quiet)
    if any("newer" in r for r in results.values()):
        st.counts["newer"] = len(set().union(*(r.get("newer", ()) for r in results.values())))
    st.summary = _earnings_summary(st.counts)
    if any(r.get("error") for r in results.values()):
        st.status = "failed"
    elif any(_fell_short(r) for r in results.values()):
        st.status = "warning"


def _earnings_summary(counts: dict) -> str:
    """'160 due; 8 got a new quarter (finviz 5, zacks 3); data for 70 of 78 at
    finviz, 36 of 183 at zacks'. 10.0.1 (BUG-10.0.0-05): it said "finviz 70 filled",
    which is what the source had, not what was new."""
    results = counts["sources"]
    text = f"{counts['due']:,} due"
    if counts.get("quiet"):
        text += f" and {counts['quiet']:,} overdue without a report date"
    error = {k: f" ({r['error']})" if r.get("error") else "" for k, r in results.items()}
    if "newer" not in counts:
        return text + "; " + ", ".join(f"{k} {r.get('filled', 0)} filled{error[k]}"
                                       for k, r in results.items())
    who = ", ".join(f"{k} {len(r['newer']):,}" for k, r in results.items() if r.get("newer"))
    return (f"{text}; {counts['newer']:,} got a new quarter" + (f" ({who})" if who else "")
            + "; data for " + ", ".join(f"{r.get('filled', 0):,} of {r.get('tickers', 0):,} at {k}{error[k]}"
                                        for k, r in results.items()))


def _new_quarters(r: dict) -> str:
    """', 5 with a new quarter' for a source's result, or nothing."""
    return f", {len(r['newer']):,} with a new quarter" if "newer" in r else ""


def _zacks_again(run: Run, st: Step):
    """10.0.0: Zacks was stopped earlier in this refresh (a block, or no
    answers). Ask it once more for what it owes, half an hour later at the
    earliest; what is missing after that is asked first the next night."""
    from . import asks
    wait = float(config.ZACKS_SECOND_TRY_AFTER_SEC) - (time.monotonic() - run.zacks_stopped_at)
    if wait > 0:
        at = datetime.now() + timedelta(seconds=wait)
        run.say(f"Zacks is asked again at {at:%H:%M}.")
        run.progress(0, 0, detail=f"waiting until {at:%H:%M}")
        run.stop_event.wait(wait)
    if run.stopped():
        return
    skip = run.combined("zacks")
    syms = [t for t in asks.owed("zacks") if t not in skip][:int(config.OWED_MAX_PER_RUN)]
    if not syms:
        st.status, st.summary = "ok", "nothing left to ask"
        return
    r = _source_fill(run, "zacks", syms, skip, mode="targeted")
    run.save_skips()
    st.counts = r
    st.summary = f"{len(syms):,} asked again, {r.get('filled', 0):,} filled{_new_quarters(r)}"
    if _fell_short(r):
        st.status = "warning"
        return
    for msg in run.zacks_warnings:        # it is put right
        run.unwarn(msg)
    if run.zacks_step is not None and run.zacks_step.status == "warning" and not any(
            _fell_short(x) for k, x in (run.zacks_step.counts.get("sources") or {}).items() if k != "zacks"):
        run.zacks_step.status = "ok"


def _source(run: Run, st: Step, key: str):
    mode = run.opts.mode or "gap"
    if key == "finnhub" and not _finnhub_ready(run):
        st.status, st.summary = "warning", "no Finnhub API key"
        return
    if mode == "smart":
        return _earnings(run, st, sources=(key,))
    zacks_skip = set(run.skip("ohlcv")) | run.skip("zacks") | run.etf_adr()
    skip = zacks_skip if key == "zacks" else run.combined(key)
    if run.opts.tickers:
        syms, skip, label = [t.upper() for t in run.opts.tickers], set(), "spot"
        mode = "gap"
    elif mode == "bulk":
        syms, label = run.universe_symbols(), "bulk"
    else:
        if key == "zacks":
            from .earnings_history import find_zacks_gap_tickers as find
        elif key == "finviz":
            from .finviz_fill import find_finviz_gap_tickers as find
        else:
            from .finnhub_fill import find_finnhub_gap_tickers as find
        syms, label = find(run.universe_symbols(), skip), "gap"
        if not syms:
            st.status, st.summary = "ok", f"every ticker already has {key} history"
            return
    r = _source_fill(run, key, syms, skip, mode=mode)
    run.save_skips()
    st.counts = r
    st.summary = f"{label}: {r.get('tickers', 0):,} ticker(s), {r.get('filled', 0)} filled" \
                 f"{_new_quarters(r)}, {r.get('errors', 0)} errors"
    if _fell_short(r):
        st.status = "warning"


def _reconcile(run: Run, st: Step):
    from .earnings_reconcile import reconcile_earnings_dates
    res = reconcile_earnings_dates()
    st.counts = {"result": list(res) if isinstance(res, tuple) else res}
    st.summary = "earnings_dates.parquet rebuilt from every source"


def _sector_map(run: Run, st: Step):
    from .sector_map import bulk_fill_sectors, load_sector_map, stale_sector_tickers, \
        targeted_fill_sectors
    black = set(run.skip("ohlcv"))
    syms = run.universe_symbols()
    if (run.opts.mode or "gap") == "bulk":
        filled, errors = bulk_fill_sectors(syms, black, progress_cb=run.progress,
                                           stop_flag=run.stop_flag)
    else:
        existing = load_sector_map()
        mapped = set(existing["ticker"]) if existing is not None else set()
        gaps = [s for s in syms if s not in mapped and s not in black]
        in_universe = set(syms) - black
        stale = [t for t in stale_sector_tickers(existing)
                 if t in in_universe][:config.SECTOR_STALE_MAX_PER_RUN]
        have = set(gaps)
        gaps += [t for t in stale if t not in have]
        filled, errors = targeted_fill_sectors(gaps, black, progress_cb=run.progress,
                                               stop_flag=run.stop_flag)
        if not filled and errors >= 5 * config.NONE_ANSWERED_WARN_MIN and not run.stopped():
            st.status = "warning"
            run.warn(f"no source gave a sector for any of {errors:,} ticker(s)")
    st.counts = {"filled": filled, "errors": errors}
    st.summary = f"{filled} filled, {errors} errors / no data"


def _finviz_sweep(run: Run, st: Step, *, scheduled: bool):
    """One page per ticker for everything finviz has (`finviz_snapshot_fill`).
    10.0.0: attributes and revisions were two sweeps of the same page."""
    from . import asks
    from . import finviz_snapshot as fvs
    from . import finviz_snapshot_fill as ff
    from .skiplists import manual_entries
    gap = (run.opts.mode or "stale") == "gap" and not scheduled
    if scheduled and not run.opts.force and not any(
            refresh_state.calendar_days_due(key, config.FINVIZ_SNAPSHOT_STALE_DAYS, _legacy(key))
            for key in (refresh_state.FINVIZ_SWEEP, refresh_state.REVISIONS_SWEEP)):
        st.status, st.summary = "skipped", "not due (weekly)"
        return
    skip = run.combined("finviz_snapshot")
    # 9.7.2 (BUG-9.7.1-05): a refresh asks old "not found" entries of tickers
    # that still trade again.
    rechecks: list = []
    if not gap:
        try:
            rechecks = fvs.not_found_rechecks(fvs.listed_symbols(run.universe_df()))
        except Exception as exc:                         # noqa: BLE001
            log.warning("finviz 'not found' re-check skipped: %s", exc)
        skip = skip - set(rechecks)
        refresh_state.sweep_begin()
    due = ff.due(run.universe_symbols(), skip=skip, revisions_skip=run.combined("finviz"),
                 rechecks=rechecks, gap=gap)
    if not due.todo:
        st.status, st.summary = "ok", "nothing stale"
        if not gap:
            refresh_state.sweep_done()
        return
    from .revisions_sweep import eta_hours
    run.say(f"Finviz sweep: {len(due.todo):,} ticker(s) (~{eta_hours(len(due.todo)):.1f} h)"
            + (f", {len(due.revisions):,} with estimate revisions due" if due.revisions else "")
            + (f", {len(rechecks):,} 'not found' before and asked again" if rechecks else ""))
    missing_again: set = set()
    # The quarters of funds and blacklisted tickers aren't wanted, nor of the
    # ones the owner put on the finviz list by hand. 10.0.1: ADRs' are.
    path, _fmt, label = _SKIP_FILES["finviz"]
    no_quarters = set(run.skip("ohlcv")) | run.left_out("finviz") | manual_entries(path(), label)

    def not_found(sym):
        missing_again.add(str(sym).upper())
        run.add_skip("finviz_snapshot", sym, "not_found")
    covered: set = set()
    import pandas as pd
    since = pd.Timestamp.now(tz="UTC")
    summary = ff.run_sweep(due.todo, skip=skip, revisions_due=due.revisions,
                           no_quarters=no_quarters, on_not_found=not_found,
                           on_covered=covered.add,
                           progress=lambda d, t, _s: run.progress(d, t), should_stop=run.stopped)
    back = covered & run.skip("finviz")
    for sym in back:
        run.drop_skip("finviz", sym)
    asks.answered("finviz", covered)
    run.save_skips()
    _sweep_result(run, st, summary, len(due.todo), "Data > Refresh Finviz Attributes")
    if back:
        st.counts["back_on_earnings_list"] = len(back)
        run.say(f"Finviz sweep: {len(back):,} ticker(s) of the finviz skip list have quarters "
                f"now and left it ({', '.join(sorted(back)[:8])}{', ...' if len(back) > 8 else ''})")
    if not gap and (summary or {}).get("finished"):
        refresh_state.sweep_done()
    if rechecks:
        served, missing = fvs.settle_not_found_rechecks(rechecks, missing_again, since=since)
        run.skip("finviz_snapshot").difference_update(served)
        st.counts.update(rechecked=len(rechecks), back_on_finviz=len(served),
                         still_not_found=len(missing))
        run.say(f"Finviz sweep: of {len(rechecks):,} 'not found' ticker(s) asked again, "
                f"{len(served):,} are back on finviz"
                + (f" ({', '.join(served[:8])}{', ...' if len(served) > 8 else ''})" if served else "")
                + f", {len(missing):,} still missing")


def _revisions(run: Run, st: Step):
    from . import revisions_sweep as rsw
    covered = rsw.covered_symbols() & {s.upper() for s in run.universe_symbols()}
    if not covered:
        st.status, st.summary = "skipped", "no finviz-covered ticker"
        return
    skip = run.combined("finviz")
    stale = rsw.stale_symbols(sorted(covered), max_age_days=config.ESTIMATE_REVISIONS_REFETCH_DAYS,
                              skip=skip)
    if not stale:
        st.status, st.summary = "ok", "nothing stale"
        refresh_state.set_stamp(refresh_state.REVISIONS_SWEEP)
        return
    run.say(f"Estimate revisions: {len(stale):,} of {len(covered):,} covered ticker(s) "
            f"(~{rsw.eta_hours(len(stale)):.1f} h)")
    summary = rsw.run_refresh(stale, progress=lambda d, t, _s: run.progress(d, t),
                              should_stop=run.stopped)
    if (summary or {}).get("finished"):
        refresh_state.set_stamp(refresh_state.REVISIONS_SWEEP)
    _sweep_result(run, st, summary, len(stale), "Data > Refresh Estimate Revisions")


_SWEEP_WHY = {"throttled": "finviz kept throttling", "offline": "the internet connection was gone",
              "layout": "finviz has likely changed its page"}


def _sweep_result(run: Run, st: Step, summary, due: int, menu: str) -> None:
    """A sweep's counts, and whether it got through. 9.7.0: one that finviz
    throttled and the sweep abandoned used to read as done."""
    summary = summary or {}
    st.counts = {k: v for k, v in summary.items() if isinstance(v, (int, float, str))}
    words = {"quarters": "with new or corrected quarters", "newer_quarters": "with a newer quarter"}
    st.summary = f"{due:,} due; " + ", ".join(
        f"{words.get(k, k.replace('_', ' '))} {v:,}" if isinstance(v, int)
        else f"{k.replace('_', ' ')} {v}"
        for k, v in st.counts.items() if not isinstance(v, bool) and k != "why")
    if isinstance(summary.get("newer"), list):
        st.counts["newer"] = summary["newer"]
    if isinstance(summary.get("error"), str):
        st.status = "failed"
    elif summary.get("aborted"):
        why = _SWEEP_WHY.get(summary.get("why") or "throttled", str(summary.get("why")))
        st.status = "warning"
        st.summary += f"; ABORTED ({why})"
        run.warn(f"{st.title}: abandoned, {why}. What it fetched is saved; the next refresh "
                 f"goes on with the rest, or {menu} does")


DAILY_STEPS = ("Store passes", "Universe", "OHLCV update", "Split artifacts",
               "Nasdaq calendar", "Yahoo dates", "Earnings smart refresh")
SWEEP_STEPS = job_progress.WEEKLY_STEPS         # "Finviz sweep"


def _daily(run: Run):
    if run.tracker:                      # what is still to come, for the window
        run.tracker.plan(DAILY_STEPS + (SWEEP_STEPS if run.opts.sweeps else ()))
    run.step("passes", "Store passes", _passes)
    run.step("universe", "Universe", _universe)
    later = not run.stopped() and _prices_can_wait(run)
    res = None

    def prices():
        out = run.step("ohlcv", "OHLCV update", _ohlcv, gate=True)
        run.step("splits", "Split artifacts", _splits)
        return out
    if not later:
        res = prices()
    swept = run.step("nasdaq", "Nasdaq calendar", _nasdaq, scheduled=True)
    if swept:
        run.step("yahoo-dates", "Yahoo dates", _yahoo)
    # A stopped or partial OHLCV update suppresses the earnings refresh, as in
    # the app (`_on_update_done`: want_smart = auto-refresh and not stopped).
    if res is not None and res.stopped:
        run.steps.append(Step("earnings", "Earnings smart refresh", "skipped",
                              "the OHLCV update was stopped"))
    else:
        run.step("earnings", "Earnings smart refresh", _earnings)
    if later:
        prices()
    _retry_empty_prices(run)             # before the sweeps, which take hours
    if run.opts.sweeps:
        run.step("attributes", "Finviz sweep", _finviz_sweep, scheduled=True)
    if run.zacks_stopped_at is not None:
        run.step("zacks-again", "Zacks again", _zacks_again)


_SINGLE = {
    "universe": ("Universe", _universe, {}),
    "ohlcv": ("OHLCV update", _ohlcv, {"gate": False}),
    "splits": ("Split artifacts", _splits, {}),
    "nasdaq": ("Nasdaq calendar", _nasdaq, {"scheduled": False}),
    "yahoo-dates": ("Yahoo dates", _yahoo, {}),
    "earnings": ("Earnings smart refresh", _earnings, {}),
    "zacks": ("Zacks earnings", _source, {"key": "zacks"}),
    "finviz": ("Finviz earnings", _source, {"key": "finviz"}),
    "finnhub": ("Finnhub earnings", _source, {"key": "finnhub"}),
    "reconcile": ("Reconcile dates", _reconcile, {}),
    "sector-map": ("Sector map", _sector_map, {}),
    "attributes": ("Finviz sweep", _finviz_sweep, {"scheduled": False}),
    "revisions": ("Estimate revisions", _revisions, {}),
}


# ── the entry point ───────────────────────────────────────────────────────

def _open_log() -> Optional[logging.Handler]:
    try:
        d = Path(config.LOG_DIR)
        d.mkdir(parents=True, exist_ok=True)
        h = logging.FileHandler(d / f"refresh_{datetime.now():%Y%m%d_%H%M%S}.log",
                                encoding="utf-8")
        h.setFormatter(logging.Formatter("%(asctime)s  %(name)-24s %(levelname)-8s %(message)s",
                                         "%H:%M:%S"))
        h.setLevel(logging.INFO)
        logging.getLogger("scanner").addHandler(h)
        return h
    except Exception as exc:
        log.debug("refresh log not opened: %s", exc)
        return None


def _say_unsaved(run: Run) -> None:
    """Rows a store could not take (its file could not be read) are kept for
    its next write; they are lost when the program ends (10.0.0)."""
    from . import safe_store
    try:
        for name, n in safe_store.held_rows().items():
            run.warn(f"{n:,} row(s) were not saved: {name} could not be read. They are "
                     f"fetched again next time")
    except Exception as exc:              # noqa: BLE001
        log.debug("held rows not reported: %s", exc)


def _watch_stop(run: Run, done: threading.Event) -> None:
    while not done.wait(STOP_POLL_SEC):
        if run.stop_asked():
            run.request_stop()
            return


def run(target: str, opts: Optional[Options] = None, *,
        on_line: Optional[Callable[[str], None]] = None,
        job: Optional[str] = None, run_obj: Optional[Run] = None) -> dict:
    """Run one refresh in this process and return its report. The caller
    holds the store's one-copy guard. Never raises for a step's failure; a
    refusal (unknown target, store schema) comes back with its exit code."""
    opts = opts or Options()
    if target not in TARGETS:
        raise RefreshError(f"unknown refresh {target!r}; choose one of: "
                           + ", ".join(TARGETS), EXIT_REFUSED)
    r = run_obj or Run(target, opts, on_line=on_line, job=job)
    refresh_state.clear_stop()
    # A fresh status file: write_status merges, and the last run's "finished"
    # would make this one look finished to `refresh status` / `refresh stop` and
    # the app's "already running" message (found in the 2026-12-12 smoke).
    refresh_state.clear_status()
    handler = _open_log()
    done = threading.Event()
    net.listen(r.say, r.beat)             # a wait for the internet shows (10.0.0)
    pulse = _Pulse(r)
    logging.getLogger("scanner").addHandler(pulse)
    watcher = threading.Thread(target=_watch_stop, args=(r, done), name="refresh-stop", daemon=True)
    watcher.start()
    code, refused = EXIT_OK, None
    r.status(force=True, step="starting")
    try:
        with keep_awake():
            if target == "daily":
                _daily(r)
            else:
                r.step("schema", "Store check", _schema)
                title, fn, kw = _SINGLE[target]
                r.step(target, title, fn, **kw)
                _retry_empty_prices(r)
    except RefreshError as exc:
        refused, code = str(exc), exc.code
        r.say(f"Refused: {exc}")
    finally:
        done.set()
        net.listen(None)
        logging.getLogger("scanner").removeHandler(pulse)
        try:
            r.save_skips()
        except Exception:
            pass
        _say_unsaved(r)
    finished = datetime.now()
    failed = [s for s in r.steps if s.status == "failed"]
    if code == EXIT_OK and failed:
        code = EXIT_ERROR
    report = {
        "command": "refresh", "target": target, "title": TARGETS[target].title,
        "ok": code == EXIT_OK, "exit_code": code, "refused": refused,
        "stopped": r.stop_event.is_set(),
        "started": r.started.isoformat(timespec="seconds"),
        "finished": finished.isoformat(timespec="seconds"),
        "seconds": round((finished - r.started).total_seconds(), 1),
        "steps": [s.as_dict() for s in r.steps], "warnings": list(r.warnings),
        "data_dir": str(config.DATA_DIR), "job": job,
    }
    try:
        refresh_state.write_status(finished=True, ok=report["ok"],
                                   summary=summary_line(report))
    except Exception:
        pass
    refresh_state.clear_stop()
    if handler is not None:
        logging.getLogger("scanner").removeHandler(handler)
        handler.close()
    return report


def _fmt_duration(sec: float) -> str:
    sec = int(sec or 0)
    h, rem = divmod(sec, 3600)
    m = rem // 60
    return f"{h}h{m:02d}m" if h else f"{m}m" if m else f"{sec}s"


def summary_line(report: dict) -> str:
    """One line for the toast / the job record."""
    title = report.get("title") or "Data refresh"
    if report.get("refused"):
        return f"{title}: refused - {report['refused']}"
    if report.get("handed_off"):
        return f"{title}: the app is open - it runs the refresh itself"
    bits = []
    for s in report.get("steps", []):
        if s["name"] in ("schema", "passes"):
            continue
        if s["status"] in ("ok", "warning", "failed", "stopped") and s.get("summary"):
            tag = {"failed": " FAILED", "stopped": " (stopped)"}.get(s["status"], "")
            bits.append(f"{s['title']}: {s['summary']}{tag}")
    head = f"{title} " + ("stopped" if report.get("stopped") else
                          "finished" if report.get("ok") else "finished with errors")
    head += f" in {_fmt_duration(report.get('seconds', 0))}"
    text = head + (". " + "; ".join(bits) if bits else ".")
    if report.get("warnings"):
        text += f" ({len(report['warnings'])} warning(s) - see the log)"
    return text


_SHORT = {"universe": "universe", "ohlcv": "OHLCV", "empty-prices": "empty prices",
          "splits": None, "nasdaq": "calendar", "zacks-again": "Zacks again",
          "yahoo-dates": "Yahoo dates", "earnings": "earnings", "zacks": "Zacks",
          "finviz": "Finviz", "finnhub": "Finnhub", "reconcile": "dates reconciled",
          "sector-map": "sector map", "attributes": "attributes", "revisions": "revisions"}


def _short_step(s: dict) -> Optional[str]:
    name, c, status = s["name"], s.get("counts") or {}, s["status"]
    label = _SHORT.get(name)
    if label is None or status == "skipped" and name not in ("earnings",):
        return None
    if status == "failed":
        return f"{label} FAILED"
    if name == "earnings" and status == "stopped" and not c.get("due"):
        return "earnings stopped"        # 9.7.1: it read "none due", unchecked
    if name == "ohlcv":
        txt = f"OHLCV {c.get('updated', 0):,} updated"
        return txt + (" (gave up early)" if c.get("gave_up") else
                      " (not complete)" if c.get("incomplete") else
                      f" ({c['errors']:,} err)" if c.get("errors") else "")
    if name == "empty-prices":
        return f"{c.get('repaired', 0):,} empty prices filled" \
            + (f", {c['left']:,} still empty" if status == "warning" and c.get("left") else "")
    if name == "nasdaq":
        return f"calendar {c.get('tickers', 0):,} tickers"
    if name == "earnings":
        if status in ("skipped", "warning") and "limit" in (s.get("summary") or ""):
            return f"earnings skipped ({c.get('due', 0):,} due, over the limit)" if c.get("due") \
                else "earnings skipped (bulk-sized)"
        if not c.get("due") and not c.get("quiet"):
            return "earnings none due"
        if "newer" in c:
            return f"earnings {c.get('due', 0):,} due, {c['newer']:,} with a new quarter"
        filled = sum(int(r.get("filled", 0) or 0) for r in (c.get("sources") or {}).values())
        return f"earnings {c.get('due', 0):,} due, {filled:,} filled"
    if status == "stopped":
        return f"{label} stopped"
    return label if name in ("reconcile",) else f"{label} done"


def toast_text(report: dict) -> str:
    """The short form for a toast (256 characters) and the job record."""
    title = report.get("title") or "Data refresh"
    if report.get("refused") or report.get("handed_off"):
        return summary_line(report)
    head = f"{title} " + ("stopped" if report.get("stopped") else
                          "done" if report.get("ok") else "finished with errors")
    head += f" ({_fmt_duration(report.get('seconds', 0))})"
    bits = [b for b in (_short_step(s) for s in report.get("steps", [])) if b]
    text = head + (": " + "; ".join(bits) if bits else "")
    n = len(report.get("warnings") or [])
    return text + (f". {n} warning(s) - see the log" if n else "")
