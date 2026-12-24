"""Estimate revisions in the GUI (v9.0.0, Phase 5).

* The weekly finviz sweep brings the revisions along (10.0.0).
* `Data -> Refresh Estimate Revisions...` — the paced, staleness-ordered sweep
  over the finviz-covered tickers (`revisions_sweep`), with Stop and a status
  report. It shares the finviz limiter (every request is the `ty=ea` earnings
  page) and refuses to start while any other finviz job runs. Not part of the
  market-open update.
* An offer at launch when only the revisions are due (the finviz sweep's own
  offer covers them otherwise): never starts a run on its own, stamped when a
  run has gone through its list, and a due-but-nothing-stale check just
  re-stamps.
* "Refresh revisions for passers" (session bar): when a revision family is
  live and the End is the latest data date, a scan first runs its funnel
  WITHOUT the revision families, refreshes the passers whose revisions are
  older than the families' Max fetch age, then runs the real scan. A lookup
  refreshes its typed tickers the same way (its list is its universe). Count
  and time estimate in the log; asks before going over the cap; Stop during
  the refresh finishes the scan on the data as it stood and says so.

Module functions taking the window, in the style of `source_fills.py`, so
`main_window.py` keeps one-line handlers.
"""
from __future__ import annotations

import logging
from datetime import datetime
from typing import Callable, Optional

from PyQt6.QtWidgets import QMessageBox

from .. import config
from .. import refresh_state
from .. import revisions_sweep as rsw

log = logging.getLogger("scanner.gui.revisions")

LAST_RUN_KEY = "last_revisions_sweep_iso"
# Log-panel line every N tickers (the worker signals every 25).
LOG_EVERY = 250

_KIND_LABEL = {"sweep": "Estimate revisions refresh",
               "passers": "Revisions refresh for passers"}


def _say(win, msg: str) -> None:
    try:
        win.status.showMessage(msg)
    except Exception:
        pass
    try:
        win.log_panel.write_line(msg)
    except Exception as exc:
        log.debug("log panel write failed: %s", exc)


# ─────────────────────────────────────────────────────────────────────────
# Finviz job exclusivity
# ─────────────────────────────────────────────────────────────────────────

_FINVIZ_JOBS = (
    ("_finviz_worker", "a Finviz earnings fill"),
    ("_fv_sweep_worker", "the Finviz attribute refresh"),
    ("_rev_worker", "an estimate revisions refresh"),
)


def finviz_job_running(win) -> Optional[str]:
    """What finviz job is running now, or None."""
    for attr, label in _FINVIZ_JOBS:
        w = getattr(win, attr, None)
        if w is None:
            continue
        try:
            if w.isRunning():
                return label
        except RuntimeError:          # a deleted QThread wrapper
            continue
    return None


# ─────────────────────────────────────────────────────────────────────────
# The sweep
# ─────────────────────────────────────────────────────────────────────────

def is_sweep_due(win) -> bool:
    """True iff the last sweep was at least ESTIMATE_REVISIONS_STALE_DAYS
    calendar days ago (or never). Same calendar-day rule as the attribute
    sweep's `_is_finviz_sweep_due`."""
    try:
        legacy = win._qsettings().value(LAST_RUN_KEY)
    except Exception as exc:
        log.debug("Could not read %s: %s", LAST_RUN_KEY, exc)
        return False           # never nag on an unreadable setting
    # 9.4.0: the newer of refresh_state.json and the registry.
    return refresh_state.calendar_days_due(
        refresh_state.REVISIONS_SWEEP, config.ESTIMATE_REVISIONS_STALE_DAYS, legacy)


def stamp_sweep_now(win) -> None:
    now = datetime.now().isoformat(timespec="seconds")
    try:
        refresh_state.set_stamp(refresh_state.REVISIONS_SWEEP, now)
    except Exception as exc:
        log.debug("Could not write the revisions sweep stamp: %s", exc)
    try:
        win._qsettings().setValue(LAST_RUN_KEY, now)
    except Exception as exc:
        log.debug("Could not stamp the revisions sweep: %s", exc)


def sweep_candidates(win) -> tuple:
    """`(stale, covered, skip)`: the covered tickers whose revisions are
    older than ESTIMATE_REVISIONS_REFETCH_DAYS (stalest first)."""
    covered = rsw.covered_symbols() & set(win._finviz_universe_symbols())
    skip = set(win._combined_finviz_skip_set())
    stale = rsw.stale_symbols(sorted(covered),
                              max_age_days=config.ESTIMATE_REVISIONS_REFETCH_DAYS,
                              skip=skip)
    return stale, covered, skip


def maybe_prompt_sweep(win) -> None:
    """Launch-time offer. Never starts a run by itself."""
    try:
        if not is_sweep_due(win) or win._is_finviz_sweep_due():
            return              # that sweep's offer includes the revisions
        if finviz_job_running(win):
            return              # ask next launch rather than queue behind it
        stale, covered, _skip = sweep_candidates(win)
        if not covered:
            return
        if not stale:
            stamp_sweep_now(win)    # due by the clock, nothing to fetch
            return
        answer = QMessageBox.question(
            win, "Estimate Revisions Are Overdue",
            "%s of %s finviz-covered tickers have estimate revisions older "
            "than %d days or never fetched - roughly <b>%.1f hours</b> of "
            "requests at %gs pacing.<br><br>"
            "This runs in the background, does not block scanning, and can be "
            "stopped at any time; everything already fetched is kept.<br><br>"
            "Run it now?"
            % (format(len(stale), ","), format(len(covered), ","),
               config.ESTIMATE_REVISIONS_REFETCH_DAYS, rsw.eta_hours(len(stale)),
               config.FINVIZ_MIN_INTERVAL_SEC),
            QMessageBox.StandardButton.Yes | QMessageBox.StandardButton.No,
            QMessageBox.StandardButton.No)
        if answer == QMessageBox.StandardButton.Yes:
            start(win, stale, kind="sweep")
        else:
            win.status.showMessage(
                "Estimate revisions are overdue - run Data > Refresh Estimate "
                "Revisions when convenient.")
    except Exception as exc:
        log.warning("Estimate revisions due-check skipped: %s", exc)


def refresh_menu(win) -> None:
    """Data -> Refresh Estimate Revisions..."""
    busy = finviz_job_running(win)
    if busy:
        QMessageBox.information(
            win, "Estimate Revisions",
            f"Not started: {busy} is running. Finviz jobs share one request "
            f"budget, so this waits until it finishes or is stopped.")
        return
    stale, covered, skip = sweep_candidates(win)
    if not covered:
        QMessageBox.information(
            win, "Estimate Revisions",
            "No finviz-covered tickers yet - run a Finviz earnings fill first.")
        return
    if not stale:
        QMessageBox.information(
            win, "Estimate Revisions",
            "Everything is current: every covered ticker was fetched within "
            "the last %d days." % config.ESTIMATE_REVISIONS_REFETCH_DAYS)
        return
    msg = ("Finviz-covered tickers: %s<br>"
           "Skip-listed: %s<br>"
           "Older than %d days or never fetched: <b>%s</b><br><br>"
           "One earnings-page request each at %gs pacing - roughly "
           "<b>%.1f hours</b>, stalest first.<br><br>"
           "This does not block scanning and can be stopped at any time; "
           "everything already fetched is kept, and the next run resumes "
           "with whatever is still stalest.<br><br>Start the refresh?"
           % (format(len(covered), ","), format(len(skip & covered), ","),
              config.ESTIMATE_REVISIONS_REFETCH_DAYS, format(len(stale), ","),
              config.FINVIZ_MIN_INTERVAL_SEC, rsw.eta_hours(len(stale))))
    if QMessageBox.question(
            win, "Refresh Estimate Revisions", msg,
            QMessageBox.StandardButton.Yes | QMessageBox.StandardButton.No,
            QMessageBox.StandardButton.No) != QMessageBox.StandardButton.Yes:
        return
    start(win, stale, kind="sweep")


def start(win, symbols, *, kind: str, on_done: Optional[Callable] = None):
    """Launch the refresh worker, or return None (with a log line) when
    another finviz job is running. Only a SWEEP stamps the weekly clock, and
    only once it has gone through its list (`_on_done`)."""
    busy = finviz_job_running(win)
    if busy:
        _say(win, f"{_KIND_LABEL[kind]} not started: {busy} is running.")
        return None
    from .workers import RevisionsRefreshWorker
    worker = RevisionsRefreshWorker(symbols, kind=kind, parent=win)
    worker.progress.connect(lambda d, t, s: _on_progress(win, worker, d, t, s))
    worker.finished_refresh.connect(lambda s: _on_done(win, worker, s, on_done))
    win._rev_worker = worker
    worker.start()
    _say(win, "%s started: %s ticker(s) at %gs pacing (~%.1f %s)%s"
         % (_KIND_LABEL[kind], format(len(symbols), ","),
            config.FINVIZ_MIN_INTERVAL_SEC,
            *_eta(len(symbols)),
            ". Data > Stop Estimate Revisions Refresh to cancel." if kind == "sweep"
            else ". Stop cancels the refresh; the scan then runs on the data "
                 "as it stands."))
    return worker


def _eta(n: int) -> tuple:
    h = rsw.eta_hours(n)
    return (h, "h") if h >= 1.5 else (h * 60, "min")


def stop_menu(win) -> None:
    worker = getattr(win, "_rev_worker", None)
    if worker is None or not worker.isRunning():
        QMessageBox.information(win, "Estimate Revisions",
                                "No estimate revisions refresh is running.")
        return
    worker.stop()
    _say(win, f"{_KIND_LABEL.get(worker.kind, 'Revisions refresh')}: stop requested - "
              "finishing the current ticker.")


def _counts(summary: dict) -> str:
    return ("%s fetched, %s without history, %s not covered, %s blocked, %s errors"
            % tuple(format(n, ",") for n in
                    (*(summary.get(k, 0) for k in (rsw.OK, rsw.NO_HISTORY, rsw.NOT_COVERED,
                                                   rsw.BLOCKED)),
                     summary.get(rsw.ERROR, 0) + summary.get(rsw.NETWORK, 0))))


def _on_progress(win, worker, done: int, total: int, summary: dict) -> None:
    label = _KIND_LABEL.get(worker.kind, "Revisions refresh")
    pct = (done / total * 100.0) if total else 0.0
    eta = _eta(max(0, total - done))
    line = "%s: %s/%s (%.0f%%) - %s - ~%.1f %s left" % (
        label, format(done, ","), format(total, ","), pct, _counts(summary), *eta)
    win.status.showMessage(line)
    if done % LOG_EVERY == 0 or done == total:
        try:
            win.log_panel.write_line(line)
        except Exception as exc:
            log.debug("progress line failed: %s", exc)


def _on_done(win, worker, summary: dict, on_done) -> None:
    if getattr(win, "_rev_worker", None) is worker:
        win._rev_worker = None
    label = _KIND_LABEL.get(worker.kind, "Revisions refresh")
    if worker.kind == "sweep" and summary.get("finished"):
        stamp_sweep_now(win)
    # A crash is reported as text under "error"; the sweep counts the tickers
    # that failed under the same key (9.7.0: one of those is not a crash).
    if isinstance(summary.get("error"), str):
        _say(win, f"{label} failed: {summary['error']}")
    else:
        tail = (" (ABORTED - %s; the next run resumes from staleness)"
                % ("no internet connection" if summary.get("why") == "offline"
                   else "finviz throttling") if summary.get("aborted")
                else " (stopped)" if summary.get("stopped") else "")
        _say(win, "%s done%s: %s of %s ticker(s) - %s."
             % (label, tail, format(summary.get("done", 0), ","),
                format(summary.get("requested", 0), ","), _counts(summary)))
    if on_done is not None:
        try:
            on_done(summary)
        except Exception as exc:
            log.error("revisions refresh continuation failed: %s", exc, exc_info=True)


def status_report(win) -> None:
    """Data -> Estimate Revisions Coverage... Fetches nothing."""
    covered = rsw.covered_symbols()
    ages = rsw.fetch_ages_days(covered)
    have = [a for a in ages.values() if a is not None]
    fresh = sum(1 for a in have if a <= config.ESTIMATE_REVISIONS_STALE_DAYS)
    worker = getattr(win, "_rev_worker", None)
    running = worker is not None and worker.isRunning()
    QMessageBox.information(
        win, "Estimate Revisions Coverage",
        "Finviz-covered tickers: %s<br>"
        "With a revisions file: %s<br>"
        "Fetched within %d days: %s<br>"
        "Never fetched: %s%s"
        % (format(len(covered), ","), format(len(have), ","),
           config.ESTIMATE_REVISIONS_STALE_DAYS, format(fresh, ","),
           format(len(covered) - len(have), ","),
           "<br><br>A refresh is running now." if running else ""))


# ─────────────────────────────────────────────────────────────────────────
# Per-run passer refresh
# ─────────────────────────────────────────────────────────────────────────

# `live_specs`, `without_revisions` and `max_fetch_age` live in the Qt-free
# `revisions_sweep` (v9.0.0, Phase 8) so the headless run spec / CLI runs the
# same passer refresh; re-exported here (identity preserved).
live_specs = rsw.live_specs
without_revisions = rsw.without_revisions
max_fetch_age = rsw.max_fetch_age


def wanted(win, params_list, labeled_tfs, sequenced, *, what: str = "Scan") -> bool:
    """Is a passer refresh due for this run? Says why not when the option is
    on but cannot apply."""
    chk = getattr(win, "chk_refresh_revisions", None)
    if chk is None or not chk.isChecked() or not live_specs(params_list):
        return False
    try:
        latest = win._latest_data_date()
    except Exception:
        latest = None
    backdated = sequenced or latest is None or any(
        e < latest for _lbl, _s, e in labeled_tfs)
    if backdated:
        _say(win, f"Refresh revisions for passers: skipped - the {what.lower()}'s "
                  f"End is backdated (the stored history already covers it).")
        return False
    return True


def ask_cap(win, n: int, cap: int) -> str:
    """'all' | 'cap' | 'none' — over-the-cap question. Tests stub this."""
    box = QMessageBox(win)
    box.setWindowTitle("Refresh Revisions for Passers")
    v, unit = _eta(n)
    vc, unitc = _eta(cap)
    box.setText(
        f"{n:,} passers have estimate revisions older than the Max fetch age "
        f"- about {v:.0f} {unit} of requests at "
        f"{config.FINVIZ_MIN_INTERVAL_SEC:g}s pacing, above the {cap:,} cap."
        f"<br><br>Refresh all of them, only the {cap:,} stalest (~{vc:.0f} "
        f"{unitc}), or scan on the stored revisions?")
    b_all = box.addButton(f"Refresh all {n:,}", QMessageBox.ButtonRole.AcceptRole)
    b_cap = box.addButton(f"Refresh {cap:,} stalest", QMessageBox.ButtonRole.AcceptRole)
    box.addButton("Scan without refreshing", QMessageBox.ButtonRole.RejectRole)
    box.exec()
    clicked = box.clickedButton()
    return "all" if clicked is b_all else "cap" if clicked is b_cap else "none"


def refresh_then_run(win, candidates, params_list, *, what: str,
                     run: Callable[[list], None]) -> None:
    """Refresh the stale ones among `candidates`, then `run(notes)`. `run` is
    always called exactly once (also when nothing needs fetching, the user
    declines, another finviz job is running, or the refresh is stopped)."""
    covered = rsw.covered_symbols()
    skip = set(win._combined_finviz_skip_set())
    pool = [s for s in candidates if s.upper() in covered and s.upper() not in skip]
    age = max_fetch_age(params_list)
    if not pool:
        _say(win, f"Refresh revisions for passers: none of the {len(candidates):,} "
                  f"{'passers' if what == 'Scan' else 'tickers'} are finviz-covered "
                  f"- nothing to refresh.")
        run([])
        return
    stale = rsw.stale_symbols(pool, max_age_days=age)
    if not stale:
        note = (f"Refresh revisions for passers: all {len(pool):,} covered "
                f"{'passers' if what == 'Scan' else 'tickers'} were fetched "
                f"within {age} days - nothing to refresh.")
        _say(win, note)
        run([])
        return
    cap = int(config.ESTIMATE_REVISIONS_PASSER_CAP)
    if len(stale) > cap:
        choice = ask_cap(win, len(stale), cap)
        if choice == "none":
            note = (f"Refresh revisions for passers: declined - {len(stale):,} "
                    f"stale; the {what.lower()} ran on the stored revisions.")
            _say(win, note)
            run([note])
            return
        if choice == "cap":
            stale = stale[:cap]
    v, unit = _eta(len(stale))
    _say(win, f"Refresh revisions for passers: {len(stale):,} of {len(pool):,} "
              f"covered {'passers' if what == 'Scan' else 'tickers'} are older "
              f"than {age} days - refreshing (~{v:.0f} {unit}) before the "
              f"{what.lower()} finishes.")
    ctx = {"stopped": False, "n": len(stale)}
    win._rev_passers = ctx

    def _continue(summary):
        win._rev_passers = None
        done = int(summary.get("done", 0))
        if summary.get("stopped") or ctx["stopped"]:
            note = (f"Revisions refresh stopped after {done:,} of {ctx['n']:,} - "
                    f"this {what.lower()} ran on the revisions as they stood.")
        elif summary.get("aborted"):
            note = (f"Revisions refresh aborted (finviz throttling) after "
                    f"{done:,} of {ctx['n']:,} - this {what.lower()} ran on the "
                    f"revisions as they stood.")
        elif summary.get("error"):
            note = (f"Revisions refresh failed ({summary['error']}) - this "
                    f"{what.lower()} ran on the stored revisions.")
        else:
            note = f"Revisions refreshed for {done:,} ticker(s) before this {what.lower()}."
        _say(win, note)
        run([note])

    worker = start(win, stale, kind="passers", on_done=_continue)
    if worker is None:                  # another finviz job is running
        win._rev_passers = None
        note = ("Refresh revisions for passers: not run - another finviz job "
                f"is running; this {what.lower()} ran on the stored revisions.")
        _say(win, note)
        run([note])


def start_scan_prepass(win, symbols, params_list, *, sequenced: bool,
                       omit_intra: bool, run_full: Callable[[list], None]) -> None:
    """Pass 1 of a passer refresh: the funnel WITHOUT the revision families.
    On its result: refresh the passers, then `run_full(notes)`."""
    from .workers import ScanWorker
    pre = [(lbl, without_revisions(p)) for lbl, p in params_list]
    _say(win, f"Refresh revisions for passers: pass 1 - running the funnel "
              f"without the revision filters over {len(symbols):,} tickers...")
    holder = {}

    def _done(result):
        worker = holder.get("w")
        if getattr(win, "_worker", None) is worker:
            win._worker = None
        stopped = worker is not None and worker._stop.is_set()
        if stopped:
            win.btn_scan.setEnabled(True)
            win.btn_stop.setEnabled(False)
            _say(win, "Scan stopped during the passer pre-pass - no revisions "
                      "were refreshed and the scan did not run.")
            return
        passers = sorted(result.total_unique_symbols())
        _say(win, f"Refresh revisions for passers: pass 1 kept {len(passers):,} "
                  f"ticker(s).")
        refresh_then_run(win, passers, params_list, what="Scan", run=run_full)

    worker = ScanWorker(symbols, pre, sequenced=sequenced, omit_intra_run=omit_intra)
    holder["w"] = worker
    win._worker = win._start_worker(worker, progress=win._on_scan_progress,
                                    finished=_done)


def on_stop(win) -> bool:
    """Stop pressed: stop a passer refresh in flight (the scan then runs on
    the data as it stood). True when there was one."""
    ctx = getattr(win, "_rev_passers", None)
    worker = getattr(win, "_rev_worker", None)
    if ctx is None or worker is None or worker.kind != "passers":
        return False
    ctx["stopped"] = True
    worker.stop()
    _say(win, "Stop requested - finishing the current revisions fetch, then the "
              "scan runs on the data as it stands.")
    return True
