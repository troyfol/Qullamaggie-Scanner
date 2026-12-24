"""Data refreshes run inside the open app (9.4.0).

Two ways in, one engine (`refresh.run`, the command line's own):

* **Hand-off.** A scheduled refresh that finds the app open (the store's
  one-copy guard is the app's) leaves its command in
  `scanner_data/refresh_requests/`; the owner chose that the open app runs it
  (2026-12-11). A timer looks every `POLL_MS`; a request waits while any of
  the app's own data jobs runs (the launch update, a fill, a sweep), so two
  writers never race. When it finishes: a toast, a line in the log, a run
  record for the job, and the app re-reads what it caches (the universe, the
  skip lists, the latest-data date).
  9.5.0: the jobs that run after it start then, too.
  10.0.0: this is how every scheduled refresh runs. When the app is closed the
  job opens it minimized for that (`scheduled` window: no launch update, no
  questions, the request is taken at once), and it stays open afterwards. The
  job's process waits for the receipt this leaves (`refresh_state`): it runs the
  refresh itself should the app die on the way.
* **The Command tab.** `refresh ...` typed there runs the same way (a separate
  command-line process would be refused by the guard the app holds).

The engine runs on a QThread, never on the GUI thread; Stop (or closing the
app) asks it to stop at the next ticker.
"""
from __future__ import annotations

import logging
import threading
from datetime import datetime, timedelta
from typing import Callable, Optional

from PyQt6.QtCore import QObject, QThread, QTimer, pyqtSignal
from PyQt6.QtWidgets import QApplication

from .. import job_progress, refresh, refresh_state

log = logging.getLogger("scanner.gui")

POLL_MS = 30_000
FIRST_POLL_MS = 60_000           # after the launch chain has started
SCHEDULED_POLL_MS = 1_500        # opened for a scheduled refresh: it is waiting
STALE_REQUEST_HOURS = 24

# The app's own data jobs (attribute names on the window). A hand-off waits
# while any of them runs.
_DATA_WORKERS = (
    ("_update_worker", "the OHLCV update"), ("_universe_worker", "the universe refresh"),
    ("_earnings_worker", "an earnings-dates fill"), ("_finviz_worker", "a Finviz fill"),
    ("_zacks_worker", "a Zacks fill"), ("_finnhub_worker", "a Finnhub fill"),
    ("_sector_worker", "a sector fill"), ("_fv_sweep_worker", "the Finviz attribute refresh"),
    ("_rev_worker", "an estimate revisions refresh"),
)


class RefreshThread(QThread):
    line = pyqtSignal(str)
    done = pyqtSignal(dict)

    def __init__(self, target: str, opts, *, job: Optional[str] = None, parent=None):
        super().__init__(parent)
        self.target, self.opts, self.job = target, opts, job
        # 9.5.0: a job handed to the app shows as running too (the Jobs tab).
        self.tracker = job_progress.start(job, ["refresh", target], ran_in="app") if job else None
        self._run = refresh.Run(target, opts, on_line=self.line.emit, job=job,
                                tracker=self.tracker)

    def request_stop(self) -> None:
        self._run.request_stop()

    def run(self) -> None:
        try:
            report = refresh.run(self.target, self.opts, job=self.job, run_obj=self._run)
        except refresh.RefreshError as exc:
            report = {"command": "refresh", "target": self.target, "ok": False,
                      "exit_code": exc.code, "refused": str(exc), "steps": [],
                      "title": refresh.TARGETS.get(self.target, refresh.TARGETS["daily"]).title}
        except Exception as exc:                          # noqa: BLE001
            log.exception("in-app refresh crashed")
            report = {"command": "refresh", "target": self.target, "ok": False, "exit_code": 1,
                      "refused": f"{type(exc).__name__}: {exc}", "steps": [], "title": "Data refresh"}
        if self.tracker:
            self.tracker.finish(ok=bool(report.get("ok")), stopped=bool(report.get("stopped")),
                                summary=refresh.toast_text(report))
        self.done.emit(report)


def busy_reason(win) -> Optional[str]:
    """What data job of the app's own is running now, or None."""
    for attr, label in _DATA_WORKERS:
        w = getattr(win, attr, None)
        try:
            if w is not None and w.isRunning():
                return label
        except RuntimeError:                              # a deleted wrapper
            continue
    return None


def parse_request(argv: list):
    """`(target, Options)` from a request's command line, or raises ValueError."""
    import contextlib
    import io
    from .. import cli
    err = io.StringIO()
    try:
        with contextlib.redirect_stderr(err):
            a = cli.build_parser().parse_args(list(argv))
    except SystemExit:
        raise ValueError(err.getvalue().strip().splitlines()[-1] if err.getvalue().strip()
                         else "not a refresh command") from None
    if a.command != "refresh" or a.target in ("stop", "status"):
        raise ValueError("not a refresh command")
    problems = cli._refresh_problems(a)
    if problems:
        raise ValueError("; ".join(problems))
    return a.target, cli._refresh_options(a)


class AppRefresh(QObject):
    def __init__(self, win):
        super().__init__()
        self.win = win
        self.thread: Optional[RefreshThread] = None
        self._origin = ""
        self._on_line: Optional[Callable] = None
        self._on_done: Optional[Callable] = None
        self._timer: Optional[QTimer] = None
        self._waiting_logged = False
        self._request: Optional[str] = None   # its file name, when someone watches it

    # -- the poll --
    def start_polling(self, *, at_once: bool = False) -> None:
        if self._timer is not None:
            return
        self._timer = QTimer(self)
        self._timer.setInterval(POLL_MS)
        self._timer.timeout.connect(self.poll)
        if at_once:
            self._timer.start()
            QTimer.singleShot(SCHEDULED_POLL_MS, self.poll)
        else:
            QTimer.singleShot(FIRST_POLL_MS, self._timer.start)

    def stop_polling(self) -> None:
        if self._timer is not None:
            self._timer.stop()
            self._timer = None

    def running(self) -> bool:
        return self.thread is not None and self.thread.isRunning()

    def poll(self) -> Optional[str]:
        """Take one waiting request when the app is idle. Returns what it did."""
        reqs = refresh_state.pending_requests()
        if not reqs or self.running():
            return None
        why = busy_reason(self.win)
        if why:
            if not self._waiting_logged:
                self._say(f"A scheduled data refresh is waiting for {why} to finish.")
                self._waiting_logged = True
            return "waiting"
        self._waiting_logged = False
        req = refresh_state.take_request(reqs[0])
        if req is None:
            return None
        created = refresh_state._parse(req.get("created"))
        if created and datetime.now() - created > timedelta(hours=STALE_REQUEST_HOURS):
            self._say(f"Dropped a data refresh handed over {created:%Y-%m-%d %H:%M} - "
                      f"more than {STALE_REQUEST_HOURS} hours ago.")
            if req.get("watch"):
                refresh_state.write_receipt(req["file"], refresh_state.DECLINED, why="stale")
            elif req.get("job"):
                self._after_job(req["job"], ok=False, why="did not run", text="", warning=True)
            return "stale"
        try:
            target, opts = parse_request(req["argv"])
        except ValueError as exc:
            self._say(f"Ignored a handed-over refresh ({' '.join(req['argv'])}): {exc}")
            if req.get("watch"):
                refresh_state.write_receipt(req["file"], refresh_state.DECLINED, why=str(exc))
            return "invalid"
        who = f"scheduled job '{req['job']}'" if req.get("job") else "the command line"
        self._say(f"Running a data refresh handed over by {who}: {' '.join(req['argv'])}")
        self._request = req["file"] if req.get("watch") else None
        refused = self.start(target, opts, origin="handoff", job=req.get("job"))
        self._tell_watcher(refresh_state.RUNNING if refused is None else refresh_state.DECLINED,
                           why=refused)
        return "started"

    def _tell_watcher(self, state: str, **fields) -> None:
        """10.0.0: the job's own process is waiting to hear how it goes."""
        if self._request is None:
            return
        refresh_state.write_receipt(self._request, state, **fields)
        if state != refresh_state.RUNNING:
            self._request = None

    def closing(self) -> None:
        """The app is being closed with a refresh under way: it stops (what it
        has done is saved), and that is no reason to run it again."""
        if self.running():
            self._tell_watcher(refresh_state.CLOSED)

    def _after_job(self, job: Optional[str], *, ok: bool, why: str, text: str,
                   warning: bool) -> None:
        """Start (or skip) what runs after `job`, then toast `text` - off the GUI
        thread: Task Scheduler takes a moment and a toast holds for seconds."""
        def go():
            from .. import jobs
            got = jobs.follow(job, ok=ok, why=why) if job else {}
            bad = bool(got.get("failed") or got.get("skipped"))
            if text:
                self._toast_now(jobs.with_note(text, got.get("note", "")), warning or bad)
            elif bad:
                self._toast_now(f"{job}:{got['note']}", True)
            # 9.6.0: the last job of the night brings up the account of them all.
            if job:
                jobs.report_when_last(got.get("started") or ())
        threading.Thread(target=go, name="refresh-toast", daemon=True).start()

    # -- running --
    def start(self, target: str, opts, *, origin: str, job: Optional[str] = None,
              on_line: Optional[Callable] = None, on_done: Optional[Callable] = None) -> Optional[str]:
        """Start a refresh; returns why it can't (None when started)."""
        if self.running():
            return "a data refresh is already running in the app"
        why = busy_reason(self.win)
        if why:
            return f"{why} is running - start the refresh when it finishes"
        self._origin, self._on_line, self._on_done = origin, on_line, on_done
        t = RefreshThread(target, opts, job=job)
        t.line.connect(self._line)
        t.done.connect(self._done)
        self.thread = t
        t.start()
        return None

    def stop(self) -> bool:
        if self.running():
            self.thread.request_stop()
            return True
        return False

    def _say(self, msg: str) -> None:
        try:
            self.win.log_panel.write_line(msg)
        except Exception:                                 # noqa: BLE001
            log.info("%s", msg)

    def _line(self, msg: str) -> None:
        self._say(msg)
        if self._on_line:
            try:
                self._on_line(msg)
            except Exception:                             # noqa: BLE001
                pass

    def _done(self, report: dict) -> None:
        job = (report or {}).get("job")
        self._reload_window()
        text = refresh.toast_text(report) if report.get("steps") or report.get("refused") \
            else refresh.summary_line(report)
        warn = (not report.get("ok")) or bool(report.get("warnings")) or bool(report.get("stopped"))
        self._say(refresh.summary_line(report))
        # 9.6.0: the record first, so the finished-jobs window (brought up
        # after the chain is settled) lists this run.
        recorded = None
        if job:
            try:
                from .. import jobs
                recorded = jobs.record_app_run(job, report, summary=text, warning=warn)
            except Exception as exc:                      # noqa: BLE001
                log.warning("run record for '%s' not written: %s", job, exc)
        self._tell_watcher(refresh_state.DONE, exit_code=int(report.get("exit_code") or 0),
                           summary=text, recorded=bool(recorded))
        if self._origin == "handoff":
            stopped = bool(report.get("stopped"))
            self._after_job(job, ok=bool(report.get("ok")) and not stopped,
                            why="was stopped" if stopped else
                            "did not run" if report.get("refused") else "failed",
                            text=text, warning=warn)
        cb, self._on_done = self._on_done, None
        if cb:
            try:
                cb(report)
            except Exception:                             # noqa: BLE001
                log.exception("refresh done callback failed")
        self.thread = None

    @staticmethod
    def _toast_now(text: str, warning: bool) -> None:
        try:
            from .. import notify
            notify.toast(text, warning=warning)
        except Exception as exc:                          # noqa: BLE001
            log.debug("refresh toast failed: %s", exc)

    def _reload_window(self) -> None:
        """Re-read what the window caches from the stores the refresh wrote."""
        win = self.win
        try:
            win._reload_after_data_refresh()
        except Exception as exc:                          # noqa: BLE001
            log.warning("reload after the data refresh failed: %s", exc)
