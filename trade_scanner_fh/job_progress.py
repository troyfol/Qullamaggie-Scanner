"""Progress of running background jobs (9.5.0) — Qt-free.

Every job run (`jobs.run_job`: a scan, backtest, refresh, validate or describe
started by Task Scheduler) keeps one small file while it runs:
`scanner_data/job_progress/<id>.json` — the job, its steps, the count, the
latest line. The progress window (`gui/progress_window.py`, a separate
process), the app's Background jobs tab and `schedule progress` only READ it,
so nothing that happens to a window can touch a run that is hours in.

* **Alive or not:** the run holds a named mutex keyed to its file
  (`single_instance`), which Windows releases however the process ends. A file
  whose run neither finished nor holds its mutex belongs to a run that died.
* **Stop:** `request_stop(entry)` leaves `<id>.stop` beside the file; the run
  polls it (`Tracker.stop_requested`) at the next ticker.
* **Never in the way:** a progress file that can't be written is skipped. No
  method here raises into the job it reports on.

Code that reports (the CLI, the refresh engine) asks for `current()`: the
tracker of the job this process is running, or None for a typed command.
"""
from __future__ import annotations

import json
import logging
import os
import re
import threading
import time
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from typing import Optional

from . import single_instance

log = logging.getLogger("scanner.jobs")

PROGRESS_DIR = "job_progress"
SHOW_FILE = "show.request"          # asks a running progress window to show itself
VIEWER_KEY = "viewer"               # the progress window's own one-copy mutex
WRITE_EVERY_SEC = 1.0               # counts; a step change is written at once
STOP_POLL_SEC = 0.5
KEEP_ENDED_SEC = 600                # an ended run's file is swept after this
STOPPABLE = ("refresh", "scan", "backtest")

RUNNING, FINISHED, LOST = "running", "finished", "lost"

# The daily refresh's weekly step, last because it takes hours.
WEEKLY_STEPS = ("Finviz sweep",)

_CURRENT: Optional["Tracker"] = None


def _config():
    from . import config
    return config


def progress_dir() -> Path:
    return Path(_config().DATA_DIR) / PROGRESS_DIR


# ── the run's side ────────────────────────────────────────────────────────

class Tracker:
    """What one job run reports. Thread-safe: a refresh counts from several
    threads (two earnings sources at once)."""

    def __init__(self, job: str, argv, *, log_path=None, ran_in: str = "runner",
                 started: Optional[datetime] = None):
        argv = [str(a) for a in argv]
        command = argv[0] if argv else ""
        started = started or datetime.now()
        slug = re.sub(r"[^A-Za-z0-9._-]+", "_", str(job)).strip("._") or "job"
        self.id = f"{started:%Y%m%d-%H%M%S}-{slug}-{os.getpid()}"
        self.path = progress_dir() / f"{self.id}.json"
        self._lock = threading.RLock()
        self._wrote_at = 0.0
        self._stop = False
        self._stop_at = 0.0
        self.closed = False
        self.data = {
            "id": self.id, "job": str(job), "argv": argv, "command": command,
            "ran_in": ran_in, "pid": os.getpid(), "log": str(log_path) if log_path else None,
            "started": started.isoformat(timespec="seconds"), "started_t": time.time(),
            "stoppable": command in STOPPABLE, "steps": [], "step": None, "step_t": time.time(),
            "done": None, "total": None, "count_t": None, "count_from": None,
            "detail": "", "line": "", "finished": False,
        }

    def open(self) -> "Tracker":
        """Hold the run's mutex, then show the file (a reader must never see a
        running file without its mutex)."""
        single_instance.acquire(self.path)
        self._write(force=True)
        return self

    # -- steps --
    def plan(self, titles) -> None:
        """The steps still to come, replacing whatever was listed before."""
        with self._lock:
            self.data["steps"] = [{"title": str(t), "state": "pending"} for t in titles]
            self._write(force=True)

    def begin(self, title: str) -> None:
        title = str(title)
        with self._lock:
            steps = self.data["steps"]
            at = next((i for i, s in enumerate(steps)
                       if s["title"] == title and s["state"] == "pending"), None)
            for s in steps:
                if s["state"] == "running":
                    s["state"] = "ok"
            if at is None:
                at = max((i for i, s in enumerate(steps) if s["state"] != "pending"),
                         default=-1) + 1
                steps.insert(at, {"title": title, "state": "pending"})
            for s in steps[:at]:                 # passed over: the run left them out
                if s["state"] == "pending":
                    s["state"] = "skipped"
            steps[at]["state"] = "running"
            self.data.update(step=title, step_t=time.time(), done=None, total=None,
                             count_t=None, count_from=None, detail="")
            self._write(force=True)

    def end(self, title: str, state: str = "ok", summary: str = "") -> None:
        with self._lock:
            for s in self.data["steps"]:
                if s["title"] == title and s["state"] == "running":
                    s["state"] = state or "ok"
                    if summary:
                        s["summary"] = str(summary)
            self._write(force=True)

    # -- the count --
    def count(self, done, total, detail: Optional[str] = None) -> None:
        try:
            done, total = int(done), int(total)
        except (TypeError, ValueError):
            return
        with self._lock:
            d = self.data
            if d["count_t"] is None or total != d["total"] or done < (d["done"] or 0):
                d["count_t"], d["count_from"] = time.time(), done
            d["done"], d["total"] = done, total
            if detail is not None:
                d["detail"] = str(detail)
            self._write()

    def line(self, text: str) -> None:
        text = " ".join(str(text).split())
        if not text or text.startswith("──"):     # a step's heading: the step says it
            return
        with self._lock:
            self.data["line"] = text[:300]
            self._write()

    # -- stopping --
    def stop_requested(self) -> bool:
        """Has someone asked this run to stop? Polled per ticker, so the file
        is looked at only every STOP_POLL_SEC; once yes, always yes."""
        if self._stop:
            return True
        now = time.monotonic()
        if now - self._stop_at < STOP_POLL_SEC:
            return False
        self._stop_at = now
        try:
            self._stop = self.path.with_suffix(".stop").exists()
        except OSError:
            return False
        if self._stop:
            with self._lock:
                self.data["stopping"] = True
                self._write(force=True)
        return self._stop

    # -- the end --
    def finish(self, *, ok: bool, summary: str = "", stopped: bool = False) -> None:
        """The run's last word, then its mutex. Safe to call twice."""
        with self._lock:
            if self.closed:
                return
            self.closed = True
            for s in self.data["steps"]:
                if s["state"] == "running":
                    s["state"] = "stopped" if stopped else "ok" if ok else "failed"
            self.data.update(finished=True, finished_t=time.time(), ok=bool(ok),
                             stopped=bool(stopped), summary=str(summary or ""))
            for _try in range(5):                 # a reader may have the file open
                if self._write(force=True):
                    break
                time.sleep(0.1)
        try:
            self.path.with_suffix(".stop").unlink(missing_ok=True)
        except OSError:
            pass
        single_instance.release(self.path)

    def _write(self, *, force: bool = False) -> bool:
        now = time.monotonic()
        if not force and now - self._wrote_at < WRITE_EVERY_SEC:
            return False
        self._wrote_at = now
        self.data["updated_t"] = time.time()
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            _config().atomic_write_text(self.path, json.dumps(self.data, default=str))
            return True
        except Exception as exc:                  # noqa: BLE001 - never the job's problem
            log.debug("job progress not written: %s", exc)
            return False


def start(job: str, argv, **kw) -> Optional[Tracker]:
    """A tracker for a job that starts now, or None when one can't be made."""
    try:
        sweep()
        return Tracker(job, argv, **kw).open()
    except Exception as exc:                      # noqa: BLE001
        log.debug("job progress not started: %s", exc)
        return None


def current() -> Optional[Tracker]:
    """The tracker of the job THIS process is running (None: a typed command)."""
    return _CURRENT


@contextmanager
def tracking(tracker: Optional[Tracker]):
    global _CURRENT
    prior, _CURRENT = _CURRENT, tracker
    try:
        yield tracker
    finally:
        _CURRENT = prior


# ── the readers' side ─────────────────────────────────────────────────────

READ_TRIES = 5
READ_WAIT_SEC = 0.02


def _read(path: Path) -> Optional[dict]:
    """10.0.1: a file that is being replaced at this moment can't be opened;
    it can a moment later."""
    for attempt in range(READ_TRIES):
        if attempt:
            time.sleep(READ_WAIT_SEC)
        try:
            d = json.loads(path.read_text(encoding="utf-8"))
            return d if isinstance(d, dict) and d.get("id") else None
        except FileNotFoundError:
            return None
        except (OSError, ValueError):
            continue
    return None


def alive(path: Path) -> bool:
    return single_instance.mutex_name(path) in single_instance._HANDLES \
        or single_instance.held_elsewhere(path)


def entries() -> list:
    """Every run with a progress file, oldest first, each with `state`
    (running / finished / lost) and `path`."""
    out = []
    try:
        paths = sorted(progress_dir().glob("*.json"))
    except OSError:
        return out
    for p in paths:
        d = _read(p)
        if d is None:
            continue
        if not d.get("finished") and not alive(p):
            # It may have finished between the two looks: read it once more.
            d = _read(p) or d
            d["state"] = FINISHED if d.get("finished") else LOST
        else:
            d["state"] = FINISHED if d.get("finished") else RUNNING
        d["path"] = str(p)
        out.append(d)
    return out


def running() -> list:
    return [e for e in entries() if e["state"] == RUNNING]


def request_stop(entry: dict) -> None:
    Path(entry["path"]).with_suffix(".stop").write_text(
        datetime.now().isoformat(timespec="seconds"), encoding="utf-8")


def sweep(*, now: Optional[float] = None) -> int:
    """Remove the files of runs that ended a while ago. Returns how many."""
    now = now or time.time()
    n = 0
    for e in entries():
        if e["state"] == RUNNING:
            continue
        ended = e.get("finished_t") or e.get("updated_t") or 0
        if now - float(ended) < KEEP_ENDED_SEC:
            continue
        p = Path(e["path"])
        for f in (p, p.with_suffix(".stop")):
            try:
                f.unlink(missing_ok=True)
            except OSError:
                pass
        n += 1
    return n


# ── the progress window's one copy ────────────────────────────────────────

def viewer_key() -> Path:
    return progress_dir() / VIEWER_KEY


def ask_to_show() -> None:
    d = progress_dir()
    d.mkdir(parents=True, exist_ok=True)
    (d / SHOW_FILE).write_text("show", encoding="utf-8")


def take_show_request() -> bool:
    try:
        (progress_dir() / SHOW_FILE).unlink()
        return True
    except OSError:
        return False


# ── one run in words ──────────────────────────────────────────────────────

def fmt_duration(sec) -> str:
    sec = max(0, int(sec or 0))
    h, rem = divmod(sec, 3600)
    m = rem // 60
    if h:
        return f"{h} h {m:02d} min"
    return f"{m} min" if m else f"{sec} s"


def count_text(e: dict) -> str:
    done, total = e.get("done"), e.get("total")
    if not isinstance(done, (int, float)) or not isinstance(total, (int, float)) or total <= 0:
        return ""
    return f"{int(done):,} of {int(total):,}"


def percent(e: dict) -> Optional[int]:
    return min(100, int(e["done"] * 100 / e["total"])) if count_text(e) else None


def seconds_left(e: dict, *, now: Optional[float] = None) -> Optional[float]:
    """Time left in the CURRENT STEP at its rate so far; None until the rate
    means something (20 seconds and 10 counted)."""
    if not count_text(e) or not e.get("count_t"):
        return None
    now = now or time.time()
    took = now - float(e["count_t"])
    made = e["done"] - (e.get("count_from") or 0)
    if took < 20 or made < 10:
        return None
    return max(0.0, took / made * (e["total"] - e["done"]))


def step_text(e: dict) -> str:
    """'Step 3 of 9 - OHLCV update' (the number only when steps are planned)."""
    step = e.get("step") or "Starting"
    steps = e.get("steps") or []
    at = next((i for i, s in enumerate(steps, 1) if s.get("state") == "running"), None)
    return f"Step {at} of {len(steps)} - {step}" if at and len(steps) > 1 else step


def describe(e: dict) -> str:
    """One line for a person: 'OHLCV update 8,200 of 14,772 (started 23:59)'."""
    bits = " ".join(b for b in (e.get("step") or "starting", count_text(e)) if b)
    if e.get("stopping"):
        bits = f"stopping - {bits}"
    started = str(e.get("started") or "")[11:16]
    return bits + (f" (started {started})" if started else "")


def stop_note(e: dict) -> str:
    """What stopping this run keeps and loses."""
    cmd = e.get("command")
    if cmd == "refresh":
        return ("It stops at the next ticker. Everything already fetched is kept, and the "
                "next refresh picks up the rest.")
    if cmd == "scan":
        return "A stopped scan writes no results; the last results file stays as it is."
    if cmd == "backtest":
        return "The scans finished so far are kept, so the next run picks up from there."
    return ""
