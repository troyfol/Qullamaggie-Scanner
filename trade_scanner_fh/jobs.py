"""Scheduled command-line jobs (9.1.0).

Any command the CLI can run (`scan`, `validate`, `describe`, `backtest`) can
be scheduled to run at a set time on set days, through Windows Task Scheduler,
so jobs run whether or not the app is open (while you are logged on: the
toast needs your desktop). Each run shows a toast with its result and keeps a
record.

Where things live:

* the job list: ``scanner_data/scheduled_jobs.json`` (written by `schedule`
  and the app's Scans > Schedule... "Background jobs" tab; never by a run);
* one task per job in Task Scheduler, in a folder per data folder:
  ``\\Trade Scanner FH\\store-<hash>\\<job name>``, so a second install (or a
  dev store) never touches another's tasks;
* each run's record, log and the command's JSON output:
  ``scanner_data/job_runs/<job>/`` (the newest `KEEP_RUNS` kept);
* a scheduled preset scan's results, when no --out is given:
  ``job_results/`` BESIDE scanner_data (the CLI never writes inside it).

9.5.0: a job can run AFTER another one instead of at a time. Its task has no
trigger; the other job's run starts it when it has ended well ("After one job,
the next" below).

10.0.0: a scheduled `refresh` runs in the app. The job's process opens the app
minimized (or finds it open), hands it the refresh and watches until it is
done; if the app doesn't come up, or dies on the way, it runs the refresh
itself ("A scheduled refresh runs in the app" below). Everything else still
runs without a window.

A task starts the app exe with a hidden switch (``Trade_Scanner_FH.exe
--run-job NAME``). The app exe has no console window, and the switch branches
off before Qt loads and before the app's one-copy guard, so a job runs beside
an open app. A job that writes (``scan --allow-writes``) takes that guard
itself and is refused while the app is open (see `single_instance.hold`).

Qt-free; `config` is imported lazily so the source-mode runner can point
TRADE_SCANNER_FH_DATA_DIR at its store before anything reads it.
"""
from __future__ import annotations

import contextlib
import csv
import hashlib
import io
import json
import logging
import os
import re
import subprocess
import sys
import tempfile
import threading
import time
import traceback
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
from typing import Optional
from xml.sax.saxutils import escape

log = logging.getLogger("scanner.jobs")

JOBS_FILE = "scheduled_jobs.json"
JOBS_VERSION = 1
RUNS_DIR = "job_runs"
RESULTS_DIR = "job_results"
TASK_ROOT = "\\Trade Scanner FH"
KEEP_RUNS = 30
SCHEDULABLE = ("scan", "validate", "describe", "backtest", "refresh")   # 9.4.0: + refresh
EXECUTION_LIMIT = "PT24H"        # a stuck run is stopped after a day
REFRESH_EXECUTION_LIMIT = "PT72H"  # 9.4.1: a first daily refresh with the weekly
                                   # sweep due can run most of a day
REFRESH_START_SPREAD_MIN = 45    # 10.0.0: a refresh starts up to this much after its
                                 # time, not at the same minute every night, unless
                                 # the job says how far itself (`within`, 10.0.1)
MAX_START_WINDOW_MIN = 12 * 60
TASK_DEFINITION = 2              # what a registered task looks like; a rise makes the
                                 # app register its jobs again (2: the start spread)
PROMPT_SECONDS = 60              # 9.4.1: the start-time choice, then on its own
RUN_SWITCH = "--run-job"
SCHEDULED_SWITCH = "--scheduled"     # 10.0.0: the app opened for a scheduled refresh
SHOW_SWITCH = "--show"               # ... on screen instead of minimized
PROGRESS_SWITCH = "--job-progress"   # 9.5.0: the progress window (gui/progress_window)
REPORT_SWITCH = "--job-report"       # 9.6.0: the finished-jobs window (gui/report_window)
VIEW_DELAY_SEC = 4.0             # a job shorter than this never brings it up
APP_EXE = "Trade_Scanner_FH.exe"
CREATE_NO_WINDOW = 0x08000000

DAY_NAMES = ("mon", "tue", "wed", "thu", "fri", "sat", "sun")
DAY_LABELS = ("Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun")
_DAY_XML = ("Monday", "Tuesday", "Wednesday", "Thursday", "Friday",
            "Saturday", "Sunday")
_BAD_NAME = re.compile(r'[\\/:*?"<>|\x00-\x1f]')
MAX_NAME = 60


class JobError(ValueError):
    """A job definition, or a Task Scheduler call, that cannot go ahead."""

    def __init__(self, errors):
        self.errors = [errors] if isinstance(errors, str) else list(errors)
        super().__init__("; ".join(self.errors))


@dataclass
class Job:
    name: str
    argv: list
    time: str = "17:30"
    days: list = field(default_factory=lambda: [0, 1, 2, 3, 4])
    enabled: bool = True
    created: str = ""
    after: str = ""      # 9.5.0: runs when the job of this name has finished
    within: Optional[int] = None   # 10.0.1: starts at a random moment in the minutes
                                   # after `time`; None = the default of what it runs

    def to_dict(self) -> dict:
        d = {"name": self.name, "argv": list(self.argv), "time": self.time,
             "days": sorted(set(self.days)), "enabled": bool(self.enabled),
             "created": self.created}
        if self.after:
            d["after"] = self.after
        if self.within is not None:
            d["within"] = self.within
        return d

    @classmethod
    def from_dict(cls, d: dict) -> "Job":
        days = [int(x) for x in d.get("days", []) if str(x).lstrip("-").isdigit()
                and 0 <= int(x) <= 6]
        try:
            within = check_within(d.get("within"))
        except JobError:                  # edited by hand: the default
            within = None
        return cls(name=str(d.get("name", "")), argv=[str(a) for a in d.get("argv", [])],
                   time=str(d.get("time", "17:30")), days=sorted(set(days)),
                   enabled=bool(d.get("enabled", True)),
                   created=str(d.get("created", "")), after=str(d.get("after") or ""),
                   within=within)

    @property
    def command(self) -> str:
        return self.argv[0] if self.argv else ""

    def command_line(self) -> str:
        return subprocess.list2cmdline(self.argv)

    def days_text(self) -> str:
        return days_text(self.days)

    def when_text(self) -> str:
        return (f"after '{self.after}'" if self.after else
                f"{window_text(self.time, spread_minutes(self))} {self.days_text()}")


# ── paths ──────────────────────────────────────────────────────────────────

def _config():
    from . import config
    return config


def jobs_path() -> Path:
    return Path(_config().DATA_DIR) / JOBS_FILE


def runs_root() -> Path:
    return Path(_config().DATA_DIR) / RUNS_DIR


def default_results_dir() -> Path:
    return Path(_config().DATA_DIR).parent / RESULTS_DIR


def store_key(data_dir=None) -> str:
    d = data_dir if data_dir is not None else _config().DATA_DIR
    key = str(Path(d).resolve()).lower().encode("utf-8")
    return hashlib.sha1(key).hexdigest()[:8]


def task_folder() -> str:
    return f"{TASK_ROOT}\\store-{store_key()}"


def task_path(name: str) -> str:
    return f"{task_folder()}\\{name}"


def slug(name: str) -> str:
    return re.sub(r"[^A-Za-z0-9._-]+", "_", name).strip("._") or "job"


def runs_dir(name: str) -> Path:
    return runs_root() / slug(name)


# ── the job list ───────────────────────────────────────────────────────────

def load_jobs(path: Optional[Path] = None) -> list:
    """The saved jobs. A missing file is an empty list; an unreadable one is
    an error (saving over it would silently drop every job in it)."""
    p = path if path is not None else jobs_path()
    try:
        raw = p.read_text(encoding="utf-8")
    except FileNotFoundError:
        return []
    except OSError as exc:
        raise JobError(f"cannot read {p}: {exc}") from exc
    try:
        data = json.loads(raw)
        entries = data["jobs"]
        if not isinstance(entries, list):
            raise TypeError("'jobs' is not a list")
    except (ValueError, KeyError, TypeError) as exc:
        raise JobError(f"{p} is not a valid job list ({exc}); fix or delete it") from exc
    return [Job.from_dict(e) for e in entries if isinstance(e, dict)]


def save_jobs(jobs: list, path: Optional[Path] = None) -> None:
    p = path if path is not None else jobs_path()
    _config().atomic_write_text(
        p, json.dumps({"version": JOBS_VERSION,
                       "jobs": [j.to_dict() for j in jobs]}, indent=1))


def find(jobs: list, name: str) -> Optional[Job]:
    key = name.strip().lower()
    return next((j for j in jobs if j.name.lower() == key), None)


# ── parsing what the user typed ────────────────────────────────────────────

def check_name(name: str) -> str:
    n = " ".join(str(name).split())
    if not n:
        raise JobError("the job needs a name")
    if len(n) > MAX_NAME:
        raise JobError(f"job names are at most {MAX_NAME} characters")
    if _BAD_NAME.search(n):
        raise JobError('a job name cannot contain \\ / : * ? " < > |')
    if n.strip(". ") != n:
        raise JobError("a job name cannot start or end with a dot")
    return n


def parse_time(text: str) -> str:
    m = re.fullmatch(r"\s*(\d{1,2}):(\d{2})\s*", str(text))
    if not m or int(m.group(1)) > 23 or int(m.group(2)) > 59:
        raise JobError(f"time {text!r}: use 24-hour HH:MM, e.g. 17:30")
    return f"{int(m.group(1)):02d}:{int(m.group(2)):02d}"


def check_within(value) -> Optional[int]:
    """How many minutes after its time a job may start, at random (0 = exactly on
    time), or None (not given)."""
    if value is None:
        return None
    try:
        n = int(value)
    except (TypeError, ValueError):
        n = -1
    if isinstance(value, bool) or not 0 <= n <= MAX_START_WINDOW_MIN:
        raise JobError(f"a random start is within 0 to {MAX_START_WINDOW_MIN} minutes, "
                       f"not {value!r}")
    return n


def _day(token: str) -> int:
    t = token.strip().lower()[:3]
    if t not in DAY_NAMES:
        raise JobError(f"day {token!r}: use mon tue wed thu fri sat sun, a range "
                       f"like mon-fri, or daily / weekdays / weekends")
    return DAY_NAMES.index(t)


def parse_days(text: str) -> list:
    """'mon-fri', 'daily', 'weekdays', 'weekends', 'mon,wed,fri', 'fri-mon'."""
    out: set = set()
    for token in re.split(r"[,\s]+", str(text).strip()):
        if not token:
            continue
        t = token.lower()
        if t in ("daily", "everyday", "all"):
            out.update(range(7))
        elif t in ("weekdays", "weekday"):
            out.update(range(5))
        elif t in ("weekends", "weekend"):
            out.update((5, 6))
        elif "-" in t:
            a, b = (_day(x) for x in t.split("-", 1))
            i = a
            while True:
                out.add(i)
                if i == b:
                    break
                i = (i + 1) % 7
        else:
            out.add(_day(t))
    if not out:
        raise JobError("pick at least one day")
    return sorted(out)


def days_text(days) -> str:
    d = sorted(set(days))
    if d == list(range(7)):
        return "Daily"
    if d == list(range(5)):
        return "Mon-Fri"
    if d == [5, 6]:
        return "Sat-Sun"
    return ", ".join(DAY_LABELS[i] for i in d)


def _cli_parse(argv: list):
    """Parse a job's command with the CLI's own parser; its usage message
    becomes the error."""
    from . import cli
    err = io.StringIO()
    try:
        with contextlib.redirect_stderr(err):
            return cli.build_parser().parse_args(argv)
    except SystemExit:
        lines = [ln for ln in err.getvalue().splitlines() if ln.strip()]
        raise JobError(lines[-1] if lines else "the command is not valid") from None


def _abs(p) -> str:
    return str(Path(p).expanduser().resolve())


def normalize_argv(argv: list, *, name: str) -> list:
    """Check a job's command and make it safe to run unattended: every path
    absolute (a task starts in the app's folder, not where you typed), the
    files it names present, --toast / --label removed (a job always toasts,
    under its own name), and a preset scan given an output file."""
    argv = [str(a) for a in argv]
    if argv and argv[0] == "--":
        argv = argv[1:]
    if not argv:
        raise JobError("give the command to run, e.g. scan --preset \"my preset\"")
    if argv[0] not in SCHEDULABLE:
        raise JobError(f"{argv[0]!r} cannot be scheduled; choose one of: "
                       + ", ".join(SCHEDULABLE))
    a = _cli_parse(argv)
    cmd = argv[0]
    out: list = [cmd]
    cfg = _config()
    if cmd in ("scan", "validate"):
        if getattr(a, "spec", None):
            spec = Path(_abs(a.spec))
            if not spec.is_file():
                raise JobError(f"spec file not found: {spec}")
            from . import runspec
            try:
                errors = runspec.validate(runspec.read_spec_file(spec))
            except runspec.SpecError as exc:
                errors = exc.errors
            if errors:
                raise JobError([f"{spec.name}: {e}" for e in errors])
            out += ["--spec", str(spec)]
        else:
            preset = a.preset.strip()
            if not (Path(cfg.DATA_DIR) / "presets" / f"{preset}.json").is_file():
                raise JobError(f"no saved preset named {preset!r}")
            out += ["--preset", preset]
    if cmd == "scan":
        if a.out:
            out += ["--out", _abs(a.out)]
        elif not getattr(a, "spec", None):
            out += ["--out", str(default_results_dir() / f"{slug(name)}.csv")]
        if a.allow_writes:
            out.append("--allow-writes")
        if a.quiet:
            out.append("--quiet")
        if a.styled:
            out.append("--styled")
    elif cmd == "backtest":
        conf = Path(_abs(a.config))
        if not conf.is_file():
            raise JobError(f"backtest config not found: {conf}")
        out += ["--config", str(conf)]
        if a.out:
            out += ["--out", _abs(a.out)]
        if a.quiet:
            out.append("--quiet")
    elif cmd == "describe":
        if a.out:
            out += ["--out", _abs(a.out)]
    elif cmd == "refresh":
        # 9.4.0: the app's data refreshes. `stop` / `status` act on a running
        # refresh and make no sense on a timetable.
        from . import cli
        if a.target in ("stop", "status"):
            raise JobError(f"`refresh {a.target}` can't be scheduled")
        problems = cli._refresh_problems(a)
        if problems:
            raise JobError(problems)
        out = cli.refresh_argv(a)
        if a.no_handoff:
            out.append("--no-handoff")
        if a.no_prompt:
            out.append("--no-prompt")
        if a.quiet:
            out.append("--quiet")
    return out


DAILY_REFRESH_NAME = "Daily refresh"


def timing_warnings(at: str, days, argv: list, *, now: Optional[datetime] = None,
                    within: Optional[int] = None) -> list:
    """9.4.0: a scheduled price update at a bad time of day, in plain words.
    Only for refreshes that update prices (`daily`, `ohlcv`). The job's time is
    local; the market's clock is New York's. `within`: how much later it
    may start (10.0.1), None = the default."""
    if not argv or argv[0] != "refresh" or (len(argv) > 1 and argv[1] not in ("daily", "ohlcv")):
        return []
    from zoneinfo import ZoneInfo
    hh, mm = (int(x) for x in parse_time(at).split(":"))
    # A time given with its zone is used as given (tests); otherwise local.
    base = now if (now is not None and now.tzinfo) else (now or datetime.now()).astimezone()
    local = base.replace(hour=hh, minute=mm, second=0, microsecond=0)
    et = local.astimezone(ZoneInfo("America/New_York"))
    minute = et.hour * 60 + et.minute
    if not any(int(d) < 5 for d in days):
        return []
    out = []
    if 9 * 60 + 30 <= minute < 17 * 60:
        out.append(f"{at} is {et:%H:%M} New York time, before 17:00 on a weekday: today's "
                   f"bar is not settled, so the price update stops at the previous session "
                   f"(a bar fetched for today is provisional). For today's prices, schedule "
                   f"it after 17:00 New York time.")
    # 10.0.0: it can start this much after its time.
    spread = default_window(argv) if within is None else within
    if 20 * 60 <= minute < 21 * 60 + 30 or minute < 20 * 60 < minute + spread:
        later = f", and it starts up to {spread} minutes later" if spread else ""
        latest = 20 * 60 - spread                 # the last time that ends before 20:00
        best = (f"17:05-{latest // 60}:{latest % 60:02d} or after 21:30"
                if latest > 17 * 60 + 5 else "After 21:30")
        out.append(f"{at} is {et:%H:%M} New York time{later}: Yahoo often has no prices for "
                   f"the newest session about 20:00-21:20 on weekdays, so the update has to "
                   f"wait for them. {best} New York time avoids it.")
    return out


# ── when it runs next ──────────────────────────────────────────────────────

def default_window(argv: list) -> int:
    """`within` of a job that says nothing: a refresh asks web sites, which should
    not happen at the same minute every night."""
    return REFRESH_START_SPREAD_MIN if argv and argv[0] == "refresh" else 0


def spread_minutes(job: Job) -> int:
    """How long after its time Task Scheduler may start it (10.0.0; 10.0.1: the
    job's own `within`)."""
    if job.after:
        return 0
    return default_window(job.argv) if job.within is None else job.within


def window_text(at: str, minutes: int) -> str:
    """'23:58-00:43', or just the time without a window."""
    if not minutes:
        return at
    hh, mm = (int(x) for x in at.split(":"))
    end = (hh * 60 + mm + minutes) % (24 * 60)
    return f"{at}-{end // 60:02d}:{end % 60:02d}"


def waiting_since(job: Job, last: Optional[dict], now: Optional[datetime] = None
                  ) -> Optional[datetime]:
    """10.0.1: the start time that has passed while the job is still to start
    within its window, or None. `last` is its last run record."""
    now, spread = now or datetime.now(), spread_minutes(job)
    if not (job.enabled and spread and job.days):
        return None
    hh, mm = (int(x) for x in job.time.split(":"))
    for back in (0, 1):                           # a window can cross midnight
        day = now.date() - timedelta(days=back)
        at = datetime(day.year, day.month, day.day, hh, mm)
        if day.weekday() in job.days and at <= now < at + timedelta(minutes=spread):
            began = str((last or {}).get("started") or "")
            new = job.created > at.isoformat()    # added after its time: from the next day
            return None if new or began >= at.isoformat() else at
    return None


def next_run(job: Job, now: Optional[datetime] = None) -> Optional[datetime]:
    if not job.enabled or not job.days or job.after:
        return None
    now = now or datetime.now()
    hh, mm = (int(x) for x in job.time.split(":"))
    for add in range(8):
        day = now.date() + timedelta(days=add)
        at = datetime(day.year, day.month, day.day, hh, mm)
        if day.weekday() in job.days and at > now:
            return at
    return None


# ── Task Scheduler ─────────────────────────────────────────────────────────

def runner_command(job: Job) -> tuple:
    """(command, arguments, working folder) the task starts. Frozen: the app
    exe beside this one (no console window). From source: pythonw with the
    data folder passed explicitly (a task cannot carry environment)."""
    cfg = _config()
    if getattr(sys, "frozen", False):
        exe = Path(sys.executable).resolve().with_name(APP_EXE)
        return str(exe), subprocess.list2cmdline([RUN_SWITCH, job.name]), str(exe.parent)
    py = Path(sys.executable)
    pyw = py.with_name("pythonw.exe")
    root = Path(__file__).resolve().parent.parent
    args = ["-m", "trade_scanner_fh.jobs", "--data-dir", str(Path(cfg.DATA_DIR).resolve()),
            RUN_SWITCH, job.name]
    return (str(pyw if pyw.exists() else py), subprocess.list2cmdline(args), str(root))


DEFINITION_MARK = "Task definition "


def task_xml(job: Job, *, command: str, arguments: str, workdir: str,
             start: Optional[datetime] = None) -> str:
    hh, mm = (int(x) for x in job.time.split(":"))
    start = (start or datetime.now()).replace(hour=hh, minute=mm, second=0,
                                              microsecond=0)
    days = "".join(f"<{_DAY_XML[d]}/>" for d in sorted(set(job.days)))
    desc = (f"Trade Scanner FH scheduled job '{job.name}': "
            f"Trade_Scanner_CLI {job.command_line()}. Data folder: "
            f"{_config().DATA_DIR}. Managed by the app (Scans > Schedule...) and "
            f"by 'Trade_Scanner_CLI schedule'. {DEFINITION_MARK}{TASK_DEFINITION}.")
    # 10.0.0: not at the same minute every night. It goes before ScheduleByWeek.
    spread = f"""
      <RandomDelay>PT{spread_minutes(job)}M</RandomDelay>""" if spread_minutes(job) else ""
    enabled = "true" if job.enabled else "false"
    # A job that follows another has no trigger: the other one's run starts it.
    trigger = "" if job.after else f"""
    <CalendarTrigger>
      <StartBoundary>{start.isoformat()}</StartBoundary>
      <Enabled>true</Enabled>{spread}
      <ScheduleByWeek>
        <DaysOfWeek>{days}</DaysOfWeek>
        <WeeksInterval>1</WeeksInterval>
      </ScheduleByWeek>
    </CalendarTrigger>"""
    return f"""<?xml version="1.0" encoding="UTF-16"?>
<Task version="1.2" xmlns="http://schemas.microsoft.com/windows/2004/02/mit/task">
  <RegistrationInfo>
    <Author>Trade Scanner FH</Author>
    <Description>{escape(desc)}</Description>
  </RegistrationInfo>
  <Triggers>{trigger}
  </Triggers>
  <Principals>
    <Principal id="Author">
      <LogonType>InteractiveToken</LogonType>
      <RunLevel>LeastPrivilege</RunLevel>
    </Principal>
  </Principals>
  <Settings>
    <MultipleInstancesPolicy>IgnoreNew</MultipleInstancesPolicy>
    <DisallowStartIfOnBatteries>false</DisallowStartIfOnBatteries>
    <StopIfGoingOnBatteries>false</StopIfGoingOnBatteries>
    <AllowHardTerminate>true</AllowHardTerminate>
    <StartWhenAvailable>true</StartWhenAvailable>
    <RunOnlyIfNetworkAvailable>false</RunOnlyIfNetworkAvailable>
    <AllowStartOnDemand>true</AllowStartOnDemand>
    <Enabled>{enabled}</Enabled>
    <Hidden>false</Hidden>
    <RunOnlyIfIdle>false</RunOnlyIfIdle>
    <WakeToRun>false</WakeToRun>
    <ExecutionTimeLimit>{REFRESH_EXECUTION_LIMIT if job.command == "refresh" else EXECUTION_LIMIT}</ExecutionTimeLimit>
    <Priority>7</Priority>
  </Settings>
  <Actions Context="Author">
    <Exec>
      <Command>{escape(command)}</Command>
      <Arguments>{escape(arguments)}</Arguments>
      <WorkingDirectory>{escape(workdir)}</WorkingDirectory>
    </Exec>
  </Actions>
</Task>
"""


class SchtasksBackend:
    """Task Scheduler through schtasks.exe (built in; no window: the app's
    dialog calls it too). Folder clean-up goes through the Schedule.Service
    COM object, which schtasks cannot do."""

    def _run(self, *args) -> subprocess.CompletedProcess:
        return subprocess.run(["schtasks", *args], capture_output=True, text=True,
                              creationflags=CREATE_NO_WINDOW)

    @staticmethod
    def _why(r) -> str:
        return " ".join((r.stderr or r.stdout or "").split()) or f"exit {r.returncode}"

    def create(self, path: str, xml: str) -> None:
        fd, tmp = tempfile.mkstemp(suffix=".xml", prefix="tsfh_task_")
        os.close(fd)
        try:
            Path(tmp).write_text(xml, encoding="utf-16")
            r = self._run("/Create", "/TN", path, "/XML", tmp, "/F")
        finally:
            with contextlib.suppress(OSError):
                os.unlink(tmp)
        if r.returncode != 0:
            raise JobError(f"Task Scheduler refused {path}: {self._why(r)}")

    def delete(self, path: str) -> None:
        r = self._run("/Delete", "/TN", path, "/F")
        if r.returncode != 0 and self.exists(path):
            raise JobError(f"could not delete the task {path}: {self._why(r)}")

    def run(self, path: str) -> None:
        r = self._run("/Run", "/TN", path)
        if r.returncode != 0:
            raise JobError(f"could not start {path}: {self._why(r)}")

    def set_enabled(self, path: str, enabled: bool) -> None:
        r = self._run("/Change", "/TN", path, "/ENABLE" if enabled else "/DISABLE")
        if r.returncode != 0:
            raise JobError(f"could not change {path}: {self._why(r)}")

    def exists(self, path: str) -> bool:
        return self._run("/Query", "/TN", path).returncode == 0

    def task_info(self, path: str) -> Optional[tuple]:
        """`(program, definition)` of a registered task: what it starts, and the
        TASK_DEFINITION it was registered with (1 before 10.0.0). None when
        there is no such task, or it can't be read."""
        r = self._run("/Query", "/TN", path, "/XML", "ONE")
        if r.returncode != 0:
            return None
        m = re.search(r"<Command>(.*?)</Command>", r.stdout or "", re.S)
        if not m:
            return None
        from xml.sax.saxutils import unescape
        d = re.search(re.escape(DEFINITION_MARK) + r"(\d+)", r.stdout or "")
        return unescape(m.group(1).strip()), int(d.group(1)) if d else 1

    def list_folder(self, folder: str) -> list:
        """Names of the tasks directly in `folder` (the first CSV column is the
        full task path in every Windows language)."""
        r = self._run("/Query", "/FO", "CSV", "/NH")
        names = []
        prefix = folder.rstrip("\\").lower() + "\\"
        for row in csv.reader(io.StringIO(r.stdout or "")):
            if not row:
                continue
            full = row[0].strip()
            if full.lower().startswith(prefix) and "\\" not in full[len(prefix):]:
                leaf = full[len(prefix):]
                if leaf not in names:
                    names.append(leaf)
        return names

    def remove_folder(self, folder: str) -> None:
        """Remove `folder`, then TASK_ROOT, when empty. Best effort."""
        parent, _sep, leaf = folder.rstrip("\\").rpartition("\\")
        root_parent, _s, root_leaf = TASK_ROOT.rpartition("\\")
        ps = ("$ErrorActionPreference='SilentlyContinue';"
              "$s=New-Object -ComObject Schedule.Service;$s.Connect();"
              f"$s.GetFolder('{parent or chr(92)}').DeleteFolder('{leaf}',0);"
              f"$r=$s.GetFolder('{TASK_ROOT}');"
              "if($r.GetFolders(0).Count -eq 0 -and $r.GetTasks(1).Count -eq 0)"
              f"{{$s.GetFolder('{root_parent or chr(92)}').DeleteFolder('{root_leaf}',0)}}")
        subprocess.run(["powershell", "-NoProfile", "-NonInteractive", "-Command", ps],
                       capture_output=True, text=True, creationflags=CREATE_NO_WINDOW)


_BACKEND = None


def backend():
    return _BACKEND if _BACKEND is not None else SchtasksBackend()


def register(job: Job) -> None:
    command, arguments, workdir = runner_command(job)
    backend().create(task_path(job.name),
                     task_xml(job, command=command, arguments=arguments, workdir=workdir))


# ── operations (the CLI `schedule` command and the app's dialog) ───────────

def check_after(jobs: list, after: str, *, name: str, old: Optional[Job] = None) -> str:
    """The name of the job `name` may run after, or a JobError: it must exist
    and the chain must not come back to this job."""
    first = find(jobs, after)
    if first is None:
        raise JobError(f"no job named {after!r} to run after")
    step, seen = first, set()
    while step is not None and id(step) not in seen:
        if step is old or step.name.lower() == name.lower():
            raise JobError(f"'{name}' can't run after itself" if step is first else
                           f"'{name}' can't run after '{first.name}': '{first.name}' "
                           f"already runs after '{name}'")
        seen.add(id(step))
        step = find(jobs, step.after) if step.after else None
    return first.name


def add_job(name: str, argv: list, *, at: str = "", days=(), enabled: bool = True,
            replace: Optional[str] = None, after: str = "",
            within: Optional[int] = None) -> Job:
    """Create a job (or, with `replace`, change the job of that name; it may
    be renamed). It runs `at` a time on `days`, or `after` another job (9.5.0).
    10.0.1: `within` N minutes of `at`, at a random moment (0 = exactly on time,
    None = the default: REFRESH_START_SPREAD_MIN for a refresh, else 0).
    The task is registered first, so a refusal from Task Scheduler leaves the
    job list as it was."""
    jobs = load_jobs()
    name = check_name(name)
    old = find(jobs, replace) if replace else None
    if replace and old is None:
        raise JobError(f"no job named {replace!r}")
    clash = find(jobs, name)
    if clash is not None and clash is not old:
        raise JobError(f"a job named {clash.name!r} already exists")
    job = Job(name=name, argv=normalize_argv(argv, name=name), enabled=bool(enabled),
              created=(old.created if old else datetime.now().isoformat(timespec="seconds")))
    if after:
        job.after = check_after(jobs, after, name=name, old=old)
        if old is not None:               # kept for the day it gets a time again
            job.time, job.days, job.within = old.time, list(old.days), old.within
    else:
        job.time, job.within = parse_time(at), check_within(within)
        job.days = parse_days(days) if isinstance(days, str) else sorted(set(days))
        if not job.days:
            raise JobError("pick at least one day")
    register(job)
    if old is not None and old.name.lower() != job.name.lower():
        backend().delete(task_path(old.name))
        for j in jobs:                    # those that follow it keep following it
            if j.after.lower() == old.name.lower():
                j.after = job.name
    if old is not None:                   # an edit keeps its place in the list
        jobs = [job if j is old else j for j in jobs]
    else:
        jobs.append(job)
    save_jobs(jobs)
    return job


def remove_job(name: str) -> Job:
    jobs = load_jobs()
    job = find(jobs, name)
    if job is None:
        raise JobError(f"no job named {name!r}")
    behind = [j.name for j in jobs if j is not job and j.after.lower() == job.name.lower()]
    if behind:
        raise JobError(f"{', '.join(repr(n) for n in behind)} run(s) after '{job.name}': "
                       f"give it a time or another job to follow, or remove it, first")
    backend().delete(task_path(job.name))
    save_jobs([j for j in jobs if j is not job])
    return job


def remove_all() -> list:
    """Every job of this data folder, and every task in its Task Scheduler
    folder (including any the list no longer knows about)."""
    jobs = load_jobs()
    be = backend()
    names = {j.name for j in jobs} | set(be.list_folder(task_folder()))
    for n in sorted(names):
        be.delete(task_path(n))
    save_jobs([])
    be.remove_folder(task_folder())
    return sorted(names)


def set_enabled(name: str, enabled: bool) -> Job:
    jobs = load_jobs()
    job = find(jobs, name)
    if job is None:
        raise JobError(f"no job named {name!r}")
    backend().set_enabled(task_path(job.name), enabled)
    job.enabled = bool(enabled)
    save_jobs(jobs)
    return job


def run_now(name: str) -> Job:
    """Start a job now, through Task Scheduler (exactly as a scheduled start)."""
    job = find(load_jobs(), name)
    if job is None:
        raise JobError(f"no job named {name!r}")
    be = backend()
    if not be.exists(task_path(job.name)):
        register(job)
    be.run(task_path(job.name))
    return job


def sync() -> dict:
    """Re-register every job (after the app folder moved, or the list was
    edited by hand) and delete tasks in this data folder's Task Scheduler
    folder that no job owns."""
    jobs = load_jobs()
    be = backend()
    for job in jobs:
        register(job)
    known = {j.name.lower() for j in jobs}
    orphans = [n for n in be.list_folder(task_folder()) if n.lower() not in known]
    for n in orphans:
        be.delete(task_path(n))
    return {"registered": [j.name for j in jobs], "removed_orphans": orphans}


def needs_sync() -> Optional[str]:
    """Why this data folder's tasks should be registered again, or None:
    "moved" - they start a different program than this install would (the app
    folder was moved or copied, so every task points at an exe that is no longer
    there); "old" (10.0.0) - an earlier version registered them, without what
    this one puts in a task. The app checks it at launch and re-syncs.
    A task deleted by hand is NOT a reason: that shows as "task missing" and
    is put back only on request (sync / Refresh), never silently."""
    be, old = backend(), False
    for job in load_jobs():
        have = be.task_info(task_path(job.name))
        if not have:
            continue
        if have[0].strip().lower() != runner_command(job)[0].lower():
            return "moved"
        old = old or have[1] < TASK_DEFINITION
    return "old" if old else None


def sync_registered() -> dict:
    """10.0.0: register again only the jobs that have a task now. What the app
    does on its own at launch: a task someone deleted stays deleted."""
    be, out = backend(), []
    for job in load_jobs():
        if be.task_info(task_path(job.name)):
            register(job)
            out.append(job.name)
    return {"registered": out}


# ── run records ────────────────────────────────────────────────────────────

def last_run(name: str) -> Optional[dict]:
    folder = runs_dir(name)
    try:
        recs = sorted(folder.glob("*.json"))
    except OSError:
        return None
    for p in reversed(recs):
        if p.name.endswith(".out.json"):
            continue
        try:
            return json.loads(p.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            continue
    return None


def recent_runs(name: str, n: int = 10) -> list:
    folder = runs_dir(name)
    out = []
    for p in sorted(folder.glob("*.json"), reverse=True) if folder.exists() else []:
        if p.name.endswith(".out.json"):
            continue
        try:
            out.append(json.loads(p.read_text(encoding="utf-8")))
        except (OSError, ValueError):
            continue
        if len(out) >= n:
            break
    return out


def running_now() -> dict:
    """`{job name in lower case: what it is doing}` for the jobs running now
    (9.5.0)."""
    from . import job_progress
    return {e["job"].lower(): job_progress.describe(e) for e in job_progress.running()}


def status(now: Optional[datetime] = None) -> list:
    """Every job with whether its task exists, its next start and last run."""
    jobs = load_jobs()
    present = None
    with contextlib.suppress(Exception):
        present = {n.lower() for n in backend().list_folder(task_folder())}
    live = running_now()
    rows = []
    for j in jobs:
        last = last_run(j.name)
        waiting = None if j.name.lower() in live else waiting_since(j, last, now)
        nxt, spread = waiting or next_run(j, now), spread_minutes(j)
        first = find(jobs, j.after) if j.after else None
        rows.append({
            "name": j.name, "command": j.command_line(), "argv": list(j.argv),
            "time": None if j.after else j.time,
            "days": None if j.after else j.days_text(), "enabled": j.enabled,
            # 9.5.0: the job it runs after, and whether that one can start it.
            "after": j.after or None,
            "after_state": None if not j.after else
            "missing" if first is None else "on" if first.enabled else "off",
            "registered": None if present is None else j.name.lower() in present,
            "next_run": nxt.isoformat(timespec="minutes") if nxt else None,
            # 10.0.1: the random start: how many minutes, from when to when, and
            # the latest moment of the next one (`waiting`: that one is still to come).
            "spread_min": spread,
            "window": None if j.after else window_text(j.time, spread),
            "start_by": (nxt + timedelta(minutes=spread)).isoformat(timespec="minutes")
            if nxt and spread else None,
            "waiting": waiting is not None,
            "last_run": last,
            "running": live.get(j.name.lower()),
        })
    return rows


def next_text(row: dict) -> str:
    """The "next run" of a `status` row, in words."""
    if not row.get("after"):
        nxt = (row.get("next_run") or "").replace("T", " ")
        if row.get("waiting"):
            return f"any moment, by {row['start_by'][11:16]}"
        spread = f" (+0-{row['spread_min']} min)" if nxt and row.get("spread_min") else ""
        return nxt + spread or "-"
    if not row["enabled"]:
        return "-"
    return {"missing": f"never: there is no job '{row['after']}'",
            "off": f"not while '{row['after']}' is switched off"}.get(
                row.get("after_state"), "when it has finished")


def _prune(folder: Path) -> None:
    stamps = sorted({p.name.split(".", 1)[0] for p in folder.glob("*.json")
                     if not p.name.endswith(".out.json")})
    for stamp in stamps[:-KEEP_RUNS] if len(stamps) > KEEP_RUNS else []:
        for p in folder.glob(f"{stamp}.*"):
            with contextlib.suppress(OSError):
                p.unlink()


# ── the runner (what a task starts) ────────────────────────────────────────

# ── 9.4.1: the start-time choice of a scheduled refresh ────────────────────
#
# When a scheduled refresh starts and the app is NOT open, a small window asks
# (owner, 2026-12-12), counting down PROMPT_SECONDS and then going ahead, so an
# unattended night still runs. 10.0.0: the app runs the refresh either way,
# "Run it minimized" (what the countdown does) or "Open the app" on screen.
# With the app open there is no question, a typed command line never asks, and
# `--no-prompt` in a job's command turns it off.
# 9.7.0: "Cancel this run" (owner, 2026-12-19) ends it there: nothing is
# updated, the jobs that follow it are skipped as after a stop, and the next
# scheduled run goes ahead as usual.
# `_ASK(job, seconds)` shows the window (gui.start_prompt; tests seal it).

_ASK = None


def _default_ask(job: "Job", seconds: int) -> str:
    try:
        from .gui.start_prompt import ask
    except Exception:                                  # no Qt here: never ask
        return "background"
    try:
        return ask(job.name, seconds=seconds, after=[j.name for j in followers(job.name)])
    except Exception as exc:                           # noqa: BLE001
        log.warning("start prompt failed (%s); running it minimized", exc)
        return "background"


def start_choice(job: "Job") -> str:
    """"app", "cancel", "background", or "clicked" for this run of `job` (see above).
    "clicked" (9.5.0) = someone chose to run it minimized, so the progress window
    may open on screen; "background" = nobody answered, or nothing asked."""
    if job.command != "refresh" or "--no-prompt" in job.argv or job.after:
        return "background"            # a job that follows another is never asked about
    from . import single_instance
    if single_instance.held_elsewhere(_config().DATA_DIR):
        return "background"            # the app is open: it runs there
    ask = _ASK if _ASK is not None else _default_ask
    answer = ask(job, PROMPT_SECONDS)
    return answer if answer in ("app", "clicked", "cancel") else "background"


DETACHED_PROCESS = 0x00000008
CREATE_NEW_PROCESS_GROUP = 0x00000200
CREATE_BREAKAWAY_FROM_JOB = 0x01000000
_LAUNCH = None
_LAUNCH_VIEW = None
_LAUNCH_REPORT = None


def launch_app(*, show: bool = False) -> str:
    """Start the app for a scheduled refresh, minimized unless `show`, so that
    it outlives this job's process. Returns how.
    Measured 2026-12-12 from a real task (tools/probe_launch_from_task.py):
    Task Scheduler refuses CREATE_BREAKAWAY_FROM_JOB (access denied), and a
    plain DETACHED_PROCESS child keeps running after the task has ended, so
    breakaway is tried and detached is the fallback."""
    if _LAUNCH is not None:
        return _LAUNCH(show)
    return _start_app_exe([SCHEDULED_SWITCH] + ([SHOW_SWITCH] if show else []),
                          module="trade_scanner_fh")


def launch_progress_window(*, show: bool) -> str:
    """Start the progress window (9.5.0) as its own process, so closing it, or
    a crash in it, can't touch a job. `show`: on screen; else in the tray. One
    copy per data folder: a second start only asks the first to show itself."""
    if _LAUNCH_VIEW is not None:
        return _LAUNCH_VIEW(show)
    return _start_app_exe([PROGRESS_SWITCH, "--show" if show else "--tray"],
                          module="trade_scanner_fh.gui.progress_window")


def launch_report_window(*, show: bool = False) -> str:
    """Start the finished-jobs window (9.6.0) as its own process. One copy per
    data folder: a second start only asks the open one to add what is new and
    come forward. `show`: opened by a person (it says so when nothing is new)."""
    if _LAUNCH_REPORT is not None:
        return _LAUNCH_REPORT(show)
    return _start_app_exe([REPORT_SWITCH] + (["--show"] if show else []),
                          module="trade_scanner_fh.gui.report_window")


def report_when_last(started_next=()) -> bool:
    """A job has ended and its record is written: when it was the LAST one -
    nothing starts after it and no other job is running - bring up the
    finished-jobs window (owner, 2026-12-17: BUG-9.5.0-02). Returns
    whether it did. Never raises: the job is done either way."""
    if started_next:
        return False                       # the last one in the chain will
    try:
        from . import job_progress, job_report
        if job_progress.running():
            return False                   # whichever ends last brings it up
        if not job_report.unseen():
            return False
        launch_report_window()
        return True
    except Exception as exc:                           # noqa: BLE001
        log.warning("the finished-jobs window did not start: %s", exc)
        return False


def _start_app_exe(args: list, *, module: str) -> str:
    """Start the app exe (from source: `module`) with `args`, detached."""
    cfg = _config()
    if getattr(sys, "frozen", False):
        exe = Path(sys.executable).resolve().with_name(APP_EXE)
        cmd, cwd, env = [str(exe), *args], str(exe.parent), None
    else:
        py = Path(sys.executable)
        pyw = py.with_name("pythonw.exe")
        cmd = [str(pyw if pyw.exists() else py), "-m", module, *args]
        cwd = str(Path(__file__).resolve().parent.parent)
        env = dict(os.environ, TRADE_SCANNER_FH_DATA_DIR=str(Path(cfg.DATA_DIR).resolve()))
    flags = DETACHED_PROCESS | CREATE_NEW_PROCESS_GROUP
    try:
        subprocess.Popen(cmd, cwd=cwd, env=env, close_fds=True,
                         creationflags=flags | CREATE_BREAKAWAY_FROM_JOB)
        return "breakaway"
    except OSError:
        pass
    subprocess.Popen(cmd, cwd=cwd, env=env, close_fds=True, creationflags=flags)
    return "detached"


# ── After one job, the next (9.5.0) ────────────────────────────────────────
#
# Owner decisions 2026-12-13: a job that follows another starts when ALL of the
# other one has ended (a daily refresh's weekly sweeps too), and is skipped
# when that one failed or was stopped - warnings don't count. The first job's
# own run starts it, through Task Scheduler like any other start, so it has
# its own process, record, toast and time limit. Where the app does a refresh's
# work, the app starts what follows (`gui/app_refresh`).


def followers(name: str, jobs: Optional[list] = None) -> list:
    """The jobs that run after `name` and are switched on."""
    jobs = load_jobs() if jobs is None else jobs
    return [j for j in jobs if j.enabled and j.after.lower() == name.strip().lower()]


def _record_skipped(job: "Job", summary: str) -> None:
    now = datetime.now()
    folder = runs_dir(job.name)
    with contextlib.suppress(OSError):
        folder.mkdir(parents=True, exist_ok=True)
        _config().atomic_write_text(folder / f"{now:%Y%m%d-%H%M%S}.json", json.dumps({
            "job": job.name, "argv": list(job.argv),
            "started": now.isoformat(timespec="seconds"),
            "finished": now.isoformat(timespec="seconds"), "seconds": 0.0,
            "exit_code": None, "ok": False, "skipped": True, "summary": summary,
            "toast_shown": None}, indent=1))
        _prune(folder)


def follow(name: str, *, ok: bool, why: str = "failed") -> dict:
    """`name` has ended: start the jobs that run after it, or - when it did not
    end well - record that they, and whatever follows them, were not run.
    Returns `{"started", "skipped", "failed", "note"}`; `note` is the sentence
    for the toast. Never raises: the first job is done either way."""
    out: dict = {"started": [], "skipped": [], "failed": [], "note": ""}
    try:
        jobs = load_jobs()
        if ok:
            for j in followers(name, jobs):
                try:
                    _start_follower(j)
                    out["started"].append(j.name)
                except Exception as exc:               # noqa: BLE001
                    log.error("could not start '%s' after '%s': %s", j.name, name, exc)
                    _record_skipped(j, f"{j.name}: could not start after '{name}' ({exc})")
                    out["failed"].append(j.name)
            if out["failed"]:
                out["note"] = f" Could not start after it: {', '.join(out['failed'])}."
            elif out["started"]:
                out["note"] = f" Next: {', '.join(out['started'])}."
            return out
        queue, seen = followers(name, jobs), set()
        while queue:
            j = queue.pop(0)
            if j.name.lower() in seen:
                continue
            seen.add(j.name.lower())
            _record_skipped(j, f"{j.name}: not run - '{name}' {why}")
            out["skipped"].append(j.name)
            queue += followers(j.name, jobs)
        if out["skipped"]:
            out["note"] = f" Not run after it: {', '.join(out['skipped'])}."
    except Exception as exc:                           # noqa: BLE001
        log.error("the jobs after '%s' were not handled: %s", name, exc)
    return out


def with_note(text: str, note: str) -> str:
    """A toast's text and what `follow` has to add, as two sentences."""
    if not note:
        return text
    text = text.rstrip()
    return text + ("" if text.endswith((".", "!", "?", ":")) else ".") + note


def _start_follower(job: "Job") -> None:
    """Through Task Scheduler; if that refuses, as a process of its own."""
    try:
        run_now(job.name)
    except JobError as exc:
        log.warning("Task Scheduler did not start '%s' (%s); starting it directly",
                    job.name, exc)
        _start_app_exe([RUN_SWITCH, job.name], module="trade_scanner_fh.jobs")


def _cancelled_at_start(job: "Job", folder: Path, stamp: str, started: datetime) -> int:
    """"Cancel this run" in the start window (9.7.0): nothing ran. A record and
    no toast - whoever pressed it is looking at the screen. What follows the
    job is skipped, as after a stop."""
    chain = follow(job.name, ok=False, why="was cancelled")
    finished = datetime.now()
    record = {"job": job.name, "argv": list(job.argv),
              "started": started.isoformat(timespec="seconds"),
              "finished": finished.isoformat(timespec="seconds"),
              "seconds": round((finished - started).total_seconds(), 1),
              "exit_code": 0, "ok": True, "cancelled": True,
              "summary": with_note(f"{job.name}: cancelled at the start - nothing was updated",
                                   chain.pop("note")),
              "toast_shown": None}
    if any(chain.values()):
        record["chain"] = {k: v for k, v in chain.items() if v}
    with contextlib.suppress(OSError):
        _config().atomic_write_text(folder / f"{stamp}.json",
                                    json.dumps(record, indent=1, default=str))
        _prune(folder)
    return 0


# ── A scheduled refresh runs in the app (10.0.0) ───────────────────────────
#
# Owner, 2026-12-23: a scheduled refresh opens the app and lets it run
# minimized (scans and backtests stay without a window). The job's own process
# leaves the refresh for the app (`refresh_state.write_request`), starts the
# app unless it is open, and stays to watch until the refresh is over:
#
#   the app took it and ended it   the app has written the record, shown the
#                                  toast and started what follows; nothing left
#   the app was closed meanwhile   recorded as stopped, what follows is skipped
#   the app never came up, or is   this process runs the refresh itself, so the
#   gone with the refresh begun    night isn't lost; finished steps aren't redone
#   the app is busy for hours      not run, and said so
#
# `--no-handoff` in the job's command keeps it away from the app altogether.

APP_START_SEC = 300              # how long the app may take to come up and take it
APP_BUSY_SEC = 12 * 3600         # an open app at its own update, or at another refresh
WATCH_EVERY_SEC = 3.0
_SLEEP = time.sleep
_CLOCK = time.monotonic

APP_DONE, APP_CLOSED, APP_BUSY = "done", "closed", "busy"
APP_MISSING, APP_GONE = "missing", "gone"


def runs_in_app(job: "Job") -> bool:
    return job.command == "refresh" and "--no-handoff" not in job.argv


def hand_to_app(job: "Job", *, show: bool = False, on_running=None) -> dict:
    """Have the app run `job`'s refresh and wait for the end of it. Returns
    `{"result", "receipt", "opened", "launched_by"}`: result is APP_DONE,
    APP_CLOSED or APP_BUSY, or APP_MISSING / APP_GONE when this process should run it.
    `on_running(opened)`: the app has begun."""
    from . import refresh_state, single_instance
    folder = _config().DATA_DIR
    req = refresh_state.write_request(job.argv, job=job.name, watch=True)
    out: dict = {"result": None, "receipt": {}, "opened": False, "launched_by": None}
    since, launched, begun = _CLOCK(), None, False
    try:
        while out["result"] is None:
            # In this order: the app writes its last word before it lets the store go.
            held = single_instance.held_elsewhere(folder)
            got = refresh_state.read_receipt(req)
            state = got.get("state")
            if state == refresh_state.DONE:
                out.update(result=APP_DONE, receipt=got)
            elif state == refresh_state.CLOSED:
                out.update(result=APP_CLOSED, receipt=got)
            elif state == refresh_state.DECLINED:
                out.update(result=APP_MISSING, receipt=got)
            elif state == refresh_state.RUNNING:
                if not held:
                    out.update(result=APP_GONE, receipt=got)
                elif not begun:
                    begun = True
                    if on_running:
                        on_running(out["opened"])
            elif held:
                if _CLOCK() - since > APP_BUSY_SEC and refresh_state.withdraw_request(req):
                    out["result"] = APP_BUSY
            elif launched is None:
                try:
                    out["launched_by"], out["opened"] = launch_app(show=show), True
                except Exception as exc:               # noqa: BLE001
                    log.error("the app could not be started: %s", exc)
                    if refresh_state.withdraw_request(req):
                        out["result"] = APP_MISSING
                launched = _CLOCK()
            elif _CLOCK() - launched > APP_START_SEC and refresh_state.withdraw_request(req):
                out["result"] = APP_MISSING
            if out["result"] is None:
                _SLEEP(WATCH_EVERY_SEC)
    finally:
        with contextlib.suppress(OSError):
            refresh_state.receipt_path(req).unlink(missing_ok=True)
    return out


def _app_ended_it(job: "Job", got: dict, folder: Path, stamp: str, started: datetime,
                  *, toast: bool = True) -> int:
    """The refresh was the app's; what is left to write down. Returns the exit code."""
    receipt = got["receipt"]
    if got["result"] == APP_DONE and receipt.get("recorded"):
        return int(receipt.get("exit_code") or 0)      # the app has done all of it
    from . import notify
    if got["result"] == APP_DONE:
        summary, code, stopped, why = (receipt.get("summary") or f"{job.name}: done in the app",
                                       int(receipt.get("exit_code") or 0), False, "failed")
        toast = False                                  # the app showed one
    elif got["result"] == APP_CLOSED:
        summary, code, stopped, why = (
            f"{job.name}: stopped - the app was closed before it finished. What it had "
            f"done is saved; the next run does the rest", 1, True, "was stopped")
    else:
        summary, code, stopped, why = (
            f"{job.name}: not run - the open app was busy with something else for "
            f"{APP_BUSY_SEC // 3600} hours", 3, False, "did not run")
    chain: dict = {}
    if got["result"] != APP_DONE:
        chain = follow(job.name, ok=False, why=why)
        summary = with_note(summary, chain.pop("note"))
    finished = datetime.now()
    record = {"job": job.name, "argv": list(job.argv),
              "started": started.isoformat(timespec="seconds"),
              "finished": finished.isoformat(timespec="seconds"),
              "seconds": round((finished - started).total_seconds(), 1),
              "exit_code": code, "ok": code == 0, "summary": summary, "ran_in": "app"}
    if stopped:
        record["stopped"] = True
    if any(chain.values()):
        record["chain"] = {k: v for k, v in chain.items() if v}
    record["toast_shown"] = bool(notify.toast(summary, warning=True)) if toast else None
    with contextlib.suppress(OSError):
        _config().atomic_write_text(folder / f"{stamp}.json",
                                    json.dumps(record, indent=1, default=str))
        _prune(folder)
    if got["result"] != APP_DONE:
        report_when_last()
    return code


def _view_later(*, show: bool):
    """Bring up the progress window for a job that lasts: at once when someone
    just chose the background, else after VIEW_DELAY_SEC, in the tray. Returns
    the timer (cancelled when the job ends first)."""
    def go():
        try:
            launch_progress_window(show=show)
        except Exception as exc:                       # noqa: BLE001
            log.warning("the progress window did not start: %s", exc)
    timer = threading.Timer(0.0 if show else VIEW_DELAY_SEC, go)
    timer.daemon = True
    timer.start()
    return timer


def run_job(name: str, *, toast: bool = True) -> int:
    """Run one job in this process: the CLI command, its record, the toast.
    Returns the command's exit code (Task Scheduler shows it as the result)."""
    from . import notify
    started = datetime.now()
    try:
        job = find(load_jobs(), name)
    except JobError as exc:
        if toast:
            notify.toast(f"Scheduled job '{name}' could not start: {exc}", warning=True)
        return 1
    if job is None:
        if toast:
            notify.toast(f"Scheduled job '{name}' no longer exists - run "
                         f"'Trade_Scanner_CLI schedule sync' to remove its task.",
                         warning=True)
        return 2
    folder = runs_dir(job.name)
    folder.mkdir(parents=True, exist_ok=True)
    stamp = started.strftime("%Y%m%d-%H%M%S")
    choice = start_choice(job)
    if choice == "cancel":
        return _cancelled_at_start(job, folder, stamp, started)
    instead = ""
    if runs_in_app(job):
        def begun(opened: bool) -> None:
            if opened:                    # minimized: the tray shows how far it is
                launch_progress_window(show=choice == "clicked")
        got = hand_to_app(job, show=choice == "app", on_running=begun)
        if got["result"] not in (APP_MISSING, APP_GONE):
            return _app_ended_it(job, got, folder, stamp, started, toast=toast)
        instead = "the app did not open" if got["result"] == APP_MISSING \
            else "the app stopped on the way"
        log.warning("'%s': %s, so it runs without it", job.name, instead)
    log_path = folder / f"{stamp}.log"
    out_path = folder / f"{stamp}.out.json"
    captured = io.StringIO()
    code = 1
    from . import cli, job_progress
    from .runspec import JOB_ENV
    # 9.5.0: the run's progress file, and the window that reads it.
    tracker = job_progress.start(job.name, job.argv, log_path=log_path, started=started)
    view = _view_later(show=choice == "clicked") if tracker else None
    prior_job = os.environ.get(JOB_ENV)
    os.environ[JOB_ENV] = job.name      # names the in-app file of a --styled scan
    with open(log_path, "w", encoding="utf-8") as err:
        err.write(f"Scheduled job '{job.name}' started {started.isoformat(timespec='seconds')}\n"
                  f"Trade_Scanner_CLI {job.command_line()}\n"
                  + (f"Run without the app: {instead}.\n" if instead else "") + "\n")
        err.flush()
        try:
            with contextlib.redirect_stdout(captured), contextlib.redirect_stderr(err):
                try:
                    with job_progress.tracking(tracker):
                        code = int(cli.main(list(job.argv)) or 0)
                except SystemExit as exc:            # argparse
                    code = exc.code if isinstance(exc.code, int) else 2
                except Exception:                    # noqa: BLE001
                    traceback.print_exc()
                    code = 1
        finally:
            if view is not None:
                view.cancel()
            scanner_log = logging.getLogger("scanner")
            for h in list(scanner_log.handlers):     # cli.main pointed them at `err`
                if getattr(h, "stream", None) is err:
                    scanner_log.removeHandler(h)
            if prior_job is None:
                os.environ.pop(JOB_ENV, None)
            else:
                os.environ[JOB_ENV] = prior_job
    text_out = captured.getvalue()
    payload = None
    with contextlib.suppress(ValueError):
        payload = json.loads(text_out) if text_out.strip() else None
    # 9.4.0: a refresh handed to the open app toasts when the APP finishes it;
    # a toast now would only say "handed over".
    if isinstance(payload, dict) and payload.get("handed_off"):
        toast = False
    with contextlib.suppress(OSError):
        out_path.write_text(text_out, encoding="utf-8")
    summary, warning = notify.summary_for(job.command, job.name, payload, code)
    stopped = isinstance(payload, dict) and bool(
        payload.get("stopped") or payload.get("error") == "stopped")
    if instead:
        summary = with_note(summary, f" It ran without the app: {instead}.")
    if tracker:                           # before the toast, which holds for seconds
        tracker.finish(ok=code == 0, summary=summary, stopped=stopped)
    finished = datetime.now()
    # 9.5.0: the jobs that run after this one. Handed to the app, it isn't over
    # yet: the app starts them (gui/app_refresh).
    chain = None
    if not (isinstance(payload, dict) and payload.get("handed_off")):
        chain = follow(job.name, ok=code == 0 and not stopped,
                       why="was stopped" if stopped else
                       "did not run" if code == 3 else "failed")
        summary = with_note(summary, chain.pop("note"))
    record = {"job": job.name, "argv": list(job.argv),
              "started": started.isoformat(timespec="seconds"),
              "finished": finished.isoformat(timespec="seconds"),
              "seconds": round((finished - started).total_seconds(), 1),
              "exit_code": code, "ok": code == 0 and not warning,
              "summary": summary, "log": str(log_path), "output": str(out_path)}
    if instead:
        record["without_app"] = instead
    if isinstance(payload, dict) and payload.get("outputs"):
        record["results"] = payload["outputs"]
    if isinstance(payload, dict) and payload.get("handed_off"):
        record["handed_off"] = True          # 9.4.0: the open app runs it
    if chain and any(chain.values()):
        record["chain"] = {k: v for k, v in chain.items() if v}
    # Whether Windows accepted the toast goes in the record, so a run whose
    # notification never appeared can be told apart from one that never ran.
    record["toast_shown"] = bool(notify.toast(summary, warning=warning)) if toast else None
    with contextlib.suppress(OSError):
        _config().atomic_write_text(folder / f"{stamp}.json",
                                    json.dumps(record, indent=1, default=str))
        _prune(folder)
    # 9.6.0: the last job of the night brings up the account of them all. One
    # handed to the open app is not over yet: the app does this when it is.
    if chain is not None:
        report_when_last(chain.get("started") or ())
    return code


def record_app_run(name: str, report: dict, *, summary: str, warning: bool) -> Optional[Path]:
    """9.4.0: the record of a refresh the OPEN APP ran for this job (the job's
    own run only handed it over). Written like a runner's record, with
    `ran_in: "app"`, so `schedule runs` and the Jobs tab show the outcome."""
    folder = runs_dir(name)
    try:
        folder.mkdir(parents=True, exist_ok=True)
    except OSError:
        return None
    job = None
    with contextlib.suppress(JobError):
        job = find(load_jobs(), name)
    now = datetime.now()
    rec = {"job": name, "argv": list(job.argv) if job else ["refresh", report.get("target")],
           "started": report.get("started") or now.isoformat(timespec="seconds"),
           "finished": report.get("finished") or now.isoformat(timespec="seconds"),
           "seconds": report.get("seconds"), "exit_code": int(report.get("exit_code", 1) or 0),
           "ok": bool(report.get("ok")) and not warning, "summary": summary,
           "ran_in": "app", "toast_shown": None}
    path = folder / f"{now:%Y%m%d-%H%M%S}.json"
    # 9.6.0: the refresh's own report beside it, as a runner keeps it, so the
    # finished-jobs window can list the steps.
    out = path.with_name(f"{now:%Y%m%d-%H%M%S}.out.json")
    with contextlib.suppress(OSError, TypeError, ValueError):
        _config().atomic_write_text(out, json.dumps(report, indent=2, default=str))
        rec["output"] = str(out)
    with contextlib.suppress(OSError):
        _config().atomic_write_text(path, json.dumps(rec, indent=1, default=str))
        _prune(folder)
        return path
    return None


def runner_main(argv=None) -> int:
    """Entry for a task: ``[--data-dir DIR] --run-job NAME`` (from source),
    or ``NAME`` (the app exe has already consumed --run-job)."""
    args = list(sys.argv[1:] if argv is None else argv)
    if len(args) >= 2 and args[0] == "--data-dir":
        if not getattr(sys, "frozen", False):
            os.environ["TRADE_SCANNER_FH_DATA_DIR"] = args[1]
        args = args[2:]
    if args and args[0] == RUN_SWITCH:
        args = args[1:]
    if len(args) != 1:
        return 2
    return run_job(args[0])


if __name__ == "__main__":
    sys.exit(runner_main())
