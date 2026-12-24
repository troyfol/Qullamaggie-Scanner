"""9.1.0: toasts from the command line, and scheduled jobs for anything the
command line can run (Windows Task Scheduler).

What is pinned here:

* the toast makes the Win32 calls in the right order and always cleans up,
  never raises, and says what the in-app toast says (first period's count,
  "N new" only when there was a previous run to compare with);
* a scan report lists each period's tickers, and `new` is exactly the
  tickers the previous run at the same report path did not have;
* `scan --preset` equals a spec naming that preset; `--toast` toasts the
  report it emitted, and failures toast as warnings;
* the `schedule add` command line splits the job's own command off
  correctly, whatever order the options come in;
* job definitions are checked up front (names, times, days, the command,
  every path made absolute, the files it names present) and Task Scheduler
  is called only through the backend - never for real in a test;
* a task starts the app exe with --run-job (no window) and carries the job's
  days, time and on/off state; one Task Scheduler folder per data folder;
* the runner runs the command in-process, keeps a record + log + output,
  prunes old runs, toasts the summary and returns the command's exit code;
* the launcher's --run-job branch never loads Qt.
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
import xml.etree.ElementTree as ET
from datetime import datetime
from pathlib import Path

import pytest

from trade_scanner_fh import cli, config, jobs, notify, runspec as R
from .test_v9_runspec import PRESETS, SYMS, store  # noqa: F401  (fixture)

TESTS = Path(__file__).resolve().parent
ROOT = TESTS.parent.parent
_REAL_WIN32 = notify._Win32          # captured before conftest seals it
NS = "{http://schemas.microsoft.com/windows/2004/02/mit/task}"


# ═════════════════════════════════════════════════════════════════════════
# the toast
# ═════════════════════════════════════════════════════════════════════════

class FakeWin32:
    def __init__(self, *, window=101, add_ok=True, modify_ok=True, boom=None):
        self.calls, self.window, self.add_ok, self.modify_ok = [], window, add_ok, modify_ok
        self.boom = boom

    def create_window(self):
        self.calls.append(("create_window",))
        return self.window

    def destroy_window(self, hwnd):
        self.calls.append(("destroy_window", hwnd))

    def load_icon(self, ico):
        self.calls.append(("load_icon",))
        return 7

    def destroy_icon(self, icon):
        self.calls.append(("destroy_icon", icon))

    def notify(self, op, hwnd, icon, **kw):
        self.calls.append(("notify", op, kw))
        if self.boom == op:
            raise OSError("shell said no")
        return {notify.NIM_ADD: self.add_ok, notify.NIM_MODIFY: self.modify_ok}.get(op, True)

    def wait(self, seconds):
        self.calls.append(("wait", seconds))


def test_the_toast_adds_shows_waits_then_removes_its_icon():
    api = FakeWin32()
    assert notify.toast("Momo: 3 results", hold_seconds=2.5, _api=api) is True
    names = [c[0] if c[0] != "notify" else ("notify", c[1]) for c in api.calls]
    assert names == ["create_window", "load_icon", ("notify", notify.NIM_ADD),
                     ("notify", notify.NIM_MODIFY), "wait", ("notify", notify.NIM_DELETE),
                     "destroy_window", "destroy_icon"]
    shown = api.calls[3][2]
    assert shown["info"] == "Momo: 3 results" and shown["info_title"] == notify.TITLE
    assert shown["info_flags"] == notify.NIIF_INFO
    assert api.calls[4] == ("wait", 2.5)
    notify.toast("x", warning=True, _api=(w := FakeWin32()))
    assert w.calls[3][2]["info_flags"] == notify.NIIF_WARNING


@pytest.mark.parametrize("api,expect_delete", [
    (FakeWin32(window=0), False),                    # no window: nothing else
    (FakeWin32(add_ok=False), False),                # the shell refused the icon
    (FakeWin32(modify_ok=False), True),              # icon added, balloon refused
    (FakeWin32(boom=notify.NIM_MODIFY), True),       # an exception mid-way
])
def test_a_failed_toast_returns_false_and_still_cleans_up(api, expect_delete):
    assert notify.toast("m", _api=api) is False
    ops = [c[1] for c in api.calls if c[0] == "notify"]
    assert (notify.NIM_DELETE in ops) is expect_delete
    assert not any(c[0] == "wait" for c in api.calls)
    if api.window:
        assert ("destroy_window", api.window) in api.calls


def test_the_toast_never_raises_and_is_off_elsewhere(monkeypatch):
    assert notify.toast("sealed by conftest") is False          # _Win32 raises
    monkeypatch.setattr(sys, "platform", "linux")
    assert notify.toast("x") is False


def test_long_text_is_clipped_to_the_shells_field_sizes():
    api = FakeWin32()
    notify.toast("y" * 1000, title="t" * 200, _api=api)
    kw = api.calls[3][2]
    assert len(kw["info"]) == notify.INFO_CHARS - 1 and kw["info"].endswith("…")
    assert len(kw["info_title"]) == notify.TITLE_CHARS - 1
    assert len(kw["tip"]) <= notify.TIP_CHARS - 1


@pytest.mark.skipif(sys.platform != "win32" or sys.maxsize < 2**32,
                    reason="64-bit Windows struct layout")
def test_the_notify_struct_has_the_shells_size():
    import ctypes
    w = _REAL_WIN32()
    assert ctypes.sizeof(w.NID) == 976      # NOTIFYICONDATAW, x64, with hBalloonIcon
    hwnd = w.create_window()
    assert hwnd
    w.destroy_window(hwnd)


def _report(*periods, kind="scan"):
    return {"kind": kind, "periods": [dict(p) for p in periods]}


def test_the_summaries_say_what_the_in_app_toast_says():
    one = _report({"label": "1M", "rows": 42, "new": ["A"] * 7})
    assert notify.scan_summary("Momo", one) == "Momo: 42 results, 7 new"
    first = _report({"label": "1M", "rows": 1, "new": None})
    assert notify.scan_summary("Momo", first) == "Momo: 1 result"
    multi = _report({"label": "1M", "rows": 5, "new": []}, {"label": "3M", "rows": 2})
    assert notify.scan_summary("M", multi) == "M: 5 results, 0 new (1M; 3M 2)"
    assert notify.scan_summary("L", _report({"label": "1D", "rows": 2},
                                            kind="lookup")) == "L: 2 matches"
    bt = {"dates": 136, "scorecard": {"tests": 12, "significant": [{}, {}]}}
    assert notify.backtest_summary("Study", bt) == \
        "Study: backtest done - 136 dates, 2 of 12 tests significant"
    fail = {"ok": False, "error": "writes refused", "errors": ["the app is open"]}
    assert notify.summary_for("scan", "J", fail, 3) == \
        ("J failed (writes refused): the app is open", True)
    assert notify.summary_for("scan", "J", None, 1) == ("J failed (exit 1)", True)
    crashed = {"ok": False, "kind": "scan", "periods": [{"label": "1M", "rows": 3}]}
    assert notify.summary_for("scan", "J", crashed, 1) == \
        ("J: 3 results - finished with errors", True)
    assert notify.summary_for("describe", "D", {"families": []}, 0) == ("D: describe done", False)


# ═════════════════════════════════════════════════════════════════════════
# "new" in the report, scan --preset, --toast
# ═════════════════════════════════════════════════════════════════════════

def test_the_report_lists_tickers_and_marks_new_against_the_previous_run(store, tmp_path_factory):
    out = tmp_path_factory.mktemp("res") / "r.csv"
    spec = {"spec_version": 1, "base": {"preset": "gain 1m3m"}}
    first = R.run_spec(spec, out_path=out)
    rep_path = out.with_name("r.report.json")
    for p in first.report["periods"]:
        assert p["symbols"] == list(first.frames[p["label"]]["symbol"])
        assert p["new"] is None, "a first run is not 'all new'"
    # Pretend the previous run had only part of each period.
    old = json.loads(rep_path.read_text("utf-8"))
    keep = {p["label"]: p["symbols"][:1] for p in old["periods"]}
    for p in old["periods"]:
        p["symbols"] = keep[p["label"]]
    rep_path.write_text(json.dumps(old), "utf-8")
    second = R.run_spec(spec, out_path=out)
    for p in second.report["periods"]:
        assert p["new"] == [s for s in p["symbols"] if s not in keep[p["label"]]]
    on_disk = json.loads(rep_path.read_text("utf-8"))
    assert on_disk["periods"][0]["new"] == second.report["periods"][0]["new"]
    # A report from before 9.1.0 (no symbols) gives nothing to compare with.
    for p in on_disk["periods"]:
        del p["symbols"]
    rep_path.write_text(json.dumps(on_disk), "utf-8")
    third = R.run_spec(spec, out_path=out)
    assert all(p["new"] is None for p in third.report["periods"])


def test_scan_preset_equals_a_spec_naming_the_preset(store, tmp_path_factory, monkeypatch,
                                                     capsys):
    work = tmp_path_factory.mktemp("cwd")
    monkeypatch.chdir(work)
    assert cli.main(["scan", "--preset", "gain 1m3m", "--quiet"]) == 0
    via_preset = json.loads(capsys.readouterr().out)
    assert (work / "gain_1m3m_results.csv").is_file()
    assert (work / "gain_1m3m_results.report.json").is_file()
    spec = work / "s.json"
    spec.write_text(json.dumps({"spec_version": 1, "base": {"preset": "gain 1m3m"}}))
    assert cli.main(["scan", "--spec", str(spec), "--quiet", "--out",
                     str(work / "b.csv")]) == 0
    via_spec = json.loads(capsys.readouterr().out)
    assert [p["symbols"] for p in via_preset["periods"]] == \
        [p["symbols"] for p in via_spec["periods"]]
    assert via_preset["resolved"] == via_spec["resolved"]
    assert cli.main(["scan", "--preset", "no such preset", "--quiet"]) == R.EXIT_INVALID
    with pytest.raises(SystemExit):
        cli.main(["scan", "--preset", "x", "--spec", str(spec)])   # one or the other


def test_toast_shows_the_report_it_emitted(store, tmp_path_factory, monkeypatch, capsys):
    shown = []
    monkeypatch.setattr(notify, "toast",
                        lambda text, title=notify.TITLE, **k: shown.append((text, k)) or True)
    work = tmp_path_factory.mktemp("t")
    assert cli.main(["scan", "--preset", "gain 1m3m", "--quiet", "--toast",
                     "--out", str(work / "x.csv")]) == 0
    rep = json.loads(capsys.readouterr().out)
    assert shown == [(notify.scan_summary("gain 1m3m", rep), {"warning": False})]
    shown.clear()
    assert cli.main(["scan", "--preset", "missing", "--quiet", "--toast",
                     "--label", "Nightly"]) == R.EXIT_INVALID
    capsys.readouterr()
    assert shown and shown[0][0].startswith("Nightly failed (invalid spec)")
    assert shown[0][1] == {"warning": True}
    shown.clear()
    assert cli.main(["scan", "--preset", "gain 1m3m", "--quiet",
                     "--out", str(work / "y.csv")]) == 0
    assert not shown, "no --toast, no toast"


# ═════════════════════════════════════════════════════════════════════════
# the schedule command line
# ═════════════════════════════════════════════════════════════════════════

@pytest.mark.parametrize("argv,head,cmd", [
    (["schedule", "add", "Momo sweep", "--at", "17:30", "scan", "--preset", "x y",
      "--out", "r.csv"],
     ["schedule", "add", "Momo sweep", "--at", "17:30"],
     ["scan", "--preset", "x y", "--out", "r.csv"]),
    (["schedule", "add", "--at", "9:05", "M", "--days", "mon,wed", "--", "backtest",
      "--config", "c.json", "--quiet"],
     ["schedule", "add", "--at", "9:05", "M", "--days", "mon,wed"],
     ["backtest", "--config", "c.json", "--quiet"]),
    (["schedule", "add", "scan", "--at", "17:30", "--disabled", "scan", "--quiet",
      "--preset", "p"],
     ["schedule", "add", "scan", "--at", "17:30", "--disabled"],
     ["scan", "--quiet", "--preset", "p"]),
    (["schedule", "add", "M", "--at", "17:30"], ["schedule", "add", "M", "--at", "17:30"], []),
    (["schedule", "list"], ["schedule", "list"], None),
    (["scan", "--preset", "p"], ["scan", "--preset", "p"], None),
])
def test_schedule_add_splits_the_jobs_own_command_off(argv, head, cmd):
    assert cli.split_job_command(argv) == (head, cmd)


# ═════════════════════════════════════════════════════════════════════════
# jobs: definitions, Task Scheduler, the runner
# ═════════════════════════════════════════════════════════════════════════

class FakeTS:
    """Task Scheduler as a dict of task path -> XML."""

    def __init__(self, refuse=False):
        self.tasks, self.calls, self.refuse = {}, [], refuse

    def create(self, path, xml):
        self.calls.append(("create", path))
        if self.refuse:
            raise jobs.JobError("Task Scheduler refused it")
        ET.fromstring(xml.encode("utf-16"))               # well-formed
        self.tasks[path] = xml

    def delete(self, path):
        self.calls.append(("delete", path))
        self.tasks.pop(path, None)

    def run(self, path):
        self.calls.append(("run", path))

    def set_enabled(self, path, enabled):
        self.calls.append(("enabled", path, enabled))
        x = self.tasks[path]
        self.tasks[path] = x.replace(f"<Enabled>{'false' if enabled else 'true'}</Enabled>\n"
                                     f"    <Hidden>",
                                     f"<Enabled>{'true' if enabled else 'false'}</Enabled>\n"
                                     f"    <Hidden>")

    def exists(self, path):
        return path in self.tasks

    def list_folder(self, folder):
        pre = folder + "\\"
        return [p[len(pre):] for p in self.tasks if p.startswith(pre)
                and "\\" not in p[len(pre):]]

    def remove_folder(self, folder):
        self.calls.append(("rmdir", folder))

    def task_info(self, path):
        if path not in self.tasks:
            return None
        x = _xml(self.tasks[path])
        d = x.find(f".//{NS}Description").text.rpartition(jobs.DEFINITION_MARK)[2]
        return x.find(f".//{NS}Command").text, int(d.rstrip(".")) if d.rstrip(".").isdigit() else 1


def _xml(text):
    return ET.fromstring(text.encode("utf-16"))


@pytest.fixture
def ts(tmp_path, monkeypatch):
    """A data folder (with presets and a spec) and a fake Task Scheduler."""
    data = tmp_path / "install" / "scanner_data"
    (data / "presets").mkdir(parents=True)
    (data / "presets" / "breakout.json").write_text(json.dumps(PRESETS["gain 1m3m"]))
    monkeypatch.setattr(config, "DATA_DIR", data)
    fake = FakeTS()
    monkeypatch.setattr(jobs, "_BACKEND", fake)
    work = tmp_path / "work"
    work.mkdir()
    (work / "spec.json").write_text(json.dumps({"spec_version": 1,
                                                "base": {"preset": "breakout"}}))
    (work / "study.json").write_text("{}")
    monkeypatch.chdir(work)
    return fake


@pytest.mark.parametrize("text,days", [
    ("mon-fri", [0, 1, 2, 3, 4]), ("daily", list(range(7))), ("weekends", [5, 6]),
    ("mon,wed,fri", [0, 2, 4]), ("Monday Thursday", [0, 3]), ("fri-mon", [0, 4, 5, 6]),
    ("weekdays,sat", [0, 1, 2, 3, 4, 5]), ("sun", [6]),
])
def test_days(text, days):
    assert jobs.parse_days(text) == days


@pytest.mark.parametrize("bad", ["", "funday", "mon-xyz", ","])
def test_bad_days(bad):
    with pytest.raises(jobs.JobError):
        jobs.parse_days(bad)


def test_times_names_and_day_text():
    assert jobs.parse_time("9:05") == "09:05" and jobs.parse_time(" 17:30 ") == "17:30"
    for bad in ("24:00", "9", "9:5", "noon", "12:60"):
        with pytest.raises(jobs.JobError):
            jobs.parse_time(bad)
    assert jobs.check_name("  Momo   sweep ") == "Momo sweep"
    for bad in ("", "a/b", "a\\b", 'q"', "x" * 61, ".hidden", "pipe|"):
        with pytest.raises(jobs.JobError):
            jobs.check_name(bad)
    assert jobs.days_text([4, 0, 1, 2, 3]) == "Mon-Fri"
    assert jobs.days_text([0, 2]) == "Mon, Wed"
    assert jobs.days_text(range(7)) == "Daily"


def test_the_command_is_checked_and_made_safe_to_run_unattended(ts, tmp_path):
    work = Path.cwd()
    data = Path(config.DATA_DIR)
    got = jobs.normalize_argv(["--", "scan", "--spec", "spec.json", "--out", "o/r.csv",
                               "--toast", "--label", "x", "--quiet"], name="Momo")
    assert got == ["scan", "--spec", str(work / "spec.json"), "--out",
                   str(work / "o" / "r.csv"), "--quiet"]
    got = jobs.normalize_argv(["scan", "--preset", "breakout", "--allow-writes"],
                              name="Momo sweep")
    assert got == ["scan", "--preset", "breakout", "--out",
                   str(data.parent / "job_results" / "Momo_sweep.csv"), "--allow-writes"]
    assert jobs.normalize_argv(["backtest", "--config", "study.json", "--out", "bt"],
                               name="b") == ["backtest", "--config", str(work / "study.json"),
                                             "--out", str(work / "bt")]
    assert jobs.normalize_argv(["describe"], name="d") == ["describe"]
    assert jobs.normalize_argv(["validate", "--spec", "spec.json"], name="v") == \
        ["validate", "--spec", str(work / "spec.json")]
    (work / "bad.json").write_text(json.dumps({"spec_version": 1, "nonsense": 1}))
    for argv, words in [
        ([], "give the command"),
        (["schedule", "list"], "cannot be scheduled"),
        (["rm", "-rf"], "cannot be scheduled"),
        (["scan", "--spec", "missing.json"], "not found"),
        (["scan", "--preset", "nope"], "no saved preset"),
        (["scan", "--spec", "bad.json"], "bad.json"),
        (["backtest", "--config", "nope.json"], "not found"),
        (["scan", "--bogus"], "required"),
    ]:
        with pytest.raises(jobs.JobError) as ei:
            jobs.normalize_argv(argv, name="x")
        assert words in str(ei.value), (argv, str(ei.value))


def test_add_registers_a_task_that_starts_the_app_exe_windowless(ts, monkeypatch, tmp_path):
    exe_dir = tmp_path / "dist" / "Trade_Scanner_FH"
    monkeypatch.setattr(sys, "frozen", True, raising=False)
    monkeypatch.setattr(sys, "executable", str(exe_dir / "Trade_Scanner_CLI.exe"))
    job = jobs.add_job("Momo & 'co'", ["scan", "--preset", "breakout"],
                       at="17:30", days="mon,wed,fri")
    path = jobs.task_path("Momo & 'co'")
    assert path.startswith("\\Trade Scanner FH\\store-") and ts.tasks[path]
    x = _xml(ts.tasks[path])
    assert x.find(f".//{NS}Command").text == str(exe_dir / "Trade_Scanner_FH.exe")
    assert x.find(f".//{NS}Arguments").text == '--run-job "Momo & \'co\'"'
    assert x.find(f".//{NS}WorkingDirectory").text == str(exe_dir)
    days = x.find(f".//{NS}DaysOfWeek")
    assert [c.tag.replace(NS, "") for c in days] == ["Monday", "Wednesday", "Friday"]
    assert x.find(f".//{NS}StartBoundary").text.endswith("T17:30:00")
    s = x.find(f"{NS}Settings")
    assert s.find(f"{NS}Enabled").text == "true"
    assert s.find(f"{NS}MultipleInstancesPolicy").text == "IgnoreNew"
    assert s.find(f"{NS}StartWhenAvailable").text == "true"
    assert s.find(f"{NS}DisallowStartIfOnBatteries").text == "false"
    assert x.find(f".//{NS}LogonType").text == "InteractiveToken"
    assert x.find(f".//{NS}RunLevel").text == "LeastPrivilege"
    assert "Momo & 'co'" in x.find(f".//{NS}Description").text
    saved = jobs.load_jobs()
    assert [j.to_dict() for j in saved] == [job.to_dict()]
    assert job.created and job.days == [0, 2, 4] and job.time == "17:30"


def test_from_source_a_task_runs_pythonw_with_the_data_folder(ts):
    job = jobs.Job(name="J", argv=["describe"])
    cmd, args, wd = jobs.runner_command(job)
    assert Path(cmd).name in ("pythonw.exe", "python.exe")
    assert "-m trade_scanner_fh.jobs" in args and "--run-job J" in args
    assert str(Path(config.DATA_DIR).resolve()) in args
    assert Path(wd) == ROOT


def test_one_task_folder_per_data_folder(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "DATA_DIR", tmp_path / "a")
    a = jobs.task_folder()
    monkeypatch.setattr(config, "DATA_DIR", tmp_path / "b")
    assert jobs.task_folder() != a
    monkeypatch.setattr(config, "DATA_DIR", Path(str(tmp_path / "a").upper()))
    assert jobs.task_folder() == a


def test_names_are_unique_and_a_refused_task_changes_nothing(ts, monkeypatch):
    jobs.add_job("Momo", ["describe"], at="17:30", days="daily")
    with pytest.raises(jobs.JobError, match="already exists"):
        jobs.add_job("momo", ["describe"], at="18:00", days="daily")
    before = jobs.jobs_path().read_bytes()
    monkeypatch.setattr(ts, "refuse", True)
    with pytest.raises(jobs.JobError, match="refused"):
        jobs.add_job("Other", ["describe"], at="18:00", days="daily")
    assert jobs.jobs_path().read_bytes() == before


def test_replace_edits_in_place_and_a_rename_moves_the_task(ts):
    jobs.add_job("A", ["describe"], at="09:00", days="mon")
    jobs.add_job("B", ["describe"], at="10:00", days="tue")
    created = jobs.load_jobs()[0].created
    jobs.add_job("A2", ["validate", "--spec", "spec.json"], at="11:00", days="wed",
                 replace="A")
    names = [j.name for j in jobs.load_jobs()]
    assert names == ["A2", "B"], "an edit keeps its place"
    assert jobs.load_jobs()[0].created == created
    assert jobs.task_path("A") not in ts.tasks and jobs.task_path("A2") in ts.tasks
    with pytest.raises(jobs.JobError, match="no job named"):
        jobs.add_job("Z", ["describe"], at="11:00", days="wed", replace="nope")
    with pytest.raises(jobs.JobError, match="already exists"):
        jobs.add_job("B", ["describe"], at="11:00", days="wed", replace="A2")


def test_remove_enable_disable_run_and_sync(ts):
    jobs.add_job("A", ["describe"], at="09:00", days="mon")
    jobs.add_job("B", ["describe"], at="10:00", days="tue", enabled=False)
    assert "<Enabled>false</Enabled>" in ts.tasks[jobs.task_path("B")]
    jobs.set_enabled("b", True)
    assert jobs.find(jobs.load_jobs(), "B").enabled
    assert ("enabled", jobs.task_path("B"), True) in ts.calls
    del ts.tasks[jobs.task_path("A")]                   # deleted by hand
    jobs.run_now("A")
    assert ts.calls[-1] == ("run", jobs.task_path("A")) and jobs.task_path("A") in ts.tasks
    ts.tasks[jobs.task_path("Stray")] = ts.tasks[jobs.task_path("A")]
    ts.tasks["\\Trade Scanner FH\\store-other\\X"] = "<x/>"   # another install's
    res = jobs.sync()
    assert res == {"registered": ["A", "B"], "removed_orphans": ["Stray"]}
    assert "\\Trade Scanner FH\\store-other\\X" in ts.tasks
    jobs.remove_job("a")
    assert [j.name for j in jobs.load_jobs()] == ["B"]
    assert jobs.task_path("A") not in ts.tasks
    with pytest.raises(jobs.JobError):
        jobs.remove_job("A")
    ts.tasks[jobs.task_path("Stray2")] = "<x/>"
    assert jobs.remove_all() == ["B", "Stray2"]
    assert jobs.load_jobs() == [] and ("rmdir", jobs.task_folder()) in ts.calls
    assert "\\Trade Scanner FH\\store-other\\X" in ts.tasks


def test_tasks_are_registered_again_when_the_app_moved(ts, monkeypatch, tmp_path):
    assert jobs.needs_sync() is None                    # no jobs
    jobs.add_job("A", ["describe"], at="09:00", days="mon")
    assert jobs.needs_sync() is None
    monkeypatch.setattr(sys, "frozen", True, raising=False)
    monkeypatch.setattr(sys, "executable", str(tmp_path / "moved" / "Trade_Scanner_FH.exe"))
    assert jobs.needs_sync() == "moved"
    jobs.sync()
    assert jobs.needs_sync() is None
    ts.tasks.clear()                    # deleted by hand: not put back silently
    assert jobs.needs_sync() is None


def test_an_unreadable_job_list_is_an_error_not_an_empty_list(ts):
    jobs.jobs_path().write_text("{not json", "utf-8")
    with pytest.raises(jobs.JobError, match="not a valid job list"):
        jobs.load_jobs()
    with pytest.raises(jobs.JobError):
        jobs.add_job("A", ["describe"], at="09:00", days="mon")
    assert jobs.jobs_path().read_text("utf-8") == "{not json", "never saved over"


def test_next_run():
    job = jobs.Job(name="j", argv=["describe"], time="17:30", days=[0, 2])
    fri = datetime(2026, 12, 4, 12, 0)
    assert jobs.next_run(job, fri) == datetime(2026, 12, 7, 17, 30)        # Monday
    mon_late = datetime(2026, 12, 7, 18, 0)
    assert jobs.next_run(job, mon_late) == datetime(2026, 12, 9, 17, 30)   # Wednesday
    job.enabled = False
    assert jobs.next_run(job, fri) is None


def test_the_cli_schedule_commands(ts, capsys):
    assert cli.main(["schedule", "add", "Momo", "--at", "17:30", "--days", "weekdays",
                     "scan", "--preset", "breakout"]) == 0
    out = json.loads(capsys.readouterr().out)
    assert out["job"]["argv"][:3] == ["scan", "--preset", "breakout"]
    assert cli.main(["schedule", "add", "Bad", "--at", "25:00", "describe"]) == R.EXIT_INVALID
    assert json.loads(capsys.readouterr().out)["error"] == "schedule"
    assert cli.main(["schedule", "list", "--quiet"]) == 0
    rows = json.loads(capsys.readouterr().out)["jobs"]
    assert [(r["name"], r["days"], r["registered"], r["last_run"]) for r in rows] == \
        [("Momo", "Mon-Fri", True, None)]
    assert cli.main(["schedule", "disable", "Momo"]) == 0
    assert cli.main(["schedule", "run", "Momo"]) == 0
    assert cli.main(["schedule", "runs", "Momo"]) == 0
    assert cli.main(["schedule", "runs", "Nope"]) == R.EXIT_INVALID
    assert cli.main(["schedule", "remove"]) == R.EXIT_INVALID
    assert cli.main(["schedule", "sync"]) == 0
    assert cli.main(["schedule", "remove", "--all"]) == 0
    capsys.readouterr()
    assert jobs.load_jobs() == []


# ── the runner ────────────────────────────────────────────────────────────

@pytest.fixture
def toasts(monkeypatch):
    shown = []
    monkeypatch.setattr(notify, "toast",
                        lambda text, title=notify.TITLE, **k: shown.append((text, k)) or True)
    return shown


def _job_on(store_dir, name, argv):
    jobs.save_jobs([jobs.Job(name=name, argv=argv)])


def test_the_runner_runs_the_command_and_keeps_a_record(store, toasts, tmp_path_factory):
    res = tmp_path_factory.mktemp("jobres")
    _job_on(store, "Momo", ["scan", "--preset", "gain 1m3m", "--out", str(res / "m.csv")])
    stdout, stderr = sys.stdout, sys.stderr
    assert jobs.run_job("Momo") == 0
    assert sys.stdout is stdout and sys.stderr is stderr
    rec = jobs.last_run("Momo")
    assert rec["exit_code"] == 0 and rec["ok"] is True
    rep = json.loads(Path(rec["output"]).read_text("utf-8"))
    assert rec["summary"] == notify.scan_summary("Momo", rep)
    assert toasts == [(rec["summary"], {"warning": False})]
    assert "Trade_Scanner_CLI scan --preset" in Path(rec["log"]).read_text("utf-8")
    assert rec["results"]["results"] == str(res / "m.csv")
    import logging
    assert not [h for h in logging.getLogger("scanner").handlers
                if getattr(getattr(h, "stream", None), "closed", False)]
    # The second run compares with the first: the toast states "N new".
    assert jobs.run_job("Momo") == 0
    assert ", 0 new" in toasts[-1][0]


def test_old_runs_are_pruned(store, toasts, tmp_path_factory, monkeypatch):
    monkeypatch.setattr(jobs, "KEEP_RUNS", 2)
    _job_on(store, "D", ["describe", "--out", str(tmp_path_factory.mktemp("d") / "r.json")])
    folder = jobs.runs_dir("D")
    for i in range(4):
        folder.mkdir(parents=True, exist_ok=True)
        stamp = f"20261201-00000{i}"
        for ext in (".json", ".log", ".out.json"):
            (folder / f"{stamp}{ext}").write_text("{}")
    assert jobs.run_job("D") == 0
    stamps = sorted({p.name.split(".")[0] for p in folder.iterdir()})
    assert len(stamps) == 2 and stamps[-1] > "20261201-000003"
    assert len(list(folder.iterdir())) == 6


def test_a_failing_job_toasts_a_warning_and_returns_the_exit_code(store, toasts):
    _job_on(store, "Gone", ["scan", "--preset", "deleted since"])
    assert jobs.run_job("Gone") == R.EXIT_INVALID
    rec = jobs.last_run("Gone")
    assert rec["ok"] is False and rec["exit_code"] == R.EXIT_INVALID
    assert toasts[-1][1] == {"warning": True} and "Gone failed" in toasts[-1][0]


def test_a_missing_job_or_unreadable_list(store, toasts):
    assert jobs.run_job("Nobody") == 2
    assert "no longer exists" in toasts[-1][0] and toasts[-1][1] == {"warning": True}
    jobs.jobs_path().write_text("[", "utf-8")
    assert jobs.run_job("Nobody") == 1
    assert "could not start" in toasts[-1][0]


def test_runner_main_arguments(monkeypatch):
    ran = []
    monkeypatch.setattr(jobs, "run_job", lambda name: ran.append(name) or 0)
    # setenv first so monkeypatch restores whatever was there before.
    monkeypatch.setenv("TRADE_SCANNER_FH_DATA_DIR", "before")
    assert jobs.runner_main(["--data-dir", "C:\\x", "--run-job", "A b"]) == 0
    assert os.environ.get("TRADE_SCANNER_FH_DATA_DIR") == "C:\\x"
    assert jobs.runner_main(["A b"]) == 0
    assert ran == ["A b", "A b"]
    assert jobs.runner_main([]) == 2 and jobs.runner_main(["a", "b"]) == 2


def test_the_launcher_runs_a_job_without_loading_qt(tmp_path):
    code = (
        "import sys, runpy\n"
        f"sys.path.insert(0, {str(ROOT)!r})\n"
        "from trade_scanner_fh import notify\n"
        "notify.toast = lambda *a, **k: print('TOAST', a[0]) or True\n"
        f"sys.argv = [{str(ROOT / 'launch_scanner.py')!r}, '--run-job', 'no such job']\n"
        "try:\n"
        f"    runpy.run_path({str(ROOT / 'launch_scanner.py')!r}, run_name='__main__')\n"
        "except SystemExit as e:\n"
        "    print('EXIT', e.code)\n"
        "print('QT', any(m.startswith(('PyQt6', 'trade_scanner_fh.gui')) for m in sys.modules))\n")
    env = {**os.environ, "TRADE_SCANNER_FH_DATA_DIR": str(tmp_path)}
    r = subprocess.run([sys.executable, "-X", "utf8", "-c", code], capture_output=True,
                       text=True, env=env, timeout=120)
    assert "EXIT 2" in r.stdout and "QT False" in r.stdout, r.stdout + r.stderr
    assert "TOAST Scheduled job 'no such job' no longer exists" in r.stdout


def test_jobs_and_notify_import_no_qt(tmp_path):
    code = ("import sys\n"
            f"sys.path.insert(0, {str(ROOT)!r})\n"
            "from trade_scanner_fh import jobs, notify, cli\n"
            "cli.build_parser()\n"
            "print([m for m in sys.modules if m.startswith(('PyQt6', 'trade_scanner_fh.gui'))])\n")
    r = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True,
                       env={**os.environ, "TRADE_SCANNER_FH_DATA_DIR": str(tmp_path)},
                       timeout=120)
    assert r.stdout.strip() == "[]", r.stdout + r.stderr


def test_the_build_bundles_the_runner_in_both_exes():
    spec = (ROOT / "Trade_Scanner_FH.spec").read_text("utf-8")
    gui = spec[spec.index("a = Analysis("):spec.index("b = Analysis(")]
    cli_an = spec[spec.index("b = Analysis("):spec.index("pyz_cli = PYZ(b.pure)")]
    for mod in ("trade_scanner_fh.jobs", "trade_scanner_fh.notify",
                "trade_scanner_fh.single_instance"):
        assert f"'{mod}'" in gui and f"'{mod}'" in cli_an, mod
    launcher = (ROOT / "launch_scanner.py").read_text("utf-8")
    assert launcher.index("--run-job") < launcher.index("from trade_scanner_fh.gui import")
