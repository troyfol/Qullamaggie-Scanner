"""v9.5.0: a background job that runs after another one.

Owner decisions 2026-12-13: it starts when ALL of the first job has ended (a
daily refresh's weekly sweeps too); it is skipped when that job failed or was
stopped, and runs after one that only had warnings. No test reaches the real
Task Scheduler (the conftest's seal) or starts the app.
"""
from __future__ import annotations

import json
import time
from datetime import datetime, timedelta

import pytest

from trade_scanner_fh import cli, jobs, notify, single_instance
from trade_scanner_fh import refresh, refresh_state as RS

DAILY = ["refresh", "daily"]
REAL_MAIN = cli.main                 # the fixture puts a fake in its place


class Tasks:
    """Task Scheduler: the tasks' XML and what was started."""

    def __init__(self):
        self.tasks, self.started, self.refuse = {}, [], set()

    @staticmethod
    def _leaf(path):
        return path.rsplit("\\", 1)[1]

    def create(self, path, xml):
        self.tasks[self._leaf(path)] = xml

    def delete(self, path):
        self.tasks.pop(self._leaf(path), None)

    def exists(self, path):
        return self._leaf(path) in self.tasks

    def run(self, path):
        if self._leaf(path) in self.refuse:
            raise jobs.JobError("Task Scheduler says no")
        self.started.append(self._leaf(path))

    def set_enabled(self, path, on):
        pass

    def list_folder(self, folder):
        return list(self.tasks)

    def remove_folder(self, folder):
        pass


@pytest.fixture
def ts(tmp_parquets, monkeypatch):
    be = Tasks()
    be.toasts, be.payload, be.code = [], {}, 0
    monkeypatch.setattr(jobs, "_BACKEND", be)
    monkeypatch.setattr(single_instance, "held_elsewhere", lambda d: False)
    monkeypatch.setattr(notify, "toast",
                        lambda text, **k: be.toasts.append((text, k.get("warning"))) or True)

    def main(argv):
        print(json.dumps(be.payload))
        return be.code
    monkeypatch.setattr(cli, "main", main)
    return be


def _chain(*names, first="Daily refresh"):
    """first -> names[0] -> names[1] ..."""
    jobs.add_job(first, DAILY, at="23:58", days="daily")
    before = first
    for n in names:
        jobs.add_job(n, ["describe"], after=before)
        before = n


def _report(**k):
    return dict({"command": "refresh", "ok": True, "exit_code": 0, "steps": [],
                 "title": "Daily refresh", "seconds": 1, "warnings": [], "stopped": False}, **k)


# ── the job ───────────────────────────────────────────────────────────────

def test_a_job_that_follows_another_has_no_time_of_its_own(ts):
    _chain("Morning scan")
    saved = json.loads(jobs.jobs_path().read_text(encoding="utf-8"))["jobs"]
    assert "after" not in saved[0] and saved[1]["after"] == "Daily refresh"
    job = jobs.find(jobs.load_jobs(), "Morning scan")
    assert job.after == "Daily refresh" and jobs.next_run(job) is None
    assert job.when_text() == "after 'Daily refresh'"
    assert "<CalendarTrigger>" in ts.tasks["Daily refresh"]
    xml = ts.tasks["Morning scan"]
    assert "Trigger>" not in xml and "<AllowStartOnDemand>true</AllowStartOnDemand>" in xml
    import xml.etree.ElementTree as ET
    ET.fromstring(xml.split("?>", 1)[1])                   # still a task Windows can read
    row = {r["name"]: r for r in jobs.status()}["Morning scan"]
    assert (row["after"], row["after_state"], row["time"], row["days"]) == \
        ("Daily refresh", "on", None, None)
    assert jobs.next_text(row) == "when it has finished"


def test_loops_and_unknown_jobs_are_refused(ts):
    _chain("B", "C")
    for name, after, words in (("New", "Nope", "no job named 'Nope'"),
                               ("B", "b", "can't run after itself"),
                               ("B", "C", "already runs after 'B'"),
                               ("Daily refresh", "C", "already runs after 'Daily refresh'")):
        argv = DAILY if name == "Daily refresh" else ["describe"]
        with pytest.raises(jobs.JobError, match=words):
            jobs.add_job(name, argv, after=after, replace=name if name != "New" else None)
    assert [j.after for j in jobs.load_jobs()] == ["", "Daily refresh", "B"]
    # A renamed job may not slip past the check either.
    with pytest.raises(jobs.JobError, match="already runs after"):
        jobs.add_job("B2", ["describe"], after="C", replace="B")


def test_renaming_the_first_job_keeps_the_chain(ts):
    _chain("B", "C")
    jobs.add_job("Night refresh", DAILY, at="23:00", days="daily", replace="Daily refresh")
    assert {j.name: j.after for j in jobs.load_jobs()} == \
        {"Night refresh": "", "B": "Night refresh", "C": "B"}


def test_a_job_others_run_after_cannot_be_removed(ts):
    _chain("B")
    with pytest.raises(jobs.JobError, match="'B' run"):
        jobs.remove_job("Daily refresh")
    assert len(jobs.load_jobs()) == 2 and "Daily refresh" in ts.tasks
    jobs.add_job("B", ["describe"], at="08:00", days="daily", replace="B")
    jobs.remove_job("Daily refresh")
    assert [j.name for j in jobs.load_jobs()] == ["B"]
    assert "<CalendarTrigger>" in ts.tasks["B"]


def test_a_job_made_to_follow_remembers_its_time(ts):
    jobs.add_job("Daily refresh", DAILY, at="23:58", days="daily")
    jobs.add_job("B", ["describe"], at="08:15", days="sat")
    jobs.add_job("B", ["describe"], after="Daily refresh", replace="B")
    b = jobs.find(jobs.load_jobs(), "B")
    assert (b.time, b.days, b.after) == ("08:15", [5], "Daily refresh")


def test_the_list_says_when_it_can_not_start(ts):
    _chain("B")
    jobs.set_enabled("Daily refresh", False)
    row = {r["name"]: r for r in jobs.status()}["B"]
    assert row["after_state"] == "off" and "switched off" in jobs.next_text(row)
    js = jobs.load_jobs()
    js[1].after = "Gone"                                   # edited by hand
    jobs.save_jobs(js)
    row = {r["name"]: r for r in jobs.status()}["B"]
    assert row["after_state"] == "missing" and "no job 'Gone'" in jobs.next_text(row)


# ── the run ───────────────────────────────────────────────────────────────

def test_the_next_job_starts_when_the_first_has_finished(ts):
    _chain("Morning scan", "Later")
    jobs.add_job("Also", ["describe"], after="daily REFRESH")
    ts.payload = _report()
    assert jobs.run_job("Daily refresh") == 0
    # What follows directly; "Later" is started by "Morning scan"'s own run.
    assert ts.started == ["Morning scan", "Also"]
    text, warning = ts.toasts[-1]
    assert text.endswith("Next: Morning scan, Also.") and not warning
    rec = jobs.last_run("Daily refresh")
    assert rec["chain"] == {"started": ["Morning scan", "Also"]} and rec["ok"]
    ts.payload = {}
    jobs.run_job("Morning scan")
    assert ts.started[-1] == "Later"


def test_the_toast_is_two_sentences(ts):
    assert jobs.with_note("Scan: 42 results", " Next: B.") == "Scan: 42 results. Next: B."
    assert jobs.with_note("Daily refresh done.", " Next: B.") == "Daily refresh done. Next: B."
    assert jobs.with_note("Scan: 42 results", "") == "Scan: 42 results"
    _chain("B")
    ts.code, ts.payload = 5, {"ok": False, "error": "stopped",
                              "errors": ["stopped before it finished - no results were written"]}
    jobs.run_job("Daily refresh")
    assert "no results were written. Not run after it: B." in ts.toasts[-1][0]


def test_warnings_do_not_stop_the_chain(ts):
    _chain("Morning scan")
    ts.payload = _report(warnings=["Zacks blocked the run"])
    jobs.run_job("Daily refresh")
    assert ts.started == ["Morning scan"]
    assert ts.toasts[-1][1] is True and jobs.last_run("Daily refresh")["ok"] is False


@pytest.mark.parametrize("code,payload,why", [
    (1, _report(ok=False, exit_code=1), "failed"),
    (0, _report(stopped=True), "was stopped"),                      # a refresh
    (5, {"ok": False, "error": "stopped"}, "was stopped"),          # a scan
    (3, _report(ok=False, refused="a refresh is already running"), "did not run"),
])
def test_a_job_that_failed_or_was_stopped_ends_the_chain(ts, code, payload, why):
    _chain("B", "C")
    ts.code, ts.payload = code, payload
    assert jobs.run_job("Daily refresh") == code
    assert ts.started == []
    assert ts.toasts[-1][0].endswith("Not run after it: B, C.") and ts.toasts[-1][1]
    for name, before in (("B", "Daily refresh"), ("C", "Daily refresh")):
        rec = jobs.last_run(name)
        assert rec["skipped"] and rec["ok"] is False and rec["exit_code"] is None
        assert rec["summary"] == f"{name}: not run - '{before}' {why}"
    assert jobs.last_run("Daily refresh")["chain"] == {"skipped": ["B", "C"]}


def test_a_job_switched_off_is_left_alone(ts):
    _chain("B")
    jobs.set_enabled("B", False)
    ts.payload = _report()
    jobs.run_job("Daily refresh")
    assert ts.started == [] and "chain" not in jobs.last_run("Daily refresh")
    assert jobs.last_run("B") is None


def test_a_refused_start_is_tried_directly_then_reported(ts, monkeypatch):
    _chain("B")
    ts.refuse.add("B")
    ts.payload = _report()
    direct = []
    monkeypatch.setattr(jobs, "_start_app_exe", lambda args, module: direct.append((args, module)))
    jobs.run_job("Daily refresh")
    assert direct == [(["--run-job", "B"], "trade_scanner_fh.jobs")]
    assert ts.toasts[-1][0].endswith("Next: B.")

    def no(args, module):
        raise OSError("nothing starts")
    monkeypatch.setattr(jobs, "_start_app_exe", no)
    jobs.run_job("Daily refresh")
    assert "Could not start after it: B." in ts.toasts[-1][0]
    assert "nothing starts" in jobs.last_run("B")["summary"]


def test_a_broken_job_list_does_not_harm_the_first_job(ts, monkeypatch):
    _chain("B")
    ts.payload = _report()
    real, calls = jobs.load_jobs, []

    def load(*a):
        calls.append(1)
        if len(calls) > 1:
            raise jobs.JobError("not a valid job list")
        return real(*a)
    monkeypatch.setattr(jobs, "load_jobs", load)
    assert jobs.run_job("Daily refresh") == 0
    assert jobs.last_run("Daily refresh")["ok"] is True


def test_a_job_that_follows_is_never_asked_about(ts, monkeypatch):
    jobs.add_job("Scan", ["describe"], at="17:00", days="daily")
    jobs.add_job("Then refresh", DAILY, after="Scan")
    monkeypatch.setattr(jobs, "_ASK", lambda job, s: pytest.fail("asked"))
    assert jobs.start_choice(jobs.find(jobs.load_jobs(), "Then refresh")) == "background"


# ── with the app ──────────────────────────────────────────────────────────

def test_a_refresh_handed_to_the_app_is_not_over_yet(ts):
    _chain("Morning scan")
    ts.payload = {"command": "refresh", "handed_off": True, "ok": True, "title": "Daily refresh"}
    jobs.run_job("Daily refresh")
    assert ts.started == [] and jobs.last_run("Morning scan") is None


def test_open_the_app_leaves_the_chain_to_it(ts, monkeypatch):
    monkeypatch.setattr(jobs, "_ASK", lambda job, s: "app")
    monkeypatch.setattr(jobs, "_LAUNCH", lambda: "detached")
    _chain("Morning scan")
    jobs.run_job("Daily refresh")
    assert ts.started == [] and jobs.owed() == "Daily refresh"
    # A day later it means nothing any more.
    assert jobs.owed(now=datetime.now() + timedelta(hours=jobs.CHAIN_KEEP_HOURS + 1)) is None
    assert jobs.owed() is None
    # Nothing follows: nothing is left.
    jobs.add_job("Morning scan", ["describe"], at="08:00", days="daily", replace="Morning scan")
    jobs.run_job("Daily refresh")
    assert jobs.owed() is None


def test_the_app_that_does_not_start_ends_the_chain(ts, monkeypatch):
    monkeypatch.setattr(jobs, "_ASK", lambda job, s: "app")

    def boom():
        raise OSError("no exe")
    monkeypatch.setattr(jobs, "_LAUNCH", boom)
    _chain("Morning scan")
    assert jobs.run_job("Daily refresh") == 1
    assert jobs.owed() is None and jobs.last_run("Morning scan")["skipped"]
    assert "Not run after it: Morning scan." in ts.toasts[-1][0]


def test_a_later_run_settles_what_was_owed(ts):
    _chain("Morning scan")
    jobs.owe("Daily refresh")
    ts.payload = _report()
    jobs.run_job("Daily refresh")
    assert ts.started == ["Morning scan"] and jobs.owed() is None      # once, not twice


class Win:
    def __init__(self):
        self.lines = []
        self.log_panel = self

    def write_line(self, s):
        self.lines.append(s)

    def _reload_after_data_refresh(self):
        pass


class Worker:
    def __init__(self, on=True):
        self.on = on

    def isRunning(self):
        return self.on


def _until(app, cond, secs=5.0):
    end = time.monotonic() + secs
    while time.monotonic() < end:
        app.processEvents()
        if cond():
            return
        time.sleep(0.01)
    raise AssertionError("timed out")


@pytest.fixture
def app_side(ts, _qapp):
    from trade_scanner_fh.gui.app_refresh import AppRefresh
    win = Win()
    return AppRefresh(win), win


def _current(monkeypatch, yes=True):
    monkeypatch.setattr(RS, "ohlcv_due", lambda last, close=None: (not yes, last, close))


def test_the_app_starts_what_it_owes_once_its_update_is_over(ts, app_side, _qapp, monkeypatch):
    ar, win = app_side
    _chain("Morning scan")
    jobs.owe("Daily refresh")
    _current(monkeypatch)
    win._update_worker = Worker()
    for _ in range(4):
        ar.poll()                                          # the price update runs
    win._update_worker.on = False
    ar.poll()                                              # idle once: perhaps between two steps
    win._zacks_worker = Worker()
    ar.poll()                                              # ... and it was
    win._zacks_worker.on = False
    ar.poll()
    assert ts.started == [] and jobs.owed()
    ar.poll()
    _until(_qapp, lambda: ts.started)
    assert ts.started == ["Morning scan"] and jobs.owed() is None
    for _ in range(3):
        ar.poll()
    time.sleep(0.05)
    assert ts.started == ["Morning scan"] and ts.toasts == []


def test_a_question_on_the_screen_is_not_idle(ts, app_side, _qapp, monkeypatch):
    from PyQt6.QtWidgets import QApplication
    ar, _win = app_side
    _chain("Morning scan")
    jobs.owe("Daily refresh")
    _current(monkeypatch)
    monkeypatch.setattr(QApplication, "activeModalWidget", staticmethod(lambda: object()))
    for _ in range(5):
        ar.poll()
    assert ts.started == [] and jobs.owed() == "Daily refresh"


def test_prices_the_app_did_not_update_end_the_chain(ts, app_side, _qapp, monkeypatch):
    ar, _win = app_side
    _chain("Morning scan")
    jobs.owe("Daily refresh")
    _current(monkeypatch, yes=False)
    ar.poll()
    ar.poll()
    _until(_qapp, lambda: ts.toasts)
    assert ts.started == [] and jobs.last_run("Morning scan")["skipped"]
    assert "Not run after it: Morning scan." in ts.toasts[-1][0] and ts.toasts[-1][1]


@pytest.mark.parametrize("report,started", [
    ({}, True), ({"warnings": ["w"]}, True), ({"stopped": True}, False),
    ({"ok": False, "exit_code": 1}, False)])
def test_a_handed_over_refresh_goes_on_with_the_chain(ts, app_side, _qapp, monkeypatch,
                                                      report, started):
    ar, _win = app_side
    _chain("Morning scan")
    monkeypatch.setattr(refresh, "run",
                        lambda target, opts, **k: _report(target=target, job=k.get("job"), **report))
    RS.write_request(DAILY, job="Daily refresh")
    assert ar.poll() == "started"
    _until(_qapp, lambda: ts.toasts)
    assert (ts.started == ["Morning scan"]) is started
    assert bool((jobs.last_run("Morning scan") or {}).get("skipped")) is not started
    assert ("Next: Morning scan." if started else "Not run after it: Morning scan.") \
        in ts.toasts[-1][0]


# ── the command line and the form ─────────────────────────────────────────

def _cli(capsys, *argv):
    code = REAL_MAIN(list(argv))
    out = capsys.readouterr()
    return code, json.loads(out.out) if out.out.strip().startswith("{") else {}, out.err


def test_schedule_add_after(ts, capsys):
    assert _cli(capsys, "schedule", "add", "Daily refresh", "--at", "23:58", "--days", "daily",
                "refresh", "daily")[0] == 0
    code, out, err = _cli(capsys, "schedule", "add", "Morning scan", "--after", "Daily refresh",
                          "describe")
    assert code == 0 and out["job"]["after"] == "Daily refresh" and out["warnings"] == []
    assert "after 'Daily refresh'" in err
    code, out, err = _cli(capsys, "schedule", "list")
    assert "[after 'Daily refresh', on]" in err and "next when it has finished" in err
    code, out, _ = _cli(capsys, "schedule", "add", "X", "--after", "Daily refresh", "--days",
                        "mon", "describe")
    assert code == 2 and "--days goes with --at" in json.dumps(out)
    for bad in (("describe",), ("--at", "10:00", "--after", "Daily refresh", "describe")):
        with pytest.raises(SystemExit):
            _cli(capsys, "schedule", "add", "Y", *bad)
    jobs.follow("Daily refresh", ok=False)
    assert "skipped  Morning scan: not run" in _cli(capsys, "schedule", "runs", "Morning scan")[2]


def test_the_form(ts, _qapp):
    from trade_scanner_fh.gui.jobs_tab import BackgroundJobsTab, JobEntryDialog
    _chain("B", "C")
    every = jobs.load_jobs()
    # A job may follow neither itself nor what already follows it.
    assert BackgroundJobsTab._others(None) == ["Daily refresh", "B", "C"]
    assert BackgroundJobsTab._others(jobs.find(every, "B")) == ["Daily refresh"]
    assert BackgroundJobsTab._others(jobs.find(every, "Daily refresh")) == []

    dlg = JobEntryDialog([], job=jobs.find(every, "B"), others=["Daily refresh"])
    assert dlg.after() == "Daily refresh"
    assert dlg._form.isRowVisible(dlg.combo_after)
    assert not dlg._form.isRowVisible(dlg.time_edit) and not dlg._form.isRowVisible(dlg._days_row)
    dlg.combo_when.setCurrentIndex(0)
    assert dlg.after() == "" and dlg._form.isRowVisible(dlg._days_row)
    assert not dlg._form.isRowVisible(dlg.combo_after)

    # A refresh that follows isn't asked about, nor warned about its time.
    dlg = JobEntryDialog([], others=["B"])
    dlg.combo_kind.setCurrentIndex(dlg.combo_kind.findData("daily"))
    assert dlg._form.isRowVisible(dlg.chk_prompt) and dlg.after() == ""
    dlg.combo_when.setCurrentIndex(dlg.combo_when.findData("after"))
    assert dlg.after() == "B" and not dlg._form.isRowVisible(dlg.chk_prompt)

    assert JobEntryDialog([], others=[]).combo_when.findData("after") < 0
    tab = BackgroundJobsTab()
    cells = [[tab.table.item(r, c).text() for c in range(1, 6)] for r in range(3)]
    assert cells[1][2:] == ["after Daily refresh", "-", "when it has finished"]
    assert cells[0][2:4] == ["23:58", "Daily"]
