"""9.4.1: a scheduled refresh asks at the start, when the app is closed:
"Run in the background" or "Open the app" (owner, 2026-12-12), counting down
and then running in the background. Refresh jobs get a 72-hour Task
Scheduler limit (a first daily refresh with both weekly sweeps due can run
~21-25 hours)."""
from __future__ import annotations

import json
import time

import pytest

from trade_scanner_fh import cli, config, jobs, notify, single_instance

REFRESH = jobs.Job("Daily refresh", ["refresh", "daily"], "23:58", list(range(7)))


@pytest.fixture
def store(tmp_parquets, monkeypatch):
    monkeypatch.setattr(single_instance, "held_elsewhere", lambda d: False)
    return tmp_parquets


def test_only_a_refresh_with_the_app_closed_asks(store, monkeypatch):
    asked = []
    monkeypatch.setattr(jobs, "_ASK", lambda job, s: asked.append((job.name, s)) or "app")
    assert jobs.start_choice(REFRESH) == "app" and asked == [("Daily refresh", jobs.PROMPT_SECONDS)]
    scan = jobs.Job("Scan", ["scan", "--preset", "x"], "17:30", [0])
    assert jobs.start_choice(scan) == "background"
    quiet = jobs.Job("Q", ["refresh", "daily", "--no-prompt"], "23:58", [0])
    assert jobs.start_choice(quiet) == "background"
    monkeypatch.setattr(single_instance, "held_elsewhere", lambda d: True)   # the app is open
    assert jobs.start_choice(REFRESH) == "background"
    assert len(asked) == 1


def test_open_the_app_starts_it_instead_of_the_refresh(store, monkeypatch):
    jobs.save_jobs([REFRESH])
    monkeypatch.setattr(jobs, "_ASK", lambda job, s: "app")
    launched, ran, toasts = [], [], []
    monkeypatch.setattr(jobs, "_LAUNCH", lambda: launched.append(1) or "breakaway")
    monkeypatch.setattr(cli, "main", lambda argv: ran.append(argv) or 0)
    monkeypatch.setattr(notify, "toast", lambda *a, **k: toasts.append(a) or True)
    assert jobs.run_job("Daily refresh") == 0
    assert launched == [1] and ran == [] and toasts == []
    rec = jobs.last_run("Daily refresh")
    assert rec["opened_app"] is True and rec["ok"] is True and "open the app" in rec["summary"]
    assert rec["launched_by"] == "breakaway"


def test_background_runs_the_refresh_as_before(store, monkeypatch):
    jobs.save_jobs([REFRESH])
    ran = []
    monkeypatch.setattr(cli, "main", lambda argv: ran.append(argv) or print(json.dumps(
        {"command": "refresh", "ok": True, "exit_code": 0, "steps": [], "title": "Daily refresh",
         "seconds": 1})) or 0)
    monkeypatch.setattr(notify, "toast", lambda *a, **k: True)
    assert jobs.run_job("Daily refresh") == 0
    assert ran == [["refresh", "daily"]]
    assert not jobs.last_run("Daily refresh").get("opened_app")


def test_a_failed_app_start_warns(store, monkeypatch):
    jobs.save_jobs([REFRESH])
    monkeypatch.setattr(jobs, "_ASK", lambda job, s: "app")

    def boom():
        raise OSError("not found")
    monkeypatch.setattr(jobs, "_LAUNCH", boom)
    toasts = []
    monkeypatch.setattr(notify, "toast", lambda text, **k: toasts.append((text, k)) or True)
    assert jobs.run_job("Daily refresh") == 1
    assert toasts and toasts[0][1].get("warning") is True
    assert jobs.last_run("Daily refresh")["ok"] is False


def test_launch_breaks_away_then_falls_back(store, monkeypatch):
    calls = []

    class P:
        def __init__(self, cmd, **kw):
            calls.append((cmd, kw.get("creationflags", 0)))
            if kw.get("creationflags", 0) & jobs.CREATE_BREAKAWAY_FROM_JOB and fail[0]:
                raise OSError("access denied")
    fail = [False]
    monkeypatch.setattr(jobs, "_LAUNCH", None)
    monkeypatch.setattr(jobs.subprocess, "Popen", P)
    assert jobs.launch_app() == "breakaway"
    assert calls[-1][0][-2:] == ["-m", "trade_scanner_fh"]
    fail[0] = True                     # what a real task does (measured 2026-12-12)
    assert jobs.launch_app() == "detached"
    assert not calls[-1][1] & jobs.CREATE_BREAKAWAY_FROM_JOB
    assert calls[-1][1] & jobs.DETACHED_PROCESS
    monkeypatch.setattr(jobs.sys, "frozen", True, raising=False)
    calls.clear()
    assert jobs.launch_app() == "detached"
    assert calls[-1][0] == [str(jobs.Path(jobs.sys.executable).resolve().with_name(jobs.APP_EXE))]


def test_refresh_jobs_get_72_hours():
    xml = jobs.task_xml(REFRESH, command="a", arguments="b", workdir="c")
    assert "<ExecutionTimeLimit>PT72H</ExecutionTimeLimit>" in xml
    scan = jobs.Job("S", ["scan", "--preset", "x"], "17:30", [0])
    assert "<ExecutionTimeLimit>PT24H</ExecutionTimeLimit>" in jobs.task_xml(
        scan, command="a", arguments="b", workdir="c")


def test_no_prompt_is_kept_in_the_job(store, monkeypatch):
    assert jobs.normalize_argv(["refresh", "daily", "--no-prompt"], name="x") == \
        ["refresh", "daily", "--no-prompt"]
    from .test_v91_jobs_toast import FakeTS
    monkeypatch.setattr(jobs, "_BACKEND", FakeTS())
    assert cli.main(["schedule", "daily-refresh", "--at", "23:58", "--days", "daily",
                     "--no-prompt"]) == 0
    assert jobs.find(jobs.load_jobs(), "Daily refresh").argv == ["refresh", "daily", "--no-prompt"]


def test_the_window_counts_down_to_the_background(_qapp):
    from trade_scanner_fh.gui import start_prompt as sp
    box, bg, app, tick = sp.build("Daily refresh", 3)
    assert "in 3 s" in box.informativeText() and "Daily refresh" in box.text()
    tick()
    assert "in 2 s" in box.informativeText() and box.clickedButton() is None
    tick()
    tick()
    assert box.clickedButton() is bg
    box2, bg2, app2, _t = sp.build("X", 60)
    app2.click()
    assert box2.clickedButton() is app2 and box2.escapeButton() is bg2
    # 9.5.0: the countdown's own click is told apart from a person's
    assert box.property("timed_out") and not box2.property("timed_out")


def test_the_form_has_the_choice(_qapp):
    from trade_scanner_fh.gui.jobs_tab import KINDS, JobEntryDialog, build_argv
    assert build_argv("daily", prompt=False) == ["refresh", "daily", "--no-prompt"]
    dlg = JobEntryDialog(["breakout"])
    dlg.combo_kind.setCurrentIndex([k for k, _l in KINDS].index("daily"))
    assert dlg.chk_prompt.isChecked() and not dlg.chk_prompt.isHidden()
    dlg.chk_prompt.setChecked(False)
    assert dlg.argv() == ["refresh", "daily", "--no-prompt"]
    d2 = JobEntryDialog(["breakout"], job=jobs.Job("D", ["refresh", "daily", "--no-prompt"],
                                                   "23:58", [0]))
    assert not d2.chk_prompt.isChecked()


def test_the_job_bar_skips_an_opened_app_record(store):
    from trade_scanner_fh.gui.job_watch import JobWatcher
    shown = []

    class W:
        def _on_background_job_finished(self, rec):
            shown.append(rec["job"])
    w = JobWatcher(W())
    w.since = time.time() - 5
    folder = jobs.runs_dir("J")
    folder.mkdir(parents=True)
    (folder / "20261212-000000.json").write_text(json.dumps({"job": "J", "opened_app": True}))
    w.check()
    assert shown == []
