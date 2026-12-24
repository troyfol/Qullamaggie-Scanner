"""9.1.0: Scans > Schedule... > "Background jobs" (gui/jobs_tab.py).

The tab is a face on `jobs`: these tests drive it against the same fake Task
Scheduler as test_v91_jobs_toast and check that every form round-trips to
the command line the CLI would run, that changes go through `jobs`, and that
a refusal is shown (never swallowed, never a crash)."""
from __future__ import annotations

import json
from pathlib import Path

import pytest

from trade_scanner_fh import config, jobs
from .test_v91_jobs_toast import FakeTS, ts  # noqa: F401  (fixture)


@pytest.fixture
def tab_env(_qapp, ts, monkeypatch):
    from PyQt6.QtWidgets import QMessageBox
    boxes = []
    monkeypatch.setattr(QMessageBox, "warning",
                        lambda _p, title, text, *a, **k: boxes.append(text))
    monkeypatch.setattr(QMessageBox, "question",
                        lambda *a, **k: QMessageBox.StandardButton.Yes)
    return ts, boxes


def test_the_dialog_has_both_tabs_and_builds_the_jobs_tab_on_first_view(_qapp, tab_env):
    from trade_scanner_fh.gui.scheduler import ScheduleDialog
    from trade_scanner_fh.gui.jobs_tab import BackgroundJobsTab
    fake, _boxes = tab_env

    class _Sched:
        entries = []
    dlg = ScheduleDialog(_Sched())
    assert [dlg.tabs.tabText(i) for i in range(dlg.tabs.count())] == \
        ["In-app scans", "Background jobs"]
    assert dlg.jobs_tab is None and not fake.calls, "no Task Scheduler call up front"
    dlg.tabs.setCurrentIndex(1)
    assert isinstance(dlg.jobs_tab, BackgroundJobsTab)
    dlg.tabs.setCurrentIndex(0)
    dlg.tabs.setCurrentIndex(1)
    assert dlg._jobs_page.layout().count() == 1, "built once"
    dlg.close()


@pytest.mark.parametrize("argv,kind", [
    (["scan", "--preset", "p"], "preset"), (["scan", "--spec", "s.json"], "spec"),
    (["backtest", "--config", "c.json"], "backtest"), (["validate", "--spec", "s"], "validate"),
    (["describe"], "describe"), ([], "custom"), (["other"], "custom"),
])
def test_kind_of(argv, kind):
    from trade_scanner_fh.gui.jobs_tab import kind_of
    assert kind_of(argv) == kind


def test_every_form_round_trips_to_the_command_line(_qapp, tab_env):
    from trade_scanner_fh.gui.jobs_tab import JobEntryDialog
    work = Path.cwd()
    cases = [
        jobs.Job(name="P", argv=["scan", "--preset", "breakout", "--out", "C:\\r\\p.csv",
                                 "--allow-writes"], time="08:05", days=[0, 6]),
        jobs.Job(name="S", argv=["scan", "--spec", str(work / "spec.json")], enabled=False),
        jobs.Job(name="B", argv=["backtest", "--config", str(work / "study.json"),
                                 "--out", "C:\\bt"]),
        jobs.Job(name="V", argv=["validate", "--spec", str(work / "spec.json")]),
        jobs.Job(name="D", argv=["describe", "--out", "C:\\d.json"]),
        jobs.Job(name="C", argv=["scan", "--spec", "C:\\a b\\s.json", "--quiet"]),
    ]
    for job in cases:
        dlg = JobEntryDialog(["breakout"], job=job)
        if job.name == "C":                       # loads as "spec" (fits the form)
            assert dlg.kind() == "spec"
        assert dlg.argv() == [a for a in job.argv if a != "--quiet"], job.name
        assert dlg.at() == job.time and dlg.days() == job.days
        assert dlg.chk_enabled.isChecked() == job.enabled
        assert "Trade_Scanner_CLI " + dlg.argv()[0] in dlg.preview.text()
        dlg.close()


def test_the_form_shows_only_the_fields_its_command_uses(_qapp, tab_env):
    from trade_scanner_fh.gui.jobs_tab import JobEntryDialog, KINDS
    dlg = JobEntryDialog(["breakout"])
    vis = {}
    for i, (key, _label) in enumerate(KINDS):
        dlg.combo_kind.setCurrentIndex(i)
        vis[key] = tuple(dlg._form.isRowVisible(w) for w in
                         (dlg.combo_preset, dlg._path_row, dlg._out_row, dlg.chk_writes,
                          dlg.edit_custom))
    assert vis == {"preset": (True, False, True, True, False),
                   "spec": (False, True, True, True, False),
                   "backtest": (False, True, True, False, False),
                   "validate": (False, True, False, False, False),
                   "describe": (False, False, True, False, False),
                   "custom": (False, False, False, False, True),
                   # 9.4.0: the refresh kinds show their own rows only.
                   "daily": (False, False, False, False, False),
                   "refresh": (False, False, False, False, False)}
    dlg.combo_kind.setCurrentIndex([k for k, _l in KINDS].index("custom"))
    dlg.edit_custom.setText('scan --spec "C:\\a b\\s.json" --out x.csv')
    assert dlg.argv() == ["scan", "--spec", "C:\\a b\\s.json", "--out", "x.csv"]
    dlg.close()


def _add_through_the_tab(tab, monkeypatch, *, name, kind_index, fill):
    """Drive the tab's Add… with a dialog whose fields `fill` sets."""
    from trade_scanner_fh.gui import jobs_tab as JT
    from PyQt6.QtWidgets import QDialog
    seen = []

    class Scripted(JT.JobEntryDialog):
        def exec(self):
            seen.append(self)
            if len(seen) > 2:
                return QDialog.DialogCode.Rejected
            self.edit_name.setText(name)
            self.combo_kind.setCurrentIndex(kind_index)
            fill(self)
            return QDialog.DialogCode.Accepted
    monkeypatch.setattr(JT, "JobEntryDialog", Scripted)
    tab._on_add()
    return seen


def test_add_edit_toggle_run_and_remove_through_the_tab(_qapp, tab_env, monkeypatch):
    from trade_scanner_fh.gui.jobs_tab import BackgroundJobsTab
    from PyQt6.QtCore import Qt
    fake, boxes = tab_env
    tab = BackgroundJobsTab()
    assert tab.table.rowCount() == 0
    seen = _add_through_the_tab(tab, monkeypatch, name="Evening sweep", kind_index=0,
                                fill=lambda d: d.combo_preset.setCurrentText("breakout"))
    assert len(seen) == 1 and not boxes
    [job] = jobs.load_jobs()
    assert job.argv[:3] == ["scan", "--preset", "breakout"]
    assert job.argv[3:5] == ["--out", str(jobs.default_results_dir() / "Evening_sweep.csv")]
    assert tab.table.rowCount() == 1 and tab.table.item(0, 1).text() == "Evening sweep"
    assert jobs.task_path("Evening sweep") in fake.tasks
    # The Enabled checkbox switches the task off.
    tab.table.item(0, 0).setCheckState(Qt.CheckState.Unchecked)
    assert jobs.load_jobs()[0].enabled is False
    assert ("enabled", jobs.task_path("Evening sweep"), False) in fake.calls
    # Run now goes through Task Scheduler.
    tab.table.selectRow(0)
    tab._on_run()
    assert fake.calls[-1] == ("run", jobs.task_path("Evening sweep"))
    # Remove (confirmed) removes the job and its task.
    tab.table.selectRow(0)
    tab._on_remove()
    assert jobs.load_jobs() == [] and not fake.tasks and tab.table.rowCount() == 0
    tab.close()


def test_a_refusal_is_shown_and_the_form_reopens(_qapp, tab_env, monkeypatch):
    from trade_scanner_fh.gui.jobs_tab import BackgroundJobsTab
    fake, boxes = tab_env
    tab = BackgroundJobsTab()
    seen = _add_through_the_tab(tab, monkeypatch, name="Bad", kind_index=1,
                                fill=lambda d: d.edit_path.setText("C:\\nope\\missing.json"))
    assert len(seen) == 3, "refused, shown, the form came back (then cancelled)"
    assert boxes and "spec file not found" in boxes[0]
    assert jobs.load_jobs() == [] and not fake.tasks
    tab.close()


def test_a_missing_task_and_a_last_run_are_shown(_qapp, tab_env):
    from trade_scanner_fh.gui.jobs_tab import BackgroundJobsTab
    fake, _boxes = tab_env
    jobs.add_job("A", ["describe"], at="09:00", days="mon")
    folder = jobs.runs_dir("A")
    folder.mkdir(parents=True)
    (folder / "20261204-170000.json").write_text(json.dumps(
        {"started": "2026-12-04T17:00:00", "summary": "A: describe done",
         "log": str(folder / "x.log")}))
    fake.tasks.clear()
    tab = BackgroundJobsTab()
    assert "task missing" in tab.table.item(0, 5).text()
    assert tab.table.item(0, 6).text() == "2026-12-04 17:00  A: describe done"
    assert "Task missing for: A" in tab.status.text()
    tab.close()


def test_the_window_resyncs_jobs_only_when_the_app_moved(_qapp, ts, monkeypatch):
    import threading
    from trade_scanner_fh.gui import main_window as mw
    started = []
    monkeypatch.setattr(threading.Thread, "start",
                        lambda self: started.append(type("T", (), {"run": staticmethod(
                            self._target)})()))
    win = mw.MainWindow.__new__(mw.MainWindow)
    win._maybe_resync_jobs()
    assert not started, "no job list: no Task Scheduler call, no thread"
    jobs.add_job("A", ["describe"], at="09:00", days="mon")
    win._maybe_resync_jobs()
    assert len(started) == 1
    calls = []
    monkeypatch.setattr(jobs, "sync", lambda: calls.append("sync") or {"registered": []})
    monkeypatch.setattr(jobs, "sync_registered",
                        lambda: calls.append("again") or {"registered": []})
    monkeypatch.setattr(jobs, "needs_sync", lambda: None)
    started[0].run()
    assert calls == []
    monkeypatch.setattr(jobs, "needs_sync", lambda: "moved")
    started[0].run()
    assert calls == ["sync"]
    monkeypatch.setattr(jobs, "needs_sync", lambda: "old")       # 10.0.0
    started[0].run()
    assert calls == ["sync", "again"]
