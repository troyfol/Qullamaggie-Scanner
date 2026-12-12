"""9.4.0: data refreshes inside the open app.

A scheduled refresh that finds the app open hands its command over (owner
decision 2026-12-11); the app runs it on a thread once its own data jobs are
idle, toasts, records the job's run and re-reads its caches. The Command tab
runs `refresh ...` the same way. A data refresh holding the store when the
app starts can be stopped from the "already running" message.
"""
from __future__ import annotations

import time
from datetime import datetime, timedelta

import pytest

from trade_scanner_fh import jobs, notify, refresh, refresh_state as RS


class _Log:
    def __init__(self):
        self.lines = []

    def write_line(self, s):
        self.lines.append(s)


class _Worker:
    def __init__(self, running):
        self._r = running

    def isRunning(self):
        return self._r


class _Settings(dict):
    def value(self, k, default=None):
        return self.get(k, default)

    def setValue(self, k, v):
        self[k] = v


class FakeWin:
    def __init__(self):
        self.log_panel = _Log()
        self.reloaded = 0
        self._s = _Settings()

    def _reload_after_data_refresh(self):
        self.reloaded += 1

    def _qsettings(self):
        return self._s


REPORT = {"command": "refresh", "target": "nasdaq", "title": "Nasdaq calendar", "ok": True,
          "exit_code": 0, "steps": [{"name": "nasdaq", "title": "Nasdaq calendar", "status": "ok",
                                     "summary": "4 tickers", "counts": {"tickers": 4}}],
          "warnings": [], "seconds": 5, "stopped": False}


@pytest.fixture
def env(tmp_parquets, monkeypatch, _qapp):
    toasts, runs = [], []

    def fake_run(target, opts, *, job=None, run_obj=None, **k):
        runs.append((target, opts, job))
        run_obj.say("a line from the refresh")
        return dict(REPORT, target=target, job=job)
    monkeypatch.setattr(refresh, "run", fake_run)
    monkeypatch.setattr(notify, "toast", lambda text, **k: toasts.append((text, k)) or True)
    return {"toasts": toasts, "runs": runs}


def _wait(ar, app, secs=5.0):
    end = time.monotonic() + secs
    while time.monotonic() < end:
        app.processEvents()
        if ar.thread is None:
            return
        time.sleep(0.02)
    raise AssertionError("the refresh thread did not finish")


def test_a_handed_over_refresh_runs_when_the_app_is_idle(env, _qapp, monkeypatch):
    from trade_scanner_fh.gui.app_refresh import AppRefresh
    monkeypatch.setattr(jobs, "_BACKEND", object())        # never reached
    RS.write_request(["refresh", "nasdaq", "--force"], job="Evening calendar")
    win = FakeWin()
    ar = AppRefresh(win)
    assert ar.poll() == "started"
    _wait(ar, _qapp)
    for _ in range(50):                                      # the toast thread
        if env["toasts"]:
            break
        time.sleep(0.02)
    target, opts, job = env["runs"][0]
    assert target == "nasdaq" and opts.force and job == "Evening calendar"
    assert win.reloaded == 1
    assert "a line from the refresh" in win.log_panel.lines
    assert env["toasts"] and env["toasts"][0][0].startswith("Nasdaq calendar done")
    rec = jobs.last_run("Evening calendar")
    assert rec["ran_in"] == "app" and rec["ok"] is True
    assert RS.pending_requests() == []


def test_it_waits_while_an_app_data_job_runs(env, _qapp):
    from trade_scanner_fh.gui.app_refresh import AppRefresh
    RS.write_request(["refresh", "daily"])
    win = FakeWin()
    win._update_worker = _Worker(True)
    ar = AppRefresh(win)
    assert ar.poll() == "waiting"
    assert ar.poll() == "waiting"
    assert sum("waiting for the OHLCV update" in ln for ln in win.log_panel.lines) == 1
    assert len(RS.pending_requests()) == 1 and not env["runs"]
    win._update_worker = _Worker(False)
    assert ar.poll() == "started"
    _wait(ar, _qapp)


def test_stale_and_invalid_requests_are_dropped(env, _qapp):
    from trade_scanner_fh.gui.app_refresh import AppRefresh
    p = RS.write_request(["refresh", "daily"])
    import json
    data = json.loads(p.read_text())
    data["created"] = (datetime.now() - timedelta(hours=30)).isoformat()
    p.write_text(json.dumps(data))
    ar = AppRefresh(FakeWin())
    assert ar.poll() == "stale"
    RS.write_request(["refresh", "zacks", "--mode", "stale"])
    assert ar.poll() == "invalid"
    RS.write_request(["scan", "--preset", "x"])
    assert ar.poll() == "invalid"
    assert not env["runs"]


def test_the_command_tab_runs_refresh_in_the_app(env, _qapp):
    from trade_scanner_fh.gui.app_refresh import AppRefresh
    from trade_scanner_fh.gui.command_panel import CommandPanel
    win = FakeWin()
    win._app_refresh = AppRefresh(win)
    panel = CommandPanel(win)
    panel.submit("refresh status")
    assert "No data refresh is running" in panel.output.toPlainText()
    panel.submit("refresh zacks --mode stale")
    assert "--mode stale" in panel.output.toPlainText()
    panel.submit("refresh nasdaq")
    assert panel.busy()
    _wait(win._app_refresh, _qapp)
    out = panel.output.toPlainText()
    assert "a line from the refresh" in out and "Nasdaq calendar finished" in out
    assert not panel.busy() and env["runs"][0][0] == "nasdaq"
    assert not env["toasts"]                    # typed in the app: no toast


def test_the_form_builds_refresh_jobs():
    from trade_scanner_fh.gui.jobs_tab import build_argv, kind_of
    assert build_argv("daily", no_sweeps=True) == ["refresh", "daily", "--no-sweeps"]
    assert build_argv("daily", allow_bulk=True) == ["refresh", "daily", "--allow-bulk"]
    assert build_argv("refresh", target="finviz", mode="gap") == ["refresh", "finviz", "--mode", "gap"]
    assert build_argv("refresh", target="universe", allow_bulk=True) == ["refresh", "universe"]
    assert kind_of(["refresh", "daily"]) == "daily" and kind_of(["refresh", "ohlcv"]) == "refresh"


def test_the_form_shows_refresh_rows_and_timing_notes(_qapp, monkeypatch):
    from PyQt6.QtCore import QTime
    from trade_scanner_fh.gui.jobs_tab import KINDS, JobEntryDialog
    seen = []
    monkeypatch.setattr(jobs, "timing_warnings",
                        lambda at, days, argv, **k: seen.append((at, argv)) or (
                            ["too early"] if at == "15:00" else []))
    dlg = JobEntryDialog(["breakout"])
    dlg.combo_kind.setCurrentIndex([k for k, _l in KINDS].index("daily"))
    dlg.time_edit.setTime(QTime(15, 0))
    assert dlg.argv() == ["refresh", "daily"]
    assert "too early" in dlg.timing.text() and not dlg.timing.isHidden()
    assert seen[-1] == ("15:00", ["refresh", "daily"])
    dlg.combo_kind.setCurrentIndex([k for k, _l in KINDS].index("refresh"))
    dlg.combo_target.setCurrentIndex(dlg.combo_target.findData("attributes"))
    assert [dlg.combo_mode.itemData(i) for i in range(dlg.combo_mode.count())] == ["stale", "gap"]
    dlg.combo_mode.setCurrentIndex(1)
    assert dlg.argv() == ["refresh", "attributes", "--mode", "gap"]
    # An existing job loads back into the form.
    job = jobs.Job("Attrs", ["refresh", "attributes", "--mode", "gap"], "02:00", [5])
    d2 = JobEntryDialog(["breakout"], job=job)
    assert d2.argv() == ["refresh", "attributes", "--mode", "gap"]


class _FakeBox:
    """Stands in for QMessageBox in `_wait_out_data_refresh`."""
    Icon = type("I", (), {"Information": 1})
    ButtonRole = type("R", (), {"AcceptRole": 0, "RejectRole": 1})
    pick = "stop"
    warnings: list = []

    def __init__(self, *a):
        self.text = a[2] if len(a) > 2 else ""
        self.buttons = []

    def addButton(self, label, role):
        self.buttons.append(label)
        return label

    def exec(self):
        _FakeBox.shown = self.text

    def clickedButton(self):
        return self.buttons[0] if _FakeBox.pick == "stop" else self.buttons[1]

    @staticmethod
    def warning(*a):
        _FakeBox.warnings.append(a[2])


def test_stop_it_and_open_the_app(tmp_parquets, monkeypatch, _qapp):
    from trade_scanner_fh import single_instance
    from trade_scanner_fh.gui import main_window as mw
    monkeypatch.setattr(mw, "QMessageBox", _FakeBox)
    monkeypatch.setattr(mw, "STOP_WAIT_SEC", 3)
    _FakeBox.warnings = []
    # Not a refresh: the old message, no launch.
    monkeypatch.setattr(RS, "running_status", lambda: None)
    assert mw._wait_out_data_refresh() is False and "already running" in _FakeBox.warnings[0]
    # A refresh: say what it does; Stop asks it to stop and waits for the guard.
    monkeypatch.setattr(RS, "running_status",
                        lambda: {"title": "Daily refresh", "step": "OHLCV update",
                                 "done": 100, "total": 14776, "started": "2026-12-11T17:30:00"})
    tries = {"n": 0}

    def acquire(_d):
        tries["n"] += 1
        return RS.stop_requested() and tries["n"] >= 2
    monkeypatch.setattr(single_instance, "acquire", acquire)
    _FakeBox.pick = "stop"
    assert mw._wait_out_data_refresh() is True
    assert "OHLCV update 100 of 14,776" in _FakeBox.shown and RS.stop_requested()
    RS.clear_stop()
    _FakeBox.pick = "leave"
    assert mw._wait_out_data_refresh() is False and not RS.stop_requested()


def test_the_job_bar_skips_refreshes_the_app_ran(tmp_parquets, monkeypatch):
    from trade_scanner_fh.gui.job_watch import JobWatcher
    shown = []

    class W:
        def _on_background_job_finished(self, rec):
            shown.append(rec["job"])
    w = JobWatcher(W())
    w.since = time.time() - 5
    folder = jobs.runs_dir("J")
    folder.mkdir(parents=True)
    import json
    for i, extra in enumerate(({"ran_in": "app"}, {"handed_off": True}, {})):
        (folder / f"2026121{i}-000000.json").write_text(json.dumps({"job": f"J{i}", **extra}))
    w.check()
    assert shown == ["J2"]
