"""10.0.0: a scheduled refresh runs in the app (owner, 2026-12-23).

The job's process hands it over, opening the app minimized when it is closed,
and watches until it is over; should the app not come up, or die on the way,
that process runs the refresh itself. Nothing here starts a real app, a real
task or a real refresh; windows are offscreen.
"""
from __future__ import annotations

import json
import sys
import threading
import time
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta
from pathlib import Path

import pytest

from trade_scanner_fh import app_show, cli, config, jobs, notify, single_instance
from trade_scanner_fh import job_report as jr
from trade_scanner_fh import refresh, refresh_state as RS

from trade_scanner_fh.gui.main_window import MainWindow

from .test_v95_job_chain import DAILY, _chain, _report, _until, app_side, ts  # noqa: F401

RUNS_IN_APP = jobs.runs_in_app          # before the conftest's seals
STARTUP = MainWindow._startup
NIGHTLY = jobs.Job("Daily refresh", DAILY, "23:58", list(range(7)))


class Night:
    """The world as the job's process sees it: whether the app is open, what it
    does with the request, and a clock that only moves when the job sleeps."""

    def __init__(self, monkeypatch):
        self.now, self.open, self.launched, self.views = 0.0, False, [], []
        self.at: list = []                       # (time, what happens)
        monkeypatch.setattr(jobs, "runs_in_app", RUNS_IN_APP)
        monkeypatch.setattr(jobs, "_CLOCK", lambda: self.now)
        monkeypatch.setattr(jobs, "_SLEEP", self.sleep)
        monkeypatch.setattr(jobs, "_LAUNCH", self.launch)
        monkeypatch.setattr(jobs, "_LAUNCH_VIEW", lambda show: self.views.append(show) or "x")
        monkeypatch.setattr(single_instance, "held_elsewhere", lambda d: self.open)

    def sleep(self, sec):
        assert self.now < 3 * 86400, "the watch never ends"
        self.now += sec
        due = [e for e in self.at if e[0] <= self.now]
        self.at = [e for e in self.at if e[0] > self.now]
        for _t, what in due:
            what()

    def then(self, after, what):
        self.at.append((self.now + after, what))

    def launch(self, show):
        self.launched.append(show)
        return "detached"

    # what the app does
    def opens(self):
        self.open = True

    def takes(self):
        self.req = RS.take_request(RS.pending_requests()[0])
        assert self.req["watch"] is True
        RS.write_receipt(self.req["file"], RS.RUNNING)

    def says(self, state, **kw):
        RS.write_receipt(self.req["file"], state, **kw)

    def dies(self):
        self.open = False


@pytest.fixture
def night(ts, monkeypatch):                                  # noqa: F811
    ts.ran = []

    def main(argv):
        ts.ran.append(list(argv))
        print(json.dumps(ts.payload))
        return ts.code
    monkeypatch.setattr(cli, "main", main)
    ts.payload = _report()
    return Night(monkeypatch)


def _opens_and_runs(night, *, for_sec, end):
    def launch(show):
        night.launched.append(show)
        night.then(20, night.opens)
        night.then(25, night.takes)
        night.then(25 + for_sec, end)
        return "detached"
    jobs._LAUNCH = launch                 # the fixture's monkeypatch undoes it


def _left(folder=None):
    return sorted(p.name for p in RS.requests_dir().iterdir())


# ── the job's process ─────────────────────────────────────────────────────

@pytest.mark.parametrize("answer,show,view", [
    ("background", False, [False]), ("clicked", False, [True]), ("app", True, [False])])
def test_the_app_is_opened_and_does_it(night, ts, monkeypatch, answer, show, view):   # noqa: F811
    monkeypatch.setattr(jobs, "_ASK", lambda job, s: answer)
    _chain("Morning scan")
    _opens_and_runs(night, for_sec=4 * 3600,
                    end=lambda: night.says(RS.DONE, exit_code=0, recorded=True))
    assert jobs.run_job("Daily refresh") == 0
    assert night.launched == [show] and night.views == view
    # The app wrote the record, the toast and started what follows: not twice.
    assert ts.ran == [] and ts.toasts == [] and ts.started == []
    assert jobs.last_run("Daily refresh") is None
    assert _left() == [], "no request and no receipt stay behind"
    assert night.now > 4 * 3600


def test_the_apps_exit_code_is_the_tasks(night, ts):         # noqa: F811
    _chain()
    _opens_and_runs(night, for_sec=60, end=lambda: night.says(RS.DONE, exit_code=1, recorded=True))
    assert jobs.run_job("Daily refresh") == 1


def test_an_open_app_is_not_opened_again(night, ts):         # noqa: F811
    _chain()
    night.open = True
    night.then(30, night.takes)
    night.then(600, lambda: night.says(RS.DONE, exit_code=0, recorded=True))
    assert jobs.run_job("Daily refresh") == 0
    assert night.launched == [] and night.views == [], "its own window shows it"
    assert ts.ran == []


def test_an_app_closed_before_it_took_it_is_opened(night, ts):       # noqa: F811
    _chain()
    night.open = True
    night.then(30, night.dies)
    _opens_and_runs(night, for_sec=60, end=lambda: night.says(RS.DONE, exit_code=0, recorded=True))
    assert jobs.run_job("Daily refresh") == 0
    assert night.launched == [False] and ts.ran == []


def test_an_app_that_never_comes_up(night, ts):              # noqa: F811
    _chain("Morning scan")
    assert jobs.run_job("Daily refresh") == 0
    assert night.launched == [False] and jobs.APP_START_SEC < night.now < 2 * jobs.APP_START_SEC
    assert ts.ran == [DAILY], "the night isn't lost"
    rec = jobs.last_run("Daily refresh")
    assert rec["ok"] and rec["without_app"] == "the app did not open"
    assert "It ran without the app: the app did not open." in rec["summary"]
    assert ts.started == ["Morning scan"]
    assert "Run without the app: the app did not open." in Path(rec["log"]).read_text("utf-8")
    assert _left() == [], "an app opened later must not do it again"


def test_an_app_that_can_not_be_started(night, ts, monkeypatch):     # noqa: F811
    _chain()

    def boom(show):
        raise OSError("no exe")
    monkeypatch.setattr(jobs, "_LAUNCH", boom)
    assert jobs.run_job("Daily refresh") == 0
    assert ts.ran == [DAILY] and night.now < 10


def test_the_app_dies_on_the_way(night, ts):                 # noqa: F811
    _chain("Morning scan")
    _opens_and_runs(night, for_sec=3600, end=night.dies)
    assert jobs.run_job("Daily refresh") == 0
    assert ts.ran == [DAILY] and ts.started == ["Morning scan"]
    assert jobs.last_run("Daily refresh")["without_app"] == "the app stopped on the way"
    assert _left() == []


def test_the_last_word_counts_even_when_the_app_has_gone(night, ts):  # noqa: F811
    _chain()

    def end():
        night.says(RS.DONE, exit_code=0, recorded=True)
        night.dies()
    _opens_and_runs(night, for_sec=60, end=end)
    assert jobs.run_job("Daily refresh") == 0
    assert ts.ran == []


def test_someone_closes_the_app(night, ts):                  # noqa: F811
    _chain("Morning scan")

    def end():
        night.says(RS.CLOSED)
        night.dies()
    _opens_and_runs(night, for_sec=3600, end=end)
    assert jobs.run_job("Daily refresh") == 1
    assert ts.ran == [], "closed on purpose: it doesn't start again behind their back"
    rec = jobs.last_run("Daily refresh")
    assert rec["stopped"] is True and rec["ok"] is False
    assert "the app was closed before it finished" in ts.toasts[-1][0] and ts.toasts[-1][1]
    assert ts.started == [] and jobs.last_run("Morning scan")["skipped"]
    entry = [e for e in jr.unseen() if e["record"]["job"] == "Daily refresh"][0]
    assert jr.state(entry) == jr.STOPPED


def test_an_app_busy_for_half_a_day(night, ts):              # noqa: F811
    _chain("Morning scan")
    night.open = True
    assert jobs.run_job("Daily refresh") == 3
    assert ts.ran == [] and "busy with something else" in ts.toasts[-1][0]
    assert jobs.APP_BUSY_SEC < night.now < jobs.APP_BUSY_SEC + 60
    assert jobs.last_run("Morning scan")["skipped"] and _left() == []


def test_a_request_the_app_declines_is_run_here(night, ts):  # noqa: F811
    _chain()
    night.open = True

    def decline():
        night.takes()
        night.says(RS.DECLINED, why="not a refresh command")
    night.then(30, decline)
    assert jobs.run_job("Daily refresh") == 0
    assert ts.ran == [DAILY]


def test_no_record_by_the_app_leaves_one_here(night, ts):    # noqa: F811
    _chain()
    _opens_and_runs(night, for_sec=60, end=lambda: night.says(
        RS.DONE, exit_code=0, recorded=False, summary="Daily refresh done (3h)"))
    assert jobs.run_job("Daily refresh") == 0
    rec = jobs.last_run("Daily refresh")
    assert rec["summary"] == "Daily refresh done (3h)" and rec["ran_in"] == "app"
    assert ts.toasts == [], "the app has shown one"


def test_only_a_refresh_goes_to_the_app():
    assert RUNS_IN_APP(NIGHTLY)
    assert RUNS_IN_APP(jobs.Job("X", ["refresh", "ohlcv"], after="Y"))
    assert not RUNS_IN_APP(jobs.Job("X", DAILY + ["--no-handoff"]))
    for argv in (["scan", "--preset", "x"], ["backtest", "--config", "c"], ["describe"]):
        assert not RUNS_IN_APP(jobs.Job("X", argv))


def test_the_take_back_and_the_taking_can_not_both_win(ts):  # noqa: F811
    req = RS.write_request(DAILY, job="J", watch=True)
    assert RS.withdraw_request(req) and RS.pending_requests() == []
    assert RS.take_request(req) is None
    req = RS.write_request(DAILY, job="J", watch=True)
    assert RS.take_request(req)["watch"] is True and not RS.withdraw_request(req)


def test_old_receipts_are_swept(ts):                         # noqa: F811
    import os
    RS.requests_dir().mkdir(parents=True, exist_ok=True)
    old, new = (RS.requests_dir() / n for n in ("a.receipt", "b.receipt"))
    old.write_text("{}"), new.write_text("{}")
    os.utime(old, (time.time() - 5 * 86400,) * 2)
    RS.write_request(DAILY)
    assert not old.exists() and new.exists()


# ── the task ──────────────────────────────────────────────────────────────

NS = "{http://schemas.microsoft.com/windows/2004/02/mit/task}"


def _trigger(job):
    x = ET.fromstring(jobs.task_xml(job, command="a", arguments="b", workdir="c").encode("utf-16"))
    return [e.tag.replace(NS, "") for e in x.find(f".//{NS}CalendarTrigger")], x


def test_a_refresh_does_not_start_at_the_same_minute_every_night():
    tags, x = _trigger(NIGHTLY)
    # The schema wants this order; Task Scheduler refuses the task otherwise.
    assert tags == ["StartBoundary", "Enabled", "RandomDelay", "ScheduleByWeek"]
    assert x.find(f".//{NS}RandomDelay").text == "PT45M"
    tags, _x = _trigger(jobs.Job("Scan", ["scan", "--preset", "x"], "17:30", [0]))
    assert "RandomDelay" not in tags, "a scan runs when it is asked to"


def test_the_list_says_so(ts):                               # noqa: F811
    jobs.add_job("Daily refresh", DAILY, at="23:58", days="daily")
    jobs.add_job("Scan", ["describe"], at="17:30", days="daily")
    a, b = jobs.status(now=datetime(2026, 12, 23, 12, 0)) if "now" in \
        jobs.status.__code__.co_varnames else jobs.status()
    assert jobs.next_text(a).endswith("23:58 (+0-45 min)") and jobs.next_text(b).endswith("17:30")


def test_tasks_of_an_earlier_version_are_registered_again(ts, monkeypatch):    # noqa: F811
    from .test_v91_jobs_toast import FakeTS
    be = FakeTS()
    monkeypatch.setattr(jobs, "_BACKEND", be)
    jobs.add_job("Daily refresh", DAILY, at="23:58", days="daily")
    jobs.add_job("Deleted by hand", ["describe"], at="09:00", days="daily")
    assert jobs.needs_sync() is None
    path = jobs.task_path("Daily refresh")
    be.tasks[path] = be.tasks[path].replace(f" {jobs.DEFINITION_MARK}{jobs.TASK_DEFINITION}.", "") \
        .replace("<RandomDelay>PT45M</RandomDelay>", "")
    del be.tasks[jobs.task_path("Deleted by hand")]
    assert jobs.needs_sync() == "old"
    assert jobs.sync_registered() == {"registered": ["Daily refresh"]}
    assert "RandomDelay" in be.tasks[path] and jobs.needs_sync() is None
    assert jobs.task_path("Deleted by hand") not in be.tasks


def test_the_time_warning_counts_the_spread():
    from zoneinfo import ZoneInfo
    now = datetime(2026, 12, 23, 12, 0, tzinfo=ZoneInfo("America/New_York"))

    def warned(at):
        return any("20:00-21:20" in w for w in jobs.timing_warnings(at, [0], DAILY, now=now))
    assert not warned("19:15") and warned("19:16") and warned("21:29") and not warned("21:30")


# ── the app's side ────────────────────────────────────────────────────────

def _fake_run(monkeypatch, gate=None, **report):
    def run(target, opts, *, job=None, run_obj=None, **k):
        if gate is not None:
            assert gate.wait(10)
        stopped = run_obj.stop_event.is_set()
        return _report(target=target, job=job, stopped=stopped, **report)
    monkeypatch.setattr(refresh, "run", run)


def _receipt(req):
    return RS.read_receipt(req).get("state")


def test_the_app_tells_the_watching_job(ts, app_side, _qapp, monkeypatch):     # noqa: F811
    ar, _win = app_side
    _chain("Morning scan")
    gate = threading.Event()
    _fake_run(monkeypatch, gate)
    req = RS.write_request(DAILY, job="Daily refresh", watch=True)
    assert ar.poll() == "started" and _receipt(req) == RS.RUNNING
    gate.set()
    _until(_qapp, lambda: ts.started)
    got = RS.read_receipt(req)
    assert got["state"] == RS.DONE and got["recorded"] is True and got["exit_code"] == 0
    assert ts.started == ["Morning scan"]
    # A hand-off nobody watches (typed in a terminal) leaves no receipt.
    req = RS.write_request(DAILY, job=None)
    assert ar.poll() == "started"
    _until(_qapp, lambda: not ar.running() and ar.thread is None)
    assert _receipt(req) is None


def test_closing_the_app_is_told_too(ts, app_side, _qapp, monkeypatch):        # noqa: F811
    ar, _win = app_side
    _chain()
    gate = threading.Event()
    _fake_run(monkeypatch, gate)
    req = RS.write_request(DAILY, job="Daily refresh", watch=True)
    ar.poll()
    ar.closing()
    assert _receipt(req) == RS.CLOSED
    ar.stop()
    gate.set()
    _until(_qapp, lambda: ar.thread is None)
    assert _receipt(req) == RS.CLOSED, "the late end changes nothing"


def test_a_stale_or_broken_request_is_declined(ts, app_side):                  # noqa: F811
    ar, _win = app_side
    req = RS.write_request(["scan", "--preset", "x"], job="J", watch=True)
    assert ar.poll() == "invalid" and _receipt(req) == RS.DECLINED
    req = RS.write_request(DAILY, job="J", watch=True)
    d = json.loads(req.read_text("utf-8"))
    d["created"] = (datetime.now() - timedelta(hours=30)).isoformat()
    req.write_text(json.dumps(d), "utf-8")
    assert ar.poll() == "stale" and _receipt(req) == RS.DECLINED


def test_opened_for_a_refresh_it_starts_at_once(ts, app_side, _qapp, monkeypatch):   # noqa: F811
    from trade_scanner_fh.gui import app_refresh
    ar, _win = app_side
    _chain()
    _fake_run(monkeypatch)
    monkeypatch.setattr(app_refresh, "SCHEDULED_POLL_MS", 10)
    req = RS.write_request(DAILY, job="Daily refresh", watch=True)
    ar.start_polling(at_once=True)
    _until(_qapp, lambda: _receipt(req) == RS.DONE)
    ar.stop_polling()


# ── the window ────────────────────────────────────────────────────────────

@pytest.fixture
def window(ts, _qapp, monkeypatch):                          # noqa: F811
    """A real main window, opened the way a scheduled refresh opens it."""
    from trade_scanner_fh.gui import main_window as mw
    started, shots = [], []
    monkeypatch.setattr(mw.MainWindow, "_startup", STARTUP)
    monkeypatch.setattr(mw.MainWindow, "_start_worker",
                        lambda self, w, **k: started.append(type(w).__name__) or w)
    monkeypatch.setattr(mw.QTimer, "singleShot",
                        staticmethod(lambda ms, what: shots.append(what.__name__)))
    made = []

    def make(**kw):
        win = mw.MainWindow(**kw)
        made.append(win)
        return win
    make.started, make.shots, make.mw = started, shots, mw
    yield make
    for win in made:
        ar = win._app_refresh
        ar.stop_polling()
        win._show_timer.stop()
        win._session_ending = True
        win.close()


def test_a_scheduled_window_starts_nothing_of_its_own(window):
    win = window(scheduled=True)
    assert window.started == [], "no launch update, no universe download"
    assert not [s for s in window.shots if "prompt" in s], "no questions"
    assert "_maybe_resync_jobs" in window.shots and "poll" in window.shots
    assert win._app_refresh._timer is not None


def test_a_normal_window_still_does(window):
    window()
    assert window.started and window.started[0] in ("UniverseWorker", "UniverseRefreshWorker")
    assert len([s for s in window.shots if "prompt" in s]) == 2


def test_a_second_start_brings_the_window_forward(window, _qapp):
    from PyQt6.QtCore import Qt
    win = window(scheduled=True)
    win.showMinimized()
    _until(_qapp, win.isMinimized)
    win._show_timer.stop()
    assert app_show.ask(wait_sec=5, tick=lambda: win._show_if_asked()) is True
    assert not win.isMinimized() and win.isVisible()
    assert not (win.windowState() & Qt.WindowState.WindowMinimized)


def test_nobody_answers_the_second_start(ts):                # noqa: F811
    assert app_show.ask(wait_sec=0.3) is False
    assert not app_show.take(), "the request doesn't wait for the next app"


def _running(win, monkeypatch, _qapp):
    gate = threading.Event()
    _fake_run(monkeypatch, gate)
    req = RS.write_request(DAILY, job="Daily refresh", watch=True)
    assert win._app_refresh.poll() == "started"
    return gate, req


@pytest.mark.parametrize("answer", ["keep", "stop"])
def test_closing_during_a_refresh_is_asked_about(window, _qapp, monkeypatch, answer):
    jobs.save_jobs([NIGHTLY])
    win = window(scheduled=True)
    win.show()
    gate, req = _running(win, monkeypatch, _qapp)
    asked = []

    class Box(window.mw.QMessageBox):
        def exec(self):
            asked.append(self.text())
            assert self.escapeButton() is self.defaultButton(), "Esc keeps it running"
            [b for b in self.buttons() if ("Keep" in b.text()) == (answer == "keep")][0].click()
            return 0
    monkeypatch.setattr(window.mw, "QMessageBox", Box)
    closed = win.close()
    assert len(asked) == 1 and "Closing the app stops it" in asked[0]
    if answer == "keep":
        assert not closed and win.isMinimized() and _receipt(req) == RS.RUNNING
        assert not win._app_refresh.thread._run.stop_event.is_set()
        gate.set()
        _until(_qapp, lambda: win._app_refresh.thread is None)
    else:
        gate.set()
        assert closed and _receipt(req) == RS.CLOSED


def test_logging_off_asks_nothing(window, _qapp, monkeypatch):
    jobs.save_jobs([NIGHTLY])
    win = window(scheduled=True)
    gate, req = _running(win, monkeypatch, _qapp)
    monkeypatch.setattr(win, "_close_during_refresh", lambda: pytest.fail("asked"))
    win._session_ending = True
    gate.set()
    assert win.close() and _receipt(req) == RS.CLOSED


# ── main() ────────────────────────────────────────────────────────────────

def test_the_start_options():
    from trade_scanner_fh.gui.main_window import _start_options
    assert _start_options([]) == (False, False)
    assert _start_options(["--scheduled"]) == (True, True)
    assert _start_options(["--scheduled", "--show"]) == (True, False)
    assert _start_options(["--show"]) == (False, False)


@pytest.fixture
def start(ts, _qapp, monkeypatch):                           # noqa: F811
    """`main()` with a window that only says what was done to it."""
    from trade_scanner_fh import startup_passes
    from trade_scanner_fh.gui import main_window as mw
    log = []

    class Win:
        def __init__(self, *, scheduled=False):
            log.append(("window", scheduled))

        def _qsettings(self):
            return type("Q", (), {"value": lambda s, k: b"geo"})()

        def restoreGeometry(self, g):
            log.append("geometry")
            return True

        def __getattr__(self, name):
            return lambda *a: log.append(name)
    monkeypatch.setattr(mw, "MainWindow", Win)
    monkeypatch.setattr(single_instance, "acquire", lambda d: True)
    monkeypatch.setattr(startup_passes, "pre_schema_passes", lambda lg: None)
    monkeypatch.setattr(startup_passes, "post_schema_passes", lambda lg: None)
    monkeypatch.setattr(mw, "check_schema_version", lambda: (mw.SCHEMA_OK, 1, 1))
    monkeypatch.setattr(mw, "_prompt_schema_mismatch", lambda *a: log.append("schema?") or True)
    monkeypatch.setattr(mw, "prompt_finnhub_key_if_missing", lambda: log.append("finnhub?"))
    monkeypatch.setattr(mw, "prompt_zacks_cookies_if_missing", lambda: log.append("zacks?"))
    monkeypatch.setattr(mw, "_wait_out_data_refresh", lambda: log.append("already open") or False)

    class App:
        def __init__(self, argv):
            self.commitDataRequest = type("S", (), {"connect": lambda s, f: None})()

        def setStyleSheet(self, s):
            pass

        def exec(self):
            log.append("loop")
            return 0
    App.instance = staticmethod(lambda: _qapp)
    App.primaryScreen = staticmethod(lambda: None)
    App.processEvents = staticmethod(lambda: None)
    monkeypatch.setattr(mw, "QApplication", App)

    def go(*args):
        monkeypatch.setattr(sys, "argv", ["app", *args])
        with pytest.MonkeyPatch.context() as m:
            m.setattr(mw.sys, "exit", lambda code=0: None)
            mw.main()
        return log
    go.log, go.mw = log, mw
    return go


def test_a_scheduled_start_is_minimized_and_asks_nothing(start):
    log = start("--scheduled")
    assert ("window", True) in log and log[-1] == "loop"
    assert "finnhub?" not in log and "zacks?" not in log
    assert "showMinimized" in log and "show" not in log
    assert log.index("geometry") < log.index("showMinimized"), "placing it could bring it up"


def test_open_the_app_shows_it(start):
    log = start("--scheduled", "--show")
    assert ("window", True) in log and "show" in log and "showMinimized" not in log


def test_an_ordinary_start_is_as_before(start):
    log = start()
    assert ("window", False) in log and "show" in log and "showMinimized" not in log
    assert {"schema?", "finnhub?", "zacks?"} <= set(log)


def test_a_scheduled_start_beside_another_copy_ends_quietly(start, monkeypatch):
    monkeypatch.setattr(single_instance, "acquire", lambda d: False)
    monkeypatch.setattr(app_show, "ask", lambda **k: pytest.fail("nobody clicked anything"))
    assert start("--scheduled") == []


def test_a_second_start_shows_the_open_copy(start, monkeypatch):
    monkeypatch.setattr(single_instance, "acquire", lambda d: False)
    monkeypatch.setattr(app_show, "ask", lambda **k: True)
    assert start() == []
    monkeypatch.setattr(app_show, "ask", lambda **k: False)         # it is no app, or it hangs
    assert start() == ["already open"]


def test_a_store_of_another_version_is_not_opened_by_the_schedule(start, monkeypatch):
    monkeypatch.setattr(start.mw, "check_schema_version", lambda: ("older", 1, 2))
    assert start("--scheduled") == [], "nobody is there to answer the question"
