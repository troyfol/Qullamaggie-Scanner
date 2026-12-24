"""9.5.0: what a running background job is doing, and the window that shows it
(owner, 2026-12-13: a progress window that minimises to the tray, for every
schedulable task; it starts in the tray unless someone just clicked "Run in
the background", and its X leaves the job running).

* a run's progress file: steps, count, latest line; alive / finished / died
  (a real second process, killed);
* Stop reaches every stoppable command, and a stopped scan writes nothing;
* every schedulable command reports while it runs, typed commands don't;
* the window: cards, the hold, the tray, X, Stop; it never loads the app;
* "Running now" in the Background jobs tab, `schedule list / progress`.
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
import threading
import time
from pathlib import Path

import pytest

from trade_scanner_fh import cli, config, job_progress as jp, jobs, notify, runspec, single_instance
from .test_v91_jobs_toast import FakeTS
from .test_v94_refresh_engine import world  # noqa: F401  (fixture)
from .test_v9_runspec import store  # noqa: F401  (fixture)

ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture
def quiet(monkeypatch):
    monkeypatch.setattr(notify, "toast", lambda *a, **k: True)
    monkeypatch.setattr(single_instance, "held_elsewhere", lambda d: False)


# ── a run's file ──────────────────────────────────────────────────────────

def test_a_run_is_running_then_finished(tmp_parquets):
    t = jp.start("Evening sweep", ["scan", "--preset", "x"], log_path="a.log")
    (e,) = jp.entries()
    assert e["state"] == jp.RUNNING and e["job"] == "Evening sweep" and e["stoppable"] is True
    assert e["log"] == "a.log" and jp.running() and e["command"] == "scan"
    t.finish(ok=True, summary="42 results")
    t.finish(ok=False, summary="again")                     # the first word stands
    (e,) = jp.entries()
    assert e["state"] == jp.FINISHED and e["ok"] is True and e["summary"] == "42 results"
    assert jp.running() == [] and not single_instance.held_elsewhere(t.path)


def test_the_steps_run_in_order_and_the_passed_over_are_skipped(tmp_parquets):
    t = jp.start("D", ["refresh", "daily"])
    t.plan(["Universe", "OHLCV update", "Yahoo dates", "Earnings"])
    t.begin("Universe")
    t.end("Universe", "ok", "16,180 tickers")
    t.begin("OHLCV update")
    (e,) = jp.entries()
    assert [s["state"] for s in e["steps"]] == ["ok", "running", "pending", "pending"]
    assert jp.step_text(e) == "Step 2 of 4 - OHLCV update"
    t.end("OHLCV update", "warning")
    t.begin("Earnings")                                     # Yahoo dates had nothing to do
    (e,) = jp.entries()
    assert [s["state"] for s in e["steps"]] == ["ok", "warning", "skipped", "running"]
    t.begin("An extra one")                                 # not planned: after the running one
    (e,) = jp.entries()
    assert [s["title"] for s in e["steps"]][-1] == "An extra one"
    t.finish(ok=False)
    assert jp.entries()[0]["steps"][-1]["state"] == "failed"


def test_counts_and_the_time_left(tmp_parquets, monkeypatch):
    monkeypatch.setattr(jp, "WRITE_EVERY_SEC", 0)
    t = jp.start("D", ["refresh", "daily"])
    t.begin("OHLCV update")
    t.count(0, 14772)
    t.count(8200, 14772)
    (e,) = jp.entries()
    assert jp.count_text(e) == "8,200 of 14,772" and jp.percent(e) == 55
    assert jp.describe(e).startswith("OHLCV update 8,200 of 14,772 (started ")
    e["count_t"] = 1000.0
    # 8,200 in 4,100 s = 2 a second; 6,572 left
    assert jp.seconds_left(e, now=5100.0) == pytest.approx(3286)
    assert jp.seconds_left(e, now=1010.0) is None           # too early to say
    t.begin("Split artifacts")                              # a new step has no count yet
    (e,) = jp.entries()
    assert jp.count_text(e) == "" and jp.percent(e) is None and jp.seconds_left(e) is None
    # A restarted count (another total) restarts the rate.
    t.count(5, 10)
    t.count(1, 50)
    assert jp.entries()[0]["count_from"] == 1
    t.finish(ok=True)


def test_counts_are_written_at_most_every_second(tmp_parquets, monkeypatch):
    t = jp.start("D", ["refresh", "daily"])
    writes = []
    real = config.atomic_write_text
    monkeypatch.setattr(config, "atomic_write_text", lambda *a, **k: writes.append(1) or real(*a, **k))
    for i in range(5000):
        t.count(i, 5000)
    assert len(writes) <= 3
    t.begin("next")                                         # a step change is written at once
    assert jp.entries()[0]["step"] == "next"
    t.finish(ok=True)


def test_a_progress_file_never_breaks_the_job(tmp_parquets, monkeypatch):
    def full(*a, **k):
        raise OSError("disk full")
    monkeypatch.setattr(config, "atomic_write_text", full)
    t = jp.start("D", ["scan"])
    t.plan(["a"])
    t.begin("a")
    t.count(1, 2)
    t.count("x", None)
    t.line("hello")
    t.finish(ok=True)
    monkeypatch.setattr(jp, "progress_dir", lambda: (_ for _ in ()).throw(OSError("gone")))
    assert jp.start("D", ["scan"]) is None


def test_a_killed_run_is_lost_not_running(tmp_parquets):
    """A real second process: seen running from here, then killed."""
    code = ("import sys, time; from trade_scanner_fh import job_progress as jp\n"
            "t = jp.start('Killed', ['refresh', 'daily']); t.begin('OHLCV update')\n"
            "print('up', flush=True); time.sleep(60)")
    env = dict(os.environ, TRADE_SCANNER_FH_DATA_DIR=str(config.DATA_DIR))
    p = subprocess.Popen([sys.executable, "-c", code], cwd=ROOT, env=env,
                         stdout=subprocess.PIPE, text=True)
    try:
        assert p.stdout.readline().strip() == "up"
        (e,) = jp.entries()
        assert e["state"] == jp.RUNNING and e["pid"] != os.getpid()
    finally:
        p.kill()
        p.wait(20)
    (e,) = jp.entries()
    assert e["state"] == jp.LOST and jp.running() == []


def test_old_files_are_swept_and_running_ones_never(tmp_parquets):
    done, live = jp.start("Done", ["scan"]), jp.start("Live", ["scan"])
    done.finish(ok=True)
    assert jp.sweep() == 0                                  # just ended: the window shows it
    assert jp.sweep(now=time.time() + jp.KEEP_ENDED_SEC + 5) == 1
    assert [e["job"] for e in jp.entries()] == ["Live"]
    live.finish(ok=True)


# ── stop ──────────────────────────────────────────────────────────────────

def test_stop_reaches_the_run(tmp_parquets, monkeypatch):
    monkeypatch.setattr(jp, "STOP_POLL_SEC", 0)
    t, other = jp.start("A", ["scan"]), jp.start("B", ["scan"])
    assert not t.stop_requested()
    jp.request_stop(next(e for e in jp.entries() if e["job"] == "A"))
    assert t.stop_requested() and not other.stop_requested()      # that run only
    assert next(e for e in jp.entries() if e["job"] == "A")["stopping"] is True
    t.finish(ok=False, stopped=True)
    assert not list(jp.progress_dir().glob("*.stop"))
    other.finish(ok=True)


def test_what_a_stop_keeps():
    note = jp.stop_note({"command": "refresh", "step": "OHLCV update"})
    assert "next refresh picks up the rest" in note
    # The weekly sweeps are stamped when they start: the next daily won't resume them.
    # 10.0.0: a weekly sweep goes on the next night too.
    assert "next refresh" in jp.stop_note({"command": "refresh", "step": "Finviz sweep"})
    assert "no results" in jp.stop_note({"command": "scan"})
    assert "picks up from there" in jp.stop_note({"command": "backtest"})


@pytest.fixture
def results(tmp_path_factory):
    """Outside the data folder (`tmp_path` is the store here)."""
    return tmp_path_factory.mktemp("results")


def _spec(tmp_path, out):
    p = tmp_path / "s.json"
    p.write_text(json.dumps({"spec_version": runspec.SPEC_VERSION,
                             "window": {"timeframes": ["1M", "3M"], "end": "latest"},
                             "output": {"path": str(out)}}), "utf-8")
    return p


def _add(name, argv):
    jobs.save_jobs([*jobs.load_jobs(), jobs.Job(name, argv, "17:30", [0])])


def test_a_scan_job_reports_each_period(store, tmp_path, results, monkeypatch, quiet):
    monkeypatch.setattr(jp, "WRITE_EVERY_SEC", 0)
    out = results / "r.csv"
    _add("S", ["scan", "--spec", str(_spec(tmp_path, out))])
    seen = []
    real = jp.Tracker.count
    monkeypatch.setattr(jp.Tracker, "count", lambda self, d, t, detail=None: (
        real(self, d, t, detail), seen.append((self.data["step"], d, t,
                                               [s["state"] for s in self.data["steps"]])))[0])
    assert jobs.run_job("S") == 0
    assert out.exists()
    assert [s for s, *_ in dict.fromkeys((x[0],) for x in seen)] == ["Scan 1M", "Scan 3M"]
    assert seen[0][3] == ["running", "pending"] and seen[-1][3] == ["ok", "running"]
    assert seen[-1][1] == seen[-1][2] > 0                   # counted to the end
    (e,) = jp.entries()
    assert e["state"] == jp.FINISHED and e["ok"] and e["summary"].startswith("S: ")
    assert jp.current() is None


def test_a_stopped_scan_keeps_the_last_results(store, tmp_path, results, monkeypatch, quiet):
    out = results / "r.csv"
    _add("S", ["scan", "--spec", str(_spec(tmp_path, out))])
    assert jobs.run_job("S") == 0
    before = {p.name: p.read_bytes() for p in out.parent.iterdir()}
    monkeypatch.setattr(jp, "STOP_POLL_SEC", 0)
    from trade_scanner_fh import periods
    real = periods.run_scan

    def stop_after_the_first(*a, **k):
        res = real(*a, **k)
        jp.request_stop(jp.running()[0])
        return res
    monkeypatch.setattr(periods, "run_scan", stop_after_the_first)
    toasts = []
    monkeypatch.setattr(notify, "toast", lambda text, **k: toasts.append((text, k)) or True)
    assert jobs.run_job("S") == runspec.EXIT_STOPPED == 5
    assert {p.name: p.read_bytes() for p in out.parent.iterdir()} == before
    rec = jobs.last_run("S")
    assert rec["exit_code"] == 5 and rec["ok"] is False
    assert "stopped" in rec["summary"] and "no results" in rec["summary"]
    assert toasts[-1][0] == rec["summary"] and "failed" not in rec["summary"]
    assert [e for e in jp.entries() if e.get("stopped")]


def test_a_typed_command_reports_nothing_and_cannot_be_stopped(store, tmp_path, results, monkeypatch):
    seen = {}
    real = runspec.run_spec
    monkeypatch.setattr(runspec, "run_spec", lambda *a, **k: seen.update(k) or real(*a, **k))
    assert cli.main(["scan", "--spec", str(_spec(tmp_path, results / "r.csv")), "--quiet"]) == 0
    assert seen["should_stop"] is None and jp.entries() == []


def test_a_backtest_job_reports_its_scans_and_stops(store, tmp_path, monkeypatch, quiet):
    """`run_backtest` gets the job's progress and stop; the engine's own use of
    them is tested on its own store (test_v9_backtest)."""
    from trade_scanner_fh import backtest
    monkeypatch.setattr(jp, "WRITE_EVERY_SEC", 0)
    monkeypatch.setattr(jp, "STOP_POLL_SEC", 0)
    states = []

    def fake(cfg, *, out_dir=None, say=None, should_stop=None, progress=None):
        progress.plan(["Scans", "Outcomes and statistics"])
        progress.begin("Scans")
        progress(0, 4, "")
        progress(3, 4, "A  2026-01-05")
        say("  [3/4] A")
        states.append(jp.entries()[-1])
        jp.request_stop(jp.running()[0])
        assert should_stop()
        raise backtest.Stopped("stopped after 3 new scan(s); the cache keeps them")
    monkeypatch.setattr(backtest, "run_backtest", fake)
    _add("B", ["backtest", "--config", str(tmp_path / "c.json"), "--quiet"])
    assert jobs.run_job("B") == runspec.EXIT_STOPPED
    e = states[0]
    assert e["step"] == "Scans" and jp.count_text(e) == "3 of 4" and e["detail"] == "A  2026-01-05"
    assert e["line"] == "[3/4] A"                           # --quiet hides it from the log only
    assert "the cache keeps them" in jobs.last_run("B")["summary"]


# ── the refresh engine ────────────────────────────────────────────────────

def test_a_daily_refresh_lists_its_steps(world, monkeypatch):  # noqa: F811
    from trade_scanner_fh import refresh as R
    monkeypatch.setattr(jp, "WRITE_EVERY_SEC", 0)
    t = jp.start("Daily refresh", ["refresh", "daily"])
    planned = []
    real = jp.Tracker.plan
    monkeypatch.setattr(jp.Tracker, "plan", lambda self, titles: (planned.append(list(titles)),
                                                                  real(self, titles))[1])
    with jp.tracking(t):
        rep = R.run("daily")
    assert planned == [[*R.DAILY_STEPS, *R.SWEEP_STEPS]]     # all known from the start
    steps = t.data["steps"]
    assert [s["title"] for s in steps] == [*R.DAILY_STEPS, *R.SWEEP_STEPS]
    # the plan's titles ARE the steps' titles, or the window would list both
    assert [s["title"] for s in rep["steps"]] == [s["title"] for s in steps]
    assert all(s["state"] == "ok" for s in steps)
    t2 = jp.start("No sweeps", ["refresh", "daily", "--no-sweeps"])
    R.run("daily", R.Options(sweeps=False), run_obj=R.Run("daily", R.Options(sweeps=False), tracker=t2))
    assert [s["title"] for s in t2.data["steps"]] == list(R.DAILY_STEPS)
    assert next(s for s in t2.data["steps"] if s["title"] == "Yahoo dates")["state"] == "skipped"
    t.finish(ok=True)
    t2.finish(ok=True)


def test_stop_in_the_window_stops_a_refresh(world, monkeypatch):  # noqa: F811
    from trade_scanner_fh import refresh as R, yahoo_fill
    monkeypatch.setattr(jp, "STOP_POLL_SEC", 0)
    t = jp.start("Daily refresh", ["refresh", "daily"])

    def stop_now(*a, **k):
        jp.request_stop(jp.running()[0])
        return 1, 0
    monkeypatch.setattr(yahoo_fill, "targeted_fill_yahoo", stop_now)
    with jp.tracking(t):
        rep = R.run("daily")
    assert rep["stopped"] is True
    assert [s["status"] for s in rep["steps"] if s["name"] in ("earnings", "attributes")] \
        == ["stopped"] * 2
    t.finish(ok=True, stopped=True)


def test_two_sources_at_once_count_as_one(tmp_parquets, monkeypatch):
    from trade_scanner_fh import refresh as R, refresh_state as RS
    monkeypatch.setattr(R, "STATUS_EVERY_SEC", 0)
    t = jp.start("D", ["refresh", "earnings"])
    r = R.Run("earnings", R.Options(), tracker=t)
    r.parts({"finviz": 300, "zacks": 300})
    fin, zac = r.part_progress("finviz"), r.part_progress("zacks")
    fin(120, 300)
    zac(45, 300)
    assert (t.data["done"], t.data["total"]) == (165, 600)
    assert t.data["detail"] == "finviz 120 of 300, zacks 45 of 300"
    assert (RS.read_status()["done"], RS.read_status()["total"]) == (165, 600)
    r.part_done("zacks")                                    # blocked: it counts no further
    fin(121, 300)
    assert t.data["done"] == 421
    r.parts({})
    r.part_progress("finviz")(5, 9)                         # a single source: its own count
    assert (t.data["done"], t.data["total"], t.data["detail"]) == (5, 9, "")
    t.finish(ok=True)


def test_the_price_update_counts_every_second(monkeypatch, tmp_parquets):
    from trade_scanner_fh import ohlcv_update as OU
    from trade_scanner_fh.data_engine import ScrapeResult
    assert OU.PROGRESS_EVERY_SEC <= 2
    clock = {"t": 0.0}
    monkeypatch.setattr(OU.time, "monotonic", lambda: clock["t"])
    syms = [f"T{i}" for i in range(50)]

    def many(batch, progress_cb=None, **k):
        out = []
        for s in batch:
            clock["t"] += 0.5                               # two tickers a second
            res = ScrapeResult(symbol=s, status="ok")
            progress_cb(res)
            out.append(res)
        return out
    monkeypatch.setattr(OU, "download_many", many)
    counts, lines = [], []
    u = OU.OhlcvUpdate(syms, on_progress=lambda d, t: counts.append((d, t)), on_log=lines.append,
                       force_days_back=5)
    u.run()
    assert len(counts) >= 20 and counts[-1] == (50, 50), (counts, lines)
    assert sum("OHLCV update: " in ln and "/50" in ln for ln in lines) == 1   # the log: as before


# ── bringing up the window ────────────────────────────────────────────────

def _payload(argv):
    print(json.dumps({"ok": True, "exit_code": 0}))
    return 0


def test_a_short_job_never_brings_up_the_window(tmp_parquets, monkeypatch, quiet):
    shown = []
    monkeypatch.setattr(jobs, "_LAUNCH_VIEW", lambda show: shown.append(show))
    monkeypatch.setattr(cli, "main", _payload)
    _add("V", ["validate", "--spec", "x.json"])
    assert jobs.run_job("V") == 0
    assert shown == [] and jobs.VIEW_DELAY_SEC >= 2


def test_a_long_one_starts_it_in_the_tray_and_a_click_on_screen(tmp_parquets, monkeypatch, quiet):
    shown, up = [], threading.Event()
    monkeypatch.setattr(jobs, "_LAUNCH_VIEW", lambda show: (shown.append(show), up.set()))
    monkeypatch.setattr(jobs, "VIEW_DELAY_SEC", 0.05)
    monkeypatch.setattr(cli, "main", lambda argv: up.wait(5) and _payload(argv))
    _add("Daily refresh", ["refresh", "daily"])
    assert jobs.run_job("Daily refresh") == 0
    assert shown == [False]                                 # nobody answered: the tray
    up.clear()
    monkeypatch.setattr(jobs, "VIEW_DELAY_SEC", 60)
    monkeypatch.setattr(jobs, "_ASK", lambda job, s: "clicked")
    assert jobs.run_job("Daily refresh") == 0
    assert shown == [False, True]                           # at once, and on screen


def test_a_window_that_will_not_start_does_not_matter(tmp_parquets, monkeypatch, quiet):
    tried = threading.Event()

    def boom(show):
        tried.set()
        raise OSError("no")
    monkeypatch.setattr(jobs, "_LAUNCH_VIEW", boom)
    monkeypatch.setattr(jobs, "VIEW_DELAY_SEC", 0)
    logged = threading.Event()
    monkeypatch.setattr(jobs.log, "warning", lambda msg, *a: logged.set() if "window" in msg else None)
    monkeypatch.setattr(cli, "main", lambda argv: tried.wait(5) and _payload(argv))
    _add("V", ["validate", "--spec", "x.json"])
    assert jobs.run_job("V") == 0
    assert logged.wait(5)                                    # said in the log, nothing more


def test_the_window_is_its_own_process(monkeypatch, tmp_parquets):
    calls = []
    monkeypatch.setattr(jobs, "_LAUNCH_VIEW", None)
    monkeypatch.setattr(jobs.subprocess, "Popen", lambda cmd, **kw: calls.append((cmd, kw)))
    jobs.launch_progress_window(show=False)
    jobs.launch_progress_window(show=True)
    assert calls[0][0][-4:] == ["-m", "trade_scanner_fh.gui.progress_window", "--job-progress", "--tray"]
    assert calls[1][0][-1] == "--show"
    assert calls[0][1]["creationflags"] & jobs.DETACHED_PROCESS
    assert calls[0][1]["env"]["TRADE_SCANNER_FH_DATA_DIR"] == str(Path(config.DATA_DIR).resolve())
    monkeypatch.setattr(jobs.sys, "frozen", True, raising=False)
    jobs.launch_progress_window(show=False)
    assert Path(calls[-1][0][0]).name == jobs.APP_EXE and calls[-1][0][1:] == ["--job-progress", "--tray"]
    assert 'sys.argv[1] == "--job-progress"' in (ROOT / "launch_scanner.py").read_text("utf-8-sig")


def test_the_small_windows_do_not_load_the_app():
    code = ("import sys; import trade_scanner_fh.gui.progress_window, trade_scanner_fh.gui.start_prompt\n"
            "bad = [m for m in ('pandas', 'trade_scanner_fh.gui.main_window', 'yfinance') if m in sys.modules]\n"
            "print(bad); from trade_scanner_fh.gui import main; print(main.__module__)")
    out = subprocess.run([sys.executable, "-c", code], cwd=ROOT, capture_output=True, text=True,
                         env=dict(os.environ, QT_QPA_PLATFORM="offscreen"), timeout=120)
    assert out.stdout.split("\n")[:2] == ["[]", "trade_scanner_fh.gui.main_window"], out.stderr[-800:]


def test_the_countdown_and_a_click_are_told_apart(_qapp, monkeypatch):
    from PyQt6.QtCore import QTimer
    from trade_scanner_fh.gui import start_prompt as sp
    real = sp.build
    boxes = []
    monkeypatch.setattr(sp, "build", lambda n, s, after=(): boxes.append(real(n, s, after)) or boxes[-1])
    for pick, want in ((1, sp.CLICKED), (2, sp.APP)):
        QTimer.singleShot(50, lambda i=pick: boxes[-1][i].click())
        assert sp.ask("D", seconds=60) == want
    QTimer.singleShot(50, lambda: boxes[-1][0].cancel_run_button.click())
    assert sp.ask("D", seconds=60) == sp.CANCEL             # 9.7.0
    QTimer.singleShot(50, lambda: boxes[-1][0].close())     # the window's own X
    assert sp.ask("D", seconds=60) == sp.CLICKED
    assert sp.ask("D", seconds=1) == sp.BACKGROUND          # counted down by itself


# ── the window ────────────────────────────────────────────────────────────

class Tray:
    """QSystemTrayIcon, as far as the window uses it."""

    def __init__(self):
        self.tip, self.messages, self.visible = "", [], True

    def setToolTip(self, t):
        self.tip = t

    def showMessage(self, *a):
        self.messages.append(a)

    def show(self):
        self.visible = True

    def hide(self):
        self.visible = False


@pytest.fixture
def win(_qapp, tmp_parquets, monkeypatch):
    from trade_scanner_fh.gui import progress_window as pw
    monkeypatch.setattr(jp, "WRITE_EVERY_SEC", 0)
    made = []

    def make(*, asked_for=False, tray=True):
        clock = {"t": time.time()}
        ended = []
        w = pw.ProgressWindow(asked_for=asked_for, clock=lambda: clock["t"],
                              on_quit=lambda: ended.append(1), tray=False)
        from PyQt6.QtWidgets import QMenu
        w.menu = QMenu()
        w.tray = Tray() if tray else None
        w.clock, w.ended = clock, ended
        made.append(w)
        return w
    yield make
    for w in made:
        w.quitting = True
        w.close()


def test_a_card_per_job(win):
    a = jp.start("Daily refresh", ["refresh", "daily"], log_path=__file__)
    a.plan(["Universe", "OHLCV update", "Split artifacts"])
    a.begin("OHLCV update")
    a.count(8200, 14772)
    a.line("OHLCV update: 8200/14772 (8200 ok, 0 err)")
    b = jp.start("Check", ["validate", "--spec", "x"])
    w = win()
    w.poll()
    assert sorted(c.entry["job"] for c in w.cards.values()) == ["Check", "Daily refresh"]
    ca, cb = w.cards[a.id], w.cards[b.id]
    assert ca.lbl_step.text() == "Step 2 of 3 - OHLCV update" and ca.bar.value() == 55
    assert ca.lbl_count.text() == "8,200 of 14,772 (55%)"
    assert "Split" in ca.lbl_steps.text() and ca.lbl_line.toolTip().startswith("OHLCV update: 8200")
    assert not ca.btn_stop.isHidden() and ca.btn_stop.isEnabled() and not ca.btn_log.isHidden()
    assert cb.btn_stop.isHidden() and cb.bar.maximum() == 0     # can't be stopped; no count: busy
    assert "Daily refresh: OHLCV update 55%" in w.tray.tip and "Check" in w.tray.tip
    a.finish(ok=True)
    b.finish(ok=True)


def test_a_result_stays_a_moment_then_the_window_closes_itself(win):
    from trade_scanner_fh.gui import progress_window as pw
    a, b = jp.start("A", ["scan"]), jp.start("B", ["scan"])
    w = win()
    w.poll()
    a.finish(ok=True, summary="A: 42 results")
    w.poll()
    assert w.cards[a.id].lbl_step.text() == "A: 42 results" and w.cards[a.id].btn_stop.isHidden()
    w.clock["t"] += pw.HOLD_SEC + 1
    w.poll()
    assert list(w.cards) == [b.id] and not w.ended          # B still runs
    b.finish(ok=False, summary="B failed")
    w.poll()
    assert w.cards[b.id].lbl_step.text() == "B failed" and w.cards[b.id].bar.value() == 0
    w.clock["t"] += pw.HOLD_SEC + 1
    for _ in range(pw.EMPTY_LOOKS - 1):                     # 10.0.1: not at the first empty look
        w.poll()
        assert not w.ended and list(w.cards) == [b.id]
    w.poll()
    assert w.ended == [1] and w.tray.visible is False


def test_yesterdays_jobs_are_not_paraded(win):
    a = jp.start("Old", ["scan"])
    a.finish(ok=True, summary="old")
    w = win(asked_for=True)
    w.clock["t"] += 300
    w.poll()
    assert w.cards == {} and not w.ended and not w.lbl_empty.isHidden()   # opened by a person
    t = win()                                                # started by a job already gone
    t.clock["t"] += 300
    t.poll()
    assert t.ended == [1]


def test_a_dead_run_says_so(win, monkeypatch):
    a = jp.start("A", ["scan"])
    w = win()
    w.poll()
    single_instance.release(a.path)                          # its process is gone
    w.poll()
    assert "without finishing" in w.cards[a.id].lbl_step.text() and w.live() == []


def test_x_and_minimise_hide_it_and_leave_the_job_alone(win, _qapp):
    from PyQt6.QtCore import Qt
    a = jp.start("A", ["scan"])
    w = win()
    w.poll()
    w.bring_up(activate=False)
    assert w.isVisible() and w.testAttribute(Qt.WidgetAttribute.WA_ShowWithoutActivating)
    w.close()
    assert not w.isVisible() and not w.ended and not w.quitting
    assert len(w.tray.messages) == 1 and not list(jp.progress_dir().glob("*.stop"))
    w._on_tray(_trigger())
    assert w.isVisible()
    w.showMinimized()
    _qapp.processEvents()
    _qapp.processEvents()
    assert not w.isVisible() and len(w.tray.messages) == 1   # told once
    assert jp.running()
    a.finish(ok=True)


def _trigger():
    from PyQt6.QtWidgets import QSystemTrayIcon
    return QSystemTrayIcon.ActivationReason.Trigger


def test_x_ends_the_window_when_nothing_runs_or_there_is_no_tray(win):
    w = win(asked_for=True)
    w.poll()
    w.bring_up(activate=True)
    w.close()
    assert w.ended == [1]
    a = jp.start("A", ["scan"])
    w2 = win(tray=False)
    w2.poll()
    w2.bring_up(activate=True)
    w2.close()
    assert w2.ended == [1] and jp.running()                  # the window goes, the job stays
    a.finish(ok=True)


def test_only_stop_ends_a_job_and_it_asks_first(win, monkeypatch):
    from trade_scanner_fh.gui import progress_window as pw
    monkeypatch.setattr(jp, "STOP_POLL_SEC", 0)
    a = jp.start("Daily refresh", ["refresh", "daily"])
    a.begin("Finviz attributes")
    w = win()
    w.poll()
    asked = []
    answer = {"v": pw.QMessageBox.StandardButton.No}
    monkeypatch.setattr(pw.QMessageBox, "question",
                        staticmethod(lambda *x: asked.append(x) or answer["v"]))
    w.cards[a.id].btn_stop.click()
    assert not a.stop_requested() and "next refresh" in asked[0][2]
    assert asked[0][4] == pw.QMessageBox.StandardButton.No   # Enter keeps it running
    answer["v"] = pw.QMessageBox.StandardButton.Yes
    w.cards[a.id].btn_stop.click()
    assert not w.cards[a.id].btn_stop.isEnabled() and a.stop_requested()
    w.poll()
    assert "Stopping" in w.cards[a.id].lbl_step.text()
    w._fill_menu()
    assert [x.text() for x in w.menu.actions() if x.text()] == [
        "Show progress", "Stop Daily refresh…", "Remove this icon (jobs keep running)"]
    a.finish(ok=True, stopped=True)
    a2 = jp.start("B", ["scan"])
    w.poll()
    a2.finish(ok=True)                                       # it ends while the question is up
    assert w.ask_stop(a2.id) is False and not list(jp.progress_dir().glob("*.stop"))


def test_a_second_window_only_shows_the_first(win, monkeypatch, _qapp):
    from trade_scanner_fh.gui import progress_window as pw
    a = jp.start("A", ["scan"])
    w = win()
    w.poll()
    monkeypatch.setattr(single_instance, "acquire", lambda p: False)
    assert pw.main(["--job-progress", "--tray"]) == 0
    w.poll()
    assert not w.isVisible()
    assert pw.main(["--job-progress", "--show"]) == 0
    w.poll()
    assert w.isVisible() and not jp.take_show_request()
    a.finish(ok=True)


# ── the app and the command line ──────────────────────────────────────────

def test_running_now_in_the_jobs_tab(tmp_parquets, monkeypatch, _qapp):
    from trade_scanner_fh.gui.jobs_tab import BackgroundJobsTab
    monkeypatch.setattr(jobs, "_BACKEND", FakeTS())
    monkeypatch.setattr(jp, "WRITE_EVERY_SEC", 0)
    _add("Evening", ["scan", "--preset", "x"])
    _add("Other", ["scan", "--preset", "y"])
    t = jp.start("Evening", ["scan"])
    t.begin("Scan 1M")
    t.count(10, 40)
    tab = BackgroundJobsTab()
    assert tab.table.item(0, 6).text().startswith("Running now: Scan 1M 10 of 40")
    assert tab.table.item(1, 6).text() == "not run yet"
    t.count(30, 40)
    tab._poll_running()
    assert "30 of 40" in tab.table.item(0, 6).text()
    launched = []
    monkeypatch.setattr(jobs, "_LAUNCH_VIEW", lambda show: launched.append(show))
    tab._on_progress()
    assert launched == [True]
    t.finish(ok=True)
    tab._poll_running()                                      # it ended: the record shows again
    assert tab.table.item(0, 6).text() == "not run yet"
    tab._on_progress()
    assert launched == [True] and "No background job" in tab.status.text()


def test_the_jobs_tab_polls_only_on_screen(tmp_parquets, monkeypatch, _qapp):
    from trade_scanner_fh.gui.jobs_tab import BackgroundJobsTab
    monkeypatch.setattr(jobs, "_BACKEND", FakeTS())
    tab = BackgroundJobsTab()
    assert not tab._timer.isActive()
    tab.show()
    assert tab._timer.isActive()
    tab.hide()
    assert not tab._timer.isActive()


def test_schedule_list_and_progress_say_what_runs(tmp_parquets, monkeypatch, capsys):
    monkeypatch.setattr(jobs, "_BACKEND", FakeTS())
    launched = []
    monkeypatch.setattr(jobs, "_LAUNCH_VIEW", lambda show: launched.append(show))
    _add("Evening", ["scan", "--preset", "x"])
    assert cli.main(["schedule", "progress"]) == 0
    cap = capsys.readouterr()
    assert "no background job is running" in cap.err and json.loads(cap.out)["running"] == []
    t = jp.start("Evening", ["scan"])
    t.begin("Scan 1M")
    assert cli.main(["schedule", "progress", "--window"]) == 0
    cap = capsys.readouterr()
    assert "Evening: Scan 1M" in cap.err and launched == [True]
    assert json.loads(cap.out)["running"][0]["job"] == "Evening"
    cli.main(["schedule", "list"])
    assert "RUNNING NOW: Scan 1M" in capsys.readouterr().err
    t.finish(ok=True)


def test_a_refresh_handed_to_the_app_shows_as_running(world, monkeypatch, _qapp):  # noqa: F811
    from trade_scanner_fh import refresh as R
    from trade_scanner_fh.gui.app_refresh import RefreshThread
    th = RefreshThread("splits", R.Options(), job="Daily refresh")
    (e,) = jp.running()
    assert e["ran_in"] == "app" and e["job"] == "Daily refresh"
    th.run()                                                 # on this thread
    (e,) = jp.entries()
    assert e["state"] == jp.FINISHED and "Daily" not in (e["summary"] or "x")
    assert RefreshThread("splits", R.Options()).tracker is None      # the Command tab's own


def test_the_apps_message_can_show_the_progress(tmp_parquets, monkeypatch, _qapp):
    from trade_scanner_fh import refresh_state as RS
    from trade_scanner_fh.gui import main_window as mw
    from .test_v94_app_refresh import _FakeBox

    class Box(_FakeBox):
        ButtonRole = type("R", (), {"AcceptRole": 0, "RejectRole": 1, "ActionRole": 2})
        made: list = []

        def __init__(self, *a):
            super().__init__(*a)
            Box.made.append(self)

        def clickedButton(self):
            return next((b for b in self.buttons if b == "Show its progress"), self.buttons[-1])
    monkeypatch.setattr(mw, "QMessageBox", Box)
    monkeypatch.setattr(RS, "running_status", lambda: {"title": "Daily refresh",
                                                       "step": "Estimate revisions"})
    launched = []
    monkeypatch.setattr(jobs, "_LAUNCH_VIEW", lambda show: launched.append(show))
    assert mw._wait_out_data_refresh() is False              # a typed refresh: no window to show
    assert "Show its progress" not in Box.made[-1].buttons and launched == []
    assert "next refresh" in Box.made[-1].text
    t = jp.start("Daily refresh", ["refresh", "daily"])
    assert mw._wait_out_data_refresh() is False
    assert launched == [True] and not RS.stop_requested()
    t.finish(ok=True)
