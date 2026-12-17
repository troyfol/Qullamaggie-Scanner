"""9.6.0: the finished-jobs window (BUG-9.5.0-02).

Owner, 2026-12-17: when the LAST background job ends, one window that stays
until it is closed, with an account of every job and step. It covers
everything since it was last closed; a job that ends while it is open is
added; closing it clears the list; the toasts stay. No test starts a real
window process (the conftest's seal) or reaches Task Scheduler.
"""
from __future__ import annotations

import json
from datetime import datetime, timedelta
from pathlib import Path

import pytest

from trade_scanner_fh import job_progress, job_report as jr, jobs, refresh, refresh_state as RS

from .test_v95_job_chain import DAILY, _chain, _report, _until, app_side, ts  # noqa: F401

T0 = datetime(2026, 12, 16, 23, 58, 1)


def _write_run(job, finished, *, out=None, **rec):
    folder = jobs.runs_dir(job)
    folder.mkdir(parents=True, exist_ok=True)
    stamp = f"{finished:%Y%m%d-%H%M%S}"
    record = {"job": job, "started": (finished - timedelta(hours=2, minutes=33)).isoformat(),
              "finished": finished.isoformat(timespec="seconds"), "seconds": 9261.9,
              "exit_code": 0, "ok": True, "summary": f"{job} done"}
    record.update(rec)
    if out is not None:
        p = folder / f"{stamp}.out.json"
        p.write_text(json.dumps(out), encoding="utf-8")
        record["output"] = str(p)
    (folder / f"{stamp}.json").write_text(json.dumps(record), encoding="utf-8")
    return record


DAILY_OUT = {
    "command": "refresh", "ok": True, "exit_code": 0, "warnings": [], "stopped": False,
    # A refresh's own report has times too: it must not read as a run of its own.
    "started": "2026-12-16T23:59:04", "finished": "2026-12-17T02:32:23",
    "steps": [
        {"name": "universe", "title": "Universe", "status": "ok", "summary": "16,180 tickers",
         "counts": {"tickers": 16180}, "seconds": 0.1},
        {"name": "ohlcv", "title": "OHLCV update", "status": "ok",
         "summary": "14,792 updated, 8 errors", "seconds": 7449.3,
         "counts": {"updated": 14792, "errors": 8,
                    "failed": ["GNT$A", "NTH-W", "FFM", "KRITF", "AREHY", "CALD", "VGTCF", "INVLQ"],
                    "last_bar": {"session": "2026-12-16", "null": 297, "on_session": 13645,
                                 "pct": 2.2}}},
        {"name": "earnings", "title": "Earnings smart refresh", "status": "ok",
         "summary": "87 due; zacks 63 filled, finviz 69 filled", "seconds": 277.9,
         "counts": {"due": 87, "sources": {"zacks": {"filled": 63, "errors": 7},
                                           "finviz": {"filled": 69, "errors": 0}}}},
        {"name": "attributes", "title": "Finviz attributes", "status": "skipped",
         "summary": "not due (weekly)", "counts": {}, "seconds": 0.0},
    ]}


# ── what has been read ──────────────────────────────────────────────────────

def test_unseen_lists_runs_after_the_marker_oldest_first(tmp_parquets):
    _write_run("Morning scan", T0 + timedelta(hours=3))
    _write_run("Daily refresh", T0 + timedelta(hours=2), out=DAILY_OUT)
    got = jr.unseen(now=T0 + timedelta(hours=4))
    assert [e["record"]["job"] for e in got] == ["Daily refresh", "Morning scan"]
    assert got[0]["output"]["steps"][1]["name"] == "ohlcv"
    assert got[1]["output"] is None
    jr.mark_seen(got[0]["finished"])
    assert [e["record"]["job"] for e in jr.unseen()] == ["Morning scan"]
    jr.mark_seen(T0)                                   # never moves back
    assert jr.seen_until() == got[0]["finished"]


def test_with_no_marker_only_the_last_day_is_listed(tmp_parquets):
    _write_run("Old", T0 - timedelta(days=3))
    _write_run("New", T0)
    assert [e["record"]["job"] for e in jr.unseen(now=T0 + timedelta(hours=1))] == ["New"]


def test_a_broken_record_is_passed_over(tmp_parquets):
    _write_run("Good", T0)
    bad = jobs.runs_dir("Bad")
    bad.mkdir(parents=True)
    (bad / "20261216-235801.json").write_text("{not json", encoding="utf-8")
    (bad / "20261217-000000.json").write_text(json.dumps({"job": "Bad"}), encoding="utf-8")
    assert [e["record"]["job"] for e in jr.unseen(now=T0)] == ["Good"]


# ── one run in words ─────────────────────────────────────────────────────────

def _entry(rec, out=None):
    rec = dict({"job": "J", "started": T0.isoformat(), "seconds": 60.0,
                "finished": (T0 + timedelta(minutes=1)).isoformat(), "exit_code": 0, "ok": True,
                "summary": "J done"}, **rec)
    return {"path": "p", "record": rec, "finished": jr._parse(rec["finished"]), "output": out}


def test_a_daily_refresh_reads_step_by_step(tmp_parquets):
    rec = _write_run("Daily refresh", datetime(2026, 12, 17, 2, 32, 23), out=DAILY_OUT,
                     summary="Daily refresh done (2h33m): universe done; OHLCV 14,792 "
                             "updated (8 err). Next: Morning scan.",
                     chain={"started": ["Morning scan"]})
    e = jr.unseen(now=datetime(2026, 12, 17, 7))[0]
    assert jr.state(e) == jr.OK and rec["job"] == "Daily refresh"
    assert jr.when(e) == "Wed 23:59 - Thu 02:32 (2 h 34 min)"
    assert jr.summary(e).endswith("(8 err).")                 # the chain is said below
    lines = jr.details(e)
    assert "✓ OHLCV update: 14,792 updated, 8 errors (2 h 04 min)" in lines
    assert "    newest session 2026-12-16: 297 of 13,645 tickers without prices (2.2%)" in lines
    assert "    failed: GNT$A, NTH-W, FFM, KRITF, AREHY, CALD, VGTCF, INVLQ" in lines
    assert "    zacks: 7 errors" in lines and not any("finviz:" in ln for ln in lines)
    assert "– Finviz attributes: not due (weekly)" in lines
    assert "Started after it: Morning scan." in lines


@pytest.mark.parametrize("rec,out,expect", [
    ({"skipped": True, "ok": False, "exit_code": None}, None, jr.SKIPPED),
    ({"handed_off": True}, None, jr.HANDED),
    ({"opened_app": True}, None, jr.OPENED),
    ({"exit_code": 5, "ok": False}, {"ok": False, "error": "stopped"}, jr.STOPPED),
    ({}, {"stopped": True, "steps": []}, jr.STOPPED),
    ({"exit_code": 1, "ok": False}, {"ok": False, "errors": ["boom"]}, jr.FAILED),
    ({"ok": False}, {"warnings": ["Zacks blocked the run"], "steps": []}, jr.WARNING),
    ({}, {"steps": []}, jr.OK),
])
def test_states(rec, out, expect):
    assert jr.state(_entry(rec, out)) == expect


def test_a_scan_reads_its_periods_and_file():
    out = {"kind": "scan", "periods": [{"label": "1M", "rows": 42, "new": ["A", "B"]},
                                       {"label": "3M", "rows": 1}],
           "store": {"newest_ohlcv_date": "2026-12-16"},
           "errors": [{"symbol": "X", "error": "e"}],
           "outputs": {"results": "C:/r/scan.csv"}}
    lines = jr.details(_entry({}, out))
    assert lines[:3] == ["1M: 42 results, 2 new", "3M: 1 result", "Prices through 2026-12-16."]
    assert "1 ticker could not be scanned." in lines and "Saved: C:/r/scan.csv" in lines


def test_a_validate_lists_no_counts():
    """Found in the 9.6.0 smoke: a validate's periods have no counts and read
    as "1D: 0 results"."""
    out = {"ok": True, "kind": "scan", "valid": True,
           "periods": [{"label": "1D", "start": "2026-12-16", "end": "2026-12-16"}],
           "store": {"newest_ohlcv_date": "2026-12-16"}}
    assert jr.details(_entry({}, out)) == []


def test_a_failure_and_a_handed_off_run():
    failed = jr.details(_entry({"exit_code": 2, "ok": False},
                               {"ok": False, "errors": ["no such preset", "x"]}))
    assert failed == ["✗ no such preset", "✗ x"]
    assert jr.details(_entry({"handed_off": True})) == [
        "Handed to the open app, which ran it; its own entry follows."]
    assert jr.details(_entry({"ran_in": "app"}, {"steps": []}))[0] == "Run by the open app."


def test_heading_and_text():
    good = _entry({})
    bad = _entry({"exit_code": 1, "ok": False}, {"ok": False})
    assert jr.heading([]).startswith("No background job")
    assert jr.heading([good]) == "1 job finished, at Wed 16 Dec 23:59"
    assert jr.heading([good, good]).endswith("; all went well")
    assert jr.heading([good, bad]).endswith("; 1 needs a look")
    assert jr.heading([bad, bad]).endswith("; 2 need a look")
    text = jr.as_text([good, bad])
    assert "✓ J - " in text and "✗ J - " in text and text.endswith("\n")


# ── when it comes up ─────────────────────────────────────────────────────────

@pytest.fixture
def launched(monkeypatch):
    got = []
    monkeypatch.setattr(jobs, "_LAUNCH_REPORT", lambda show: got.append(show) or "ok")
    return got


def test_a_job_on_its_own_brings_it_up(ts, launched):
    jobs.add_job("Daily refresh", DAILY, at="23:58", days="daily")
    ts.payload = _report()
    assert jobs.run_job("Daily refresh") == 0
    assert launched == [False]


def test_only_the_last_job_of_a_chain_brings_it_up(ts, launched):
    _chain("Morning scan")
    ts.payload = _report()
    jobs.run_job("Daily refresh")
    assert ts.started == ["Morning scan"] and launched == []
    ts.payload = {}
    jobs.run_job("Morning scan")
    assert launched == [False]
    assert [e["record"]["job"] for e in jr.unseen()] == ["Daily refresh", "Morning scan"]


def test_a_chain_cut_short_still_ends_with_it(ts, launched):
    _chain("B", "C")
    ts.code, ts.payload = 1, _report(ok=False, exit_code=1)
    jobs.run_job("Daily refresh")
    assert launched == [False]
    assert {e["record"]["job"] for e in jr.unseen()} == {"Daily refresh", "B", "C"}


def test_not_while_another_job_runs(ts, launched, monkeypatch):
    jobs.add_job("Daily refresh", DAILY, at="23:58", days="daily")
    ts.payload = _report()
    monkeypatch.setattr(job_progress, "running", lambda: [{"job": "Backtest"}])
    jobs.run_job("Daily refresh")
    assert launched == []


def test_not_for_a_refresh_handed_to_the_app(ts, launched):
    jobs.add_job("Daily refresh", DAILY, at="23:58", days="daily")
    ts.payload = {"handed_off": True, "ok": True, "exit_code": 0}
    jobs.run_job("Daily refresh")
    assert launched == []


def test_not_when_everything_was_read(ts, launched, monkeypatch):
    monkeypatch.setattr(jr, "unseen", lambda **k: [])
    assert jobs.report_when_last(()) is False and launched == []


def test_a_window_that_fails_to_start_harms_nothing(ts, monkeypatch):
    def boom(show):
        raise OSError("no exe")
    monkeypatch.setattr(jobs, "_LAUNCH_REPORT", boom)
    jobs.add_job("Daily refresh", DAILY, at="23:58", days="daily")
    ts.payload = _report()
    assert jobs.run_job("Daily refresh") == 0
    assert jobs.last_run("Daily refresh")["ok"]


def test_the_real_launch_and_the_exe_switch(monkeypatch):
    calls = []
    monkeypatch.setattr(jobs, "_LAUNCH_REPORT", None)
    monkeypatch.setattr(jobs, "_start_app_exe", lambda args, module: calls.append((args, module)))
    jobs.launch_report_window()
    jobs.launch_report_window(show=True)
    assert calls == [(["--job-report"], "trade_scanner_fh.gui.report_window"),
                     (["--job-report", "--show"], "trade_scanner_fh.gui.report_window")]
    root = Path(__file__).resolve().parents[2]
    assert 'sys.argv[1] == "--job-report"' in (root / "launch_scanner.py").read_text("utf-8-sig")
    spec = (root / "Trade_Scanner_FH.spec").read_text("utf-8")
    assert "'trade_scanner_fh.gui.report_window'" in spec and spec.count("'trade_scanner_fh.job_report'") == 2


# ── a refresh the open app ran for a job ─────────────────────────────────────

def test_the_app_keeps_the_report_and_brings_it_up(ts, app_side, _qapp, monkeypatch, launched):
    ar, _win = app_side
    jobs.add_job("Daily refresh", DAILY, at="23:58", days="daily")
    now = datetime.now().replace(microsecond=0)         # "since it was last closed" is real time
    monkeypatch.setattr(refresh, "run", lambda target, opts, **k: dict(
        DAILY_OUT, target=target, job=k.get("job"), title="Daily refresh", seconds=5,
        started=(now - timedelta(seconds=5)).isoformat(), finished=now.isoformat()))
    RS.write_request(DAILY, job="Daily refresh")
    assert ar.poll() == "started"
    _until(_qapp, lambda: launched)
    rec = jobs.last_run("Daily refresh")
    assert rec["ran_in"] == "app" and Path(rec["output"]).exists()
    e = [x for x in jr.unseen(now=T0) if x["record"].get("ran_in") == "app"][0]
    assert any("newest session 2026-12-16" in ln for ln in jr.details(e))


def test_the_app_leaves_it_to_the_job_that_follows(ts, app_side, _qapp, monkeypatch, launched):
    ar, _win = app_side
    _chain("Morning scan")
    monkeypatch.setattr(refresh, "run",
                        lambda target, opts, **k: _report(target=target, job=k.get("job")))
    RS.write_request(DAILY, job="Daily refresh")
    ar.poll()
    _until(_qapp, lambda: ts.started)
    assert launched == []


# ── the window ───────────────────────────────────────────────────────────────

def _entries(*jobs_):
    return [_entry({"job": j, "finished": (T0 + timedelta(minutes=i)).isoformat()},
                   {"steps": []}) | {"path": f"p{i}"} for i, j in enumerate(jobs_)]


@pytest.fixture
def window(_qapp, tmp_parquets):
    from trade_scanner_fh.gui.report_window import ReportWindow
    made = []

    def make(feed, **kw):
        quits = []
        w = ReportWindow(read=lambda since: list(feed), on_quit=lambda: quits.append(1), **kw)
        w.quits = quits
        made.append(w)
        return w
    yield make
    for w in made:
        w.quitting = True
        w.timer.stop()
        w.deleteLater()


def test_the_window_lists_and_adds(window):
    feed = _entries("Daily refresh")
    w = window(feed)
    assert w.start() is True and w.isVisible()
    assert len(w.cards) == 1 and w.lbl_head.text().startswith("1 job finished")
    feed += _entries("Daily refresh", "Morning scan")[1:]
    assert [e["record"]["job"] for e in w.poll()] == ["Morning scan"]
    assert len(w.cards) == 2 and w.lbl_head.text().startswith("2 jobs finished")
    assert w.poll() == []                                      # nothing twice


def test_closing_marks_it_read(window):
    w = window(_entries("A", "B"))
    w.start()
    w.close()
    assert w.quits == [1]
    assert jr.seen_until() == T0 + timedelta(minutes=1)


def test_logging_off_is_not_reading(window):
    w = window(_entries("A"))
    w.start()
    w.logging_off = True
    w.close()
    assert jr.seen_until() is None


def test_nothing_to_show_ends_it_unless_asked(window):
    w = window([])
    assert w.start() is False and w.quits == [1]
    w2 = window([], asked_for=True)
    assert w2.start() is True and w2.lbl_head.text().startswith("No background job")
    w2.close()
    assert jr.seen_until() is None


def test_a_second_start_asks_the_open_one(window, monkeypatch):
    from trade_scanner_fh import single_instance
    from trade_scanner_fh.gui import report_window as rw
    monkeypatch.setattr(single_instance, "acquire", lambda key: False)
    assert rw.main([]) == 0
    assert (jr.report_dir() / jr.SHOW_FILE).exists(), "it asked the open one"
    w = window(_entries("A"))
    w.start()
    assert not jr.take_show_request(), "the window took the request"
    jr.ask_to_show()
    w.poll()
    assert not jr.take_show_request()


def test_copy(window):
    w = window(_entries("A", "B"))
    w.start()
    text = w.copy()
    from PyQt6.QtWidgets import QApplication
    assert QApplication.clipboard().text() == text and "A - " in text and "B - " in text
