"""9.4.0: `Trade_Scanner_CLI refresh` and scheduled refreshes.

The command holds the store's one-copy guard; while the app is open it hands
the refresh to the app (a request file the app picks up) instead of failing.
`schedule daily-refresh` is the shortcut for the app's launch sequence on a
timetable, with plain-words warnings for a price update at a bad time.
"""
from __future__ import annotations

import contextlib
import json
from datetime import datetime
from zoneinfo import ZoneInfo

import pytest

from trade_scanner_fh import cli, config, jobs, notify, refresh, refresh_state as RS
from trade_scanner_fh import single_instance

from .test_v91_jobs_toast import FakeTS

NY = ZoneInfo("America/New_York")


@pytest.fixture
def store(tmp_parquets):
    return tmp_parquets


def _run(capsys, *argv):
    code = cli.main(list(argv))
    out = capsys.readouterr()
    return code, (json.loads(out.out) if out.out.strip() else None), out.err


def _guard(monkeypatch, ok: bool):
    @contextlib.contextmanager
    def hold(_d):
        yield ok
    monkeypatch.setattr(single_instance, "hold", hold)


def test_status_and_stop_when_nothing_runs(store, capsys):
    code, js, err = _run(capsys, "refresh", "status")
    assert code == 0 and js["running"] is False and "no refresh" in err
    code, js, _ = _run(capsys, "refresh", "stop")
    assert code == 0 and js["stop_requested"] is False and not RS.stop_requested()


def test_stop_asks_a_running_refresh(store, capsys, monkeypatch):
    RS.write_status(target="daily", title="Daily refresh", step="OHLCV update",
                    done=10, total=100, started="2026-12-11T17:30:00")
    monkeypatch.setattr(single_instance, "held_elsewhere", lambda d: True)
    code, js, err = _run(capsys, "refresh", "status")
    assert js["running"] is True and "OHLCV update 10 of 100" in err
    code, js, err = _run(capsys, "refresh", "stop")
    assert js["stop_requested"] is True and RS.stop_requested()


@pytest.mark.parametrize("argv,bit", [
    (["refresh", "zacks", "--mode", "stale"], "--mode stale"),
    (["refresh", "daily", "--deep", "5"], "--deep is for"),
    (["refresh", "ohlcv", "--deep", "5", "--missing-only"], "pick one"),
    (["refresh", "ohlcv", "--deep", "0"], "1 to 400"),
    (["refresh", "nasdaq", "--tickers", "AAPL"], "--tickers is for"),
    (["refresh", "ohlcv", "--no-overwrite"], "goes with --deep"),
    (["refresh", "universe", "--no-sweeps"], "for `refresh daily`"),
])
def test_invalid_combinations(store, capsys, argv, bit):
    code, js, err = _run(capsys, *argv)
    assert code == 2 and bit in err


def test_the_app_open_hands_the_refresh_over(store, capsys, monkeypatch):
    _guard(monkeypatch, False)
    monkeypatch.setattr(RS, "running_status", lambda: None)
    called = []
    monkeypatch.setattr(refresh, "run", lambda *a, **k: called.append(a))
    code, js, err = _run(capsys, "refresh", "ohlcv", "--deep", "5", "--no-overwrite")
    assert code == 0 and js["handed_off"] is True and not called
    req = RS.take_request(RS.pending_requests()[0])
    assert req["argv"] == ["refresh", "ohlcv", "--no-overwrite", "--deep", "5"]
    assert "handed to it" in err


def test_no_handoff_refuses_and_a_running_refresh_refuses(store, capsys, monkeypatch):
    _guard(monkeypatch, False)
    monkeypatch.setattr(RS, "running_status", lambda: None)
    code, js, err = _run(capsys, "refresh", "daily", "--no-handoff")
    assert code == 3 and not RS.pending_requests()
    monkeypatch.setattr(RS, "running_status", lambda: {"title": "Daily refresh", "step": "Nasdaq"})
    code, js, err = _run(capsys, "refresh", "daily")
    assert code == 3 and "already running" in err and not RS.pending_requests()


def test_a_run_emits_its_report_and_exit_code(store, capsys, monkeypatch):
    _guard(monkeypatch, True)
    seen = {}

    def fake_run(target, opts, *, job=None, **k):
        seen.update(target=target, opts=opts, job=job)
        return {"command": "refresh", "target": target, "title": "Daily refresh", "ok": False,
                "exit_code": 1, "steps": [], "warnings": [], "seconds": 3}
    monkeypatch.setattr(refresh, "run", fake_run)
    monkeypatch.setattr(config, "ensure_dirs", lambda: None)
    code, js, err = _run(capsys, "refresh", "daily", "--no-sweeps", "--allow-bulk")
    assert code == 1 and js["exit_code"] == 1
    assert seen["target"] == "daily" and seen["opts"].sweeps is False and seen["opts"].allow_bulk


def test_tickers_are_parsed(store, capsys, monkeypatch):
    _guard(monkeypatch, True)
    seen = {}
    monkeypatch.setattr(refresh, "run", lambda t, o, **k: seen.update(o=o) or
                        {"ok": True, "exit_code": 0, "steps": [], "title": "x"})
    monkeypatch.setattr(config, "ensure_dirs", lambda: None)
    _run(capsys, "refresh", "finviz", "--tickers", "aapl, msft brk.b")
    assert seen["o"].tickers == ("AAPL", "MSFT", "BRK.B")


# ── scheduling ────────────────────────────────────────────────────────────

@pytest.fixture
def ts(store, monkeypatch):
    fake = FakeTS()
    monkeypatch.setattr(jobs, "_BACKEND", fake)
    return fake


def test_refresh_is_schedulable_in_its_canonical_form(ts):
    assert jobs.normalize_argv(["refresh", "daily", "--quiet", "--no-sweeps"], name="x") == \
        ["refresh", "daily", "--no-sweeps", "--quiet"]
    assert jobs.normalize_argv(["refresh", "finviz", "--mode", "gap"], name="x") == \
        ["refresh", "finviz", "--mode", "gap"]
    for bad, msg in ((["refresh", "stop"], "can't be scheduled"),
                     (["refresh", "zacks", "--mode", "stale"], "--mode stale")):
        with pytest.raises(jobs.JobError, match=msg):
            jobs.normalize_argv(bad, name="x")


@pytest.mark.parametrize("at,expect", [
    ("15:00", "before 17:00"), ("20:30", "null"), ("17:05", None), ("21:45", None),
    ("06:00", None),
])
def test_timing_warnings(at, expect):
    now = datetime(2026, 12, 14, 12, 0, tzinfo=NY)            # a Monday, New York
    w = jobs.timing_warnings(at, [0, 1, 2, 3, 4], ["refresh", "daily"], now=now)
    expect = "no prices" if expect == "null" else expect        # 10.0.0: reworded
    assert (expect is None and w == []) or (expect and any(expect in x for x in w))


def test_timing_warnings_only_for_price_updates_on_weekdays():
    now = datetime(2026, 12, 14, 12, 0, tzinfo=NY)
    assert jobs.timing_warnings("15:00", [5, 6], ["refresh", "daily"], now=now) == []
    assert jobs.timing_warnings("15:00", [0], ["refresh", "earnings"], now=now) == []
    assert jobs.timing_warnings("15:00", [0], ["scan", "--preset", "x"], now=now) == []


def test_the_daily_refresh_shortcut(ts, capsys):
    code, js, err = _run(capsys, "schedule", "daily-refresh", "--at", "17:05", "--no-sweeps")
    assert code == 0
    job = js["job"]
    assert job["name"] == "Daily refresh" and job["argv"] == ["refresh", "daily", "--no-sweeps"]
    assert job["days"] == [0, 1, 2, 3, 4] and job["time"] == "17:05"
    assert "about 2 hours" in err
    assert len(ts.tasks) == 1
    # Again without --replace: refused; with it: changed.
    code, js, err = _run(capsys, "schedule", "daily-refresh", "--at", "18:00")
    assert code == 2 and "already exists" in err
    code, js, err = _run(capsys, "schedule", "daily-refresh", "--at", "18:00", "--replace",
                         "--days", "daily")
    assert code == 0 and js["job"]["days"] == list(range(7)) and len(ts.tasks) == 1


def test_schedule_add_reports_timing_warnings(ts, capsys, monkeypatch):
    monkeypatch.setattr(jobs, "timing_warnings", lambda at, days, argv, **k: ["too early"])
    code, js, err = _run(capsys, "schedule", "add", "Px", "--at", "10:00", "refresh", "ohlcv")
    assert code == 0 and js["warnings"] == ["too early"] and "note: too early" in err


# ── toasts and the job record ─────────────────────────────────────────────

REPORT = {"command": "refresh", "target": "daily", "title": "Daily refresh", "ok": True,
          "exit_code": 0, "stopped": False, "seconds": 7500, "warnings": [],
          "steps": [
              {"name": "passes", "title": "Store passes", "status": "ok", "summary": "x", "counts": {}},
              {"name": "ohlcv", "title": "OHLCV update", "status": "ok", "summary": "",
               "counts": {"updated": 14776, "errors": 12}},
              {"name": "nasdaq", "title": "Nasdaq calendar", "status": "skipped",
               "summary": "already done today", "counts": {}},
              {"name": "earnings", "title": "Earnings smart refresh", "status": "ok", "summary": "",
               "counts": {"due": 52, "sources": {"finviz": {"filled": 30}, "zacks": {"filled": 11}}}},
          ]}


def test_the_toast_text_is_short_and_says_what_happened():
    text, warn = notify.summary_for("refresh", "Daily refresh", REPORT, 0)
    assert warn is False
    assert text.startswith("Daily refresh done (2h05m): OHLCV 14,776 updated (12 err)")
    assert "earnings 52 due, 41 filled" in text and "calendar" not in text
    assert len(text) < notify.INFO_CHARS
    bad = dict(REPORT, warnings=["Zacks blocked"])
    assert notify.summary_for("refresh", "x", bad, 0)[1] is True
    failed = dict(REPORT, ok=False, exit_code=1)
    t2, w2 = notify.summary_for("refresh", "x", failed, 1)
    assert w2 is True and "finished with errors" in t2


def test_a_handed_off_job_shows_no_toast_of_its_own(store, ts, monkeypatch):
    jobs.add_job("Daily refresh", ["refresh", "daily"], at="17:05", days="mon-fri")
    shown = []
    monkeypatch.setattr(notify, "toast", lambda text, **k: shown.append(text) or True)
    monkeypatch.setattr(cli, "main", lambda argv: print(json.dumps(
        {"command": "refresh", "ok": True, "exit_code": 0, "handed_off": True,
         "title": "Daily refresh"})) or 0)
    assert jobs.run_job("Daily refresh") == 0
    assert shown == []
    rec = jobs.last_run("Daily refresh")
    assert rec["ok"] is True and "app is open" in rec["summary"]
