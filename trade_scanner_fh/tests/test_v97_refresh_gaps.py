"""9.7.0: the scheduled refresh stops when Nasdaq is silent, can be cancelled at
its start, and reports what the app's own refresh would.

* BUG-9.6.0-01: on 2026-12-18 the Nasdaq sweep failed 129 days one by one, 2 h.
* An audit of the scheduled refresh against the app's: its failure reports were
  never written; an update that gave up or crashed was stamped as done; a
  throttled weekly sweep read as done; one ticker's error "failed" the
  estimate-revisions sweep.
* "Cancel this run" in the start window (owner, 2026-12-19).

The empty newest bars (BUG-9.6.0-02) are in test_v97_empty_bars.py.
"""
from __future__ import annotations

from datetime import date, timedelta
from types import SimpleNamespace

import pandas as pd
import pytest

from trade_scanner_fh import jobs, nasdaq_fill, notify
from trade_scanner_fh import job_report as jr
from trade_scanner_fh import ohlcv_update as OU
from trade_scanner_fh import refresh as R
from trade_scanner_fh import refresh_state as RS
from trade_scanner_fh.data_engine import ScrapeResult

from .test_v94_refresh_engine import FakeUpdate, _steps, world  # noqa: F401  (fixture)
from .test_v95_job_chain import ts  # noqa: F401  (fixture)
from .test_v97_empty_bars import SYMS, night  # noqa: F401  (fixture)


# ======================================================================
# An update that didn't finish isn't done
# ======================================================================

def test_a_rate_limited_update_says_so(night, monkeypatch):
    monkeypatch.setattr(OU, "download_many", lambda batch, progress_cb=None, **k: [
        ScrapeResult(symbol=s, status="error") for s in batch])
    monkeypatch.setattr(OU, "download_one", lambda s, **k: ScrapeResult(symbol=s, status="error"))
    res = OU.OhlcvUpdate(SYMS, backoff_wait=0, max_retries=2).run()
    assert res.gave_up is True and res.crashed is False


def test_the_refresh_does_not_stamp_it(world, monkeypatch):
    class GaveUp(FakeUpdate):
        def run(self):
            res = super().run()
            res.gave_up = True
            return res
    monkeypatch.setattr(OU, "OhlcvUpdate", GaveUp)
    rep = R.run("daily", R.Options(sweeps=False))
    assert RS.get_stamp(RS.OHLCV) is None and dict(_steps(rep))["ohlcv"] == "warning"
    assert "gave up" in rep["warnings"][0] and "gave up early" in R.toast_text(rep)
    assert dict(_steps(rep))["earnings"] == "ok"


@pytest.mark.parametrize("attr", ["gave_up", "crashed", None])
def test_the_app_does_not_stamp_it_either(_qapp, monkeypatch, attr):
    from trade_scanner_fh.gui import main_window as mw
    from trade_scanner_fh.gui.workers import UpdateWorker
    worker = UpdateWorker(["T"])
    if attr == "crashed":
        worker._do_update = lambda: (_ for _ in ()).throw(RuntimeError("boom"))
        worker._run_update()
        assert worker.crashed is True
    elif attr:
        setattr(worker, attr, True)
    stamped, said = [], []
    monkeypatch.setattr(mw, "load_universe", lambda: (_ for _ in ()).throw(FileNotFoundError()))
    label = SimpleNamespace(setText=lambda t: None, setStyleSheet=lambda t: None)
    w = SimpleNamespace(
        _update_worker=worker, _symbols=["T"], _update_label=label,
        _mark_update_label_suspects=lambda: None, _earnings_auto_refresh_ref=[True],
        status=SimpleNamespace(showMessage=lambda t: None),
        log_panel=SimpleNamespace(write_line=said.append),
        _stamp_ohlcv_run_now=lambda: stamped.append(1),
        _arm_or_run_smart_refresh=lambda **k: None, _maybe_start_ohlcv_prefetch=lambda: None)
    mw.MainWindow._on_update_done(w, 1, 0)
    assert bool(stamped) is (attr is None)
    assert any("did not finish" in s for s in said) is (attr is not None)


# ======================================================================
# Nasdaq: stop asking when it doesn't answer
# ======================================================================

@pytest.fixture
def calendar(tmp_parquets, monkeypatch):
    """`answers(day)` gives a frame, None, or an exception to raise."""
    from trade_scanner_fh import earnings_cache, earnings_raw, earnings_reconcile
    c = SimpleNamespace(asked=[], saved=[], gave_up=[], answers=lambda d: None)

    def fetch(day, **k):
        c.asked.append(day)
        got = c.answers(day)
        if isinstance(got, Exception):
            raise got
        return got
    monkeypatch.setattr(nasdaq_fill, "fetch_calendar_day", fetch)
    monkeypatch.setattr(earnings_cache, "_merge_and_save",
                        lambda rows, existing, source=None: c.saved.extend(rows))
    monkeypatch.setattr(earnings_raw, "append_nasdaq_rows", lambda *a: None)
    monkeypatch.setattr(earnings_reconcile, "reconcile_earnings_dates", lambda **k: None)
    c.run = lambda **k: nasdaq_fill.bulk_fill_nasdaq(
        ["AAA", "BBB"], set(), delay=0, on_give_up=lambda a, u: c.gave_up.append((a, u)), **k)
    return c


def _days(first, last):
    return [d.date() for d in pd.bdate_range(date.today() + timedelta(days=first),
                                             date.today() + timedelta(days=last))]


def _rows(*syms):
    return pd.DataFrame({"name": list(syms)}, index=list(syms))


SILENT = nasdaq_fill.CalendarFetchError("ReadTimeout")


def test_five_silent_days_end_the_sweep(calendar):
    calendar.answers = lambda d: SILENT
    filled, errors = calendar.run()
    total = len(_days(-90, 90))
    assert len(calendar.asked) == 5 and calendar.gave_up == [(5, total - 5)]
    assert (filled, errors) == (0, total), "the untried days can't pass for read ones"
    assert R.nasdaq_sweep_ok({"total": total, "errors": errors}, errors)[0] is False


def test_an_answer_in_between_starts_the_count_again(calendar):
    n = [0]

    def answers(d):
        n[0] += 1
        return None if n[0] % 5 == 0 else SILENT
    calendar.answers = answers                  # 4 silent, 1 "not published", ...
    calendar.run()
    assert calendar.gave_up == [] and len(calendar.asked) == len(_days(-90, 90))


def test_a_sweep_cut_short_does_not_record_an_old_report_as_the_last(calendar):
    """Days are asked oldest first. AAA reported long ago; the sweep ended
    before today, so a newer report may have gone unseen."""
    days = _days(-90, 0)

    def answers(d):
        if d == days[3]:
            return _rows("AAA")
        return None if d < days[10] else SILENT
    calendar.answers = answers
    filled, _ = calendar.run()
    assert calendar.gave_up and filled == 0 and calendar.saved == []


def test_one_cut_short_after_today_keeps_what_it_learned(calendar):
    ahead, past = _days(1, 90), _days(-30, 0)[0]

    def answers(d):
        if d == past:
            return _rows("AAA")
        if d == ahead[2]:
            return _rows("BBB")
        return SILENT if d > ahead[5] else None
    calendar.answers = answers
    filled, _ = calendar.run()
    got = {r["ticker"]: r for r in calendar.saved}
    assert calendar.gave_up and filled == 2
    assert got["AAA"]["last_earnings"] == pd.Timestamp(past)
    assert got["BBB"]["next_earnings"] == pd.Timestamp(ahead[2])


def test_the_refresh_says_nasdaq_was_silent(world, monkeypatch):
    def silent(syms, black, progress_cb=None, stop_flag=None, on_give_up=None):
        progress_cb(5, 129)
        on_give_up(5, 124)
        return 0, 129
    monkeypatch.setattr(nasdaq_fill, "bulk_fill_nasdaq", silent)
    rep = R.run("daily", R.Options(sweeps=False))
    st = next(s for s in rep["steps"] if s["name"] == "nasdaq")
    assert st["status"] == "warning" and st["counts"]["not_tried"] == 124
    assert st["counts"]["day_errors"] == 5 and "gave up after 5 days in a row" in st["summary"]
    assert "Nasdaq didn't answer" in rep["warnings"][0] and RS.get_stamp(RS.NASDAQ) is None


def test_the_app_says_it_in_its_log(_qapp, monkeypatch):
    from trade_scanner_fh.gui.workers import EarningsFillWorker

    def fill(syms, skip, *, progress_cb, stop_flag, on_give_up):
        on_give_up(5, 124)
        return 0, 129
    monkeypatch.setattr(nasdaq_fill, "bulk_fill_nasdaq", fill)
    w, said = EarningsFillWorker(["AAA"], set(), mode="bulk"), []
    w.log_msg.connect(said.append)
    w.run()
    assert any("Nasdaq didn't answer for 5 calendar days in a row" in s for s in said)


# ======================================================================
# Failure reports (Data > Show Last <Source> Failures)
# ======================================================================

def _failing_fills(monkeypatch):
    from trade_scanner_fh import earnings_history, finviz_fill

    def zacks(syms, black, **k):
        k["failed_cb"]("AAA", "http_4xx", "HTTP 404")
        k["failed_cb"]("CCC", "not_found")
        return 0, 2

    def finviz(syms, black, **k):
        k["failed_cb"]("BBB", "network")
        return 1, 1
    monkeypatch.setattr(earnings_history, "targeted_fill_zacks", zacks)
    monkeypatch.setattr(finviz_fill, "gap_fill_finviz", finviz)


def test_a_refresh_writes_the_reports_the_app_shows(world, monkeypatch):
    from trade_scanner_fh.earnings_history import load_source_failures
    _failing_fills(monkeypatch)
    rep = R.run("daily", R.Options(sweeps=False))
    by_kind, details, _at = load_source_failures("zacks")
    assert by_kind == {"http_4xx": ["AAA"], "not_found": ["CCC"]} and details["AAA"] == "HTTP 404"
    assert load_source_failures("finviz")[0] == {"network": ["BBB"]}
    src = next(s for s in rep["steps"] if s["name"] == "earnings")["counts"]["sources"]
    assert src["zacks"]["failure_counts"] == {"http_4xx": 1, "not_found": 1}
    lines = jr._step_lines({"title": "Earnings", "status": "ok", "counts": {"sources": src}})
    assert "    zacks: 2 errors - 1 HTTP 4xx (AAA), 1 not covered (CCC)" in lines


def test_a_clean_run_clears_the_last_report(world):
    from trade_scanner_fh.earnings_history import load_source_failures, write_source_failures
    write_source_failures("finviz", {"network": ["OLD"]})
    R.run("daily", R.Options(sweeps=False))
    assert load_source_failures("finviz")[0] == {}


def test_typed_tickers_leave_it_alone(world, monkeypatch):
    from trade_scanner_fh.earnings_history import load_source_failures, write_source_failures
    _failing_fills(monkeypatch)
    write_source_failures("zacks", {"network": ["OLD"]})
    rep = R.run("zacks", R.Options(tickers=("AAA",)))
    assert load_source_failures("zacks")[0] == {"network": ["OLD"]}
    lines = jr._step_lines(next(s for s in rep["steps"] if s["name"] == "zacks"))
    assert any(ln.startswith("    zacks: 2 errors - ") for ln in lines), lines


def test_a_block_that_was_cleared_is_no_failure(world, monkeypatch):
    from trade_scanner_fh import earnings_history, zacks_browser
    from trade_scanner_fh.earnings_history import load_source_failures

    class Handler:
        renewed, gave_up, stopped, left = 1, "", False, 0

        def __init__(self, **k):
            pass

        def progress(self, cb):
            return cb

        def __call__(self, count, session):
            return "continue"

    def zacks(syms, black, **k):
        for s in ("AAA", "BBB"):
            k["failed_cb"](s, "blocked")
        assert k["on_block_callback"](5, None) == "continue"
        k["failed_cb"]("BBB", "blocked")             # asked again: still blocked
        return 1, 1
    monkeypatch.setattr(zacks_browser, "BlockHandler", Handler)
    monkeypatch.setattr(earnings_history, "targeted_fill_zacks", zacks)
    R.run("daily", R.Options(sweeps=False))
    assert load_source_failures("zacks")[0] == {"blocked": ["BBB"]}


def test_a_zacks_crash_still_takes_the_report_dates(world, monkeypatch):
    from trade_scanner_fh import earnings_history, earnings_reconcile
    took = []
    monkeypatch.setattr(earnings_reconcile, "reconcile_earnings_dates",
                        lambda affected_tickers=None: took.append(affected_tickers))

    def boom(*a, **k):
        raise RuntimeError("boom")
    monkeypatch.setattr(earnings_history, "targeted_fill_zacks", boom)
    rep = R.run("daily", R.Options(sweeps=False))
    assert took == [["AAA", "BBB"]] and dict(_steps(rep))["earnings"] == "failed"


# ======================================================================
# The weekly sweeps report how they ended
# ======================================================================

def test_an_abandoned_sweep_is_not_a_tick(world, monkeypatch):
    from trade_scanner_fh import finviz_snapshot_fill
    monkeypatch.setattr(finviz_snapshot_fill, "run_sweep", lambda *a, **k: {
        "ok": 3, "not_found": 0, "blocked": 12, "stopped": False, "aborted": True})
    rep = R.run("daily")
    st = next(s for s in rep["steps"] if s["name"] == "attributes")
    assert st["status"] == "warning" and st["summary"].endswith("; ABORTED (finviz kept throttling)")
    assert "stopped False" not in st["summary"] and "not found 0" in st["summary"]
    assert "Refresh Finviz Attributes" in rep["warnings"][0] and rep["exit_code"] == 0


def test_one_tickers_error_does_not_fail_the_revisions_sweep(world, monkeypatch):
    from trade_scanner_fh import revisions_sweep
    monkeypatch.setattr(revisions_sweep, "run_refresh", lambda syms, **k: {
        "ok": 4999, "error": 1, "stopped": False, "aborted": False})
    rep = R.run("revisions")
    assert dict(_steps(rep))["revisions"] == "ok" and rep["ok"] is True
    monkeypatch.setattr(revisions_sweep, "run_refresh", lambda syms, **k: {"error": "disk full"})
    assert dict(_steps(R.run("revisions")))["revisions"] == "failed"


def test_the_app_does_not_call_it_a_failure_either(monkeypatch):
    from trade_scanner_fh.gui import revisions_refresh as rr
    said = []
    monkeypatch.setattr(rr, "_say", lambda win, msg: said.append(msg))
    done = {"ok": 4999, "no_history": 0, "not_covered": 0, "blocked": 0, "error": 1,
            "done": 5000, "requested": 5000}
    worker = SimpleNamespace(kind="sweep")
    rr._on_done(SimpleNamespace(_rev_worker=worker), worker, done, None)
    rr._on_done(SimpleNamespace(_rev_worker=worker), worker, {"error": "disk full"}, None)
    assert "5,000 of 5,000" in said[0] and "1 errors" in said[0]
    assert "failed: disk full" in said[1]


# ======================================================================
# Cancel this run
# ======================================================================

REFRESH = jobs.Job("Daily refresh", ["refresh", "daily"], "23:58", list(range(7)))
SCAN = ["scan", "--preset", "x"]


def test_the_window_has_a_cancel_button(_qapp):
    from trade_scanner_fh.gui import start_prompt as sp
    box, bg, app, _tick = sp.build("Daily refresh", 60)
    assert [b.text() for b in (bg, app, box.cancel_run_button)] == [
        "Run in the background", "Open the app", "Cancel this run"]
    assert "Cancel this run" in box.text() and "skipped too" not in box.text()
    assert box.escapeButton() is bg and box.defaultButton() is bg, "only the button cancels"
    box.cancel_run_button.click()
    assert sp.answer(box, app) == sp.CANCEL
    for press, want in (("app", sp.APP), ("bg", sp.CLICKED), ("tick", sp.BACKGROUND)):
        b, bg2, app2, tick2 = sp.build("X", 1, after=["Morning scan"])
        assert "(Morning scan) is skipped too" in b.text()
        {"app": app2.click, "bg": bg2.click, "tick": tick2}[press]()
        assert sp.answer(b, app2) == want


def test_cancel_runs_nothing_and_keeps_a_record(ts, monkeypatch):
    from trade_scanner_fh import cli
    jobs.save_jobs([REFRESH, jobs.Job("Morning scan", SCAN, after="Daily refresh"),
                    jobs.Job("Then this", SCAN, after="Morning scan")])
    ran, launched, toasts = [], [], []
    monkeypatch.setattr(jobs, "_ASK", lambda job, s: "cancel")
    monkeypatch.setattr(cli, "main", lambda argv: ran.append(argv) or 0)
    monkeypatch.setattr(jobs, "_LAUNCH_REPORT", lambda show: launched.append("report"))
    monkeypatch.setattr(jobs, "_LAUNCH_VIEW", lambda show: launched.append("progress"))
    monkeypatch.setattr(notify, "toast", lambda *a, **k: toasts.append(a) or True)
    assert jobs.run_job("Daily refresh") == 0
    assert ran == [] and launched == [] and toasts == [] and ts.started == []
    rec = jobs.last_run("Daily refresh")
    assert rec["cancelled"] is True and rec["exit_code"] == 0
    assert rec["summary"] == ("Daily refresh: cancelled at the start - nothing was updated. "
                              "Not run after it: Morning scan, Then this.")
    assert jobs.last_run("Morning scan")["summary"] == \
        "Morning scan: not run - 'Daily refresh' was cancelled"
    # The finished-jobs window lists it, as something that needs no look.
    e = [x for x in jr.unseen() if x["record"]["job"] == "Daily refresh"][0]
    assert jr.state(e) == jr.CANCELLED and jr.MARK[jr.CANCELLED] == "–"
    assert jr.details(e) == ["Not run after it: Morning scan, Then this."]


def test_the_windows_know_the_state(_qapp):
    from trade_scanner_fh.gui import report_window
    tables = [v for v in vars(report_window).values() if isinstance(v, dict) and jr.OPENED in v]
    assert tables and all(jr.CANCELLED in t for t in tables)


def test_the_runs_list_and_the_app_bar_know_it(ts, monkeypatch, capsys):
    from trade_scanner_fh.gui.job_watch import JobWatcher
    from .test_v95_job_chain import REAL_MAIN
    jobs.save_jobs([REFRESH])
    monkeypatch.setattr(jobs, "_ASK", lambda job, s: "cancel")
    jobs.run_job("Daily refresh")
    assert REAL_MAIN(["schedule", "runs", "Daily refresh"]) == 0
    assert "  cancelled  Daily refresh: cancelled at the start" in capsys.readouterr().err
    shown = []
    watch = JobWatcher(SimpleNamespace(_on_background_job_finished=shown.append))
    watch.since = 0
    assert len(watch.check()) == 1 and shown == []


def test_the_question_names_what_follows(ts, monkeypatch):
    from trade_scanner_fh import single_instance
    from trade_scanner_fh.gui import start_prompt
    monkeypatch.setattr(single_instance, "held_elsewhere", lambda d: False)
    jobs.save_jobs([REFRESH, jobs.Job("Morning scan", SCAN, after="Daily refresh")])
    asked = []
    monkeypatch.setattr(start_prompt, "ask",
                        lambda name, seconds, after: asked.append((name, after)) or "cancel")
    monkeypatch.setattr(jobs, "_ASK", None)
    assert jobs.start_choice(REFRESH) == "cancel"
    assert asked == [("Daily refresh", ["Morning scan"])]
