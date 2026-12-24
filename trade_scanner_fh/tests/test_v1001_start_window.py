"""10.0.1: a job's random start (owner, 2026-12-24).

A scheduled refresh has started up to 45 minutes late since 10.0.0. Now that
can be set, for any job, in the job's form and with `--within MIN`.
Task Scheduler picks the moment (RandomDelay). Task Scheduler is faked here."""
from __future__ import annotations

import json
import xml.etree.ElementTree as ET
from datetime import datetime

import pytest

from trade_scanner_fh import cli, jobs

from .test_v91_jobs_tab import tab_env  # noqa: F401  (fixture)
from .test_v91_jobs_toast import NS, ts  # noqa: F401  (fixture)

DAILY = ["refresh", "daily"]


def _delay(job):
    x = ET.fromstring(jobs.task_xml(job, command="a", arguments="b", workdir="c").encode("utf-16"))
    e = x.find(f".//{NS}RandomDelay")
    return None if e is None else e.text


def _run(capsys, *argv):
    code = cli.main(list(argv))
    out = capsys.readouterr()
    return code, (json.loads(out.out) if out.out.strip() else None), out.err


# ── the job ───────────────────────────────────────────────────────────────

@pytest.mark.parametrize("argv, within, delay", [
    (DAILY, None, "PT45M"), (DAILY, 90, "PT90M"), (DAILY, 0, None),
    (["describe"], None, None), (["describe"], 30, "PT30M")])
def test_the_task_gets_the_window(argv, within, delay):
    assert _delay(jobs.Job("J", argv, "23:58", [0], within=within)) == delay


def test_a_job_that_follows_another_has_none():
    job = jobs.Job("J", DAILY, "23:58", [0], after="Other", within=90)
    assert jobs.spread_minutes(job) == 0 and _delay(job) is None


@pytest.mark.parametrize("at, minutes, text", [
    ("23:58", 45, "23:58-00:43"), ("17:30", 0, "17:30"), ("08:05", 60, "08:05-09:05"),
    ("12:00", 720, "12:00-00:00")])
def test_the_window_in_words(at, minutes, text):
    assert jobs.window_text(at, minutes) == text


def test_it_is_kept_in_the_job_list(ts):                      # noqa: F811
    jobs.add_job("A", DAILY, at="23:58", days="daily", within=90)
    jobs.add_job("B", DAILY, at="23:58", days="daily")
    raw = json.loads(jobs.jobs_path().read_text(encoding="utf-8"))["jobs"]
    assert raw[0]["within"] == 90 and "within" not in raw[1], "older versions read the file too"
    a, b = jobs.load_jobs()
    assert (a.within, b.within) == (90, None)
    assert (jobs.spread_minutes(a), jobs.spread_minutes(b)) == (90, 45)


@pytest.mark.parametrize("bad", ["soon", -5, 721, True, [1]])
def test_a_window_that_is_none(ts, bad):                      # noqa: F811
    with pytest.raises(jobs.JobError, match="random start is within 0 to 720"):
        jobs.add_job("A", DAILY, at="23:58", days="daily", within=bad)
    assert jobs.load_jobs() == [] and not ts.tasks
    # ... in a list edited by hand: the default, the job still loads.
    d = jobs.Job("A", DAILY, "23:58", [0]).to_dict() | {"within": bad}
    assert jobs.Job.from_dict(d).within is None


def test_a_job_put_behind_another_keeps_its_window_for_later(ts):    # noqa: F811
    jobs.add_job("First", ["describe"], at="20:00", days="daily")
    jobs.add_job("A", DAILY, at="23:58", days="daily", within=90)
    jobs.add_job("A", DAILY, after="First", replace="A")
    assert jobs.find(jobs.load_jobs(), "A").within == 90


# ── when it runs next ─────────────────────────────────────────────────────

NIGHTLY = jobs.Job("N", DAILY, "23:58", list(range(7)), created="2026-12-12T14:34:17")


def _at(day, hh, mm):
    return datetime(2026, 12, day, hh, mm)


@pytest.mark.parametrize("now, last, since", [
    (_at(23, 23, 57), "2026-12-23T00:10:00", None),
    (_at(23, 23, 58), "2026-12-23T00:10:00", _at(23, 23, 58)),
    (_at(24, 0, 42), "2026-12-23T00:10:00", _at(23, 23, 58)),     # past midnight
    (_at(24, 0, 43), "2026-12-23T00:10:00", None),                # the window is over
    (_at(24, 0, 30), "2026-12-24T00:20:00", None),                # it has started
    (_at(24, 0, 30), None, _at(23, 23, 58))])
def test_waiting_in_its_window(now, last, since):
    assert jobs.waiting_since(NIGHTLY, last and {"started": last}, now) == since


def test_who_never_waits():
    now = _at(24, 0, 10)
    import dataclasses as dc
    for change in ({"enabled": False}, {"within": 0}, {"after": "X"}, {"days": [3]},
                   {"created": "2026-12-24T00:05:00"}):
        assert jobs.waiting_since(dc.replace(NIGHTLY, **change), None, now) is None, change
    # 2026-12-23 is a Wednesday: the window that opened on it still counts on Thursday.
    assert jobs.waiting_since(dc.replace(NIGHTLY, days=[2]), None, now) == _at(23, 23, 58)


def test_the_list_says_when(ts, monkeypatch):                 # noqa: F811
    jobs.add_job("A", DAILY, at="23:58", days="daily", within=90)
    every = jobs.load_jobs()
    every[0].created = NIGHTLY.created
    jobs.save_jobs(every)
    row, = jobs.status(_at(23, 12, 0))
    assert (row["window"], row["spread_min"], row["waiting"]) == ("23:58-01:28", 90, False)
    assert (row["next_run"], row["start_by"]) == ("2026-12-23T23:58", "2026-12-24T01:28")
    assert jobs.next_text(row) == "2026-12-23 23:58 (+0-90 min)"
    row, = jobs.status(_at(24, 0, 10))
    assert row["waiting"] and row["next_run"] == "2026-12-23T23:58"
    assert jobs.next_text(row) == "any moment, by 01:28"
    monkeypatch.setattr(jobs, "running_now", lambda: {"a": "OHLCV update"})
    row, = jobs.status(_at(24, 0, 10))
    assert not row["waiting"] and row["next_run"] == "2026-12-24T23:58"


# ── the time of day ───────────────────────────────────────────────────────

@pytest.mark.parametrize("at, within, warned", [
    ("19:15", None, False), ("19:16", None, True), ("19:16", 30, False), ("18:00", 120, False),
    ("18:00", 121, True), ("20:00", 0, True), ("19:59", 0, False), ("21:29", 0, True),
    ("21:30", 0, False), ("21:30", 720, False)])
def test_the_bad_hour_counts_the_window(at, within, warned):
    from zoneinfo import ZoneInfo
    now = datetime(2026, 12, 23, 12, 0, tzinfo=ZoneInfo("America/New_York"))
    got = [w for w in jobs.timing_warnings(at, [0], DAILY, now=now, within=within)
           if "20:00-21:20" in w]
    assert bool(got) is warned
    if warned and within == 0:
        assert "minutes later" not in got[0] and "17:05-20:00 or after 21:30" in got[0]
    if within == 121:
        assert "up to 121 minutes later" in got[0] and "17:05-17:59 or after 21:30" in got[0]


def test_a_long_window_leaves_only_the_late_hours():
    from zoneinfo import ZoneInfo
    now = datetime(2026, 12, 23, 12, 0, tzinfo=ZoneInfo("America/New_York"))
    w, = jobs.timing_warnings("18:00", [0], DAILY, now=now, within=240)
    assert "After 21:30 New York time avoids it" in w and "17:05" not in w


# ── the command line ──────────────────────────────────────────────────────

def test_the_shortcut_takes_it(ts, capsys):                   # noqa: F811
    code, js, err = _run(capsys, "schedule", "daily-refresh", "--at", "23:30", "--within", "90",
                         "--days", "daily")
    assert code == 0 and js["job"]["within"] == 90
    assert "between 23:30 and 01:00" in err and "23:30-01:00 " in err
    assert "<RandomDelay>PT90M</RandomDelay>" in next(iter(ts.tasks.values()))
    code, _js, err = _run(capsys, "schedule", "list")
    assert code == 0 and "[23:30-01:00 Daily, on]" in err


def test_add_takes_it_for_any_job(ts, capsys):                # noqa: F811
    code, js, err = _run(capsys, "schedule", "add", "Morning", "--at", "08:00", "--within", "20",
                         "scan", "--preset", "breakout")
    assert code == 0 and js["job"]["within"] == 20 and js["job"]["argv"][:3] == \
        ["scan", "--preset", "breakout"]
    assert "between 08:00 and 08:20" in err
    code, js, err = _run(capsys, "schedule", "add", "Sharp", "--at", "23:30", "--within=0",
                         "refresh", "daily")
    assert code == 0 and js["job"]["within"] == 0 and "random moment" not in err
    assert "RandomDelay" not in ts.tasks[jobs.task_path("Sharp")]


def test_without_it_the_default_is_said(ts, capsys):          # noqa: F811
    code, js, err = _run(capsys, "schedule", "daily-refresh", "--at", "23:58")
    assert code == 0 and "within" not in js["job"] and "between 23:58 and 00:43" in err
    assert "about 2 hours" in err
    _code, _js, err = _run(capsys, "schedule", "add", "Scan", "--at", "08:00", "describe")
    assert "random moment" not in err


def test_the_warning_hears_about_it(ts, capsys):              # noqa: F811
    from zoneinfo import ZoneInfo
    # 21:00 New York time as this PC's clock shows it, and the window that ends there.
    ny = datetime.now().astimezone().replace(microsecond=0).astimezone(ZoneInfo("America/New_York"))
    at = ny.replace(hour=19, minute=30).astimezone().strftime("%H:%M")
    _c, js, _e = _run(capsys, "schedule", "daily-refresh", "--at", at, "--days", "daily",
                      "--within", "20")
    assert js["warnings"] == []
    _c, js, _e = _run(capsys, "schedule", "daily-refresh", "--at", at, "--days", "daily",
                      "--within", "60", "--replace")
    assert "up to 60 minutes later" in js["warnings"][0]


@pytest.mark.parametrize("argv, says", [
    (["--at", "23:30", "--within", "900"], "0 to 720 minutes"),
    (["--after", "First", "--within", "30"], "--within goes with --at")])
def test_refusals(ts, capsys, argv, says):                    # noqa: F811
    _run(capsys, "schedule", "add", "First", "--at", "20:00", "describe")
    code, _js, err = _run(capsys, "schedule", "add", "X", *argv, "refresh", "daily")
    assert code == 2 and says in err and len(jobs.load_jobs()) == 1


# ── the app ───────────────────────────────────────────────────────────────

def _kind(dlg, key):
    dlg.combo_kind.setCurrentIndex(dlg.combo_kind.findData(key))


def test_the_form_follows_what_the_job_runs_until_it_is_set(_qapp, tab_env):   # noqa: F811
    from PyQt6.QtCore import QTime
    from trade_scanner_fh.gui.jobs_tab import JobEntryDialog
    dlg = JobEntryDialog(["breakout"])
    assert dlg.spin_within.value() == 0 and dlg.spin_within.text() == "off: exactly on time"
    assert dlg.window_label.text() == ""
    _kind(dlg, "daily")
    dlg.time_edit.setTime(QTime(23, 58))
    assert dlg.spin_within.value() == 45 and dlg.within() is None
    assert "between 23:58 and 00:43" in dlg.window_label.text()
    dlg.spin_within.setValue(90)
    assert dlg.within() == 90 and "between 23:58 and 01:28" in dlg.window_label.text()
    _kind(dlg, "preset")
    assert dlg.spin_within.value() == 90, "set by hand: it stays"
    dlg.close()


def test_the_form_round_trips(_qapp, tab_env):                # noqa: F811
    from trade_scanner_fh.gui.jobs_tab import JobEntryDialog
    for within, shown in ((None, 45), (0, 0), (120, 120)):
        dlg = JobEntryDialog([], job=jobs.Job("N", DAILY, "23:58", [0], within=within))
        assert dlg.within() == within and dlg.spin_within.value() == shown
        assert dlg._form.isRowVisible(dlg._within_row)
        dlg.close()
    dlg = JobEntryDialog([], job=jobs.Job("N", DAILY, "23:58", [0], after="First"), others=["First"])
    assert not dlg._form.isRowVisible(dlg._within_row)
    dlg.close()


def test_the_forms_note_hears_about_it(_qapp, tab_env, monkeypatch):  # noqa: F811
    from trade_scanner_fh.gui.jobs_tab import JobEntryDialog
    seen = []
    monkeypatch.setattr(jobs, "timing_warnings", lambda *a, within=None, **k: seen.append(within) or [])
    dlg = JobEntryDialog([], job=jobs.Job("N", DAILY, "19:00", [0]))
    dlg.spin_within.setValue(75)
    assert seen[0] is None and seen[-1] == 75
    dlg.close()


def test_the_tab_saves_and_shows_it(_qapp, tab_env, monkeypatch):     # noqa: F811
    from PyQt6.QtWidgets import QDialog
    from trade_scanner_fh.gui import jobs_tab as JT
    fake, boxes = tab_env
    jobs.add_job("N", DAILY, at="23:58", days="daily")

    class Scripted(JT.JobEntryDialog):
        def exec(self):
            self.spin_within.setValue(60)
            return QDialog.DialogCode.Accepted
    monkeypatch.setattr(JT, "JobEntryDialog", Scripted)
    tab = JT.BackgroundJobsTab()
    assert tab.table.item(0, 3).text() == "23:58-00:43"
    tab.table.selectRow(0)
    tab._on_edit()
    assert not boxes and jobs.load_jobs()[0].within == 60
    assert tab.table.item(0, 3).text() == "23:58-00:58"
    assert "PT60M" in fake.tasks[jobs.task_path("N")]
    tab.close()
