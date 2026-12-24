"""9.2.0 Phases D + E: the Command tab, finished background jobs, viewing a
saved run, and the Runs tab.

Pinned: a reopened saved run renders cell for cell as the live run did (text,
colours, fonts); typed scans run through the window (filters and results
reflect them) and write the command line's outputs; other commands run as a
separate process; nothing replaces the screen without the user asking
(unless auto-open is switched on); the Runs tab groups a run's files, finds
runs by ticker, and opens each kind its own way.
"""
from __future__ import annotations

import json
import os
import sys
import threading
import time
import types
from pathlib import Path

import pandas as pd
import pytest

from trade_scanner_fh import runfile as RF, runs_index as RI, runspec as R
from trade_scanner_fh.gui import app_runs as AR, command_panel as CP, job_watch as JW
from .test_v9_runspec import _select, store, window  # noqa: F401  (fixtures)


def _frames(spec=None):
    out = R.run_spec(spec or {"spec_version": 1, "base": {"preset": "gain 1m3m"},
                              "indicators": {"hv_pct": {"mode": "display", "max_pct": 5}}})
    return {lbl: out.frames[lbl] for lbl in out.period_order}, list(out.period_order), out


def _finish(win, frames, order, *, lookup=False):
    """What the scan worker's completion does, without a real worker. Returns
    the file the run was saved in (None: it wasn't). Not "the newest file": an
    earlier test's save may end after this one's."""
    paths, real = [], AR.run_path
    AR.run_path = lambda *a, **k: paths.append(real(*a, **k)) or paths[-1]
    try:
        _complete(win, frames, order, lookup)
    finally:
        AR.run_path = real
    if paths:
        AR._last_thread.join(30)
    return paths[-1] if paths else None


def _complete(win, frames, order, lookup):
    win._worker = types.SimpleNamespace(_stop=threading.Event())
    result = types.SimpleNamespace(period_results=frames, period_order=order, lookup=lookup,
                                   errors=[], period_reports={}, period_outcomes={})
    win._on_scan_done_impl(result)
    win._worker = None


def _norm(v):
    """A comparable form of a role value (a QBrush / QColor / QFont prints
    its memory address)."""
    if v is None:
        return None
    if hasattr(v, "style") and hasattr(v, "color"):              # QBrush
        return ("brush", v.color().name(v.color().NameFormat.HexArgb), int(v.style().value))
    if hasattr(v, "name") and hasattr(v, "alpha"):                # QColor
        return ("color", v.name(v.NameFormat.HexArgb))
    if hasattr(v, "toString") and hasattr(v, "bold"):             # QFont
        return ("font", v.toString())
    return str(v)


def _cells(win):
    m = win.results_table.model()
    roles = (0, 8, 9, 6, 3)       # Display, Background, Foreground, Font, ToolTip
    out = []
    for r in range(m.rowCount()):
        for c in range(m.columnCount()):
            idx = m.index(r, c)
            out.append(tuple(_norm(m.data(idx, role)) for role in roles))
    hdr = [m.headerData(c, __import__("PyQt6.QtCore", fromlist=["Qt"]).Qt.Orientation.Horizontal)
           for c in range(m.columnCount())]
    return hdr, out


# ── the command line, split and started ──────────────────────────────────

@pytest.mark.parametrize("text,argv", [
    ('scan --preset "breakout 1d-6m" --toast', ["scan", "--preset", "breakout 1d-6m", "--toast"]),
    ('Trade_Scanner_CLI.exe scan --spec "C:\\a b\\s.json"', ["scan", "--spec", "C:\\a b\\s.json"]),
    ("trade_scanner_cli describe", ["describe"]),
    ("", []),
])
def test_split_command(text, argv):
    assert CP.split_command(text) == argv


def test_cli_process_from_source_and_frozen(monkeypatch, tmp_path):
    prog, args, cwd, env = CP.cli_process(["describe"])
    assert prog == sys.executable and args[-3:] == ["-m", "trade_scanner_fh.cli", "describe"][-3:]
    assert "TRADE_SCANNER_FH_DATA_DIR" in env and Path(cwd, "trade_scanner_fh").is_dir()
    monkeypatch.setattr(sys, "frozen", True, raising=False)
    monkeypatch.setattr(sys, "executable", str(tmp_path / "Trade_Scanner_FH.exe"))
    prog, args, cwd, env = CP.cli_process(["describe"])
    assert prog == str(tmp_path / "Trade_Scanner_CLI.exe") and args == ["describe"] and env == {}


# ── the Command tab ──────────────────────────────────────────────────────

def _text(win):
    return win.command_panel.output.toPlainText()


def test_the_tabs_are_where_the_owner_asked(window):
    assert [window.bottom_tabs.tabText(i) for i in range(2)] == ["Log", "Command"]
    assert [window.results_tabs.tabText(i) for i in range(2)] == ["Results", "Runs"]
    assert window.runs_tab is None, "the Runs tab is built when first shown"


def test_builtins_history_and_errors(window):
    p = window.command_panel
    p.submit("help")
    assert "validate --spec FILE" in _text(window)
    p.submit("presets")
    assert "gain 1m3m" in _text(window)
    p.submit("bogus thing")
    assert "Unknown command 'bogus'" in _text(window)
    p.submit("scan --nope")
    assert "required" in _text(window) or "unrecognized" in _text(window)
    p.submit("history")
    assert "bogus thing" in _text(window)
    assert window._qsettings().value(CP.HISTORY_KEY)[-1] == "history"
    p.submit("clear")
    assert _text(window).strip() == "tsfh> clear" or _text(window).strip() == ""


def test_a_typed_scan_runs_in_the_window_and_writes_the_cli_outputs(window, monkeypatch,
                                                                   tmp_path_factory):
    _select(window, "custom only")
    started = []
    monkeypatch.setattr(window, "_run_scan",
                        lambda: started.append(1) or setattr(
                            window, "_worker", types.SimpleNamespace(_stop=threading.Event())))
    toasts = []
    window.__dict__["_scan_scheduler"] = types.SimpleNamespace(
        show_toast=lambda t, m: toasts.append(m), _pending=None)
    out = tmp_path_factory.mktemp("panel") / "momo.csv"
    p = window.command_panel
    p.submit(f'scan --preset "gain 1m3m" --out "{out}" --styled --toast')
    assert started and p.busy()
    assert window.preset_combo.currentText() in ("gain 1m3m", "custom only")
    frames, order, _o = _frames()
    window._worker = None
    _finish(window, frames, order)
    assert not p.busy()
    text = _text(window)
    assert "gain 1m3m:" in text and "wrote results" in text and "wrote styled" in text
    assert out.is_file() and out.with_name("momo.report.json").is_file()
    run = RF.read_run_file(out.with_name("momo.tsfh.parquet"))
    assert run.meta["source"] == "command" and run.meta["name"] == "gain 1m3m"
    assert toasts and toasts[0].startswith("gain 1m3m:")
    AR._last_thread and AR._last_thread.join(30)
    saved = sorted(AR.app_runs_dir().glob("*_command_gain_1m3m.tsfh.parquet"))
    assert saved, "the run is also saved for the Runs tab, as a Command-tab run"
    window.__dict__.pop("_scan_scheduler")


def test_a_typed_scan_that_needs_writes_is_refused_without_allow_writes(window, monkeypatch,
                                                                       tmp_path_factory):
    started = []
    monkeypatch.setattr(window, "_run_scan", lambda: started.append(1))
    spec = tmp_path_factory.mktemp("w") / "w.json"
    spec.write_text(json.dumps({"spec_version": 1, "base": {"preset": "gain 1m3m"},
                                "indicators": {"rev_eps_fy": {"mode": "display"}},
                                "refresh": {"revisions": "passers"}}))
    window.command_panel.submit(f'scan --spec "{spec}"')
    assert "writes refused" in _text(window) and "--allow-writes" in _text(window)
    assert not started and not window.command_panel.busy()
    window.command_panel.submit(f'scan --preset "gain 1m3m" --styled')
    assert "--styled needs --out" in _text(window) and not started


def test_validate_runs_in_place_and_changes_nothing(window, tmp_path_factory):
    from trade_scanner_fh.gui import run_spec_actions as RSA
    spec = tmp_path_factory.mktemp("v") / "s.json"
    spec.write_text(json.dumps({"spec_version": 1, "base": {"preset": "gain 1m3m"}}))
    before = RSA.spec_from_window(window)
    window.command_panel.submit(f'validate --spec "{spec}"')
    assert "s: valid (scan, base preset 'gain 1m3m')" in _text(window)
    assert RSA.spec_from_window(window) == before
    bad = spec.with_name("bad.json")
    bad.write_text(json.dumps({"spec_version": 1, "nonsense": 1}))
    window.command_panel.submit(f'validate --spec "{bad}"')
    assert "invalid spec" in _text(window)


def test_describe_runs_as_a_separate_process(window, tmp_path_factory, store):
    out = tmp_path_factory.mktemp("d") / "describe.json"
    p = window.command_panel
    p.submit(f'describe --out "{out}"')
    assert p.busy() and p._proc is not None
    assert p._proc.waitForFinished(120000)
    from PyQt6.QtWidgets import QApplication
    QApplication.processEvents()
    p._on_finished(p._proc.exitCode() if p._proc else 0)
    assert out.is_file() and "[exit 0]" in _text(window) and not p.busy()


def test_stop_ends_a_running_process(window, monkeypatch, tmp_path):
    monkeypatch.setattr(CP, "cli_process",
                        lambda argv: (sys.executable, ["-c", "import time; time.sleep(60)"],
                                      str(tmp_path), {}))
    p = window.command_panel
    p.submit("backtest --config x.json")
    assert p.busy()
    proc = p._proc
    p.stop()
    assert proc.waitForFinished(20000)
    from PyQt6.QtWidgets import QApplication
    QApplication.processEvents()
    if p._proc is not None:
        p._on_finished(proc.exitCode())
    assert not p.busy()


# ── finished background jobs ─────────────────────────────────────────────

def test_new_records_and_what_open_shows(tmp_path):
    root = tmp_path / "job_runs"
    (root / "A").mkdir(parents=True)
    old = root / "A" / "20261201-170000.json"
    old.write_text(json.dumps({"job": "A"}))
    os.utime(old, (time.time() - 3600,) * 2)
    since = time.time() - 60
    new = root / "A" / "20261205-170000.json"
    new.write_text(json.dumps({"job": "A", "summary": "A: 3 results"}))
    (root / "A" / "20261205-170000.out.json").write_text("{}")
    found = JW.new_records(root, since, set())
    assert [p.name for p, _r in found] == [new.name]
    assert JW.new_records(root, since, {str(new)}) == []
    styled = tmp_path / "r.tsfh.parquet"
    csv = tmp_path / "r.csv"
    csv.write_text("x")
    assert JW.openable({"results": {"results": str(csv)}}) == csv
    styled.write_text("x")
    assert JW.openable({"results": {"results": str(csv), "styled": str(styled)}}) == styled
    assert JW.openable({"results": {"results": str(tmp_path / "gone.csv")}}) is None


def test_a_finished_job_offers_itself_and_opens_on_request(window, monkeypatch, tmp_path):
    opened = []
    monkeypatch.setattr(window, "open_saved_run", lambda p: opened.append(Path(p)) or True)
    styled = tmp_path / "n.tsfh.parquet"
    styled.write_text("x")
    rec = {"job": "Nightly", "summary": "Nightly: 4 results, 1 new",
           "results": {"styled": str(styled)}}
    window._on_background_job_finished(rec)
    assert window._job_bar.isVisibleTo(window) and "Nightly: 4 results" in window._job_bar_label.text()
    assert not opened, "never replaces the screen by itself"
    window._open_job_bar_run()
    assert opened == [styled] and not window._job_bar.isVisibleTo(window)
    window.act_auto_open_jobs.setChecked(True)
    window._on_background_job_finished(rec)
    assert opened == [styled, styled] and not window._job_bar.isVisibleTo(window)
    window.act_auto_open_jobs.setChecked(False)


def test_the_watcher_reports_each_record_once(window, monkeypatch, tmp_path):
    from trade_scanner_fh import jobs
    monkeypatch.setattr(jobs, "runs_root", lambda: tmp_path)
    got = []
    monkeypatch.setattr(window, "_on_background_job_finished", lambda r: got.append(r["job"]))
    w = JW.JobWatcher(window)
    w.since = time.time() - 5
    (tmp_path / "J").mkdir()
    (tmp_path / "J" / "1.json").write_text(json.dumps({"job": "J"}))
    w.check()
    w.check()
    assert got == ["J"]


# ── viewing a saved run ──────────────────────────────────────────────────

def test_a_reopened_run_looks_exactly_like_the_live_one(window, tmp_path_factory):
    _select(window, "gain 1m3m")
    frames, order, out = _frames()
    path = _finish(window, frames, order)
    live = _cells(window)
    # Something else on screen first, then open the saved run.
    other, oorder, _ = _frames({"spec_version": 1, "base": {"preset": "custom only"}})
    _finish(window, other, oorder)
    assert _cells(window) != live
    _select(window, "custom only")          # filters now differ from the saved run's
    from trade_scanner_fh.gui import run_spec_actions as RSA
    filters_before = RSA.spec_from_window(window)
    assert filters_before != RF.read_run_file(path).report["resolved"]
    assert window.open_saved_run(path)
    assert _cells(window) == live, "styling, Chg and values identical to the live run"
    assert window.run_view.banner.isVisibleTo(window)
    assert "Viewing a saved run" in window.run_view.label.text()
    assert RSA.spec_from_window(window) == filters_before, "filters untouched until asked"
    window.run_view.back_to_live()
    assert not window.run_view.banner.isVisibleTo(window)
    assert list(window._period_order) == oorder


def test_load_its_settings_and_a_new_run_ends_the_view(window):
    _select(window, "gain 1m3m")
    frames, order, _o = _frames()
    path = _finish(window, frames, order)
    from trade_scanner_fh.gui import run_spec_actions as RSA
    saved_spec = RSA.spec_from_window(window)
    _select(window, "custom only")
    assert RSA.spec_from_window(window) != saved_spec
    window.open_saved_run(path)
    window.run_view.load_settings()
    assert RSA.spec_from_window(window) == saved_spec
    _finish(window, frames, order)                    # a new run replaces the view
    assert not window.run_view.viewing and not window.run_view.banner.isVisibleTo(window)


# ── the Runs tab ─────────────────────────────────────────────────────────

def _make_outputs(root: Path, frames, order, out):
    root.mkdir(parents=True, exist_ok=True)
    # a scan with its report and in-app file (shown once, as the saved run)
    (root / "momo.csv").write_text("period,symbol\n1M,AAA\n")
    rep = dict(out.report, outputs={"results": str(root / "momo.csv")})
    (root / "momo.report.json").write_text(json.dumps(rep, default=str))
    RF.write_run_file(root / "momo.tsfh.parquet", frames, order, report=out.report,
                      source="cli", name="momo")
    # a plain scan with its report
    (root / "plain.csv").write_text("period,symbol\n1M,ZZZ\n")
    (root / "plain.report.json").write_text(json.dumps(
        {"kind": "scan", "periods": [{"label": "1M", "rows": 1, "symbols": ["ZZZ"]}],
         "outputs": {"results": str(root / "plain.csv")}}))
    # a backtest folder (its files are not listed on their own)
    bt = root / "nested" / "study"
    (bt / "cache").mkdir(parents=True)
    (bt / "run.json").write_text(json.dumps({"dates": {"count": 24}, "variants": [{"name": "A"}]}))
    (bt / "summary.md").write_text("# Backtest: study\n\n## Scorecard\n\n| a | b |\n|---|---|\n| 1 | 2 |\n")
    (bt / "signals.csv").write_text("date,symbol\n2026-05-01,AAA\n")
    (root / "notes.md").write_text("# hi")
    (root / "job.log").write_text("log line")
    (root / "loose.csv").write_text("a\n1\n")


def test_discover_groups_a_runs_files_and_finds_tickers(tmp_path, store):
    frames, order, out = _frames()
    _make_outputs(tmp_path / "out", frames, order, out)
    ents = RI.discover([tmp_path / "out", tmp_path / "out"])     # a folder listed twice
    by = {(e.kind, e.name) for e in ents}
    assert ("styled", "momo") in by and ("results", "plain") in by
    assert ("backtest", "study") in by and ("markdown", "notes") in by
    assert ("text", "job") in by and ("results", "loose") in by
    names = [e.name for e in ents]
    assert names.count("momo") == 1 and "signals" not in names and "momo.report" not in names
    bt = next(e for e in ents if e.kind == "backtest")
    assert bt.rows == {"dates": 24, "variants": 1}
    plain = next(e for e in ents if e.name == "plain")
    assert plain.report is not None and plain.matches("ZZZ") and not plain.matches("QQQQ")
    sym = next(iter(frames[order[0]]["symbol"]))
    assert next(e for e in ents if e.name == "momo").matches(sym)
    assert plain.matches("plain") and plain.matches("PLAIN")


def test_default_folders_are_app_runs_and_every_jobs_output(tmp_path, monkeypatch):
    from trade_scanner_fh import jobs
    monkeypatch.setattr(jobs, "load_jobs", lambda: [
        jobs.Job(name="a", argv=["scan", "--preset", "p", "--out", str(tmp_path / "r" / "a.csv")]),
        jobs.Job(name="b", argv=["backtest", "--config", str(tmp_path / "c" / "s.json")]),
        jobs.Job(name="c", argv=["describe"])])
    assert RI.default_folders() == [AR.app_runs_dir(), tmp_path / "r", tmp_path / "c"]


def test_the_runs_tab_lists_filters_previews_and_opens(window, monkeypatch, tmp_path, store):
    frames, order, out = _frames()
    _make_outputs(tmp_path / "out", frames, order, out)
    opened = []
    monkeypatch.setattr(window, "open_saved_run", lambda p: opened.append(Path(p)) or True)
    window.results_tabs.setCurrentIndex(1)
    tab = window.runs_tab
    assert tab is not None
    tab.add_folder(str(tmp_path / "out"))
    assert len(tab.shown) >= 6
    tab.kind.setCurrentIndex(3)                                   # Backtests
    assert [e.kind for e in tab.shown] == ["backtest"]
    tab.table.selectRow(0)
    assert "Scorecard" in tab.browser.toPlainText() and tab.preview.currentIndex() == 1
    tab.kind.setCurrentIndex(0)
    tab.search.setText("plain")
    tab.table.selectRow(0)
    assert tab.preview.currentIndex() == 2 and tab.grid.model().rowCount() == 1
    tab.search.setText("momo")
    tab.table.selectRow(0)
    assert tab.preview.currentIndex() == 1 and "Saved run: momo" in tab.browser.toPlainText()
    tab.open_current()
    assert opened == [tmp_path / "out" / "momo.tsfh.parquet"]
    assert not tab.btn_delete.isEnabled(), "only the app's own runs can be deleted here"
    tab.search.clear()
    assert tab.select_path(tmp_path / "out" / "plain.report.json")
    tab._set_user_folders([])


def test_keep_and_delete_apply_to_app_runs(window, monkeypatch):
    _select(window, "gain 1m3m")
    frames, order, _o = _frames()
    _finish(window, frames, order)
    AR._last_thread and AR._last_thread.join(30)
    monkeypatch.setattr(__import__("PyQt6.QtWidgets", fromlist=["QMessageBox"]).QMessageBox,
                        "question", lambda *a, **k:
                        __import__("PyQt6.QtWidgets", fromlist=["QMessageBox"]).QMessageBox.StandardButton.Yes)
    window.results_tabs.setCurrentIndex(1)
    tab = window.runs_tab
    tab.reload()
    tab.kind.setCurrentIndex(1)
    tab.table.selectRow(0)
    e = tab._entry()
    assert e.kind == "styled" and tab.btn_keep.isEnabled() and tab.btn_delete.isEnabled()
    tab.toggle_keep()
    assert e.path.name in AR.load_keep() and tab.table.item(0, 0).text() == "★"
    tab.table.selectRow(0)
    tab.delete_current()
    assert not e.path.exists() and e.path.name not in AR.load_keep()
