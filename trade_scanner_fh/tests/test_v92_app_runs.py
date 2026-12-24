"""9.2.0 Phase C: every scan / lookup that finishes in the app keeps an
in-app run file (gui/app_runs.py) — not stopped or crashed ones — with its
settings, Chg and hidden styling columns; retention 300 runs / 5 GB with
☆ Keep; a Settings switch."""
from __future__ import annotations

import os
import time
import types

import pandas as pd
import pytest

from trade_scanner_fh import runfile as RF, runspec as R
from trade_scanner_fh.gui import app_runs as AR
from .test_v9_runspec import _select, store, window  # noqa: F401  (fixtures)


def _scan_frames():
    out = R.run_spec({"spec_version": 1, "base": {"preset": "gain 1m3m"},
                      "indicators": {"hv_pct": {"mode": "display", "max_pct": 5}}})
    return {lbl: out.frames[lbl] for lbl in out.period_order}, list(out.period_order)


def _join():
    if AR._last_thread is not None:
        AR._last_thread.join(30)


def test_a_window_run_is_saved_with_its_settings_and_hidden_columns(window):
    _select(window, "gain 1m3m")
    frames, order = _scan_frames()
    frames[order[0]] = frames[order[0]].assign(chg="NEW")
    window._period_results, window._period_order = frames, order
    path = AR.save_from_window(window, lookup=False)
    _join()
    assert path is not None and path.parent == AR.app_runs_dir() and path.is_file()
    assert path.name.endswith("_window_gain_1m3m.tsfh.parquet")
    run = RF.read_run_file(path)
    assert run.meta["source"] == "window" and run.meta["name"] == "gain 1m3m"
    assert run.report["periods"][0]["symbols"] == list(frames[order[0]]["symbol"])
    assert list(run.frames[order[0]]["chg"]) == ["NEW"] * len(frames[order[0]])
    assert "_display_only_fails" in run.frames[order[0]].columns
    # The saved settings re-apply to exactly this window's settings.
    from trade_scanner_fh.gui import run_spec_actions as RSA
    assert run.report["resolved"] == RSA.spec_from_window(window)


def test_switched_off_or_empty_saves_nothing(window):
    window._qsettings().setValue(AR.SETTINGS_KEY, False)
    window._period_results, window._period_order = {"1M": pd.DataFrame({"symbol": ["A"]})}, ["1M"]
    assert AR.save_from_window(window, lookup=False) is None
    window._qsettings().setValue(AR.SETTINGS_KEY, True)
    window._period_results, window._period_order = {}, []
    assert AR.save_from_window(window, lookup=False) is None
    assert not AR.app_runs_dir().exists() or not list(AR.app_runs_dir().iterdir())


def test_the_window_names_where_a_run_came_from(window, monkeypatch):
    seen = []
    monkeypatch.setattr(AR, "save_from_window",
                        lambda win, **k: seen.append((k["source"], k["name"], k["lookup"])))
    window._save_app_run(lookup=False)
    window.__dict__["_run_origin"] = ("command", "momo.json")
    window._save_app_run(lookup=True)
    assert "_run_origin" not in window.__dict__, "an origin is used once"
    window.__dict__["_scan_scheduler"] = types.SimpleNamespace(
        _pending=types.SimpleNamespace(label="Morning sweep"))
    window._save_app_run(lookup=False)
    assert seen == [("window", None, False), ("command", "momo.json", True),
                    ("scheduled", "Morning sweep", False)]
    window.__dict__.pop("_scan_scheduler")


@pytest.mark.parametrize("errors,stopped,saved", [
    ([], False, True),                                     # finished
    ([{"symbol": "<scan>", "error": "boom"}], False, False),   # crashed
    ([], True, False),                                     # stopped
])
def test_only_finished_runs_are_saved(window, monkeypatch, errors, stopped, saved):
    import threading
    calls = []
    monkeypatch.setattr(type(window), "_save_app_run",
                        lambda self, **k: calls.append(k))
    frames, order = _scan_frames()
    ev = threading.Event()
    if stopped:
        ev.set()
    window._worker = types.SimpleNamespace(_stop=ev)
    result = types.SimpleNamespace(period_results=frames, period_order=order, lookup=False,
                                   errors=errors, period_reports={}, period_outcomes={})
    window._on_scan_done_impl(result)
    window._worker = None
    assert bool(calls) is saved


def test_retention_keeps_the_newest_and_never_the_kept(tmp_path):
    folder = tmp_path / "app_runs"
    folder.mkdir()
    names = []
    for i in range(6):
        p = folder / f"2026120{i}-100000_window_r{i}{RF.SUFFIX}"
        p.write_bytes(b"x" * 1000)
        os.utime(p, (time.time() - (10 - i) * 60,) * 2)       # r0 oldest .. r5 newest
        names.append(p.name)
    AR.set_keep(folder / names[0], True)                        # the oldest is kept
    stale = folder / ".old.tsfh.parquet.123.tmp"
    stale.write_bytes(b"")
    os.utime(stale, (time.time() - 7200,) * 2)
    removed = AR.prune(folder, max_runs=3, max_bytes=10 ** 9)
    assert sorted(removed) == sorted(names[1:3])                # r1, r2 go; r0 is kept
    assert (folder / names[0]).exists() and not stale.exists()
    removed = AR.prune(folder, max_runs=100, max_bytes=1500)    # size cap: newest only
    assert removed == [names[4], names[3]] or sorted(removed) == sorted(names[3:5])
    left = sorted(p.name for p in folder.glob(f"*{RF.SUFFIX}"))
    assert left == sorted([names[0], names[5]])
    AR.set_keep(folder / names[0], False)
    assert names[0] not in AR.load_keep(folder)


def test_the_settings_switch(window):
    act = window.act_save_app_runs
    assert act.isCheckable() and act.isChecked()
    act.setChecked(False)
    assert AR.enabled(window) is False
    act.setChecked(True)
    assert AR.enabled(window) is True
    assert "300" in act.toolTip() and "5 GB" in act.toolTip()


def test_tests_never_write_beside_the_real_data_folder():
    from trade_scanner_fh import config
    assert AR.app_runs_dir() != config.DATA_DIR.parent / AR.DIR_NAME


def test_runs_of_one_name_in_one_second_get_a_file_each(tmp_path, monkeypatch):
    from datetime import datetime
    monkeypatch.setattr(AR, "app_runs_dir", lambda: tmp_path)
    at = datetime(2026, 12, 23, 22, 7, 48)
    names = [AR.run_path("gain 1m3m", "window", at).name for _ in range(3)]   # none is written yet
    assert names == [f"20261223-220748_window_gain_1m3m{n}{RF.SUFFIX}" for n in ("", "_2", "_3")]
    monkeypatch.setattr(AR, "_given", set())
    (tmp_path / names[0]).write_bytes(b"x")
    assert AR.run_path("gain 1m3m", "window", at).name == names[1], "an earlier session's file"
