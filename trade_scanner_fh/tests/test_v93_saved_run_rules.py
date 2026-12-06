"""9.3.0 (logged gap b): a saved run reopens with its OWN colour rules.

9.2.0 painted a reopened run with whatever rules the window had by then.
Now every run file keeps the rules it was coloured with (meta
`color_rules`); the saved-run view paints with them without touching the
window's rules, "Back to live results" and a new run put the window's own
back, and "Load its settings" loads them. A run file without rules (written
before 9.3.0) shows with the window's.
"""
from __future__ import annotations

import json

from trade_scanner_fh import coloring as C, runfile as RF, runspec as R
from trade_scanner_fh.gui import app_runs as AR
from .test_v92_command_runs import _cells, _finish, _frames
from .test_v9_runspec import _select, store, window  # noqa: F401  (fixtures)

TEAL = {"name": "teal symbols", "scope": "row", "match": "all",
        "conditions": [{"kind": "value", "column": "close", "op": ">", "value": 0}],
        "target": "columns", "target_columns": ["symbol"],
        "style": {"background": {"mode": "fixed", "color": "#00897b"}}}


def _teal():
    return C.rules_from_json(C.spec_rules_payload([TEAL]))


def _names(rules) -> list:
    return [r.name for r in rules]


def _saved_run(window, rules):
    """Run with `rules` on the window, save it, return (path, painted cells)."""
    _select(window, "gain 1m3m")
    window._apply_color_rules(rules, rerender=False)
    frames, order, _out = _frames()
    _finish(window, frames, order)
    cells = _cells(window)
    AR._last_thread and AR._last_thread.join(30)
    return sorted(AR.app_runs_dir().glob("*.tsfh.parquet"))[-1], cells, frames, order


def test_a_saved_run_shows_with_its_own_rules_and_leaves_the_windows_alone(window):
    path, live_cells, frames, order = _saved_run(window, _teal())
    assert _names(C.rules_from_json(RF.read_run_meta(path)["color_rules"])) == ["teal symbols"]
    # The window moves on to the built-in rules and other results.
    window._apply_color_rules(C.default_rules(), rerender=False)
    other, oorder, _ = _frames({"spec_version": 1, "base": {"preset": "custom only"}})
    _finish(window, other, oorder)
    assert window.open_saved_run(path)
    assert _names(window.results_table.color_rules) == ["teal symbols"]
    assert _cells(window) == live_cells, "painted exactly as when it ran"
    assert C.is_default(window._color_rules), "viewing never changes the window's rules"
    window.run_view.back_to_live()
    assert C.is_default(window.results_table.color_rules)


def test_a_new_run_ends_the_view_with_the_windows_rules(window):
    path, _cells_, frames, order = _saved_run(window, _teal())
    window._apply_color_rules(C.default_rules(), rerender=False)
    assert window.open_saved_run(path)
    assert _names(window.results_table.color_rules) == ["teal symbols"]
    _finish(window, frames, order)
    assert not window.run_view.viewing
    assert C.is_default(window.results_table.color_rules)


def test_load_its_settings_loads_its_rules(window):
    path, *_ = _saved_run(window, _teal())
    window._apply_color_rules(C.default_rules(), rerender=False)
    assert window.open_saved_run(path)
    window.run_view.load_settings()
    assert _names(window._color_rules) == ["teal symbols"]


def test_a_run_saved_with_the_built_in_rules_reopens_with_them(window):
    path, live_cells, *_ = _saved_run(window, C.default_rules())
    window._apply_color_rules(_teal(), rerender=False)
    assert window.open_saved_run(path)
    assert C.is_default(window.results_table.color_rules)
    assert _cells(window) == live_cells
    window.run_view.load_settings()
    assert C.is_default(window._color_rules), "the built-in rules load back too"


def test_a_pre_9_3_run_file_shows_with_the_windows_rules(window, tmp_path_factory):
    frames, order, out = _frames()
    path = RF.write_run_file(tmp_path_factory.mktemp("old") / "old.tsfh.parquet", frames,
                             order, report=out.report, kind="scan", source="cli", name="old")
    assert "color_rules" not in RF.read_run_meta(path)
    window._apply_color_rules(_teal(), rerender=False)
    assert window.open_saved_run(path)
    assert _names(window.results_table.color_rules) == ["teal symbols"]


def test_a_cli_styled_file_opens_with_the_specs_rules(window, store, tmp_path_factory):
    out = tmp_path_factory.mktemp("cli") / "momo.csv"
    R.run_spec({"spec_version": 1, "base": {"preset": "gain 1m3m"}, "color_rules": [TEAL]},
               out_path=out, styled=True)
    window._apply_color_rules(C.default_rules(), rerender=False)
    assert window.open_saved_run(out.with_name("momo.tsfh.parquet"))
    assert _names(window.results_table.color_rules) == ["teal symbols"]
    # The Excel export while viewing uses what is on screen.
    assert json.dumps(C.rules_to_json(window.results_table.color_rules))
