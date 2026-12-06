"""9.3.0 (BUG-9.2.0-01): a run made in the window writes the command line's
report.

9.2.0's Command tab `scan --out` (and every saved app run) wrote a short
report built for the Runs tab: no funnel, notes, warnings, timings, store
counts or lookup section, and `started` was the time the file was written.
Pinned here: the same spec through the CLI and through the Command tab gives
reports with the same keys, the same funnel and the same values (timings
aside); `started` is when the scan began; a scan typed in the window and
saved for the Runs tab carries the full report too.
"""
from __future__ import annotations

import json
import time
from datetime import datetime

import pytest

from trade_scanner_fh import runfile as RF, runs_index as RI, runspec as R
from trade_scanner_fh.gui import app_runs as AR
from .test_v9_runspec import _select, store, window  # noqa: F401  (fixtures)

SPEC = {"spec_version": 1, "base": {"preset": "gain 1m3m"},
        "indicators": {"hv_pct": {"mode": "display", "max_pct": 5}}}
LOOKUP = {"spec_version": 1, "base": {"preset": "gain 1m3m"},
          "universe": {"tickers": ["AAA", "BBB", "NOPE"]}}
TIMING = {"started", "elapsed_sec"}
EXTRA = {"name", "source"}          # the window's report adds these two


@pytest.fixture
def held(window, monkeypatch):
    """The window's worker launches are kept, not started: the test runs them
    synchronously (`_drain`), exactly as the thread would."""
    workers = []

    def start(worker, **connections):
        for signal_name, slot in connections.items():
            getattr(worker, signal_name).connect(slot)
        workers.append(worker)
        return worker
    monkeypatch.setattr(window, "_start_worker", start)
    return workers


def _drain(workers, *, wait=0.0):
    assert workers, "a scan worker was launched"
    if wait:
        time.sleep(wait)
    while workers:
        workers.pop(0).run()


def _cli_report(spec_file, out):
    R.run_spec(spec_file, out_path=out)
    return json.loads(out.with_name(out.stem + ".report.json").read_text("utf-8"))


def _command_report(window, held, spec_file, out, *, wait=0.0):
    p = window.command_panel
    p.submit(f'scan --spec "{spec_file}" --out "{out}"')
    assert p.busy(), "\n".join(p.output.toPlainText().splitlines()[-5:])
    _drain(held, wait=wait)
    assert not p.busy()
    return json.loads(out.with_name(out.stem + ".report.json").read_text("utf-8"))


def _untimed(periods):
    return [{k: v for k, v in p.items() if k != "elapsed_sec"} for p in periods]


def _assert_same(cli, cmd):
    assert set(cli) <= set(cmd), f"missing from the Command tab: {set(cli) - set(cmd)}"
    assert set(cmd) - set(cli) <= EXTRA
    for key in set(cli) - TIMING - {"outputs", "store", "periods"}:
        assert cmd[key] == cli[key], key
    assert {k: v for k, v in cmd["store"].items()} == cli["store"]
    assert _untimed(cmd["periods"]) == _untimed(cli["periods"])
    assert all(isinstance(p["elapsed_sec"], float) for p in cmd["periods"])


def test_the_command_tab_writes_the_command_lines_report(window, held, store,
                                                         tmp_path_factory):
    root = tmp_path_factory.mktemp("parity")
    spec_file = root / "momo.json"
    spec_file.write_text(json.dumps(SPEC), "utf-8")
    cli = _cli_report(spec_file, root / "cli" / "momo.csv")
    cmd = _command_report(window, held, spec_file, root / "cmd" / "momo.csv")
    _assert_same(cli, cmd)
    for a, b in zip(cli["periods"], cmd["periods"]):
        assert a["funnel"] and b["funnel"] == a["funnel"], a["label"]
        assert set(b) == set(a)
        assert (b["rows"], b["symbols"], b["start"], b["end"]) == (
            a["rows"], a["symbols"], a["start"], a["end"])
    assert cmd["spec_file"] == str(spec_file) and cmd["base_preset"] == "gain 1m3m"
    assert cmd["source"] == "command" and cmd["name"] == "momo"
    assert cmd["store"]["scanned_symbols"] > 0 and cmd["store"]["cached_symbols"] > 0
    # The Runs tab shows it as a Command-tab run, and its report page has the funnel.
    from trade_scanner_fh.gui.runs_tab import report_markdown
    assert "| Stage | Before | Passed |" in report_markdown(cmd, "momo")
    entries = RI.discover([root / "cmd"])
    assert any(e.source == "command" for e in entries)


def test_started_is_when_the_scan_began_not_when_the_file_was_written(
        window, held, store, tmp_path_factory):
    root = tmp_path_factory.mktemp("started")
    spec_file = root / "momo.json"
    spec_file.write_text(json.dumps(SPEC), "utf-8")
    before = datetime.now().replace(microsecond=0)
    cmd = _command_report(window, held, spec_file, root / "momo.csv", wait=1.5)
    started = datetime.fromisoformat(cmd["started"])
    assert before <= started
    assert cmd["elapsed_sec"] >= 1.4, "the wait before the scan ran counts"
    written = datetime.fromtimestamp((root / "momo.report.json").stat().st_mtime)
    assert (written - started).total_seconds() >= 1.0


def test_a_command_tab_lookup_writes_the_lookup_section(window, held, store,
                                                        tmp_path_factory):
    root = tmp_path_factory.mktemp("lookup")
    spec_file = root / "look.json"
    spec_file.write_text(json.dumps(LOOKUP), "utf-8")
    cli = _cli_report(spec_file, root / "cli" / "look.csv")
    cmd = _command_report(window, held, spec_file, root / "cmd" / "look.csv")
    _assert_same(cli, cmd)
    assert cmd["kind"] == "lookup" and cmd["lookup"] == cli["lookup"]
    assert [r["typed"] for r in cmd["lookup"]["requested"]] == ["AAA", "BBB", "NOPE"]


def test_a_scan_typed_in_the_window_saves_the_full_report(window, held, store):
    _select(window, "gain 1m3m")
    window._run_scan()
    _drain(held)
    AR._last_thread and AR._last_thread.join(30)
    saved = sorted(AR.app_runs_dir().glob("*_window_*.tsfh.parquet"))
    assert saved, "the run was saved for the Runs tab"
    rep = RF.read_run_file(saved[-1]).report
    assert rep["source"] == "window" and rep["kind"] == "scan"
    assert all(p["funnel"] for p in rep["periods"])
    assert rep["started"] == window._run_meta["started"]
    assert rep["store"]["scanned_symbols"] == len(window._run_meta["symbols"])
    assert rep["spec_file"] is None and rep["base_preset"] is None


def test_without_a_result_the_short_report_is_still_written(window):
    """A window with no recorded run (a test double, an old path) still gets
    a report — the 9.2.0 form, named and sourced."""
    window.__dict__.pop("_run_meta", None)
    window.__dict__.pop("_last_scan_result", None)
    rep = AR.window_report(window, lookup=False, name="x", source="window")
    assert rep["name"] == "x" and rep["source"] == "window" and "periods" in rep
