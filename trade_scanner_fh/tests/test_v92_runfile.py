"""9.2.0: styled run files (`runfile.py`) keep EVERY column of every period,
including the hidden styling columns, and come back as the same values."""
from __future__ import annotations

import math
from datetime import date

import numpy as np
import pandas as pd
import pytest

from trade_scanner_fh import runfile as RF, runspec as R
from .test_v9_runspec import store  # noqa: F401  (fixture)


def _same(a, b) -> bool:
    if isinstance(a, float) and isinstance(b, float) and math.isnan(a) and math.isnan(b):
        return True
    if _missing(a) and _missing(b):
        return True
    if isinstance(a, dict) and isinstance(b, dict):
        return a.keys() == b.keys() and all(_same(a[k], b[k]) for k in a)
    if isinstance(a, (list, tuple)) and isinstance(b, (list, tuple)):
        return type(a) is type(b) and len(a) == len(b) and all(_same(x, y) for x, y in zip(a, b))
    if isinstance(a, (np.floating, float)) and isinstance(b, (np.floating, float)):
        return float(a) == float(b) or (math.isinf(a) and a == b)
    return a == b


def _missing(v):
    try:
        return v is None or (not isinstance(v, (str, dict, list, tuple, set)) and pd.isna(v))
    except (TypeError, ValueError):
        return False


def _frames_equal(a: pd.DataFrame, b: pd.DataFrame):
    assert list(a.columns) == list(b.columns)
    assert len(a) == len(b)
    for c in a.columns:
        for i, (x, y) in enumerate(zip(a[c], b[c])):
            assert _same(x, y), (c, i, x, y)


def test_tricky_values_round_trip(tmp_path):
    ts = pd.Timestamp("2026-11-05")
    f1 = pd.DataFrame({
        "symbol": ["AAA", "BBB", "CCC"],
        "pct_gain": [1.5, float("nan"), float("inf")],
        "n": [1, 2, 3],
        "flag": [True, False, True],
        "when": [ts, pd.NaT, pd.Timestamp("2025-01-02")],
        "note": ["x", None, "z"],
        "mixed": [1.25, "N/A", None],
        "_display_only_fails": [{"hv_pct": True, "adr": False}, np.nan, {"rvol": True}],
        "_earnings_aligned_dates": [["2026-11-05"], np.nan, ["2026-08-01", "2026-11-05"]],
        "_earnings_aligned_canon": [{ts: pd.Timestamp("2026-11-04")}, np.nan, np.nan],
        "odd": [{1, 2}, (3, "a"), date(2026, 1, 2)],
        "chg": ["NEW", "", ""],
    })
    f2 = f1.iloc[:1][["symbol", "pct_gain", "_display_only_fails"]].copy()
    path = RF.write_run_file(tmp_path / "x.tsfh.parquet", {"1M": f1, "3M": f2}, ["1M", "3M"],
                             report={"ok": True, "periods": [{"label": "1M"}]},
                             kind="scan", source="window", name="gain")
    assert not list(tmp_path.glob(".*tmp")), "no temp file left behind"
    run = RF.read_run_file(path)
    assert run.period_order == ["1M", "3M"]
    _frames_equal(run.frames["1M"], f1)
    _frames_equal(run.frames["3M"], f2.reset_index(drop=True))
    assert run.report == {"ok": True, "periods": [{"label": "1M"}]}
    assert run.meta["source"] == "window" and run.meta["name"] == "gain"
    assert set(run.meta["encoded"]) >= {"_display_only_fails", "_earnings_aligned_dates",
                                        "_earnings_aligned_canon", "odd", "mixed"}
    assert "note" not in run.meta["encoded"], "plain text stays plain text"


def test_meta_without_reading_rows_and_plain_parquet_is_not_a_run_file(tmp_path):
    p = RF.write_run_file(tmp_path / "a.tsfh.parquet", {"1D": pd.DataFrame({"symbol": ["A"]})},
                          ["1D"], kind="lookup", source="cli", name="look")
    meta = RF.read_run_meta(p)
    assert meta["kind"] == "lookup" and meta["rows"] == {"1D": 1}
    assert RF.is_run_file(p)
    plain = tmp_path / "plain.parquet"
    pd.DataFrame({"symbol": ["A"]}).to_parquet(plain)
    assert not RF.is_run_file(plain) and RF.read_run_meta(plain) is None
    assert not RF.is_run_file(tmp_path / "missing.parquet")
    with pytest.raises(ValueError):
        RF.read_run_file(plain)


@pytest.mark.parametrize("given,expect", [
    ("C:/r/momo.csv", "momo.tsfh.parquet"), ("C:/r/momo.xlsx", "momo.tsfh.parquet"),
    ("C:/r/momo.parquet", "momo.tsfh.parquet"), ("C:/r/momo.tsfh.parquet", "momo.tsfh.parquet"),
])
def test_styled_path_for(given, expect):
    assert RF.styled_path_for(given).name == expect


def test_real_scan_frames_round_trip(store, tmp_path_factory):
    """A real scan (Display Only rows mark red-on-fail cells) comes back
    cell for cell, hidden columns included."""
    out = R.run_spec({"spec_version": 1, "base": {"preset": "gain 1m3m"},
                      "indicators": {"hv_pct": {"mode": "display", "max_pct": 5},
                                     "adr": {"mode": "display", "min_pct": 50}}})
    frames = {lbl: out.frames[lbl] for lbl in out.period_order}
    assert any("_display_only_fails" in df.columns and df["_display_only_fails"].notna().any()
               for df in frames.values()), "the fixture should produce red-on-fail cells"
    p = RF.write_run_file(tmp_path_factory.mktemp("rf") / "r.tsfh.parquet", frames,
                          out.period_order, report=out.report)
    run = RF.read_run_file(p)
    assert run.period_order == out.period_order
    for lbl in out.period_order:
        _frames_equal(run.frames[lbl], frames[lbl].reset_index(drop=True))
    assert run.report["resolved"] == out.report["resolved"]


# ── 9.2.0 Phase B: --styled from the command line and background jobs ────

def test_cli_styled_writes_the_in_app_file_beside_the_results(store, tmp_path_factory, capsys):
    import json
    from trade_scanner_fh import cli
    out = tmp_path_factory.mktemp("styled") / "momo.csv"
    assert cli.main(["scan", "--preset", "gain 1m3m", "--out", str(out), "--styled",
                     "--quiet"]) == 0
    rep = json.loads(capsys.readouterr().out)
    styled = out.with_name("momo.tsfh.parquet")
    assert out.is_file() and out.with_name("momo.report.json").is_file() and styled.is_file()
    assert rep["outputs"]["styled"] == str(styled)
    run = RF.read_run_file(styled)
    assert run.meta["source"] == "cli" and run.meta["name"] == "gain 1m3m"
    assert run.report["resolved"] == rep["resolved"]
    assert all("chg" not in f.columns for f in run.frames.values()), "first run: no Chg"
    # The ordinary outputs are unchanged by --styled (no hidden columns in the CSV).
    assert not any(c.startswith("_") for c in pd.read_csv(out).columns)
    # A second run compares with the first: Chg says which tickers are new.
    assert cli.main(["scan", "--preset", "gain 1m3m", "--out", str(out), "--styled",
                     "--quiet"]) == 0
    capsys.readouterr()
    run2 = RF.read_run_file(styled)
    for lbl, f in run2.frames.items():
        if len(f):
            assert set(f["chg"]) <= {"NEW", ""}


def test_styled_needs_an_output_path(store):
    with pytest.raises(R.SpecError, match="--styled needs an output path"):
        R.run_spec({"spec_version": 1, "base": {"preset": "gain 1m3m"}}, styled=True)


def test_a_job_keeps_styled_and_names_the_file_after_itself(store, tmp_path_factory,
                                                           monkeypatch):
    import os
    from trade_scanner_fh import jobs, notify
    monkeypatch.setattr(notify, "toast", lambda *a, **k: True)
    res = tmp_path_factory.mktemp("job") / "nightly.csv"
    argv = jobs.normalize_argv(["scan", "--preset", "gain 1m3m", "--out", str(res),
                                "--styled", "--toast"], name="Nightly")
    assert argv[-1] == "--styled" and "--toast" not in argv
    jobs.save_jobs([jobs.Job(name="Nightly", argv=argv)])
    monkeypatch.delenv(R.JOB_ENV, raising=False)
    assert jobs.run_job("Nightly") == 0
    run = RF.read_run_file(res.with_name("nightly.tsfh.parquet"))
    assert run.meta["source"] == "job" and run.meta["name"] == "Nightly"
    assert R.JOB_ENV not in os.environ, "the job's name does not leak past its run"


def test_the_job_form_round_trips_the_styled_box(_qapp):
    from trade_scanner_fh import jobs
    from trade_scanner_fh.gui.jobs_tab import JobEntryDialog, build_argv
    assert build_argv("preset", preset="p", styled=True) == ["scan", "--preset", "p", "--styled"]
    assert build_argv("backtest", path="c.json", styled=True) == ["backtest", "--config", "c.json"]
    job = jobs.Job(name="S", argv=["scan", "--preset", "p", "--out", "C:\r.csv", "--styled"])
    dlg = JobEntryDialog(["p"], job=job)
    assert dlg.chk_styled.isChecked() and dlg.argv() == job.argv
    assert dlg._form.isRowVisible(dlg.chk_styled)
    dlg.combo_kind.setCurrentIndex(2)                       # backtest: no in-app file option
    assert not dlg._form.isRowVisible(dlg.chk_styled)
    dlg.close()
