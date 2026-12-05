"""v9.0.0 Phase 8: run spec, headless CLI, GUI spec loading.

What is pinned here (each against the GUI's own behaviour, not a constant):

* the Qt-free panel (`panel_state`) restores a preset exactly as the real
  panel does — defaults, the Filter / Display mutex, Qt's rounding and
  clamping, migrations — proven on hand cases and a random fuzz;
* resolution precedence: defaults -> base preset -> spec, only keys present
  override;
* validation messages name the key and list what is valid;
* every preset-expressible setting round-trips panel -> spec -> panel, and
  Run From Spec lands on the window exactly what the CLI resolves;
* a CLI scan equals the GUI's scan, cell for cell (scan and lookup);
* read-only: the store's bytes are unchanged by validate / scan / describe,
  and writes (the passer revisions refresh) are refused without
  allow_writes;
* `describe` covers every registry entry; the CLI imports no Qt.
"""
from __future__ import annotations

import hashlib
import json
import os
import random
import subprocess
import sys
from datetime import date, timedelta
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from trade_scanner_fh import (cli, config, data_engine, panel_state as PS,
                              periods, runspec as R, scanner as S, scoring as SC)
from trade_scanner_fh.filters import registry as REG

TESTS = Path(__file__).resolve().parent
ROOT = TESTS.parent.parent

# ═════════════════════════════════════════════════════════════════════════
# the Qt-free panel
# ═════════════════════════════════════════════════════════════════════════


@pytest.fixture(scope="module")
def panel(_qapp):
    from trade_scanner_fh.gui.widgets import IndicatorPanel
    return IndicatorPanel()


def test_defaults_match_the_real_panel(panel):
    assert PS.default_entries() == panel._row_defaults
    assert list(PS.default_entries()) == list(panel._row_defaults)


@pytest.mark.parametrize("decimals", [0, 1, 2, 3])
def test_qt_round_matches_qdoublespinbox(_qapp, decimals):
    from PyQt6.QtWidgets import QDoubleSpinBox
    sb = QDoubleSpinBox()
    sb.setRange(-1e9, 1e9)
    sb.setDecimals(decimals)
    values = [0.125, 0.375, 2.5, 3.5, -0.125, -2.5, 1.005, 2.675, 0.045,
              0.055, 1.0 / 3.0, 12345.6789, 0.05, 0.15, 0.25, 0.35, 99.995]
    rng = random.Random(decimals)
    values += [round(rng.uniform(-1000, 1000), rng.randint(0, 6)) for _ in range(300)]
    for v in values:
        sb.setValue(v)
        assert PS.qt_round(v, decimals) == sb.value(), (v, decimals)


def test_int_and_float_controls_clamp_like_qt(_qapp):
    from PyQt6.QtWidgets import QSpinBox
    prm = REG.get("hv_pct").param("lookback")          # int 2..504
    assert PS.normalize(prm, 9999) == prm.max
    assert PS.normalize(prm, -5) == prm.min
    sb = QSpinBox()
    with pytest.raises(TypeError):
        sb.setValue(20.5)                              # PyQt6 takes ints only
    with pytest.raises(PS.InvalidValue):
        PS.normalize(prm, 20.5)
    fprm = REG.get("hv_pct").param("max_pct")          # float 0..100, 2 dp
    assert PS.normalize(fprm, 250.0) == 100.0
    assert PS.normalize(fprm, 12.3456) == 12.35


def test_filter_and_display_are_a_mutex_and_display_wins():
    row = PS.new_rows()["hv_pct"]
    row.set_enabled(True)
    row.set_value("display_only", True)
    assert (row.enabled, row.display_only, row.mode) == (False, True, "display")
    row.set_enabled(True)                     # Filter on -> Display off
    assert (row.enabled, row.display_only, row.mode) == (True, False, "filter")


def test_unknown_combo_value_keeps_the_current_choice():
    row = PS.new_rows()["surge"]
    row.set_value("mode", "ignition")
    row.set_value("mode", "nonsense")
    assert row.value("mode") == "ignition"


def _random_entries(rng: random.Random, *, reachable: bool = False) -> dict:
    """A random, partly invalid `indicators` block (what a hand-edited or
    old preset can hold). `reachable`: only what the GUI itself can save
    (an Info row's Filter toggle is disabled, so never ticked)."""
    out = {}
    specs = PS.row_specs()
    for spec in rng.sample(specs, k=rng.randint(1, len(specs))):
        entry = {}
        if rng.random() < 0.9:
            entry["enabled"] = rng.random() < 0.5
        if rng.random() < 0.7:
            entry["display_only"] = rng.random() < 0.4
        for prm in spec.params:
            if rng.random() < 0.5:
                continue
            lo, hi = PS.bounds(prm)
            if prm.kind == "checkbox":
                entry[prm.name] = rng.random() < 0.5
            elif prm.kind == "combo":
                vals = PS.choice_values(prm) + ["__bogus__"]
                entry[prm.name] = rng.choice(vals)
            elif prm.kind == "int":
                entry[prm.name] = rng.randint(lo - 3, hi + 3)
            elif prm.kind == "multi":                    # v9.0.0 Phase 11
                pool = ["Technology", "technology", " Energy ", "", "My Group", 7, None]
                entry[prm.name] = (rng.sample(pool, k=rng.randint(0, 4))
                                   if rng.random() < 0.85 else rng.choice([5, "Utilities"]))
            else:
                span = (hi - lo) or 1.0
                entry[prm.name] = round(rng.uniform(lo - 0.05 * span,
                                                    hi + 0.05 * span), rng.randint(0, 4))
        if rng.random() < 0.05:
            entry["no_such_control"] = 1
        out[spec.key] = entry
    if "surge" in out and rng.random() < 0.5:
        out["surge"].pop("mode", None)
        out["surge"]["use_hl"] = rng.random() < 0.5
    if reachable:
        for spec in PS.row_specs():
            if spec.panel_hook == R.INFO_ROW_HOOK and spec.key in out:
                out[spec.key]["enabled"] = False
    return out


@pytest.mark.parametrize("seed", range(25))
def test_fuzz_qt_free_restore_equals_the_real_panel(panel, seed):
    """Random (often invalid) preset blocks restored onto the real panel and
    onto `panel_state` give the same saved form and the same ScanParams —
    from a random previous panel state, as a session would have."""
    rng = random.Random(seed)
    # The panel is shared by every seed; start it where `new_rows()` starts
    # (v9.0.0 Phase 11: a bad combo in both blocks otherwise kept the PREVIOUS
    # seed's value on the panel only — a harness leak, not a restore bug).
    panel.from_dict(PS.default_entries())
    session = _random_entries(rng)                 # an earlier preset first:
    panel.from_dict(session)                       # a bad combo value keeps
    rows = PS.new_rows()                           # what it left behind
    PS.apply_indicators(rows, session)
    block = _random_entries(rng)
    version = rng.choice([None, 0, 5, 6, 7, 8])
    panel.from_dict(block, preset_version=version)
    PS.apply_indicators(rows, block, preset_version=version)
    assert PS.rows_to_dict(rows) == panel.to_dict()
    s, e = date(2026, 1, 2), date(2026, 6, 1)
    assert panel.build_scan_params(s, e) == S.ScanParams(
        start_date=s, end_date=e, **PS.scan_kwargs(rows))


# ═════════════════════════════════════════════════════════════════════════
# validation
# ═════════════════════════════════════════════════════════════════════════

def _errs(spec) -> str:
    return "\n".join(R.validate(spec))


def test_a_minimal_spec_is_valid():
    assert R.validate({"spec_version": 1}) == []


def test_top_level_problems():
    assert "spec_version: missing" in _errs({})
    assert "not supported" in _errs({"spec_version": 2})
    msg = _errs({"spec_version": 1, "windows": {}})
    assert 'windows: unknown key (did you mean "window"?)' in msg
    assert "valid keys: spec_version, description, base, window" in msg
    assert "must be an object" in _errs([1, 2])


def test_family_and_setting_problems_name_the_key_and_list_what_is_valid():
    msg = _errs({"spec_version": 1, "indicators": {"hv_pctt": {"mode": "filter"}}})
    assert 'indicators.hv_pctt: unknown family (did you mean "hv_pct"?)' in msg
    msg = _errs({"spec_version": 1, "indicators": {"hv_pct": {"max": 25}}})
    assert 'indicators.hv_pct.max: unknown setting (did you mean "max_pct"?)' in msg
    assert "lookback (whole number 2..504, default 20)" in msg
    assert "max_pct (number 0.0..100.0, 2 decimals, default 100.0)" in msg
    assert "mode (off|filter|display)" in msg
    msg = _errs({"spec_version": 1, "indicators": {"hv_pct": {"lookback": 600}}})
    assert "indicators.hv_pct.lookback: 600 is out of range — whole number 2..504" in msg
    msg = _errs({"spec_version": 1, "indicators": {"hv_pct": {"lookback": 20.0}}})
    assert "must be a whole number 2..504" in msg
    msg = _errs({"spec_version": 1, "indicators": {"hv_pct": {"max_pct": "25"}}})
    assert "indicators.hv_pct.max_pct: must be a number" in msg
    msg = _errs({"spec_version": 1, "indicators": {"hv_pct": {"mode": "on"}}})
    assert 'one of: "off", "filter", "display"' in msg
    msg = _errs({"spec_version": 1, "indicators": {"surge": {"surge_mode": "fast"}}})
    assert '"trend", "ignition", "close", "high_low"' in msg
    msg = _errs({"spec_version": 1, "indicators": {"hv_pct": {"enabled": True}}})
    assert "indicators.hv_pct.enabled: unknown setting" in msg


def test_family_modes_follow_the_panel():
    info = next(s for s in PS.row_specs() if s.panel_hook == R.INFO_ROW_HOOK)
    msg = _errs({"spec_version": 1, "indicators": {info.key: {"mode": "filter"}}})
    assert "an Info field is shown, never filtered" in msg
    assert R.validate({"spec_version": 1,
                       "indicators": {info.key: {"mode": "display"}}}) == []
    no_display = [s for s in PS.row_specs() if not s.display_only_supported]
    for spec in no_display:
        msg = _errs({"spec_version": 1, "indicators": {spec.key: {"mode": "display"}}})
        assert "has no Display Only" in msg


def test_a_setting_called_mode_goes_by_its_field_name():
    """Surge and Earnings Reaction have their own "mode" — in a spec they are
    `surge_mode` / `er_reaction_mode`, and "mode" is always off/filter/display."""
    names = {s.key: [R.setting_name(p) for p in s.params] for s in PS.row_specs()}
    assert "surge_mode" in names["surge"] and "mode" not in names["surge"]
    assert "er_reaction_mode" in names["er_reaction"]
    assert R.validate({"spec_version": 1, "indicators": {
        "surge": {"mode": "filter", "surge_mode": "ignition"}}}) == []
    res = R.resolve({"spec_version": 1, "indicators": {
        "surge": {"mode": "filter", "surge_mode": "ignition"}}}, latest=date(2026, 11, 6))
    row = res.rows["surge"]
    assert row.mode == "filter" and row.value("mode") == "ignition"
    assert res.params_list[0][1].surge_mode == "ignition"
    spec = R.spec_from_state(res.settings, res.rows)
    assert spec["indicators"]["surge"]["mode"] == "filter"
    assert spec["indicators"]["surge"]["surge_mode"] == "ignition"


def test_window_problems():
    msg = _errs({"spec_version": 1, "window": {"timeframes": ["2M"]}})
    assert 'window.timeframes[0]: "2M" is not valid' in msg
    assert '"1D", "1W", "1M", "3M", "6M"' in msg
    assert "must be a date" in _errs({"spec_version": 1, "window": {"start": "2026/01/01"}})
    assert R.validate({"spec_version": 1, "window": {"end": "latest"}}) == []
    msg = _errs({"spec_version": 1, "window": {"sequenced": {"start": "2026-01-01"}}})
    assert "window.sequenced.end: missing" in msg
    msg = _errs({"spec_version": 1, "window": {
        "timeframes": ["1M"],
        "sequenced": {"start": "2026-01-01", "end": "latest", "n": 1, "unit": "months"}}})
    assert "cannot be combined with window.timeframes" in msg


def test_score_and_output_problems():
    msg = _errs({"spec_version": 1, "score": {"method": "sum",
                                              "factors": [{"column": "pct_gian"}]}})
    assert 'score.method: "sum" is not valid' in msg
    assert 'score.factors[0].column: "pct_gian" is not a numeric result column ' \
           '(did you mean "pct_gain"?)' in msg
    msg = _errs({"spec_version": 1, "score": {"factors": [
        {"column": "pct_gain"}, {"column": "pct_gain", "weight": 50}]}})
    assert "listed twice" in msg and "50 is out of range" in msg
    assert "gain_start_date" not in R.factor_columns()         # a date
    msg = _errs({"spec_version": 1, "output": {"path": "x.csv", "format": "xlsx"}})
    assert "does not match the path's extension" in msg
    msg = _errs({"spec_version": 1, "output": {"path": "x.txt"}})
    assert "no recognised extension" in msg


# ═════════════════════════════════════════════════════════════════════════
# a small store the GUI and the CLI both scan
# ═════════════════════════════════════════════════════════════════════════

SYMS = ["AAA", "BBB", "CCC", "DDD", "EEE", "FFF", "GGG", "HHH", "III", "JJJ",
        "ETF1", "ADR1"]
LATEST = date(2026, 11, 6)


def _bars(seed, *, start="2025-01-02", end="2026-11-06", vol=2e6):
    days = pd.bdate_range(start, end)
    rng = np.random.default_rng(seed)
    drift = 0.002 * (seed % 5 - 1)
    c = 30.0 * np.exp(np.cumsum(rng.normal(drift, 0.03, len(days))))
    c = np.maximum(c, 1.5)
    df = pd.DataFrame({"Open": c * 0.99, "High": c * 1.03, "Low": c * 0.97,
                       "Close": c.astype("float32"),
                       "Volume": vol * (1 + 0.5 * rng.random(len(days))),
                       "Stock Splits": 0.0}, index=days)
    df.index.name = "Date"
    return df


PRESETS = {
    "gain 1m3m": {
        "_preset_version": 8,
        "indicators": {"pct_gain": {"enabled": True, "min_gain": 5.0},
                       "adr": {"enabled": False, "display_only": True},
                       "hv_pct": {"enabled": False, "display_only": True}},
        "timeframe_days": [30, 90], "custom_range": False,
        "start_date": "2026-01-01", "end_date": "2026-06-01",
        "include_etf": False, "include_adr": False,
        "omit_earlier_period_hits": True,
        "score_config": {"enabled": True, "keep_top_n": 4,
                         "factors": [{"column": "pct_gain", "direction": "higher"},
                                     {"column": "hv_pct", "direction": "lower"}]},
    },
    "custom only": {
        "indicators": {"rvol": {"enabled": False, "display_only": True},
                       "surge": {"enabled": False, "use_hl": True}},
        "timeframe_days": [], "custom_range": True,
        "start_date": "2026-05-01", "end_date": "2026-09-01",
        "include_etf": True,
    },
    "sequenced": {
        "_preset_version": 8,
        "indicators": {"pct_gain": {"enabled": True, "min_gain": 0.0}},
        "sequenced_run": True, "timeframe_days": [30], "custom_range": True,
        "sequenced_cfg": {"start": "2026-07-01", "end": "2026-11-06",
                          "n": 1, "unit": "months"},
        "start_date": "2026-07-01", "end_date": "2026-11-06",
    },
    "legacy v3": {                               # unstamped; v3 / pre-v4 keys
        "indicators": {"pct_gain": {"enabled": True, "min_gain": 2.0},
                       "surge": {"enabled": False, "use_hl": False}},
        "earnings_only_mode": True,              # v3: sets both v4 toggles
        "timeframe_days": [30, 45],              # 45: not a toolbar window
        "ipo_mode": False, "ipo_max_days": 999,  # clamped to 252, off
        "include_etf": True, "include_adr": False,
        "start_date": "2026-03-01", "end_date": "2026-06-15",
    },
}


@pytest.fixture
def store(fake_scan_cache, monkeypatch):
    data_engine.clear_ohlcv_cache()
    root = fake_scan_cache
    for i, sym in enumerate(SYMS):
        _bars(i + 1).to_parquet(root / "ohlcv" / f"{sym}.parquet")
    pd.DataFrame({"symbol": SYMS,
                  "etf": [s == "ETF1" for s in SYMS],
                  "adr": [s == "ADR1" for s in SYMS]}).to_csv(root / "universe.csv",
                                                              index=False)
    (root / "greylist.txt").write_text("JJJ", encoding="utf-8")
    (root / "presets").mkdir()
    for name, data in PRESETS.items():
        (root / "presets" / f"{name}.json").write_text(json.dumps(data), "utf-8")
    from trade_scanner_fh.gui import main_window as mw
    monkeypatch.setattr(mw, "PRESETS_DIR", None)
    yield root
    data_engine.clear_ohlcv_cache()


@pytest.fixture
def window(_qapp, store):
    from trade_scanner_fh.gui import main_window as mw
    win = mw.MainWindow()
    win._universe_df = mw.load_universe()
    cached = mw.cached_symbols()
    win._symbols = [s for s in win._universe_df["symbol"] if s in cached]
    win._greylist = periods.load_greylist()
    win._latest_data_date_cache = None
    yield win
    win.close()


def _select(win, name):
    win._refresh_preset_list()
    win.preset_combo.setCurrentText(name)
    assert win._load_preset()


def _gui_params(win):
    labeled, sequenced = win._scan_timeframes()
    return labeled, sequenced, win._scan_params_list(labeled)


def _gui_scan(win, *, lookup=None, display_only=False):
    """What the GUI's Scan (or Lookup) button runs, synchronously."""
    from trade_scanner_fh.gui.workers import ScanWorker
    labeled, sequenced, plist = _gui_params(win)
    if lookup is None:
        symbols = win._filtered_symbols()
        omit = win.chk_omit_intra_run.isChecked()
    else:
        from trade_scanner_fh.tickers import resolve_tickers
        symbols = [c for _t, c in resolve_tickers(lookup, data_engine.cached_symbols()) if c]
        plist = [(lbl, S.lookup_params(p, display_only=display_only)[0])
                 for lbl, p in plist]
        omit = win.chk_omit_intra_run.isChecked() and not display_only
    held = []
    w = ScanWorker(symbols, plist, sequenced=sequenced, omit_intra_run=omit,
                   lookup=lookup is not None)
    w.finished.connect(held.append)
    w.run()
    return held[0]


def _same_frames(gui_res, out):
    assert list(gui_res.period_order) == list(out.period_order)
    for lbl in out.period_order:
        a = gui_res.period_results[lbl].reset_index(drop=True)
        b = out.frames[lbl].reset_index(drop=True)
        pd.testing.assert_frame_equal(a, b, check_exact=True)


# ═════════════════════════════════════════════════════════════════════════
# resolution precedence
# ═════════════════════════════════════════════════════════════════════════

def test_defaults_are_the_gui_at_launch(window):
    """No base, no keys: the panel's defaults and the toolbar as it opens
    (no timeframe ticked -> the Start..End pickers' window)."""
    res = R.resolve({"spec_version": 1}, latest=LATEST)
    st = res.settings
    assert (st.include_etf, st.include_adr, st.ipo_mode, st.ipo_max_days) == (
        window.chk_include_etf.isChecked(), window.chk_include_adr.isChecked(),
        window.chk_ipo_mode.isChecked(), window.spin_ipo_days.value())
    assert st.start == periods_date(window.date_start)
    assert not any(c.isChecked() for c in window.tf_checks.values())
    assert res.labeled_tfs == [(f"{st.start} → {LATEST}", st.start, LATEST)]
    from trade_scanner_fh.gui.widgets import IndicatorPanel
    fresh = IndicatorPanel()
    assert res.params_list[0][1] == fresh.build_scan_params(
        st.start, LATEST, score_config=SC.ScoreConfig().to_json())


def periods_date(qdate_edit):
    q = qdate_edit.date()
    return date(q.year(), q.month(), q.day())


@pytest.mark.parametrize("name", list(PRESETS))
def test_a_base_preset_resolves_as_the_gui_loads_it(window, store, name):
    _select(window, name)
    labeled, sequenced, plist = _gui_params(window)
    res = R.resolve({"spec_version": 1, "base": {"preset": name}},
                    latest=window._latest_data_date())
    assert res.latest == LATEST
    assert res.labeled_tfs == labeled
    assert res.sequenced == sequenced
    assert res.params_list == plist
    st = res.settings
    assert st.omit_earlier_period_hits == window.chk_omit_intra_run.isChecked()
    assert (st.include_etf, st.include_adr, st.ipo_mode, st.ipo_max_days) == (
        window.chk_include_etf.isChecked(), window.chk_include_adr.isChecked(),
        window.chk_ipo_mode.isChecked(), window.spin_ipo_days.value())
    assert (st.earnings_dates_only, st.earnings_data_only) == (
        window.chk_earnings_dates_only.isChecked(),
        window.chk_earnings_data_only.isChecked())
    assert st.timeframe_days == sorted(d for d, c in window.tf_checks.items()
                                       if c.isChecked())
    assert st.start == periods_date(window.date_start)
    assert st.end == periods_date(window.date_end)


def test_a_sequenced_base_switched_off_by_the_spec(window, store):
    """Unticking Sequenced Run after loading a sequenced preset leaves no
    window ticked (the preset's timeframes were cleared on load), so the
    scan is the preset's own Start -> End."""
    _select(window, "sequenced")
    window.chk_sequenced_run.setChecked(False)            # the GUI's own slot
    labeled, sequenced, plist = _gui_params(window)
    res = R.resolve({"spec_version": 1, "base": {"preset": "sequenced"},
                     "window": {"sequenced": None}}, latest=window._latest_data_date())
    assert not sequenced and not res.sequenced
    assert res.labeled_tfs == labeled == [
        ("2026-07-01 → 2026-11-06", date(2026, 7, 1), date(2026, 11, 6))]
    assert res.params_list == plist


def test_only_keys_present_override(store):
    base = R.resolve({"spec_version": 1, "base": {"preset": "gain 1m3m"}},
                     latest=LATEST)
    over = R.resolve({"spec_version": 1, "base": {"preset": "gain 1m3m"},
                      "indicators": {"pct_gain": {"min_gain": 9.0}},
                      "window": {"timeframes": ["1W"]},
                      "score": {"keep_top_n": 2}}, latest=LATEST)
    b, o = base.rows["pct_gain"], over.rows["pct_gain"]
    assert o.mode == b.mode == "filter"                       # kept from the base
    assert o.value("min_gain") == 9.0 and b.value("min_gain") == 5.0
    for key in base.rows:                                      # untouched rows
        if key != "pct_gain":
            assert base.rows[key].to_dict() == over.rows[key].to_dict(), key
    assert [l for l, _s, _e in over.labeled_tfs] == ["1W"]
    assert over.settings.score.keep_top_n == 2
    assert over.settings.score.factors == base.settings.score.factors
    assert over.settings.omit_earlier_period_hits                 # the base's


def test_a_missing_base_lists_the_presets(store):
    with pytest.raises(R.SpecError) as ei:
        R.resolve({"spec_version": 1, "base": {"preset": "gain 1m"}}, latest=LATEST)
    msg = str(ei.value)
    assert 'no preset named "gain 1m"' in msg and '"custom only"' in msg
    assert "presets" in msg


def test_sequenced_with_consecutive_beats_is_refused():
    with pytest.raises(R.SpecError) as ei:
        R.resolve({"spec_version": 1,
                   "indicators": {"consec_eps_beats": {"mode": "filter"}},
                   "window": {"sequenced": {"start": "2026-05-01", "end": "latest",
                                            "n": 1, "unit": "months"}}}, latest=LATEST)
    assert "Consecutive Beats" in str(ei.value)


def test_sequenced_overrides_and_is_overridden_by_timeframes():
    seq = {"start": "2026-05-01", "end": "latest", "n": 2, "unit": "months"}
    r1 = R.resolve({"spec_version": 1, "window": {"sequenced": seq}}, latest=LATEST)
    assert r1.sequenced and r1.labeled_tfs[0][2] == LATEST        # "latest" end
    assert [(s0, e0) for _l, s0, e0 in r1.labeled_tfs] == S.chunk_periods(
        date(2026, 5, 1), LATEST, 2, "months")                   # the GUI's chunks
    # A base preset's Sequenced Run gives way to timeframes the spec ticks
    # (ticking a window un-ticks Sequenced Run in the GUI).
    base_seq = R.RunSettings(sequenced_run=True,
                             sequenced_cfg=(date(2026, 5, 1), LATEST, 1, "months"))
    R.apply_spec(base_seq, PS.new_rows(), {"window": {"timeframes": ["1M"]}},
                 latest=LATEST)
    assert not base_seq.sequenced and base_seq.timeframe_days == [30]


# ═════════════════════════════════════════════════════════════════════════
# GUI <-> spec
# ═════════════════════════════════════════════════════════════════════════

def _set_window(win, rng):
    """A random but GUI-reachable window state."""
    from PyQt6.QtCore import QDate
    from trade_scanner_fh.gui import run_spec_actions as A
    panel = win.indicator_panel
    panel.from_dict(_random_entries(rng, reachable=True))
    for d, chk in win.tf_checks.items():
        chk.setChecked(rng.random() < 0.4)
    win.chk_custom_range.setChecked(rng.random() < 0.3)
    s = LATEST - timedelta(days=rng.randint(10, 300))
    win.date_start.setDate(QDate(s.year, s.month, s.day))
    e = LATEST - timedelta(days=rng.choice([0, 0, 3, 40]))
    win.date_end.setDate(QDate(e.year, e.month, e.day))
    win.chk_include_etf.setChecked(rng.random() < 0.5)
    win.chk_include_adr.setChecked(rng.random() < 0.5)
    win.chk_ipo_mode.setChecked(rng.random() < 0.2)
    win.spin_ipo_days.setValue(rng.randint(1, 252))
    win.chk_earnings_dates_only.setChecked(rng.random() < 0.3)
    win.chk_earnings_data_only.setChecked(rng.random() < 0.3)
    win.chk_omit_intra_run.setChecked(rng.random() < 0.5)
    win._match_color_tolerance = rng.randint(0, 7)
    cfg = SC.ScoreConfig(enabled=rng.random() < 0.5,
                         method=rng.choice(SC.METHODS),
                         keep_top_n=rng.choice([0, 5, 30]),
                         factors=[SC.Factor("pct_gain", "higher"),
                                  SC.Factor("hv_pct", "lower", 2.0)])
    win._apply_score_config(cfg, rescore=False)
    if rng.random() < 0.25:
        win.chk_sequenced_run.blockSignals(True)
        win.chk_sequenced_run.setChecked(True)
        win.chk_sequenced_run.blockSignals(False)
        win._sequenced_cfg = (LATEST - timedelta(days=120), LATEST, 1, "months")
        for chk in win.tf_checks.values():
            chk.setChecked(False)
        win.chk_custom_range.setChecked(False)
        for key in ("consec_eps_beats", "consec_rev_beats"):
            panel.rows[key].set_enabled(False)
    else:
        win.chk_sequenced_run.blockSignals(True)
        win.chk_sequenced_run.setChecked(False)
        win.chk_sequenced_run.blockSignals(False)
    return A


@pytest.mark.parametrize("seed", range(8))
def test_panel_to_spec_to_panel_round_trips(window, seed):
    """Save Run Spec, then resolve that spec: the same periods and the same
    ScanParams as the window it came from — and Run From Spec puts that
    window back."""
    rng = random.Random(1000 + seed)
    A = _set_window(window, rng)
    labeled, sequenced, plist = _gui_params(window)
    spec = A.spec_from_window(window)
    assert R.validate(spec) == []
    res = R.resolve(json.loads(json.dumps(spec)), latest=window._latest_data_date())
    assert res.labeled_tfs == labeled and res.sequenced == sequenced
    assert res.params_list == plist
    before = window.indicator_panel.to_dict()
    window.indicator_panel.from_dict(_random_entries(rng))      # scramble
    window.tf_checks[1].setChecked(not window.tf_checks[1].isChecked())
    window._match_color_tolerance = (window._match_color_tolerance + 3) % 8
    assert A.apply_spec(window, spec, name="t") is not None
    assert window.indicator_panel.to_dict() == before
    assert _gui_params(window) == (labeled, sequenced, plist)


def test_save_run_spec_lists_only_families_that_differ(window, tmp_path):
    from PyQt6.QtCore import QDate
    from trade_scanner_fh.gui import run_spec_actions as A
    window.date_end.setDate(QDate(LATEST.year, LATEST.month, LATEST.day))
    window.indicator_panel.from_dict({})                      # all defaults
    window.indicator_panel.rows["hv_pct"].set_value("display_only", True)
    window.indicator_panel.rows["hv_pct"].set_value("max_pct", 30.0)
    path = A.save_run_spec(window, tmp_path / "s.json")
    assert path is not None
    spec = json.loads(path.read_text(encoding="utf-8"))
    assert spec["indicators"] == {"hv_pct": {"mode": "display", "max_pct": 30.0}}
    assert spec["window"]["end"] == "latest"
    assert spec["score"] if window._score_cfg() != SC.ScoreConfig() else "score" not in spec


def test_run_from_spec_shows_the_problems_and_does_not_run(window, tmp_path, monkeypatch):
    from PyQt6.QtWidgets import QMessageBox
    from trade_scanner_fh.gui import run_spec_actions as A
    shown = []
    monkeypatch.setattr(QMessageBox, "warning", lambda *a, **k: shown.append(a[2]))
    ran = []
    monkeypatch.setattr(window, "_run_scan", lambda: ran.append(1))
    bad = tmp_path / "bad.json"
    bad.write_text(json.dumps({"spec_version": 1, "indicators": {"hv_pct": {"max": 1}}}))
    assert A.run_from_spec(window, bad) is False
    assert shown and "max_pct" in shown[0] and not ran
    good = tmp_path / "good.json"
    good.write_text(json.dumps({"spec_version": 1, "base": {"preset": "custom only"},
                                "indicators": {"rvol": {"mode": "filter"}}}))
    assert A.run_from_spec(window, good) is True
    assert ran == [1]
    assert window.indicator_panel.rows["rvol"].is_enabled()
    assert window.chk_custom_range.isChecked()


# ═════════════════════════════════════════════════════════════════════════
# CLI == GUI, cell for cell
# ═════════════════════════════════════════════════════════════════════════

@pytest.mark.parametrize("name", list(PRESETS))
def test_a_cli_scan_equals_the_gui_scan(window, store, name):
    _select(window, name)
    gui = _gui_scan(window)
    out = R.run_spec({"spec_version": 1, "base": {"preset": name}})
    assert out.exit_code == 0
    assert any(len(df) for df in out.frames.values()), "nothing to compare"
    _same_frames(gui, out)
    assert out.report["store"]["scanned_symbols"] == len(window._filtered_symbols())


@pytest.mark.parametrize("display_only", [False, True])
def test_a_cli_lookup_equals_the_gui_lookup(window, store, display_only):
    _select(window, "gain 1m3m")
    tickers = ["AAA", "CCC", "ETF1", "NOPE"]
    gui = _gui_scan(window, lookup=tickers, display_only=display_only)
    out = R.run_spec({"spec_version": 1, "base": {"preset": "gain 1m3m"},
                      "universe": {"tickers": tickers,
                                   "lookup_display_only": display_only}})
    _same_frames(gui, out)
    lk = out.report["lookup"]
    assert [r["typed"] for r in lk["requested"]] == tickers
    assert any("Not in the OHLCV cache (skipped): NOPE" in ln for ln in lk["report"])
    assert all(np.isnan(v) for df in out.frames.values() for v in df.get("score", []))


# ═════════════════════════════════════════════════════════════════════════
# read-only, writes refused, outputs
# ═════════════════════════════════════════════════════════════════════════

def _hash_tree(root: Path) -> dict:
    return {str(p.relative_to(root)): hashlib.sha256(p.read_bytes()).hexdigest()
            for p in sorted(root.rglob("*")) if p.is_file()}


def test_the_cli_never_writes_the_store(store, tmp_path_factory, capsys):
    tmp_path = tmp_path_factory.mktemp("cli_out")             # not the store
    before = _hash_tree(store)
    spec = tmp_path / "s.json"
    spec.write_text(json.dumps({"spec_version": 1, "base": {"preset": "gain 1m3m"},
                                "output": {"path": "out/r.xlsx"}}))
    assert cli.main(["validate", "--spec", str(spec)]) == 0
    assert cli.main(["scan", "--spec", str(spec), "--quiet"]) == 0
    assert cli.main(["describe", "--out", str(tmp_path / "d.json")]) == 0
    assert _hash_tree(store) == before
    assert (tmp_path / "out" / "r.xlsx").is_file()
    assert (tmp_path / "out" / "r.report.json").is_file()


def test_output_inside_the_data_directory_is_refused(store):
    with pytest.raises(R.SpecError) as ei:
        R.run_spec({"spec_version": 1}, out_path=store / "exports" / "x.csv")
    assert "inside the data directory" in str(ei.value)


def test_the_passer_refresh_needs_allow_writes(store, tmp_path, monkeypatch, capsys):
    from trade_scanner_fh import revisions_sweep as rsw
    spec = {"spec_version": 1, "base": {"preset": "gain 1m3m"},
            "indicators": {"rev_eps_fy": {"mode": "display"}},
            "refresh": {"revisions": "passers"}}
    called = []
    monkeypatch.setattr(rsw, "covered_symbols", lambda: set(SYMS))
    monkeypatch.setattr(rsw, "stale_symbols",
                        lambda pool, max_age_days: sorted(pool))
    monkeypatch.setattr(rsw, "run_refresh",
                        lambda syms, **k: called.append(list(syms)) or
                        {"done": len(syms), "stopped": False, "aborted": False})
    with pytest.raises(R.WritesRefused) as ei:
        R.run_spec(spec)
    assert "--allow-writes" in str(ei.value) and not called
    path = tmp_path / "w.json"
    path.write_text(json.dumps(spec))
    assert cli.main(["scan", "--spec", str(path), "--quiet"]) == R.EXIT_REFUSED
    assert json.loads(capsys.readouterr().out)["error"] == "writes refused"
    out = R.run_spec(spec, allow_writes=True)
    assert called, "the refresh did not run"
    pass1 = set(called[0])
    assert pass1 and pass1 <= set(SYMS)
    assert any("Revisions refreshed for" in n for n in out.report["notes"])


# ── 9.1.0: a writing run takes the app's one-copy guard ───────────────────

_HOLDER = (
    "import sys; sys.path.insert(0, sys.argv[1]);"
    "from trade_scanner_fh import single_instance as s;"
    "print('held' if s.acquire(sys.argv[2]) else 'refused', flush=True);"
    "sys.stdin.readline()"
)
_WRITING = {"spec_version": 1, "base": {"preset": "gain 1m3m"},
            "indicators": {"rev_eps_fy": {"mode": "display"}},
            "refresh": {"revisions": "passers"}}


class _OtherCopy:
    """A second process holding the guard for `data_dir` (the open app)."""

    def __init__(self, data_dir):
        self.p = subprocess.Popen(
            [sys.executable, "-I", "-c", _HOLDER, str(ROOT), str(data_dir)],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)

    def __enter__(self):
        assert self.p.stdout.readline().strip() == "held"
        return self

    def __exit__(self, *exc):
        self.p.stdin.write("\n")
        self.p.stdin.flush()
        self.p.wait(10)


def _probe_acquire(data_dir) -> str:
    """What a NEW app process would get on `data_dir` right now."""
    code = ("import sys; sys.path.insert(0, sys.argv[1]);"
            "from trade_scanner_fh import single_instance as s;"
            "print('held' if s.acquire(sys.argv[2]) else 'refused')")
    return subprocess.run([sys.executable, "-I", "-c", code, str(ROOT), str(data_dir)],
                          capture_output=True, text=True, timeout=30).stdout.strip()


def _fake_refresh(monkeypatch, on_call=None):
    from trade_scanner_fh import revisions_sweep as rsw
    called = []
    monkeypatch.setattr(rsw, "covered_symbols", lambda: set(SYMS))
    monkeypatch.setattr(rsw, "stale_symbols", lambda pool, max_age_days: sorted(pool))

    def run(syms, **k):
        called.append(list(syms))
        if on_call:
            on_call()
        return {"done": len(syms), "stopped": False, "aborted": False}
    monkeypatch.setattr(rsw, "run_refresh", run)
    return called


@pytest.mark.skipif(sys.platform != "win32", reason="Windows named mutex")
def test_a_writing_run_is_refused_while_the_app_is_open(store, tmp_path, monkeypatch,
                                                         capsys):
    from trade_scanner_fh import single_instance
    called = _fake_refresh(monkeypatch)
    path = tmp_path / "w.json"
    path.write_text(json.dumps(_WRITING))
    with _OtherCopy(config.DATA_DIR):
        assert single_instance.held_elsewhere(config.DATA_DIR) is True
        with pytest.raises(R.WritesRefused) as ei:
            R.run_spec(_WRITING, allow_writes=True)
        assert "is using this data folder" in str(ei.value) and not called
        assert cli.main(["scan", "--spec", str(path), "--allow-writes",
                         "--quiet"]) == R.EXIT_REFUSED
        assert json.loads(capsys.readouterr().out)["error"] == "writes refused"
        assert cli.main(["validate", "--spec", str(path)]) == R.EXIT_OK
        assert json.loads(capsys.readouterr().out)["writes_blocked_by_open_app"] is True
        # A read-only run never needs the guard: it runs beside the open app.
        out = R.run_spec({"spec_version": 1, "base": {"preset": "gain 1m3m"}})
        assert out.exit_code == R.EXIT_OK
    assert not called
    assert single_instance.held_elsewhere(config.DATA_DIR) is False
    assert cli.main(["validate", "--spec", str(path)]) == R.EXIT_OK
    assert json.loads(capsys.readouterr().out)["writes_blocked_by_open_app"] is False
    R.run_spec(_WRITING, allow_writes=True)
    assert called, "once the app is closed the writing run goes ahead"


@pytest.mark.skipif(sys.platform != "win32", reason="Windows named mutex")
def test_a_writing_run_holds_the_guard_for_its_whole_run(store, monkeypatch):
    from trade_scanner_fh import single_instance
    seen = []
    called = _fake_refresh(monkeypatch,
                           on_call=lambda: seen.append(_probe_acquire(config.DATA_DIR)))
    R.run_spec(_WRITING, allow_writes=True)
    assert called and seen == ["refused"], "the app could start mid-run"
    # Released afterwards: the app can start again.
    assert single_instance.mutex_name(config.DATA_DIR) not in single_instance._HANDLES
    assert _probe_acquire(config.DATA_DIR) == "held"


def test_inside_the_app_a_writing_run_keeps_the_apps_guard(store, monkeypatch):
    from trade_scanner_fh import single_instance
    called = _fake_refresh(monkeypatch)
    assert single_instance.acquire(config.DATA_DIR)          # the app's own guard
    try:
        R.run_spec(_WRITING, allow_writes=True)
        assert called
        if sys.platform == "win32":
            assert single_instance.mutex_name(config.DATA_DIR) in single_instance._HANDLES
            assert single_instance.held_elsewhere(config.DATA_DIR) is False
    finally:
        single_instance.release(config.DATA_DIR)


def test_the_over_cap_policy(store, monkeypatch):
    from trade_scanner_fh import revisions_sweep as rsw
    monkeypatch.setattr(config, "ESTIMATE_REVISIONS_PASSER_CAP", 2)
    monkeypatch.setattr(rsw, "covered_symbols", lambda: set(SYMS))
    monkeypatch.setattr(rsw, "stale_symbols", lambda pool, max_age_days: sorted(pool))
    called = []
    monkeypatch.setattr(rsw, "run_refresh", lambda syms, **k: called.append(list(syms))
                        or {"done": len(syms)})
    base = {"spec_version": 1, "universe": {"tickers": SYMS[:6]},
            "indicators": {"rev_eps_fy": {"mode": "display"}}}
    R.run_spec({**base, "refresh": {"revisions": "passers"}}, allow_writes=True)
    assert len(called[-1]) == 2                                       # "cap"
    R.run_spec({**base, "refresh": {"revisions": "passers", "over_cap": "all"}},
               allow_writes=True)
    assert len(called[-1]) == 6
    out = R.run_spec({**base, "refresh": {"revisions": "passers", "over_cap": "skip"}},
                     allow_writes=True)
    assert len(called) == 2 and any("skipped" in n for n in out.report["notes"])


@pytest.mark.parametrize("fmt", ["csv", "xlsx", "parquet", "json"])
def test_every_output_format(store, tmp_path_factory, fmt):
    tmp_path = tmp_path_factory.mktemp("out")                 # not the store
    out = R.run_spec({"spec_version": 1, "base": {"preset": "gain 1m3m"},
                      "output": {"path": str(tmp_path / f"r.{fmt}")}})
    path = tmp_path / f"r.{fmt}"
    n = sum(len(df) for df in out.frames.values())
    if fmt == "xlsx":
        sheets = pd.read_excel(path, sheet_name=None)
        assert list(sheets) == out.period_order
        assert sum(len(s) for s in sheets.values()) == n
        first = sheets[out.period_order[0]]
        assert list(first.columns[:3]) == ["symbol", "score_rank", "score"]
    else:
        table = {"csv": pd.read_csv, "parquet": pd.read_parquet,
                 "json": lambda p: pd.read_json(p, orient="records")}[fmt](path)
        assert len(table) == n
        assert list(table.columns[:4]) == ["period", "symbol", "score_rank", "score"]
        assert set(table["period"]) == {l for l in out.period_order if len(out.frames[l])}
        assert not any(str(c).startswith("_") for c in table.columns)
    rep = json.loads((tmp_path / "r.report.json").read_text(encoding="utf-8"))
    assert rep["ok"] and rep["base_preset"] == "gain 1m3m"
    assert [p["label"] for p in rep["periods"]] == out.period_order
    assert rep["periods"][0]["funnel"][-1]["stage"] == "Final"


def test_label_headers_and_formula_neutralisation(store, tmp_path_factory):
    tmp_path = tmp_path_factory.mktemp("out")
    out = R.run_spec({"spec_version": 1, "base": {"preset": "gain 1m3m"}})
    lbl = out.period_order[0]
    df = out.frames[lbl].copy()
    df.loc[df.index[0], "symbol"] = "=HYPERLINK(1)"
    out.frames[lbl] = df
    cfg = {"path": tmp_path / "x.csv", "format": "csv", "headers": "labels",
           "report": None}
    R.write_outputs(out, cfg)
    table = pd.read_csv(tmp_path / "x.csv")
    assert list(table.columns[:3]) == ["Period", "Ticker", "Rank"]
    assert table.iloc[0]["Ticker"] == "'=HYPERLINK(1)"


def test_exit_codes(tmp_path, monkeypatch, capsys, fake_scan_cache):
    bad = tmp_path / "bad.json"
    bad.write_text("{not json")
    assert cli.main(["scan", "--spec", str(bad), "--quiet"]) == R.EXIT_INVALID
    assert "not valid JSON" in json.loads(capsys.readouterr().out)["errors"][0]
    empty = tmp_path / "ok.json"
    empty.write_text(json.dumps({"spec_version": 1}))
    assert cli.main(["scan", "--spec", str(empty), "--quiet"]) == R.EXIT_STORE
    assert "No universe file" in json.loads(capsys.readouterr().out)["errors"][0]
    assert cli.main(["validate", "--spec", str(bad)]) == R.EXIT_INVALID


def test_a_scan_crash_is_exit_1_with_partial_results(store, monkeypatch):
    real = periods.run_scan
    calls = []

    def flaky(*a, **k):
        calls.append(1)
        if len(calls) == 2:
            raise RuntimeError("boom")
        return real(*a, **k)
    monkeypatch.setattr(periods, "run_scan", flaky)
    out = R.run_spec({"spec_version": 1, "base": {"preset": "gain 1m3m"}})
    assert out.exit_code == R.EXIT_ERROR and not out.report["ok"]
    assert out.period_order == ["1M"]
    assert any(e["symbol"] == "<scan>" for e in out.report["errors"])


# ═════════════════════════════════════════════════════════════════════════
# describe, Qt-freeness, the build
# ═════════════════════════════════════════════════════════════════════════

def test_describe_covers_every_registry_entry():
    d = R.describe()
    keys = {f["key"] for f in d["families"]}
    assert keys == {s.key for s in REG.ALL_SPECS}
    assert {c["key"] for c in d["columns"]} == {k for _h, k, _f in REG.result_columns()}
    hv = next(f for f in d["families"] if f["key"] == "hv_pct")
    lb = next(s for s in hv["settings"] if s["name"] == "lookback")
    assert (lb["type"], lb["min"], lb["max"], lb["default"]) == ("int", 2, 504, 20)
    assert hv["modes"] == ["off", "filter", "display"]
    proxy = next(f for f in d["families"] if f["key"] == "fcf_ni_proxy")
    assert proxy["point_in_time"] is False
    assert set(d["sections"]) == set(R.TOP_KEYS)
    json.dumps(d)                                                 # serialisable


def _run_py(code: str, env_extra=None):
    env = dict(os.environ)
    env.update(env_extra or {})
    env.pop("QT_QPA_PLATFORM", None)
    return subprocess.run([sys.executable, "-I", "-X", "utf8", "-c",
                           f"import sys; sys.path.insert(0, {str(ROOT)!r})\n" + code],
                          capture_output=True, text=True, env=env, timeout=300)


def test_the_cli_imports_no_qt_and_the_api_is_lazy(tmp_path):
    r = _run_py(
        "import trade_scanner_fh as T\n"
        "assert 'trade_scanner_fh.runspec' not in sys.modules\n"
        "f = T.run_spec\n"
        "from trade_scanner_fh import cli\n"
        "cli.build_parser()\n"
        "from trade_scanner_fh import runspec\n"
        "runspec.describe()\n"
        "bad = [m for m in sys.modules if m.startswith(('PyQt6', 'trade_scanner_fh.gui'))]\n"
        "print('BAD', bad)\n"
        "assert not bad, bad\n",
        {"TRADE_SCANNER_FH_DATA_DIR": str(tmp_path)})
    assert r.returncode == 0, r.stderr + r.stdout


def test_the_frozen_build_has_the_cli():
    spec = (ROOT / "Trade_Scanner_FH.spec").read_text("utf-8")
    assert "launch_cli.py" in spec and "name='Trade_Scanner_CLI'" in spec
    assert "console=True" in spec
    assert "version='version_info_cli.txt'" in spec
    for mod in ("trade_scanner_fh.runspec", "trade_scanner_fh.cli",
                "trade_scanner_fh.periods", "trade_scanner_fh.panel_state",
                "trade_scanner_fh.gui.run_spec_actions"):
        assert f"'{mod}'" in spec, mod
    vi = (ROOT / "version_info_cli.txt").read_text("utf-8")
    gui_vi = (ROOT / "version_info.txt").read_text("utf-8")
    assert "Trade_Scanner_CLI.exe" in vi
    import re
    ver = lambda t: re.findall(r"filevers=\(([^)]*)\)", t)            # noqa: E731
    assert ver(vi) == ver(gui_vi)


# ═════════════════════════════════════════════════════════════════════════
# rules the GUI and the CLI share — pinned directly (a parity test cannot
# see a rule both sides get wrong together)
# ═════════════════════════════════════════════════════════════════════════

def test_the_periods_a_run_covers():
    end = date(2026, 11, 9)                                    # a Monday
    lab = periods.labeled_timeframes(start=date(2026, 1, 5), end=end,
                                     timeframe_days=[90, 1, 30], custom_range=True)
    assert [l for l, _s, _e in lab] == ["1D", "1M", "3M", "Custom 2026-01-05 → 2026-11-09"]
    assert lab[0][1] == date(2026, 11, 6)       # 1D from a Monday floors to Friday
    assert lab[1][1] == date(2026, 10, 9) and lab[3][1] == date(2026, 1, 5)
    none = periods.labeled_timeframes(start=date(2026, 1, 5), end=end,
                                      timeframe_days=[], custom_range=False)
    assert none == [("2026-01-05 → 2026-11-09", date(2026, 1, 5), end)]
    with pytest.raises(periods.NoPeriods):
        periods.labeled_timeframes(start=end, end=end, timeframe_days=[],
                                   custom_range=False,
                                   sequenced_cfg=(end, date(2026, 1, 1), 1, "months"))


def test_the_universe_filters_by_hand(store):
    """12 tickers: JJJ greylisted, ETF1 an ETF, ADR1 an ADR."""
    out = R.run_spec({"spec_version": 1, "base": {"preset": "gain 1m3m"}})
    assert out.report["store"]["scanned_symbols"] == 9          # no ETF, no ADR
    out = R.run_spec({"spec_version": 1, "base": {"preset": "custom only"}})
    assert out.report["store"]["scanned_symbols"] == 11         # ETF in, ADR in
    out = R.run_spec({"spec_version": 1, "base": {"preset": "custom only"},
                      "universe": {"include_etf": False, "include_adr": False}})
    assert out.report["store"]["scanned_symbols"] == 9
    assert all(s not in ("JJJ", "ETF1", "ADR1") for df in out.frames.values()
               for s in df.get("symbol", []))


def test_the_exit_codes_are_the_documented_numbers():
    assert (R.EXIT_OK, R.EXIT_ERROR, R.EXIT_INVALID, R.EXIT_REFUSED,
            R.EXIT_STORE) == (0, 1, 2, 3, 4)
    doc = (ROOT / "docs" / "run_spec.md").read_text(encoding="utf-8")
    for code, words in ((2, "spec is invalid"), (3, "Writes refused"),
                        (4, "store cannot serve the run")):
        assert f"| {code} | " in doc and words in doc


def test_a_hand_ticked_info_filter_saves_as_display(store):
    info = next(s for s in PS.row_specs() if s.panel_hook == R.INFO_ROW_HOOK)
    rows = PS.new_rows()
    PS.apply_indicators(rows, {info.key: {"enabled": True}})   # a hand-edited preset
    assert rows[info.key].mode == "filter"
    spec = R.spec_from_state(R.RunSettings(), rows)
    assert spec["indicators"][info.key]["mode"] == "display"
    assert R.validate(spec) == []
    res = R.resolve(spec, latest=LATEST)
    s, e = LATEST - timedelta(days=30), LATEST
    a = periods.params_for(rows, s, e)
    b = periods.params_for(res.rows, s, e)
    assert a.finviz_filters == b.finviz_filters                 # scans the same


def test_run_from_spec_does_not_re_migrate_a_v7_limit(window):
    """`EV >= 0` is a real bound in a v8+ spec; the preset loader's v7
    migration would open it. Run From Spec's data is stamped current."""
    from trade_scanner_fh.gui import run_spec_actions as A
    spec = {"spec_version": 1, "indicators": {
        "fv_enterprise_value": {"mode": "filter", "fv_min": 0.0}}}
    assert A.apply_spec(window, spec, name="t") is not None
    row = window.indicator_panel.rows["fv_enterprise_value"]
    assert row.is_enabled() and row.value("fv_min") == 0.0


def test_the_refresh_skips_what_the_gui_skips(store, monkeypatch):
    """The finviz skip list, the universal blacklist and every ETF / ADR."""
    from trade_scanner_fh import revisions_sweep as rsw
    (store / "blacklist.txt").write_text("BBB", encoding="utf-8")
    Path(config.FINVIZ_BLACKLIST_FILE).write_text("CCC\n", encoding="utf-8")
    monkeypatch.setattr(rsw, "covered_symbols", lambda: set(SYMS))
    monkeypatch.setattr(rsw, "stale_symbols", lambda pool, max_age_days: sorted(pool))
    called = []
    monkeypatch.setattr(rsw, "run_refresh", lambda syms, **k: called.append(list(syms))
                        or {"done": len(syms)})
    R.run_spec({"spec_version": 1,
                "universe": {"tickers": ["AAA", "BBB", "CCC", "ETF1", "ADR1", "DDD"]},
                "indicators": {"rev_eps_fy": {"mode": "display"}},
                "refresh": {"revisions": "passers"}}, allow_writes=True)
    assert called == [["AAA", "DDD"]]


def test_the_cli_is_wired_into_the_build():
    spec = (ROOT / "Trade_Scanner_FH.spec").read_text("utf-8").replace("\r\n", "\n")
    coll = spec[spec.index("coll = COLLECT("):]
    assert "    exe_cli,\n" in coll and "    b.binaries,\n" in coll
    cli_an = spec[spec.index("b = Analysis("):spec.index("pyz_cli = PYZ(b.pure)")]
    assert "['launch_cli.py']" in cli_an
    for excluded in ("'PyQt6'", "'trade_scanner_fh.gui'"):
        assert excluded in cli_an, excluded


def test_a_combo_default_that_is_not_a_choice_is_the_first_item(_qapp):
    from trade_scanner_fh.filters.spec import Param
    from trade_scanner_fh.gui.widgets import IndicatorRow
    prm = Param("pick", "Pick", "combo", "zzz",
                choices=(("a", "A"), ("b", "B")))
    row = IndicatorRow("t", [prm.control_spec()])
    assert PS.initial_value(prm) == row.value("pick") == "a"


def test_each_period_comes_back_sorted(store):
    """Unscored: % Gain descending; scored: by Rank (the table's order)."""
    p = S.ScanParams(start_date=LATEST - timedelta(days=60), end_date=LATEST)
    for f in S.ScanParams.__dataclass_fields__:
        if f.endswith("_enabled"):
            setattr(p, f, False)                  # every filter off
    plain = periods.run_periods(SYMS, [("P", p)])
    gains = plain.period_results["P"]["pct_gain"].tolist()
    assert len(gains) > 3 and gains == sorted(gains, reverse=True)
    import dataclasses
    q = dataclasses.replace(p, score_config=SC.ScoreConfig(
        enabled=True, factors=[SC.Factor("pct_gain", "lower")]).to_json())
    scored = periods.run_periods(SYMS, [("P", q)])
    ranks = scored.period_results["P"]["score_rank"].tolist()
    assert ranks == sorted(ranks)
    assert scored.period_results["P"]["pct_gain"].tolist() == sorted(gains)
