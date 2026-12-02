"""v9.0.0 Phase 6: the earnings-quality proxy (FCF ÷ net income, estimated as
finviz P/E ÷ P/FCF from the snapshot) — current values, not point-in-time.

Hand references, every N/A case, the snapshot reader (missing, unreadable,
older store, duplicate rows, a rewrite), Filter <-> Display parity, the same
value in every period and at a backdated End (by design), late compute on the
survivors only, nothing read while the row is off, the v8.2.0 preset leaving
it off, the panel / preset round trip, and the "current values, not
point-in-time" label on the row, the header and cell tooltips and the export
header.
"""
from __future__ import annotations

import json
import math
import os
import sys
from datetime import date
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

TESTS = Path(__file__).resolve().parent
sys.path.insert(0, str(TESTS.parent.parent))

from trade_scanner_fh import config  # noqa: E402
from trade_scanner_fh import data_engine  # noqa: E402
from trade_scanner_fh import finviz_snapshot as FVS  # noqa: E402
from trade_scanner_fh import scanner as S  # noqa: E402
from trade_scanner_fh.filters import quality as Q  # noqa: E402
from trade_scanner_fh.filters import registry as R  # noqa: E402
from trade_scanner_fh.filters.spec import NEEDS_SNAPSHOT, BuildContext  # noqa: E402

KEY = Q.KEY
FETCHED = pd.Timestamp("2026-11-05 14:30", tz="UTC")
NOT_PIT = "current values, not point-in-time"


@pytest.fixture(autouse=True)
def _fresh_cache():
    Q.clear_cache()
    yield
    Q.clear_cache()


def _write_store(rows, path=None):
    """A raw snapshot store (the app's columns: symbol, fetched_at, fields)."""
    df = pd.DataFrame(rows)
    if "fetched_at" not in df.columns:
        df["fetched_at"] = FETCHED
    path = path or config.FINVIZ_SNAPSHOT_PARQUET
    path.parent.mkdir(parents=True, exist_ok=True)
    df.to_parquet(path, index=False)
    return path


# ═════════════════════════════════════════════════════════════════════════
# the arithmetic
# ═════════════════════════════════════════════════════════════════════════

@pytest.mark.parametrize("pe,pfcf,want", [
    (25.0, 20.0, 1.25),                  # FCF a quarter above net income
    (10.0, 40.0, 0.25),                  # earnings four times the cash
    (18.3, 18.3, 1.0),
    (0.5, 250.0, 0.002),
    (480.0, 1.2, 400.0),
])
def test_the_proxy_is_pe_over_pfcf(pe, pfcf, want):
    value, why = Q.fcf_ni_proxy(pe, pfcf)
    assert why is None and value == pytest.approx(want)
    # (Price/EPS) / (Price/FCF-per-share) = FCF / EPS: the identity it rests on
    price, eps = 100.0, 100.0 / pe
    fcf = price / pfcf
    assert value == pytest.approx(fcf / eps)


@pytest.mark.parametrize("pe,pfcf,why", [
    (math.nan, 20.0, Q.NA_NO_PE), (None, 20.0, Q.NA_NO_PE),
    ("-", 20.0, Q.NA_NO_PE), (math.inf, 20.0, Q.NA_NO_PE),
    (25.0, math.nan, Q.NA_NO_PFCF), (25.0, None, Q.NA_NO_PFCF),
    (25.0, -math.inf, Q.NA_NO_PFCF),
    (0.0, 20.0, Q.NA_PE), (-12.0, 20.0, Q.NA_PE),
    (25.0, 0.0, Q.NA_PFCF), (25.0, -3.0, Q.NA_PFCF),
    (math.nan, math.nan, Q.NA_NO_PE), (-1.0, -1.0, Q.NA_PE),
])
def test_na_unless_both_are_positive(pe, pfcf, why):
    value, reason = Q.fcf_ni_proxy(pe, pfcf)
    assert math.isnan(value) and reason == why


# ═════════════════════════════════════════════════════════════════════════
# the snapshot reader
# ═════════════════════════════════════════════════════════════════════════

def test_the_reader_maps_every_ticker_upper_cased(tmp_parquets):
    _write_store([{"symbol": "aaa", "pe": 25.0, "pfcf": 20.0},
                  {"symbol": "BBB", "pe": np.nan, "pfcf": 9.0}])
    got = Q.snapshot_inputs()
    assert got == {"AAA": (25.0, 20.0, "2026-11-05"), "BBB": (None, 9.0, "2026-11-05")}


def test_no_store_or_an_unreadable_one_is_none_and_never_raises(tmp_parquets):
    assert not config.FINVIZ_SNAPSHOT_PARQUET.exists()
    assert Q.snapshot_inputs() is None
    config.FINVIZ_SNAPSHOT_PARQUET.parent.mkdir(parents=True, exist_ok=True)
    config.FINVIZ_SNAPSHOT_PARQUET.write_bytes(b"not a parquet file")
    Q.clear_cache()
    assert Q.snapshot_inputs() is None
    _write_store([{"pe": 1.0}])              # no symbol column
    Q.clear_cache()
    assert Q.snapshot_inputs() is None


def test_an_older_store_without_one_field_reads_it_as_missing(tmp_parquets):
    """merge_rows writes only the columns it is given — a store from before
    either field was parsed must not cost the scan anything."""
    assert FVS.merge_rows([{"symbol": "AAA", "pe": 25.0}]) == 1
    assert "pfcf" not in pd.read_parquet(config.FINVIZ_SNAPSHOT_PARQUET).columns
    pe, pfcf, fetched = Q.snapshot_inputs()["AAA"]
    assert (pe, pfcf) == (25.0, None) and fetched
    assert Q.fcf_ni_proxy(pe, pfcf)[1] == Q.NA_NO_PFCF


def test_the_real_writer_round_trips(tmp_parquets):
    FVS.merge_rows([{"symbol": "AAA", "pe": 30.0, "pfcf": 24.0, "ps": 3.0,
                     "fetched_at": FETCHED}])
    assert Q.snapshot_inputs() == {"AAA": (30.0, 24.0, "2026-11-05")}


def test_a_duplicate_row_keeps_the_newest_fetch(tmp_parquets):
    _write_store([
        {"symbol": "AAA", "pe": 99.0, "pfcf": 1.0, "fetched_at": pd.Timestamp("2026-11-06", tz="UTC")},
        {"symbol": "AAA", "pe": 10.0, "pfcf": 10.0, "fetched_at": pd.Timestamp("2026-09-01", tz="UTC")},
    ])
    assert Q.snapshot_inputs()["AAA"] == (99.0, 1.0, "2026-11-06")


def test_a_rewrite_is_seen_without_an_invalidation(tmp_parquets):
    path = _write_store([{"symbol": "AAA", "pe": 25.0, "pfcf": 20.0}])
    assert Q.snapshot_inputs()["AAA"][:2] == (25.0, 20.0)
    first = Q.snapshot_inputs()
    assert Q.snapshot_inputs() is first          # cached, not re-read
    st = path.stat()
    _write_store([{"symbol": "AAA", "pe": 30.0, "pfcf": 20.0},
                  {"symbol": "ZZZ", "pe": 5.0, "pfcf": 5.0}])
    os.utime(path, ns=(st.st_atime_ns, st.st_mtime_ns + 10_000_000_000))
    assert Q.snapshot_inputs()["AAA"][:2] == (30.0, 20.0)


# ═════════════════════════════════════════════════════════════════════════
# the registry entry
# ═════════════════════════════════════════════════════════════════════════

def test_off_by_default_three_state_and_not_point_in_time():
    spec = R.get(KEY)
    p = S.ScanParams()
    assert (p.fcf_ni_proxy_enabled, p.fcf_ni_proxy_display_only) == (False, False)
    assert p.fcf_ni_proxy_min == 0.8                       # the brief's default
    assert spec.display_only_supported and spec.kind == "standard"
    assert spec.point_in_time is False
    assert spec.needs == frozenset({NEEDS_SNAPSHOT})
    assert spec.score == "higher" and spec.trailing is None
    assert KEY in R.non_point_in_time_keys()
    entry = next(e for e in R.describe() if e["key"] == KEY)
    assert entry["point_in_time"] is False and entry["needs"] == [NEEDS_SNAPSHOT]


def test_it_sits_with_the_finviz_valuation_rows():
    layout = R.panel_layout()
    i = next(n for n, x in enumerate(layout) if x[0] == "row" and x[1].key == KEY)
    assert layout[i][2] == "Valuation"
    assert layout[i - 1] == ("collapsible", "Valuation")
    assert layout[i - 2] == ("section", "Finviz Additional")
    assert layout[i + 1][1].key == "fv_market_cap"         # the Valuation rows follow


def test_it_is_a_late_group_and_its_stage_is_last():
    assert R.LATE_COMPUTE[R.GROUP_QUALITY][1] == (Q.FCF_NI_PROXY,)
    assert R.GROUP_QUALITY not in R.compute_order()
    order = R.stage_order()
    assert order.index(KEY) == order.index(R.STAGE_PERIOD_STATS) - 1


def _params(*keys, display=True, **kw):
    p = S.ScanParams(start_date=date(2026, 10, 6), end_date=date(2026, 11, 6))
    for f in S.ScanParams.__dataclass_fields__:
        if f.endswith("_enabled"):
            setattr(p, f, False)
    for key in keys:
        spec = R.get(key)
        setattr(p, spec.enabled_attr, True)
        setattr(p, spec.display_attr, display)
    for k, v in kw.items():
        setattr(p, k, v)
    return p


@pytest.mark.parametrize("mn", [0.8, 1.0, 0.0])
def test_display_only_flags_exactly_the_rows_the_filter_drops(mn):
    rows = [{KEY: v} for v in (0.25, 0.79, 0.8, 0.81, 1.0, 1.3, 40.0, np.nan)]
    df = pd.DataFrame(rows)
    stages = R.family_stages(KEY, _params(KEY, display=False, fcf_ni_proxy_min=mn),
                             BuildContext())
    assert len(stages) == 1 and stages[0][0] == f"FCF/NI Proxy (current) >= {mn:g}"
    mask = stages[0][1](df)
    assert R.family_stages(KEY, _params(KEY, display=True), BuildContext()) == []
    for i, row in enumerate(rows):
        fails: dict = {}
        R.family_flags(KEY, _params(KEY, display=True, fcf_ni_proxy_min=mn), row, fails)
        if np.isnan(row[KEY]):
            assert not bool(mask.iloc[i]) and not fails      # N/A fails, uncoloured
        else:
            assert bool(mask.iloc[i]) == (row[KEY] >= mn)
            assert bool(fails) == (not bool(mask.iloc[i])), (row, fails)
    # A frame without the column fails closed.
    assert not stages[0][1](pd.DataFrame({"symbol": ["A"]})).any()


# ═════════════════════════════════════════════════════════════════════════
# in the scan
# ═════════════════════════════════════════════════════════════════════════

def _bars(level=40.0, start="2024-01-02", end="2026-11-06", seed=7):
    days = pd.bdate_range(start, end)
    rng = np.random.default_rng(seed)
    c = np.maximum(level + np.cumsum(rng.normal(0, 0.3, len(days))), 1.0)
    df = pd.DataFrame({"Open": c, "High": c + 0.5, "Low": c - 0.5,
                       "Close": c.astype("float32"), "Volume": 1e6,
                       "Stock Splits": 0.0}, index=days)
    df.index.name = "Date"
    return df


SNAP = [
    {"symbol": "AAA", "pe": 25.0, "pfcf": 20.0},          # 1.25  passes
    {"symbol": "BBB", "pe": 10.0, "pfcf": 40.0},          # 0.25  fails
    {"symbol": "CCC", "pe": np.nan, "pfcf": 12.0},        # no P/E (a loss)
    {"symbol": "EEE", "pe": 16.0, "pfcf": 20.0},          # 0.80  passes (>=)
    {"symbol": "FFF", "pe": 30.0, "pfcf": np.nan},        # no P/FCF
]
UNIVERSE = ["AAA", "BBB", "CCC", "DDD", "EEE", "FFF"]     # DDD: no snapshot row


@pytest.fixture
def scan_store(fake_scan_cache):
    data_engine.clear_ohlcv_cache()
    for i, sym in enumerate(UNIVERSE):
        _bars(seed=i).to_parquet(fake_scan_cache / "ohlcv" / f"{sym}.parquet")
    _write_store(SNAP)
    yield fake_scan_cache
    data_engine.clear_ohlcv_cache()


def test_the_funnel_keeps_exactly_the_tickers_at_or_above_min(scan_store):
    res = S.run_scan(UNIVERSE, _params(KEY, display=False))
    assert not res.errors, res.errors
    assert sorted(res.results_df["symbol"]) == ["AAA", "EEE"]
    d = res.results_df.set_index("symbol")
    assert d.loc["AAA", KEY] == pytest.approx(1.25)
    assert d.loc["EEE", KEY] == pytest.approx(0.8)
    stage = next(f for f in res.funnel if f.name.startswith("FCF/NI"))
    assert stage.name == "FCF/NI Proxy (current) >= 0.8"
    assert (stage.total_before, stage.passed) == (6, 2)
    # The proxy reads its own inputs: no FV column is joined for it.
    assert not {"pe", "pfcf"} & set(res.results_df.columns)


def test_display_only_shows_every_row_flags_the_low_ones_and_explains_na(scan_store):
    from trade_scanner_fh.gui import widgets as W
    res = S.run_scan(UNIVERSE, _params(KEY))
    assert not res.errors
    d = res.results_df.set_index("symbol")
    assert sorted(d.index) == UNIVERSE
    assert d.loc["AAA", KEY] == pytest.approx(1.25)
    assert d.loc["BBB", KEY] == pytest.approx(0.25)
    assert d.loc["BBB", "_display_only_fails"] == {KEY: True}
    assert not isinstance(d.loc["AAA", "_display_only_fails"], dict)
    for sym, why in (("CCC", Q.NA_NO_PE), ("DDD", Q.NA_NO_ROW), ("FFF", Q.NA_NO_PFCF)):
        assert np.isnan(d.loc[sym, KEY]), sym
        assert d.loc[sym, Q.BASIS_COL][-1] == why
        assert not isinstance(d.loc[sym, "_display_only_fails"], dict)
    tip = W.cell_tooltip(KEY, d.loc["AAA"].to_dict())
    assert tip == ("P/E 25.00 ÷ P/FCF 20.00 = 1.25 · finviz snapshot of 2026-11-05"
                   f" · {NOT_PIT}")
    assert W.cell_tooltip(KEY, d.loc["CCC"].to_dict()).startswith(
        "N/A: finviz prints no P/E (a loss")
    assert W.cell_tooltip(KEY, d.loc["DDD"].to_dict()) == (
        f"N/A: no finviz snapshot for this ticker · {NOT_PIT}")
    assert NOT_PIT in W.cell_tooltip(KEY, d.loc["FFF"].to_dict())


def test_filter_rows_equal_the_clean_display_rows(scan_store):
    """The funnel's survivors are exactly the Display Only rows with a value
    and no flag — one declaration drives both."""
    for mn in (0.0, 0.8, 1.25, 2.0):
        flt = S.run_scan(UNIVERSE, _params(KEY, display=False, fcf_ni_proxy_min=mn))
        disp = S.run_scan(UNIVERSE, _params(KEY, fcf_ni_proxy_min=mn)).results_df
        flags = disp.get("_display_only_fails",
                         pd.Series([None] * len(disp), index=disp.index))
        clean = disp[disp[KEY].notna() & ~flags.apply(
            lambda f: isinstance(f, dict) and KEY in f)]
        assert sorted(flt.results_df["symbol"]) == sorted(clean["symbol"]), mn


def test_the_same_value_in_every_period_and_at_a_backdated_end(scan_store):
    """By design (invariant 81): one snapshot, no history — a 1M, a 6M and a
    backdated period all see today's values."""
    want = {"AAA": 1.25, "BBB": 0.25, "EEE": 0.8}
    runs = {
        "1M": _params(KEY),
        "6M": _params(KEY, start_date=date(2026, 5, 6)),
        "back": _params(KEY, start_date=date(2025, 5, 1), end_date=date(2025, 6, 2)),
    }
    for label, p in runs.items():
        d = S.run_scan(UNIVERSE, p).results_df.set_index("symbol")
        for sym, v in want.items():
            assert d.loc[sym, KEY] == pytest.approx(v), (label, sym)
            assert d.loc[sym, Q.BASIS_COL][2] == "2026-11-05", (label, sym)


def test_only_the_survivors_are_looked_up(scan_store, monkeypatch):
    """Late compute: a ticker an earlier stage dropped is never looked up."""
    _bars(level=2.0, seed=9).to_parquet(scan_store / "ohlcv" / "BBB.parquet")
    data_engine.clear_ohlcv_cache()
    seen = []
    hook, specs = R.LATE_COMPUTE[R.GROUP_QUALITY]

    def spy(ctx):
        seen.append(ctx.symbol)
        hook(ctx)
    monkeypatch.setitem(R.LATE_COMPUTE, R.GROUP_QUALITY, (spy, specs))
    p = _params(KEY, display=False, min_price_enabled=True, min_price=5.0)
    res = S.run_scan(UNIVERSE, p)
    assert "BBB" not in seen and sorted(seen) == sorted(set(UNIVERSE) - {"BBB"})
    assert sorted(res.results_df["symbol"]) == ["AAA", "EEE"]


def test_with_the_row_off_the_snapshot_is_never_read(scan_store, monkeypatch):
    def boom(*a, **k):
        raise AssertionError("snapshot read for the proxy while its row is off")
    monkeypatch.setattr(Q, "snapshot_inputs", boom)
    monkeypatch.setattr(Q, "_read", boom)
    res = S.run_scan(UNIVERSE, _params("sti"))
    assert not res.errors
    assert KEY not in res.results_df.columns
    assert Q.BASIS_COL not in res.results_df.columns


def test_without_a_store_filter_finds_nothing_and_display_says_why(scan_store):
    config.FINVIZ_SNAPSHOT_PARQUET.unlink()
    res = S.run_scan(UNIVERSE, _params(KEY, display=False))
    assert not res.errors and res.results_df.empty
    d = S.run_scan(UNIVERSE, _params(KEY)).results_df
    assert len(d) == 6 and d[KEY].isna().all()
    assert {b[-1] for b in d[Q.BASIS_COL]} == {Q.NA_NO_STORE}


def test_the_fv_join_is_unchanged_beside_it(scan_store):
    """An FV P/E row on alongside the proxy still joins P/E (and only it),
    and the two agree."""
    p = _params(KEY)
    p.finviz_filters = {"pe": {"enabled": False, "display_only": True,
                               "min": None, "max": None}}
    d = S.run_scan(UNIVERSE, p).results_df.set_index("symbol")
    assert "pe" in d.columns and "pfcf" not in d.columns
    assert d.loc["AAA", "pe"] == 25.0 and d.loc["AAA", KEY] == pytest.approx(1.25)


def test_a_lookup_flips_it_to_display_only(scan_store):
    lp, _notes = S.lookup_params(_params(KEY, display=False), display_only=True)
    assert lp.fcf_ni_proxy_display_only
    res = S.run_scan(["BBB", "DDD"], lp, lookup=True)
    assert sorted(res.results_df["symbol"]) == ["BBB", "DDD"]


# ═════════════════════════════════════════════════════════════════════════
# panel, presets, labels, exports
# ═════════════════════════════════════════════════════════════════════════

def test_a_v820_preset_leaves_it_off(_qapp):
    from trade_scanner_fh.gui.widgets import IndicatorPanel
    v820 = json.loads((TESTS / "fixtures" / "scanparams_v820.json").read_text())
    assert not any(f[0].startswith("fcf_ni") for f in v820)
    panel = IndicatorPanel()
    panel.from_dict({})
    p = panel.build_scan_params(date(2026, 1, 2), date(2026, 11, 6))
    assert not R.get(KEY).is_live(p)


def test_the_panel_row_drives_scanparams_and_round_trips(_qapp):
    from trade_scanner_fh.gui.widgets import IndicatorPanel
    panel = IndicatorPanel()
    row = panel.rows[KEY]
    assert not row.is_enabled() and not row.is_display_only()
    row.set_enabled(True)
    row.set_value("min", 1.1)
    p = panel.build_scan_params(date(2026, 1, 2), date(2026, 11, 6))
    assert (p.fcf_ni_proxy_enabled, p.fcf_ni_proxy_display_only,
            p.fcf_ni_proxy_min) == (True, False, pytest.approx(1.1))
    d = panel.to_dict()
    assert d[KEY]["min"] == pytest.approx(1.1)
    panel2 = IndicatorPanel()
    panel2.from_dict(d)
    assert panel2.build_scan_params(date(2026, 1, 2), date(2026, 11, 6)) == p
    row.set_value("display_only", True)
    p = panel.build_scan_params(date(2026, 1, 2), date(2026, 11, 6))
    assert p.fcf_ni_proxy_display_only and not R.get(KEY).is_filtering(p)


def test_the_row_says_current_values_not_point_in_time(_qapp):
    from trade_scanner_fh.gui.widgets import IndicatorPanel
    panel = IndicatorPanel()
    assert NOT_PIT in R.get(KEY).label
    assert "not point-in-time" in panel.rows[KEY].toolTip()
    assert "P/E ÷ P/FCF" in panel.rows[KEY].toolTip()
    # It lives in the (closed) Valuation sub-section's body (Phase 10: in
    # its starred slot there, in the Quality / Finviz category).
    _btn, body = panel._collapsible_sections["Valuation"]
    assert panel.rows[KEY].parent().parent() is body
    assert panel.category_of_row(KEY) == "Quality / Finviz"


def test_the_header_and_its_tooltip(_qapp):
    from trade_scanner_fh.gui import widgets as W
    assert ("FCF/NI Proxy", KEY) in [(h, k) for h, k, _f in W.RESULT_COLUMNS]
    tip = W.header_tooltip(KEY)
    assert "Current values, not point-in-time" in tip and "P/E ÷ P/FCF" in tip
    assert W.export_header("FCF/NI Proxy", KEY) == f"FCF/NI Proxy ({NOT_PIT})"
    assert W.export_header("Ticker", "symbol") == "Ticker"   # every other column


@pytest.fixture
def window(_qapp, tmp_parquets, monkeypatch):
    from trade_scanner_fh.gui import main_window as mw_mod
    monkeypatch.setattr(mw_mod, "PRESETS_DIR", tmp_parquets / "presets")
    (tmp_parquets / "presets").mkdir(exist_ok=True)
    w = mw_mod.MainWindow()
    yield w
    w.close()
    w.deleteLater()


def _load(w, periods: dict):
    w._period_results = dict(periods)
    w._period_order = list(periods)
    w._active_period = w._period_order[0]
    w.combo_timeframe.blockSignals(True)
    w.combo_timeframe.clear()
    for label in w._period_order:
        w.combo_timeframe.addItem(label, userData=label)
    w.combo_timeframe.setCurrentIndex(0)
    w.combo_timeframe.blockSignals(False)
    w._on_timeframe_changed(0)


def _frame():
    return pd.DataFrame({"symbol": ["AAA", "BBB"], "close": [10.0, 11.0],
                         "pct_gain": [1.0, 2.0], KEY: [1.25, np.nan],
                         Q.BASIS_COL: [(25.0, 20.0, "2026-11-05", None),
                                       (None, None, None, Q.NA_NO_ROW)]})


def test_the_table_shows_the_short_header_the_exports_the_label(window, tmp_path):
    _load(window, {"1M": _frame(), "6M": _frame()})
    active = window.results_table.active_columns
    assert ("FCF/NI Proxy", KEY) in [(h, k) for h, k, _f in active]
    keys = [k for _h, k, _f in window._ordered_active_columns_for_export()]
    want = f"FCF/NI Proxy ({NOT_PIT})"
    xlsx = tmp_path / "x.xlsx"
    window._write_xlsx_multi_sheet(str(xlsx), ["1M", "6M"], keys, False,
                                   apply_colors=True)
    for name, df in pd.read_excel(xlsx, sheet_name=None).items():
        assert want in df.columns and "FCF/NI Proxy" not in df.columns, name
        assert df[want].iloc[0] == pytest.approx(1.25)
    csv = tmp_path / "x.csv"
    window._write_csv_export(str(csv), ["1M", "6M"], keys, False)
    df = pd.read_csv(csv)
    assert want in df.columns and len(df) == 4
    # The colour-stamp list agrees with the frame's columns header for header.
    cols = window._ordered_export_columns_with_news(keys, False)
    assert [h for h, _k, _n in cols] == list(
        window._build_export_df(_frame(), keys, False).columns)


def test_the_toolbar_csv_export_writes_the_label_too(window, tmp_path, monkeypatch):
    """The Export button's CSV is written from the live table model — a third
    path, with its own header list."""
    from trade_scanner_fh.gui import exports as EX
    _load(window, {"1M": _frame()})
    path = tmp_path / "t.csv"
    monkeypatch.setattr(EX.QFileDialog, "getSaveFileName",
                        staticmethod(lambda *a, **k: (str(path), "")))
    window._export_results()
    df = pd.read_csv(path)
    assert f"FCF/NI Proxy ({NOT_PIT})" in df.columns and "Ticker" in df.columns
    assert len(df) == 2
