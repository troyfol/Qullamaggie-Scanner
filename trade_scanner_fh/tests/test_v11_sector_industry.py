"""v9.0.0 Phase 11 — sector and industry (`sector_industry.py`,
`filters/sector.py`): finviz's classification from the quote-page header,
its own store, the owner's overrides, the resolution RS vs Sector and the
Sector / Industry families read, and the "multi" setting kind.

Owner decisions (2026-12-02): industry in a NEW file; finviz's sector wins
over the sector map; overrides from an in-app editor and a hand-editable
CSV, kept out of presets; an override may be a finviz sector, a finviz
industry or free text, and a free-text sector is ignored by RS.
"""
from __future__ import annotations

import json

import numpy as np
import pandas as pd
import pytest

from trade_scanner_fh import config, data_engine, panel_state, runspec
from trade_scanner_fh import scanner as S
from trade_scanner_fh import sector_industry as SI
from trade_scanner_fh.filters import registry as R
from trade_scanner_fh.filters import sector as F

T = pd.Timestamp


def _page(sector="Technology", industry="Consumer Electronics", *, etf=False, order="href"):
    """A finviz quote page's header block, as the probe saved it (2026-12-01)."""
    if etf:
        links = ('<a href="/screener/etf?v=181&f=etf_category_usequitiesbroad&ft=5" '
                 'class="quote-header_category" title="US Equities - Broad Market &amp; Size">'
                 'US Equities</a><a href="/screener/etf?v=181&f=exch_nyse" '
                 'class="quote-header_category" title="NYSE">NYSE</a>')
    else:
        def a(kind, slug, title):
            if order == "href":
                return (f'<a     href="/screener/stocks?v=111&f={kind}_{slug}"     '
                        f'class="quote-header_category"     title="{title}" >  {title} </a>')
            return (f'<a class="quote-header_category" title="{title}" '
                    f'href="/screener/stocks?v=111&f={kind}_{slug}">{title}</a>')
        links = (a("sec", "x", sector) + a("industry", "y", industry)
                 + a("geo", "usa", "USA") + a("cap", "mega", "Mega") + a("exch", "nasd", "NASD"))
    return ('<html><div class="quote-header_meta">  <div class="quote-header_categories">'
            + links + '</div>  <div class="js-quote-actions-static"></div></div></html>')


@pytest.fixture
def store(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "DATA_DIR", tmp_path)
    monkeypatch.setattr(config, "SECTOR_MAP_PARQUET", tmp_path / "sector_map.parquet")
    monkeypatch.setattr(config, "FINVIZ_SNAPSHOT_PARQUET", tmp_path / "finviz_snapshot.parquet")
    monkeypatch.setattr(SI, "_pending", [])
    return tmp_path


# ═════════════════════════════════════════════════════════════════════════
# parsing the page header
# ═════════════════════════════════════════════════════════════════════════

def test_parse_the_sector_and_industry_links():
    assert SI.parse_categories(_page()) == {"sector": "Technology",
                                            "industry": "Consumer Electronics"}
    got = SI.parse_categories(_page("Consumer Defensive", "Beverages - Non-Alcoholic",
                                    order="title"))
    assert got == {"sector": "Consumer Defensive", "industry": "Beverages - Non-Alcoholic"}
    assert SI.parse_categories(_page("Healthcare", "Drug Manufacturers - Specialty &amp; "
                                     "Generic"))["industry"] == \
        "Drug Manufacturers - Specialty & Generic"


def test_only_the_header_block_counts():
    nav = ('<a href="/screener/stocks?f=sec_energy" title="Energy">Energy</a>'
           '<a href="/screener/stocks?f=industry_gold" title="Gold">Gold</a>')
    assert SI.parse_categories(nav + _page()) == {"sector": "Technology",
                                                  "industry": "Consumer Electronics"}
    assert SI.parse_categories(nav) == {}


def test_an_etf_or_block_page_has_no_categories():
    assert SI.parse_categories(_page(etf=True)) == {}
    assert SI.parse_categories("<html>Just a moment...</html>") == {}
    assert SI.parse_categories("") == {}


# ═════════════════════════════════════════════════════════════════════════
# the store
# ═════════════════════════════════════════════════════════════════════════

def test_the_store_merges_newest_wins(store):
    assert SI.merge_rows([{"symbol": "aapl", "sector": "Technology", "industry": "X",
                           "fetched_at": T("2026-12-01", tz="UTC")},
                          {"symbol": "CELH", "sector": "Consumer Defensive",
                           "industry": "Beverages - Non-Alcoholic"}]) == 2
    assert SI.merge_rows([{"symbol": "AAPL", "sector": "Technology",
                           "industry": "Consumer Electronics"},
                          {"symbol": "", "sector": "Energy"},
                          {"symbol": "NONE", "sector": None, "industry": None}]) == 2
    df = SI.load_store().set_index("symbol")
    assert list(df.index) == ["AAPL", "CELH", "NONE"]          # merged, not replaced
    assert df.loc["AAPL", "industry"] == "Consumer Electronics"
    assert pd.isna(df.loc["NONE", "sector"]) and pd.isna(df.loc["NONE", "industry"])
    assert list(SI.load_store().columns) == list(SI.COLUMNS)


def test_an_unreadable_store_reads_as_empty(store):
    SI.store_path().write_bytes(b"not a parquet file")
    assert SI.load_store().empty


def test_the_queue_flushes_every_50_and_with_the_snapshot(store):
    from trade_scanner_fh import finviz_snapshot as FS
    for i in range(49):
        SI.queue(f"T{i}", {"sector": "Energy", "industry": "Oil & Gas E&P"})
    assert SI.pending_count() == 49 and not SI.store_path().exists()
    assert SI.queue("T49", {"sector": "Energy"}) == 50 and SI.pending_count() == 0
    SI.queue("ZZ", {"industry": "Gold"})
    SI.queue("YY", {})                                          # a checked marker
    SI.queue("XX", None)                                        # no page: nothing
    FS.queue_row({"symbol": "ZZ", "fv_pe": 10.0})
    FS.flush_queue()
    assert {"ZZ", "YY"} <= set(SI.load_store()["symbol"]) and SI.pending_count() == 0
    assert "XX" not in set(SI.load_store()["symbol"])
    snap = FS.load_store()
    assert "sector" not in snap.columns and "industry" not in snap.columns


def test_the_earnings_fill_harvests_the_categories(store, monkeypatch):
    from trade_scanner_fh import finviz_client as FC
    from trade_scanner_fh import finviz_fill as FF

    def fake_fetch(sym):
        FC._set_snapshot({"fv_pe": 12.0})
        FC._set_categories({"sector": "Technology", "industry": "Semiconductors"})
        return []
    monkeypatch.setattr(FC, "fetch_earnings", fake_fetch)
    FF._fetch_one_ticker("NVDA", cutoff=T("2020-01-01"), now=pd.Timestamp.now().to_pydatetime())
    assert SI.pending_count() == 1
    SI.flush()
    assert SI.load_store().set_index("symbol").loc["NVDA", "industry"] == "Semiconductors"


def test_fetch_earnings_reads_the_header(monkeypatch):
    from trade_scanner_fh import finviz_client as FC

    class _R:
        status_code = 200
        text = _page("Financial", "Banks - Regional") + "<script>var x = {\"earningsData\":[]}</script>"
    monkeypatch.setattr(FC.creq, "get", lambda *a, **k: _R())
    monkeypatch.setattr(FC._limiter, "acquire", lambda: None)
    FC.fetch_earnings("ZION")
    assert FC.last_categories() == {"sector": "Financial", "industry": "Banks - Regional"}


def test_the_snapshot_sweep_harvests_the_categories(store, monkeypatch):
    from trade_scanner_fh import finviz_snapshot as FS
    from trade_scanner_fh import finviz_snapshot_fill as FSF

    class _R:
        status_code = 200
        text = (_page("Energy", "Oil & Gas Midstream")
                + "<script>var x = {\"earningsData\":[]}</script>")
    from trade_scanner_fh import finviz_client as FC
    monkeypatch.setattr(FC.creq, "get", lambda *a, **k: _R())
    monkeypatch.setattr(FC._limiter, "acquire", lambda: None)
    monkeypatch.setattr(FS, "parse_snapshot", lambda body: {"fv_pe": 9.0})
    assert FSF.fetch_page("KMI").status == FSF.OK
    assert "sector" not in FS._pending[-1] and SI.pending_count() == 1
    SI.flush()
    assert SI.load_store().set_index("symbol").loc["KMI", "sector"] == "Energy"


# ═════════════════════════════════════════════════════════════════════════
# overrides
# ═════════════════════════════════════════════════════════════════════════

def test_a_hand_edited_overrides_file_is_read_leniently(store):
    SI.overrides_path().write_text(
        "# my groups\n"
        "ticker,sector,industry\n"
        "aapl, Technology , \n"
        "\n"
        "TSLA,,Auto Manufacturers\n"
        "NVDA,AI Infrastructure,Semis\n"
        "BADLINE\n"
        "aapl,Consumer Cyclical,Consumer Electronics\n"
        ",Energy,\n", encoding="utf-8")
    ov = SI.load_overrides()
    assert ov == {"AAPL": ("Consumer Cyclical", "Consumer Electronics"),
                  "TSLA": ("", "Auto Manufacturers"),
                  "NVDA": ("AI Infrastructure", "Semis")}


def test_overrides_round_trip_and_never_raise(store):
    SI.set_override("msft", "Technology", "Software - Infrastructure")
    SI.set_override("KO", "", "Beverages")
    SI.set_override("MSFT", "Technology", "")
    assert SI.load_overrides() == {"KO": ("", "Beverages"), "MSFT": ("Technology", "")}
    text = SI.overrides_path().read_text(encoding="utf-8")
    assert text.splitlines()[0] == "ticker,sector,industry"
    assert text.splitlines()[1].startswith("KO,")                 # sorted
    SI.set_override("KO", "", "")                                  # both blank removes it
    assert SI.remove_overrides(["msft", "XX"]) == 1 and SI.load_overrides() == {}
    SI.overrides_path().write_bytes(b"\xff\xfe\x00bad")
    assert SI.load_overrides() == {}


# ═════════════════════════════════════════════════════════════════════════
# resolution
# ═════════════════════════════════════════════════════════════════════════

def test_canonical_sector_names():
    assert SI.canonical_sector("Information Technology") == "Technology"
    assert SI.canonical_sector("financials") == "Financial"
    assert SI.canonical_sector("Health Care") == "Healthcare"
    assert SI.canonical_sector("Banking") == "Financial"            # a finnhub label
    assert SI.canonical_sector("Consumer Discretionary") == "Consumer Cyclical"
    assert SI.canonical_sector("N/A") is None and SI.canonical_sector(None) is None
    assert SI.canonical_sector("AI Infrastructure") is None
    assert config.SECTOR_ETF_MAP["Financial"] == "XLF"


def test_the_three_layers():
    smap = pd.DataFrame({"ticker": ["AAA", "BBB", "CCC", "DDD", "EEE"],
                         "sector": ["Information Technology", "Health Care", "Banking",
                                    "N/A", "Energy"],
                         "sector_etf": ["XLK", "XLV", "XLF", "", "XLE"]})
    fv = pd.DataFrame({"symbol": ["BBB", "CCC", "FFF"],
                       "sector": ["Technology", None, "Utilities"],
                       "industry": ["Software - Application", "Banks - Regional",
                                    "Utilities - Regulated Electric"]})
    ov = {"DDD": ("Energy", ""), "EEE": ("AI Infrastructure", "Data Centers"),
          "FFF": ("", "My Utilities")}
    r = SI.resolve(smap, fv, ov)
    assert r["AAA"] == SI.Resolved("Technology", "", "XLK", "sector map", "")
    # finviz's sector wins over the map (and moves RS's ETF)
    assert (r["BBB"].sector, r["BBB"].etf, r["BBB"].sector_source) == \
        ("Technology", "XLK", "finviz")
    # finviz with only an industry keeps the map's sector
    assert (r["CCC"].sector, r["CCC"].industry, r["CCC"].etf) == \
        ("Financial", "Banks - Regional", "XLF")
    # a standard override sector moves RS
    assert (r["DDD"].sector, r["DDD"].etf, r["DDD"].sector_source) == ("Energy", "XLE", "override")
    # a free-text sector is shown and filtered, but RS keeps the scraped ETF
    assert (r["EEE"].sector, r["EEE"].etf, r["EEE"].custom_sector) == \
        ("AI Infrastructure", "XLE", True)
    assert r["EEE"].industry == "Data Centers"
    assert (r["FFF"].sector, r["FFF"].industry, r["FFF"].etf) == \
        ("Utilities", "My Utilities", "XLU")
    assert SI.known_sectors(r)[-1] == "AI Infrastructure" and len(SI.known_sectors(r)) == 12
    assert "Banks - Regional" in SI.known_industries(r)


def test_without_the_new_files_rs_reads_the_sector_map_exactly(store):
    pd.DataFrame({"ticker": ["AAA", "BBB", "CCC"], "sector": ["Tech", "N/A", "Mystery"],
                  "sector_etf": ["XLK", "", None]}).to_parquet(config.SECTOR_MAP_PARQUET)
    ctx = S.build_scan_context([S.ScanParams(rs_sector_enabled=True)])
    assert ctx.sector_lookup == {"AAA": "XLK"}


# ═════════════════════════════════════════════════════════════════════════
# the families
# ═════════════════════════════════════════════════════════════════════════

def _only(p, keep=()):
    for f in S.ScanParams.__dataclass_fields__:
        if f.endswith("_enabled") and getattr(p, f) and f[:-8] not in keep:
            setattr(p, f, False)
    return p


@pytest.fixture
def scan_store(store, monkeypatch):
    monkeypatch.setattr(config, "PARQUET_DIR", store / "ohlcv")
    (store / "ohlcv").mkdir()
    data_engine.clear_ohlcv_cache()
    days = pd.bdate_range("2025-06-02", "2026-09-18")
    for sym, drift in (("AAA", 0.002), ("BBB", 0.003), ("CCC", 0.001), ("DDD", 0.0),
                       ("XLK", 0.001), ("XLV", 0.0015), ("XLE", 0.0005), ("SPY", 0.0005),
                       ("ONEQ", 0.0005)):
        close = 50 * np.cumprod(np.full(len(days), 1 + drift))
        df = pd.DataFrame({"Open": close, "High": close, "Low": close, "Close": close,
                           "Volume": 1e6}, index=days)
        df.index.name = "Date"
        df.to_parquet(store / "ohlcv" / f"{sym}.parquet")
    pd.DataFrame({"ticker": ["AAA", "BBB", "CCC"],
                  "sector": ["Information Technology", "Health Care", "Energy"],
                  "sector_etf": ["XLK", "XLV", "XLE"]}).to_parquet(config.SECTOR_MAP_PARQUET)
    SI.merge_rows([{"symbol": "BBB", "sector": "Technology", "industry": "Software"},
                   {"symbol": "CCC", "sector": "Energy", "industry": "Oil & Gas E&P"}])
    yield store
    data_engine.clear_ohlcv_cache()


def _scan(**kw):
    keep = {k[:-8] for k in kw if k.endswith("_enabled")} | \
        {k[:-13] for k in kw if k.endswith("_display_only")}
    p = _only(S.ScanParams(start_date=T("2026-08-03").date(), end_date=T("2026-09-18").date(),
                           **kw), keep)
    res = S.run_scan(["AAA", "BBB", "CCC", "DDD"], p, context=S.build_scan_context([p]))
    return res.results_df.set_index("symbol") if len(res.results_df) else res.results_df, res


def test_the_sector_column_and_filter(scan_store):
    df, _res = _scan(sector_display_only=True, industry_display_only=True)
    assert df.loc["AAA", "sector"] == "Technology" and pd.isna(df.loc["AAA", "industry"])
    assert df.loc["BBB", "sector"] == "Technology"                # finviz wins
    assert df.loc["CCC", "industry"] == "Oil & Gas E&P"
    assert pd.isna(df.loc["DDD", "sector"])
    df, res = _scan(sector_enabled=True, sector_sectors=("technology",))
    assert sorted(df.index) == ["AAA", "BBB"]
    assert any(st.name == "Sector in technology" for st in res.funnel)
    df, _ = _scan(sector_enabled=True, sector_sectors=("Technology",), sector_match="exclude")
    assert sorted(df.index) == ["CCC"]                            # DDD has none: dropped
    df, _ = _scan(sector_enabled=True, sector_sectors=("Technology",), sector_match="exclude",
                  sector_keep_unknown=True)
    assert sorted(df.index) == ["CCC", "DDD"]
    df, _ = _scan(industry_enabled=True, industry_industries=("Software", "Oil & Gas E&P"))
    assert sorted(df.index) == ["BBB", "CCC"]
    df, _ = _scan(sector_enabled=True)                            # nothing ticked: keep all
    assert sorted(df.index) == ["AAA", "BBB", "CCC", "DDD"]


def test_display_only_flags_the_cells_that_would_fail(scan_store):
    df, res = _scan(sector_display_only=True, sector_sectors=("Energy",))
    assert sorted(df.index) == ["AAA", "BBB", "CCC", "DDD"]       # nothing dropped
    fails = {s: (f if isinstance(f, dict) else {})
             for s, f in df["_display_only_fails"].items()}
    assert fails["AAA"].get("sector") and fails["BBB"].get("sector")
    assert not fails["CCC"].get("sector")
    assert fails["DDD"].get("sector")                             # none, not kept


def test_overrides_move_rs_only_for_a_standard_sector(scan_store):
    base, _ = _scan(rs_sector_display_only=True)
    SI.set_override("AAA", "Healthcare", "")                      # standard: RS moves to XLV
    SI.set_override("CCC", "My Energy Picks", "Picks")            # free text: RS stays on XLE
    df, _ = _scan(rs_sector_display_only=True, sector_display_only=True,
                  industry_display_only=True)
    ctx = S.build_scan_context([S.ScanParams(rs_sector_enabled=True)])
    assert ctx.sector_lookup["AAA"] == "XLV" and ctx.sector_lookup["CCC"] == "XLE"
    assert df.loc["AAA", "rs_sector"] != pytest.approx(base.loc["AAA", "rs_sector"])
    assert df.loc["CCC", "rs_sector"] == pytest.approx(base.loc["CCC", "rs_sector"])
    assert (df.loc["CCC", "sector"], df.loc["CCC", "industry"]) == ("My Energy Picks", "Picks")
    flt, _ = _scan(sector_enabled=True, sector_sectors=("My Energy Picks",))
    assert list(flt.index) == ["CCC"]


def test_the_families_are_not_point_in_time_and_need_the_sector_data():
    for key in ("sector", "industry"):
        spec = R.get(key)
        assert spec.point_in_time is False and "sector" in spec.needs
        assert R.category_of(spec) == "Sector / Industry"
    assert S._needs_sector([S.ScanParams(industry_display_only=True)])


# ═════════════════════════════════════════════════════════════════════════
# the "multi" setting: presets, run specs
# ═════════════════════════════════════════════════════════════════════════

def test_a_preset_round_trips_the_lists():
    rows = panel_state.new_rows()
    assert rows["sector"].to_dict()["sectors"] == []
    rows["sector"].set_value("sectors", ["Technology", " technology ", "Energy", ""])
    rows["sector"].set_enabled(True)
    saved = json.loads(json.dumps(panel_state.rows_to_dict(rows)))
    again = panel_state.new_rows()
    panel_state.apply_indicators(again, saved)
    assert again["sector"].to_dict() == rows["sector"].to_dict()
    assert again["sector"].values["sectors"] == ["Technology", "Energy"]
    kw = panel_state.scan_kwargs(again)
    assert kw["sector_sectors"] == ("Technology", "Energy") and kw["sector_enabled"]
    again["sector"].set_value("sectors", 5)                      # not a list: kept
    assert again["sector"].values["sectors"] == ["Technology", "Energy"]
    again["sector"].set_value("sectors", ["Utilities", 3, None])  # non-names skipped
    assert again["sector"].values["sectors"] == ["Utilities"]


def test_an_old_preset_without_the_rows_loads_them_off():
    rows = panel_state.new_rows()
    panel_state.apply_indicators(rows, {"adr": {"enabled": True, "min_adr": 4.0}})
    assert rows["sector"].mode == "off" and rows["industry"].values["industries"] == []


def test_run_specs_take_the_lists():
    assert runspec.validate({"spec_version": 1, "indicators": {
        "sector": {"mode": "filter", "sectors": ["Technology"], "match": "exclude"},
        "industry": {"mode": "display", "industries": []}}}) == []
    errs = runspec.validate({"spec_version": 1, "indicators": {
        "industry": {"mode": "filter", "industries": "Semiconductors"}}})
    assert errs and "list of names" in errs[0]
    errs = runspec.validate({"spec_version": 1, "indicators": {
        "sector": {"mode": "filter", "sectors": ["ok", ""]}}})
    assert errs
    doc = runspec.param_doc(R.get("sector").param("sectors"))
    assert "a list of names" in doc


def test_the_backtest_refuses_them_unless_non_pit_is_allowed():
    from trade_scanner_fh import backtest as B
    res = runspec.resolve({"spec_version": 1, "window": {"timeframes": ["1M"]},
                           "indicators": {"sector": {"mode": "filter",
                                                     "sectors": ["Energy"]}}},
                          latest=T("2026-09-18").date())
    assert "sector" in B.non_pit_families(res)


# ═════════════════════════════════════════════════════════════════════════
# the panel's multi-select control (offscreen)
# ═════════════════════════════════════════════════════════════════════════

def test_the_multi_pick_button_speaks_the_spin_box_api(_qapp, store):
    from trade_scanner_fh.gui.multi_pick import MultiPickButton, MultiPickDialog
    b = MultiPickButton("Sector — Sectors", "sectors", noun="sectors")
    seen = []
    b.valueChanged.connect(seen.append)
    assert b.value() == [] and b.text().startswith("Any sector")
    assert MultiPickButton("t", "industries", noun="industries").text().startswith(
        "Any industry")
    b.setValue(["Energy", "energy", "Utilities"])
    assert b.value() == ["Energy", "Utilities"] and b.text().startswith("2 sectors")
    assert seen == [["Energy", "Utilities"]]
    b.setValue(["Energy", "Utilities"])
    assert len(seen) == 1                                         # no change, no signal
    dlg = MultiPickDialog("t", SI.known_sectors(), ["Gone Sector", "Energy"])
    assert dlg.listw.item(0).text() == "Gone Sector"              # a stale pick stays listed
    assert dlg.picked() == ["Gone Sector", "Energy"]
    dlg.search.setText("tech")
    shown = [dlg.listw.item(i).text() for i in range(dlg.listw.count())
             if not dlg.listw.item(i).isHidden()]
    assert shown == ["Technology"]
    dlg._tick_shown(True)
    assert "Technology" in dlg.picked()
    dlg._clear_all()
    assert dlg.picked() == []


def test_the_panel_row_saves_and_loads_the_lists(_qapp, store):
    from trade_scanner_fh.gui.widgets import IndicatorPanel
    panel = IndicatorPanel()
    row = panel.rows["industry"]
    row.set_value("industries", ["Gold", "Silver"])
    row.set_enabled(True)
    d = panel.to_dict()
    assert d["industry"]["industries"] == ["Gold", "Silver"]
    panel2 = IndicatorPanel()
    panel2.from_dict(json.loads(json.dumps(d)))
    assert panel2.rows["industry"].value("industries") == ["Gold", "Silver"]
    assert panel2.to_dict()["industry"] == d["industry"]


# ═════════════════════════════════════════════════════════════════════════
# the overrides editor (offscreen)
# ═════════════════════════════════════════════════════════════════════════

def test_set_sector_dialog_saves_clears_and_shows_the_scrapes(_qapp, store):
    from PyQt6.QtWidgets import QLabel
    from trade_scanner_fh.gui.sector_overrides import OverridesDialog, SetSectorDialog
    pd.DataFrame({"ticker": ["AAA"], "sector": ["Health Care"],
                  "sector_etf": ["XLV"]}).to_parquet(config.SECTOR_MAP_PARQUET)
    SI.merge_rows([{"symbol": "AAA", "industry": "Biotechnology"}])
    dlg = SetSectorDialog(["aaa"])
    text = " ".join(w.text() for w in dlg.findChildren(QLabel))
    assert "Healthcare" in text and "Biotechnology" in text
    assert dlg.sector.count() == 1 + 11 and dlg.industry.findText("Biotechnology") >= 0
    assert not dlg.btn_clear.isEnabled()
    dlg.sector.setCurrentText("My Biotech Basket")
    dlg._save()
    assert SI.load_overrides() == {"AAA": ("My Biotech Basket", "")}
    again = SetSectorDialog(["AAA"])
    assert again.values() == ("My Biotech Basket", "") and again.btn_clear.isEnabled()
    many = SetSectorDialog(["BBB", "CCC"])
    many.industry.setCurrentText("Gene Therapy")
    many._save()
    assert SI.load_overrides()["CCC"] == ("", "Gene Therapy")
    lst = OverridesDialog()
    assert lst.table.rowCount() == 3 and lst.table.item(0, 0).text() == "AAA"
    assert lst.table.item(0, 3).text() == "Healthcare"            # the scraped sector beside it
    lst.table.selectRow(1)
    assert lst._remove(confirm=False) == 1 and lst.table.rowCount() == 2
    again._clear()
    assert set(SI.load_overrides()) == {"CCC"}


def test_the_row_menu_offers_the_override(_qapp, store):
    from trade_scanner_fh.gui.widgets import ResultsTable
    t = ResultsTable()
    got = []
    t.sector_override_requested.connect(got.append)
    t.sector_override_requested.emit(["AAA"])
    assert got == [["AAA"]]
    import inspect
    src = inspect.getsource(ResultsTable._show_row_context_menu)
    assert "sector_override_requested" in src and "Set sector / industry" in src


# ═════════════════════════════════════════════════════════════════════════
# the industry fill (Phase 11 follow-up, 2026-12-03): one attribute run fills
# every ticker's sector and industry; the revisions sweep keeps them too
# ═════════════════════════════════════════════════════════════════════════

def test_a_page_without_categories_is_a_checked_marker(store):
    SI.queue("SPY", {})
    SI.flush()
    df = SI.load_store().set_index("symbol")
    assert "SPY" in df.index and pd.isna(df.loc["SPY", "sector"])
    assert SI.missing_symbols(["SPY", "QQQ"]) == ["QQQ"]       # asked once, not again
    assert SI.known_industries() == [] and SI.resolve(None, SI.load_store(), {}) \
        ["SPY"].etf == ""                                       # and it adds nothing


def test_a_marker_never_erases_known_values_but_values_replace_a_marker(store):
    SI.merge_rows([{"symbol": "AAPL", "sector": "Technology",
                    "industry": "Consumer Electronics"}, {"symbol": "SPY"}])
    assert SI.merge_rows([{"symbol": "AAPL", "sector": None, "industry": "  "}]) == 0
    assert SI.load_store().set_index("symbol").loc["AAPL", "industry"] == \
        "Consumer Electronics"
    assert SI.merge_rows([{"symbol": "SPY", "sector": "Financial",
                           "industry": "Asset Management"}]) == 1
    df = SI.load_store().set_index("symbol")
    assert df.loc["SPY", "industry"] == "Asset Management"
    assert SI.merge_rows([{"symbol": "SPY", "sector": "", "industry": None},
                          {"symbol": "IWM", "sector": None, "industry": None}]) == 1
    df = SI.load_store().set_index("symbol")
    assert df.loc["SPY", "sector"] == "Financial" and "IWM" in df.index


def test_blank_strings_are_stored_as_missing(store):
    SI.merge_rows([{"symbol": "ABC", "sector": " ", "industry": "Gold "}])
    row = SI.load_store().set_index("symbol").loc["ABC"]
    assert row["sector"] is None or pd.isna(row["sector"])
    assert row["industry"] == "Gold"


def test_missing_symbols_keeps_order_and_drops_skip_and_duplicates(store):
    assert SI.missing_symbols(["b", "A", "b", "", None, "c"], skip={"c"}) == ["B", "A"]
    SI.merge_rows([{"symbol": "A", "sector": "Energy"}])
    assert SI.missing_symbols(["B", "a", "C"]) == ["B", "C"]


def test_fetch_earnings_tells_no_page_from_a_page_without_categories(monkeypatch):
    from trade_scanner_fh import finviz_client as FC
    monkeypatch.setattr(FC._limiter, "acquire", lambda: None)

    class _Fund:
        status_code = 200
        text = _page(etf=True) + "<script>var x = {\"earningsData\":[]}</script>"
    monkeypatch.setattr(FC.creq, "get", lambda *a, **k: _Fund())
    FC.fetch_earnings("SPY")
    assert FC.last_categories() == {}

    class _Gone:
        status_code = 404
        text = ""
    monkeypatch.setattr(FC.creq, "get", lambda *a, **k: _Gone())
    FC.fetch_earnings("GONE")
    assert FC.last_categories() is None


def test_the_earnings_fill_records_a_marker_for_a_page_without_categories(store, monkeypatch):
    from trade_scanner_fh import finviz_client as FC
    from trade_scanner_fh import finviz_fill as FF

    def fake_fetch(sym):
        FC._set_snapshot(None)
        FC._set_categories({} if sym == "FUND" else None)
        return [] if sym == "FUND" else None
    monkeypatch.setattr(FC, "fetch_earnings", fake_fetch)
    now = pd.Timestamp.now().to_pydatetime()
    FF._fetch_one_ticker("FUND", cutoff=T("2020-01-01"), now=now)
    FF._fetch_one_ticker("FAIL", cutoff=T("2020-01-01"), now=now)
    SI.flush()
    assert set(SI.load_store()["symbol"]) == {"FUND"}


def _revisions_harness(monkeypatch, pages):
    """`revisions_sweep.fetch_one` over fake finviz pages: {sym: categories or
    None (a failed fetch)}."""
    from trade_scanner_fh import finviz_client as FC
    from trade_scanner_fh import finviz_fill as FF
    from trade_scanner_fh import revisions_sweep as RS

    def fake_fetch(sym):
        cats = pages.get(sym)
        FC._set_categories(cats)
        if cats is None:
            FC._set_failure(FC.FAIL_NETWORK)
            return None
        return []
    monkeypatch.setattr(FC, "fetch_earnings", fake_fetch)
    monkeypatch.setattr(FF, "store_page_revisions", lambda sym, data: 1)
    return RS


def test_the_revisions_sweep_keeps_the_sector_and_industry(store, monkeypatch):
    RS = _revisions_harness(monkeypatch, {
        "NVDA": {"sector": "Technology", "industry": "Semiconductors"},
        "SPY": {}, "DOWN": None})
    summary = RS.run_refresh(["NVDA", "SPY", "DOWN"], sleep=lambda s: None)
    assert summary[RS.OK] == 2 and summary[RS.ERROR] + summary[RS.NETWORK] == 1
    assert SI.pending_count() == 0                              # flushed at the end
    df = SI.load_store().set_index("symbol")
    assert df.loc["NVDA", "industry"] == "Semiconductors"
    assert "SPY" in df.index and "DOWN" not in df.index


def test_a_stopped_revisions_sweep_still_saves_what_it_harvested(store, monkeypatch):
    RS = _revisions_harness(monkeypatch, {
        "A": {"sector": "Energy", "industry": "Uranium"},
        "B": {"sector": "Energy", "industry": "Uranium"}})
    calls = []

    def stop():
        calls.append(1)
        return len(calls) > 1
    summary = RS.run_refresh(["A", "B"], should_stop=stop, sleep=lambda s: None)
    assert summary["stopped"] and summary["done"] == 1
    assert list(SI.load_store()["symbol"]) == ["A"]


def _due(universe, skip=frozenset(), *, gap=False):
    from trade_scanner_fh import finviz_snapshot_fill as FSF
    d = FSF.due(universe, skip=set(skip), gap=gap)
    return d.todo, d.sector_only


def test_the_attribute_refresh_adds_tickers_without_a_sector_row(store):
    from trade_scanner_fh import finviz_snapshot as FS
    now = pd.Timestamp.now(tz="UTC")
    FS.merge_rows([{"symbol": s, "fv_pe": 1.0, "fetched_at": now} for s in ("A", "B", "C")]
                  + [{"symbol": "OLD", "fv_pe": 1.0,
                      "fetched_at": now - pd.Timedelta(days=30)}])
    SI.merge_rows([{"symbol": "A", "sector": "Energy"}, {"symbol": "OLD", "sector": "Energy"}])
    universe = ["A", "B", "C", "OLD", "NEW", "SKIP"]
    # stale first (never fetched, then oldest), then the fresh ones with no sector row
    assert _due(universe, {"SKIP"}) == (["NEW", "OLD", "B", "C"], 2)
    # the gap fill: no snapshot at all, then no sector row; aged rows stay out
    assert _due(universe, {"SKIP"}, gap=True) == (["NEW", "B", "C"], 2)
    SI.merge_rows([{"symbol": s} for s in ("B", "C", "NEW")])
    assert _due(universe, {"SKIP"}) == (["NEW", "OLD"], 0)


def test_the_due_note_wording():
    from trade_scanner_fh.gui.main_window import MainWindow
    from trade_scanner_fh.finviz_snapshot_fill import Due
    note = MainWindow._sweep_due_note
    assert note(Due([], set())) == ""
    assert note(Due([], set(), 1234)) == " (1,234 only for their sector / industry)"
    assert note(Due([], set(), 0, 5)) == " (5 only for their estimate revisions)"


class _SweepWindow:
    """Just enough of MainWindow for the three attribute-run entry points."""

    def __init__(self, universe):
        from trade_scanner_fh.gui.main_window import MainWindow as MW
        self._mw = MW
        self.universe = universe
        self.started = None
        self.stamped = False
        self._fv_sweep_worker = None
        self._fv_sweep_kind = "refresh"
        self.status = type("S", (), {"showMessage": lambda *a: None})()

    def __getattr__(self, name):                    # borrow the real methods
        attr = getattr(self._mw, name)
        return attr.__get__(self) if callable(attr) and not isinstance(
            self._mw.__dict__.get(name), staticmethod) else attr

    def _finviz_universe_symbols(self):
        return list(self.universe)

    def _combined_finviz_snapshot_skip_set(self):
        return set()

    def _combined_finviz_skip_set(self):
        return set()

    def _start_finviz_sweep(self, due, skip, *, kind="refresh"):
        self.started = (list(due.todo), kind)

    def _is_finviz_sweep_due(self):
        return True

    def _stamp_finviz_sweep_done(self):
        self.stamped = True


@pytest.fixture
def fresh_snapshots(store):
    from trade_scanner_fh import finviz_snapshot as FS
    now = pd.Timestamp.now(tz="UTC")
    FS.merge_rows([{"symbol": s, "fv_pe": 1.0, "fetched_at": now} for s in ("A", "B")])
    SI.merge_rows([{"symbol": "A", "sector": "Energy"}])
    return store


def _answer(monkeypatch, said):
    from PyQt6.QtWidgets import QMessageBox
    from trade_scanner_fh.gui import main_window as MWmod

    def q(parent, title, text, *a, **k):
        said.append(text)
        return QMessageBox.StandardButton.Yes
    monkeypatch.setattr(MWmod.QMessageBox, "question", q)
    monkeypatch.setattr(MWmod.QMessageBox, "information", lambda *a, **k: said.append(a[2]))


@pytest.mark.parametrize("entry, kind", [("_refresh_finviz_attributes", "refresh"),
                                         ("_gap_fill_finviz_attributes", "gap"),
                                         ("_maybe_prompt_finviz_sweep", "refresh")])
def test_every_attribute_run_fetches_the_missing_sector_rows(_qapp, fresh_snapshots,
                                                             monkeypatch, entry, kind):
    said = []
    _answer(monkeypatch, said)
    win = _SweepWindow(["A", "B"])                  # both fresh; B has no sector row
    getattr(win._mw, entry)(win)
    assert win.started == (["B"], kind)
    assert "1 only for their sector / industry" in said[-1]


def test_the_coverage_report_counts_them(_qapp, fresh_snapshots, monkeypatch):
    said = []
    _answer(monkeypatch, said)
    win = _SweepWindow(["A", "B"])
    win._mw._finviz_attribute_status(win)
    assert "Stale or missing: 1 (1 only for their sector / industry)" in said[-1]


def test_nothing_due_means_nothing_offered(_qapp, fresh_snapshots, monkeypatch):
    SI.merge_rows([{"symbol": "B"}])                 # a fund: checked, nothing listed
    said = []
    _answer(monkeypatch, said)
    win = _SweepWindow(["A", "B"])
    win._mw._maybe_prompt_finviz_sweep(win)
    assert win.started is None and win.stamped and not said


def test_without_a_data_dir_fixture_the_sector_files_go_to_a_temp_folder():
    """conftest seals them: a fill driven by a test that never re-pointed
    DATA_DIR must not write the dev store's sector_industry.parquet."""
    assert config.DATA_DIR not in SI.store_path().parents
    assert config.DATA_DIR not in SI.overrides_path().parents
