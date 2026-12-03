"""v9.0.0 Phase 10 — the filter pane: categories, chips, pills, Favorites.

Presentation only. Every row still exists from the start and owns its value,
so a scan, a preset and the run spec see exactly what they saw before; the
pane reads the panel and never holds a value of its own.
"""
from __future__ import annotations

import dataclasses
import json
from datetime import date

import pytest

from trade_scanner_fh import scanner as S
from trade_scanner_fh.filters import registry as R
from trade_scanner_fh.filters.spec import BuildContext

BRIEF_ORDER = ("Trend", "Gaps", "Range / Volatility", "Volume",
               "Relative Strength",
               "Sector / Industry",                 # v9.0.0 Phase 11 (owner)
               "Earnings Dates", "Earnings",
               "Quarter Series", "Revisions", "Quality / Finviz", "Options")


# ======================================================================
# Registry: categories (Qt-free)
# ======================================================================

def test_categories_follow_the_brief_and_cover_every_row_once():
    cats = R.panel_categories()
    assert tuple(c for c, _i in cats) == BRIEF_ORDER == R.CATEGORY_ORDER
    keys = [it[1].key for _c, items in cats for it in items if it[0] == "row"]
    assert sorted(keys) == sorted(R.REGISTRY), "every family exactly once"
    assert len(keys) == len(set(keys))
    assert all(any(it[0] == "row" for it in items) for _c, items in cats)


@pytest.mark.parametrize("key, cat", [
    ("sma1", "Trend"), ("top_pct", "Trend"), ("max_neg_gap", "Gaps"),
    ("adr", "Range / Volatility"), ("price_zscore", "Range / Volatility"),
    ("dollar_vol", "Volume"), ("rs_line_high", "Relative Strength"),
    ("days_until_er_max", "Earnings Dates"), ("sue_eps", "Earnings"),
    ("yoy_rev_pct", "Earnings"), ("accel_rev_yoy", "Quarter Series"),
    ("rev_eps_fy", "Revisions"), ("fwd_pe_compress", "Revisions"),
    ("fcf_ni_proxy", "Quality / Finviz"), ("fv_market_cap", "Quality / Finviz"),
    ("beta_calc", "Options"), ("fv_optionable", "Options"),
])
def test_a_rows_category(key, cat):
    assert R.category_of(R.get(key)) == cat


def test_a_new_family_lands_in_its_groups_category_and_can_name_one():
    base = R.get("rvol")
    new = dataclasses.replace(base, key="x_new", section="Some New Section")
    assert R.category_of(new) == "Volume"
    named = dataclasses.replace(new, category="Gaps")
    assert R.category_of(named) == "Gaps"


def _items(cat):
    return dict(R.panel_categories())[cat]


def test_sections_become_sub_headers_and_finviz_stays_collapsible():
    rv = [it[1] for it in _items("Range / Volatility") if it[0] == "sub"]
    assert rv == ["Momentum / Prior Move", "Volatility Contraction", "Volatility"]
    # A section named after its category is not repeated as a header.
    assert [it[1] for it in _items("Trend") if it[0] == "sub"] == [
        "Momentum / Prior Move"]
    qf = [it[1] for it in _items("Quality / Finviz") if it[0] == "collapsible"]
    assert qf[0] == "Valuation" and "Info" in qf
    # A sub-section holding a whole category is the category: no fold.
    assert not [it for it in _items("Revisions") if it[0] != "row"]
    assert not [it for it in _items("Options") if it[0] != "row"]


# ======================================================================
# Registry: chip text
# ======================================================================

def _params(**kw):
    return dataclasses.replace(S.ScanParams(start_date=date(2026, 1, 2),
                                            end_date=date(2026, 11, 6)), **kw)


def test_chip_text_is_the_funnel_label():
    p = _params(adr_enabled=True, dollar_vol_enabled=True)
    texts = R.chip_texts(p)
    for key in ("adr", "dollar_vol"):
        want = [n for n, _f in R.family_stages(key, p, BuildContext())]
        assert texts[key] == "; ".join(want)
    assert "ADR%" in texts["adr"] and ">=" in texts["adr"]


def test_a_display_only_chip_shows_the_threshold_its_cells_use():
    filt = R.chip_texts(_params(rvol_enabled=True))["rvol"]
    disp = R.chip_texts(_params(rvol_enabled=False, rvol_display_only=True))["rvol"]
    assert disp == filt


def test_rows_that_are_off_have_no_chip_and_top_pct_has_its_own():
    p = _params(top_pct_enabled=True, top_pct_cutoff=7.5)
    texts = R.chip_texts(p)
    assert texts["top_pct"] == "Top 7.5% Gain"
    off = [s.key for s in R.STANDARD_SPECS if not s.is_live(p)]
    assert not set(off) & set(texts)


def test_finviz_chips():
    p = _params(finviz_filters={
        "market_cap": {"enabled": True, "display_only": False,
                       "min": 2e9, "max": None},
        "optionable": {"enabled": True, "display_only": False,
                       "min": 1.0, "max": 1.0},
        "pe": {"enabled": False, "display_only": True, "min": None, "max": 30.0},
    })
    texts = R.chip_texts(p)
    assert texts["fv_market_cap"].startswith("Market Cap >= ")
    assert texts["fv_optionable"] == "Optionable: yes"
    assert texts["fv_pe"].startswith("P/E <= 30")


# ======================================================================
# The panel
# ======================================================================

@pytest.fixture
def panel(_qapp):
    from trade_scanner_fh.gui.widgets import IndicatorPanel
    p = IndicatorPanel()
    yield p
    p.deleteLater()


def _shown(panel, key):
    return panel._slots[key].isVisibleTo(panel)


def test_rows_keep_the_v820_order_and_presets_ignore_the_view(panel):
    order = [it[1].key for it in R.panel_layout() if it[0] == "row"]
    assert list(panel.rows) == order
    before = panel.to_dict()
    for cat in panel.categories():
        panel.set_category(cat)
    panel.set_favorite("hv_pct", True)
    assert panel.to_dict() == before
    assert list(panel.to_dict()) == list(before)
    assert "favorites" not in json.dumps(panel.to_dict())


def test_one_category_at_a_time(panel):
    panel.set_category("Gaps")
    assert panel.current_category() == "Gaps"
    assert _shown(panel, "current_gap") and not _shown(panel, "adr")
    assert panel._pages["Gaps"].isVisibleTo(panel)
    assert not panel._pages["Trend"].isVisibleTo(panel)
    with pytest.raises(KeyError):
        panel.set_category("Nope")


def test_favorites_view_shows_only_starred_rows_across_categories(panel):
    panel.set_category(panel.FAVORITES)
    assert panel._fav_empty.isVisibleTo(panel), "the empty-state hint"
    panel.set_favorite("fv_pe", True)          # inside a closed finviz fold
    panel.set_favorite("adr", True)
    assert panel.favorites() == ["adr", "fv_pe"], "panel order, not click order"
    assert not panel._fav_empty.isVisibleTo(panel)
    assert _shown(panel, "adr") and _shown(panel, "fv_pe")
    assert not _shown(panel, "adr_dollar") and not _shown(panel, "sma1")
    btn, body = panel._collapsible_sections["Valuation"]
    assert body.isVisibleTo(panel) and not btn.isVisibleTo(panel)
    # Leaving Favorites restores the category view and the fold's state.
    panel.set_category("Quality / Finviz")
    assert btn.isVisibleTo(panel) and not body.isVisibleTo(panel)
    assert _shown(panel, "fv_market_cap") is False   # closed fold
    panel.set_category("Range / Volatility")
    assert _shown(panel, "adr_dollar")


def test_category_counts(panel):
    counts = panel.category_counts()
    base_trend = counts["Trend"]
    panel.rows["rvol"].set_enabled(True)
    panel.rows["ud_vol"].set_value("display_only", True)
    c = panel.category_counts()
    assert c["Volume"] == counts["Volume"] + 2
    assert c["Trend"] == base_trend
    assert c[panel.FAVORITES] == 0
    panel.set_favorite("rvol", True)
    assert panel.category_counts()[panel.FAVORITES] == 1
    assert sum(v for k, v in c.items() if k != panel.FAVORITES) == len(
        panel.active_rows())


def test_row_mode(panel):
    panel.rows["rvol"].set_enabled(True)
    panel.rows["ud_vol"].set_value("display_only", True)
    assert panel.row_mode("rvol") == "filter"
    assert panel.row_mode("ud_vol") == "display"
    assert panel.row_mode("vol_dryup") is None
    assert ("rvol", "filter") in panel.active_rows()
    assert ("ud_vol", "display") in panel.active_rows()


def test_go_to_row_opens_its_category_and_fold(panel):
    panel.set_category("Trend")
    panel.go_to_row("fv_pe")
    assert panel.current_category() == "Quality / Finviz"
    btn, body = panel._collapsible_sections["Valuation"]
    assert btn.isChecked() and body.isVisibleTo(panel)
    assert panel._slots["fv_pe"].property("flash") is True


def test_go_to_a_starred_row_stays_in_favorites(panel):
    panel.set_favorite("hv", True)
    panel.set_category(panel.FAVORITES)
    panel.go_to_row("hv")
    assert panel.current_category() == panel.FAVORITES
    panel.go_to_row("sma1")                    # not starred: its category
    assert panel.current_category() == "Trend"


def test_switch_off_clears_filter_and_display_and_keeps_greyouts(panel):
    row = panel.rows["accel_eps_surp"]
    row.set_enabled(True)
    row.spinboxes["backward_only"].setChecked(True)
    assert not row.spinboxes["selection"].isEnabled()
    panel.switch_off("accel_eps_surp")
    assert panel.row_mode("accel_eps_surp") is None
    assert not row.spinboxes["selection"].isEnabled(), "greyout re-applied"
    panel.rows["ud_vol"].set_value("display_only", True)
    panel.switch_off("ud_vol")
    assert panel.row_mode("ud_vol") is None


def _muted(w):
    from trade_scanner_fh.gui.widgets import IndicatorRow
    return not w.isEnabled() and w.styleSheet() == IndicatorRow._GREYED_INPUT_STYLE


def test_x_on_a_display_row_keeps_its_greyed_inputs_grey(panel, _qapp):
    """(Un)ticking Display Only runs the row's own slot, which strips every
    input's stylesheet — the muted look of a greyed input with it."""
    rs = panel.rows["rs_market"]
    rs.spinboxes["scan_window"].setChecked(True)
    rs.set_value("display_only", True)
    surge = panel.rows["surge"]
    surge.set_value("mode", "trend")
    surge.set_value("display_only", True)
    _qapp.processEvents()                       # the batched re-apply
    assert _muted(rs.spinboxes["lookback"]) and _muted(surge.spinboxes["days"])
    panel.switch_off("rs_market")
    panel.switch_off("surge")
    assert _muted(rs.spinboxes["lookback"]), "RS Days greyed by Scan Window"
    assert _muted(surge.spinboxes["days"]), "Surge Days greyed in trend mode"


def test_unticking_display_by_hand_restores_the_greyouts(panel, _qapp):
    surge = panel.rows["surge"]
    surge.set_value("mode", "trend")
    surge.set_value("display_only", True)
    surge.display_only.setChecked(False)          # the user's click
    _qapp.processEvents()
    assert _muted(surge.spinboxes["days"])


def test_changes_are_batched_into_one_notice(panel, _qapp):
    hits = []
    panel.filters_changed.connect(lambda: hits.append(1))
    _qapp.processEvents()
    hits.clear()
    for key in ("rvol", "adr", "hv", "sma1"):
        panel.rows[key].set_enabled(not panel.rows[key].is_enabled())
    panel.rows["adr"].set_value("period", 21)
    assert hits == []
    _qapp.processEvents()
    assert hits == [1]


# ======================================================================
# Favorites: the file
# ======================================================================

def test_a_star_is_saved_and_comes_back(panel, _qapp):
    from trade_scanner_fh.gui import filter_favorites as ff
    from trade_scanner_fh.gui.widgets import IndicatorPanel
    panel._stars["atr_ratio"].click()
    data = json.loads(ff._favorites_path().read_text(encoding="utf-8"))
    assert data == {"version": 1, "favorites": ["atr_ratio"]}
    again = IndicatorPanel()
    try:
        assert again.favorites() == ["atr_ratio"]
        assert again._stars["atr_ratio"].isChecked()
        assert again.current_category() == again.FAVORITES, "Favorites first"
    finally:
        again.deleteLater()
    panel._stars["atr_ratio"].click()
    assert json.loads(ff._favorites_path().read_text(encoding="utf-8"))[
        "favorites"] == []


@pytest.mark.parametrize("content", [
    "{not json", "[1, 2]", '{"favorites": "hv"}', "\x00\xff",
])
def test_a_corrupt_file_is_no_favorites(_qapp, content):
    from trade_scanner_fh.gui import filter_favorites as ff
    from trade_scanner_fh.gui.widgets import IndicatorPanel
    ff._favorites_path().write_text(content, encoding="latin-1")
    assert ff.load_favorites() == []
    p = IndicatorPanel()
    try:
        assert p.favorites() == []
        assert p.current_category() == "Trend"
    finally:
        p.deleteLater()


def test_unknown_and_repeated_keys_are_dropped():
    from trade_scanner_fh.gui import filter_favorites as ff
    ff._favorites_path().write_text(json.dumps(
        {"version": 1, "favorites": ["hv", "gone_family", "hv", 3, "adr"]}),
        encoding="utf-8")
    assert ff.load_favorites(known=R.REGISTRY) == ["hv", "adr"]
    assert ff.load_favorites() == ["hv", "gone_family", "adr"]


def test_the_write_is_atomic_and_a_failure_is_not_fatal(monkeypatch):
    from trade_scanner_fh import config
    from trade_scanner_fh.gui import filter_favorites as ff
    calls = []
    real = config.atomic_write_text
    monkeypatch.setattr(config, "atomic_write_text",
                        lambda path, text, **kw: calls.append(path) or real(path, text, **kw))
    assert ff.save_favorites(["hv", "hv", "adr"]) is True
    assert calls == [ff._favorites_path()]
    assert json.loads(ff._favorites_path().read_text(encoding="utf-8"))[
        "favorites"] == ["hv", "adr"]

    def boom(*_a, **_k):
        raise OSError("read-only")
    monkeypatch.setattr(config, "atomic_write_text", boom)
    assert ff.save_favorites(["hv"]) is False


def test_tests_never_touch_the_real_favorites_file():
    from trade_scanner_fh import config
    from trade_scanner_fh.gui import filter_favorites as ff
    assert ff._favorites_path() != config.DATA_DIR / config.FILTER_FAVORITES_FILE


def test_the_file_lives_in_the_data_dir_by_default(monkeypatch, tmp_path):
    from trade_scanner_fh import config
    from trade_scanner_fh.gui import filter_favorites as ff
    monkeypatch.undo()                          # drop the fixture redirect
    monkeypatch.setattr(config, "DATA_DIR", tmp_path)
    assert ff._favorites_path() == tmp_path / "filter_favorites.json"


# ======================================================================
# The pane: chips and pills
# ======================================================================

@pytest.fixture
def pane(panel, _qapp):
    from trade_scanner_fh.gui.filter_pane import FilterPane
    fp = FilterPane(panel)
    fp.resize(520, 900)
    yield fp
    fp.deleteLater()


def _settle(app):
    for _ in range(3):
        app.processEvents()


def test_one_chip_per_live_row_styled_by_mode(pane, panel, _qapp):
    from trade_scanner_fh.gui.filter_pane import chip_display_text
    panel.rows["rvol"].set_enabled(True)
    panel.rows["ud_vol"].set_value("display_only", True)
    _settle(_qapp)
    chips = {c.key: c for c in pane.chips}
    assert [(c.key, c.mode) for c in pane.chips] == panel.active_rows()
    assert chips["rvol"].property("mode") == "filter"
    assert chips["ud_vol"].property("mode") == "display"
    today = date.today()
    texts = R.chip_texts(panel.build_scan_params(today, today))
    assert chips["rvol"].full_text == texts["rvol"]
    assert chips["rvol"].label.text() == chip_display_text(texts["rvol"]).replace("&", "&&")
    assert "≥" in chips["rvol"].label.text()


def test_a_chip_click_shows_its_row_and_x_switches_it_off(pane, panel, _qapp):
    panel.rows["fv_pe"].set_enabled(True)
    _settle(_qapp)
    chip = next(c for c in pane.chips if c.key == "fv_pe")
    panel.set_category("Trend")
    chip.label.click()
    assert panel.current_category() == "Quality / Finviz"
    assert panel._collapsible_sections["Valuation"][0].isChecked()
    chip.close_btn.click()
    assert panel.row_mode("fv_pe") is None
    _settle(_qapp)
    assert "fv_pe" not in [c.key for c in pane.chips]


def test_chips_wrap_and_never_widen_the_pane(pane, panel, _qapp):
    min_before = pane.minimumSizeHint().width()
    for key in ("accel_eps_surp", "accel_rev_surp", "accel_eps_yoy",
                "accel_rev_yoy", "consec_eps_growth", "rs_line_high", "surge",
                "rvol", "adr", "hv", "range_stair", "sue_eps", "er_reaction"):
        panel.rows[key].set_enabled(True)
    _settle(_qapp)
    assert len(pane.chips) >= 13
    assert pane.minimumSizeHint().width() <= max(min_before, 400)
    flow = pane._chip_flow
    assert flow.heightForWidth(300) > flow.heightForWidth(2000), "wraps"
    from trade_scanner_fh.gui.filter_pane import CHIP_MAX_CHARS
    assert all(len(c.label.text().replace("&&", "&")) <= CHIP_MAX_CHARS
               for c in pane.chips)


def test_ampersands_show_in_chips_and_pills(pane, panel, _qapp):
    panel.rows["rs_market"].set_enabled(True)
    _settle(_qapp)
    chip = next(c for c in pane.chips if c.key == "rs_market")
    assert "S&&P" in chip.label.text(), "a lone & is a shortcut marker"


def test_pills_switch_categories_and_show_counts(pane, panel, _qapp):
    assert list(pane.pills) == [panel.FAVORITES, *BRIEF_ORDER]
    pane.pills["Volume"].click()
    assert panel.current_category() == "Volume"
    assert pane.pills["Volume"].isChecked()
    assert sum(b.isChecked() for b in pane.pills.values()) == 1
    panel.rows["rvol"].set_enabled(True)
    _settle(_qapp)
    n = panel.category_counts()["Volume"]
    assert pane.pills["Volume"].text() == f"Volume  {n}"
    assert pane.pills["Volume"].property("live") is True
    assert pane.pills["Gaps"].toolTip().startswith("Show the Gaps rows")
    assert "Volume" in pane.category_toggle.text()


def test_both_bars_fold_and_start_open(pane, panel, _qapp):
    assert pane.active_toggle.isChecked() and pane.category_toggle.isChecked()
    assert pane.active_body.isVisibleTo(pane) and pane.category_body.isVisibleTo(pane)
    assert pane.active_toggle.text().startswith("▾")
    pane.active_toggle.click()
    pane.category_toggle.click()
    assert not pane.active_body.isVisibleTo(pane)
    assert not pane.category_body.isVisibleTo(pane)
    assert pane.active_toggle.text().startswith("▸")
    panel.rows["rvol"].set_enabled(True)
    _settle(_qapp)
    n = len(panel.active_rows())
    assert f"Active filters  {n}" in pane.active_toggle.text(), "count when folded"
    assert pane.active_toggle.toolTip()


def test_no_filters_says_so(pane, panel, _qapp):
    for key, _m in panel.active_rows():
        panel.switch_off(key)
    _settle(_qapp)
    assert pane.chips == []
    assert pane._none_label.isVisibleTo(pane)


def test_the_pane_adds_no_keyboard_shortcuts(pane):
    """HOTKEY behaviour is unchanged: nothing in the pane claims a key. Three
    finviz fold headers ("Growth & Estimates", ...) used to read their "&"
    as a mnemonic, showing without it and claiming Alt+Space."""
    from PyQt6.QtGui import QShortcut
    assert pane.findChildren(QShortcut) == []
    from PyQt6.QtWidgets import QAbstractButton
    claimed = [b.text() for b in pane.findChildren(QAbstractButton)
               if not b.shortcut().isEmpty()]
    assert claimed == []
    btn, _body = pane.panel._collapsible_sections["Growth & Estimates"]
    assert "Growth && Estimates" in btn.text()
    btn.setChecked(True)
    assert "Growth && Estimates" in btn.text() and btn.shortcut().isEmpty()


# ======================================================================
# The window
# ======================================================================

@pytest.fixture
def window(_qapp, tmp_parquets, monkeypatch):
    from trade_scanner_fh.gui import main_window as mw_mod
    monkeypatch.setattr(mw_mod, "PRESETS_DIR", tmp_parquets / "presets")
    (tmp_parquets / "presets").mkdir(exist_ok=True)
    w = mw_mod.MainWindow()
    yield w
    w.close()
    w.deleteLater()


def test_the_window_holds_the_pane_and_the_panel_in_it(window):
    assert window.filter_pane.panel is window.indicator_panel
    assert window._top_splitter.widget(0) is window.filter_pane


def test_spec_button_runs_the_scans_menu_actions(window):
    acts = window.btn_spec.menu().actions()
    assert acts == [window.act_run_from_spec, window.act_save_run_spec]
    assert window._top_bar.isAncestorOf(window.btn_spec)


def test_a_preset_round_trip_is_unchanged_and_carries_no_stars(window, monkeypatch):
    from PyQt6.QtWidgets import QInputDialog
    from trade_scanner_fh.gui import main_window as mw_mod
    panel = window.indicator_panel
    panel.rows["rvol"].set_enabled(True)
    panel.rows["adr"].set_value("display_only", True)
    panel.set_favorite("hv_pct", True)
    panel.set_category("Options")
    monkeypatch.setattr(QInputDialog, "getText",
                        staticmethod(lambda *a, **k: ("p10 round trip", True)))
    window._save_preset()
    path = mw_mod.PRESETS_DIR / "p10 round trip.json"
    saved = json.loads(path.read_text(encoding="utf-8"))
    assert "favorite" not in path.read_text(encoding="utf-8").lower()
    assert saved["indicators"] == panel.to_dict()
    want = panel.to_dict()
    panel.rows["rvol"].set_enabled(False)
    window._refresh_preset_list()
    window.preset_combo.setCurrentIndex(window.preset_combo.findText("p10 round trip"))
    window._load_preset()
    assert panel.to_dict() == want
    assert panel.favorites() == ["hv_pct"], "a preset never touches stars"


def test_the_category_is_remembered(window, _qapp):
    from trade_scanner_fh.gui import main_window as mw_mod
    window.indicator_panel.set_category("Revisions")
    other = mw_mod.MainWindow()
    try:
        assert other.indicator_panel.current_category() == "Revisions"
    finally:
        other.close()
        other.deleteLater()


def test_pane_width_on_wide_and_narrow_windows(window, _qapp):
    window.resize(2560, 1400)
    window.show()
    _settle(_qapp)
    window._apply_filter_pane_width()
    _settle(_qapp)
    assert window._top_splitter.sizes()[0] == window._FILTER_WIDTH_WIDE
    window.resize(1080, 1300)
    _settle(_qapp)
    window._apply_filter_pane_width()
    _settle(_qapp)
    left = window._top_splitter.sizes()[0]
    assert left == max(window._FILTER_WIDTH_NARROW,
                       window.filter_pane.minimumSizeHint().width())
    sp = window._top_splitter
    total = sum(sp.sizes())
    sp.setSizes([total - 380, 380])            # a drag (splitterMoved)
    dragged = sp.sizes()[0]
    window._remember_filter_pane_width()
    window.resize(2560, 1400)
    _settle(_qapp)
    window._apply_filter_pane_width()
    assert sp.sizes()[0] == dragged != window._FILTER_WIDTH_WIDE, "the width dragged to"
    window.hide()


# ======================================================================
# Theme
# ======================================================================

def test_the_theme_styles_every_pane_object():
    from trade_scanner_fh.gui import theme
    for name in ("categoryTitle", "subHeader", "favoritesGroup", "panelHint",
                 "paramLabel", "paramCheck", "displayOnly", "collapseHeader",
                 "starButton", "rowSlot", "sectionToggle", "activeStrip",
                 "filterChip", "chipClose", "categoryPill", "captionDisplay"):
        assert f"#{name}" in theme.DARK_STYLESHEET, name
    assert theme.DISPLAY in theme.DARK_STYLESHEET
    assert 'mode="display"' in theme.DARK_STYLESHEET


def test_rows_carry_no_per_widget_stylesheet_for_static_looks(panel):
    from PyQt6.QtWidgets import QLabel
    for key, row in panel.rows.items():
        if row.display_only is not None:
            assert row.display_only.objectName() == "displayOnly", key
            assert row.display_only.styleSheet() == "", key
        for lbl in row.findChildren(QLabel):
            if lbl.objectName() == "paramLabel":
                assert lbl.styleSheet() == "", key


def test_the_build_ships_the_pane_modules():
    from pathlib import Path
    spec = (Path(__file__).resolve().parents[2] / "Trade_Scanner_FH.spec").read_text(
        encoding="utf-8")
    for mod in ("trade_scanner_fh.gui.filter_pane", "trade_scanner_fh.gui.filter_favorites"):
        assert f"'{mod}'" in spec, mod
