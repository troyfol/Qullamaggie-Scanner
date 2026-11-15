"""The earnings-source descriptors (v9.0.0) and the plumbing they drive.

Every name a descriptor holds is resolved by attribute at call time, so a
typo would only surface when that menu item or fill runs. These tests resolve
every one of them up front, and check the generated Data menu against the
descriptors.
"""
from __future__ import annotations

import importlib
import inspect
import sys
from pathlib import Path

import pytest

_PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
if str(_PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT))

from trade_scanner_fh import earnings_sources  # noqa: E402
from trade_scanner_fh.earnings_history import schema  # noqa: E402

SOURCES = earnings_sources.SOURCES
FRAMEWORK = [s for s in SOURCES if s.fill_module]


def test_sources_are_in_dedup_priority_order():
    prio = schema._SOURCE_PRIORITY
    keys = [s.key for s in SOURCES]
    assert keys == sorted(keys, key=lambda k: prio[k])
    assert set(keys) == set(prio)


def test_menu_order_covers_every_source_once():
    assert sorted(earnings_sources.MENU_ORDER) == sorted(s.key for s in SOURCES)


@pytest.mark.parametrize("src", SOURCES, ids=lambda s: s.key)
def test_window_names_resolve(src):
    from trade_scanner_fh.gui.main_window import MainWindow
    names = [src.skip_path_attr, src.skip_saver, src.start_method,
             src.done_slot, *[m.slot for m in src.menu]]
    names += [n for n in (src.empty_slot, src.combined_skip, src.key_check) if n]
    missing = [n for n in names if not hasattr(MainWindow, n)]
    assert not missing, f"{src.key}: MainWindow lacks {missing}"


@pytest.mark.parametrize("src", FRAMEWORK, ids=lambda s: s.key)
def test_framework_source_fill_module_surface(src):
    mod = importlib.import_module(f"trade_scanner_fh.{src.fill_module}")
    for fn in (f"bulk_fill_{src.key}", f"gap_fill_{src.key}",
               f"spot_fill_{src.key}", f"find_{src.key}_gap_tickers"):
        assert callable(getattr(mod, fn, None)), f"{src.fill_module}.{fn}"
    for fn in (f"bulk_fill_{src.key}", f"gap_fill_{src.key}", f"spot_fill_{src.key}"):
        params = inspect.signature(getattr(mod, fn)).parameters
        assert src.empty_kwarg in params, f"{fn} takes no {src.empty_kwarg}"


@pytest.mark.parametrize("src", FRAMEWORK, ids=lambda s: s.key)
def test_framework_source_worker(src):
    from trade_scanner_fh.gui import workers
    cls = getattr(workers, src.worker_class)
    assert issubclass(cls, workers.SourceFillWorker)
    assert cls.SOURCE == src.key
    assert hasattr(cls, src.empty_signal), f"{cls.__name__} lacks {src.empty_signal}"


def test_every_source_has_text_for_its_generic_handlers():
    for src in FRAMEWORK:
        for field in ("bulk_prompt", "bulk_note", "spot_empty_message",
                      "auto_added_message"):
            assert getattr(src, field), f"{src.key}.{field} is empty"
        assert "{norm}" in src.spot_empty_message
        assert "{n}" in src.auto_added_message and "{total}" in src.auto_added_message


def test_data_menu_carries_every_group_in_order(_qapp):
    from trade_scanner_fh.gui.main_window import MainWindow
    win = MainWindow()
    try:
        data = next(a.menu() for a in win.menuBar().actions()
                    if a.menu() is not None and a.text().replace("&", "") == "Data")
        texts = [a.text() for a in data.actions() if not a.isSeparator()]
        tips = {a.text(): a.toolTip() for a in data.actions()}
        pos = []
        for key in earnings_sources.MENU_ORDER:
            src = earnings_sources.get(key)
            i = texts.index(src.menu_title)
            # The group's items follow its title, in declaration order.
            assert texts[i + 1:i + 1 + len(src.menu)] == [m.text for m in src.menu]
            for m in src.menu:
                assert tips[m.text] == m.tooltip
            pos.append(i)
        assert pos == sorted(pos)
        assert win.act_zacks_open_cookie_browser.text() == \
            "Refresh Zacks Cookies (Open Browser)..."
    finally:
        win.close()


def test_zacks_group_no_longer_claims_primary():
    """Finviz has been top priority since 2026-05-31 (v9.0.0 Phase 2b)."""
    title = earnings_sources.get("zacks").menu_title
    assert "primary" not in title
    assert earnings_sources.get("finviz").menu_title.endswith("top priority) —")


@pytest.mark.parametrize("key, title, count", [
    ("zacks", "Zacks Skip List", "Currently on Zacks skip list: 1"),
    ("finnhub", "Finnhub Skip List", "Currently on Finnhub skip list: 1"),
    ("finviz", "Finviz Skip List", "Currently on finviz skip list: 1"),
])
def test_the_generic_skip_list_editor_keeps_each_sources_wording(
        _qapp, monkeypatch, key, title, count):
    """The three editors were one dialog each until v9.0.0; their text moved
    into the descriptors verbatim."""
    import types
    from PyQt6.QtWidgets import QDialog, QLabel
    from trade_scanner_fh.gui import main_window as mw
    from trade_scanner_fh.gui import source_fills
    seen = {}

    class _Scripted(QDialog):
        def __init__(self, parent=None):
            super().__init__(None)

        def exec(self):
            seen["title"] = self.windowTitle()
            seen["labels"] = [lb.text() for lb in self.findChildren(QLabel)]
            return QDialog.DialogCode.Rejected

    monkeypatch.setattr(mw, "QDialog", _Scripted)
    src = earnings_sources.get(key)
    win = types.SimpleNamespace(**{src.skip_attr: {"AAA"}})
    source_fills.edit_skip_list(win, key)
    assert seen["title"] == title
    assert count in seen["labels"]
    assert any(lb.startswith("Tickers in this list are <b>skipped only by")
               for lb in seen["labels"])


def test_derived_window_tables_match_the_descriptors():
    from trade_scanner_fh.gui.main_window import MainWindow
    assert MainWindow._SOURCE_SKIP_ATTRS == {
        s.key: (s.skip_attr, s.skip_saver) for s in SOURCES}
    keys = [row[0] for row in MainWindow._RECHECKABLE_SKIP_LISTS]
    assert keys == ["finviz", "finnhub", "zacks", "finviz_snapshot"]
    from trade_scanner_fh.gui.earnings_coordinator import EarningsRefreshCoordinator
    assert EarningsRefreshCoordinator._EARN_SOURCES == ("finviz", "zacks", "finnhub")
