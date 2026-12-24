"""v9.0.0 Phase 12 — the release: hover help on every new filter row, and the
example specs shipped in docs/examples/ stay valid as the registry changes
(the README's command-line section and an LLM partner rely on them).
"""
from __future__ import annotations

import json
from pathlib import Path

import pytest

from trade_scanner_fh import __version__, backtest, runspec
from trade_scanner_fh.filters import registry as R

V9 = ("adx", "range_pct", "range_stair", "base_pos", "bbw_pct", "ud_vol", "rs_line_high",
      "er_reaction", "eps_price_div", "rev_price_div", "sue_eps", "sue_rev", "beats_nm_eps",
      "beats_nm_rev", "rev_eps_fy", "rev_eps_nq", "rev_sales_fy", "rev_sales_nq",
      "fwd_pe_compress", "fcf_ni_proxy", "sector", "industry")
EXAMPLES = Path(__file__).resolve().parents[2] / "docs" / "examples"


def test_the_version_is_10_0_1():
    assert __version__ == "10.0.1"


@pytest.mark.parametrize("key", V9)
def test_every_v9_row_explains_itself(key):
    tip = R.row_tooltip(key)
    spec = R.get(key)
    first = next(c for c in spec.columns if c.tooltip)
    assert tip.startswith(first.tooltip.strip())          # what it measures
    if not spec.point_in_time:
        assert "not point-in-time" in tip                    # and that it is today's value
    else:
        assert R.NOT_PIT_TIP not in tip


def test_a_row_says_nothing_when_it_has_nothing_to_say():
    assert R.row_tooltip("sma1") == ""                     # no column, point-in-time
    assert R.row_tooltip("sector").count("not point-in-time") == 1
    assert R.row_tooltip("fcf_ni_proxy").count("not point-in-time") == 1   # never twice


def test_the_panel_rows_carry_it(_qapp):
    from trade_scanner_fh.filters import quality as Q
    from trade_scanner_fh.gui.widgets import IndicatorPanel
    panel = IndicatorPanel()
    for key in V9:
        if key == "fcf_ni_proxy":
            assert panel.rows[key].toolTip() == Q.ROW_TIP    # its own hook still wins
        else:
            assert panel.rows[key].toolTip() == R.row_tooltip(key), key
    assert panel.rows["sma1"].toolTip() == ""
    # the Filter / Display Only boxes keep their own explanations
    assert "Filter" in panel.rows["adx"].toggle.toolTip()


def _examples(kind):
    files = sorted(EXAMPLES.glob("*.json"))
    out = []
    for f in files:
        d = json.loads(f.read_text(encoding="utf-8"))
        if ("backtest_version" in d) == (kind == "backtest"):
            out.append(f)
    return out


def test_the_examples_exist():
    assert {f.name for f in _examples("spec")} >= {"growth_quiet_ranked.json",
                                                   "growth_quiet_strict.json"}
    assert _examples("backtest")


@pytest.mark.parametrize("path", _examples("spec"), ids=lambda p: p.name)
def test_every_example_spec_validates(path):
    spec = json.loads(path.read_text(encoding="utf-8"))
    assert runspec.validate(spec) == []


@pytest.mark.parametrize("path", _examples("backtest"), ids=lambda p: p.name)
def test_every_example_backtest_config_validates(path):
    cfg = json.loads(path.read_text(encoding="utf-8"))
    assert backtest.validate_config(cfg, base_dir=path.parent) == []
