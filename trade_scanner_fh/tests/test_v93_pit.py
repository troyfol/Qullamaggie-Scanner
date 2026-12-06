"""9.3.0 (BUG-9.2.0-03): Days Until ER is hindsight on a backdated scan.

The two "days until the next report" families read the report that actually
came next, so they are point-in-time only at the latest End. Before 9.3.0 only
the backtest knew (`HINDSIGHT_FAMILIES`); `describe`, the scan report's
`non_point_in_time` and the row tooltips called them point-in-time. Now one
registry flag drives all of them."""
from __future__ import annotations

from datetime import date

from trade_scanner_fh import backtest as B, runspec as R
from trade_scanner_fh.filters import registry as REG

from .test_v9_runspec import store  # noqa: F401  (fixture)

HINDSIGHT = {"days_until_er", "days_until_er_max"}


def _families():
    d = R.describe()
    fams = d["families"]
    return {f["key"]: f for f in (fams if isinstance(fams, list) else fams.values())}


def test_describe_calls_them_not_point_in_time_and_says_why():
    fams = _families()
    for key in HINDSIGHT:
        assert fams[key]["point_in_time"] is False, key
        assert fams[key]["point_in_time_note"] == REG.HINDSIGHT_TIP, key
    # The snapshot families keep their own reason; point-in-time ones have none.
    assert fams["sector"]["point_in_time_note"] == REG.NOT_PIT_TIP
    assert fams["pct_gain"]["point_in_time"] is True
    assert fams["pct_gain"]["point_in_time_note"] is None
    # Their column is flagged too.
    cols = {c["key"]: c for c in R.describe()["columns"]}
    assert cols["days_until_er"]["point_in_time"] is False


def test_describe_and_the_backtest_agree():
    """The contract an LLM reads (`describe`) lists exactly what the backtest
    refuses without allow_non_pit."""
    fams = _families()
    described = {k for k, f in fams.items() if not f["point_in_time"]}
    assert set(B.HINDSIGHT_FAMILIES) == HINDSIGHT
    assert set(B.HINDSIGHT_FAMILIES) <= described
    assert described == set(REG.non_point_in_time_keys()) & set(fams)
    assert set(REG.hindsight_keys()) == HINDSIGHT
    # Every family on: the backtest's list and describe's list are the same.
    spec = {"spec_version": 1,
            "indicators": {k: {"mode": "display" if "display" in f["modes"] else "filter"}
                           for k, f in fams.items() if "off" in f["modes"]}}
    res = R.resolve(spec, latest=date(2026, 11, 6))
    live = {k for k, row in res.rows.items() if row.mode != "off"}
    assert set(B.non_pit_families(res)) == described & live
    assert HINDSIGHT <= live


def test_a_backdated_scan_report_lists_them(store):
    out = R.run_spec({"spec_version": 1, "base": {"preset": "gain 1m3m"},
                      "window": {"timeframes": ["1M"], "end": "2026-09-01"},
                      "indicators": {"days_until_er": {"mode": "display"}}})
    assert "days_until_er" in out.report["non_point_in_time"]
    off = R.run_spec({"spec_version": 1, "base": {"preset": "gain 1m3m"},
                      "window": {"timeframes": ["1M"], "end": "2026-09-01"},
                      "indicators": {"days_until_er": {"mode": "off"}}})
    assert "days_until_er" not in off.report["non_point_in_time"]


def test_the_row_tooltip_gives_the_hindsight_reason_not_todays_values():
    for key in HINDSIGHT:
        tip = REG.row_tooltip(key)
        assert REG.HINDSIGHT_TIP in tip and REG.NOT_PIT_TIP not in tip, key
        assert tip.count("not point-in-time") == 1, key
    assert REG.row_tooltip("sector").count(REG.NOT_PIT_TIP) == 1


def test_a_hindsight_family_is_never_flagged_point_in_time():
    for spec in REG.ALL_SPECS:
        if spec.hindsight:
            assert spec.point_in_time is False, spec.key
