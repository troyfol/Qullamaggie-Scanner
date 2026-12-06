"""9.3.0 (logged gap a): colour rules in a run spec and from the CLI.

A spec's top-level "color_rules" REPLACES the base preset's rules (owner,
2026-12-05); omitted it keeps the base preset's, or the built-in rules with
no base. They take the same form a preset file stores, so rules made in the
Color Rules dialog can be copied into a spec. The CLI's XLSX results and
--styled files are coloured by them; the engine runs without Qt (the CLI exe
leaves PyQt6 and the gui package out).
"""
from __future__ import annotations

import json
import subprocess
import sys
from datetime import date
from pathlib import Path

import pytest

from trade_scanner_fh import backtest as B, coloring as C, runfile as RF, runspec as R
from .test_v9_runspec import _select, store, window  # noqa: F401  (fixtures)

LATEST = date(2026, 11, 6)
PAINT_ALL = {"name": "every symbol teal", "scope": "row", "match": "all",
             "conditions": [{"kind": "value", "column": "close", "op": ">", "value": 0}],
             "target": "columns", "target_columns": ["symbol"],
             "style": {"background": {"mode": "fixed", "color": "#00897b"}}}


def _base_with_rules(root: Path, rules: list) -> None:
    data = json.loads((root / "presets" / "gain 1m3m.json").read_text("utf-8"))
    data["color_rules"] = C.rules_to_json(C.rules_from_json(
        {"version": C.RULES_VERSION, "rules": rules}))
    (root / "presets" / "colored.json").write_text(json.dumps(data), "utf-8")


def _names(payload) -> list:
    return [r.name for r in C.rules_from_json(payload)]


# ── validation ───────────────────────────────────────────────────────────

def test_good_rules_and_every_form_validate():
    for value in ([PAINT_ALL], {"version": 2, "rules": [PAINT_ALL]}, "default", None, []):
        assert R.validate({"spec_version": 1, "color_rules": value}) == [], value


def test_every_rule_the_app_can_save_is_valid():
    """Rules copied from a preset file (made in the dialog) must always pass."""
    assert C.validate_spec_rules(C.rules_to_json(C.default_rules())) == []
    assert C.validate_spec_rules([C.Rule().to_dict()]) == []
    from trade_scanner_fh.gui import color_favorites as F
    for fav in F.load_favorites():
        rules = getattr(fav, "rules", None) or [getattr(fav, "rule", None)]
        payload = [r.to_dict() for r in rules if r is not None]
        assert C.validate_spec_rules(payload) == [], getattr(fav, "name", fav)


@pytest.mark.parametrize("value,needle", [
    ([{"nme": "x"}], "color_rules[0].nme: unknown key"),
    ([{"conditions": [{"kind": "valu"}]}], "color_rules[0].conditions[0].kind"),
    ([{"conditions": [{"kind": "filter", "op": ">"}]}], "conditions[0].op"),
    ([{"conditions": [{"column": "adr"}]}], "conditions[0].kind: missing"),
    ([{"style": {"text": {"mode": "fixed", "color": "red"}}}], "style.text.color"),
    ([{"target": "columns"}], "target \"columns\" needs at least one column"),
    ([{"enabled": "yes"}], "color_rules[0].enabled: must be true or false"),
    ({"version": 9, "rules": []}, "color_rules.version"),
    ("defaults", "is not a rule list"),
    (42, "must be a list of rules"),
])
def test_bad_rules_are_named_precisely(value, needle):
    errors = R.validate({"spec_version": 1, "color_rules": value})
    assert any(needle in e for e in errors), errors


def test_describe_lists_the_section_and_the_built_in_rules():
    sec = R.describe()["sections"]["color_rules"]
    assert "REPLACES" in sec["note"]
    assert sec["condition"]["kind"] == list(C.KINDS)
    assert C.validate_spec_rules(sec["default_rules"]) == []


# ── resolution: REPLACE ──────────────────────────────────────────────────

def test_a_spec_replaces_the_base_presets_rules(store):
    _base_with_rules(store, [PAINT_ALL])
    base = {"spec_version": 1, "base": {"preset": "colored"}}
    assert _names(R.resolve(base, latest=LATEST).settings.color_rules) == ["every symbol teal"]
    mine = dict(PAINT_ALL, name="mine")
    st = R.resolve({**base, "color_rules": [mine]}, latest=LATEST).settings
    assert _names(st.color_rules) == ["mine"], "replaced, not added"
    st = R.resolve({**base, "color_rules": "default"}, latest=LATEST).settings
    assert C.is_default(C.rules_from_json(st.color_rules))
    st = R.resolve({**base, "color_rules": None}, latest=LATEST).settings
    assert _names(st.color_rules) == ["every symbol teal"], "null = the base's"
    st = R.resolve({"spec_version": 1}, latest=LATEST).settings
    assert st.color_rules is None and C.is_default(R.effective_color_rules(st))
    st = R.resolve({"spec_version": 1, "color_rules": []}, latest=LATEST).settings
    assert R.effective_color_rules(st) == [], "an empty list switches colouring off"


def test_the_resolved_spec_carries_rules_only_when_they_are_not_the_defaults(store):
    res = R.resolve({"spec_version": 1, "color_rules": [PAINT_ALL]}, latest=LATEST)
    spec = R.spec_from_state(res.settings, res.rows)
    assert _names(spec["color_rules"]) == ["every symbol teal"]
    again = R.resolve(spec, latest=LATEST)
    assert again.settings.color_rules == res.settings.color_rules, "round trip"
    plain = R.resolve({"spec_version": 1, "color_rules": "default"}, latest=LATEST)
    assert "color_rules" not in R.spec_from_state(plain.settings, plain.rows)


def test_rules_without_ids_resolve_the_same_every_time():
    a = R.resolve({"spec_version": 1, "color_rules": [PAINT_ALL]}, latest=LATEST)
    b = R.resolve({"spec_version": 1, "color_rules": [PAINT_ALL]}, latest=LATEST)
    assert a.settings.color_rules == b.settings.color_rules
    assert a.settings.color_rules["rules"][0]["id"] == "spec_rule_1"


def test_colour_rules_stay_out_of_the_backtest_cache_key():
    a = R.resolve({"spec_version": 1, "window": {"timeframes": ["1M"]}}, latest=LATEST)
    b = R.resolve({"spec_version": 1, "window": {"timeframes": ["1M"]},
                   "color_rules": [PAINT_ALL]}, latest=LATEST)
    assert B._canonical(a.settings, a.rows) == B._canonical(b.settings, b.rows)


# ── the window ───────────────────────────────────────────────────────────

def test_a_spec_sets_the_windows_rules_and_a_window_spec_carries_them(window, store):
    from trade_scanner_fh.gui import run_spec_actions as RSA
    assert RSA.apply_spec(window, {"spec_version": 1, "base": {"preset": "gain 1m3m"},
                                   "color_rules": [PAINT_ALL]}, name="t")
    assert [r.name for r in window._color_rules] == ["every symbol teal"]
    assert [r.name for r in window.results_table.color_rules] == ["every symbol teal"]
    spec = RSA.spec_from_window(window)
    assert _names(spec["color_rules"]) == ["every symbol teal"]
    # A spec without the key brings back the base preset's (here: the defaults).
    assert RSA.apply_spec(window, {"spec_version": 1, "base": {"preset": "gain 1m3m"}},
                          name="t")
    assert C.is_default(window._color_rules)
    assert "color_rules" not in RSA.spec_from_window(window)


# ── CLI outputs ──────────────────────────────────────────────────────────

def test_cli_xlsx_is_coloured_by_the_specs_rules(store, tmp_path_factory):
    from openpyxl import load_workbook
    out = tmp_path_factory.mktemp("xlsx") / "momo.xlsx"
    res = R.run_spec({"spec_version": 1, "base": {"preset": "gain 1m3m"},
                      "indicators": {"hv_pct": {"mode": "display", "max_pct": 5}},
                      "color_rules": [PAINT_ALL] + C.rules_to_json(C.default_rules())["rules"]},
                     out_path=out)
    wb = load_workbook(out)
    painted = red = 0
    for lbl in res.period_order:
        df = res.frames[lbl]
        if df.empty:
            continue
        ws = wb[lbl] if lbl in wb.sheetnames else wb.worksheets[res.period_order.index(lbl)]
        header = [c.value for c in ws[1]]
        sym_col = header.index("symbol") + 1
        for r in range(2, len(df) + 2):
            fill = ws.cell(row=r, column=sym_col).fill
            painted += fill.fill_type == "solid" and fill.start_color.rgb == "FF00897B"
        if "hv_pct" in header:
            col = header.index("hv_pct") + 1
            red += sum(1 for r in range(2, len(df) + 2)
                       if (ws.cell(row=r, column=col).font.color is not None
                           and ws.cell(row=r, column=col).font.color.rgb == "FFE74C3C"))
    assert painted == sum(len(res.frames[lbl]) for lbl in res.period_order)
    assert red > 0, "the built-in red-on-fail rule paints the Display Only fails"


def test_cli_xlsx_without_rules_gets_the_built_in_colours(store, tmp_path_factory):
    from openpyxl import load_workbook
    out = tmp_path_factory.mktemp("xlsx2") / "plain.xlsx"
    R.run_spec({"spec_version": 1, "base": {"preset": "gain 1m3m"},
                "indicators": {"hv_pct": {"mode": "display", "max_pct": 5}}}, out_path=out)
    wb = load_workbook(out)
    reds = [c for ws in wb.worksheets for row in ws.iter_rows(min_row=2) for c in row
            if c.font.color is not None and c.font.color.rgb == "FFE74C3C"]
    assert reds, "the base preset has no rules, so the built-in ones colour the file"


def test_cli_csv_is_unchanged_by_colour_rules(store, tmp_path_factory):
    root = tmp_path_factory.mktemp("csv")
    R.run_spec({"spec_version": 1, "base": {"preset": "gain 1m3m"}}, out_path=root / "a.csv")
    R.run_spec({"spec_version": 1, "base": {"preset": "gain 1m3m"},
                "color_rules": [PAINT_ALL]}, out_path=root / "b.csv")
    assert (root / "a.csv").read_bytes() == (root / "b.csv").read_bytes()


def test_a_styled_file_keeps_the_rules_it_was_coloured_with(store, tmp_path_factory):
    out = tmp_path_factory.mktemp("styled") / "momo.csv"
    R.run_spec({"spec_version": 1, "base": {"preset": "gain 1m3m"},
                "color_rules": [PAINT_ALL]}, out_path=out, styled=True)
    meta = RF.read_run_meta(out.with_name("momo.tsfh.parquet"))
    assert _names(meta["color_rules"]) == ["every symbol teal"]
    out2 = out.with_name("plain.csv")
    R.run_spec({"spec_version": 1, "base": {"preset": "gain 1m3m"}}, out_path=out2, styled=True)
    meta2 = RF.read_run_meta(out2.with_name("plain.tsfh.parquet"))
    assert C.is_default(C.rules_from_json(meta2["color_rules"]))


def test_the_engine_runs_without_qt():
    """What the CLI exe can import: the engine, its anchors and the sheet
    painter, with no PyQt6 and no gui package loaded."""
    code = (
        "import sys, pandas as pd\n"
        "from trade_scanner_fh import coloring as C, runspec\n"
        "from openpyxl import Workbook\n"
        "df = pd.DataFrame({'symbol': ['A'], 'max_gap_pct': [5.0],\n"
        "    'max_gap_date': [pd.Timestamp('2026-01-05')],\n"
        "    'q1_report_date_eps': [pd.Timestamp('2026-01-05')], 'q1_reported_eps': [1.0],\n"
        "    '_earnings_aligned_dates': [['2026-01-05']]})\n"
        "keys = list(df.columns[:5])\n"
        "styles = C.evaluate(df, C.default_rules(), keys)\n"
        "ws = Workbook().active\n"
        "C.paint_sheet(ws, styles, keys)\n"
        "bad = [m for m in sys.modules if m.startswith(('PyQt6', 'trade_scanner_fh.gui'))]\n"
        "assert not bad, bad\n"
        "print('painted', sum(1 for row in ws.iter_rows() for c in row if c.font.color))\n")
    root = Path(__file__).resolve().parents[2]
    done = subprocess.run([sys.executable, "-c", code], cwd=root, capture_output=True,
                          text=True, timeout=120)
    assert done.returncode == 0, done.stderr
    assert "painted" in done.stdout
