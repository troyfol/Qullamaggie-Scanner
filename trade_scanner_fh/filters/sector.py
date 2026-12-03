"""Sector and Industry families (v9.0.0, Phase 11).

Each ticker's sector and industry come from `sector_industry.resolve()`:
finviz's own classification where the app has it, the sector map otherwise,
and the owner's overrides over both. A row keeps the stocks in (or out of)
the sectors / industries ticked in its list; an empty list keeps every stock
— the row then only shows the column.

Today's classification, not as of the scan's dates: not point-in-time, so a
backtest refuses these families unless allow_non_pit is set.
"""
from __future__ import annotations

import pandas as pd

from .spec import NEEDS_SECTOR, Column, FilterSpec, Param

GROUP = "sector"
SECTION = "Sector / Industry"
MATCH_IN, MATCH_OUT = "include", "exclude"
_MATCH = ((MATCH_IN, "Only these"), (MATCH_OUT, "All but these"))


def _text(x) -> str:
    return "" if x is None or (isinstance(x, float) and pd.isna(x)) else str(x)


def _compute_one(col: str):
    pos = 0 if col == "sector" else 1

    def compute(ctx):
        info = (ctx.sector_info or {}).get(ctx.symbol.upper())
        ctx.row[col] = (info[pos] or None) if info else None
    return compute


def _names(values) -> frozenset:
    return frozenset(str(v).strip().lower() for v in (values or ()) if str(v).strip())


def _passes(value, names, match, keep_unknown) -> bool:
    v = _text(value).strip().lower()
    if not v:
        return bool(keep_unknown)
    hit = v in names
    return hit if match == MATCH_IN else not hit


def _family(key, col, label, list_name, list_label, tip):
    def stage(params, bctx, key=key):
        spec = SPECS_BY_KEY[key]
        if not spec.is_filtering(params):
            return []
        names = _names(getattr(params, f"{key}_{list_name}"))
        if not names:
            return []
        match = getattr(params, f"{key}_match")
        keep = getattr(params, f"{key}_keep_unknown")

        def mask(df, names=names, match=match, keep=keep):
            if col not in df.columns:
                return pd.Series([bool(keep)] * len(df), index=df.index)
            return df[col].map(lambda v: _passes(v, names, match, keep)).astype(bool)
        verb = "in" if match == MATCH_IN else "not in"
        shown = ", ".join(sorted(getattr(params, f"{key}_{list_name}"))[:3])
        more = len(names) - 3
        return [(f"{label} {verb} {shown}{f' +{more}' if more > 0 else ''}"
                 f"{' (or none)' if keep else ''}", mask)]

    def flag(params, row, fails, key=key):
        if not getattr(params, f"{key}_display_only", False):
            return
        names = _names(getattr(params, f"{key}_{list_name}"))
        if not names:
            return
        if not _passes(row.get(col), names, getattr(params, f"{key}_match"),
                       getattr(params, f"{key}_keep_unknown")):
            fails[col] = True

    return FilterSpec(
        key=key, prefix=key, label=label, section=SECTION, group=GROUP,
        params=(
            Param("match", "Keep", "combo", MATCH_IN, field=f"{key}_match",
                  read=lambda v: v or MATCH_IN, choices=_MATCH, width=120),
            Param(list_name, list_label, "multi", (), field=f"{key}_{list_name}",
                  read=lambda v: tuple(v or ()), field_type=tuple, width=200,
                  provider=list_name),
            Param("keep_unknown", "Keep stocks with none", "checkbox", False,
                  field=f"{key}_keep_unknown", read=bool),
        ),
        columns=(Column(col, label, _text, tooltip=tip),),
        compute=_compute_one(col),
        stage_hook=stage, flag_hook=flag,
        needs=frozenset({NEEDS_SECTOR}),
        point_in_time=False, score=None,
        notes="today's classification (finviz, the sector map, your overrides)",
    )


_SECTOR_TIP = ("Sector: finviz's sector where the app has it, else the sector map's "
               "(FinanceDatabase / finnhub / yfinance) — and your own override over "
               "both (Set sector / industry… on a result row).")
_INDUSTRY_TIP = ("Industry: finviz's industry (a sub-sector, ~145 of them), or your "
                 "override.")

SECTOR = _family("sector", "sector", "Sector", "sectors", "Sectors", _SECTOR_TIP)
INDUSTRY = _family("industry", "industry", "Industry", "industries", "Industries",
                   _INDUSTRY_TIP)
SPECS = (SECTOR, INDUSTRY)
SPECS_BY_KEY = {s.key: s for s in SPECS}
