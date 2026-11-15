"""Gap families: consecutive gap-ups / gap-downs, current gap, largest
positive and negative gap in the window."""
from __future__ import annotations

from .. import indicators
from .formatting import _fmt_date
from .spec import HIGHER, LOWER, NEEDS_WINDOW, Check, Column, FilterSpec, Param

GROUP = "gaps"
SECTION = "Momentum / Prior Move"


def _consec_up(ctx):
    cnt, streak_start = indicators.consecutive_gaps(ctx.window)
    ctx.row["consec_gaps"] = cnt
    ctx.row["up_gap_start_date"] = streak_start


def _consec_down(ctx):
    cnt, streak_start = indicators.consecutive_gaps_down(ctx.window)
    ctx.row["consec_gaps_down"] = cnt
    ctx.row["down_gap_start_date"] = streak_start


def _max_gap(ctx):
    max_pct, max_dt = indicators.max_positive_gap(ctx.window)
    ctx.row["max_gap_pct"] = max_pct
    ctx.row["max_gap_date"] = max_dt


def _max_neg_gap(ctx):
    min_pct, min_dt = indicators.max_negative_gap(ctx.window)
    ctx.row["max_neg_gap_pct"] = min_pct
    ctx.row["min_gap_date"] = min_dt


CONSEC_GAPS = FilterSpec(
    key="consec_gaps", prefix="consec_gaps", label="Consecutive Gap-Ups",
    section=SECTION, group=GROUP,
    params=(Param("min_gaps", "Min", "int", 2, field="consec_gaps_min", read=int,
                  min=1, max=50),),
    columns=(Column("consec_gaps", "ConsecGaps", lambda x: str(int(x))),
             Column("up_gap_start_date", "Up Gap Start", _fmt_date)),
    checks=(Check("consec_gaps", "ge",
                  lambda p: f"Consec Gaps >= {p.consec_gaps_min}",
                  lo="consec_gaps_min"),),
    compute=_consec_up, needs=frozenset({NEEDS_WINDOW}), score=HIGHER,
)

CONSEC_GAPS_DOWN = FilterSpec(
    key="consec_gaps_down", prefix="consec_gaps_down",
    label="Consecutive Gap-Downs", section=SECTION, group=GROUP,
    params=(Param("min_gaps", "Min", "int", 2, field="consec_gaps_down_min",
                  read=int, min=1, max=50),),
    columns=(Column("consec_gaps_down", "ConsecGapDn", lambda x: str(int(x))),
             Column("down_gap_start_date", "Down Gap Start", _fmt_date)),
    checks=(Check("consec_gaps_down", "ge",
                  lambda p: f"Consec Gaps Down >= {p.consec_gaps_down_min}",
                  lo="consec_gaps_down_min"),),
    compute=_consec_down, needs=frozenset({NEEDS_WINDOW}), score=None,
)

CURRENT_GAP = FilterSpec(
    key="current_gap", prefix="current_gap", label="Current Gap %",
    section=SECTION, group=GROUP,
    params=(Param("min_pct", "Min %", "float", 2.0, field="current_gap_min_pct",
                  min=0.0, max=100.0, step=0.5),),
    columns=(Column("current_gap_pct", "Gap%", lambda x: f"{x:.2f}%"),),
    checks=(Check("current_gap_pct", "ge",
                  lambda p: f"Current Gap >= {p.current_gap_min_pct}%",
                  lo="current_gap_min_pct"),),
    compute=lambda ctx: ctx.row.__setitem__(
        "current_gap_pct", indicators.current_gap_pct(ctx.window)),
    needs=frozenset({NEEDS_WINDOW}), score=HIGHER,
)

MAX_GAP = FilterSpec(
    key="max_gap", prefix="max_gap", label="Positive Gap %", section=SECTION,
    group=GROUP,
    params=(Param("min_pct", "Lowest Acceptable %", "float", 5.0,
                  field="max_gap_min_pct", min=0.0, max=9999.0, step=0.5),),
    columns=(Column("max_gap_pct", "Max Gap%", lambda x: f"{x:.2f}%"),
             Column("max_gap_date", "Max Gap Date", _fmt_date)),
    checks=(Check("max_gap_pct", "ge",
                  lambda p: f"Max Gap >= {p.max_gap_min_pct}%",
                  lo="max_gap_min_pct"),),
    compute=_max_gap, needs=frozenset({NEEDS_WINDOW}), score=HIGHER,
)

MAX_NEG_GAP = FilterSpec(
    key="max_neg_gap", prefix="max_neg_gap", label="Negative Gap %",
    section=SECTION, group=GROUP,
    params=(Param("min_pct", "Highest Acceptable %", "float", -5.0,
                  field="max_neg_gap_min_pct", min=-9999.0, max=0.0, step=0.5),),
    columns=(Column("max_neg_gap_pct", "Max NegGap%", lambda x: f"{x:.2f}%"),
             Column("min_gap_date", "Min Gap Date", _fmt_date)),
    checks=(Check("max_neg_gap_pct", "le",
                  lambda p: f"Max Neg Gap <= {p.max_neg_gap_min_pct}%",
                  hi="max_neg_gap_min_pct"),),
    compute=_max_neg_gap, needs=frozenset({NEEDS_WINDOW}), score=LOWER,
)

SPECS = (CONSEC_GAPS, CONSEC_GAPS_DOWN, CURRENT_GAP, MAX_GAP, MAX_NEG_GAP)
