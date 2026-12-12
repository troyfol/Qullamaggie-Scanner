"""Analyst estimate revisions (v9.0.0, Phase 5): EPS / sales consensus
revisions for the current fiscal year (FY) and the next unreported quarter
(NQ), and forward P/E compression.

All five read finviz's consensus history (`revisions_store`, written by every
`ty=ea` fetch), loaded lazily per ticker and only while one of them is live;
`revisions_metrics` holds the arithmetic and every N/A rule (stale fetch,
dropped coverage, a split near the window, too little history). Fail closed,
like every v9.0.0 family: N/A fails the funnel and leaves a Display Only cell
uncoloured.
"""
from __future__ import annotations

from .. import revisions_metrics as rm
from .. import revisions_store as rs
from .spec import HIGHER, LOWER, NEEDS_FULL, NEEDS_REVISIONS, Check, Column, FilterSpec, Param

GROUP = "revisions"
SECTION = "Earnings Filters"
SUBSECTION = "Analyst Estimate Revisions"

WINDOWS = ((30, "30 days"), (60, "60 days"), (90, "90 days"))
EPS_BASES = ((rs.TYPE_ADJ_EPS, "Adjusted"), (rs.TYPE_GAAP_EPS, "GAAP"))

MAX_FETCH_AGE = 10
MAX_RECORD_AGE = 45

_HORIZON_WORD = {rm.HORIZON_FY: "FY", rm.HORIZON_NQ: "NQ"}
_HORIZON_LONG = {rm.HORIZON_FY: "current fiscal year",
                 rm.HORIZON_NQ: "next unreported quarter"}


def _pct1(x) -> str:
    return f"{x:+.1f}%"


def _int0(x) -> str:
    return str(int(x))


def _age_params(prefix: str) -> list:
    return [
        Param("max_fetch_age", "Max fetch age d", "int", MAX_FETCH_AGE,
              field=f"{prefix}_max_fetch_age", read=int, min=0, max=3650,
              tooltip="N/A when the scan End is more than this many days after "
                      "the last fetch of this ticker's estimates (refresh with "
                      "Data -> Refresh Estimate Revisions, or the per-run "
                      "passer refresh). A backdated End inside the fetched "
                      "history is never stale."),
        Param("max_record_age", "Max record age d", "int", MAX_RECORD_AGE,
              field=f"{prefix}_max_record_age", read=int, min=0, max=3650,
              tooltip="N/A when finviz's newest record at or before the date is "
                      "older than this (coverage dropped). Finviz writes "
                      "records at irregular gaps, so this is not a daily test."),
    ]


# ── EPS / sales revisions ────────────────────────────────────────────────

def _rev_key(side: str, horizon: str) -> str:
    return f"rev_{side}_{horizon.lower()}"


def _rev_label(side: str, horizon: str):
    key = _rev_key(side, horizon)
    word = "EPS" if side == "eps" else "Sales"

    def label(p) -> str:
        basis = ""
        if side == "eps":
            basis = " GAAP" if getattr(p, f"{key}_basis") == rs.TYPE_GAAP_EPS else ""
        return (f"{word}{basis} Rev {_HORIZON_WORD[horizon]} "
                f"({getattr(p, f'{key}_window')}d) >= {getattr(p, f'{key}_min'):+g}%")
    return label


def _revision_spec(side: str, horizon: str) -> FilterSpec:
    key = _rev_key(side, horizon)
    word = "EPS" if side == "eps" else "Sales"
    hz = _HORIZON_WORD[horizon]
    params = [Param("window", "Window", "combo", 60, field=f"{key}_window",
                    field_type=int, read=lambda v: int(v) if v else 60,
                    width=90, choices=WINDOWS)]
    if side == "eps":
        params += [
            Param("basis", "Basis", "combo", rs.TYPE_ADJ_EPS, field=f"{key}_basis",
                  read=lambda v: v or rs.TYPE_ADJ_EPS, width=100, choices=EPS_BASES),
            Param("base", "Base $", "float", 0.05, field=f"{key}_base",
                  min=0.0, max=9999.0, step=0.01, decimals=2,
                  tooltip="|Mean then| must be at least this, or the revision "
                          "is N/A (a tiny base turns cents into hundreds of %)."),
        ]
    params += _age_params(key)
    params.append(Param("min_pct", "Min %", "float", 3.0 if side == "eps" else 1.0,
                        field=f"{key}_min", min=-9999.0, max=9999.0, step=0.5))
    long = _HORIZON_LONG[horizon]
    return FilterSpec(
        key=key, prefix=key, section=SECTION, subsection=SUBSECTION, group=GROUP,
        label=f"{word} Estimate Revision — {hz} ({long})",
        params=tuple(params),
        columns=(
            Column(key, f"{word} Rev {hz}", _pct1,
                   tooltip=f"Change in the finviz consensus {word} for the {long} "
                           f"over the row's Window: (mean at End - mean Window "
                           f"days earlier) / |mean then|, the same fiscal period "
                           f"at both dates. N/A: no history, stale fetch, "
                           f"coverage dropped, "
                           + ("|mean then| under Base, or a split near the window."
                              if side == "eps" else "mean then not positive.")),
            Column(f"{key}_up", f"{word} {hz} Up", _int0,
                   tooltip="Finviz: analysts revising this estimate UP in the "
                           "last 75 days, as of End."),
            Column(f"{key}_down", f"{word} {hz} Dn", _int0,
                   tooltip="Finviz: analysts revising this estimate DOWN in the "
                           "last 75 days, as of End."),
            Column(f"{key}_n", f"{word} {hz} Anl", _int0,
                   tooltip="Finviz: analysts in the consensus, as of End."),
            Column(f"{key}_age", f"{word} {hz} Age d", _int0,
                   tooltip="Days from finviz's newest estimate record (at or "
                           "before End) to End."),
        ),
        checks=(Check(key, "ge", _rev_label(side, horizon), lo=f"{key}_min",
                      missing="fail", numeric=True),),
        compute_group="revisions", needs=frozenset({NEEDS_REVISIONS}),
        score=HIGHER,
    )


REV_EPS_FY = _revision_spec("eps", rm.HORIZON_FY)
REV_EPS_NQ = _revision_spec("eps", rm.HORIZON_NQ)
REV_SALES_FY = _revision_spec("sales", rm.HORIZON_FY)
REV_SALES_NQ = _revision_spec("sales", rm.HORIZON_NQ)


# ── Forward P/E compression ──────────────────────────────────────────────

FWD_PE_KEY = "fwd_pe_compress"


def _fwd_label(p) -> str:
    return (f"Fwd P/E ratio ({getattr(p, f'{FWD_PE_KEY}_lookback')} sessions) "
            f"<= {getattr(p, f'{FWD_PE_KEY}_max'):g}")


FWD_PE_COMPRESS = FilterSpec(
    key=FWD_PE_KEY, prefix=FWD_PE_KEY, section=SECTION, subsection=SUBSECTION,
    group=GROUP, label="Forward P/E Compression",
    params=tuple(
        [Param("lookback", "Lookback sessions", "int", 252,
               field=f"{FWD_PE_KEY}_lookback", read=int, min=5, max=2000)]
        + _age_params(FWD_PE_KEY)
        + [Param("max_ratio", "Max ratio", "float", 0.80, field=f"{FWD_PE_KEY}_max",
                 min=0.0, max=100.0, step=0.05, decimals=2)]),
    columns=(
        Column("fwd_pe", "Fwd P/E", lambda x: f"{x:.1f}",
               tooltip="Forward P/E at End: price / the finviz consensus adjusted "
                       "EPS for the current fiscal year. Price = the close on "
                       "finviz's basis (split-adjusted, not dividend-adjusted). "
                       "N/A when the mean is not positive or a split falls after "
                       "the estimate record."),
        Column("fwd_pe_ratio", "Fwd P/E Ratio", lambda x: f"{x:.2f}",
               tooltip="Forward P/E at End over the forward P/E Lookback "
                       "sessions earlier (each against the fiscal year current "
                       "at its own date). Below 1 = the multiple compressed. "
                       "N/A with too little history (finviz's starts 2023-07) or "
                       "a split after the earlier date."),
    ),
    checks=(Check("fwd_pe_ratio", "le", _fwd_label, hi=f"{FWD_PE_KEY}_max",
                  missing="fail", numeric=True),),
    compute_group="revisions", needs=frozenset({NEEDS_REVISIONS, NEEDS_FULL}),
    trailing=lambda p: int(getattr(p, f"{FWD_PE_KEY}_lookback")) + 1,
    score=LOWER,
)


SPECS = (REV_EPS_FY, REV_EPS_NQ, REV_SALES_FY, REV_SALES_NQ, FWD_PE_COMPRESS)

_REVISION_SPECS = {
    REV_EPS_FY.key: ("eps", rm.HORIZON_FY),
    REV_EPS_NQ.key: ("eps", rm.HORIZON_NQ),
    REV_SALES_FY.key: ("sales", rm.HORIZON_FY),
    REV_SALES_NQ.key: ("sales", rm.HORIZON_NQ),
}


def _iso(d):
    return None if d is None else rm.to_date(d).date().isoformat()


def compute_group(ctx) -> None:
    """Every live revision family's columns for one ticker."""
    p = ctx.params
    live = [s for s in SPECS if s.is_live(p)]
    if not live:
        return
    tr = rm.load(ctx.symbol)
    # Only a ticker with a history needs its split dates (one column read).
    split_days = rm.split_days(ctx.symbol) if tr is not None else None
    # 9.4.0: EPS revisions read the history with forward-split basis flips
    # undone and are guarded only by the other corporate actions (reverse
    # splits, 3-for-2s, spin-offs). The forward P/E keeps the full guard.
    basis = rm.split_basis(ctx.symbol) if tr is not None else None
    tr_eps = rm.normalised(ctx.symbol, tr, basis) if basis is not None else tr
    eps_guard = basis.guard_days if basis is not None else None
    end_day = rm.day(ctx.end_ts)
    row = ctx.row
    for spec in live:
        key = spec.key
        if key == FWD_PE_KEY:
            close = ctx.full["Close"] if ctx.full is not None and "Close" in ctx.full else None
            f = rm.forward_pe(
                tr, close, lookback=int(getattr(p, f"{key}_lookback")),
                max_fetch_age=int(getattr(p, f"{key}_max_fetch_age")),
                max_record_age=int(getattr(p, f"{key}_max_record_age")),
                split_days=split_days)
            row["fwd_pe"] = f.pe
            row["fwd_pe_ratio"] = f.ratio
            row[f"_{key}_basis"] = (f.period, _iso(f.now_day), f.period_then,
                                    _iso(f.then_day), f.reason)
            continue
        side, horizon = _REVISION_SPECS[key]
        if side == "eps":
            typ = getattr(p, f"{key}_basis") or rs.TYPE_ADJ_EPS
            base = float(getattr(p, f"{key}_base"))
        else:
            typ, base = rs.TYPE_SALES, 0.0
        window = int(getattr(p, f"{key}_window"))
        eps = side == "eps"
        r = rm.revision(
            tr_eps if eps else tr, typ, horizon == rm.HORIZON_FY, end_day, window, base=base,
            max_fetch_age=int(getattr(p, f"{key}_max_fetch_age")),
            max_record_age=int(getattr(p, f"{key}_max_record_age")),
            per_share=eps, split_days=eps_guard if eps else split_days)
        row[key] = r.pct
        row[f"{key}_up"] = r.up
        row[f"{key}_down"] = r.down
        row[f"{key}_n"] = r.n
        row[f"{key}_age"] = r.age
        row[f"_{key}_basis"] = (r.period, typ, window, _iso(r.then_day),
                                _iso(r.now_day), _iso(r.fetch_day), r.reason)

