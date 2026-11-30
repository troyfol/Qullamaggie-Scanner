"""Composite score (v9.0.0, Phase 7).

Hard filters decide which tickers are eligible; the score ranks the ones that
survived. `run_scan` scores each period's survivors after every funnel stage,
Top X% Gain and the late-computed columns, so a Sequenced Run or a
multi-timeframe scan scores every period on its own survivors (Omit
earlier-period hits included: a later period never sees the tickers an
earlier one kept).

Two methods, both a weighted mean over the ACTIVE factors (a factor whose
column the scan did not produce is inactive — not an error):

* ``rank_avg`` (default): each factor's values become percentile ranks
  ``(rank - 1) / (n - 1) * 100`` over the survivors that have a value — ties
  share the average rank, so the scale runs exactly 0..100 and its middle is
  exactly 50. Lower-is-better factors are flipped (``100 - p``). A missing
  value scores 50: neutral.
* ``z_sum``: each factor's z-score over the survivors that have a value
  (population standard deviation), capped at +/- ``winsor``, negated for
  lower-is-better. A missing value scores 0 (neutral), and a factor whose
  values are all identical contributes 0 to every row.

A row with fewer than ``min_factors`` values (None = half the active factors,
rounded up) has no Score and no Rank. Rank 1 is the best score; tied scores
share the better rank (1, 2, 2, 4). ``keep_top_n`` (0 = off) keeps exactly N
rows (owner decision, Phase 7): the best ranks, ties at the cut broken by the
table's order — % Gain descending, then ticker — and never an unscored row.

A ticker that did not trade at all in the scan window (zero total volume) is
left out of the scoring entirely: no Score, no Rank, and it does not move
anyone else's ranks or z-scores (owner decision, Phase 7: a flat, unchanged
price reads as the "quietest" stock on every volatility factor, and 159 such
tickers tied at the top of an unfiltered scan).

Qt-free: the scanner, the CLI (Phase 8) and the backtest (Phase 9) import it
without a QApplication.
"""
from __future__ import annotations

import math
from dataclasses import dataclass, field
from functools import lru_cache
from typing import Optional

import numpy as np
import pandas as pd

from .filters.spec import HIGHER, LOWER, Column

RANK_AVG = "rank_avg"
Z_SUM = "z_sum"
METHODS = (RANK_AVG, Z_SUM)
METHOD_LABELS = {RANK_AVG: "Average of percentile ranks",
                 Z_SUM: "Average of z-scores"}
DIRECTIONS = (HIGHER, LOWER)

WINSOR_DEFAULT = 3.0
WINSOR_MIN = 1.5
WINSOR_MAX = 5.0
WEIGHT_DEFAULT = 1.0
WEIGHT_MIN = 0.1
WEIGHT_MAX = 10.0
KEEP_TOP_MAX = 100_000
MIN_FACTORS_MAX = 99

NEUTRAL = {RANK_AVG: 50.0, Z_SUM: 0.0}

SCORE_COL = "score"
RANK_COL = "score_rank"
# Per-row tooltip material (never rendered or exported as columns): one
# points column per active factor, the row's count of factor values, and a
# shared basis tuple (the same object on every row).
PTS_PREFIX = "_score_pts::"
COUNT_COL = "_score_n"
BASIS_COL = "_score_basis"
LOOKUP_BASIS = ("lookup",)
# The scan window's total volume (scanner._compute_ticker, every scan); 0 =
# the ticker did not trade, so it is not scored. A frame without the column
# (built by hand) scores every row.
VOLUME_COL = "_window_volume"

#: Score and Rank sit straight after Ticker, wherever the user's layout puts
#: new columns otherwise (owner decision, Phase 7).
LEAD_COLUMNS = (RANK_COL, SCORE_COL)


def _fmt_score(x) -> str:
    return f"{float(x):.2f}"


def _fmt_rank(x) -> str:
    return str(int(x))


COLUMNS: tuple = (
    Column(RANK_COL, "Rank", _fmt_rank,
           tooltip="Composite score rank among this period's survivors "
                   "(1 = best). Set up under Score…; tied scores share a "
                   "rank. Blank when the row has too few factor values, did "
                   "not trade in the scan window, or in a lookup."),
    Column(SCORE_COL, "Score", _fmt_score,
           tooltip="Composite score over the factors chosen under Score…: "
                   "average of percentile ranks (0–100, 50 = middle) or "
                   "average of capped z-scores. Hover a cell for each "
                   "factor's value and points."),
)


def pts_col(column: str) -> str:
    return f"{PTS_PREFIX}{column}"


# ─────────────────────────────────────────────────────────────────────────
# Configuration
# ─────────────────────────────────────────────────────────────────────────

def _num(value, lo, hi, default, cast=float):
    try:
        v = cast(value)
    except (TypeError, ValueError, OverflowError):
        return default
    if isinstance(v, float) and not math.isfinite(v):
        return default
    return min(hi, max(lo, v))


@lru_cache(maxsize=1)
def _direction_map() -> dict:
    """`{column: direction}` from the registry: a scorable family's checked
    column(s), or its only column."""
    from .filters import registry as _reg
    from .scanner import ScanParams
    p = ScanParams()
    out: dict = {}
    for spec in _reg.ALL_SPECS:
        if spec.score not in DIRECTIONS:
            continue
        cols = []
        for chk in spec.checks:
            try:
                cols.append(chk.col(p))
            except Exception:        # pragma: no cover - a params-dependent column
                continue
        if len(spec.columns) == 1:
            cols.append(spec.columns[0].key)
        for c in cols:
            out.setdefault(c, spec.score)
    return out


def default_direction(column: str) -> Optional[str]:
    """The registry's better-direction for `column`, or None when it has
    none (the dialog then starts the factor at "higher")."""
    return _direction_map().get(column)


@dataclass
class Factor:
    column: str
    direction: str = HIGHER
    weight: float = WEIGHT_DEFAULT
    enabled: bool = True

    def to_json(self) -> dict:
        return {"column": self.column, "direction": self.direction,
                "weight": self.weight, "enabled": self.enabled}

    @classmethod
    def from_json(cls, data) -> Optional["Factor"]:
        if not isinstance(data, dict):
            return None
        col = data.get("column")
        if not isinstance(col, str) or not col.strip():
            return None
        col = col.strip()
        direction = data.get("direction")
        if direction not in DIRECTIONS:
            direction = default_direction(col) or HIGHER
        return cls(column=col, direction=direction,
                   weight=_num(data.get("weight", WEIGHT_DEFAULT), WEIGHT_MIN,
                               WEIGHT_MAX, WEIGHT_DEFAULT),
                   enabled=bool(data.get("enabled", True)))


@dataclass
class ScoreConfig:
    """What a preset saves under ``score_config``. A missing or unreadable
    entry is scoring off (invariant 80)."""
    enabled: bool = False
    method: str = RANK_AVG
    winsor: float = WINSOR_DEFAULT
    min_factors: Optional[int] = None      # None = half the active, rounded up
    keep_top_n: int = 0                    # 0 = off
    factors: list = field(default_factory=list)

    def copy(self) -> "ScoreConfig":
        return ScoreConfig.from_json(self.to_json())

    def to_json(self) -> dict:
        return {"enabled": self.enabled, "method": self.method,
                "winsor": self.winsor, "min_factors": self.min_factors,
                "keep_top_n": self.keep_top_n,
                "factors": [f.to_json() for f in self.factors]}

    @classmethod
    def from_json(cls, data) -> "ScoreConfig":
        """Lenient: anything unreadable falls back to its default, a
        duplicate factor column keeps its first entry, and nothing raises."""
        if not isinstance(data, dict):
            return cls()
        method = data.get("method")
        mf = data.get("min_factors")
        if mf is not None:
            mf = _num(mf, 1, MIN_FACTORS_MAX, None, int)
        factors, seen = [], set()
        raw = data.get("factors")
        for item in raw if isinstance(raw, list) else []:
            f = Factor.from_json(item)
            if f is not None and f.column not in seen:
                seen.add(f.column)
                factors.append(f)
        return cls(
            enabled=bool(data.get("enabled", False)),
            method=method if method in METHODS else RANK_AVG,
            winsor=_num(data.get("winsor", WINSOR_DEFAULT), WINSOR_MIN,
                        WINSOR_MAX, WINSOR_DEFAULT),
            min_factors=mf,
            keep_top_n=_num(data.get("keep_top_n", 0), 0, KEEP_TOP_MAX, 0, int),
            factors=factors,
        )

    def enabled_factors(self) -> list:
        return [f for f in self.factors if f.enabled]

    def summary(self) -> str:
        """The caption beside the Score… button."""
        if not self.enabled:
            return "off"
        n = len(self.enabled_factors())
        parts = ["Rank avg" if self.method == RANK_AVG else "Z avg",
                 f"{n} factor{'' if n == 1 else 's'}"]
        if self.keep_top_n:
            parts.append(f"top {self.keep_top_n}")
        return " · ".join(parts)


def config_of(params) -> ScoreConfig:
    """The score config a `ScanParams` carries (its `score_config` dict)."""
    return ScoreConfig.from_json(getattr(params, "score_config", None))


# ─────────────────────────────────────────────────────────────────────────
# Engine
# ─────────────────────────────────────────────────────────────────────────

@dataclass
class ScoreInfo:
    method: str = RANK_AVG
    active: list = field(default_factory=list)      # Factor, column present
    inactive: list = field(default_factory=list)    # Factor, column absent
    min_factors: int = 0
    rows: int = 0
    scored: int = 0
    untraded: int = 0

    def log_line(self) -> str:
        line = (f"Score ({METHOD_LABELS[self.method].lower()}): {self.scored} "
                f"of {self.rows} row(s) scored on {len(self.active)} active "
                f"factor(s), at least {self.min_factors} with a value")
        if self.untraded:
            line += f"; {self.untraded} not scored (no trades in the window)"
        if self.inactive:
            line += ("; inactive (column not in this scan): "
                     + ", ".join(f.column for f in self.inactive))
        return line


def factor_values(series: pd.Series) -> pd.Series:
    """A factor column as float, with text, dates and +/-inf as missing."""
    if pd.api.types.is_datetime64_any_dtype(series) \
            or pd.api.types.is_timedelta64_dtype(series):
        return pd.Series(np.nan, index=series.index, dtype=float)
    vals = pd.to_numeric(series, errors="coerce")
    try:
        vals = vals.astype(float)
    except (TypeError, ValueError):
        return pd.Series(np.nan, index=series.index, dtype=float)
    return vals.where(np.isfinite(vals))


def factor_points(vals: pd.Series, method: str, direction: str,
                  winsor: float = WINSOR_DEFAULT) -> pd.Series:
    """One factor's points per row (missing -> NaN; the caller treats NaN
    as the neutral value)."""
    has = vals.notna()
    m = int(has.sum())
    if method == RANK_AVG:
        if m == 0:
            return pd.Series(np.nan, index=vals.index, dtype=float)
        if m == 1:
            pts = pd.Series(np.where(has, 50.0, np.nan), index=vals.index)
        else:
            pts = (vals.rank(method="average") - 1.0) / (m - 1) * 100.0
        return 100.0 - pts if direction == LOWER else pts
    # z_sum
    if m == 0:
        return pd.Series(np.nan, index=vals.index, dtype=float)
    present = vals[has]
    if present.max() == present.min():
        # Zero variance: every value is the mean, so it contributes 0.
        return pd.Series(np.where(has, 0.0, np.nan), index=vals.index)
    z = (vals - present.mean()) / present.std(ddof=0)
    z = z.clip(lower=-winsor, upper=winsor)
    return -z if direction == LOWER else z


def effective_min_factors(cfg: ScoreConfig, n_active: int) -> int:
    if cfg.min_factors is None:
        return max(1, math.ceil(n_active / 2)) if n_active else 0
    return int(cfg.min_factors)


def drop_score_columns(df: pd.DataFrame) -> pd.DataFrame:
    """`df` without any column the scorer adds."""
    cols = [c for c in df.columns
            if c in (SCORE_COL, RANK_COL, COUNT_COL, BASIS_COL)
            or (isinstance(c, str) and c.startswith(PTS_PREFIX))]
    return df.drop(columns=cols) if cols else df


def score_frame(df: pd.DataFrame, cfg: ScoreConfig):
    """`(df with Score / Rank and the tooltip columns, ScoreInfo)`.

    Pure: `df` is not modified. Rows keep their order."""
    out = drop_score_columns(df).copy()
    info = ScoreInfo(method=cfg.method, rows=len(out))
    enabled = cfg.enabled_factors()
    info.active = [f for f in enabled if f.column in out.columns]
    info.inactive = [f for f in enabled if f.column not in out.columns]
    info.min_factors = effective_min_factors(cfg, len(info.active))
    neutral = NEUTRAL[cfg.method]

    n = len(out)
    traded = traded_mask(out)
    info.untraded = int((~traded).sum())
    pop = out.loc[traded]            # the scoring population
    total = np.zeros(n)
    count = np.zeros(n, dtype=int)
    weight_sum = 0.0
    new_cols: dict = {}
    for f in info.active:
        vals = factor_values(pop[f.column])
        pts = factor_points(vals, cfg.method, f.direction, cfg.winsor)
        pts = pts.reindex(out.index)             # untraded rows: NaN
        new_cols[pts_col(f.column)] = pts
        count += vals.notna().reindex(out.index, fill_value=False).to_numpy(dtype=int)
        total += f.weight * pts.fillna(neutral).to_numpy(dtype=float)
        weight_sum += f.weight

    if info.active and weight_sum > 0:
        score = total / weight_sum
        # An untraded row has no values (count 0), so it never reaches the
        # minimum (always >= 1 with an active factor).
        score[count < info.min_factors] = np.nan
    else:
        score = np.full(n, np.nan)
    score_s = pd.Series(score, index=out.index, dtype=float)
    rank_s = score_s.rank(method="min", ascending=False)
    info.scored = int(score_s.notna().sum())

    basis = (cfg.method, info.min_factors,
             tuple((f.column, f.direction, f.weight) for f in info.active),
             tuple(f.column for f in info.inactive), info.scored)
    new_cols[SCORE_COL] = score_s
    new_cols[RANK_COL] = rank_s
    new_cols[COUNT_COL] = pd.Series(count, index=out.index)
    new_cols[BASIS_COL] = pd.Series([basis] * n, index=out.index, dtype=object)
    out = pd.concat([out, pd.DataFrame(new_cols, index=out.index)], axis=1)
    return out, info


def traded_mask(df: pd.DataFrame) -> pd.Series:
    """True for the rows that traded in the window (or whose window volume
    is unknown)."""
    if VOLUME_COL not in df.columns:
        return pd.Series(True, index=df.index)
    vol = pd.to_numeric(df[VOLUME_COL], errors="coerce")
    return ~(vol <= 0)


def _rank_sorted(df: pd.DataFrame) -> pd.DataFrame:
    """`df` in the table's scored order: Rank, then % Gain descending, then
    ticker; unscored rows last. Stable."""
    keys, asc = [RANK_COL], [True]
    if "pct_gain" in df.columns:
        keys.append("pct_gain")
        asc.append(False)
    if "symbol" in df.columns:
        keys.append("symbol")
        asc.append(True)
    return df.sort_values(keys, ascending=asc, kind="mergesort", na_position="last")


def keep_top(df: pd.DataFrame, n: int) -> pd.DataFrame:
    """Exactly the `n` best-ranked rows (fewer when fewer are scored): ties
    at the cut are broken by the table's order — % Gain descending, then
    ticker — and an unscored row is never kept. Rows keep their order."""
    if n <= 0 or RANK_COL not in df.columns:
        return df
    ranked = _rank_sorted(df[df[RANK_COL].notna()])
    return df[df.index.isin(ranked.index[:n])]


def cut_ties(scored: pd.DataFrame, kept: pd.DataFrame):
    """`(rank, rows tied at it, of them kept)` when Keep top N split a group
    of tied rows at the cut, else None."""
    if kept is None or kept.empty or RANK_COL not in kept.columns:
        return None
    r = kept[RANK_COL].max()
    tied = int((scored[RANK_COL] == r).sum())
    got = int((kept[RANK_COL] == r).sum())
    return (int(r), tied, got) if tied > got else None


def mark_lookup(df: pd.DataFrame) -> pd.DataFrame:
    """A lookup's Score / Rank: N/A, with the reason on the cell tooltip."""
    out = drop_score_columns(df).copy()
    out[SCORE_COL] = np.nan
    out[RANK_COL] = np.nan
    out[BASIS_COL] = pd.Series([LOOKUP_BASIS] * len(out), index=out.index,
                               dtype=object)
    return out


def sort_results(df: pd.DataFrame) -> pd.DataFrame:
    """A period's display order: % Gain descending (the v8.2.0 order, sorted
    exactly as before) — or, when the period is scored, by Rank, then % Gain
    descending, then ticker (the order Keep top N cuts in), unscored rows
    last."""
    if df is None or df.empty:
        return df
    if RANK_COL in df.columns and df[RANK_COL].notna().any():
        return _rank_sorted(df).reset_index(drop=True)
    if "pct_gain" in df.columns:
        df = df.sort_values("pct_gain", ascending=False)
    return df.reset_index(drop=True)


def rescore(pool: pd.DataFrame, cfg: ScoreConfig):
    """Re-score a period's survivors on screen (no re-scan): `(the period's
    frame, ScoreInfo or None)`. Scoring off returns the survivors without
    score columns."""
    if pool is None or pool.empty:
        return pool, None
    if not cfg.enabled:
        return sort_results(drop_score_columns(pool)), None
    scored, info = score_frame(pool, cfg)
    if cfg.keep_top_n and info.active:
        scored = keep_top(scored, cfg.keep_top_n)
    return sort_results(scored), info
