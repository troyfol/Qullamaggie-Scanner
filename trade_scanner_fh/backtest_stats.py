"""Backtest statistics (v9.0.0, Phase 11) — Qt-free.

Fair comparisons of a backtest's signals against their base rate when many
tests are run, within one study and across studies on the same dates:

- **Overlap-aware intervals.** Every interval resamples whole as-of dates in
  blocks (a stationary bootstrap, mean block length about the longest
  horizon), because a 60-session outcome overlaps the next dozen weekly dates
  and the same tickers signal week after week. One weight matrix per period
  is shared by every statistic, which is what lets Romano–Wolf see how the
  tests move together.
- **Robust effects.** A 5%-per-tail trimmed mean (the signals and the
  date-matched base trimmed the same way, re-trimmed in every resample), the
  probability of superiority (the chance a signal beats a random base stock
  on the same date) and the Hodges–Lehmann median shift for returns; the
  relative rate for hit and breakout rates.
- **Corrected p-values.** p from the bootstrap standard error; Holm over the
  study's family of tests PLUS every earlier test in the ledger on
  overlapping dates; Romano–Wolf (studentized max-|t| step-down) over this
  run's family; the minimum detectable effect at the corrected level.
- **Optional:** a held-back test period, a multi-seed placebo band, the edge
  ratio, stability by year and market regime, rank IC.

Nothing here reads the store: every input is a table the harness already
built, so these statistics never change a scan or the scan cache.
"""
from __future__ import annotations

import hashlib
import json
import math
from dataclasses import dataclass, field
from datetime import date, datetime
from pathlib import Path
from statistics import NormalDist
from typing import Optional

import numpy as np
import pandas as pd

_N = NormalDist()

DEFAULTS = {
    "primary": None,             # None -> default_primary(horizons)
    "alpha": 0.05,
    "trim": 0.05,                # each tail
    "test_on": "trimmed",        # continuous metrics: "trimmed" | "mean"
    "block": "auto",             # "auto" | dates per block (1 = whole dates, no blocks)
    "mde": True,
    "ledger": True,              # True | False | a file path
    "holdout": None,             # None | {"fraction": f} | {"from": "YYYY-MM-DD"}
    "placebo_seeds": 0,
    "edge_ratio": False,
    "stability": False,
    "rank_ic": False,
}
KEYS = tuple(DEFAULTS)
TEST_ON = ("trimmed", "mean")
HOLDOUT_KEYS = ("fraction", "from")
MAX_SWEEP_VARIANTS = 50
REF_POINTS = 200                 # quantile points kept per date for a large reference
LEDGER_NAME = "backtest_ledger.json"
LEDGER_VERSION = 1
ATR_SESSIONS = 14                # the edge ratio's volatility unit
POWER = 0.80
MIN_IC_SIGNALS = 5
ZERO = 1e-12                     # |effect| below this is no effect (float residue)

LIFT = "lift vs base"
SPREAD = "Q1 - Q5"
PERIOD_ALL, PERIOD_EXPLORE, PERIOD_HOLDOUT = "all dates", "earlier dates", "held-back dates"


# ─────────────────────────────────────────────────────────────────────────
# Metrics
# ─────────────────────────────────────────────────────────────────────────

def metric_keys(horizons, *, edge: bool = False) -> list:
    out = []
    for h in horizons:
        out += [f"ret_{h}", f"excess_{h}", f"hit_{h}", f"beat_{h}",
                f"runup_{h}", f"drawdown_{h}"]
        if edge:
            out.append(f"edge_{h}")
    return out + ["bo_high", "bo_pct"]


def default_primary(horizons) -> list:
    return [f"excess_{sorted(horizons)[0]}", "bo_pct", "bo_high"]


def metric_kind(m: str) -> str:
    if m in ("bo_high", "bo_pct") or m.startswith(("hit_", "beat_")):
        return "rate"
    if m.startswith("edge_"):
        return "edge"
    return "return"


def metric_label(m: str, *, min_pct: float = 20.0, benchmark: str = "SPY") -> str:
    if m == "bo_high":
        return "new-high breakout rate"
    if m == "bo_pct":
        return f"+{min_pct:g}% move rate"
    kind, h = m.rsplit("_", 1)
    return {"ret": f"{h}d return", "excess": f"{h}d excess return",
            "hit": f"{h}d hit rate (return > 0)",
            "beat": f"{h}d beat-{benchmark} rate", "runup": f"{h}d run-up",
            "drawdown": f"{h}d drawdown", "edge": f"{h}d edge ratio"}.get(kind, m)


def metric_values(df: pd.DataFrame, m: str) -> np.ndarray:
    """Per-row values of metric `m` (NaN when N/A). Hit / beat are 1/0 from
    the return / excess return; edge metrics are not per-row values."""
    if df is None or not len(df):
        return np.array([], dtype=np.float64)
    if m.startswith(("hit_", "beat_")):
        src = ("ret_" if m.startswith("hit_") else "excess_") + m.split("_", 1)[1]
        v = pd.to_numeric(df[src], errors="coerce").to_numpy(dtype=np.float64)
        with np.errstate(invalid="ignore"):
            return np.where(np.isfinite(v), (v > 0).astype(np.float64), np.nan)
    return pd.to_numeric(df[m], errors="coerce").to_numpy(dtype=np.float64)


def edge_parts(df: pd.DataFrame, h: int):
    """(favourable, adverse) excursions in ATRs: run-up and drawdown over the
    horizon divided by the 14-session ATR at entry (as a fraction of the
    close), each floored at 0. NaN when either is N/A."""
    if df is None or not len(df) or "atr_pct" not in df.columns:
        z = np.array([], dtype=np.float64)
        return z, z
    atr = pd.to_numeric(df["atr_pct"], errors="coerce").to_numpy(dtype=np.float64)
    up = pd.to_numeric(df[f"runup_{h}"], errors="coerce").to_numpy(dtype=np.float64)
    dn = pd.to_numeric(df[f"drawdown_{h}"], errors="coerce").to_numpy(dtype=np.float64)
    with np.errstate(invalid="ignore", divide="ignore"):
        ok = np.isfinite(atr) & (atr > 0) & np.isfinite(up) & np.isfinite(dn)
        fav = np.where(ok, np.maximum(up, 0.0) / atr, np.nan)
        adv = np.where(ok, np.maximum(-dn, 0.0) / atr, np.nan)
    return fav, adv


# ─────────────────────────────────────────────────────────────────────────
# Block bootstrap over dates
# ─────────────────────────────────────────────────────────────────────────

def sessions_per_date(cadence) -> int:
    return 5 if cadence == "weekly" else max(1, int(cadence["sessions"]))


def block_length(block, cadence, max_horizon: int) -> int:
    """Mean block length in as-of dates: "auto" = the longest outcome window
    in dates (60 sessions / 5 per weekly date = 12), or the number given."""
    if block == "auto":
        return max(1, math.ceil(int(max_horizon) / sessions_per_date(cadence)))
    return max(1, int(block))


def resample_weights(k: int, reps: int, block: int, rng) -> np.ndarray:
    """(reps, k) multiplicities of the k ordered dates in each resample: a
    circular stationary bootstrap with mean block length `block` (geometric
    lengths; 1 = dates drawn independently). Dates with no signal stay in
    the calendar, so a resample also varies how many signals it holds."""
    if k <= 0 or reps <= 0:
        return np.zeros((max(reps, 0), max(k, 0)))
    pos = np.arange(k)
    starts = rng.integers(0, k, size=(reps, k))
    if block <= 1:
        idx = starts
    else:
        new = rng.random((reps, k)) < (1.0 / block)
        new[:, 0] = True
        anchor = np.maximum.accumulate(np.where(new, pos, 0), axis=1)
        idx = (np.take_along_axis(starts, anchor, axis=1) + (pos - anchor)) % k
    flat = (np.arange(reps)[:, None] * k + idx).ravel()
    return np.bincount(flat, minlength=reps * k).reshape(reps, k).astype(np.float64)


def _pct(boots: np.ndarray):
    b = boots[np.isfinite(boots)]
    if b.size < 2:
        return np.nan, np.nan, np.nan
    lo, hi = np.percentile(b, [2.5, 97.5])
    return float(lo), float(hi), float(b.std(ddof=1))


def boot_mean(values, codes, W: np.ndarray) -> dict:
    """n, mean, median, se, 95% interval of a mean, resampling dates by W
    (codes index W's columns). Without resamples: the plain standard error."""
    v = np.asarray(values, dtype=np.float64)
    c = np.asarray(codes, dtype=np.int64)
    ok = np.isfinite(v) & (c >= 0)
    v, c = v[ok], c[ok]
    out = {"n": int(v.size), "mean": np.nan, "median": np.nan, "se": np.nan,
           "lo": np.nan, "hi": np.nan}
    if not v.size:
        return out
    out["mean"], out["median"] = float(v.mean()), float(np.median(v))
    if W.shape[0]:
        k = W.shape[1]
        s = np.bincount(c, weights=v, minlength=k)
        n = np.bincount(c, minlength=k).astype(np.float64)
        with np.errstate(invalid="ignore", divide="ignore"):
            boots = (W @ s) / (W @ n)
        out["lo"], out["hi"], out["se"] = _pct(boots)
    elif v.size > 1:
        out["se"] = float(v.std(ddof=1) / math.sqrt(v.size))
    return out


def boot_diff(a_vals, a_codes, b_vals, b_codes, W: np.ndarray) -> dict:
    """mean(a) - mean(b) with both resampled by the same dates."""
    a = np.asarray(a_vals, dtype=np.float64)
    b = np.asarray(b_vals, dtype=np.float64)
    ac = np.asarray(a_codes, dtype=np.int64)
    bc = np.asarray(b_codes, dtype=np.int64)
    ka, kb = np.isfinite(a) & (ac >= 0), np.isfinite(b) & (bc >= 0)
    a, ac, b, bc = a[ka], ac[ka], b[kb], bc[kb]
    out = {"n": int(min(a.size, b.size)), "mean": np.nan, "median": np.nan,
           "se": np.nan, "lo": np.nan, "hi": np.nan}
    if not a.size or not b.size:
        return out
    out["mean"] = float(a.mean() - b.mean())
    if W.shape[0]:
        k = W.shape[1]
        with np.errstate(invalid="ignore", divide="ignore"):
            boots = ((W @ np.bincount(ac, weights=a, minlength=k))
                     / (W @ np.bincount(ac, minlength=k).astype(np.float64))
                     - (W @ np.bincount(bc, weights=b, minlength=k))
                     / (W @ np.bincount(bc, minlength=k).astype(np.float64)))
        out["lo"], out["hi"], out["se"] = _pct(boots)
    return out


# ─────────────────────────────────────────────────────────────────────────
# Trimmed means
# ─────────────────────────────────────────────────────────────────────────

def weighted_trimmed_mean(v_sorted: np.ndarray, w: np.ndarray, trim: float):
    """Trimmed mean of sorted values with weights `w` ((n,) or (rows, n)):
    the weight in the lowest and highest `trim` share is removed (a value on
    a boundary is cut fractionally). trim 0 = the weighted mean."""
    v = np.asarray(v_sorted, dtype=np.float64)
    w = np.asarray(w, dtype=np.float64)
    if v.size == 0:
        return np.full(w.shape[:-1], np.nan) if w.ndim > 1 else np.nan
    cum = np.cumsum(w, axis=-1)
    tot = cum[..., -1:]
    lo, hi = trim * tot, (1.0 - trim) * tot
    inside = np.clip(cum, lo, hi) - np.clip(cum - w, lo, hi)
    den = (hi - lo)[..., 0]
    num = (inside * v).sum(axis=-1)
    with np.errstate(invalid="ignore", divide="ignore"):
        out = np.where(den > 0, num / np.where(den > 0, den, 1.0), np.nan)
    return float(out) if np.ndim(out) == 0 else out


def trimmed_mean(values, trim: float) -> float:
    v = np.asarray(values, dtype=np.float64)
    v = np.sort(v[np.isfinite(v)])
    if not v.size:
        return np.nan
    return weighted_trimmed_mean(v, np.ones(v.size), trim)


def _chunked_wtm(v_sorted, idx, base_w, W, trim, chunk=64):
    """Weighted trimmed mean per resample row: weights W[:, idx] * base_w."""
    out = np.empty(W.shape[0])
    for i in range(0, W.shape[0], chunk):
        out[i:i + chunk] = weighted_trimmed_mean(v_sorted, W[i:i + chunk][:, idx] * base_w,
                                                 trim)
    return out


# ─────────────────────────────────────────────────────────────────────────
# A comparison: signals against a per-date reference
# ─────────────────────────────────────────────────────────────────────────

@dataclass
class RefTable:
    """A reference distribution per date (the base, or a quintile)."""
    values: list                 # per date: sorted finite values
    mean: np.ndarray             # per date (NaN when empty)

    @classmethod
    def build(cls, vals, codes, k: int) -> "RefTable":
        v = np.asarray(vals, dtype=np.float64)
        c = np.asarray(codes, dtype=np.int64)
        ok = np.isfinite(v) & (c >= 0)
        v, c = v[ok], c[ok]
        order = np.lexsort((v, c))
        v, c = v[order], c[order]
        cuts = np.searchsorted(c, np.arange(k + 1))
        values = [v[cuts[d]:cuts[d + 1]] for d in range(k)]
        mean = np.array([x.mean() if x.size else np.nan for x in values])
        return cls(values=values, mean=mean)


@dataclass
class Comparison:
    """Signals X (values + date codes) against a RefTable, matched by date:
    only signals whose date has a reference count, and the reference is
    weighted by each date's signal count."""
    x: np.ndarray
    code: np.ndarray
    ref: RefTable
    k: int

    @classmethod
    def build(cls, vals, codes, ref: RefTable) -> "Comparison":
        x = np.asarray(vals, dtype=np.float64)
        c = np.asarray(codes, dtype=np.int64)
        k = len(ref.values)
        has = np.array([v.size > 0 for v in ref.values] + [False])
        ok = np.isfinite(x) & (c >= 0) & has[np.where(c >= 0, c, k)]
        return cls(x=x[ok], code=c[ok], ref=ref, k=k)

    @property
    def n(self) -> int:
        return int(self.x.size)

    @property
    def dates(self) -> int:
        return int(np.unique(self.code).size)

    def _nd(self):
        return np.bincount(self.code, minlength=self.k).astype(np.float64)

    def _boots(self, num_d, den_d, W):
        if not W.shape[0]:
            return np.array([])
        with np.errstate(invalid="ignore", divide="ignore"):
            return (W @ num_d) / (W @ den_d)

    # -- the plain lift: mean over signals of (x - the date's reference mean)
    def plain(self, W):
        if not self.n:
            return np.nan, np.array([])
        mu = np.nan_to_num(self.ref.mean)
        s = np.bincount(self.code, weights=self.x - mu[self.code], minlength=self.k)
        nd = self._nd()
        return float(s.sum() / nd.sum()), self._boots(s, nd, W)

    # -- rates: the signals' rate over the date-matched reference rate
    def ratio(self, W):
        if not self.n:
            return np.nan, np.array([])
        mu = np.nan_to_num(self.ref.mean)
        sx = np.bincount(self.code, weights=self.x, minlength=self.k)
        sm = self._nd() * mu
        with np.errstate(invalid="ignore", divide="ignore"):
            point = float(sx.sum() / sm.sum()) if sm.sum() > 0 else np.nan
        return point, self._boots(sx, sm, W)

    # -- probability of superiority: each signal's mid-rank in its date's
    #    reference (0.5 = no edge), averaged
    def pos(self, W):
        if not self.n:
            return np.nan, np.array([])
        u = np.empty(self.n)
        for d in np.unique(self.code):
            m = self.code == d
            r = self.ref.values[d]
            u[m] = (np.searchsorted(r, self.x[m], "left")
                    + np.searchsorted(r, self.x[m], "right")) / (2.0 * r.size)
        s = np.bincount(self.code, weights=u, minlength=self.k)
        nd = self._nd()
        return float(s.sum() / nd.sum()), self._boots(s, nd, W)

    # -- trimmed: the pooled trimmed mean of the signals minus the trimmed
    #    mean of the date-matched reference (each date's reference weighted
    #    to its signal count, compressed to REF_POINTS quantiles)
    def _ref_points(self):
        nd = self._nd()
        pts, cs, ws = [], [], []
        for d in np.flatnonzero(nd):
            r = self.ref.values[d]
            if r.size > REF_POINTS:
                q = np.quantile(r, (np.arange(REF_POINTS) + 0.5) / REF_POINTS)
            else:
                q = r
            pts.append(q)
            cs.append(np.full(q.size, d))
            ws.append(np.full(q.size, nd[d] / q.size))
        if not pts:
            z = np.array([])
            return z, z.astype(np.int64), z
        v, c, w = np.concatenate(pts), np.concatenate(cs), np.concatenate(ws)
        o = np.argsort(v, kind="mergesort")
        return v[o], c[o], w[o]

    def trimmed(self, W, trim: float):
        if not self.n:
            return np.nan, np.array([])
        o = np.argsort(self.x, kind="mergesort")
        xs, xc = self.x[o], self.code[o]
        rv, rc, rw = self._ref_points()
        point = (weighted_trimmed_mean(xs, np.ones(xs.size), trim)
                 - weighted_trimmed_mean(rv, rw, trim))
        if not W.shape[0]:
            return float(point), np.array([])
        boots = (_chunked_wtm(xs, xc, 1.0, W, trim) - _chunked_wtm(rv, rc, rw, W, trim))
        return float(point), boots

    # -- Hodges–Lehmann: the median of every within-date difference x - r
    def _by_date(self):
        return [(d, self.x[self.code == d], self.ref.values[d]) for d in np.unique(self.code)]

    def _hl_count(self, parts, delta: float) -> float:
        return float(sum((r.size - np.searchsorted(r, x - delta, "left")).sum()
                         for _d, x, r in parts))

    def hodges_lehmann(self, W, *, scale: float):
        if not self.n:
            return np.nan, np.array([])
        parts = self._by_date()
        total = float(sum(x.size * r.size for _d, x, r in parts))
        lo = min(float(x.min() - r.max()) for _d, x, r in parts)
        hi = max(float(x.max() - r.min()) for _d, x, r in parts)
        for _ in range(80):                      # smallest delta with count >= half
            mid = 0.5 * (lo + hi)
            if self._hl_count(parts, mid) >= total / 2.0:
                hi = mid
            else:
                lo = mid
            if hi - lo <= 1e-12 * max(1.0, abs(hi)):
                break
        point = hi
        if not W.shape[0]:
            return float(point), np.array([])
        R = max(5.0 * scale if np.isfinite(scale) and scale > 0 else 0.01, 1e-4)
        nd_pairs = np.zeros(self.k)
        for d, x, r in parts:
            nd_pairs[d] = x.size * r.size
        half = (W @ nd_pairs) / 2.0
        boots = np.array([])
        for _attempt in range(4):
            grid = point + np.linspace(-R, R, 401)
            C = np.zeros((self.k, grid.size))
            for d, x, r in parts:
                q = np.searchsorted(r, (x[:, None] - grid[None, :]).ravel(), "left")
                C[d] = (r.size - q.reshape(x.size, grid.size)).sum(axis=0)
            ok = (W @ C) >= half[:, None]
            first = ok.argmax(axis=1)
            none, low = ~ok.any(axis=1), ok[:, 0]
            boots = grid[first].astype(np.float64)
            boots[none] = grid[-1]
            if (none | low).mean() <= 0.01:
                break
            R *= 2.0
        return float(point), boots


@dataclass
class EdgeComparison:
    """Edge ratio = mean favourable / mean adverse excursion (in ATRs) of the
    signals, against the base's (date-matched); the effect is the difference."""
    fav: np.ndarray
    adv: np.ndarray
    code: np.ndarray
    ref_fav: np.ndarray          # per-date base means
    ref_adv: np.ndarray
    k: int

    @classmethod
    def build(cls, sig_df, sig_codes, base_df, base_codes, h: int, k: int):
        f, a = edge_parts(sig_df, h)
        c = np.asarray(sig_codes, dtype=np.int64)
        bf, ba = edge_parts(base_df, h)
        bc = np.asarray(base_codes, dtype=np.int64)
        bok = np.isfinite(bf) & np.isfinite(ba) & (bc >= 0)
        cnt = np.bincount(bc[bok], minlength=k).astype(np.float64)
        with np.errstate(invalid="ignore", divide="ignore"):
            rf = np.bincount(bc[bok], weights=bf[bok], minlength=k) / cnt
            ra = np.bincount(bc[bok], weights=ba[bok], minlength=k) / cnt
        has = np.append(cnt > 0, False)
        ok = (np.isfinite(f) & np.isfinite(a) & (c >= 0)
              & has[np.where(c >= 0, c, k)]) if f.size else np.zeros(0, bool)
        return cls(fav=f[ok], adv=a[ok], code=c[ok] if f.size else c[:0],
                   ref_fav=np.nan_to_num(rf), ref_adv=np.nan_to_num(ra), k=k)

    @property
    def n(self) -> int:
        return int(self.fav.size)

    def parts(self, W):
        """((signal ratio, base ratio, difference), boots of each)."""
        k = self.k
        if not self.n:
            return (np.nan, np.nan, np.nan), (np.array([]),) * 3
        sf = np.bincount(self.code, weights=self.fav, minlength=k)
        sa = np.bincount(self.code, weights=self.adv, minlength=k)
        nd = np.bincount(self.code, minlength=k).astype(np.float64)
        bf, ba = nd * self.ref_fav, nd * self.ref_adv
        with np.errstate(invalid="ignore", divide="ignore"):
            e_s = sf.sum() / sa.sum() if sa.sum() > 0 else np.nan
            e_b = bf.sum() / ba.sum() if ba.sum() > 0 else np.nan
            if not W.shape[0]:
                return (float(e_s), float(e_b), float(e_s - e_b)), (np.array([]),) * 3
            bs = (W @ sf) / (W @ sa)
            bb = (W @ bf) / (W @ ba)
        return (float(e_s), float(e_b), float(e_s - e_b)), (bs, bb, bs - bb)


# ─────────────────────────────────────────────────────────────────────────
# One test
# ─────────────────────────────────────────────────────────────────────────

def _p_two_sided(t: float) -> float:
    return float(math.erfc(abs(t) / math.sqrt(2.0))) if np.isfinite(t) else np.nan


def evaluate(cmp, kind: str, W, *, trim: float, test_on: str, hl: bool = True) -> dict:
    """Every effect for one comparison, and the tested statistic (`theta`,
    its bootstrap draws, `se`, `t`, `p`)."""
    r = {"signals": cmp.n, "dates": getattr(cmp, "dates", None) if kind != "edge"
         else int(np.unique(cmp.code).size)}
    if kind == "edge":
        (es, eb, ed), (bs, bb, bd) = cmp.parts(W)
        r.update(edge_signal=es, edge_base=eb, effect=ed)
        r["effect_lo"], r["effect_hi"], se = _pct(bd)
        r["edge_signal_lo"], r["edge_signal_hi"], _ = _pct(bs)
        r["tested"], theta, boots = "edge ratio difference", ed, bd
    else:
        pt, pb = cmp.plain(W)
        r["effect"] = pt
        r["effect_lo"], r["effect_hi"], se_plain = _pct(pb)
        if kind == "rate":
            rr, rb = cmp.ratio(W)
            r["rel_rate"] = rr
            r["rel_rate_lo"], r["rel_rate_hi"], _ = _pct(rb)
            r["tested"], theta, boots = "rate difference", pt, pb
        else:
            tm, tb = cmp.trimmed(W, trim)
            r["trimmed"] = tm
            r["trimmed_lo"], r["trimmed_hi"], se_tm = _pct(tb)
            ps, psb = cmp.pos(W)
            r["pos"] = ps
            r["pos_lo"], r["pos_hi"], _ = _pct(psb)
            if hl:
                h, hb = cmp.hodges_lehmann(W, scale=se_tm if np.isfinite(se_tm) else se_plain)
                r["median_shift"] = h
                r["median_shift_lo"], r["median_shift_hi"], _ = _pct(hb)
            if test_on == "trimmed":
                r["tested"], theta, boots = f"trimmed mean ({trim * 100:g}% each tail)", tm, tb
            else:
                r["tested"], theta, boots = "mean", pt, pb
    lo, hi, se = _pct(boots) if boots.size else (np.nan, np.nan, np.nan)
    if (np.isfinite(theta) and abs(theta) < ZERO and boots.size
            and np.nanmax(np.abs(boots)) < ZERO):
        # no difference at all (signals identical to their reference on every
        # date): floating-point residue must never read as an effect
        theta, se, boots = 0.0, 0.0, np.zeros_like(boots)
        r["effect"] = 0.0 if "effect" in r else r.get("effect")
        r["theta"], r["se"], r["t"], r["p"] = 0.0, 0.0, 0.0, 1.0
        r["_boots"] = boots
        return r
    r["theta"], r["se"] = theta, se
    r["t"] = theta / se if np.isfinite(theta) and np.isfinite(se) and se > 0 else np.nan
    r["p"] = _p_two_sided(r["t"])
    r["_boots"] = boots
    return r


# ─────────────────────────────────────────────────────────────────────────
# Multiple-testing corrections
# ─────────────────────────────────────────────────────────────────────────

def holm(pvals) -> np.ndarray:
    """Holm step-down adjusted p-values (Bonferroni's family-wise guarantee,
    never less power). NaN entries stay NaN and do not count."""
    p = np.asarray(pvals, dtype=np.float64)
    out = np.full(p.shape, np.nan)
    ok = np.flatnonzero(np.isfinite(p))
    m = ok.size
    if not m:
        return out
    order = ok[np.argsort(p[ok], kind="mergesort")]
    run = 0.0
    for j, i in enumerate(order):
        run = max(run, min(1.0, (m - j) * p[i]))
        out[i] = run
    return out


def romano_wolf(theta, se, boots) -> np.ndarray:
    """Romano–Wolf step-down adjusted p-values from the bootstrap draws of
    each test (rows of `boots`, the same resamples for every test): the
    studentized draws are centred on each estimate, and a test's p-value is
    the share of resamples whose largest |t| among the tests not yet
    rejected reaches its own |t|. Allows for tests that move together."""
    theta = np.asarray(theta, dtype=np.float64)
    se = np.asarray(se, dtype=np.float64)
    out = np.full(theta.shape, np.nan)
    ok = np.flatnonzero(np.isfinite(theta) & np.isfinite(se) & (se > 0))
    if not ok.size:
        return out
    B = np.stack([boots[i] for i in ok])                  # (m, reps)
    if B.ndim != 2 or B.shape[1] == 0:
        return out
    t = np.abs(theta[ok] / se[ok])
    tstar = np.abs((B - theta[ok][:, None]) / se[ok][:, None])
    tstar = np.where(np.isfinite(tstar), tstar, 0.0)
    order = np.argsort(-t, kind="mergesort")
    reps = tstar.shape[1]
    run = 0.0
    for j, i in enumerate(order):
        rest = order[j:]
        mx = tstar[rest].max(axis=0)
        pj = (1.0 + float((mx >= t[i]).sum())) / (reps + 1.0)
        run = max(run, pj)
        out[ok[i]] = run
    return out


def mde(se: float, *, alpha: float, m: int, power: float = POWER) -> float:
    """The smallest true effect the test would detect with `power` at the
    Bonferroni level alpha / m (two-sided)."""
    if not (np.isfinite(se) and se > 0) or m < 1:
        return np.nan
    return float((_N.inv_cdf(1.0 - alpha / (2.0 * m)) + _N.inv_cdf(power)) * se)


# ─────────────────────────────────────────────────────────────────────────
# The ledger: every distinct test ever run, per date range
# ─────────────────────────────────────────────────────────────────────────

def test_id(identity: dict) -> str:
    blob = json.dumps(identity, sort_keys=True, default=str)
    return hashlib.sha256(blob.encode()).hexdigest()[:16]


def ledger_path(setting, out_dir: Path) -> Optional[Path]:
    if setting is False:
        return None
    if setting is True or setting is None:
        return Path(out_dir).resolve().parent / LEDGER_NAME
    p = Path(setting)
    return p if p.is_absolute() else Path(out_dir).resolve().parent / p


def read_ledger(path: Optional[Path]) -> dict:
    if path is None or not Path(path).is_file():
        return {"ledger_version": LEDGER_VERSION, "tests": {}}
    try:
        data = json.loads(Path(path).read_text(encoding="utf-8"))
        if not isinstance(data, dict) or not isinstance(data.get("tests"), dict):
            raise ValueError("no tests")
        return data
    except Exception as exc:                       # noqa: BLE001 — a damaged ledger
        raise LedgerError(f"the backtest ledger {path} cannot be read ({exc}); fix or "
                          f"move it, or set statistics.ledger to false") from exc


class LedgerError(RuntimeError):
    """The ledger file exists but cannot be read."""


def _overlaps(a0, a1, b0, b1) -> bool:
    return str(a0) <= str(b1) and str(b0) <= str(a1)


def ledger_family(ledger: dict, current: dict, first, last) -> dict:
    """{test id: p} — this run's tests plus every ledger test on dates that
    overlap [first, last] (a re-run test counts once, with its new p)."""
    fam = {}
    for tid, e in ledger.get("tests", {}).items():
        if tid in current:
            continue
        if _overlaps(e.get("first"), e.get("last"), first, last):
            p = e.get("p")
            if p is not None and np.isfinite(float(p)):
                fam[tid] = float(p)
    fam.update({k: v for k, v in current.items() if np.isfinite(v)})
    return fam


def update_ledger(ledger: dict, entries: dict) -> dict:
    tests = ledger.setdefault("tests", {})
    now = datetime.now().isoformat(timespec="seconds")
    for tid, e in entries.items():
        old = tests.get(tid, {})
        e = {**e, "first_run": old.get("first_run", now), "last_run": now,
             "runs": int(old.get("runs", 0)) + 1}
        tests[tid] = e
    ledger["ledger_version"] = LEDGER_VERSION
    return ledger


# ─────────────────────────────────────────────────────────────────────────
# Periods
# ─────────────────────────────────────────────────────────────────────────

def split_periods(dates: list, holdout, *, sessions: pd.DatetimeIndex,
                  max_horizon: int) -> list:
    """[(name, dates)]: one period, or the earlier dates and the held-back
    dates. Earlier dates whose outcome windows would reach into the held-back
    period are left out of both (a purge), so the two never share a bar."""
    if not holdout:
        return [(PERIOD_ALL, list(dates))]
    n = len(dates)
    if "fraction" in holdout:
        k = max(1, min(n - 1, int(math.ceil(float(holdout["fraction"]) * n))))
        hold = dates[n - k:]
    else:
        start = date.fromisoformat(str(holdout["from"]))
        hold = [d for d in dates if d >= start]
    if not hold or len(hold) == n:
        return [(PERIOD_ALL, list(dates))]
    sess = pd.DatetimeIndex(sessions)
    pos = {ts.date(): i for i, ts in enumerate(sess)}
    first_hold = pos.get(hold[0])
    early = [d for d in dates if d < hold[0]]
    if first_hold is not None:
        early = [d for d in early if pos.get(d, -10 ** 9) + int(max_horizon) < first_hold]
    out = []
    if early:
        out.append((PERIOD_EXPLORE, early))
    out.append((PERIOD_HOLDOUT, list(hold)))
    return out


# ─────────────────────────────────────────────────────────────────────────
# Optional extras
# ─────────────────────────────────────────────────────────────────────────

def _quintile_index(codes: np.ndarray, keys: np.ndarray) -> np.ndarray:
    """Quintile 0..4 per row from `keys` (higher = better) within each date
    code, as the harness assigns them (Q1 = the top fifth)."""
    order = np.lexsort((-keys, codes))
    c = codes[order]
    starts = np.searchsorted(c, c, "left")
    ends = np.searchsorted(c, c, "right")
    pos = np.arange(c.size) - starts
    q = np.empty(c.size, dtype=np.int64)
    q[order] = np.minimum(4, (pos * 5) // np.maximum(ends - starts, 1))
    return q


def _spread_stat(vals, q, counted, kind, trim, test_on) -> float:
    a = vals[(q == 0) & counted]
    b = vals[(q == 4) & counted]
    a, b = a[np.isfinite(a)], b[np.isfinite(b)]
    if not a.size or not b.size:
        return np.nan
    if kind == "return" and test_on == "trimmed":
        return trimmed_mean(a, trim) - trimmed_mean(b, trim)
    return float(a.mean() - b.mean())


def placebo_band(sig: pd.DataFrame, codes, metrics, *, seeds: int, trim: float,
                 test_on: str, rng) -> list:
    """For a scored variant: its Q1 - Q5 (counted signals) against the spread
    of `seeds` random re-rankings of its own signals on each date — the
    range chance alone produces with these very signals."""
    rows = []
    if sig is None or not len(sig) or "quintile" not in sig.columns:
        return rows
    codes = np.asarray(codes, dtype=np.int64)
    counted = sig["counted"].to_numpy(dtype=bool)
    qmap = {f"Q{i + 1}": i for i in range(5)}
    q_obs = np.array([qmap.get(x, -1) for x in sig["quintile"]], dtype=np.int64)
    draws = [rng.random(len(sig)) for _ in range(int(seeds))]
    q_null = [_quintile_index(codes, d) for d in draws]
    for m in metrics:
        kind = metric_kind(m)
        if kind == "edge":
            continue
        vals = metric_values(sig, m)
        obs = _spread_stat(vals, q_obs, counted, kind, trim, test_on)
        null = np.array([_spread_stat(vals, q, counted, kind, trim, test_on) for q in q_null])
        null = null[np.isfinite(null)]
        if not null.size:
            continue
        lo, hi = np.percentile(null, [2.5, 97.5])
        rows.append({"metric": m, "observed": obs, "band_lo": float(lo), "band_hi": float(hi),
                     "seeds": int(null.size),
                     "percentile": float((null < obs).mean() * 100) if np.isfinite(obs)
                     else np.nan,
                     "perm_p": float((1 + (np.abs(null) >= abs(obs)).sum()) / (null.size + 1))
                     if np.isfinite(obs) else np.nan})
    return rows


def rank_ic(sig: pd.DataFrame, codes, metrics, W, *, rank_col: str) -> list:
    """Per date, the rank correlation between a signal's Score rank (1 =
    best) and its outcome; averaged over dates with at least MIN_IC_SIGNALS,
    with an interval from the same date resamples."""
    rows = []
    if sig is None or not len(sig) or rank_col not in sig.columns:
        return rows
    codes = np.asarray(codes, dtype=np.int64)
    k = W.shape[1] if W.ndim == 2 else 0
    rank = pd.to_numeric(sig[rank_col], errors="coerce").to_numpy(dtype=np.float64)
    for m in metrics:
        if metric_kind(m) == "edge":
            continue
        vals = metric_values(sig, m)
        ic = np.full(k, np.nan)
        for d in np.unique(codes[codes >= 0]):
            sel = (codes == d) & np.isfinite(vals) & np.isfinite(rank)
            if sel.sum() < MIN_IC_SIGNALS:
                continue
            a = pd.Series(-rank[sel]).rank().to_numpy()
            b = pd.Series(vals[sel]).rank().to_numpy()
            if a.std() == 0 or b.std() == 0:
                continue
            ic[d] = float(np.corrcoef(a, b)[0, 1])
        has = np.isfinite(ic)
        if not has.any():
            continue
        mean = float(ic[has].mean())
        lo = hi = np.nan
        if W.shape[0]:
            with np.errstate(invalid="ignore", divide="ignore"):
                boots = (W @ np.where(has, ic, 0.0)) / (W @ has.astype(np.float64))
            lo, hi, _ = _pct(boots)
        rows.append({"metric": m, "mean_ic": mean, "ic_lo": lo, "ic_hi": hi,
                     "dates": int(has.sum()), "share_positive": float((ic[has] > 0).mean())})
    return rows


def benchmark_regime(close: pd.Series, dates, *, window: int = 200) -> dict:
    """{as-of date: "above" | "below"} — the benchmark's close against its
    own `window`-session average on that date (bars up to the date only)."""
    if close is None or not len(close):
        return {}
    c = pd.Series(np.asarray(close, dtype=np.float64),
                  index=pd.DatetimeIndex(close.index).normalize())
    sma = c.rolling(window, min_periods=window).mean()
    out = {}
    for d in dates:
        ts = pd.Timestamp(d)
        if ts in c.index and np.isfinite(sma.get(ts, np.nan)):
            out[d] = "above" if c[ts] > sma[ts] else "below"
    return out


# ─────────────────────────────────────────────────────────────────────────
# Formatting helpers (summary.md)
# ─────────────────────────────────────────────────────────────────────────

def fmt_effect(x, kind: str) -> str:
    if x is None or not np.isfinite(x):
        return "N/A"
    if kind == "rate":
        return f"{x * 100:+.1f} pts"
    if kind == "edge":
        return f"{x:+.2f}"
    return f"{x * 100:+.2f}%"


def fmt_ci(lo, hi, kind: str) -> str:
    if lo is None or hi is None or not (np.isfinite(lo) and np.isfinite(hi)):
        return ""
    if kind == "edge":
        return f" [{lo:+.2f}, {hi:+.2f}]"
    return f" [{lo * 100:+.1f}, {hi * 100:+.1f}]"


def fmt_p(p) -> str:
    if p is None or not np.isfinite(p):
        return "N/A"
    return "<0.001" if p < 0.001 else f"{p:.3f}"


@dataclass
class StatsSettings:
    primary: list
    alpha: float
    trim: float
    test_on: str
    block: int
    block_setting: object
    mde: bool
    ledger: object
    holdout: object
    placebo_seeds: int
    edge_ratio: bool
    stability: bool
    rank_ic: bool
    reps: int
    extras: dict = field(default_factory=dict)

    @classmethod
    def from_settings(cls, s: dict) -> "StatsSettings":
        st = {**DEFAULTS, **(s.get("statistics") or {})}
        horizons = s["horizons"]
        b = s["breakouts"]
        max_h = max(list(horizons) + [int(b["new_high"]["within"]),
                                      int(b["pct_move"]["within"])])
        return cls(primary=list(st["primary"] or default_primary(horizons)),
                   alpha=float(st["alpha"]), trim=float(st["trim"]),
                   test_on=st["test_on"],
                   block=block_length(st["block"], s["dates"]["cadence"], max_h),
                   block_setting=st["block"], mde=bool(st["mde"]), ledger=st["ledger"],
                   holdout=st["holdout"], placebo_seeds=int(st["placebo_seeds"]),
                   edge_ratio=bool(st["edge_ratio"]), stability=bool(st["stability"]),
                   rank_ic=bool(st["rank_ic"]), reps=int(s["bootstrap"]["reps"]))


# ─────────────────────────────────────────────────────────────────────────
# The run's analysis
# ─────────────────────────────────────────────────────────────────────────

@dataclass
class StatsResult:
    scorecard: pd.DataFrame
    sheets: dict                 # optional sheet name -> DataFrame
    markdown: list               # summary.md lines (the Scorecard and the extras)
    info: dict                   # run.json "statistics"
    ledger: Optional[dict]       # the updated ledger (None when off)
    ledger_path: Optional[Path]


def _codes(df: pd.DataFrame, code_of: dict) -> np.ndarray:
    if df is None or not len(df):
        return np.array([], dtype=np.int64)
    return np.array([code_of.get(d, -1) for d in df["date"]], dtype=np.int64)


def _comparison(kind, m, x_df, x_codes, r_df, r_codes, k, ref_cache=None, ref_key=None):
    if kind == "edge":
        return EdgeComparison.build(x_df, x_codes, r_df, r_codes, int(m.split("_")[1]), k)
    ref = None
    if ref_cache is not None and ref_key in ref_cache:
        ref = ref_cache[ref_key]
    if ref is None:
        ref = RefTable.build(metric_values(r_df, m), r_codes, k)
        if ref_cache is not None:
            ref_cache[ref_key] = ref
    return Comparison.build(metric_values(x_df, m), x_codes, ref)


def is_own_base(e: dict) -> bool:
    """True when a variant's signals ARE its base: the same scan (placebo),
    or the same tickers on every date (a variant whose extra families are
    all Display Only). Its lift is zero by construction, so it is not
    tested; a ranking can still be."""
    if e["key"] == e["baseline_key"]:
        return True
    if "_own_base" not in e:
        sig, base = e["sig"], e["base"]
        if len(sig) != len(base):
            e["_own_base"] = False
        else:
            a = set(zip(sig["date"], sig["symbol"]))
            e["_own_base"] = a == set(zip(base["date"], base["symbol"]))
    return bool(e["_own_base"])


def _strip(res: dict) -> dict:
    return {k: v for k, v in res.items() if not k.startswith("_")}


def analyze(entries: list, *, dates: list, sessions, settings: dict, st: StatsSettings,
            rng_for, out_dir: Path, regime: Optional[dict] = None,
            description: str = "", rank_col: str = "Rank") -> StatsResult:
    """The Scorecard (and the optional extras) for a run.

    `entries`: one dict per variant — name, key, baseline_key, scored,
    score_mode, spec, baseline_spec, swept_from, sig (its signals with
    outcomes, quintile, counted) and base (its baseline's signals with
    outcomes). `rng_for(*parts)` gives a seeded generator."""
    rules = settings
    b = rules["breakouts"]
    max_h = max(list(rules["horizons"]) + [int(b["new_high"]["within"]),
                                           int(b["pct_move"]["within"])])
    periods = split_periods(dates, st.holdout, sessions=sessions, max_horizon=max_h)
    lpath = ledger_path(st.ledger, out_dir)
    ledger = read_ledger(lpath) if lpath is not None else None
    ident_common = {"horizons": list(rules["horizons"]), "breakouts": b,
                    "cooldown": int(rules["cooldown"]),
                    "cadence": rules["dates"]["cadence"], "trim": st.trim,
                    "test_on": st.test_on, "signals": "counted"}
    rows, boots, info_periods = [], [], []
    for pname, pdates in periods:
        k = len(pdates)
        code_of = {d: i for i, d in enumerate(pdates)}
        W = resample_weights(k, st.reps, st.block, rng_for("blocks", pname))
        first, last = (pdates[0], pdates[-1]) if pdates else (None, None)
        start = len(rows)
        for e in entries:
            sig, base = e["sig"], e["base"]
            ded = sig[sig["counted"].astype(bool)] if len(sig) else sig
            dc, bc = _codes(ded, code_of), _codes(base, code_of)
            tests = []
            if not is_own_base(e):
                tests += [(LIFT, m) for m in st.primary]
            if e["scored"] and e["score_mode"] == "spec":
                tests += [(SPREAD, m) for m in st.primary]
            ref_cache: dict = {}
            for test, m in tests:
                kind = metric_kind(m)
                if test == LIFT:
                    cmp = _comparison(kind, m, ded, dc, base, bc, k, ref_cache, m)
                else:
                    q1 = ded[ded["quintile"] == "Q1"]
                    q5 = ded[ded["quintile"] == "Q5"]
                    cmp = _comparison(kind, m, q1, _codes(q1, code_of), q5,
                                      _codes(q5, code_of), k)
                res = evaluate(cmp, kind, W, trim=st.trim, test_on=st.test_on)
                tid = test_id({**ident_common, "variant": e["spec"],
                               "baseline": e["baseline_spec"], "score": e["score_mode"],
                               "test": test, "metric": m})
                rows.append({"period": pname, "first_date": first, "last_date": last,
                             "variant": e["name"], "test": test, "metric": m,
                             "metric_label": metric_label(
                                 m, min_pct=float(b["pct_move"]["min_pct"]),
                                 benchmark=rules["benchmark"]),
                             "kind": kind, **_strip(res), "test_id": tid,
                             "swept_from": e.get("swept_from") or ""})
                boots.append(res["_boots"])
        idx = list(range(start, len(rows)))
        m_run = sum(1 for i in idx if np.isfinite(rows[i]["p"]))
        if idx:
            rw = romano_wolf([rows[i]["theta"] for i in idx], [rows[i]["se"] for i in idx],
                             [boots[i] for i in idx])
            current = {rows[i]["test_id"]: rows[i]["p"] for i in idx}
            fam = (ledger_family(ledger, current, first, last) if ledger is not None
                   else {t: p for t, p in current.items() if np.isfinite(p)})
            keys = sorted(fam)
            adj = dict(zip(keys, holm([fam[t] for t in keys])))
            m_fam = len(fam)
            for j, i in enumerate(idx):
                r = rows[i]
                r["p_rw"] = rw[j]
                r["p_holm"] = adj.get(r["test_id"], np.nan)
                r["m_run"], r["m_ledger"] = m_run, m_fam
                r["mde"] = mde(r["se"], alpha=st.alpha, m=max(1, m_fam)) if st.mde else np.nan
                r["holm_pass"] = bool(np.isfinite(r["p_holm"]) and r["p_holm"] < st.alpha)
                r["rw_pass"] = bool(np.isfinite(r["p_rw"]) and r["p_rw"] < st.alpha)
        else:
            m_fam = 0
        info_periods.append({"period": pname, "first": first, "last": last,
                             "dates": k, "tests": len(idx), "m_run": m_run,
                             "m_ledger": m_fam})
    scorecard = pd.DataFrame(rows)
    if len(scorecard):
        lead = ["period", "first_date", "last_date", "variant", "test", "metric",
                "metric_label", "kind", "tested", "signals", "dates", "effect", "effect_lo",
                "effect_hi", "trimmed", "trimmed_lo", "trimmed_hi", "pos", "pos_lo",
                "pos_hi", "median_shift", "median_shift_lo", "median_shift_hi", "rel_rate",
                "rel_rate_lo", "rel_rate_hi", "edge_signal", "edge_base", "theta", "se",
                "t", "p", "p_holm", "p_rw", "m_run", "m_ledger", "mde", "holm_pass",
                "rw_pass", "test_id", "swept_from"]
        scorecard = scorecard.reindex(columns=[c for c in lead if c in scorecard.columns]
                                      + [c for c in scorecard.columns if c not in lead])

    # ── ledger ──
    if ledger is not None:
        entries_l = {r["test_id"]: {"variant": r["variant"], "test": r["test"],
                                    "metric": r["metric"], "kind": r["kind"],
                                    "first": str(r["first_date"]), "last": str(r["last_date"]),
                                    "p": None if not np.isfinite(r["p"]) else float(r["p"]),
                                    "effect": None if not np.isfinite(r["theta"])
                                    else float(r["theta"]),
                                    "tested": r["tested"], "description": description,
                                    "output": str(out_dir)}
                     for r in rows}
        ledger = update_ledger(ledger, entries_l)

    # ── optional extras, over all dates ──
    sheets, extra_md = {}, []
    k_all = len(dates)
    code_all = {d: i for i, d in enumerate(dates)}
    W_all = resample_weights(k_all, st.reps, st.block, rng_for("blocks", PERIOD_ALL))
    if st.placebo_seeds > 0:
        prow = []
        for e in entries:
            if not e["scored"] or not len(e["sig"]):
                continue
            for r in placebo_band(e["sig"], _codes(e["sig"], code_all), st.primary,
                                  seeds=st.placebo_seeds, trim=st.trim, test_on=st.test_on,
                                  rng=rng_for("placebo", e["name"])):
                prow.append({"variant": e["name"], "score": e["score_mode"], **r})
        sheets["Placebo band"] = pd.DataFrame(prow)
    if st.rank_ic:
        irow = []
        ic_metrics = list(dict.fromkeys([m for m in st.primary if metric_kind(m) != "edge"]
                                        + [f"ret_{h}" for h in rules["horizons"]]))
        for e in entries:
            if not e["scored"] or not len(e["sig"]):
                continue
            for r in rank_ic(e["sig"], _codes(e["sig"], code_all), ic_metrics, W_all,
                             rank_col=rank_col):
                irow.append({"variant": e["name"], "score": e["score_mode"], **r})
        sheets["Rank IC"] = pd.DataFrame(irow)
    if st.edge_ratio:
        erow = []
        for e in entries:
            if is_own_base(e) or not len(e["sig"]):
                continue
            ded = e["sig"][e["sig"]["counted"].astype(bool)]
            for h in rules["horizons"]:
                cmp = EdgeComparison.build(ded, _codes(ded, code_all), e["base"],
                                           _codes(e["base"], code_all), h, k_all)
                (es, eb, ed), (bs, bb, bd) = cmp.parts(W_all)
                lo_s, hi_s, _ = _pct(bs)
                lo_b, hi_b, _ = _pct(bb)
                lo_d, hi_d, _ = _pct(bd)
                erow.append({"variant": e["name"], "horizon": h, "signals": cmp.n,
                             "edge_signal": es, "edge_signal_lo": lo_s,
                             "edge_signal_hi": hi_s, "edge_base": eb, "edge_base_lo": lo_b,
                             "edge_base_hi": hi_b, "difference": ed, "difference_lo": lo_d,
                             "difference_hi": hi_d})
        sheets["Edge ratio"] = pd.DataFrame(erow)
    if st.stability:
        srow = []
        reg = regime or {}
        for e in entries:
            if is_own_base(e) or not len(e["sig"]):
                continue
            ded = e["sig"][e["sig"]["counted"].astype(bool)]
            dc, bc = _codes(ded, code_all), _codes(e["base"], code_all)
            years = pd.Series([d.year for d in ded["date"]], index=ded.index)
            quarters = pd.Series([f"{d.year}Q{(d.month - 1) // 3 + 1}" for d in ded["date"]],
                                 index=ded.index)
            regimes = pd.Series([reg.get(d, "n/a") for d in ded["date"]], index=ded.index)
            for m in st.primary:
                kind = metric_kind(m)
                ref_cache: dict = {}
                q_pos = q_n = 0
                for by, labels in (("year", years), ("regime", regimes),
                                   ("quarter", quarters)):
                    for g in sorted(labels.unique()):
                        mask = (labels == g).to_numpy()
                        cmp = _comparison(kind, m, ded[mask], dc[mask], e["base"], bc,
                                          k_all, ref_cache, m)
                        if not cmp.n:
                            continue
                        res = evaluate(cmp, kind, W_all, trim=st.trim, test_on=st.test_on,
                                       hl=False)
                        lo, hi, _ = _pct(res["_boots"])
                        if by == "quarter":
                            q_n += 1
                            q_pos += int(np.isfinite(res["theta"]) and res["theta"] > 0)
                            continue
                        srow.append({"variant": e["name"], "metric": m, "by": by,
                                     "group": str(g), "signals": res["signals"],
                                     "effect": res["theta"], "effect_lo": lo,
                                     "effect_hi": hi, "tested": res["tested"]})
                srow.append({"variant": e["name"], "metric": m, "by": "quarters positive",
                             "group": f"{q_pos} of {q_n}", "signals": int(len(ded)),
                             "effect": (q_pos / q_n) if q_n else np.nan, "effect_lo": np.nan,
                             "effect_hi": np.nan, "tested": ""})
        sheets["Stability"] = pd.DataFrame(srow)

    md = scorecard_markdown(scorecard, st=st, periods=info_periods, sheets=sheets,
                            ledger_path=lpath)
    info = {"settings": {"primary": st.primary, "alpha": st.alpha, "trim": st.trim,
                         "test_on": st.test_on, "block": st.block_setting,
                         "block_dates": st.block, "reps": st.reps, "mde": st.mde,
                         "ledger": str(lpath) if lpath else False, "holdout": st.holdout,
                         "placebo_seeds": st.placebo_seeds, "edge_ratio": st.edge_ratio,
                         "stability": st.stability, "rank_ic": st.rank_ic},
            "periods": info_periods}
    return StatsResult(scorecard=scorecard, sheets=sheets, markdown=md, info=info,
                       ledger=ledger, ledger_path=lpath)


def write_ledger(res: StatsResult, atomic_text) -> Optional[Path]:
    if res.ledger is None or res.ledger_path is None:
        return None
    res.ledger_path.parent.mkdir(parents=True, exist_ok=True)
    atomic_text(res.ledger_path, json.dumps(res.ledger, indent=1, default=str))
    return res.ledger_path


def _verdict(r) -> str:
    """Significant (both corrections), and which way."""
    h, w = bool(r.get("holm_pass")), bool(r.get("rw_pass"))
    way = "higher" if (r.get("theta") or 0) > 0 else "lower"
    if h and w:
        return f"significant: {way}"
    if w:
        return f"Romano–Wolf only: {way}"
    if h:
        return f"Holm only: {way}"
    return "—"


def _side(r) -> str:
    kind = r["kind"]
    if kind == "rate":
        x, lo, hi = r.get("rel_rate"), r.get("rel_rate_lo"), r.get("rel_rate_hi")
        if x is None or not np.isfinite(x):
            return "N/A"
        ci = (f" [{lo:.2f}, {hi:.2f}]" if lo is not None and np.isfinite(lo)
              and np.isfinite(hi) else "")
        return f"{x:.2f}×{ci}"
    if kind == "return":
        x, lo, hi = r.get("pos"), r.get("pos_lo"), r.get("pos_hi")
        if x is None or not np.isfinite(x):
            return "N/A"
        ci = (f" [{lo * 100:.0f}, {hi * 100:.0f}]" if lo is not None and np.isfinite(lo)
              and np.isfinite(hi) else "")
        return f"{x * 100:.1f}%{ci}"
    x = r.get("edge_signal")
    return "N/A" if x is None or not np.isfinite(x) else f"{x:.2f} vs {r.get('edge_base'):.2f}"


def scorecard_markdown(sc: pd.DataFrame, *, st: StatsSettings, periods: list, sheets: dict,
                       ledger_path) -> list:
    L = ["## Scorecard", ""]
    if sc is None or not len(sc):
        L += ["No tests: every variant is its own baseline and none is ranked by its own "
              "Score.", ""]
        return L
    L += [f"Primary metrics: {', '.join(st.primary)}. Each variant's counted signals are "
          f"compared with its base on the same dates; a variant ranked by its own Score "
          f"also gets Q1 - Q5. Continuous outcomes are tested on the "
          f"{'trimmed mean (' + format(st.trim * 100, 'g') + '% each tail)' if st.test_on == 'trimmed' else 'mean'}"
          f", rates on the rate difference. Level {st.alpha:g}.", ""]
    for p in periods:
        sub = sc[sc["period"] == p["period"]]
        if not len(sub):
            continue
        if len(periods) > 1:
            L += [f"### {p['period'].capitalize()} ({p['first']} .. {p['last']}, "
                  f"{p['dates']} dates)", ""]
        L += [f"Tests in this run: {p['m_run']}; counted for Holm, with the ledger's "
              f"earlier tests on overlapping dates: {p['m_ledger']}.", ""]
        hdr = ["Variant", "Test", "Metric", "Signals (dates)", "Effect [95%]",
               "Trimmed [95%]", "Chance beats base / ratio [95%]", "Median shift", "p",
               "Holm p", "RW p", "Smallest detectable", "Result"]
        L += ["| " + " | ".join(hdr) + " |", "|" + "|".join("---" for _ in hdr) + "|"]
        for _i, r in sub.iterrows():
            kind = r["kind"]
            trimmed = (fmt_effect(r.get("trimmed"), kind)
                       + fmt_ci(r.get("trimmed_lo"), r.get("trimmed_hi"), kind)
                       if kind == "return" else "")
            shift = fmt_effect(r.get("median_shift"), kind) if kind == "return" else ""
            cells = [r["variant"], r["test"], r["metric_label"],
                     f"{int(r['signals'])} ({int(r['dates'] or 0)})",
                     fmt_effect(r["effect"], kind) + fmt_ci(r["effect_lo"], r["effect_hi"], kind),
                     trimmed, _side(r), shift, fmt_p(r["p"]), fmt_p(r.get("p_holm")),
                     fmt_p(r.get("p_rw")),
                     fmt_effect(r.get("mde"), kind).lstrip("+") if st.mde else "",
                     _verdict(r)]
            L.append("| " + " | ".join(str(c) for c in cells) + " |")
        L.append("")
    L += ["How to read it:", "",
          "- **Effect** is the signals' average minus their base's on the same dates "
          "(percentage points of return, or points of rate). **Trimmed** drops the top and "
          "bottom 5% of both before averaging, so a few squeezes cannot carry it.",
          "- **Chance beats base** is the chance a signal beat a random base stock on the "
          "same date (50% = no edge); **ratio** is how many times as often a rate happened. "
          "**Median shift** is the typical difference (Hodges–Lehmann).",
          "- **Holm p** corrects for every test in this run plus every earlier test in the "
          "ledger on overlapping dates; **RW p** (Romano–Wolf) corrects for this run's "
          "tests and allows for tests that move together. A result is **significant** when "
          f"both are below {st.alpha:g}; higher or lower says which way it went (a "
          "significant *lower* new-high rate is a real difference, not a good result).",
          "- **Smallest detectable** is the smallest true effect this many signals would "
          "detect 80% of the time at the corrected level: an effect smaller than it can "
          "neither pass nor be ruled out.",
          "- Intervals resample blocks of consecutive dates (about "
          f"{st.block} dates long), because outcome windows overlap from date to date."]
    if ledger_path:
        L.append(f"- The ledger is `{Path(ledger_path).name}` beside the output folder. "
                 "Delete it only to start a fresh family of tests on new data.")
    L.append("")
    if "Placebo band" in sheets and len(sheets["Placebo band"]):
        L += ["## Placebo band (Q1 - Q5 under random re-rankings)", "",
              "| Variant | Metric | Observed | 95% of random rankings | Percentile | "
              "Permutation p |", "|---|---|---|---|---|---|"]
        for _i, r in sheets["Placebo band"].iterrows():
            kind = metric_kind(r["metric"])
            L.append(f"| {r['variant']} | {r['metric']} | {fmt_effect(r['observed'], kind)} | "
                     f"{fmt_effect(r['band_lo'], kind)} .. {fmt_effect(r['band_hi'], kind)} | "
                     f"{r['percentile']:.0f} | {fmt_p(r['perm_p'])} |")
        L.append("")
    if "Rank IC" in sheets and len(sheets["Rank IC"]):
        L += ["## Rank IC (does a better rank mean a better outcome?)", "",
              "| Variant | Metric | Mean IC [95%] | Dates | Dates positive |",
              "|---|---|---|---|---|"]
        for _i, r in sheets["Rank IC"].iterrows():
            ci = (f" [{r['ic_lo']:+.3f}, {r['ic_hi']:+.3f}]"
                  if np.isfinite(r["ic_lo"]) else "")
            L.append(f"| {r['variant']} | {r['metric']} | {r['mean_ic']:+.3f}{ci} | "
                     f"{r['dates']} | {r['share_positive'] * 100:.0f}% |")
        L.append("")
    if "Edge ratio" in sheets and len(sheets["Edge ratio"]):
        L += ["## Edge ratio (run-up ÷ drawdown, in ATRs)", "",
              "| Variant | Horizon | Signals | Signals' ratio | Base's ratio | "
              "Difference [95%] |", "|---|---|---|---|---|---|"]
        for _i, r in sheets["Edge ratio"].iterrows():
            L.append(f"| {r['variant']} | {r['horizon']}d | {r['signals']} | "
                     f"{r['edge_signal']:.2f} | {r['edge_base']:.2f} | "
                     f"{fmt_effect(r['difference'], 'edge')}"
                     f"{fmt_ci(r['difference_lo'], r['difference_hi'], 'edge')} |")
        L.append("")
    if "Stability" in sheets and len(sheets["Stability"]):
        L += ["## Stability (the tested effect by year and market regime)", "",
              "| Variant | Metric | By | Group | Signals | Effect [95%] |",
              "|---|---|---|---|---|---|"]
        for _i, r in sheets["Stability"].iterrows():
            kind = metric_kind(r["metric"])
            if r["by"] == "quarters positive":
                eff = r["group"]
                L.append(f"| {r['variant']} | {r['metric']} | quarters with a positive "
                         f"effect | {eff} | {r['signals']} | |")
                continue
            L.append(f"| {r['variant']} | {r['metric']} | {r['by']} | {r['group']} | "
                     f"{r['signals']} | {fmt_effect(r['effect'], kind)}"
                     f"{fmt_ci(r['effect_lo'], r['effect_hi'], kind)} |")
        L += ["", "Regime: the benchmark's close above or below its 200-session average on "
                  "the as-of date.", ""]
    return L
