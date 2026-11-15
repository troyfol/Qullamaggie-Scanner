"""The cross-source disagreement report (report-only; run on every canonical save).

Part of the `earnings_history` package (split from one module in v9.0.0;
every name is still importable as `earnings_history.<name>`).
"""
from __future__ import annotations

import logging
from pathlib import Path
from typing import Optional

import pandas as pd

from .. import config

from .schema import _SOURCE_PRIORITY, _SOURCE_PRIORITY_FALLBACK

log = logging.getLogger("scanner.earnings_history")


# ──────────────────────────────────────────────────────────────────────
# Cross-source EPS disagreement flagging (F4 — report-only)
# ──────────────────────────────────────────────────────────────────────

# Column order of the find_cross_source_disagreements result / the CSV.
DISAGREEMENT_COLUMNS: list[str] = [
    "ticker", "period_ending", "source_a", "source_b",
    "eps_a", "eps_b", "surprise_a", "surprise_b",
    "delta_eps", "delta_surprise_pp", "rel_eps", "structure",
]


def _disagreements_csv_path() -> Path:
    """scanner_data/earnings_disagreements.csv — resolved at call time
    (mirrors the migration-flag path helpers) so test fixtures that
    monkeypatch ``config.DATA_DIR`` redirect the report file too."""
    return config.DATA_DIR / config.EARNINGS_DISAGREEMENTS_CSV_NAME


def _structure_scores(sub: pd.DataFrame) -> dict:
    """``{ticker: lag-1 autocorrelation of log(|eps_a| / |eps_b|)}``.

    The one statistic that separates "the two sources are on different bases"
    from "the two sources are noisy about the same number", and it needs no
    external data and no threshold on magnitude:

      * noise is independent per quarter        -> acf1 ~ 0
      * a basis difference is the SAME multiplier every quarter -> acf1 -> 1

    Measured on the live store 2026-09-19 across 37 tickers with >=6
    overlapping quarters: **median acf1 +0.010**, and 27 of 37 below 0.2. The
    disagreements are overwhelmingly noise. Five tickers scored above 0.5
    (SKM .78, RDY .72, CLGN .63, UPXI .61, SID .56) and those are worth a
    human look — though note the split hypothesis fails even for them: price
    does not step at the changepoint, and the recorded ex-dates do not match.

    Computed over EVERY overlapping slot for the ticker, not just the flagged
    ones — scoring the flagged subset would be measuring a selected sample.
    NaN when the ticker has fewer than
    ``config.DISAGREEMENT_STRUCTURE_MIN_QUARTERS`` overlapping quarters.
    """
    import numpy as _np
    need = config.DISAGREEMENT_STRUCTURE_MIN_QUARTERS
    out: dict = {}
    if sub.empty:
        return out
    usable = sub.loc[
        sub["eps_a"].notna() & sub["eps_b"].notna()
        & (sub["eps_a"] != 0) & (sub["eps_b"] != 0)
    ]
    for ticker, grp in usable.groupby("ticker", sort=False):
        if len(grp) < need:
            continue
        g = grp.sort_values("period_ending", kind="stable")
        lr = _np.log(g["eps_a"].abs().to_numpy() / g["eps_b"].abs().to_numpy())
        lr = lr[_np.isfinite(lr)]
        if len(lr) < need:
            continue
        # A CONSTANT ratio is the perfect basis signature, but it has no
        # variance, so the correlation would be computed from floating-point
        # rounding noise and could come out anywhere. Decide it explicitly
        # instead: a constant ratio materially different from 1 scores 1.0
        # (maximally structured); a constant ratio OF 1 is agreement, not
        # structure, and scores 0.0.
        if _np.ptp(lr) < 1e-9:
            out[ticker] = 1.0 if abs(float(_np.median(lr))) > 0.00995 else 0.0
            continue
        a, b = lr[:-1], lr[1:]
        if _np.std(a) == 0 or _np.std(b) == 0:
            out[ticker] = 0.0
            continue
        out[ticker] = float(_np.corrcoef(a, b)[0, 1])
    return out


def find_cross_source_disagreements(
    df: Optional[pd.DataFrame],
    eps_abs_tol: Optional[float] = None,
    surprise_pp_tol: Optional[float] = None,
    eps_rel_tol: Optional[float] = None,
) -> pd.DataFrame:
    """Report-only scan for (ticker, period_ending) slots where two
    sources materially disagree — the cases ``dedupe_history`` resolves
    silently by keeping the priority winner.

    A cross-source pair is flagged when BOTH rows have a non-null
    ``reported_eps`` and ``|Δeps| > eps_abs_tol`` (default
    ``config.EPS_DISAGREEMENT_ABS_TOL``), OR both have a non-null
    ``surprise_eps_pct`` and the values differ by more than
    ``surprise_pp_tol`` percentage points (default
    ``config.SURPRISE_DISAGREEMENT_PP_TOL``). Strict ``>`` on both axes,
    so a delta exactly at tolerance passes. Slots with rows from a
    single source are never flagged (same-source duplicates collapse to
    the most-recently-updated copy first, matching the dedup's
    same-source winner).

    Returns a frame with columns ``DISAGREEMENT_COLUMNS``. ``source_a``
    is the dedup-priority winner of the pair (the row ``dedupe_history``
    keeps) so each row reads "kept a / dropped b". ``delta_eps`` /
    ``delta_surprise_pp`` are absolute differences; NaN when either side
    is null (the pair was flagged on the other axis).

    Purely diagnostic: never mutates ``df`` and has NO effect on dedup
    outcomes. Vectorized via a self-merge on (ticker, period_ending)
    restricted to contested slots — no Python row loops, safe on the
    full ~138k-row parquet.
    """
    empty = pd.DataFrame(columns=DISAGREEMENT_COLUMNS)
    if df is None or df.empty:
        return empty
    if not {"ticker", "period_ending", "source"}.issubset(df.columns):
        return empty
    if eps_abs_tol is None:
        eps_abs_tol = config.EPS_DISAGREEMENT_ABS_TOL
    if surprise_pp_tol is None:
        surprise_pp_tol = config.SURPRISE_DISAGREEMENT_PP_TOL
    if eps_rel_tol is None:
        eps_rel_tol = config.EPS_DISAGREEMENT_REL_TOL

    def _num(col: str) -> pd.Series:
        if col in df.columns:
            return pd.to_numeric(df[col], errors="coerce")
        return pd.Series(float("nan"), index=df.index)

    sub = pd.DataFrame({
        "ticker": df["ticker"].astype(str),
        "period_ending": pd.to_datetime(df["period_ending"], errors="coerce"),
        "source": df["source"].astype(str).str.lower(),
        "eps": _num("reported_eps"),
        "surprise": _num("surprise_eps_pct"),
        "updated_at": (pd.to_datetime(df["updated_at"], errors="coerce")
                       if "updated_at" in df.columns
                       else pd.Series(pd.NaT, index=df.index)),
    })
    sub = sub.dropna(subset=["period_ending"])

    # One row per (ticker, period_ending, source) — most recently updated
    # copy wins, same as dedupe_history's within-source pick.
    sub = (
        sub.sort_values("updated_at", na_position="first", kind="stable")
           .drop_duplicates(subset=["ticker", "period_ending", "source"],
                            keep="last")
           .drop(columns="updated_at")
    )

    # Only slots holding ≥2 (distinct-source) rows can produce a pair —
    # pre-filtering keeps the self-merge near-free on an already-deduped
    # frame where virtually every slot is single-row.
    contested = sub.duplicated(subset=["ticker", "period_ending"], keep=False)
    sub = sub.loc[contested]
    if sub.empty:
        return empty

    # Self-merge → every ordered same-slot pair; keep each unordered
    # CROSS-source pair exactly once, with `a` = dedup-priority winner
    # (string-order tiebreak for sources outside _SOURCE_PRIORITY).
    # Same-source pairs (incl. self-pairs) fail both conditions.
    m = sub.merge(sub, on=["ticker", "period_ending"],
                  suffixes=("_a", "_b"), sort=False)
    prio_a = m["source_a"].map(_SOURCE_PRIORITY).fillna(_SOURCE_PRIORITY_FALLBACK)
    prio_b = m["source_b"].map(_SOURCE_PRIORITY).fillna(_SOURCE_PRIORITY_FALLBACK)
    m = m.loc[(prio_a < prio_b)
              | ((prio_a == prio_b) & (m["source_a"] < m["source_b"]))]
    if m.empty:
        return empty

    m = m.copy()
    m["delta_eps"] = (m["eps_a"] - m["eps_b"]).abs()
    m["delta_surprise_pp"] = (m["surprise_a"] - m["surprise_b"]).abs()
    # Relative difference against the LARGER magnitude, so the measure is
    # symmetric in a/b and cannot be inflated by a near-zero denominator.
    larger = pd.concat([m["eps_a"].abs(), m["eps_b"].abs()], axis=1).max(axis=1)
    m["rel_eps"] = m["delta_eps"] / larger.replace(0.0, float("nan"))
    # Both gates, not either: absolute alone flags rounding on a $3 EPS,
    # relative alone flags a penny difference on a $0.02 one.
    eps_bad = (m["eps_a"].notna() & m["eps_b"].notna()
               & (m["delta_eps"] > float(eps_abs_tol))
               & (m["rel_eps"] > float(eps_rel_tol)))
    sur_bad = (m["surprise_a"].notna() & m["surprise_b"].notna()
               & (m["delta_surprise_pp"] > float(surprise_pp_tol)))
    # Scored over every overlapping slot, before the gate narrows the frame.
    scores = _structure_scores(m)
    m["structure"] = m["ticker"].map(scores)
    out = m.loc[eps_bad | sur_bad, DISAGREEMENT_COLUMNS]
    if out.empty:
        return empty
    return (
        out.sort_values(["ticker", "period_ending", "source_a", "source_b"],
                        ascending=[True, False, True, True], kind="stable")
           .reset_index(drop=True)
    )


def _slot_key(tickers: pd.Series, periods: pd.Series) -> pd.Series:
    """``ticker|YYYY-MM-DD`` join key for one (ticker, period_ending) slot.

    The disagreement CSV round-trips through text, so a slot read back off
    disk carries a *string* period_ending while a freshly-scanned one carries
    a Timestamp. Both sides are normalised through this helper so the merge in
    ``report_cross_source_disagreements`` compares like with like — without it
    every prior row looks "not evaluated" and the report grows forever.
    """
    tk = tickers.astype(str).str.strip().str.upper()
    pe = pd.to_datetime(periods, errors="coerce").dt.strftime("%Y-%m-%d")
    return tk.str.cat(pe, sep="|", na_rep="")


def _comparable_slots(df: Optional[pd.DataFrame]) -> set[str]:
    """The ``(ticker, period_ending)`` slot keys carrying more than one
    SOURCE — the only slots ``find_cross_source_disagreements`` can evaluate,
    and therefore the only slots a given save is entitled to an opinion about.

    An empty set means the scan had nothing to compare, which is emphatically
    NOT the same as "compared everything and found it consistent". See
    ``report_cross_source_disagreements`` for why the difference matters.
    """
    if df is None or df.empty:
        return set()
    if not {"ticker", "period_ending", "source"}.issubset(df.columns):
        return set()
    pe = pd.to_datetime(df["period_ending"], errors="coerce")
    ok = pe.notna()
    if not ok.any():
        return set()
    key = pd.DataFrame({
        "slot": _slot_key(df.loc[ok, "ticker"], pe.loc[ok]),
        "source": df.loc[ok, "source"].astype(str).str.lower(),
    }).drop_duplicates()
    per_slot = key.groupby("slot", sort=False)["source"].size()
    return set(per_slot.loc[per_slot > 1].index.astype(str))


def _comparable_slot_count(df: Optional[pd.DataFrame]) -> int:
    """Count of ``_comparable_slots`` — kept as the narrow numeric form used
    in log lines and by the existing tests."""
    return len(_comparable_slots(df))


def _merge_disagreement_report(
    prior: Optional[pd.DataFrame],
    found: pd.DataFrame,
    evaluated_slots: set[str],
) -> pd.DataFrame:
    """Fold this save's findings into the standing report.

    A save only ever compared the slots in ``evaluated_slots`` (the ones its
    own frame carried on more than one source). Those slots it may speak for:
    whatever it found replaces whatever was on file. Every OTHER prior row is
    carried forward untouched, because this save had no view of it at all.

    That scoping is the whole fix. The previous version wrote the scan result
    over the entire file whenever the frame had *any* comparable slot, so in a
    concurrent smart refresh the source that finalized LAST — typically with a
    handful of freshly-fetched rows and nothing contested among them — spoke
    for the whole store and blanked the other source's findings.
    """
    cols = DISAGREEMENT_COLUMNS
    found = found if found is not None else pd.DataFrame(columns=cols)
    if prior is None or prior.empty:
        keep = pd.DataFrame(columns=cols)
    else:
        prior = prior.reindex(columns=cols)
        prior_slots = _slot_key(prior["ticker"], prior["period_ending"])
        # Drop only the rows this save actually re-examined; it has no
        # opinion on the rest and must not clear them.
        keep = prior.loc[~prior_slots.isin(evaluated_slots)]
    parts = [f for f in (keep, found.reindex(columns=cols))
             if f is not None and not f.empty]
    if not parts:
        return pd.DataFrame(columns=cols)
    out = pd.concat(parts, ignore_index=True)
    out = out.drop_duplicates(subset=["ticker", "period_ending",
                                      "source_a", "source_b"], keep="last")
    return out.sort_values(["ticker", "period_ending"],
                           kind="stable").reset_index(drop=True)


def _load_prior_disagreements() -> Optional[pd.DataFrame]:
    """The report already on disk, or None when absent/unreadable. A damaged
    file degrades to "no prior findings" rather than blocking the save."""
    path = _disagreements_csv_path()
    if not path.exists():
        return None
    try:
        return pd.read_csv(path)
    except (OSError, UnicodeDecodeError, ValueError, pd.errors.ParserError):
        log.debug("prior %s unreadable — treating as empty",
                  config.EARNINGS_DISAGREEMENTS_CSV_NAME)
        return None


def report_cross_source_disagreements(
    history_df: Optional[pd.DataFrame],
) -> pd.DataFrame:
    """Run the disagreement scan and persist the result to
    scanner_data/earnings_disagreements.csv. Logs loudly when any
    disagreement is found; silent when clean. Returns the persisted report.

    The report is a STANDING record merged across saves, not a snapshot of the
    last one — see ``_merge_disagreement_report``. Each canonical save speaks
    only for the slots its own frame could compare; everything else on file is
    carried forward.

    Why any of this exists: the scan runs on every canonical save, immediately
    BEFORE ``dedupe_history`` collapses each slot to one source — so the save
    that finds the disagreements is also the one that removes the evidence.

      * 2026-08-13: the next save's frame had ZERO comparable slots and
        overwrote the file with a bare header. 701 real findings lived two
        minutes. Fixed by refusing to write when nothing was comparable.
      * 2026-09-18: the smart refresh runs finviz + zacks CONCURRENTLY, so two
        sources finalize independently. Zacks wrote 221 findings at 21:23;
        finviz finalized at 21:26 on the already-deduped store plus its own 64
        fresh rows, which re-created a *few* comparable slots — enough to clear
        the "nothing comparable" guard — found none of them contested, and
        blanked the file. The count-based guard cannot catch this; only
        scoping the write to the slots actually evaluated can.

    A slot that WAS contested and is now clean still clears, because the save
    that re-examined it is entitled to say so. That keeps the self-clearing
    "previously reported, now resolved" behaviour the guard was protecting.
    """
    rep = find_cross_source_disagreements(history_df)
    slots = _comparable_slots(history_df)
    if not slots:
        log.debug(
            "cross-source disagreement scan skipped — no multi-source slots "
            "to compare; leaving %s as-is",
            config.EARNINGS_DISAGREEMENTS_CSV_NAME,
        )
        return rep
    merged = _merge_disagreement_report(_load_prior_disagreements(), rep, slots)
    config.atomic_write_csv(merged, _disagreements_csv_path(), index=False)
    # Gated on THIS pass's findings, not the standing total: the report now
    # accumulates across saves, so keying the warning off `merged` would
    # re-announce the same backlog on every canonical save forever. A pass
    # that contributed nothing stays silent even while the file holds rows.
    if len(rep):
        log.warning(
            "%d cross-source EPS disagreements on file (%d from this pass "
            "across %d comparable slot(s)) — see %s",
            len(merged), len(rep), len(slots),
            config.EARNINGS_DISAGREEMENTS_CSV_NAME,
        )
    return merged
