"""The lookup's per-ticker report (v8.0.1), Qt-free since v9.0.0 (Phase 8)
so a lookup run from a spec or the CLI reports exactly what the GUI's log
does. `gui.lookup` re-exports `report_lines` and `resolve_tickers`."""
from __future__ import annotations

from . import scanner as S
from .tickers import resolve_tickers  # noqa: F401 (re-exported)


def _names(symbols, limit: int = 40) -> str:
    symbols = list(symbols)
    more = len(symbols) - limit
    return ", ".join(symbols[:limit]) + (f" … +{more} more" if more > 0 else "")


def report_lines(*, display_only: bool, requested, period_order,
                 period_outcomes, view_split, notes=(),
                 intra_run_omit: bool = False) -> list:
    """The per-ticker report, one block per period.

    `requested` is `resolve_tickers` output. `view_split[label]` is
    ``(shown, hidden_by_you, hidden_by_view)`` — sets of passing tickers the
    table shows, that a row hide removes, and that a view toggle removes.
    """
    mode = "all filters display-only" if display_only else "filters as set"
    lines = [f"── Lookup report ({mode}) ──"]
    aliases = [f"{t} → {c}" for t, c in requested if c and c != t]
    if aliases:
        lines.append(f"  Matched as: {_names(aliases)}")
    missing = [t for t, c in requested if not c]
    if missing:
        lines.append(f"  Not in the OHLCV cache (skipped): {_names(missing)}"
                     f" — Data → Rebuild Tickers can fetch one.")
    for note in notes:
        lines.append(f"  Note: {note}")
    wanted = [c for _t, c in requested if c]
    claimed: dict = {}
    for label in period_order:
        outcomes = period_outcomes.get(label, {}) or {}
        shown, by_you, by_view = view_split.get(label, (set(), set(), set()))
        failed, other = [], {}
        earlier = []
        for sym in wanted:
            out = outcomes.get(sym)
            if out is None:
                if intra_run_omit and sym in claimed:
                    earlier.append(f"{sym} ({claimed[sym]})")
                else:
                    other.setdefault("not evaluated", []).append(sym)
            elif out.startswith(S.FAILED_PREFIX):
                failed.append(f"{sym} ({out[len(S.FAILED_PREFIX):]})")
            elif out.startswith(S.ERROR_PREFIX):
                other.setdefault("error", []).append(
                    f"{sym} ({out[len(S.ERROR_PREFIX):]})")
            elif out != S.OUTCOME_PASSED:
                other.setdefault(out, []).append(sym)
        shown_list = [s for s in wanted if s in shown]
        head = f"  [{label}] {len(shown_list)} of {len(wanted)} shown"
        lines.append(head + (f" — {_names(shown_list)}" if shown_list else ""))
        if failed:
            lines.append(f"      failed — {_names(failed)}")
        for what, syms in other.items():
            lines.append(f"      {what} — {_names(syms)}")
        if by_you:
            lines.append(f"      passed but hidden by you — "
                         f"{_names(s for s in wanted if s in by_you)}")
        if by_view:
            lines.append(f"      passed but hidden by a view toggle "
                         f"(Earnings Data / Dates / Color Match Only) — "
                         f"{_names(s for s in wanted if s in by_view)}")
        if earlier:
            lines.append(f"      already shown in an earlier period "
                         f"(Omit intra-run) — {_names(earlier)}")
        for sym, out in outcomes.items():
            if out == S.OUTCOME_PASSED:
                claimed.setdefault(sym, label)
    return lines
