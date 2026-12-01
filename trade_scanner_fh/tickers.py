"""Ticker text: normalising, parsing typed lists, matching the store.

Qt-free (v9.0.0, Phase 8) so the headless run spec and CLI share the exact
rules the GUI's ticker boxes use. `gui.blacklists`, `gui.ticker_input` and
`gui.lookup` re-export these names, so every existing caller is unchanged.
"""
from __future__ import annotations

import re
from typing import Iterable

# A parenthesised qualifier anywhere in the text: finviz's (HB) and the like.
_QUALIFIER = re.compile(r"\([^()]*\)")
# Commas, semicolons and any whitespace — a TradeStation column is one
# symbol per line, typed lists use commas, pasted ones use all of them.
_SPLIT = re.compile(r"[,;\s]+")

# Dialog wording, shared so every ticker box describes the same rules.
# INPUT_PROMPT heads the Manual Input STW and Lookup boxes; FORMAT_NOTE goes
# inside the editors' existing explanations.
INPUT_PROMPT = ("Enter tickers — comma-separated or one per line (a "
                "TradeStation column pastes as-is). Finviz tags such as (HB) "
                "are ignored.")
FORMAT_NOTE = ("comma-separated or one per line; finviz tags such as (HB) "
               "are ignored")


def normalize_ticker(t: str) -> str:
    """Normalize Unicode minus/dash variants to ASCII hyphen."""
    return (t.strip().upper()
            .replace("−", "-")   # minus sign
            .replace("–", "-")   # en dash
            .replace("—", "-"))  # em dash


def strip_qualifiers(text: str) -> str:
    """``text`` with every ``(...)`` group removed. A group becomes a space,
    so ``AGL(HB)APPS`` still separates into two symbols."""
    return _QUALIFIER.sub(" ", text or "")


def parse_ticker_list(text: str) -> list:
    """Tickers from free text, in order, without duplicates.

    Accepts commas, semicolons, newlines (a TradeStation column), tabs and
    spaces as separators, drops parenthesised qualifiers such as finviz's
    ``(HB)``, upper-cases, folds Unicode dashes to ``-`` and drops a
    leading ``$``. A stray unmatched parenthesis ends the symbol, so a
    truncated ``AGL(HB`` still yields ``AGL``."""
    out, seen = [], set()
    for tok in _SPLIT.split(strip_qualifiers(text)):
        t = normalize_ticker(tok.split("(", 1)[0].replace(")", "")).lstrip("$")
        if t and t not in seen:
            seen.add(t)
            out.append(t)
    return out


def resolve_tickers(tickers: Iterable[str], cached) -> list:
    """``[(typed, cached_symbol_or_None)]``. The store names share classes
    with a dash (``BRK-B``), so ``BRK.B`` and ``BRK/B`` resolve to it."""
    cached = set(cached)
    out = []
    for t in tickers:
        hit = next((c for c in (t, t.replace(".", "-"), t.replace("/", "-"))
                    if c in cached), None)
        out.append((t, hit))
    return out
