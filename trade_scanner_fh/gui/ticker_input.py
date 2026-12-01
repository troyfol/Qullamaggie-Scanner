"""
Ticker-list parsing for every dialog that takes typed or pasted tickers
(v8.0.2).

Before this, each dialog split its text its own way: some on commas only,
some on commas and newlines, Lookup on commas, newlines, spaces and
semicolons. Two consequences:

  * A TradeStation column (one symbol per line) pasted into the OHLCV
    Blacklist or Greylist editor became ONE entry with newlines inside it —
    nothing was actually blacklisted, and the newline broke the one-line
    shape of blacklist.txt / greylist.txt.
  * A finviz screener list carries qualifiers in parentheses — ``AGL(HB)``
    is AGL, hard to borrow — and every dialog kept the tag as part of the
    symbol.

Every list dialog now goes through `parse_ticker_list`; the single-ticker
Spot Fill prompts use `strip_qualifiers`. Symbols themselves are left
alone apart from case and dashes: live universe symbols carry ``$`` and
``^`` inside them (``ABR$D``, ``AIIA^``), so only a LEADING ``$`` (the
``$AAPL`` cashtag form) is dropped. On 2026-10-02 no universe, cache or
skip-list symbol contained a parenthesis or whitespace, so re-saving an
existing list through this parser cannot change it.

No Qt imports — the module stays importable headless.
"""

from __future__ import annotations

# v9.0.0 (Phase 8): the parser moved to `trade_scanner_fh.tickers` so the
# headless run spec / CLI use the same rules without importing the gui
# package (whose __init__ pulls in Qt). Re-exported: identity is preserved.
from ..tickers import (  # noqa: F401
    FORMAT_NOTE, INPUT_PROMPT, _QUALIFIER, _SPLIT, normalize_ticker,
    parse_ticker_list, strip_qualifiers,
)
