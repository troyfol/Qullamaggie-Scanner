"""v9.0.0 Phase 2c — README open issue 4: finviz's top-level `earningsDate`
becomes the finviz next-date fallback when `earningsData` has no forward row.

The page shapes here are synthetic (made-up ticker, no personal data), built
on the layout the Phase 0 probe recorded: the route-init-data object opens
with `{"earningsDate": ..., "earningsData": [...]`.
"""
from __future__ import annotations

import json
import sys
import types
from datetime import datetime
from pathlib import Path

import pandas as pd
import pytest

_PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
if str(_PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT))

from trade_scanner_fh import finviz_client, finviz_fill  # noqa: E402

NOW = datetime(2026, 11, 14, 12, 0)
PAST_ROWS = [
    {"fiscalPeriod": "2026Q2", "fiscalEndDate": "2026-06-30",
     "earningsDate": "2026-08-12T08:30:00", "epsActual": 0.12, "epsEstimate": 0.10,
     "salesActual": 10.0, "salesEstimate": 9.5},
    {"fiscalPeriod": "2025Q4", "fiscalEndDate": "2025-12-31",
     "earningsDate": "2026-02-20T08:30:00", "epsActual": 0.08, "epsEstimate": 0.09,
     "salesActual": 9.0, "salesEstimate": 9.1},
]


def _page(top_date, rows, *, marker=True, top_first=True):
    obj = ({"earningsDate": top_date, "earningsData": rows} if top_first
           else {"earningsData": rows, "earningsDate": top_date})
    tag = 'id="route-init-data" type="application/json"' if marker else 'type="application/json"'
    return f'<html><body><script {tag}>{json.dumps(obj)}</script></body></html>'


# ── the extractor ─────────────────────────────────────────────────────────

def test_extracts_the_route_objects_own_earnings_date():
    assert finviz_client._extract_top_level_earnings_date(
        _page("2026-12-03T16:30:00", PAST_ROWS)) == "2026-12-03T16:30:00"


def test_an_entrys_earnings_date_is_never_taken_for_the_top_level_one():
    """Key moved after the array: the only earningsDate before it would be an
    entry's — none here — so no date, rather than a wrong one."""
    assert finviz_client._extract_top_level_earnings_date(
        _page("2026-12-03T16:30:00", PAST_ROWS, top_first=False)) is None


def test_no_route_block_no_date():
    assert finviz_client._extract_top_level_earnings_date(
        _page("2026-12-03T16:30:00", PAST_ROWS, marker=False)) is None


@pytest.mark.parametrize("value", [None, "", "   "])
def test_null_or_blank_is_no_date(value):
    assert finviz_client._extract_top_level_earnings_date(_page(value, PAST_ROWS)) is None


# ── the fill's fallback ───────────────────────────────────────────────────

def _fetch(monkeypatch, page_html):
    """Run the REAL fetch + fill path on a canned page."""
    monkeypatch.setattr(finviz_client, "_last_earnings_date", None)
    monkeypatch.setattr(finviz_client._limiter, "acquire", lambda: None)
    monkeypatch.setattr(finviz_client.creq, "get", lambda *a, **k: types.SimpleNamespace(
        status_code=200, text=page_html))
    return finviz_fill._fetch_one_ticker(
        "ZZTEST", cutoff=pd.Timestamp("2015-01-01"), now=NOW)


def test_past_only_rows_take_a_future_top_level_date(monkeypatch):
    """The MOB class: covered, reporting, but no forward row."""
    res = _fetch(monkeypatch, _page("2026-12-03T16:30:00", PAST_ROWS))
    assert res.failure is None and res.rows
    assert res.next_date == pd.Timestamp("2026-12-03")


def test_a_past_top_level_date_is_not_a_next_date(monkeypatch):
    """With nothing scheduled, finviz puts the MOST RECENT report there."""
    res = _fetch(monkeypatch, _page("2026-08-12T08:30:00", PAST_ROWS))
    assert res.next_date is None


def test_today_is_not_the_future(monkeypatch):
    res = _fetch(monkeypatch, _page("2026-11-14T16:30:00", PAST_ROWS))
    assert res.next_date is None


def test_a_forward_row_still_wins(monkeypatch):
    forward = PAST_ROWS + [{"fiscalPeriod": "2026Q3", "fiscalEndDate": "2026-09-30",
                            "earningsDate": "2026-11-20T08:30:00", "epsActual": None,
                            "epsEstimate": 0.11}]
    res = _fetch(monkeypatch, _page("2026-12-31T08:30:00", forward))
    assert res.next_date == pd.Timestamp("2026-11-20")


def test_each_fetch_resets_the_side_channel(monkeypatch):
    """A page without the key must not inherit the previous page's date."""
    _fetch(monkeypatch, _page("2026-12-03T16:30:00", PAST_ROWS))
    res = _fetch(monkeypatch, _page(None, PAST_ROWS))
    assert finviz_client.last_earnings_date() is None
    assert res.next_date is None
