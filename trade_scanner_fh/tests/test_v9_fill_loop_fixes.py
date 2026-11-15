"""v9.0.0 Phase 2c — fill-loop fixes found while moving the Zacks fill onto
`fill_framework.run_fill_loop` (Phase 2a). Each is a behaviour change, listed
in the phase report; each test fails on v8.2.0.

1. A deferred mid-run flush (unreadable store) no longer drops that batch:
   the shared loop emptied `pending` regardless, so finviz / finnhub lost it.
2. The raw layer is written even when the history write defers — before, a
   deferred FINAL flush lost the run's raw captures too.
3. Zacks: a block rewind on a RESUMED run retries the whole failure window
   (it counted back `consec` positions and landed short when the window held
   already-completed tickers, so the first failures were never retried).
4. Zacks: a deferred final flush no longer advances the checkpoint over rows
   that never reached disk.
"""
from __future__ import annotations

import json
import logging
import sys
import types
from datetime import datetime
from pathlib import Path

import pandas as pd
import pytest

_PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
if str(_PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT))

from trade_scanner_fh import config, fill_framework  # noqa: E402


# ── shared loop (finviz / finnhub shape) ──────────────────────────────────

class _Fill(types.SimpleNamespace):
    """A fill module stand-in: every hook run_fill_loop resolves through it."""


def _harness(defer_calls):
    """`defer_calls`: indexes (0-based) of `_flush_pending_to_disk` calls that
    defer (return False)."""
    written, raw, checkpoints, calls = [], [], [], [0]

    def fetch(sym, *, now):
        return types.SimpleNamespace(
            failure=None, is_empty=False,
            rows=[{"ticker": sym, "v": 1}],
            raw_records=[{"symbol": sym}])

    def flush(pending):
        n = calls[0]
        calls[0] += 1
        if n in defer_calls:
            return False
        for rows in pending.values():
            written.extend(r["ticker"] for r in rows)
        return True

    mod = _Fill(
        _fetch_one_ticker=fetch, _flush_pending_to_disk=flush,
        _save_checkpoint=lambda cp: checkpoints.append(sorted(cp.completed)),
        _load_checkpoint=lambda: None, _clear_checkpoint=lambda: None,
        _finalize_fill=lambda affected: None,
    )
    spec = fill_framework.FillSpec(
        module=mod, log=logging.getLogger("test.fill"), config_prefix="FINVIZ",
        fail_empty="empty", append_raw_rows=lambda rows, run_id: raw.extend(
            r["symbol"] for r in rows), raw_label="Test")
    return spec, written, raw, checkpoints


def test_a_deferred_mid_run_flush_keeps_its_batch():
    spec, written, raw, cps = _harness(defer_calls={0})
    fill_framework.run_fill_loop(spec, list("ABCDE"), set(), fetch_kwargs={},
                                 flush_every=2, label="t")
    assert sorted(set(written)) == list("ABCDE"), "A and B were dropped"
    # The checkpoint never ran ahead of the history.
    assert all(set(cp) <= set(written) for cp in cps)


def test_raw_is_written_even_when_every_history_write_defers():
    spec, written, raw, cps = _harness(defer_calls=set(range(100)))
    fill_framework.run_fill_loop(spec, list("ABC"), set(), fetch_kwargs={},
                                 flush_every=2, label="t")
    assert written == []
    assert sorted(set(raw)) == list("ABC")
    assert cps == [], "no checkpoint over rows that never reached disk"


# ── Zacks ─────────────────────────────────────────────────────────────────

def _zrow():
    return {"period_ending": pd.Timestamp("2025-12-01"),
            "report_date": pd.Timestamp("2026-01-29"), "report_time": "Close",
            "estimated_eps": 1.0, "reported_eps": 1.1, "surprise_eps": 0.1,
            "surprise_eps_pct": 10.0, "estimated_rev": None, "reported_rev": None,
            "surprise_rev": None, "surprise_rev_pct": None}


class _BlockingSession:
    """`blocked` symbols fail as Imperva blocks until the cookies refresh."""

    def __init__(self, blocked):
        self.blocked = set(blocked)
        self.refreshed = False
        self.seen: list[str] = []
        self.last_failure_kind = None

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def fetch(self, sym, years=5):
        self.seen.append(sym)
        if sym in self.blocked and not self.refreshed:
            self.last_failure_kind = "blocked"
            return None
        self.last_failure_kind = None
        return [_zrow()]


def test_a_resumed_block_retries_the_whole_failure_window(tmp_parquets, monkeypatch):
    from trade_scanner_fh import earnings_history as eh
    # A prior session completed B and D; A, C, E failed then and are retried
    # now — and Imperva blocks all three, with B and D skipped in between.
    config.ZACKS_BULK_CHECKPOINT.write_text(json.dumps({
        "run_id": "r1", "started_at": datetime.now().isoformat(timespec="seconds"),
        "completed": ["B", "D"]}), encoding="utf-8")
    sess = _BlockingSession({"A", "C", "E"})
    monkeypatch.setattr(eh, "ZacksSession", lambda *a, **k: sess)
    monkeypatch.setattr(eh.time, "sleep", lambda *_: None)

    def on_block(consec, session):
        session.refreshed = True
        return "continue"

    eh.bulk_fill_zacks(list("ABCDEF"), blacklist=set(), delay_sec=0,
                       consec_error_limit=3, on_block_callback=on_block,
                       resume_from_checkpoint=True)
    retried = sess.seen[sess.seen.index("E") + 1:]
    assert retried[:2] == ["A", "C"], f"window not fully retried: {sess.seen}"
    df = eh.load_earnings_history()
    assert {"A", "C", "E", "F"} <= set(df["ticker"])


def test_a_deferred_final_zacks_flush_does_not_advance_the_checkpoint(
        tmp_parquets, monkeypatch):
    from trade_scanner_fh import earnings_history as eh
    sess = _BlockingSession(set())
    monkeypatch.setattr(eh, "ZacksSession", lambda *a, **k: sess)
    monkeypatch.setattr(eh.time, "sleep", lambda *_: None)
    monkeypatch.setattr(eh, "_flush_pending_to_disk", lambda *a, **k: False)
    stop = [False]

    def progress(done, total):
        if done == total:
            stop[0] = True          # a stop keeps the checkpoint on disk
    eh.bulk_fill_zacks(list("ABC"), blacklist=set(), delay_sec=0,
                       progress_cb=progress, stop_flag=stop,
                       resume_from_checkpoint=False)
    cp = config.ZACKS_BULK_CHECKPOINT
    completed = json.loads(cp.read_text())["completed"] if cp.exists() else []
    assert completed == [], f"checkpoint claims unwritten tickers: {completed}"
