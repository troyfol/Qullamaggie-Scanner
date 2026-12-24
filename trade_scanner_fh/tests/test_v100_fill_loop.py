"""10.0.0 (BUG-9.7.2-12): the per-ticker loop every earnings source runs on.
Cancel works during a pause, a lost connection is waited out, a one-off failure
gets a second try, and a bulk run that was blocked keeps its place."""
from __future__ import annotations

import pytest

from trade_scanner_fh import config, fill_framework as FF, finviz_client as FC, finviz_fill as F, net


class Source:
    """Finviz with a script: `answers[ticker]` is a list of outcomes, used up
    one per request; None = fine."""

    def __init__(self, monkeypatch, answers=None, default=None):
        self.answers = {k: list(v) for k, v in (answers or {}).items()}
        self.default, self.asked = default, []
        monkeypatch.setattr(F, "_fetch_one_ticker", self.fetch)
        monkeypatch.setattr(F, "_flush_pending_to_disk", lambda pending, **k: True)
        monkeypatch.setattr(F, "_finalize_fill", lambda t: None)
        monkeypatch.setattr(FF.time, "sleep", self.sleep)
        self.slept, self.on_sleep = 0.0, None

    def sleep(self, s):
        self.slept += s
        if self.on_sleep:
            self.on_sleep(self.slept)

    def fetch(self, sym, **k):
        self.asked.append(sym)
        left = self.answers.get(sym)
        kind = left.pop(0) if left else self.default
        if callable(kind):
            kind = kind()
        if kind is None:
            return F._FetchResult(rows=[{"ticker": sym}])
        return F._FetchResult(failure=kind, is_empty=kind == FC.FAIL_EMPTY)


@pytest.fixture
def src(tmp_parquets, monkeypatch):
    return lambda **k: Source(monkeypatch, **k)


T = [f"T{i}" for i in range(8)]


def test_one_off_failures_are_asked_again_before_they_are_reported(src):
    s = src(answers={"T1": [FC.FAIL_NETWORK], "T4": [FC.FAIL_SERVER, FC.FAIL_SERVER]})
    failed = []
    assert F.gap_fill_finviz(T, set(), failed_cb=lambda t, k: failed.append((t, k))) == (7, 1)
    assert s.asked == T + ["T1", "T4"]
    assert failed == [("T4", FC.FAIL_SERVER)], "reported once, for the one that stayed"


@pytest.mark.parametrize("kind", [FC.FAIL_PARSE, FC.FAIL_EMPTY])
def test_an_answer_is_not_asked_again(src, kind):
    s = src(answers={"T1": [kind]})
    F.gap_fill_finviz(T, set())
    assert s.asked == T


def test_a_lost_connection_is_waited_out_and_costs_nothing(src, monkeypatch):
    up = {"now": True}
    s = src(answers={"T3": [lambda: up.update(now=False) or FC.FAIL_NETWORK],
                     "T4": [FC.FAIL_NETWORK], "T5": [FC.FAIL_NETWORK]})
    monkeypatch.setattr(net, "online", lambda timeout=None: up["now"])

    def later(slept):
        if slept >= 90:
            up["now"] = True
    s.on_sleep = later
    blocks, failed = [], []
    out = F.gap_fill_finviz(T, set(), on_block_callback=lambda *a: blocks.append(a) or "stop",
                            failed_cb=lambda *a: failed.append(a))
    assert out == (8, 0) and not blocks and not failed
    assert s.asked == T[:6] + T[3:]                  # T3 to T5 again, then the rest
    assert 90 <= s.slept < 150, "no two-minute block pause on top"


def test_a_connection_that_stays_away_ends_the_run(src, monkeypatch):
    s = src(default=FC.FAIL_NETWORK)
    monkeypatch.setattr(net, "online", lambda timeout=None: False)
    monkeypatch.setattr(net, "wait_online", lambda **k: False)
    F.bulk_fill_finviz(T, set())
    assert len(s.asked) == config.FILL_NET_CHECK_AFTER


def test_cancel_during_a_block_pause_is_honoured_within_a_second(src):
    s = src(default=FC.FAIL_BLOCKED)
    stop = [False]

    def cancel(slept):
        if slept >= 5:
            stop[0] = True
    s.on_sleep = cancel
    F.gap_fill_finviz(T, set(), stop_flag=stop)
    assert s.slept <= 5 + config.STOP_CHECK_SEC and len(s.asked) == config.FINVIZ_CONSEC_BLOCK_LIMIT


def test_a_blocked_bulk_run_keeps_its_place(src):
    s = src(answers={t: [FC.FAIL_BLOCKED] * 50 for t in T[4:]})
    F.bulk_fill_finviz(T, set(), on_block_callback=lambda *a: "stop")
    assert F._load_checkpoint().completed == T[:4]
    s.answers.clear()
    s.asked.clear()
    assert F.bulk_fill_finviz(T, set()) == (4, 0)
    assert s.asked == T[4:]
    assert F._load_checkpoint() is None, "finished: the next one starts fresh"


def test_a_short_fill_leaves_the_bulk_runs_place_alone(src):
    s = src()
    F._save_checkpoint(FF.Checkpoint("run", FF.datetime.now().isoformat(), ["A", "B"]))
    F.gap_fill_finviz(T, set())
    assert F._load_checkpoint().completed == ["A", "B"] and s.asked == T


def test_a_404_without_its_text_is_no_block_and_no_answer(src):
    s = src(default=FC.FAIL_UNCLEAR)
    empties, failed = [], []
    F.gap_fill_finviz(T, set(), on_empty_identified=empties.append,
                      failed_cb=lambda t, k: failed.append(k))
    assert s.asked == T + T and s.slept == 0 and not empties
    assert failed == [FC.FAIL_UNCLEAR] * 8


@pytest.mark.parametrize("body, kind, gone", [
    ('<b>Ticker <b>"ZZZ"</b> not found.</b>', FC.FAIL_EMPTY, True),
    ("<html>nginx</html>", FC.FAIL_UNCLEAR, False)])
def test_only_finvizs_own_words_mean_not_covered(monkeypatch, body, kind, gone):
    class R:
        status_code, text = 404, body
    monkeypatch.setattr(FC.creq, "get", lambda *a, **k: R())
    monkeypatch.setattr(FC._limiter, "acquire", lambda: None)
    assert FC.fetch_earnings("ZZZ") is None
    assert (FC.last_failure_kind(), FC.last_not_found()) == (kind, gone)
    r = F._fetch_one_ticker("ZZZ", cutoff=None, now=None)
    assert (r.is_empty, r.not_found) == (gone, gone)
