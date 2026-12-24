"""10.0.0: one weekly finviz sweep for the attributes, the estimate revisions
and new quarters (BUG-9.7.2-08), that survives a lost connection and is only
done when it is (BUG-9.7.2-09)."""
from __future__ import annotations

from datetime import datetime, timedelta

import pandas as pd
import pytest

from trade_scanner_fh import config, earnings_cache as ec, earnings_history as eh
from trade_scanner_fh import fill_framework, finviz_fill, finviz_snapshot as FS
from trade_scanner_fh import finviz_snapshot_fill as FF, net, refresh_state as RS
from trade_scanner_fh import revisions_store, sector_industry as SI

NOW = pd.Timestamp.today().normalize()


def _month(back):
    return (NOW - pd.DateOffset(months=back)).replace(day=1)


def _row(t, back=2, eps=1.0, rev=100.0):
    p = _month(back)
    return {"ticker": t, "period_ending": p, "report_date": p + pd.Timedelta(days=40),
            "report_time": "Open", "estimated_eps": 0.9, "reported_eps": eps, "surprise_eps": 0.1,
            "surprise_eps_pct": 11.0, "estimated_rev": 99.0, "reported_rev": rev,
            "surprise_rev": 1.0, "surprise_rev_pct": 1.0, "source": "finviz",
            "updated_at": NOW, "report_date_proxy": False}


class Finviz:
    """`pages[ticker]`: a list of Pages / statuses, one per request (the last
    one repeats); default a page with an attribute row and no quarters."""

    def __init__(self, monkeypatch, pages=None):
        self.pages = {k: list(v) if isinstance(v, list) else [v] for k, v in (pages or {}).items()}
        self.asked, self.slept, self.on_sleep = [], 0.0, None
        monkeypatch.setattr(FF, "fetch_page", self.fetch)
        monkeypatch.setattr(fill_framework.time, "sleep", self.sleep)

    def sleep(self, s):
        self.slept += s
        if self.on_sleep:
            self.on_sleep(self.slept)

    def fetch(self, sym, **k):
        self.asked.append(sym)
        left = self.pages.get(sym) or [FF.OK]
        page = left.pop(0) if len(left) > 1 else left[0]
        page = page() if callable(page) else page
        page = FF.Page(page) if isinstance(page, str) else page
        if page.status == FF.OK:
            FS.queue_row({"symbol": sym, "pe": 1.0, "fetched_at": pd.Timestamp.now(tz="UTC")})
        return page


@pytest.fixture
def fv(tmp_parquets, tmp_path, monkeypatch):
    monkeypatch.setattr(config, "FINVIZ_SNAPSHOT_PARQUET", tmp_path / "fv.parquet")
    monkeypatch.setattr(config, "ESTIMATE_REVISIONS_DIR", tmp_path / "rev")
    FS._pending.clear()
    return lambda **pages: Finviz(monkeypatch, pages)


# ── What it takes from a page ──────────────────────────────────────────

def test_only_a_quarter_the_store_lacks_is_stored(fv):
    eh.save_earnings_history(pd.DataFrame([_row("OLD"), _row("NEW", 5)]))
    fv(OLD=FF.Page(FF.OK, [_row("OLD")], [{"symbol": "OLD"}]),
       NEW=FF.Page(FF.OK, [_row("NEW", 5), _row("NEW", 2, eps=2.5)], [{"symbol": "NEW"}]))
    seen = []
    s = FF.run_sweep(["OLD", "NEW"], no_quarters=set(), on_covered=seen.append)
    assert s["quarters"] == 1 and s["finished"] and seen == ["OLD", "NEW"]
    h = eh.load_earnings_history()
    assert sorted(h.loc[h.ticker == "NEW", "reported_eps"]) == [1.0, 2.5]
    d = ec.load_earnings_cache().set_index("ticker")
    assert d.loc["NEW", "last_earnings"] == _row("NEW")["report_date"], "the dates follow"


@pytest.mark.parametrize("change, news", [
    ({}, ""), ({"reported_eps": 1.004}, ""), ({"reported_eps": 1.2}, "restated EPS"),
    ({"reported_rev": 100.4}, ""), ({"reported_rev": 130.0}, "restated revenue"),
    ({"reported_eps": None}, "")])
def test_what_counts_as_news(fv, change, news):
    eh.save_earnings_history(pd.DataFrame([_row("X")]))
    got = FF.KnownQuarters.load().news("X", [{**_row("X"), **change}])
    assert got.startswith(news) and bool(got) is bool(news)


def test_another_sources_number_is_not_restated_by_finviz(fv):
    eh.save_earnings_history(pd.DataFrame([{**_row("X"), "source": "zacks"}]))
    assert FF.KnownQuarters.load().news("X", [_row("X", eps=9.0)]) == ""


def test_an_impossible_or_an_old_quarter_is_no_news(fv):
    k = FF.KnownQuarters.load()
    assert k.news("X", [{**_row("X"), "report_date": _month(3)}]) == ""
    assert k.news("X", [_row("X", 12 * config.FINVIZ_SWEEP_NEWS_YEARS + 3)]) == ""
    assert k.news("X", [_row("X")]).startswith("new quarter")


def test_funds_and_an_unreadable_store_keep_their_quarters_out(fv, monkeypatch):
    fv(SPY=FF.Page(FF.OK, [_row("SPY")]), X=FF.Page(FF.OK, [_row("X")]))
    assert FF.run_sweep(["SPY"], no_quarters={"SPY"})["quarters"] == 0
    assert FF.run_sweep(["X"])["quarters"] == 0, "not asked for"
    monkeypatch.setattr(eh, "load_earnings_history", lambda: None)
    monkeypatch.setattr(eh, "history_read_failed", lambda: True)
    assert FF.KnownQuarters.load() is None, "nothing can be called new"
    assert FF.run_sweep(["X"], no_quarters=set())["quarters"] == 0


def test_the_next_report_date_comes_along(fv):
    nxt = NOW + pd.Timedelta(days=30)
    fv(X=FF.Page(FF.OK, [_row("X")], next_date=nxt))
    FF.run_sweep(["X"], no_quarters=set())
    assert ec.load_earnings_cache().set_index("ticker").loc["X", "next_earnings"] == nxt


def test_a_page_without_revisions_marks_the_attempt(fv):
    fv(A=FF.OK, B=FF.NETWORK)
    FF.run_sweep(["A", "B", "C"], revisions_due={"A", "B"})
    assert set(revisions_store.last_fetch_times()) == {"A"}


def test_the_page_is_read_with_the_earnings_fills_own_code(fv, monkeypatch):
    from trade_scanner_fh import finviz_client as FC
    monkeypatch.undo()
    for kind, gone, snap, status, bad in (
            (None, False, {"pe": 1}, FF.OK, False), (FC.FAIL_EMPTY, False, {"pe": 1}, FF.OK, False),
            (FC.FAIL_EMPTY, True, None, FF.NOT_FOUND, False), (FC.FAIL_PARSE, False, {"pe": 1}, FF.OK, True),
            (FC.FAIL_PARSE, False, None, FF.EMPTY, True), (FC.FAIL_BLOCKED, False, None, FF.BLOCKED, False),
            (FC.FAIL_SERVER, False, None, FF.BLOCKED, False), (FC.FAIL_UNCLEAR, False, None, FF.NETWORK, False),
            (FC.FAIL_NETWORK, False, None, FF.NETWORK, False)):
        r = finviz_fill._FetchResult(failure=kind, is_empty=kind == FC.FAIL_EMPTY, not_found=gone,
                                     snapshot=snap)
        with pytest.MonkeyPatch.context() as m:
            m.setattr(finviz_fill, "_fetch_one_ticker", lambda *a, **k: r)
            page = FF.fetch_page("X")
        assert (page.status, page.unreadable) == (status, bad), kind


# ── Getting through ────────────────────────────────────────────────────

T = [f"T{i}" for i in range(8)]


def test_what_failed_is_asked_once_more(fv):
    f = fv(T1=[FF.NETWORK, FF.OK], T3=[FF.BLOCKED, FF.BLOCKED])
    s = FF.run_sweep(T)
    assert f.asked == T + ["T1", "T3"] and s["finished"]
    assert (s["ok"], s["network"], s["blocked"]) == (7, 0, 1)


def test_a_lost_connection_is_waited_out(fv, monkeypatch):
    up = {"now": True}

    def lost():
        up["now"] = False
        return FF.NETWORK
    f = fv(T2=[lost, FF.OK], T3=[FF.NETWORK, FF.OK], T4=[FF.NETWORK, FF.OK])
    monkeypatch.setattr(net, "online", lambda timeout=None: up["now"])
    f.on_sleep = lambda slept: up.update(now=True) if slept >= 60 else None
    s = FF.run_sweep(T)
    assert f.asked == T[:5] + T[2:] and s["finished"]
    assert (s["ok"], s["network"]) == (8, 0) and len(FS.load_store()) == 8


@pytest.mark.parametrize("pages, why", [
    ({t: FF.NETWORK for t in T}, "offline"), ({t: FF.BLOCKED for t in T}, "throttled")])
def test_a_sweep_that_gave_up_says_why(fv, monkeypatch, pages, why):
    fv(**pages)
    monkeypatch.setattr(net, "online", lambda timeout=None: False)
    monkeypatch.setattr(net, "wait_online", lambda **k: False)
    s = FF.run_sweep(T, max_consecutive_blocks=1)
    assert s["aborted"] and s["why"] == why and not s["finished"]


def test_a_changed_page_ends_the_sweep_early(fv):
    many = [f"M{i:03d}" for i in range(200)]
    f = fv(**{t: FF.Page(FF.EMPTY, unreadable=True) for t in many})
    s = FF.run_sweep(many)
    assert s["why"] == "layout" and len(f.asked) == config.PARSE_SPIKE_MIN_SAMPLE


# ── Who is due, and when it is done ────────────────────────────────────

def test_one_list_for_attributes_sectors_and_revisions(fv, monkeypatch):
    from trade_scanner_fh import revisions_sweep as RSW
    now = pd.Timestamp.now(tz="UTC")
    FS.merge_rows([{"symbol": s, "pe": 1.0, "fetched_at": now} for s in ("A", "B", "C")])
    SI.merge_rows([{"symbol": s, "sector": "Energy"} for s in ("A", "C", "NEW")])
    monkeypatch.setattr(RSW, "covered_symbols", lambda: {"A", "NEW", "DELISTED", "SKIPPED"})
    uni = ["A", "B", "C", "NEW", "SKIPPED"]
    d = FF.due(uni, skip=set(), revisions_skip={"SKIPPED"}, rechecks=["BACK"])
    assert d.todo == ["NEW", "SKIPPED", "B", "A", "BACK"] and d.revisions == {"A", "NEW"}
    assert (d.sector_only, d.revisions_only) == (1, 1)
    assert FF.due(uni, skip=set(), revisions_skip=set(), gap=True).todo == ["NEW", "SKIPPED", "B"]


def test_a_sweep_that_takes_two_nights_stays_on_its_weekday(tmp_parquets, monkeypatch):
    first = (datetime.now() - timedelta(days=1)).isoformat(timespec="seconds")
    RS.set_stamp(RS.SWEEP_BEGUN, first)
    assert RS.sweep_begin() == first
    assert RS.sweep_done() == first
    assert RS.get_stamp(RS.FINVIZ_SWEEP) == RS.get_stamp(RS.REVISIONS_SWEEP) == first
    assert RS.get_stamp(RS.SWEEP_BEGUN) is None
    RS.set_stamp(RS.SWEEP_BEGUN, (datetime.now() - timedelta(days=30)).isoformat())
    assert RS.sweep_begin()[:10] == datetime.now().isoformat()[:10], "an old one is not carried on"
