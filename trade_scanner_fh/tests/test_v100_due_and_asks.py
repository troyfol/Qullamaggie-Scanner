"""10.0.0: who is due for an earnings fetch (BUG-9.7.2-08), when a source is
asked again after an empty answer (BUG-9.7.2-11), and skip lists that a failed
read can't wipe (BUG-9.7.2-07)."""
from __future__ import annotations

from datetime import date, timedelta

import pandas as pd
import pytest

from trade_scanner_fh import asks, config, earnings_cache as ec, earnings_history as eh
from trade_scanner_fh import earnings_reconcile as er, skiplists as SL

TODAY = pd.Timestamp("2026-12-23")
OLD = pd.Timestamp("2026-11-01")          # fetched long before the re-poll guard


def _history(ticker, report, fetched=OLD, source="finviz"):
    return {"ticker": ticker, "period_ending": pd.Timestamp(report) - pd.Timedelta(days=30),
            "report_date": pd.Timestamp(report), "report_time": "BMO", "eps_reported": 1.0,
            "eps_estimate": 0.9, "rev_reported": 10.0, "rev_estimate": 9.0,
            "source": source, "updated_at": fetched}


def _date(ticker, source, last=None, nxt=None):
    return {"ticker": ticker, "source": source, "last_earnings": pd.Timestamp(last) if last else pd.NaT,
            "next_earnings": pd.Timestamp(nxt) if nxt else pd.NaT, "updated_at": TODAY}


def _due(tickers, history, by_source, merged=None):
    return eh.find_smart_refresh_candidates(
        tickers, set(), today=TODAY, history_df=pd.DataFrame(history),
        dates_df=pd.DataFrame(merged) if merged else pd.DataFrame(
            columns=["ticker", "last_earnings", "next_earnings", "source"]),
        source_dates_df=pd.DataFrame(by_source))


# ── Who is due ─────────────────────────────────────────────────────────

def test_a_scheduled_report_that_vanished_from_the_calendar_is_due():
    """Dillard's: Nasdaq had 2026-11-12 as its next report, then lost it."""
    merged = [_date("DDS", "nasdaq", last="2026-08-13", nxt="2027-02-23")]
    hist = [_history("DDS", "2026-08-13")]
    assert _due(["DDS"], hist, [_date("DDS", "nasdaq", last="2026-08-13")], merged) == []
    assert _due(["DDS"], hist, [_date("DDS", "nasdaq", last="2026-08-13"),
                                _date("DDS", "yahoo", nxt="2026-11-12")], merged) == ["DDS"]


@pytest.mark.parametrize("known, due", [
    ("2026-11-12", True),
    ("2026-08-25", False),       # the captured report, a few days off
    ("2026-09-02", False),       # exactly EARNINGS_SAME_REPORT_DAYS later
    ("2026-09-03", True),
])
def test_dates_a_few_days_apart_are_the_same_report(known, due):
    assert config.EARNINGS_SAME_REPORT_DAYS == 20
    # A calendar row, so the "no calendar and long ago" rule stays out of it.
    got = _due(["X"], [_history("X", "2026-08-13")], [_date("X", "yahoo", last=known)],
               [_date("X", "nasdaq", last="2026-08-13", nxt="2027-02-23")])
    assert (got == ["X"]) is due


def test_a_very_old_scheduled_date_is_not_a_report():
    old = (TODAY - pd.Timedelta(days=config.EARNINGS_PASSED_DATE_DAYS + 1)).strftime("%Y-%m-%d")
    assert eh.fills._newest_known_report(pd.DataFrame([_date("X", "yahoo", nxt=old)]), TODAY) == {}


def test_a_future_date_is_not_a_known_report():
    assert eh.fills._newest_known_report(
        pd.DataFrame([_date("X", "yahoo", last="2026-08-01", nxt="2027-02-01")]), TODAY) == {}
    assert eh.fills._newest_known_report(
        pd.DataFrame([_date("X", "yahoo", last="2026-10-01", nxt="2026-12-23")]), TODAY) == {
            "X": TODAY}


def test_the_repoll_guard_still_holds():
    recent = TODAY - pd.Timedelta(days=1)
    assert _due(["DDS"], [_history("DDS", "2026-08-13", fetched=recent)],
                [_date("DDS", "yahoo", nxt="2026-11-12")]) == []


# ── The merged "last report" ───────────────────────────────────────────

def _merged(rows):
    return er._pick_last("X", {r["source"]: {"X": (r["last_earnings"], r["next_earnings"])}
                               for r in rows})


def test_the_newest_report_wins_and_priority_breaks_the_tie():
    assert _merged([_date("X", "nasdaq", last="2026-08-13"),
                    _date("X", "finviz", last="2026-11-12")]) == (pd.Timestamp("2026-11-12"), "finviz")
    assert _merged([_date("X", "nasdaq", last="2026-11-10"),
                    _date("X", "finviz", last="2026-11-12")]) == (pd.Timestamp("2026-11-10"), "nasdaq")
    assert _merged([_date("X", "nasdaq")]) == (None, None)


# ── Asking again ───────────────────────────────────────────────────────

D = date(2026, 12, 1)


@pytest.fixture
def hopeful(monkeypatch):
    names = {"NEWCO"}
    monkeypatch.setattr(asks, "hopeful", lambda t, today=None: t in names)
    return names


def test_a_hopeful_ticker_is_asked_again_at_growing_distances(tmp_parquets, hopeful):
    day, asked = D, []
    for _ in range(60):
        if "NEWCO" not in asks.waiting("finviz", today=day):
            asked.append((day - D).days)
            if asks.empty_answer("finviz", "NEWCO", today=day):
                break
        day += timedelta(days=1)
    assert asked == [0, 1, 4, 11, 25]
    assert asks.asked_before("finviz") == set(), "handed over to the skip list"


def test_no_reason_to_hope_goes_straight_to_the_skip_list(tmp_parquets, hopeful):
    assert asks.empty_answer("finviz", "SHELL", today=D) is True
    assert asks.asked_before("finviz") == set()


def test_a_company_that_reported_lately_is_never_skip_listed(tmp_parquets, hopeful, monkeypatch):
    """However often it was empty; it is only asked less often."""
    monkeypatch.setattr(asks, "reporting", lambda t, today=None: t in ("NIKE", "NEWCO"))
    for i in range(config.ASK_AGAIN_TIMES + 3):
        day = D + timedelta(days=20 * i)
        assert not asks.empty_answer("zacks", "NIKE", today=day)
        assert not asks.empty_answer("zacks", "NEWCO", today=day)
    assert "NIKE" in asks.waiting("zacks", today=day + timedelta(days=13))


def test_two_empty_answers_on_one_day_count_once(tmp_parquets, hopeful):
    asks.empty_answer("finviz", "NEWCO", today=D)
    asks.empty_answer("finviz", "NEWCO", today=D)
    assert asks.load()["finviz"]["NEWCO"][0] == 1


def test_an_answer_resets_the_count_for_that_source_only(tmp_parquets, hopeful):
    asks.empty_answer("finviz", "NEWCO", today=D)
    asks.empty_answer("zacks", "NEWCO", today=D)
    asks.answered("finviz", ["NEWCO", "OTHER"])
    assert asks.asked_before("finviz") == set() and asks.asked_before("zacks") == {"NEWCO"}


@pytest.mark.parametrize("text", ["", "{", "[]", '{"finviz": 3}', '{"finviz": {"A": "x"}}',
                                  '{"finviz": {"A": [1, "yesterday"]}}', '{"finviz": {"A": [1]}}'])
def test_a_damaged_file_starts_over(tmp_parquets, text):
    asks.path().write_text(text, encoding="utf-8")
    assert asks.load() == {} and asks.waiting("finviz") == set()


@pytest.mark.parametrize("last, nxt, yes", [
    ("2026-12-10", None, True), ("2026-08-01", None, False),
    (None, "2027-01-20", True), (None, "2027-06-01", False), (None, None, False)])
def test_a_report_date_near_today_is_a_reason_to_hope(tmp_parquets, last, nxt, yes):
    ec.record_source_dates([_date("X", "nasdaq", last, nxt)], "nasdaq")
    assert asks.hopeful("X", today=TODAY.date()) is yes


@pytest.mark.parametrize("start, end, yes", [
    ("2026-11-02", "2026-12-22", True), ("2024-01-02", "2026-12-22", False),
    ("2026-09-01", "2026-10-15", False)])      # new, but it stopped trading
def test_a_new_listing_is_a_reason_to_hope(tmp_parquets, tmp_path, monkeypatch, start, end, yes):
    monkeypatch.setattr("trade_scanner_fh.data_engine._footer_span",
                        lambda p: (pd.Timestamp(start), pd.Timestamp(end)))
    p = tmp_path / "X.parquet"
    p.write_bytes(b"x")
    monkeypatch.setattr("trade_scanner_fh.data_engine._parquet_path", lambda t: p)
    assert asks.hopeful("X", today=TODAY.date()) is yes


# ── Skip lists ─────────────────────────────────────────────────────────

@pytest.fixture
def listed(tmp_path):
    p = tmp_path / "zacks_blacklist.txt"
    SL.BlacklistManager(p, label="Zacks").save_entries(
        {f"T{i}": (date(2026, 9, 1), "unknown") for i in range(50)})
    return p


def _fail_reads(monkeypatch, path, times):
    real, left = type(path).read_text, {"n": times}

    def read(self, *a, **k):
        if self == path and left["n"] > 0:
            left["n"] -= 1
            raise PermissionError(13, "in use")
        return real(self, *a, **k)
    monkeypatch.setattr(type(path), "read_text", read)
    return left


def test_a_list_that_could_not_be_read_is_not_overwritten(listed, monkeypatch):
    left = _fail_reads(monkeypatch, listed, 10 ** 6)
    mgr = SL.BlacklistManager(listed, label="Zacks")
    entries = mgr.load_entries()
    assert entries == {}
    entries["NEW"] = (date(2026, 12, 23), "unknown")
    with pytest.raises(OSError):
        mgr.save_entries(entries)
    left["n"] = 0
    mgr.save_entries(entries)
    assert len(SL.BlacklistManager(listed, label="Zacks").load()) == 51


def test_a_short_hold_does_not_lose_the_list(listed, monkeypatch):
    _fail_reads(monkeypatch, listed, SL.READ_ATTEMPTS - 1)
    assert len(SL.BlacklistManager(listed, label="Zacks").load_entries()) == 50


def test_add_and_remove_leave_the_other_entries_alone(listed):
    day = date(2026, 12, 23)
    assert SL.add_entries(listed, "Zacks", {"NEW": "empty", "T1": "empty"}, today=day) == 1
    now = SL.BlacklistManager(listed, label="Zacks").load_entries()
    assert now["NEW"] == (day, "empty") and now["T1"] == (day, "unknown")
    assert now["T2"] == (date(2026, 9, 1), "unknown") and len(now) == 51
    assert SL.remove_entries(listed, "Zacks", ["T1", "T2", "NOPE"]) == 2
    assert len(SL.BlacklistManager(listed, label="Zacks").load()) == 49
