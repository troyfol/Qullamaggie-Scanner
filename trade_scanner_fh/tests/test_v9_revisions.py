"""v9.0.0 Phase 5 — analyst estimate revisions.

The parser (saved finviz pages, trimmed to the arrays, public tickers), the
per-ticker store and its merge rules, the point-in-time metrics (target
period, revision %, forward P/E) with every N/A rule — the two age checks the
owner chose and the split guard — checked against hand computations written
here in plain Python, the scan path (nothing loads while the families are
off; a back-dated scan reads nothing after End), the sweep (order, resume,
stop, blocks) and the GUI's sweep offer and per-run passer refresh.
"""
from __future__ import annotations

import json
import os
import sys
import threading
import time
from datetime import date, datetime, timedelta
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

_PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
if str(_PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT))

from trade_scanner_fh import config  # noqa: E402
from trade_scanner_fh import data_engine  # noqa: E402
from trade_scanner_fh import finviz_client as FC  # noqa: E402
from trade_scanner_fh import finviz_fill as FF  # noqa: E402
from trade_scanner_fh import revisions_metrics as RM  # noqa: E402
from trade_scanner_fh import revisions_store as RS  # noqa: E402
from trade_scanner_fh import revisions_sweep as RSW  # noqa: E402
from trade_scanner_fh import scanner as S  # noqa: E402
from trade_scanner_fh.filters import registry as R  # noqa: E402
from trade_scanner_fh.filters import revisions as FR  # noqa: E402
from trade_scanner_fh.filters.spec import BuildContext, ComputeContext  # noqa: E402
from trade_scanner_fh.gui import revisions_refresh as _RR  # noqa: E402

_REAL_START = _RR.start          # captured before any fixture stubs it

TESTS = Path(__file__).resolve().parent
FIXTURE = json.loads((TESTS / "fixtures" / "finviz_ea_revisions_trimmed.json")
                     .read_text(encoding="utf-8"))
NEW = ("rev_eps_fy", "rev_eps_nq", "rev_sales_fy", "rev_sales_nq", "fwd_pe_compress")
T = pd.Timestamp
FETCHED = "2026-11-14T12:00:00Z"


def _day(s) -> int:
    return (date.fromisoformat(str(s)[:10]) - date(1970, 1, 1)).days


def _page(arrays: dict) -> str:
    """A minimal quote-page body carrying the route-init-data object."""
    blob = json.dumps(arrays)
    return ("<html><body><table class='snapshot-td'></table>"
            "<a href='quote.ashx?t=TKR'>x</a>" + "x" * 60_000 +
            f"<script id=\"route-init-data\" type=\"application/json\">{blob}</script>"
            "</body></html>")


def _rec(fp, typ, d, rel, mean, *, n=5, up=1, down=0, price=10.0, hi=None, lo=None):
    return {"ticker": None, "fiscalPeriod": fp, "estimateType": typ,
            "estimateDate": f"{d}T00:00:00", "relativeFiscalPeriod": rel,
            "estimates": n, "upRevisions": up, "downRevisions": down,
            "mean": mean, "high": mean if hi is None else hi,
            "low": mean if lo is None else lo, "price": price}


def _tr(records, fetched=FETCHED):
    return RM.build(RS.normalize_page(records, fetched_at=fetched))


@pytest.fixture
def store(tmp_parquets):
    RM.clear_cache()
    yield tmp_parquets
    RM.clear_cache()


# ═════════════════════════════════════════════════════════════════════════
# 5.1 parser
# ═════════════════════════════════════════════════════════════════════════

@pytest.mark.parametrize("tkr", sorted(FIXTURE))
def test_the_named_extractor_returns_every_array_verbatim(tkr):
    fx = FIXTURE[tkr]
    body = _page(fx)
    for name in ("earningsData", "earningsAnnualData", "earningsRevisionsData"):
        assert FC._extract_named_array(body, name) == fx[name]
    assert FC._extract_earnings_data(body) == fx["earningsData"]
    assert FC._extract_named_array(body, "priceReactionData") is None


def test_an_unparseable_array_raises_with_its_name():
    body = '"earningsRevisionsData":[{"a": 1,'
    with pytest.raises(ValueError, match="earningsRevisionsData"):
        FC._extract_named_array(body, "earningsRevisionsData")
    with pytest.raises(ValueError, match="earningsData not parseable"):
        FC._extract_earnings_data('"earningsData":[{')


class _Resp:
    def __init__(self, text, status=200):
        self.text, self.status_code = text, status


def _fetch(monkeypatch, body, status=200):
    monkeypatch.setattr(FC.creq, "get", lambda *a, **k: _Resp(body, status))
    monkeypatch.setattr(FC._limiter, "acquire", lambda: None)
    return FC.fetch_earnings("TKR")


def test_every_fetch_returns_the_revisions_beside_the_earnings(monkeypatch):
    fx = FIXTURE["NVDA"]
    data = _fetch(monkeypatch, _page(fx))
    assert data == fx["earningsData"]
    assert FC.last_failure_kind() is None
    assert FC.last_revisions() == fx["earningsRevisionsData"]
    assert FC.last_annual_data() == fx["earningsAnnualData"]


def test_a_page_without_revisions_is_not_a_failure(monkeypatch):
    fx = {k: v for k, v in FIXTURE["GCTS"].items() if k != "earningsRevisionsData"}
    assert _fetch(monkeypatch, _page(fx)) == fx["earningsData"]
    assert FC.last_failure_kind() is None
    assert FC.last_revisions() is None


def test_a_broken_revisions_array_leaves_the_earnings_result_alone(monkeypatch):
    fx = FIXTURE["GCTS"]
    body = _page({"earningsData": fx["earningsData"]}).replace(
        "</script>", "</script><i>\"earningsRevisionsData\":[{\"x\": </i>")
    assert _fetch(monkeypatch, body) == fx["earningsData"]
    assert FC.last_failure_kind() is None
    assert FC.last_revisions() is None


def test_the_per_fetch_state_resets_on_the_next_fetch(monkeypatch):
    _fetch(monkeypatch, _page(FIXTURE["NVDA"]))
    assert FC.last_revisions()
    assert _fetch(monkeypatch, "rate limited", status=429) is None
    assert FC.last_revisions() is None and FC.last_annual_data() is None


def test_the_fill_carries_the_revisions_into_the_store(store, monkeypatch):
    fx = FIXTURE["CLMB"]
    _fetch(monkeypatch, _page(fx))
    monkeypatch.setattr(FC, "fetch_earnings", lambda sym: fx["earningsData"])
    res = FF._fetch_one_ticker("CLMB", cutoff=T("2020-01-01"), now=datetime(2026, 11, 14))
    assert res.failure is None and res.rows
    assert res.revisions_rows == len(fx["earningsRevisionsData"])
    back = RS.load("CLMB")
    assert len(back) == len(fx["earningsRevisionsData"])
    # ...and the earnings rows are exactly what they were without revisions.
    monkeypatch.setattr(FC, "last_revisions", lambda: None)
    res2 = FF._fetch_one_ticker("CLMB", cutoff=T("2020-01-01"), now=datetime(2026, 11, 14))
    assert res2.revisions_rows is None
    assert [dict(r, updated_at=None) for r in res.rows] == \
        [dict(r, updated_at=None) for r in res2.rows]


def test_a_store_failure_never_changes_the_earnings_result(store, monkeypatch):
    fx = FIXTURE["GCTS"]
    _fetch(monkeypatch, _page(fx))
    monkeypatch.setattr(FC, "fetch_earnings", lambda sym: fx["earningsData"])
    monkeypatch.setattr(RS, "save", lambda *a, **k: (_ for _ in ()).throw(OSError("disk")))
    res = FF._fetch_one_ticker("GCTS", cutoff=T("2020-01-01"), now=datetime(2026, 11, 14))
    assert res.failure is None and res.revisions_rows is None


# ═════════════════════════════════════════════════════════════════════════
# 5.2 store
# ═════════════════════════════════════════════════════════════════════════

def test_normalize_maps_every_field_and_the_fiscal_end_month():
    fx = FIXTURE["NVDA"]
    df = RS.normalize_page(fx["earningsRevisionsData"], fx["earningsData"],
                           fx["earningsAnnualData"], fetched_at=FETCHED)
    assert list(df.columns) == list(RS.COLUMNS)
    assert len(df) == len(fx["earningsRevisionsData"])
    ends = {e["fiscalPeriod"]: e["fiscalEndDate"]
            for e in fx["earningsData"] + fx["earningsAnnualData"]}
    for _, r in df.sample(40, random_state=1).iterrows():
        assert r["period_ending"] == T(ends[r["fiscal_period"]]).replace(day=1)
    raw = {(r["fiscalPeriod"], r["estimateType"], r["estimateDate"][:10]): r
           for r in fx["earningsRevisionsData"]}
    for _, r in df.iterrows():
        src = raw[(r["fiscal_period"], r["estimate_type"], r["estimate_date"].date().isoformat())]
        assert r["mean"] == src["mean"] and r["price"] == src["price"]
        assert int(r["n_estimates"]) == src["estimates"]
        assert int(r["up_revisions"]) == src["upRevisions"]
        assert int(r["relative_fiscal_period"]) == src["relativeFiscalPeriod"]
    assert (df["fetched_at"] == T(FETCHED)).all()


def test_normalize_drops_malformed_records_and_blanks_non_finite_numbers():
    good = _rec("2026FY", "E", "2026-10-01", 1, 1.5)
    recs = [good,
            dict(good, estimateType="X"), dict(good, estimateType=None),
            dict(good, fiscalPeriod=""), dict(good, estimateDate="not a date"),
            dict(good, relativeFiscalPeriod=None),
            dict(good, estimateDate="2026-10-02T00:00:00", mean=float("inf"),
                 price="abc", estimates=None)]
    df = RS.normalize_page(recs, fetched_at=FETCHED)
    assert len(df) == 2
    bad = df.loc[df["estimate_date"] == T("2026-10-02")].iloc[0]
    assert pd.isna(bad["mean"]) and pd.isna(bad["price"]) and pd.isna(bad["n_estimates"])
    assert pd.isna(df["period_ending"]).all()      # no fiscalEndDate source given


def _series(fp, typ, days, mean0=1.0):
    return [_rec(fp, typ, d, 1, mean0 + i / 100) for i, d in enumerate(days)]


DAYS = [f"2026-09-{d:02d}" for d in range(1, 11)]


def test_a_fetch_supersedes_only_the_span_it_covers_per_series():
    old = RS.normalize_page(_series("2026FY", "E", DAYS) + _series("2026Q4", "E", DAYS),
                            fetched_at="2026-09-11T00:00:00Z")
    # New fetch: 2026FY only, 09-05 .. 09-12, without 09-07 (finviz dropped it).
    new_days = [d for d in DAYS[4:] if d != "2026-09-07"] + ["2026-09-11", "2026-09-12"]
    new = RS.normalize_page(_series("2026FY", "E", new_days, mean0=5.0),
                            fetched_at="2026-09-13T00:00:00Z")
    out = RS.merge(old, new)
    fy = out[(out.fiscal_period == "2026FY") & (out.estimate_type == "E")]
    got = {r.estimate_date.date().isoformat(): r["mean"] for _, r in fy.iterrows()}
    assert sorted(got) == sorted(DAYS[:4] + new_days)       # 09-07 gone, outside kept
    assert all(got[d] < 2 for d in DAYS[:4])                # old values outside the span
    assert all(got[d] >= 5 for d in new_days)               # new values inside it
    q4 = out[(out.fiscal_period == "2026Q4")]
    assert len(q4) == len(DAYS)                             # untouched series kept
    assert (q4["fetched_at"] == T("2026-09-11", tz="UTC")).all()


def test_merging_the_same_fetch_twice_changes_nothing():
    fx = FIXTURE["CLMB"]
    df = RS.normalize_page(fx["earningsRevisionsData"], fx["earningsData"],
                           fx["earningsAnnualData"], fetched_at=FETCHED)
    once = RS.merge(None, df)
    assert RS.merge(once, df).equals(once)


def test_save_load_round_trip_and_an_empty_fetch_marks_the_attempt(store):
    df = RS.normalize_page(_series("2026FY", "E", DAYS), fetched_at=FETCHED)
    assert RS.save("TKR", df) == len(DAYS)
    assert RS.load("TKR").equals(RS._canonical(df))
    p = RS.path_for("TKR")
    os.utime(p, (1_000_000, 1_000_000))
    assert RS.save("TKR", None) == len(DAYS)               # kept, not replaced
    assert p.stat().st_mtime > 1_000_000                    # but marked as fetched
    assert RS.save("NEW", None) == 0
    assert RS.path_for("NEW").exists() and RS.load("NEW").empty
    assert not list(p.parent.glob("*.tmp*"))


def test_an_unreadable_file_is_moved_aside_never_overwritten(store):
    p = RS.path_for("BAD")
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_bytes(b"not parquet")
    assert RS.load("BAD").empty                             # a scan never fails on it
    n = RS.save("BAD", RS.normalize_page(_series("2026FY", "E", DAYS), fetched_at=FETCHED))
    assert n == len(DAYS)
    aside = list(p.parent.glob("BAD.unreadable-*.parquet"))
    assert len(aside) == 1 and aside[0].read_bytes() == b"not parquet"
    assert "BAD" in RS.last_fetch_times() and len(RS.last_fetch_times()) == 1


def test_concurrent_writers_lose_nothing(store):
    def one(fp):
        RS.save("TKR", RS.normalize_page(_series(fp, "E", DAYS), fetched_at=FETCHED))
    threads = [threading.Thread(target=one, args=(f"20{y}FY",)) for y in range(10, 30)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert RS.load("TKR")["fiscal_period"].nunique() == 20


def test_a_tainted_symbol_cannot_escape_the_folder(store):
    p = RS.path_for("../../etc/passwd")
    assert p.parent == config.ESTIMATE_REVISIONS_DIR
    assert "/" not in p.name and "\\" not in p.name


def test_every_revision_write_path_is_isolated_by_the_fixtures():
    """No data-dir fixture here: the autouse one must still point the store
    away from the package's own scanner_data."""
    real = Path(config.APP_ROOT) / "scanner_data" / "estimate_revisions"
    assert Path(config.ESTIMATE_REVISIONS_DIR) != real
    assert "ESTIMATE_REVISIONS_DIR" in config.DATA_DIR_PATHS


# ═════════════════════════════════════════════════════════════════════════
# 5.4 metrics — hand-built histories
# ═════════════════════════════════════════════════════════════════════════

def ref_asof(records, fp, typ, d):
    """Plain-Python as-of: the latest record of (fp, typ) dated <= d."""
    best = None
    for r in records:
        if r["fiscalPeriod"] == fp and r["estimateType"] == typ \
                and r["estimateDate"][:10] <= d:
            if best is None or r["estimateDate"] > best["estimateDate"]:
                best = r
    return best


def ref_target(records, typ, fy, d):
    cands = []
    for fp in {r["fiscalPeriod"] for r in records}:
        if fp.endswith("FY") != fy:
            continue
        r = ref_asof(records, fp, typ, d)
        if r is not None and r["relativeFiscalPeriod"] == 1:
            cands.append((r["estimateDate"], fp))
    return max(cands)[1] if cands else None


def ref_revision(records, typ, fy, end, window):
    fp = ref_target(records, typ, fy, end)
    d0 = (date.fromisoformat(end) - timedelta(days=window)).isoformat()
    now, then = ref_asof(records, fp, typ, end), ref_asof(records, fp, typ, d0)
    return (now["mean"] - then["mean"]) / abs(then["mean"]) * 100.0


# A company with a calendar fiscal year. Q3 reports 2026-10-28, so the next
# quarter rolls from Q3 (rel 1) to Q4 the day after; FY2026 stays current.
ROLL = [
    _rec("2026Q3", "E", "2026-08-01", 1, 0.50), _rec("2026Q3", "E", "2026-10-28", 1, 0.55),
    _rec("2026Q4", "E", "2026-08-01", 2, 0.60), _rec("2026Q4", "E", "2026-10-28", 2, 0.62),
    _rec("2026Q4", "E", "2026-10-29", 1, 0.66), _rec("2026Q4", "E", "2026-11-05", 1, 0.70),
    _rec("2026FY", "E", "2026-08-01", 1, 2.00), _rec("2026FY", "E", "2026-11-05", 1, 2.10),
]


def test_the_next_quarter_rolls_the_day_after_the_report():
    tr = _tr(ROLL)
    assert RM.target(tr, "E", False, _day("2026-10-28"))[0].period == "2026Q3"
    assert RM.target(tr, "E", False, _day("2026-10-29"))[0].period == "2026Q4"
    assert ref_target(ROLL, "E", False, "2026-10-28") == "2026Q3"
    assert ref_target(ROLL, "E", False, "2026-10-29") == "2026Q4"
    assert RM.target(tr, "E", True, _day("2026-11-06"))[0].period == "2026FY"
    assert RM.target(tr, "E", True, _day("2026-07-31")) is None


def test_the_revision_compares_the_same_period_at_both_dates():
    tr = _tr(ROLL)
    # End 2026-11-06, W 60: NQ = 2026Q4 (rel 1 since 10-29). At End - 60 =
    # 09-07 it was rel 2 (record 08-01, mean 0.60) -> (0.70 - 0.60) / 0.60.
    r = RM.revision(tr, "E", False, _day("2026-11-06"), 60, base=0.05,
                    max_fetch_age=10, max_record_age=45, per_share=True)
    assert r.period == "2026Q4" and r.reason is None
    assert r.pct == pytest.approx((0.70 - 0.60) / 0.60 * 100, rel=1e-12)
    assert r.pct == pytest.approx(ref_revision(ROLL, "E", False, "2026-11-06", 60), rel=1e-12)
    assert (r.then_day, r.now_day) == (_day("2026-08-01"), _day("2026-11-05"))
    assert (r.up, r.down, r.n, r.age) == (1.0, 0.0, 5.0, 1.0)


# A fiscal year ending January: FY2026 (ends 2027-01-31) is reported
# 2027-02-25; FY2027 becomes current the day after.
FY_ROLL = [
    _rec("2026FY", "E", "2026-12-01", 1, 4.0), _rec("2026FY", "E", "2027-02-25", 1, 4.4),
    _rec("2027FY", "E", "2026-12-01", 2, 6.0), _rec("2027FY", "E", "2027-02-25", 2, 6.3),
    _rec("2027FY", "E", "2027-02-26", 1, 6.6), _rec("2027FY", "E", "2027-03-20", 1, 6.9),
    _rec("2026Q4", "E", "2026-12-01", 1, 1.0), _rec("2026Q4", "E", "2027-02-25", 1, 1.1),
    _rec("2027Q1", "E", "2026-12-01", 2, 1.2), _rec("2027Q1", "E", "2027-02-26", 1, 1.3),
]


@pytest.mark.parametrize("end,fy,window", [
    ("2027-02-25", True, 60), ("2027-02-26", True, 60), ("2027-03-25", True, 90),
    ("2027-03-25", True, 30), ("2027-03-01", False, 60), ("2027-02-25", False, 60),
])
def test_fy_and_nq_resolve_point_in_time_across_a_fiscal_year_rollover(end, fy, window):
    tr = _tr(FY_ROLL, fetched="2027-03-26T00:00:00Z")
    r = RM.revision(tr, "E", fy, _day(end), window, base=0.05, max_fetch_age=10,
                    max_record_age=45, per_share=True)
    assert r.period == ref_target(FY_ROLL, "E", fy, end)
    assert r.pct == pytest.approx(ref_revision(FY_ROLL, "E", fy, end, window), rel=1e-12)


def test_the_then_date_is_exactly_window_days_before_end():
    # End 2026-11-06, W 60 -> 2026-09-07: that day's record, not the next one.
    tr = _tr([_rec("2026FY", "E", "2026-09-07", 1, 1.0),
              _rec("2026FY", "E", "2026-09-08", 1, 2.0),
              _rec("2026FY", "E", "2026-11-05", 1, 3.0)])
    r = RM.revision(tr, "E", True, _day("2026-11-06"), 60, base=0.05, max_fetch_age=10,
                    max_record_age=45, per_share=True)
    assert r.then_day == _day("2026-09-07") and r.pct == pytest.approx(200.0)


def test_na_without_a_target_or_a_record_old_enough():
    tr = _tr(ROLL)
    assert RM.revision(None, "E", True, _day("2026-11-06"), 60, base=0.05, max_fetch_age=10,
                       max_record_age=45, per_share=True).reason == RM.NA_NO_DATA
    # Before the first record (08-01) the history is not known yet — the reason
    # a store cut off at End gives (v9 Phase 9 follow-up; was NA_NO_TARGET).
    assert RM.revision(tr, "E", True, _day("2026-07-30"), 60, base=0.05, max_fetch_age=999,
                       max_record_age=45, per_share=True).reason == RM.NA_NO_DATA
    # History known at End, but none for this estimate type: no target.
    assert RM.revision(tr, "S", True, _day("2026-11-06"), 60, base=0.05, max_fetch_age=999,
                       max_record_age=45, per_share=False).reason == RM.NA_NO_TARGET
    late = _tr([_rec("2026FY", "E", "2026-10-01", 1, 2.0)])
    r = RM.revision(late, "E", True, _day("2026-11-06"), 60, base=0.05, max_fetch_age=10,
                    max_record_age=45, per_share=True)
    assert r.reason == RM.NA_NO_THEN and np.isnan(r.pct)


@pytest.mark.parametrize("then,base,na", [(0.04, 0.05, True), (0.05, 0.05, False),
                                          (-0.05, 0.05, False), (-0.049, 0.05, True),
                                          (0.0, 0.0, False)])
def test_the_eps_base_rule(then, base, na):
    tr = _tr([_rec("2026FY", "E", "2026-08-01", 1, then),
              _rec("2026FY", "E", "2026-11-05", 1, 0.30)])
    r = RM.revision(tr, "E", True, _day("2026-11-06"), 60, base=base, max_fetch_age=10,
                    max_record_age=45, per_share=True)
    if then == 0.0:          # a zero base cannot divide even with Base 0
        assert r.reason == RM.NA_BASE or not np.isfinite(r.pct)
        return
    assert (r.reason == RM.NA_BASE) is na
    if not na:
        assert r.pct == pytest.approx((0.30 - then) / abs(then) * 100)


@pytest.mark.parametrize("then,na", [(100.0, False), (0.0, True), (-5.0, True)])
def test_sales_need_a_positive_mean_then(then, na):
    tr = _tr([_rec("2026FY", "S", "2026-08-01", 1, then),
              _rec("2026FY", "S", "2026-11-05", 1, 110.0)])
    r = RM.revision(tr, "S", True, _day("2026-11-06"), 60, base=0.0, max_fetch_age=10,
                    max_record_age=45, per_share=False)
    assert (r.reason == RM.NA_BASE) is na


@pytest.mark.parametrize("fetched,end,stale", [
    ("2026-10-27T23:00:00Z", "2026-11-06", False),   # exactly 10 days
    ("2026-10-26T01:00:00Z", "2026-11-06", True),    # 11 days
    ("2026-11-14T12:00:00Z", "2026-11-06", False),   # backdated End inside the history
    ("2026-11-14T12:00:00Z", "2025-06-02", False),
])
def test_max_fetch_age(fetched, end, stale):
    recs = [_rec("2026FY", "E", d, 1, 2.0 + i / 10)
            for i, d in enumerate(("2025-03-01", "2025-05-30", "2026-08-01", "2026-10-25"))]
    tr = _tr(recs, fetched=fetched)
    r = RM.revision(tr, "E", True, _day(end), 60, base=0.05, max_fetch_age=10,
                    max_record_age=45, per_share=True)
    assert (r.reason == RM.NA_FETCH_AGE) is stale


def test_max_record_age_holds_only_the_end_record():
    recs = [_rec("2026FY", "E", "2026-05-01", 1, 2.0), _rec("2026FY", "E", "2026-09-22", 1, 2.2)]
    tr = _tr(recs)
    ok = RM.revision(tr, "E", True, _day("2026-11-06"), 60, base=0.05, max_fetch_age=10,
                     max_record_age=45, per_share=True)
    # End record 45 days old: still current. The "then" record (End - 60 =
    # 09-07 -> 05-01, 129 days before it) is the consensus then (finviz
    # writes no record while nothing changes).
    assert ok.reason is None and ok.pct == pytest.approx(10.0)
    old = RM.revision(tr, "E", True, _day("2026-11-07"), 60, base=0.05, max_fetch_age=10,
                      max_record_age=45, per_share=True)
    assert old.reason == RM.NA_RECORD_AGE


SPLIT_HIST = [_rec("2026FY", t, d, 1, m) for t in ("E", "S")
              for d, m in (("2025-01-02", 1.0), ("2025-06-01", 1.1), ("2025-08-01", 1.2),
                           ("2026-06-01", 1.3), ("2026-08-01", 1.4), ("2026-11-01", 1.5))]


@pytest.mark.parametrize("split,end,na", [
    ("2026-09-15", "2026-11-06", True),    # inside the window
    ("2026-08-01", "2026-11-06", True),    # on the "then" record's date (inclusive)
    ("2026-07-31", "2026-11-06", False),   # before the window: both records after it
    ("2027-11-13", "2026-11-06", True),    # 372 days after End: restated year reaches back
    ("2027-11-14", "2026-11-06", False),   # beyond it: both records on the old basis
    ("2025-09-01", "2025-08-15", True),    # backdated: a split shortly after End
])
def test_the_split_guard_on_per_share_revisions(split, end, na):
    tr = _tr(SPLIT_HIST, fetched="2027-12-01T00:00:00Z")
    days = np.array([_day(split)], dtype=np.int64)
    eps = RM.revision(tr, "E", True, _day(end), 60, base=0.05, max_fetch_age=10_000,
                      max_record_age=10_000, per_share=True, split_days=days)
    assert (eps.reason == RM.NA_SPLIT) is na
    if not na:
        assert eps.reason is None and np.isfinite(eps.pct)
    sales = RM.revision(tr, "S", True, _day(end), 60, base=0.0, max_fetch_age=10_000,
                        max_record_age=10_000, per_share=False, split_days=days)
    assert sales.reason is None and np.isfinite(sales.pct)


def test_the_split_guard_on_the_real_clmb_history():
    """CLMB split 4-for-1 on 2026-03-23; finviz restated its open 2026FY
    history only from 2025-03-23 on, with a stray unrestated 2026-02-25."""
    fx = FIXTURE["CLMB"]
    recs = fx["earningsRevisionsData"]
    tr = RM.build(RS.normalize_page(recs, fx["earningsData"], fx["earningsAnnualData"],
                                    fetched_at=FETCHED))
    ex = np.array([_day("2026-03-23")], dtype=np.int64)
    kw = dict(base=0.05, max_fetch_age=10, max_record_age=45, per_share=True, split_days=ex)
    for end in ("2026-02-27", "2026-04-10"):          # 2026FY current, split near
        r = RM.revision(tr, "E", True, _day(end), 60, **kw)
        assert r.reason == RM.NA_SPLIT, end
    r = RM.revision(tr, "E", True, _day("2026-10-30"), 60, **kw)
    assert r.reason is None
    assert r.pct == pytest.approx(ref_revision(recs, "E", True, "2026-10-30", 60), rel=1e-12)
    # Without the guard the stray unrestated day would read as a +300% revision.
    stray = RM.revision(tr, "E", True, _day("2026-02-25"), 30,
                        **dict(kw, split_days=None))
    assert stray.pct > 250


# ── forward P/E ──────────────────────────────────────────────────────────

def _close(days_prices):
    idx = pd.DatetimeIndex([T(d) for d, _p in days_prices])
    return pd.Series([float(p) for _d, p in days_prices], index=idx)


FPE = [_rec("2025FY", "E", "2025-10-01", 1, 2.0, price=40.0),
       _rec("2025FY", "E", "2025-11-06", 1, 2.5, price=44.0),
       _rec("2026FY", "E", "2025-11-06", 2, 3.0, price=44.0),
       _rec("2026FY", "E", "2026-02-20", 1, 3.2, price=50.0),
       _rec("2026FY", "E", "2026-11-02", 1, 4.0, price=60.0)]


def test_forward_pe_uses_the_close_at_the_date_on_finvizs_basis():
    # App closes are dividend-adjusted (lower in the past); finviz's are not.
    close = _close([("2025-10-01", 38.0), ("2025-11-05", 41.0), ("2025-11-06", 41.8),
                    ("2026-11-02", 59.0), ("2026-11-05", 61.0), ("2026-11-06", 62.0)])
    tr = _tr(FPE)
    f = RM.forward_pe(tr, close, lookback=4, max_fetch_age=10, max_record_age=45)
    assert f.reason is None and (f.period, f.period_then) == ("2026FY", "2025FY")
    pe_now = 62.0 * (60.0 / 59.0) / 4.0          # close at End on finviz's basis / FY mean
    # 4 sessions back = 2025-11-05, whose as-of FY record is 2025FY on 10-01.
    pe_then = 41.0 * (40.0 / 38.0) / 2.0
    assert f.pe == pytest.approx(pe_now, rel=1e-12)
    assert f.pe_then == pytest.approx(pe_then, rel=1e-12)
    assert f.ratio == pytest.approx(pe_now / pe_then, rel=1e-12)


def test_forward_pe_na_cases():
    close = _close([("2025-10-01", 38.0), ("2025-11-05", 41.0), ("2026-11-02", 59.0),
                    ("2026-11-06", 62.0)])
    loss = [dict(r, mean=-abs(r["mean"])) if r["fiscalPeriod"] == "2025FY" else r for r in FPE]
    f = RM.forward_pe(_tr(loss), close, lookback=2, max_fetch_age=10, max_record_age=45)
    assert f.reason == RM.NA_MEAN and np.isfinite(f.pe) and np.isnan(f.ratio)
    f = RM.forward_pe(_tr(FPE), close, lookback=10, max_fetch_age=10, max_record_age=45)
    assert f.reason == RM.NA_HISTORY and np.isfinite(f.pe)
    split = np.array([_day("2026-01-15")], dtype=np.int64)
    f = RM.forward_pe(_tr(FPE), close, lookback=2, max_fetch_age=10, max_record_age=45,
                      split_days=split)
    assert f.reason == RM.NA_SPLIT and np.isfinite(f.pe) and np.isnan(f.ratio)
    split = np.array([_day("2026-11-03")], dtype=np.int64)
    f = RM.forward_pe(_tr(FPE), close, lookback=2, max_fetch_age=10, max_record_age=45,
                      split_days=split)
    assert f.reason == RM.NA_SPLIT and np.isnan(f.pe)
    f = RM.forward_pe(_tr(FPE, fetched="2026-10-01T00:00:00Z"), close, lookback=2,
                      max_fetch_age=10, max_record_age=45)
    assert f.reason == RM.NA_FETCH_AGE and np.isnan(f.pe)


def test_history_that_starts_after_end_reads_as_no_history():
    """v9 Phase 9 follow-up (truncation canary on the swept store): a
    backdated End before a ticker's first record gives the reason a store cut
    off at End gives — "no revision history" — not one that reveals the later
    history."""
    tr = _tr(FPE)                                   # first record 2025-10-01
    assert RM.known_by(tr, _day("2025-10-01"))
    assert not RM.known_by(tr, _day("2025-09-30"))
    r = RM.revision(tr, "E", True, _day("2025-09-15"), 60, base=0.05, max_fetch_age=999,
                    max_record_age=45, per_share=True)
    assert r.reason == RM.NA_NO_DATA
    r = RM.revision(tr, "E", True, _day("2025-10-01"), 60, base=0.05, max_fetch_age=999,
                    max_record_age=45, per_share=True)
    assert r.reason not in (RM.NA_NO_DATA, None)    # known now; N/A for another reason
    close = _close([("2025-09-10", 37.0), ("2025-09-15", 37.5)])
    f = RM.forward_pe(tr, close, lookback=1, max_fetch_age=999, max_record_age=45)
    assert f.reason == RM.NA_NO_DATA and np.isnan(f.pe)


def test_the_fast_reader_matches_the_reference_build(store):
    for tkr, fx in FIXTURE.items():
        RS.save(tkr, RS.normalize_page(fx["earningsRevisionsData"], fx["earningsData"],
                                       fx["earningsAnnualData"], fetched_at=FETCHED))
        fast = RM._read_fast(RS.path_for(tkr))
        ref = RM.build(RS.load(tkr))
        assert set(fast.series) == set(ref.series)
        for k in ref.series:
            for a, b in zip(ref.series[k], fast.series[k]):
                assert a.period == b.period and a.last_fetch == b.last_fetch
                for f in ("days", "rel", "mean", "n", "up", "down", "price"):
                    assert np.array_equal(getattr(a, f), getattr(b, f), equal_nan=True)


def test_the_loader_falls_back_on_a_file_out_of_canonical_order(store):
    df = RS.normalize_page(ROLL, fetched_at=FETCHED)
    p = RS.path_for("ODD")
    p.parent.mkdir(parents=True, exist_ok=True)
    df.iloc[::-1].to_parquet(p, index=False)          # written by something else
    assert RM._read_fast(p) is None
    tr = RM.load("ODD")
    r = RM.revision(tr, "E", False, _day("2026-11-06"), 60, base=0.05,
                    max_fetch_age=10, max_record_age=45, per_share=True)
    assert r.pct == pytest.approx((0.70 - 0.60) / 0.60 * 100, rel=1e-12)


def test_the_gaap_basis_reads_the_gaap_series(scan_store):
    recs = [_rec("2026FY", "E", "2026-08-01", 1, 2.0), _rec("2026FY", "E", "2026-11-03", 1, 2.2),
            _rec("2026FY", "R", "2026-08-01", 1, 1.0), _rec("2026FY", "R", "2026-11-03", 1, 1.5)]
    RS.save("CCC", RS.normalize_page(recs, fetched_at=FETCHED))
    adj = S.run_scan(["CCC"], _params("rev_eps_fy")).results_df.iloc[0]
    gaap = S.run_scan(["CCC"], _params("rev_eps_fy", rev_eps_fy_basis="R")).results_df.iloc[0]
    assert adj["rev_eps_fy"] == pytest.approx(10.0)
    assert gaap["rev_eps_fy"] == pytest.approx(50.0)
    assert gaap["_rev_eps_fy_basis"][1] == "R"


def test_the_loader_sees_a_new_write_without_an_invalidation(store):
    RS.save("TKR", RS.normalize_page(ROLL[:2], fetched_at=FETCHED))
    first = RM.load("TKR")
    assert RM.load("TKR") is first                    # cached
    time.sleep(0.02)
    RS.save("TKR", RS.normalize_page(ROLL, fetched_at=FETCHED))
    assert RM.load("TKR") is not first
    assert RM.load("NOPE") is None


# ═════════════════════════════════════════════════════════════════════════
# the families in the funnel
# ═════════════════════════════════════════════════════════════════════════

def _params(*keys, display=True, **kw):
    p = S.ScanParams(start_date=date(2026, 10, 1), end_date=date(2026, 11, 6))
    for f in S.ScanParams.__dataclass_fields__:
        if f.endswith("_enabled"):
            setattr(p, f, False)
    for key in keys:
        spec = R.get(key)
        setattr(p, spec.enabled_attr, True)
        setattr(p, spec.display_attr, display)
    for k, v in kw.items():
        setattr(p, k, v)
    return p


_ROWS = {k: [{k if k != "fwd_pe_compress" else "fwd_pe_ratio": v}
             for v in ((-5.0, 2.99, 3.0, 40.0, np.nan) if k.startswith("rev_eps")
                       else (-5.0, 0.99, 1.0, 40.0, np.nan) if k.startswith("rev_sales")
                       else (0.2, 0.8, 0.81, 1.5, np.nan))]
         for k in NEW}


@pytest.mark.parametrize("key", NEW)
def test_display_only_flags_exactly_the_rows_the_filter_drops(key):
    col = "fwd_pe_ratio" if key == "fwd_pe_compress" else key
    rows = _ROWS[key]
    df = pd.DataFrame(rows)
    stages = R.family_stages(key, _params(key, display=False), BuildContext())
    assert len(stages) == 1
    mask = stages[0][1](df)
    assert R.family_stages(key, _params(key, display=True), BuildContext()) == []
    for i, row in enumerate(rows):
        fails: dict = {}
        R.family_flags(key, _params(key, display=True), row, fails)
        if np.isnan(row[col]):
            assert not bool(mask.iloc[i]) and not fails
        else:
            assert bool(fails) == (not bool(mask.iloc[i])), (key, row, fails)
    assert not R.family_stages(key, _params(key, display=False), BuildContext())[0][1](
        pd.DataFrame({"symbol": ["A"]})).any()
    assert all(c.tooltip for c in R.get(key).columns)


@pytest.mark.parametrize("key", NEW)
def test_every_new_family_is_off_by_default_and_three_state(key):
    spec = R.get(key)
    p = S.ScanParams()
    assert getattr(p, spec.enabled_attr) is False and getattr(p, spec.display_attr) is False
    assert spec.display_only_supported and spec.point_in_time
    assert spec.needs & {"revisions"}


def test_the_defaults_are_the_briefs_and_the_owners():
    p = S.ScanParams()
    for k in ("rev_eps_fy", "rev_eps_nq"):
        assert (getattr(p, f"{k}_window"), getattr(p, f"{k}_basis"), getattr(p, f"{k}_base"),
                getattr(p, f"{k}_min")) == (60, "E", 0.05, 3.0)
    for k in ("rev_sales_fy", "rev_sales_nq"):
        assert (getattr(p, f"{k}_window"), getattr(p, f"{k}_min")) == (60, 1.0)
    for k in NEW:
        assert (getattr(p, f"{k}_max_fetch_age"), getattr(p, f"{k}_max_record_age")) == (10, 45)
    assert (p.fwd_pe_compress_lookback, p.fwd_pe_compress_max) == (252, 0.80)


def _bars(start="2023-01-02", end="2026-11-06", seed=7, splits=()):
    days = pd.bdate_range(start, end)
    rng = np.random.default_rng(seed)
    c = np.maximum(40.0 + np.cumsum(rng.normal(0, 0.5, len(days))), 5.0)
    df = pd.DataFrame({"Open": c, "High": c + 0.5, "Low": c - 0.5,
                       "Close": c.astype("float32"), "Volume": 1e6,
                       "Stock Splits": 0.0}, index=days)
    for d, f in splits:
        df.loc[T(d), "Stock Splits"] = f
    df.index.name = "Date"
    return df


@pytest.fixture
def scan_store(fake_scan_cache):
    RM.clear_cache()
    data_engine.clear_ohlcv_cache()
    for sym, splits in (("AAA", ()), ("BBB", ()), ("CCC", ()), ("SPL", (("2026-09-15", 2.0),)),
                        ("RVS", (("2026-09-15", 0.1),))):
        _bars(splits=splits).to_parquet(fake_scan_cache / "ohlcv" / f"{sym}.parquet")
    up = [_rec("2026FY", "E", "2026-08-01", 1, 2.0), _rec("2026FY", "E", "2026-11-03", 1, 2.2)]
    flat = [_rec("2026FY", "E", "2026-08-01", 1, 2.0), _rec("2026FY", "E", "2026-11-03", 1, 2.0)]
    RS.save("AAA", RS.normalize_page(up, fetched_at=FETCHED))
    RS.save("BBB", RS.normalize_page(flat, fetched_at=FETCHED))
    RS.save("SPL", RS.normalize_page(up, fetched_at=FETCHED))
    RS.save("RVS", RS.normalize_page(up, fetched_at=FETCHED))
    data_engine.rebuild_split_artifacts()
    yield fake_scan_cache
    RM.clear_cache()
    data_engine.clear_ohlcv_cache()


def test_the_funnel_keeps_the_revised_and_drops_flat_missing_and_reverse_split(scan_store):
    """9.4.0: a whole-number FORWARD split (SPL, 2-for-1) no longer blanks the
    EPS revision — its basis flips are undone in the mean (none here, so the
    +10% stands). A reverse split (RVS, 1-for-10) keeps the guard."""
    syms = ["AAA", "BBB", "CCC", "SPL", "RVS"]
    res = S.run_scan(syms, _params("rev_eps_fy", display=False))
    assert not res.errors, res.errors
    assert sorted(res.results_df["symbol"]) == ["AAA", "SPL"]
    assert list(res.results_df["rev_eps_fy"]) == pytest.approx([10.0, 10.0])
    disp = S.run_scan(syms, _params("rev_eps_fy"))
    d = disp.results_df.set_index("symbol")
    assert d.loc["BBB", "rev_eps_fy"] == 0.0
    assert d.loc["BBB", "_display_only_fails"] == {"rev_eps_fy": True}
    assert np.isnan(d.loc["CCC", "rev_eps_fy"]) and np.isnan(d.loc["RVS", "rev_eps_fy"])
    assert d.loc["SPL", "rev_eps_fy"] == pytest.approx(10.0)
    assert d.loc["RVS", "_rev_eps_fy_basis"][-1] == RM.NA_SPLIT
    from trade_scanner_fh.gui import widgets as W
    assert W.cell_tooltip("rev_eps_fy", d.loc["RVS"].to_dict()).startswith("N/A: a split")
    assert "2026-08-01 → 2026-11-03" in W.cell_tooltip("rev_eps_fy", d.loc["AAA"].to_dict())


def test_the_guard_sees_every_corporate_action_in_the_ohlcv(scan_store):
    """Finviz restates per-share estimates for any split it recognises, so the
    guard takes every event in the split column — 3-for-2 splits and
    distributions included, which the momentum anchor rejects."""
    assert data_engine.split_event_dates("SPL") == (T("2026-09-15"),)
    events = (("2024-03-01", 0.1), ("2025-05-01", 1.5), ("2025-08-01", 0.8),
              ("2026-09-15", 2.0))
    _bars(splits=events).to_parquet(scan_store / "ohlcv" / "SPL.parquet")
    assert data_engine.split_event_dates("SPL") == tuple(T(d) for d, _f in events)
    assert data_engine.split_event_dates("SPL", share_splits_only=True) == (
        T("2024-03-01"), T("2026-09-15"))
    assert list(RM.split_days("SPL")) == [_day(d) for d, _f in events]
    assert RM.split_days("NOFILE").size == 0
    # A 3-for-2 split inside the window blanks the EPS revision, and a write
    # that adds one is seen at once (keyed on the OHLCV file's mtime).
    _bars().to_parquet(scan_store / "ohlcv" / "AAA.parquet")
    assert S.run_scan(["AAA"], _params("rev_eps_fy")).results_df["rev_eps_fy"].iloc[0]         == pytest.approx(10.0)
    time.sleep(0.02)
    _bars(splits=(("2026-10-01", 1.5),)).to_parquet(scan_store / "ohlcv" / "AAA.parquet")
    data_engine.clear_ohlcv_cache()
    row = S.run_scan(["AAA"], _params("rev_eps_fy")).results_df.iloc[0]
    assert np.isnan(row["rev_eps_fy"]) and row["_rev_eps_fy_basis"][-1] == RM.NA_SPLIT


def test_with_the_families_off_nothing_loads(scan_store, monkeypatch):
    def boom(*a, **k):
        raise AssertionError("revisions loaded while every revision family is off")
    monkeypatch.setattr(RM, "load", boom)
    monkeypatch.setattr(RM, "split_days", boom)
    monkeypatch.setattr(data_engine, "split_event_dates", boom)
    p = _params("sti")
    res = S.run_scan(["AAA", "BBB"], p)
    assert not res.errors
    assert not [c for c in res.results_df.columns if c.startswith(("rev_", "fwd_pe"))]


def test_a_v820_preset_leaves_every_revision_family_off(_qapp):
    from trade_scanner_fh.gui.widgets import IndicatorPanel
    v820 = json.loads((TESTS / "fixtures" / "scanparams_v820.json").read_text())
    panel = IndicatorPanel()
    p = panel.build_scan_params(date(2026, 1, 2), date(2026, 11, 6))
    for key in NEW:
        assert key in panel.rows
        assert not R.get(key).is_live(p)
    # No v8.2.0 field collides with a Phase 5 one.
    assert not any(f[0].startswith(("rev_", "fwd_pe")) for f in v820)


def test_a_back_dated_scan_reads_nothing_after_end(scan_store):
    end = date(2026, 6, 30)
    clean = [_rec("2026FY", "E", "2026-03-01", 1, 2.0), _rec("2026FY", "E", "2026-06-25", 1, 2.3),
             _rec("2026FY", "S", "2026-03-01", 1, 100.0),
             _rec("2026FY", "S", "2026-06-25", 1, 104.0)]
    poison = clean + [_rec("2026FY", "E", "2026-07-02", 1, 99.0),
                      _rec("2027FY", "E", "2026-07-01", 1, 50.0),
                      _rec("2026FY", "S", "2026-07-03", 1, 9e9)]
    out = {}
    for tag, recs in (("clean", clean), ("poison", poison)):
        RS.save(f"P{tag[0].upper()}", RS.normalize_page(recs, fetched_at=FETCHED))
        _bars().to_parquet(scan_store / "ohlcv" / f"P{tag[0].upper()}.parquet")
    data_engine.clear_ohlcv_cache()
    p = _params(*NEW)
    p.start_date, p.end_date = date(2026, 6, 1), end
    res = S.run_scan(["PC", "PP"], p)
    d = res.results_df.set_index("symbol")
    for col in ("rev_eps_fy", "rev_sales_fy", "rev_eps_fy_n", "rev_eps_fy_age"):
        assert d.loc["PC", col] == pytest.approx(d.loc["PP", col]), col
    assert d.loc["PC", "rev_eps_fy"] == pytest.approx(15.0)


def test_the_panel_rows_drive_scanparams(_qapp):
    from trade_scanner_fh.gui.widgets import IndicatorPanel
    panel = IndicatorPanel()
    r = panel.rows["rev_eps_nq"]
    r.set_enabled(True)
    r.set_value("window", 90)
    r.set_value("basis", "R")
    r.set_value("max_fetch_age", 3)
    f = panel.rows["fwd_pe_compress"]
    f.set_value("display_only", True)
    f.set_value("lookback", 126)
    p = panel.build_scan_params(date(2026, 1, 2), date(2026, 11, 6))
    assert (p.rev_eps_nq_enabled, p.rev_eps_nq_window, p.rev_eps_nq_basis,
            p.rev_eps_nq_max_fetch_age) == (True, 90, "R", 3)
    assert p.fwd_pe_compress_display_only and p.fwd_pe_compress_lookback == 126
    assert p.max_trailing_bars() >= 127
    d = panel.to_dict()
    panel2 = IndicatorPanel()
    panel2.from_dict(d)
    assert panel2.build_scan_params(date(2026, 1, 2), date(2026, 11, 6)) == p


# ═════════════════════════════════════════════════════════════════════════
# 5.6 the sweep engine
# ═════════════════════════════════════════════════════════════════════════

def test_stale_symbols_never_fetched_first_then_oldest(store):
    for sym, age_days in (("OLD", 30), ("MID", 9), ("NEW", 1)):
        RS.save(sym, None)
        t = time.time() - age_days * 86400
        os.utime(RS.path_for(sym), (t, t))
    out = RSW.stale_symbols(["NEW", "MID", "OLD", "NEVER", "SKIP"], max_age_days=7,
                            skip={"skip"})
    assert out == ["NEVER", "OLD", "MID"]


@pytest.fixture
def fake_finviz(store, monkeypatch):
    """fetch_earnings answering from the fixture (NVDA's page for every
    symbol), or with a scripted failure per symbol."""
    script: dict = {}
    calls: list = []
    fx = FIXTURE["NVDA"]

    def fetch(sym):
        calls.append(sym)
        kind = script.get(sym)
        FC._last_revisions = FC._last_annual = None
        if kind is None:
            FC._set_failure(None)
            FC._last_revisions = fx["earningsRevisionsData"]
            FC._last_annual = fx["earningsAnnualData"]
            return fx["earningsData"]
        if kind == "nohist":
            FC._set_failure(None)
            return fx["earningsData"]
        FC._set_failure(kind)
        return None
    monkeypatch.setattr(FC, "fetch_earnings", fetch)
    return script, calls


def test_a_refresh_stores_each_ticker_and_resumes_after_a_stop(fake_finviz):
    script, calls = fake_finviz
    syms = ["A1", "A2", "A3", "A4", "A5"]
    stop_after = {"n": 2}
    s = RSW.run_refresh(syms, should_stop=lambda: len(calls) >= stop_after["n"])
    assert s["stopped"] and s["done"] == 2 and s[RSW.OK] == 2
    assert set(RS.last_fetch_times()) == {"A1", "A2"}
    rest = RSW.stale_symbols(syms, max_age_days=7)
    assert rest == ["A3", "A4", "A5"]                   # the resume order
    s = RSW.run_refresh(rest)
    assert s[RSW.OK] == 3 and not s["stopped"]
    assert len(RS.load("A5")) == len(FIXTURE["NVDA"]["earningsRevisionsData"])


def test_not_covered_and_no_history_mark_the_attempt(fake_finviz):
    script, calls = fake_finviz
    script.update({"NC": FC.FAIL_EMPTY, "NH": "nohist", "NET": FC.FAIL_NETWORK})
    s = RSW.run_refresh(["NC", "NH", "NET"])
    assert (s[RSW.NOT_COVERED], s[RSW.NO_HISTORY], s[RSW.NETWORK]) == (1, 1, 1)
    assert set(RS.last_fetch_times()) == {"NC", "NH"}   # a network error is retried
    assert RS.load("NC").empty and RS.load("NH").empty


def test_blocks_pause_back_off_and_finally_abort(fake_finviz, monkeypatch):
    script, calls = fake_finviz
    monkeypatch.setattr(config, "FINVIZ_CONSEC_BLOCK_LIMIT", 2)
    monkeypatch.setattr(config, "FINVIZ_MAX_BLOCKS_PER_RUN", 2)
    monkeypatch.setattr(config, "FINVIZ_INITIAL_BLOCK_PAUSE_SEC", 4)
    syms = [f"B{i}" for i in range(10)]
    script.update({s: FC.FAIL_RATE_LIMITED for s in syms})
    slept = []
    s = RSW.run_refresh(syms, sleep=slept.append)
    assert s["aborted"] and s[RSW.BLOCKED] == 6           # 3 events of 2 blocks
    assert sum(slept) == 4 + 8                            # two pauses, doubling
    assert not RS.last_fetch_times()


def test_stop_during_a_block_pause_stops_at_once(fake_finviz, monkeypatch):
    script, calls = fake_finviz
    monkeypatch.setattr(config, "FINVIZ_CONSEC_BLOCK_LIMIT", 1)
    monkeypatch.setattr(config, "FINVIZ_INITIAL_BLOCK_PAUSE_SEC", 600)
    script["X"] = FC.FAIL_BLOCKED
    flag = {"stop": False}
    slept = []

    def sleep(s):
        slept.append(s)
        flag["stop"] = True
    s = RSW.run_refresh(["X", "Y"], should_stop=lambda: flag["stop"], sleep=sleep)
    assert s["stopped"] and len(slept) == 1 and calls == ["X"]


def test_covered_symbols_read_every_finviz_source_column(store, monkeypatch):
    from trade_scanner_fh import earnings_history as eh
    df = pd.DataFrame({"ticker": ["AAA", "BBB", "CCC", "DDD"],
                       "period_ending": pd.to_datetime(["2026-06-01"] * 4),
                       "report_date": pd.to_datetime(["2026-07-20"] * 4),
                       "source": ["finviz", "zacks", "zacks", "finnhub"],
                       "eps_source": ["finviz", "finviz", "zacks", "finnhub"],
                       "rev_source": ["finviz", "zacks", "finviz", "finnhub"]})
    monkeypatch.setattr(eh, "load_earnings_history", lambda *a, **k: df)
    RS.save("EEE", None)
    assert RSW.covered_symbols() >= {"AAA", "BBB", "CCC", "EEE"}
    assert "DDD" not in RSW.covered_symbols()


# ═════════════════════════════════════════════════════════════════════════
# 5.6 the GUI: sweep offer, exclusivity, passer refresh
# ═════════════════════════════════════════════════════════════════════════

class _FakeSettings:
    def __init__(self):
        self._d = {}

    def value(self, key, default=None):
        return self._d.get(key, default)

    def setValue(self, key, val):
        self._d[key] = val


class _Busy:
    def __init__(self, running=True):
        self._r = running

    def isRunning(self):
        return self._r


class _Chk:
    def __init__(self, on):
        self._on = on

    def isChecked(self):
        return self._on


@pytest.fixture
def win(_qapp, store, monkeypatch):
    """Bypass-init MainWindow shell (no _startup, no network)."""
    from trade_scanner_fh.gui import revisions_refresh as RR
    from trade_scanner_fh.gui.main_window import MainWindow
    w = MainWindow.__new__(MainWindow)
    settings = _FakeSettings()
    w._qsettings = lambda: settings
    w._finviz_worker = None
    w._fv_sweep_worker = None
    w._rev_worker = None
    w._rev_passers = None
    w._combined_finviz_skip_set = lambda: set()
    w._finviz_universe_symbols = lambda: ["AAA", "BBB", "CCC", "DDD"]
    w._is_finviz_sweep_due = lambda: False
    lines = []
    w.log_panel = type("L", (), {"write_line": lambda self, s: lines.append(s)})()
    w.status = type("S", (), {"showMessage": lambda self, *a, **k: None})()
    w._lines = lines
    started = []
    monkeypatch.setattr(RR, "start", lambda win_, syms, kind, on_done=None: (
        started.append((list(syms), kind)), on_done and on_done(
            {"done": len(syms), "requested": len(syms)}), _Busy(False))[2])
    w._started = started
    monkeypatch.setattr(RSW, "covered_symbols", lambda: {"AAA", "BBB", "CCC", "DDD"})
    return w


def _age(sym, days):
    RS.save(sym, None)
    t = time.time() - days * 86400
    os.utime(RS.path_for(sym), (t, t))


def test_another_finviz_job_blocks_the_sweep(win, monkeypatch):
    from PyQt6.QtWidgets import QMessageBox
    from trade_scanner_fh.gui import revisions_refresh as RR
    told = []
    monkeypatch.setattr(QMessageBox, "information", staticmethod(
        lambda *a, **k: told.append(a[2])))
    for attr in ("_finviz_worker", "_fv_sweep_worker", "_rev_worker"):
        setattr(win, attr, _Busy())
        assert RR.finviz_job_running(win)
        RR.refresh_menu(win)
        assert "Not started" in told[-1]
        setattr(win, attr, None)
    assert RR.finviz_job_running(win) is None
    assert not win._started


def test_the_real_start_refuses_while_another_finviz_job_runs(win, monkeypatch):
    from trade_scanner_fh.gui import revisions_refresh as RR
    win._fv_sweep_worker = _Busy()
    assert _REAL_START(win, ["AAA"], kind="sweep") is None
    assert win._rev_worker is None
    assert any("not started" in s for s in win._lines)
    assert win._qsettings().value(RR.LAST_RUN_KEY) is None   # no stamp


def _stamp(win, days):
    from trade_scanner_fh.gui import revisions_refresh as RR
    win._qsettings().setValue(RR.LAST_RUN_KEY,
                              (datetime.now() - timedelta(days=days)).isoformat())


def test_the_weekly_offer_follows_the_attribute_sweeps_rules(win, monkeypatch):
    from PyQt6.QtWidgets import QMessageBox
    from trade_scanner_fh.gui import revisions_refresh as RR
    asked = []
    monkeypatch.setattr(QMessageBox, "question", staticmethod(
        lambda *a, **k: (asked.append(a[2]), QMessageBox.StandardButton.No)[1]))
    _stamp(win, 3)
    RR.maybe_prompt_sweep(win)                      # not due: silent
    assert not asked
    _stamp(win, 7)
    win._is_finviz_sweep_due = lambda: True
    RR.maybe_prompt_sweep(win)                      # 10.0.0: that offer includes them
    assert not asked
    win._is_finviz_sweep_due = lambda: False
    win._fv_sweep_worker = _Busy()
    RR.maybe_prompt_sweep(win)                      # due, but finviz is busy
    assert not asked and RR.is_sweep_due(win)
    win._fv_sweep_worker = None
    RR.maybe_prompt_sweep(win)                      # due + stale: offered, declined
    assert asked and "hours" in asked[0] and not win._started
    assert RR.is_sweep_due(win)                     # declining leaves the stamp
    for s in ("AAA", "BBB", "CCC", "DDD"):
        _age(s, 1)
    asked.clear()
    RR.maybe_prompt_sweep(win)                      # due, nothing stale: re-stamp
    assert not asked and not RR.is_sweep_due(win)


def test_accepting_the_offer_starts_the_stalest_first(win, monkeypatch):
    from PyQt6.QtWidgets import QMessageBox
    from trade_scanner_fh.gui import revisions_refresh as RR
    monkeypatch.setattr(QMessageBox, "question", staticmethod(
        lambda *a, **k: QMessageBox.StandardButton.Yes))
    _age("BBB", 30)
    _age("CCC", 8)
    _age("DDD", 1)
    RR.maybe_prompt_sweep(win)
    assert win._started == [(["AAA", "BBB", "CCC"], "sweep")]


@pytest.mark.parametrize("kind, summary, stamped", [
    ("sweep", {"finished": True}, True), ("sweep", {"stopped": True}, False),
    ("sweep", {"aborted": True}, False), ("passers", {"finished": True}, False)])
def test_only_a_finished_sweep_is_stamped(monkeypatch, kind, summary, stamped):
    """10.0.0 (BUG-9.7.2-09): it used to be stamped when it started."""
    from types import SimpleNamespace
    from trade_scanner_fh.gui import revisions_refresh as RR
    seen = []
    monkeypatch.setattr(RR, "stamp_sweep_now", seen.append)
    monkeypatch.setattr(RR, "_say", lambda win, msg: None)
    worker = SimpleNamespace(kind=kind)
    RR._on_done(SimpleNamespace(_rev_worker=worker), worker, summary, None)
    assert bool(seen) is stamped


def _run_params(*keys, **kw):
    p = _params(*keys, **kw)
    return [("1M", p)]


def test_the_passer_refresh_is_skipped_for_a_backdated_end(win):
    from trade_scanner_fh.gui import revisions_refresh as RR
    win.chk_refresh_revisions = _Chk(True)
    win._latest_data_date = lambda: date(2026, 11, 6)
    pl = _run_params("rev_eps_fy")
    tfs_now = [("1M", date(2026, 10, 6), date(2026, 11, 6))]
    tfs_back = [("1M", date(2026, 5, 1), date(2026, 6, 1))]
    assert RR.wanted(win, pl, tfs_now, False)
    assert not RR.wanted(win, pl, tfs_back, False)
    assert any("backdated" in s for s in win._lines)
    assert not RR.wanted(win, pl, tfs_now, True)            # sequenced chunks
    assert not RR.wanted(win, _run_params("sti"), tfs_now, False)
    win.chk_refresh_revisions = _Chk(False)
    assert not RR.wanted(win, pl, tfs_now, False)


def test_pass_one_runs_without_the_revision_families():
    from trade_scanner_fh.gui import revisions_refresh as RR
    p = _params(*NEW, display=False, sti_enabled=True)
    q = RR.without_revisions(p)
    assert not any(R.get(k).is_live(q) for k in NEW) and q.sti_enabled
    assert all(R.get(k).is_live(p) for k in NEW)            # the original is untouched
    names = [n for n, _f in R.build_stages(q)]
    assert not any(n.startswith(("EPS Rev", "Sales Rev", "Fwd P/E")) for n in names)


def test_refresh_then_run_fetches_only_stale_covered_passers(win):
    from trade_scanner_fh.gui import revisions_refresh as RR
    _age("AAA", 20)
    _age("BBB", 2)
    ran = []
    RR.refresh_then_run(win, ["AAA", "BBB", "CCC", "ZZZ"], _run_params("rev_eps_fy"),
                        what="Scan", run=ran.append)
    assert win._started == [(["CCC", "AAA"], "passers")]   # ZZZ not covered, BBB fresh
    assert len(ran) == 1 and "refreshed for 2" in ran[0][0]


def test_the_strictest_max_fetch_age_decides(win):
    from trade_scanner_fh.gui import revisions_refresh as RR
    _age("AAA", 4)
    pl = _run_params("rev_eps_fy", "rev_sales_nq", rev_sales_nq_max_fetch_age=3)
    assert RR.max_fetch_age(pl) == 3
    RR.refresh_then_run(win, ["AAA"], pl, what="Scan", run=lambda n: None)
    assert win._started == [(["AAA"], "passers")]


@pytest.mark.parametrize("choice,expect", [("all", 5), ("cap", 3), ("none", 0)])
def test_above_the_cap_it_asks(win, monkeypatch, choice, expect):
    from trade_scanner_fh.gui import revisions_refresh as RR
    monkeypatch.setattr(config, "ESTIMATE_REVISIONS_PASSER_CAP", 3)
    monkeypatch.setattr(RSW, "covered_symbols", lambda: {f"T{i}" for i in range(5)})
    asked = []
    monkeypatch.setattr(RR, "ask_cap", lambda w, n, cap: (asked.append((n, cap)), choice)[1])
    ran = []
    RR.refresh_then_run(win, [f"T{i}" for i in range(5)], _run_params("rev_eps_fy"),
                        what="Scan", run=ran.append)
    assert asked == [(5, 3)]
    assert (len(win._started[0][0]) if win._started else 0) == expect
    assert len(ran) == 1
    if choice == "none":
        assert "declined" in ran[0][0]


def test_a_stopped_refresh_finishes_the_scan_and_says_so(win, monkeypatch):
    from trade_scanner_fh.gui import revisions_refresh as RR
    holder = {}

    def start(win_, syms, kind, on_done=None):
        w = _Busy()
        w.kind = kind
        w.stop = lambda: holder.setdefault("stopped", True)
        win_._rev_worker = w
        holder["finish"] = lambda: on_done({"done": 1, "requested": len(syms),
                                            "stopped": True})
        return w
    monkeypatch.setattr(RR, "start", start)
    ran = []
    RR.refresh_then_run(win, ["AAA", "BBB"], _run_params("rev_eps_fy"),
                        what="Scan", run=ran.append)
    assert not ran                                   # waiting on the refresh
    assert RR.on_stop(win) and holder["stopped"]
    holder["finish"]()
    assert len(ran) == 1 and "stopped after 1 of 2" in ran[0][0]
    assert "as they stood" in ran[0][0]
    assert win._rev_passers is None


def test_another_finviz_job_means_the_scan_runs_on_stored_data(win, monkeypatch):
    from trade_scanner_fh.gui import revisions_refresh as RR
    monkeypatch.setattr(RR, "start", lambda *a, **k: None)
    ran = []
    RR.refresh_then_run(win, ["AAA"], _run_params("rev_eps_fy"), what="Lookup",
                        run=ran.append)
    assert len(ran) == 1 and "another finviz job" in ran[0][0]


def test_the_scan_and_lookup_entry_points_route_through_the_refresh():
    import inspect
    from trade_scanner_fh.gui.main_window import MainWindow
    src = inspect.getsource(MainWindow._run_scan)
    assert "revisions_refresh.wanted" in src and "start_scan_prepass" in src
    src = inspect.getsource(MainWindow._run_lookup)
    assert "revisions_refresh.refresh_then_run" in src
    assert "revisions_refresh.on_stop" in inspect.getsource(MainWindow._stop_scan)


def test_the_passer_refresh_option_round_trips_through_a_preset():
    import inspect
    from trade_scanner_fh.gui.main_window import MainWindow
    assert '"refresh_revisions_passers": self.chk_refresh_revisions.isChecked()' in \
        inspect.getsource(MainWindow._save_preset)
    # v9.0.0 Phase 8: the restore moved into `_apply_preset_data`, which
    # `_load_preset` calls (Run From Spec applies a spec through it too).
    assert "self._apply_preset_data(data)" in inspect.getsource(MainWindow._load_preset)
    assert 'data.get("refresh_revisions_passers", False)' in \
        inspect.getsource(MainWindow._apply_preset_data)
