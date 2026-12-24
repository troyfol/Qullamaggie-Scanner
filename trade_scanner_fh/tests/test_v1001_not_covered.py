"""10.0.1: put a source's not-covered tickers on its own skip list, from the
finished-jobs window or in the app; share classes at Zacks; the progress window
stays when its file can't be read for a moment. No test reaches a site.
"""
from __future__ import annotations

import json
import subprocess
import sys
import threading
import time
from datetime import date, datetime, timedelta
from pathlib import Path

import pandas as pd
import pytest
from PyQt6.QtCore import Qt
from PyQt6.QtWidgets import QMessageBox

from trade_scanner_fh import asks, config, job_progress as jp, single_instance
from trade_scanner_fh import earnings_history as eh
from trade_scanner_fh import not_covered as nc
from trade_scanner_fh import refresh as R
from trade_scanner_fh import refresh_state as RS
from trade_scanner_fh import skiplists as sl
from trade_scanner_fh import zacks_scraper as zs
from trade_scanner_fh.gui.main_window import MainWindow

from .test_v100_zacks import (
    EMPTY, RECENT, Reply, Site, _fill, _history, unknown)
from .test_v94_refresh_engine import world  # noqa: F401  (fixture)
from .test_v95_job_progress import win  # noqa: F401  (fixture)

# The conftest turns it off in every test; the one that uses it has no real worker.
START_UPDATE = MainWindow._load_universe_and_update
TODAY = date.today()
OLD = TODAY - timedelta(days=60)


def _entries(name):
    path, fmt, label = sl.FILES[name]
    return sl.BlacklistManager(path(), fmt=fmt, label=label).load_entries()


def _write(name, entries):
    path, fmt, label = sl.FILES[name]
    sl.BlacklistManager(path(), fmt=fmt, label=label).save_entries(entries)


# ── share classes at Zacks ─────────────────────────────────────────────────

@pytest.mark.parametrize("ours, theirs", [
    ("BRK-B", "BRK.B"), ("BF-A", "BF.A"), ("UHAL-B", "UHAL.B"), ("AAPL", "AAPL"),
    ("BRK.B", "BRK.B"), ("MITT-PD", "MITT-PD"), ("NPWR-WT", "NPWR-WT"), ("MITT$D", "MITT$D")])
def test_zacks_is_asked_under_its_own_name(ours, theirs):
    assert zs.zacks_symbol(ours) == theirs


def test_the_request_uses_it_and_the_answer_keeps_ours(tmp_parquets, monkeypatch):
    site = Site(monkeypatch, {"BRK-B": unknown("BRK-B")})
    _run, out = _fill(["BRK-B", "AAA"])
    assert site.asked() == ["BRK.B", "AAA"] and out["filled"] == 2
    assert set(eh.load_earnings_history()["ticker"]) == {"BRK-B", "AAA"}


def test_share_classes_on_the_list_are_asked_about_once(tmp_parquets, monkeypatch):
    from trade_scanner_fh import data_engine
    names = ["BRK-B", "BF-B", "MOG-A", "AAA"]
    _history([(t, "finviz", RECENT) for t in names])
    _write("zacks", {"BRK-B": (TODAY, "unknown"), "BF-B": (TODAY, "not_found"),
                     "MOG-A": (OLD, "manual"), "AAA": (TODAY, "unknown")})
    monkeypatch.setattr(data_engine, "still_trading", lambda syms, **k: set(syms))
    path = sl.FILES["zacks"][0]()

    def doubts(source="zacks"):
        return set(asks.doubtful(source, path, "x", universe=names, cap=9))
    assert doubts() == {"BRK-B", "BF-B"}, "however new; not the owner's own, not the others"
    assert doubts("finviz") == set()
    RS.set_stamp(RS.ZACKS_SHARE_CLASSES)
    assert doubts() == set()


@pytest.mark.parametrize("answers, doubts, stamped", [
    ({}, ("BRK-B",), True), ({"BRK.B": Reply(EMPTY)}, ("BRK-B",), True),
    ({"BRK.B": Reply("x", 503)}, ("BRK-B",), False), ({}, ("DDD",), False), ({}, (), False)])
def test_the_once_is_over_when_zacks_answered(tmp_parquets, monkeypatch, answers, doubts, stamped):
    Site(monkeypatch, answers)
    _write("zacks", {t: (TODAY, "unknown") for t in doubts})
    run = R.Run("earnings", R.Options())
    R._source_fill(run, "zacks", ["AAA", *doubts], set(), mode="targeted", doubts=tuple(doubts))
    assert bool(RS.get_stamp(RS.ZACKS_SHARE_CLASSES)) is stamped


# ── the progress window ────────────────────────────────────────────────────

def test_one_empty_look_does_not_close_the_window(win):  # noqa: F811
    from trade_scanner_fh.gui import progress_window as pw
    a = jp.start("A", ["refresh"])
    a.begin("Prices")
    w = win()
    w.poll()
    assert pw.EMPTY_LOOKS >= 3
    real, w._read = w._read, lambda: []
    for _ in range(3):                                   # never enough in a row
        for _ in range(pw.EMPTY_LOOKS - 1):
            w.poll()
        assert list(w.cards) == [a.id] and not w.ended and not w.lbl_empty.isVisibleTo(w)
        w._read = real
        w.poll()
        w._read = lambda: []
    for _ in range(pw.EMPTY_LOOKS):
        w.poll()
    assert w.ended == [1]
    a.finish(ok=True)


def test_a_window_with_nothing_to_show_still_ends_at_once(win):  # noqa: F811
    w = win()
    w.poll()
    assert w.ended == [1]


def test_a_file_being_replaced_is_read_a_moment_later(tmp_path, monkeypatch):
    p = tmp_path / "x.json"
    p.write_text(json.dumps({"id": "x"}), encoding="utf-8")
    real, calls = Path.read_text, []
    assert jp.READ_TRIES >= 3, "one look more isn't enough: 2% of them came back empty"

    def busy(self, *a, **k):
        calls.append(1)
        if len(calls) < jp.READ_TRIES:
            raise PermissionError("in use")
        return real(self, *a, **k)
    monkeypatch.setattr(Path, "read_text", busy)
    assert jp._read(p) == {"id": "x"} and len(calls) == jp.READ_TRIES
    calls.clear()
    monkeypatch.setattr(Path, "read_text", lambda *a, **k: calls.append(1) or "{half")
    assert jp._read(p) is None and len(calls) == jp.READ_TRIES
    monkeypatch.setattr(Path, "read_text", real)
    monkeypatch.setattr(jp.time, "sleep", lambda s: pytest.fail("a missing file needs no wait"))
    assert jp._read(tmp_path / "gone.json") is None


# ── the lists' files ───────────────────────────────────────────────────────

def test_added_by_hand(tmp_parquets):
    _write("zacks", {"AUTO": (OLD, "not_found"), "MINE": (OLD, "manual"), "KEEP": (OLD, "empty")})
    assert sl.add_manual("zacks", ["new", "NEW", "AUTO", "MINE", " ", "BRK–B"]) == (
        ["BRK-B", "NEW"], ["AUTO"])
    got = _entries("zacks")
    assert got["NEW"] == got["AUTO"] == got["BRK-B"] == (TODAY, "manual")
    assert got["MINE"] == (OLD, "manual") and got["KEEP"] == (OLD, "empty") and len(got) == 5


def test_the_blacklist_keeps_its_one_line(tmp_parquets):
    config.data_path("blacklist.txt").write_text("ZZZ, AAA", encoding="utf-8")
    assert sl.add_manual("ohlcv", ["BBB", "AAA"]) == (["BBB"], [])
    assert config.data_path("blacklist.txt").read_text(encoding="utf-8") == "AAA, BBB, ZZZ"


def test_an_unreadable_list_is_left_alone(tmp_parquets, monkeypatch):
    _write("finviz", {"AAA": (OLD, "empty")})
    before = config.FINVIZ_BLACKLIST_FILE.read_text(encoding="utf-8")
    real = Path.read_text
    monkeypatch.setattr(sl, "READ_BACKOFF_SEC", 0)
    monkeypatch.setattr(Path, "read_text", lambda self, *a, **k: (_ for _ in ()).throw(
        PermissionError("held")) if self.name == "finviz_blacklist.txt" else real(self, *a, **k))
    with pytest.raises(OSError):
        sl.add_manual("finviz", ["BBB"])
    monkeypatch.setattr(Path, "read_text", real)
    assert config.FINVIZ_BLACKLIST_FILE.read_text(encoding="utf-8") == before


ADDER = """
import sys
from pathlib import Path
from trade_scanner_fh import config
config.DATA_DIR = Path(sys.argv[1])
config.FINVIZ_BLACKLIST_FILE = config.DATA_DIR / "finviz_blacklist.txt"
from trade_scanner_fh import skiplists as sl
for i in range(25):
    sl.add_manual("finviz", ["%s%d" % (sys.argv[2], i)])
"""


@pytest.mark.skipif(sys.platform != "win32", reason="a Windows mutex")
def test_two_processes_and_two_threads_lose_nothing(tmp_parquets):
    root = str(Path(config.__file__).resolve().parents[1])
    procs = [subprocess.Popen([sys.executable, "-c", ADDER, str(tmp_parquets), who], cwd=root)
             for who in ("P", "Q")]

    def add(who):
        for i in range(25):
            sl.add_manual("finviz", [f"{who}{i}"])
    threads = [threading.Thread(target=add, args=(w,)) for w in ("X", "Y")]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert [p.wait(60) for p in procs] == [0, 0]
    assert set(_entries("finviz")) == {f"{w}{i}" for w in "PQXY" for i in range(25)}


@pytest.mark.skipif(sys.platform != "win32", reason="a Windows mutex")
def test_a_turn_is_waited_for_and_never_blocks_for_good(tmp_path):
    had, go = [], threading.Event()

    def holder():
        with single_instance.turn(tmp_path) as ok:
            had.append(ok)
            go.wait(10)
    t = threading.Thread(target=holder)
    t.start()
    while not had:
        time.sleep(0.01)
    with single_instance.turn(tmp_path, timeout_sec=0.05) as ok:
        assert had == [True] and ok is False
    go.set()
    t.join()
    with single_instance.turn(tmp_path) as ok, single_instance.turn(tmp_path) as again:
        assert ok and again, "free again, and the same thread may nest"


# ── the app, while the other window changes a file ─────────────────────────

@pytest.fixture
def mw(_qapp, tmp_parquets, monkeypatch):
    from trade_scanner_fh.gui import skip_sync
    from trade_scanner_fh.gui.main_window import MainWindow
    w = MainWindow.__new__(MainWindow)
    w.lines = []
    w.log_panel = type("P", (), {"write_line": lambda self, s: w.lines.append(s)})()
    w._log_error = lambda *a, **k: None
    w._skip_reasons = {}
    w._ohlcv_error_tickers = []
    w._etf_adr_auto_skip_set = lambda: set()
    _write("zacks", {"AAA": (OLD, "empty"), "BBB": (OLD, "empty")})
    _write("ohlcv", {"DEAD": (None, "")})
    for name in skip_sync.LISTS:
        skip_sync.load(w, name)
    return w


def test_what_the_other_window_added_survives_the_apps_save(mw):
    mw._zacks_blacklist.add("CCC")                       # the app's own, not saved yet
    sl.add_manual("zacks", ["NEW"])
    sl.remove_entries(*_file("zacks"), ["AAA"])
    mw._save_zacks_blacklist()
    assert set(_entries("zacks")) == {"BBB", "CCC", "NEW"} == mw._zacks_blacklist
    assert _entries("zacks")["NEW"][1] == "manual" and _entries("zacks")["CCC"][1] == "unknown"


def _file(name):
    path, _fmt, label = sl.FILES[name]
    return path(), label


def test_what_the_app_took_off_stays_off(mw):
    sl.add_manual("zacks", ["NEW"])
    mw._zacks_blacklist = mw._zacks_blacklist - {"BBB"}   # an edit of the list
    mw._save_zacks_blacklist()
    assert set(_entries("zacks")) == {"AAA", "NEW"}
    mw._zacks_blacklist = mw._zacks_blacklist - {"NEW"}
    mw._save_zacks_blacklist()
    assert set(_entries("zacks")) == {"AAA"}, "what was taken over can be taken off again"


@pytest.mark.parametrize("name, combined", [
    ("zacks", "_zacks_skip_set"), ("finviz", "_combined_finviz_skip_set"),
    ("finnhub", "_combined_finnhub_skip_set"),
    ("finviz_snapshot", "_combined_finviz_snapshot_skip_set")])
def test_the_next_fill_already_skips_it(mw, name, combined):
    assert "NEW" not in getattr(mw, combined)()
    sl.add_manual(name, ["NEW"])
    assert "NEW" in getattr(mw, combined)()
    sl.add_manual("ohlcv", ["WORSE"])
    assert {"NEW", "WORSE", "DEAD"} <= getattr(mw, combined)()


def test_the_blacklist_too(mw):
    sl.add_manual("ohlcv", ["NEW"])
    mw._blacklist.add("OWN")
    mw._save_blacklist()
    assert set(_entries("ohlcv")) == {"DEAD", "NEW", "OWN"}


class _Asked(Exception):
    """A worker would have started; what it was given is noted."""


@pytest.mark.parametrize("start", [
    "_load_universe_and_update", "_refresh_missing_only", "_bulk_fill_sectors",
    "_targeted_fill_sectors", "_bulk_fill_earnings", "_targeted_fill_earnings",
    "_kick_off_nasdaq_auto_refresh", "_start_yahoo_dates_chain", "_kick_off_smart_refresh",
    "_run_earnings_smart_refresh_now"])
def test_the_apps_own_updates_know_the_blacklist_as_it_is_now(mw, monkeypatch, start):
    """The other window wrote it while the app was open."""
    from unittest.mock import MagicMock
    from trade_scanner_fh import yahoo_fill
    from trade_scanner_fh.gui import main_window
    from trade_scanner_fh.gui.earnings_coordinator import EarningsRefreshCoordinator
    given = []

    def worker(symbols, skip=(), **_k):
        given.append(set(symbols) - set(skip))
        raise _Asked
    for name in ("UpdateWorker", "SectorFillWorker", "EarningsFillWorker"):
        monkeypatch.setattr(main_window, name, worker)
    monkeypatch.setattr(eh, "find_smart_refresh_candidates", worker)
    monkeypatch.setattr(yahoo_fill, "find_stale_yahoo_dated_tickers", worker)
    monkeypatch.setattr(main_window, "load_universe", lambda: pd.DataFrame({"symbol": ["AAA", "NEW"]}))
    monkeypatch.setattr(main_window, "cached_symbols", set)
    for name in ("status", "_update_label", "_report_suspect_sessions", "_start_worker",
                 "_backoff_enabled_ref", "_earn_threads_active", "_universe_df"):
        setattr(mw, name, MagicMock(return_value=None))
    mw._backoff_threshold = mw._backoff_wait = mw._max_retries = 1
    mw._update_worker = mw._sector_worker = mw._earnings_worker = None
    mw._get_universe_symbols = lambda: ["AAA", "NEW"]
    monkeypatch.setattr(config, "REFERENCE_TICKERS", [])
    sl.add_manual("ohlcv", ["NEW"])
    on = mw if hasattr(main_window.MainWindow, start) and start.startswith((
        "_load", "_refresh", "_bulk", "_targeted")) else EarningsRefreshCoordinator.__new__(
        EarningsRefreshCoordinator)
    if on is not mw:
        on.win = mw
    try:
        START_UPDATE(mw, True) if start.startswith("_load") else getattr(on, start)()
    except _Asked:
        pass
    assert given == [{"AAA"}]


@pytest.mark.parametrize("name", ["ohlcv", "zacks"])
def test_a_spot_fill_knows_it_too(mw, monkeypatch, name):
    from trade_scanner_fh.gui import main_window
    said = []
    mw._info_plain = lambda title, *_a: said.append(title)
    monkeypatch.setattr(main_window.QInputDialog, "getText", lambda *a, **k: ("NEW", True))
    monkeypatch.setattr(zs, "has_zacks_cookies", lambda: True)
    mw._zacks_worker = mw._earnings_worker = None
    sl.add_manual(name, ["NEW"])
    (mw._spot_fill_zacks if name == "zacks" else mw._spot_fill_yahoo)()
    assert said and "kipped" in said[0]


def test_an_unreadable_file_changes_nothing_in_the_app(mw, monkeypatch):
    from trade_scanner_fh.gui import skip_sync
    sl.add_manual("zacks", ["NEW"])
    monkeypatch.setattr(sl, "READ_BACKOFF_SEC", 0)
    real = Path.read_text
    monkeypatch.setattr(Path, "read_text", lambda self, *a, **k: (_ for _ in ()).throw(
        PermissionError("held")))
    assert skip_sync.take_over(mw, "zacks") == (set(), set())
    assert mw._zacks_blacklist == {"AAA", "BBB"}
    monkeypatch.setattr(Path, "read_text", real)
    mw._save_zacks_blacklist()
    assert set(_entries("zacks")) == {"AAA", "BBB", "NEW"}


def test_typed_into_the_editor_is_by_hand(mw, monkeypatch):
    from PyQt6.QtWidgets import QTextEdit
    from trade_scanner_fh.gui import main_window, source_fills

    class Dialog(main_window.QDialog):
        def __init__(self, _parent):
            super().__init__()

        def exec(self):
            sl.add_manual("zacks", ["MEANWHILE"])
            box = self.findChild(QTextEdit)
            assert box.toPlainText().split() == ["AAA", "BBB", "BEFORE"]
            box.setPlainText("BBB\nBEFORE\nTYPED")
            return self.DialogCode.Accepted
    monkeypatch.setattr(main_window, "QDialog", Dialog)
    sl.add_manual("zacks", ["BEFORE"])
    mw._skip_reasons = {"zacks": {"AAA": "manual"}}
    source_fills.edit_skip_list(mw, "zacks")
    got = _entries("zacks")
    assert set(got) == {"BBB", "BEFORE", "TYPED", "MEANWHILE"} and got["TYPED"][1] == "manual"
    mw._zacks_blacklist.add("AAA")                       # the app puts it back: not the owner's
    mw._save_zacks_blacklist()
    assert _entries("zacks")["AAA"][1] == "unknown"


def test_the_failure_dialogs_choice_is_by_hand(mw, monkeypatch):
    monkeypatch.setattr(QMessageBox, "information", lambda *a, **k: None)
    mw._add_to_source_skip_list("finviz", ["PICKED"])
    assert _entries("finviz")["PICKED"] == (TODAY, "manual")


# ── a finished run ─────────────────────────────────────────────────────────

T = datetime(2026, 12, 24, 0, 38, 57)


def _run_entry(sources, *, failed=(), **rec):
    rec = {"job": "Daily refresh", "started": T.isoformat(),
           "finished": (T + timedelta(hours=3)).isoformat(), "exit_code": 0, "ok": True, **rec}
    return {"path": "p", "record": rec, "finished": datetime.fromisoformat(rec["finished"]),
            "output": {"steps": [
                {"name": "ohlcv", "title": "OHLCV update", "status": "ok",
                 "counts": {"updated": 5, "failed": list(failed)}},
                {"name": "earnings", "title": "Earnings", "status": "ok",
                 "counts": {"due": 9, "sources": sources}}]}}


def test_a_refresh_writes_down_every_ticker_not_covered(tmp_parquets, monkeypatch):
    names = [f"N{i:02d}" for i in range(40)]
    Site(monkeypatch, {**{n: unknown(n) for n in names}, "E1": Reply(EMPTY), "BAD": Reply("x", 503),
                       "GONE": Reply("x", 404)})
    _run, out = _fill(names + ["E1", "BAD", "GONE", "OKAY"])
    assert len(out["failures"]["not_found"]) == 25, "what the account names stays short"
    assert set(out["not_covered"]) == {*names, "E1", "GONE"}, "not the server error"
    got = nc.of_run(_run_entry({"zacks": out}))["zacks"]
    assert got["N39"] == "doesn't know the symbol" and got["E1"] == "no earnings numbers"
    assert got["GONE"] == "HTTP 404" and "BAD" not in got
    _run, out = _fill(["OKAY"])
    assert "not_covered" not in out


def test_of_run_reads_each_source_and_the_prices():
    got = nc.of_run(_run_entry(
        {"finviz": {"not_covered": {"BBB": "empty"}}, "zacks": {"not_covered": {"AAA": "HTTP 404"}},
         "finnhub": {"filled": 3}, "other": {"not_covered": {"X": "empty"}}}, failed=["GNT$A"]))
    assert list(got) == ["zacks", "finviz", "ohlcv"]
    assert got == {"zacks": {"AAA": "HTTP 404"}, "finviz": {"BBB": "nothing on file there"},
                   "ohlcv": {"GNT$A": nc.NO_PRICES}}
    single = _run_entry({})
    single["output"]["steps"][1]["counts"] = {"source": "zacks", "not_covered": {"AAA": "empty"}}
    assert set(nc.of_run(single)) == {"zacks"}, "`refresh zacks` has no list of sources"
    assert nc.of_run({"record": {}, "output": None}) == {}


@pytest.mark.parametrize("after, full", [(timedelta(hours=1), True), (timedelta(hours=3, minutes=2), True),
                                         (timedelta(hours=-1), False), (timedelta(hours=20), False)])
def test_a_run_from_before_uses_the_failure_file_of_the_same_run(tmp_parquets, after, full):
    eh.write_source_failures("zacks", {"not_found": ["AAA", "BBB", "CCC"], "blocked": ["XXX"]},
                             {"AAA": zs.UNKNOWN_SYMBOL}, run_at=T + after)
    got = nc.of_run(_run_entry({"zacks": {"failures": {"not_found": ["AAA", "BBB"], "blocked": ["XXX"]}}}))
    assert set(got["zacks"]) == ({"AAA", "BBB", "CCC"} if full else {"AAA", "BBB"})


def test_latest_in_the_app(tmp_parquets, monkeypatch):
    assert nc.latest() == {}
    eh.write_source_failures("finviz", {"empty": ["AAA"], "network": ["NET"]}, {})
    asks.after_fill("zacks", answered_for=[], filled=[])
    _history([("NKE", "finviz", RECENT)])
    asks.empty_answer("zacks", "NKE")
    assert nc.latest(price_errors=["DEAD"]) == {
        "zacks": {"NKE": "had nothing yet"}, "finviz": {"AAA": "nothing on file there"},
        "ohlcv": {"DEAD": nc.NO_PRICES}}
    from trade_scanner_fh import job_report
    runs = [_run_entry({}, failed=["OLDER"]), _run_entry({}, failed=["NEWER"]),
            {"record": {}, "output": {"steps": [{"name": "earnings"}]}}]
    monkeypatch.setattr(job_report, "unseen", lambda **k: runs)
    assert nc.latest()["ohlcv"] == {"NEWER": nc.NO_PRICES}


def test_the_rows_say_what_helps_to_decide(tmp_parquets):
    _history([("NKE", "finviz", RECENT), ("OLDCO", "finviz", pd.Timestamp(TODAY) - pd.Timedelta(days=400)),
              ("LISTED", "finviz", RECENT)])
    _write("zacks", {"LISTED": (OLD, "unknown"), "MINE": (OLD, "manual")})
    rows = nc.rows("zacks", dict.fromkeys(["NKE", "OLDCO", "FUND", "MINE", "LISTED"], "x"))
    assert [r.ticker for r in rows] == ["FUND", "OLDCO", "NKE", "MINE", "LISTED"]
    by = {r.ticker: r for r in rows}
    assert [r.ticker for r in rows if nc.suggested("zacks", r)] == ["FUND", "OLDCO"]
    assert by["NKE"].lately and by["NKE"].reported == RECENT.date() and by["FUND"].reported is None
    assert by["LISTED"].on_list == nc.APPS and by["LISTED"].can_add
    assert by["MINE"].on_list == nc.YOURS and not by["MINE"].can_add


def test_a_quarters_end_is_not_shown_as_a_report_date(tmp_parquets):
    """Finnhub's rows often have only that, and it can still be to come."""
    _history([("GMHS", "zacks", RECENT), ("GMHS", "finnhub", RECENT + pd.Timedelta(days=60)),
              ("ONLY", "finnhub", RECENT)])
    df = pd.read_parquet(config.EARNINGS_HISTORY_PARQUET)
    df["report_date_proxy"] = pd.array([None, True, True], dtype="object")
    df.to_parquet(config.EARNINGS_HISTORY_PARQUET)
    by = {r.ticker: r for r in nc.rows("zacks", {"GMHS": "x", "ONLY": "x"})}
    assert by["GMHS"].reported == RECENT.date() and by["ONLY"].reported is None
    assert by["GMHS"].lately and by["ONLY"].lately, "they do report"


def test_prices_are_never_ticked_for_you(tmp_parquets, monkeypatch):
    config.data_path("blacklist.txt").write_text("BAD", encoding="utf-8")
    monkeypatch.setattr(nc, "_last_price", lambda t: date(2026, 1, 2) if t == "AAA" else None)
    rows = nc.rows("ohlcv", {"AAA": "x", "BAD": "x", "BBB": "x"})
    assert [(r.ticker, r.last_price, r.on_list) for r in rows] == [
        ("AAA", date(2026, 1, 2), ""), ("BBB", None, ""), ("BAD", None, nc.YOURS)]
    assert not any(nc.suggested("ohlcv", r) for r in rows)


def test_added_ones_are_not_waited_for_any_more(tmp_parquets):
    _history([("NKE", "finviz", RECENT)])
    asks.empty_answer("zacks", "NKE")
    asks.empty_answer("finviz", "NKE")
    asks.after_fill("zacks", answered_for=[], owing=["NKE", "ELSE"])
    assert nc.add("zacks", ["NKE"]) == (["NKE"], [])
    assert asks.asked_before("zacks") == set() and asks.owed("zacks") == ["ELSE"]
    assert asks.asked_before("finviz") == {"NKE"}, "each source has its own list"
    assert set(_entries("zacks")) == {"NKE"} and not _entries("finviz")


def test_a_running_refresh_does_not_undo_it(tmp_parquets):
    _write("zacks", {"DDD": (OLD, "unknown"), "EEE": (OLD, "unknown")})
    run = R.Run("earnings", R.Options())
    run.drop_skip("zacks", "DDD")
    run.drop_skip("zacks", "EEE")
    run.add_skip("zacks", "FFF", "not_found")
    sl.add_manual("zacks", ["DDD", "FFF", "GGG"])        # the owner, meanwhile
    run.save_skips()
    got = _entries("zacks")
    assert set(got) == {"DDD", "FFF", "GGG"} and {v[1] for v in got.values()} == {"manual"}


# ── the list with the ticks ────────────────────────────────────────────────

def _row(t, **k):
    return nc.Row(t, "said", **k)


@pytest.fixture
def panel(_qapp, monkeypatch):
    from trade_scanner_fh.gui.not_covered_dialog import SourcePanel
    asked, added = [], []
    answers = {"reply": QMessageBox.StandardButton.Yes}
    monkeypatch.setattr(QMessageBox, "question",
                        lambda *a, **k: asked.append(a[2]) or answers["reply"])
    monkeypatch.setattr(QMessageBox, "warning", lambda *a, **k: asked.append(a[2]))
    rows = [_row("AAA"), _row("BBB"), _row("NKE", lately=True, reported=TODAY),
            _row("APP", on_list=nc.APPS), _row("MINE", on_list=nc.YOURS)]

    def make(source="zacks", add=None):
        p = SourcePanel(source, {}, rows=lambda s, t: list(rows),
                        add=add or (lambda s, t: added.append((s, t)) or (t, [])))
        p.asked, p.done, p.answers = asked, added, answers
        return p
    return make


def _tick(p, ticker, on=True):
    for i in range(p.table.rowCount()):
        if p.table.item(i, 0).text() == ticker:
            p.table.item(i, 0).setCheckState(Qt.CheckState.Checked if on else Qt.CheckState.Unchecked)


def test_the_suggested_are_ticked_and_added_without_a_question(panel):
    p = panel()
    assert p.ticked() == ["AAA", "BBB"] and p.btn_add.text() == "Add 2 to the Zacks skip list"
    assert "do report earnings" in p.lbl_note.text()
    _tick(p, "BBB", False)
    got = []
    p.added.connect(lambda *a: got.append(a))
    assert p.add_ticked() and p.done == [("zacks", ["AAA"])] and not p.asked
    assert got == [("zacks", 1)] and p.lbl_done.text() == "Added 1 to the Zacks skip list."


def test_a_company_that_reports_takes_a_second_look(panel):
    p = panel()
    p.btn_all.click()
    assert p.ticked() == ["AAA", "APP", "BBB", "NKE"], "the owner's own can't be ticked"
    p.answers["reply"] = QMessageBox.StandardButton.No
    assert not p.add_ticked() and not p.done and "NKE" in p.asked[0] and "AAA" not in p.asked[0]
    p.answers["reply"] = QMessageBox.StandardButton.Yes
    assert p.add_ticked() and p.done == [("zacks", ["AAA", "APP", "BBB", "NKE"])]
    p.btn_none.click()
    assert p.ticked() == [] and not p.btn_add.isEnabled() and not p.add_ticked()
    p.btn_suggested.click()
    assert p.ticked() == ["AAA", "BBB"] and p.copy() == "AAA, BBB"


def test_the_blacklist_always_asks(panel):
    p = panel("ohlcv")
    assert p.ticked() == [] and not p.btn_add.isEnabled() and p.btn_suggested.isHidden()
    _tick(p, "AAA")
    p.answers["reply"] = QMessageBox.StandardButton.No
    assert not p.add_ticked() and not p.done and "prices included" in p.asked[0]


def test_a_list_that_cannot_be_written_says_so(panel):
    p = panel(add=lambda s, t: (_ for _ in ()).throw(OSError("disk full")))
    assert not p.add_ticked() and "disk full" in p.asked[0] and "Nothing was changed" in p.asked[0]
    assert p.lbl_done.isHidden() and p.ticked() == ["AAA", "BBB"]


def _column(p, col):
    return [p.table.item(i, col).text() for i in range(p.table.rowCount())]


def test_the_list_opens_with_the_ones_to_add_on_top(panel):
    p = panel()
    order = ["AAA", "BBB", "NKE", "APP", "MINE"]
    assert _column(p, 0) == order
    p.table.sortItems(0, Qt.SortOrder.DescendingOrder)
    assert _column(p, 0) == ["NKE", "MINE", "BBB", "APP", "AAA"]
    p.reload()
    assert _column(p, 0) == order
    assert _column(p, 2) == ["none", "none", f"{TODAY.isoformat()} (recent)", "none", "none"]
    boxes = [p.table.item(i, 0).data(Qt.ItemDataRole.CheckStateRole) is not None for i in range(5)]
    assert boxes == [True, True, True, True, False], "nothing to tick on the user's own"


def test_a_report_without_a_real_date(_qapp):
    from trade_scanner_fh.gui.not_covered_dialog import SourcePanel
    p = SourcePanel("zacks", {}, rows=lambda s, t: [_row("ONLY", lately=True)])
    assert _column(p, 2) == ["recent"] and p.ticked() == []


def test_ticks_follow_a_sorted_table(panel):
    p = panel()
    p.table.sortItems(0, Qt.SortOrder.DescendingOrder)
    assert p.ticked() == ["AAA", "BBB"]
    _tick(p, "NKE")
    assert p.ticked() == ["AAA", "BBB", "NKE"]


def test_the_finished_jobs_window_adds_to_the_real_list(_qapp, tmp_parquets, monkeypatch):
    from trade_scanner_fh.gui import not_covered_dialog as nd
    from trade_scanner_fh.gui.report_window import RunCard
    entry = _run_entry({"zacks": {"not_covered": {"AAA": "empty", "BBB": "empty"}},
                        "finviz": {"not_covered": {"CCC": "empty"}}}, failed=["GNT$A"])
    card = RunCard(entry)
    assert [b.text() for b in card.skip_buttons.values()] == [
        "Zacks: 2 not covered…", "Finviz: 1 not covered…", "Prices: 1 without prices…"]
    shown = []

    def exec_(self):
        shown.append(self)
        self.tabs.currentWidget().add_ticked()
        return 0
    monkeypatch.setattr(nd.NotCoveredDialog, "exec", exec_)
    card.skip_buttons["finviz"].click()
    assert set(_entries("finviz")) == {"CCC"} and not _entries("zacks")
    assert list(shown[0].panels) == ["zacks", "finviz", "ohlcv"]
    card.skip_buttons["zacks"].click()
    assert set(_entries("zacks")) == {"AAA", "BBB"}
    assert RunCard(_run_entry({"zacks": {"filled": 3}})).skip_buttons == {}


def test_a_run_that_cannot_be_read_still_has_its_card(_qapp, tmp_parquets, monkeypatch):
    from trade_scanner_fh.gui.report_window import RunCard
    monkeypatch.setattr(nc, "of_run", lambda e: None.steps)     # a record not as expected
    assert RunCard(_run_entry({})).skip_buttons == {}


def test_the_apps_menu_shows_and_adds(mw, monkeypatch):
    from trade_scanner_fh.gui import not_covered_dialog as nd
    told, shown = [], []
    monkeypatch.setattr(QMessageBox, "information", lambda *a, **k: told.append(a[2]))
    mw._show_not_covered()
    assert told and not shown
    eh.write_source_failures("zacks", {"not_found": ["NEW"]}, {})
    mw._ohlcv_error_tickers = ["GNT$A"]

    class Dialog:
        def __init__(self, found, *, add, parent):
            shown.append((found, add("zacks", ["NEW", "AAA"])))

        def exec(self):
            return 0
    monkeypatch.setattr(nd, "NotCoveredDialog", Dialog)
    mw._show_not_covered()
    assert shown == [({"zacks": {"NEW": "not found"}, "ohlcv": {"GNT$A": nc.NO_PRICES}},
                      (["NEW"], ["AAA"]))]
    assert mw._zacks_blacklist == {"AAA", "BBB", "NEW"} and "1 ticker(s) added by hand" in mw.lines[-1]
    assert _entries("zacks")["AAA"] == (TODAY, "manual")
