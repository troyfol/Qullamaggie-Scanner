"""10.0.0 (BUG-9.7.2-12): a ticker list made while a source was missing keeps
that source's tickers and is fetched again the next day; NA is a ticker."""
from __future__ import annotations

import json
import os
import time
from datetime import datetime, timedelta

import pandas as pd
import pytest
import requests

from trade_scanner_fh import config, net, refresh
from trade_scanner_fh import ticker_universe as tu

TRADED = ("Nasdaq Traded|Symbol|Security Name|Listing Exchange|Market Category|ETF|"
          "Test Issue|NASDAQ Symbol\n")
LISTED = "Symbol|Security Name|Market Category|Test Issue\n"
OTHER = "ACT Symbol|Security Name|Exchange|Test Issue\n"


class Sources:
    """The five files; `down` names the ones that fail."""

    def __init__(self):
        self.traded = [("AAPL", "Apple", "N"), ("SPY", "SPDR S&P 500", "Y"),
                       ("NA", "Nano Labs Ltd - Class A", "N"), ("BRK.B", "Berkshire", "N")]
        self.other = ["AAPL", "SPY", "ONLYOTHER"]
        self.github = {"AAPL", "HUB"}
        self.sec = {"AAPL", "SECA", "SECB", "BRK-B"}
        self.down, self.asked = set(), []

    def file(self, name):
        self.asked.append(name)
        if name in self.down:
            raise requests.ConnectionError("down")
        if name == "nasdaqtraded.txt":
            return TRADED + "".join(f"Y|{s}|{n}|Q|G|{e}|N|{s}\n" for s, n, e in self.traded) \
                + "File Creation Time: x"
        if name == "nasdaqlisted.txt":
            return LISTED + "AAPL|Apple|Q|N\n"
        return OTHER + "".join(f"{s}|{s} Inc|N|N\n" for s in self.other)

    def get(self, url, **k):
        name = "github" if url == config.GITHUB_TICKERS_URL else "sec"
        self.asked.append(name)
        if name in self.down:
            raise requests.ConnectionError("down")
        body = "\n".join(sorted(self.github)) if name == "github" else json.dumps(
            {str(i): {"ticker": t} for i, t in enumerate(sorted(self.sec))})

        class R:
            def raise_for_status(self):
                pass

            def iter_content(self, chunk_size):
                yield body.encode()
        return R()


@pytest.fixture
def src(tmp_path, monkeypatch):
    s = Sources()
    s.csv = tmp_path / "universe.csv"
    s.slept = []
    monkeypatch.setattr(config, "TICKER_CSV", s.csv)
    monkeypatch.setattr(config, "UNIVERSE_MAX_SHRINK_PCT", 99.0)
    monkeypatch.setattr(config, "sec_contact_is_configured", lambda: True)
    monkeypatch.setattr(config, "get_sec_user_agent", lambda: "test")
    monkeypatch.setattr(tu, "_download_ftp_file", s.file)
    monkeypatch.setattr(tu.requests, "get", s.get)
    monkeypatch.setattr(tu, "_sleep", s.slept.append)
    monkeypatch.setattr(net, "online", lambda timeout=None: True)
    return s


def _make(src, **kw):
    df = tu.refresh_universe(force=True, skip_validation=True, **kw)
    return {r.symbol: r for r in df.itertuples()}


def _age(src, days):
    t = time.time() - days * 86400
    os.utime(src.csv, (t, t))


ALL = {"AAPL", "SPY", "NA", "BRK-B", "ONLYOTHER", "HUB", "SECA", "SECB"}


def test_all_sources(src):
    assert set(_make(src)) == ALL
    assert tu.incomplete_sources() == {} and src.slept == []
    d = json.loads((src.csv.parent / tu.SOURCES_FILE).read_text("utf-8"))
    assert d["counts"] == {"nasdaq_ftp_traded": 4, "nasdaq_ftp_other": 3, "nasdaq_ftp_listed": 1,
                           "github": 2, "sec_edgar": 4}


def test_na_is_a_ticker(src):
    assert _make(src)["NA"].name == "Nano Labs Ltd - Class A"
    assert "NA" in tu.load_universe()["symbol"].tolist()
    assert "NA" in tu._load_previous_universe(src.csv)
    src.down = {"nasdaqtraded.txt"}
    assert "NA" in _make(src), "kept from the previous list"


@pytest.mark.parametrize("down,kept", [
    ("sec", {"SECA", "SECB"}), ("github", {"HUB"}), ("otherlisted.txt", {"ONLYOTHER"}),
    ("nasdaqtraded.txt", {"SPY", "NA"})])
def test_a_missing_source_keeps_its_tickers(src, down, kept):
    before = _make(src)
    src.asked.clear()
    src.down = {down}
    after = _make(src)
    assert set(after) == ALL, "nothing drops out for a week"
    assert src.asked.count(down) == config.UNIVERSE_SOURCE_TRIES
    assert src.slept == list(config.UNIVERSE_SOURCE_RETRY_SEC)
    assert len(tu.incomplete_sources()) == 1
    for sym in kept:
        assert after[sym].source == before[sym].source
    # What the others say still counts: a new listing comes in.
    src.sec.add("NEWSEC"), src.github.add("NEWHUB")
    assert ("NEWSEC" in _make(src)) is (down != "sec")


def test_etf_marks_survive_a_missing_main_list(src):
    _make(src)
    src.down = {"nasdaqtraded.txt"}
    after = _make(src)
    # SPY is also in the other-exchange file, which knows nothing about ETFs.
    assert bool(after["SPY"].etf) is True and after["SPY"].exchange == "Q"


def test_one_hiccup_is_not_a_missing_source(src, monkeypatch):
    real, n = src.get, []

    def flaky(url, **k):
        if url != config.GITHUB_TICKERS_URL and not n:
            n.append(1)
            raise requests.Timeout("slow")
        return real(url, **k)
    monkeypatch.setattr(tu.requests, "get", flaky)
    assert set(_make(src)) == ALL
    assert tu.incomplete_sources() == {} and src.slept == [config.UNIVERSE_SOURCE_RETRY_SEC[0]]


def test_without_internet_it_does_not_sit_through_the_tries(src, monkeypatch):
    _make(src)
    old = src.csv.read_bytes()
    src.down = {"nasdaqtraded.txt", "nasdaqlisted.txt", "otherlisted.txt", "github", "sec"}
    monkeypatch.setattr(net, "online", lambda timeout=None: False)
    with pytest.raises(RuntimeError, match="No tickers obtained"):
        _make(src)
    assert src.slept == [] and src.csv.read_bytes() == old


def test_a_refresh_waits_for_the_connection(src, monkeypatch):
    waited = []
    monkeypatch.setattr(net, "wait_online", lambda *, pause, **k: waited.append(pause) or True)

    def pause(sec):
        return False
    _make(src, pause=pause)
    assert waited == [pause]
    _make(src)
    assert waited == [pause], "the app's own launch doesn't hold on for hours"


def test_an_incomplete_list_is_fetched_again_the_next_day(src):
    _make(src)
    src.down = {"sec"}
    _make(src)
    src.asked.clear()
    tu.refresh_universe(skip_validation=True)
    assert src.asked == [], "not again on the same day"
    _age(src, 1)
    src.down = set()
    src.sec.add("NEWSEC")
    assert "NEWSEC" in tu.refresh_universe(skip_validation=True)["symbol"].tolist()
    assert tu.incomplete_sources() == {}
    src.asked.clear()
    _age(src, 6)
    tu.refresh_universe(skip_validation=True)
    assert src.asked == [], "a whole one lasts its week"
    _age(src, 7)
    tu.refresh_universe(skip_validation=True)
    assert src.asked


def test_half_an_answer_counts_as_none(src):
    src.sec |= {f"S{i}" for i in range(20)}
    full = set(_make(src))
    src.sec = {"AAPL", "S1", "FRESH"}
    after = _make(src)
    assert set(after) == full | {"FRESH"}
    assert "held only 3 tickers, 24 before" in tu.incomplete_sources()["sec_edgar"]
    # The yardstick stays the last whole answer.
    assert json.loads((src.csv.parent / tu.SOURCES_FILE).read_text("utf-8"))["counts"][
        "sec_edgar"] == 24


def test_a_source_that_stays_small_is_believed_in_the_end():
    now, small = datetime(2026, 12, 23), {}
    usual = {"github": 100}
    assert tu._judge_sources({"github": 50}, {}, usual, small, now=now)
    later = now + timedelta(days=config.UNIVERSE_SOURCE_ACCEPT_DAYS - 1)
    assert tu._judge_sources({"github": 50}, {}, usual, small, now=later)
    assert not tu._judge_sources({"github": 50}, {}, usual, small,
                                 now=later + timedelta(days=1)) and small == {}
    small = {"github": now.isoformat()}
    assert not tu._judge_sources({"github": 71}, {}, usual, small, now=later) and small == {}


def test_a_first_list_without_a_source_says_so(src):
    src.down = {"sec"}
    assert set(_make(src)) == ALL - {"SECA", "SECB"}
    assert set(tu.incomplete_sources()) == {"sec_edgar"}


def test_no_sec_address_is_a_choice_not_a_failure(src, monkeypatch):
    _make(src)
    monkeypatch.setattr(config, "sec_contact_is_configured", lambda: False)
    assert "SECA" not in _make(src) and tu.incomplete_sources() == {}


def test_an_address_that_cannot_be_read_is_not_a_choice(src, monkeypatch):
    _make(src)
    monkeypatch.setattr(config, "sec_contact_is_configured", lambda: False)
    monkeypatch.setattr(config, "sec_contact_unreadable", lambda: True)
    assert "SECA" in _make(src) and set(tu.incomplete_sources()) == {"sec_edgar"}


def test_when_the_address_counts_as_unreadable(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "DATA_DIR", tmp_path)
    assert not config.sec_contact_unreadable(), "no file: not set"
    (tmp_path / "sec_contact.txt").write_text("a@b.c", encoding="utf-8")
    assert not config.sec_contact_unreadable()

    def held(self, *a, **k):
        raise PermissionError(13, "in use")
    monkeypatch.setattr(type(tmp_path), "read_text", held)
    assert config.sec_contact_unreadable()


def test_checking_the_new_tickers_keeps_what_is_known_of_the_sources(src, monkeypatch):
    """Tickers the check refused are not the sources that are missing."""
    _make(src)
    monkeypatch.setattr(tu, "_validate_via_yfinance", lambda syms: (set(), set(syms)))
    monkeypatch.setattr(config, "FAILED_TICKERS_LOG", src.csv.parent / "failed.log")
    src.down = {"sec"}
    src.github.add("NEWHUB")
    df = tu.refresh_universe(force=True)
    assert "NEWHUB" not in set(df["symbol"]) and "SECA" in set(df["symbol"])
    assert set(tu.incomplete_sources()) == {"sec_edgar"}


def test_nasdaqs_own_listings_are_in_the_main_list_too(src):
    _make(src)
    src.down = {"nasdaqlisted.txt"}
    assert set(_make(src)) == ALL and tu.incomplete_sources() == {}


def test_the_refresh_says_so(src, monkeypatch):
    _make(src)
    src.down = {"sec"}
    run = refresh.Run("universe", refresh.Options(force=True))
    run.step("universe", "Ticker universe", refresh._universe)
    st = run.steps[0]
    assert st.status == "warning" and st.summary == "8 tickers; without the SEC's list"
    assert "the ticker list was made without the SEC's list" in run.warnings[0]
    assert "fetched again tomorrow" in run.warnings[0]
