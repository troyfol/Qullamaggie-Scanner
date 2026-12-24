"""10.0.0 (BUG-9.7.2-07): one failed read must never empty a store.

Four stores took "couldn't read the file" for "no file yet" and wrote only the
new rows over it (6,169 -> 1, 7,497 -> 1 and 11,986 -> 1 in the audit)."""
from __future__ import annotations

import pandas as pd
import pytest

from trade_scanner_fh import config, earnings_cache as ec, earnings_history as eh
from trade_scanner_fh import finviz_snapshot as FS, safe_store, sector_industry as SI
from trade_scanner_fh.earnings_reconcile import reconcile_earnings_dates

TS = pd.Timestamp("2026-12-01")
_REAL_READ = pd.read_parquet


@pytest.fixture
def busy(tmp_parquets, monkeypatch):
    """`busy(path, n)`: the next n reads of that file fail, as Windows does
    while another program holds it."""
    left: dict = {}

    def read(path, *a, **k):
        name = str(path)
        if left.get(name, 0) > 0:
            left[name] -= 1
            raise PermissionError(13, "The process cannot access the file", name)
        return _REAL_READ(path, *a, **k)
    monkeypatch.setattr(pd, "read_parquet", read)

    def set_(path, n=10 ** 6):
        left[str(path)] = n
    return set_


def _dates(tickers):
    return [{"ticker": t, "last_earnings": TS, "next_earnings": pd.NaT, "updated_at": TS,
             "source": "nasdaq"} for t in tickers]


STORES = {
    "earnings_dates_by_source": (
        lambda: config.earnings_source_parquet(),
        lambda ts: ec.record_source_dates(_dates(ts), "nasdaq"), "ticker"),
    "earnings_dates": (
        lambda: config.EARNINGS_PARQUET,
        lambda ts: ec._merge_and_save(_dates(ts), None), "ticker"),
    "finviz_snapshot": (
        lambda: config.FINVIZ_SNAPSHOT_PARQUET,
        lambda ts: FS.merge_rows([{FS.SYMBOL_COL: t, "Beta": 1.0} for t in ts]), FS.SYMBOL_COL),
    "sector_industry": (
        lambda: SI.store_path(),
        lambda ts: SI.merge_rows([{SI.SYMBOL: t, SI.SECTOR: "Energy"} for t in ts]), SI.SYMBOL),
}


@pytest.mark.parametrize("name", STORES)
def test_a_failed_read_keeps_the_store_and_the_new_rows(busy, name):
    where, merge, key = STORES[name]
    many = [f"T{i:04d}" for i in range(500)]
    merge(many)
    path = where()
    before = path.read_bytes()
    busy(path)
    merge(["NEW1"])
    merge(["NEW2", "T0001"])
    assert path.read_bytes() == before, "nothing was written"
    assert safe_store.held_rows() == {path.name: 3}
    busy(path, 0)
    merge(["NEW3"])
    assert set(_REAL_READ(path)[key]) == set(many) | {"NEW1", "NEW2", "NEW3"}
    assert len(_REAL_READ(path)) == 503 and safe_store.held_rows() == {}


@pytest.mark.parametrize("name", STORES)
def test_a_short_hold_is_waited_out(busy, name):
    where, merge, key = STORES[name]
    merge(["A", "B"])
    busy(where(), safe_store.ATTEMPTS - 1)
    merge(["C"])
    assert set(_REAL_READ(where())[key]) == {"A", "B", "C"}


@pytest.mark.parametrize("name", STORES)
def test_a_write_that_fails_keeps_the_rows_too(busy, name, monkeypatch):
    where, merge, key = STORES[name]
    merge(["A", "B"])
    real = config.atomic_write_parquet

    def full(*a, **k):
        raise OSError(28, "No space left on device")
    monkeypatch.setattr(config, "atomic_write_parquet", full)
    try:
        merge(["C"])
    except OSError:
        pass
    monkeypatch.setattr(config, "atomic_write_parquet", real)
    merge(["D"])
    assert set(_REAL_READ(where())[key]) >= ({"A", "B", "C", "D"} if name != "earnings_dates"
                                             else {"A", "B", "D"})


def test_the_newer_of_a_held_and_a_new_row_wins(busy):
    FS.merge_rows([{FS.SYMBOL_COL: "A", "Beta": 1.0}])
    busy(config.FINVIZ_SNAPSHOT_PARQUET)
    FS.merge_rows([{FS.SYMBOL_COL: "A", "Beta": 2.0}])
    busy(config.FINVIZ_SNAPSHOT_PARQUET, 0)
    FS.merge_rows([{FS.SYMBOL_COL: "A", "Beta": 3.0}])
    df = _REAL_READ(config.FINVIZ_SNAPSHOT_PARQUET)
    assert list(df["Beta"]) == [3.0]


@pytest.mark.parametrize("which", ["history", "dates", "sources"])
def test_the_reconciler_changes_nothing_it_cannot_read(busy, which, monkeypatch):
    """Rebuilt without one of its inputs, every ticker's dates would come from
    what is left."""
    ec.record_source_dates(_dates([f"T{i}" for i in range(50)]), "nasdaq")
    ec._merge_and_save(_dates([f"T{i}" for i in range(50)]), None)
    eh.save_earnings_history(pd.DataFrame([{
        "ticker": "T1", "period_ending": pd.Timestamp("2026-09-01"), "report_date": TS,
        "eps_reported": 1.0, "source": "finviz", "updated_at": TS}]))
    path = {"history": config.EARNINGS_HISTORY_PARQUET, "dates": config.EARNINGS_PARQUET,
            "sources": config.earnings_source_parquet()}[which]
    before = config.EARNINGS_PARQUET.read_bytes()
    from trade_scanner_fh.earnings_history import store as hs
    monkeypatch.setattr(hs, "_READ_BACKOFF_SEC", 0)
    busy(path)
    assert reconcile_earnings_dates() == (0, 0, 0)
    assert reconcile_earnings_dates(affected_tickers=["T1"]) == (0, 0, 0)
    assert config.EARNINGS_PARQUET.read_bytes() == before
    busy(path, 0)
    assert sum(reconcile_earnings_dates()) == 50


def test_no_file_is_still_a_first_write(tmp_parquets):
    assert safe_store.read_existing(tmp_parquets / "none.parquet") is None
    assert FS.merge_rows([{FS.SYMBOL_COL: "A"}]) == 1
