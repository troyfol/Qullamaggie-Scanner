"""Merging into a parquet store without ever wiping it (10.0.0) - Qt-free.

Several stores are updated by "read the file, add the new rows, write it back".
When the read failed (Windows lets an antivirus or a backup program hold a file
for a moment) four of them took that for "no file yet" and wrote only the new
rows: in the 2026-12-23 audit one failed read left 1 row of 6,169, 7,497 and
11,986. `earnings_history` has had the right rule since 2026-08-12; this is
the same rule for the rest:

* `read_existing` retries, and raises `StoreUnreadable` for a file that is
  there but can't be read; it returns None only when there is no file.
* A merge that hits it writes nothing and `hold`s its rows. The next merge into
  that store takes them along (`take`).
* `held_rows` says what is still waiting, so a refresh can report it.
"""
from __future__ import annotations

import logging
import threading
import time
from pathlib import Path
from typing import Optional

import pandas as pd

log = logging.getLogger("scanner.store")

ATTEMPTS = 4
BACKOFF_SEC = 0.4                 # then 0.8, 1.2: about 2.4 s in all

_lock = threading.Lock()
_held: dict = {}                  # {file name: [DataFrame, ...], oldest first}


class StoreUnreadable(RuntimeError):
    """The store's file exists and could not be read."""


def read_existing(path: Path) -> Optional[pd.DataFrame]:
    """The store as it is on disk; None when there is no file. Raises
    `StoreUnreadable`: never treat that as an empty store."""
    last: Optional[Exception] = None
    for attempt in range(ATTEMPTS):
        try:
            return pd.read_parquet(path)
        except FileNotFoundError:
            return None
        except Exception as exc:                          # noqa: BLE001
            last = exc
            if not path.exists():
                return None
            if attempt < ATTEMPTS - 1:
                time.sleep(BACKOFF_SEC * (attempt + 1))
    raise StoreUnreadable(f"{path.name} can't be read ({type(last).__name__}: {last})")


def hold(path: Path, rows: pd.DataFrame, why: object) -> None:
    """Keep rows that could not be merged for the store's next merge."""
    with _lock:
        _held.setdefault(path.name, []).append(rows)
        n = sum(len(r) for r in _held[path.name])
    log.error("%s. Nothing was written to it; %d new row(s) wait for the next write", why, n)


def take(path: Path) -> list:
    """The held batches of a store, oldest first; they are no longer held."""
    with _lock:
        return _held.pop(path.name, [])


def with_held(path: Path, rows: pd.DataFrame) -> pd.DataFrame:
    """`rows` with the store's held rows before them (so the new ones win)."""
    waiting = take(path)
    return pd.concat([*waiting, rows], ignore_index=True) if waiting else rows


def held_rows() -> dict:
    """`{file name: rows}` still waiting to be written."""
    with _lock:
        return {name: sum(len(r) for r in batches) for name, batches in _held.items()}


def forget() -> None:
    with _lock:
        _held.clear()
