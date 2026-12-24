"""Per-data-folder refresh state (9.4.0) — Qt-free.

Four small files beside the stores in `scanner_data/`:

* `refresh_state.json` — when each launch step last ran: the OHLCV update,
  the Nasdaq calendar sweep, the finviz attribute sweep and the estimate
  revisions sweep. Up to 9.3.0 these lived only in the app's QSettings (the
  per-USER registry), so a refresh run from the command line could not tell
  the app it had done the work, and a dev or scratch store shared the live
  app's clock. The app now reads the newer of this file and its old
  registry value, and writes both.
* `refresh_status.json` — what a running command-line refresh is doing (the
  step, progress, when it started, its process id). The app's "already
  running" message, `refresh status` and the Jobs tab read it.
* `refresh_stop.request` — `refresh stop`, or the app's "Stop it and open
  the app", asks a running refresh to stop; it stops at the next ticker.
* `refresh_requests/` — a scheduled refresh that finds the app open leaves
  its command here, and the app runs it (hand-off).
"""
from __future__ import annotations

import json
import logging
import os
import secrets
import time
from datetime import datetime
from pathlib import Path
from typing import Optional

STATE_FILE = "refresh_state.json"
STATUS_FILE = "refresh_status.json"
STOP_FILE = "refresh_stop.request"
REQUESTS_DIR = "refresh_requests"

OHLCV = "ohlcv"
NASDAQ = "nasdaq"
FINVIZ_SWEEP = "finviz_sweep"
REVISIONS_SWEEP = "revisions_sweep"
SWEEP_BEGUN = "finviz_sweep_begun"        # 10.0.0: a weekly sweep still to be finished
# 10.0.1: Zacks was asked about BRK-B and its like under its own name for them
ZACKS_SHARE_CLASSES = "zacks_share_classes"
STAMPS = (OHLCV, NASDAQ, FINVIZ_SWEEP, REVISIONS_SWEEP, SWEEP_BEGUN, ZACKS_SHARE_CLASSES)

# The app's QSettings keys for the same moments (9.3.0 and earlier).
LEGACY_KEYS = {
    OHLCV: "menu/last_ohlcv_run_iso",
    NASDAQ: "menu/last_nasdaq_run_iso",
    FINVIZ_SWEEP: "last_finviz_sweep_iso",
    REVISIONS_SWEEP: "last_revisions_sweep_iso",
}


log = logging.getLogger("scanner.jobs")


def _config():
    from . import config
    return config


def data_dir() -> Path:
    return Path(_config().DATA_DIR)


def _read_json(path: Path) -> dict:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else {}
    except (OSError, ValueError):
        return {}


def _write_json(path: Path, data: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    _config().atomic_write_text(path, json.dumps(data, indent=1, default=str))


# ── stamps ────────────────────────────────────────────────────────────────

def get_stamp(key: str) -> Optional[str]:
    v = _read_json(data_dir() / STATE_FILE).get("stamps", {}).get(key)
    return str(v) if v else None


def set_stamp(key: str, iso: Optional[str] = None) -> str:
    """Record `key` as done at `iso` (default: now, local). Returns the value."""
    if key not in STAMPS:
        raise ValueError(f"unknown refresh stamp {key!r}")
    value = iso or datetime.now().isoformat(timespec="seconds")
    path = data_dir() / STATE_FILE
    data = _read_json(path)
    data["version"] = 1
    data.setdefault("stamps", {})[key] = value
    _write_json(path, data)
    return value


def _parse(iso) -> Optional[datetime]:
    if not iso:
        return None
    try:
        d = datetime.fromisoformat(str(iso))
    except ValueError:
        return None
    return d.astimezone().replace(tzinfo=None) if d.tzinfo else d


def newest(*isos) -> Optional[str]:
    """The newest of the given ISO timestamps (naive = local time), as it was
    given; unparseable values lose to parseable ones. None when none parse
    (the first non-empty value is returned so a caller can log it)."""
    best = None
    for v in isos:
        d = _parse(v)
        if d is not None and (best is None or d > best[0]):
            best = (d, str(v))
    if best is not None:
        return best[1]
    return next((str(v) for v in isos if v), None)


def effective_stamp(key: str, legacy_value=None) -> Optional[str]:
    """What the app should read for `key`: the newer of this store's file and
    the app's registry value (`legacy_value`)."""
    return newest(get_stamp(key), legacy_value)


def stamp_age_days(key: str, legacy_value=None, *, now: Optional[datetime] = None) -> Optional[int]:
    """Calendar days since `key` last ran (the app's calendar-day rule), or
    None when it never ran / can't be read."""
    d = _parse(effective_stamp(key, legacy_value))
    if d is None:
        return None
    return ((now or datetime.now()).date() - d.date()).days


def ohlcv_due(last_iso, close: Optional[datetime] = None):
    """`(due, last, close)`: the OHLCV update is due when the last COMPLETED
    update ran before the most recent market close, or never ran, or its
    record can't be read (`last` is then None). The app's launch gate and the
    command line's daily refresh share this rule."""
    close = close or _config().last_market_close()
    if not last_iso:
        return True, None, close
    try:
        last = datetime.fromisoformat(str(last_iso))
    except ValueError:
        return True, None, close
    # Compare instants: stamps are tz-aware; an older naive stamp is local
    # wall-clock time, compared against the close in local naive time.
    try:
        due = (last < close.astimezone().replace(tzinfo=None)) if last.tzinfo is None \
            else (last < close)
    except (TypeError, ValueError):
        return True, None, close
    return due, last, close


def calendar_days_due(key: str, every_days: int, legacy_value=None) -> bool:
    """The app's calendar-day cadence (the Nasdaq sweep, the two weekly
    sweeps): due when `key` never ran, can't be read, or ran at least
    `every_days` calendar days ago."""
    age = stamp_age_days(key, legacy_value)
    return age is None or age >= int(every_days)


def daily_due(key: str, every_days: int, legacy_value=None, *,
              now: Optional[datetime] = None) -> bool:
    """`calendar_days_due` for a daily step, or due after DAILY_STEP_HOURS on
    the same date (10.0.0, BUG-9.7.2-14): a weekend night has no prices to
    fetch, reaches the calendar at 23:58 of the day the last one ran just after
    midnight, and skipped it - every other night."""
    if calendar_days_due(key, every_days, legacy_value):
        return True
    last = _parse(effective_stamp(key, legacy_value))
    if last is None:
        return True
    hours = ((now or datetime.now()) - last).total_seconds() / 3600.0
    return int(every_days) <= 1 and hours >= _config().DAILY_STEP_HOURS


# ── the weekly finviz sweep (10.0.0) ──────────────────────────────────────
#
# Its stamps used to be set when it STARTED, so one that lost its connection
# after an hour, or that finviz threw out, was done for another week
# (BUG-9.7.2-09). They are set when it has gone through its list now, to the
# moment it was first begun: a sweep that takes two nights stays on its weekday.

def sweep_begin() -> str:
    """When the current weekly sweep was begun: now, or on an earlier night
    that didn't finish it."""
    begun = get_stamp(SWEEP_BEGUN)
    age = stamp_age_days(SWEEP_BEGUN)
    if begun and age is not None and 0 <= age < _config().FINVIZ_SNAPSHOT_STALE_DAYS:
        return begun
    return set_stamp(SWEEP_BEGUN)


def sweep_done() -> str:
    """The sweep went through its whole list. Returns the stamp's value."""
    begun = sweep_begin()
    set_stamp(FINVIZ_SWEEP, begun)
    set_stamp(REVISIONS_SWEEP, begun)
    path = data_dir() / STATE_FILE
    data = _read_json(path)
    data.get("stamps", {}).pop(SWEEP_BEGUN, None)
    _write_json(path, data)
    return begun


# ── status of a running refresh ───────────────────────────────────────────

def write_status(**fields) -> None:
    path = data_dir() / STATUS_FILE
    data = _read_json(path)
    data.update(fields)
    data["pid"] = os.getpid()
    data["updated"] = datetime.now().isoformat(timespec="seconds")
    _write_json(path, data)


def read_status() -> dict:
    return _read_json(data_dir() / STATUS_FILE)


def clear_status() -> None:
    try:
        (data_dir() / STATUS_FILE).unlink()
    except OSError:
        pass


def running_status() -> Optional[dict]:
    """The status of a refresh that is running NOW in another process, or
    None. A status file left by a run that died is ignored: the one-copy
    guard is what says a writer is alive."""
    st = read_status()
    if not st or st.get("finished"):
        return None
    from . import single_instance
    if not single_instance.held_elsewhere(data_dir()):
        return None
    return st


def describe(st: dict) -> str:
    """One line for a person: 'Daily refresh - OHLCV update 8,200 of 14,776
    (started 17:30)'."""
    if not st:
        return ""
    parts = [str(st.get("title") or st.get("target") or "Data refresh")]
    step = st.get("step")
    if step:
        done, total = st.get("done"), st.get("total")
        prog = (f" {int(done):,} of {int(total):,}" if isinstance(done, (int, float))
                and isinstance(total, (int, float)) and total else "")
        parts.append(f"{step}{prog}")
    started = _parse(st.get("started"))
    tail = f" (started {started:%H:%M})" if started else ""
    return " - ".join(parts) + tail


# ── stop request ──────────────────────────────────────────────────────────

def request_stop() -> Path:
    path = data_dir() / STOP_FILE
    _config().atomic_write_text(path, datetime.now().isoformat(timespec="seconds"))
    return path


def stop_requested() -> bool:
    return (data_dir() / STOP_FILE).exists()


def clear_stop() -> None:
    try:
        (data_dir() / STOP_FILE).unlink()
    except OSError:
        pass


# ── hand-off to the open app ──────────────────────────────────────────────

def requests_dir() -> Path:
    return data_dir() / REQUESTS_DIR


def write_request(argv: list, *, job: Optional[str] = None, watch: bool = False) -> Path:
    """Leave a refresh command for the open app. Returns the request file.
    `watch` (10.0.0): whoever leaves it stays and reads the receipt."""
    d = requests_dir()
    d.mkdir(parents=True, exist_ok=True)
    _sweep_receipts(d)
    stamp = datetime.now().strftime("%Y%m%d-%H%M%S")
    path = d / f"{stamp}-{secrets.token_hex(3)}.json"
    data = {"argv": [str(a) for a in argv], "job": job,
            "created": datetime.now().isoformat(timespec="seconds")}
    if watch:
        data["watch"] = True
    _write_json(path, data)
    return path


# 10.0.0: a scheduled refresh runs in the app while the job's own process
# watches (`jobs.hand_to_app`), so that a night isn't lost when the app dies.
# The app says how it is going in a receipt beside the request: RUNNING when it
# has begun, then one of the others. A receipt that still says RUNNING when no
# process holds the store means the app is gone.
RUNNING, DONE, CLOSED, DECLINED = "running", "done", "closed", "declined"


RECEIPT_KEEP_DAYS = 3


def _sweep_receipts(folder: Path) -> None:
    """Receipts whose reader died (a restart in the night) don't pile up."""
    limit = time.time() - RECEIPT_KEEP_DAYS * 86400
    for p in folder.glob("*.receipt"):
        try:
            if p.stat().st_mtime < limit:
                p.unlink()
        except OSError:
            pass


def receipt_path(request: Path) -> Path:
    return Path(request).with_suffix(".receipt")


def write_receipt(request_name: str, state: str, **fields) -> None:
    """The app's word on the request file `request_name`. Never raises."""
    try:
        _write_json(receipt_path(requests_dir() / request_name), {
            "state": state, "at": datetime.now().isoformat(timespec="seconds"), **fields})
    except OSError as exc:
        log.warning("receipt for %s not written: %s", request_name, exc)


def read_receipt(request: Path) -> dict:
    return _read_json(receipt_path(request))


def withdraw_request(request: Path) -> bool:
    """Take a request back. False when the app has already taken it."""
    gone = Path(request).with_suffix(".withdrawn")
    try:
        os.replace(request, gone)
    except OSError:
        return False
    try:
        gone.unlink()
    except OSError:
        pass
    return True


def pending_requests() -> list:
    d = requests_dir()
    try:
        return sorted(p for p in d.glob("*.json") if p.is_file())
    except OSError:
        return []


def take_request(path: Path) -> Optional[dict]:
    """Read and remove one request (None when another reader got it first
    or it is unreadable — an unreadable one is removed too)."""
    claimed = path.with_suffix(".taking")
    try:
        os.replace(path, claimed)
    except OSError:
        return None
    data = _read_json(claimed)
    try:
        claimed.unlink()
    except OSError:
        pass
    if not isinstance(data.get("argv"), list):
        return None
    data["file"] = path.name
    return data
