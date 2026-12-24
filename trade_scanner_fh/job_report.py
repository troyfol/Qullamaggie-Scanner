"""What the background jobs did, kept until someone has read it (9.6.0) - Qt-free.

The owner's request (BUG-9.5.0-02, decided 2026-12-17): when the LAST
background job ends - the end of a chain; a job on its own is its own last -
one window comes up and stays until it is closed, with an account of every job
and every step: the result, the counts, warnings, failures, stops and the time
taken. It covers everything that finished since it was last closed (a chain,
a night, several nights); a job that ends while it is open is added to it, and
closing it clears the list. The toasts stay as they were.

The account is read from the run records every run already writes
(`job_runs/<job>/<time>.json`, and the command's output beside it in
`<time>.out.json`). This module adds only a marker of what was read
(`scanner_data/job_report/seen.json`) and the window's one-copy key. The window
itself is `gui/report_window.py`, a separate process (`--job-report`).
"""
from __future__ import annotations

import json
import logging
from datetime import datetime, timedelta
from pathlib import Path
from typing import Optional

log = logging.getLogger("scanner.jobs")

REPORT_DIR = "job_report"
SEEN_FILE = "seen.json"
SHOW_FILE = "show.request"           # asks an open results window to come forward
VIEWER_KEY = "viewer"                # the results window's own one-copy mutex
FIRST_LOOK_HOURS = 24                # with no marker yet: the last day's runs
MAX_LISTED = 200                     # a window never lists more than this
NEWER_NAMED = 15                     # tickers with a new quarter named per source

OK, WARNING, FAILED, STOPPED, SKIPPED, HANDED, OPENED, CANCELLED = (
    "ok", "warning", "failed", "stopped", "skipped", "handed", "opened", "cancelled")
MARK = {OK: "✓", WARNING: "!", FAILED: "✗", STOPPED: "■", SKIPPED: "–",
        HANDED: "→", OPENED: "→", CANCELLED: "–"}
STEP_MARK = {"ok": "✓", "warning": "!", "failed": "✗", "stopped": "■", "skipped": "–"}


def _config():
    from . import config
    return config


def report_dir() -> Path:
    return Path(_config().DATA_DIR) / REPORT_DIR


def _parse(value) -> Optional[datetime]:
    try:
        return datetime.fromisoformat(str(value))
    except (TypeError, ValueError):
        return None


# ── what has been read ──────────────────────────────────────────────────────

def seen_until() -> Optional[datetime]:
    """The newest finish time a closed window showed, or None (never closed)."""
    try:
        d = json.loads((report_dir() / SEEN_FILE).read_text(encoding="utf-8"))
        return _parse(d.get("until"))
    except (OSError, ValueError, AttributeError):
        return None


def mark_seen(until) -> None:
    """Everything that finished up to `until` has been read. Never moves back."""
    until = until if isinstance(until, datetime) else _parse(until)
    if until is None:
        return
    prior = seen_until()
    if prior is not None and prior >= until:
        return
    d = report_dir()
    d.mkdir(parents=True, exist_ok=True)
    _config().atomic_write_text(d / SEEN_FILE, json.dumps(
        {"until": until.isoformat(timespec="seconds"),
         "closed": datetime.now().isoformat(timespec="seconds")}))


# ── the runs not read yet ────────────────────────────────────────────────────

def _runs_root() -> Path:
    from . import jobs
    return jobs.runs_root()


def _read_json(path) -> Optional[dict]:
    try:
        d = json.loads(Path(path).read_text(encoding="utf-8"))
        return d if isinstance(d, dict) else None
    except (OSError, ValueError, TypeError):
        return None


def unseen(*, since: Optional[datetime] = None, now: Optional[datetime] = None) -> list:
    """Every run that finished after `since` (default: what the last closed
    window showed, or the last FIRST_LOOK_HOURS), oldest first. Each is
    `{"path", "record", "finished", "output"}`; `output` is the command's own
    report (its .out.json) or None."""
    if since is None:
        since = seen_until() or ((now or datetime.now()) - timedelta(hours=FIRST_LOOK_HOURS))
    root = _runs_root()
    found = []
    try:
        paths = list(root.glob("*/*.json")) if root.is_dir() else []
    except OSError:
        paths = []
    for p in paths:
        if p.name.endswith(".out.json"):
            continue
        rec = _read_json(p)
        if rec is None:
            continue
        fin = _parse(rec.get("finished"))
        if fin is None or fin <= since:
            continue
        found.append({"path": str(p), "record": rec, "finished": fin})
    found.sort(key=lambda e: (e["finished"], e["path"]))
    found = found[-MAX_LISTED:]
    for e in found:
        out = e["record"].get("output")
        e["output"] = _read_json(out) if out else None
    return found


# ── one run in words ─────────────────────────────────────────────────────────

def state(entry: dict) -> str:
    rec, out = entry["record"], entry.get("output") or {}
    if rec.get("skipped"):
        return SKIPPED
    if rec.get("cancelled"):
        return CANCELLED
    if rec.get("handed_off"):
        return HANDED
    if rec.get("opened_app"):
        return OPENED if rec.get("ok") else FAILED
    if rec.get("stopped") or out.get("stopped") or out.get("error") == "stopped":
        return STOPPED
    code = rec.get("exit_code")
    if code not in (0, None) or (code is None and rec.get("ok") is False):
        return FAILED
    if rec.get("ok") is False or out.get("warnings"):
        return WARNING
    return OK


def _duration(sec) -> str:
    from .job_progress import fmt_duration
    return fmt_duration(sec)


def when(entry: dict) -> str:
    """'Wed 23:58 - Thu 02:32 (2 h 33 min)'."""
    rec = entry["record"]
    start, fin = _parse(rec.get("started")), entry["finished"]
    took = rec.get("seconds")
    if took is None and start is not None:
        took = (fin - start).total_seconds()
    left = f"{start:%a %H:%M} - " if start is not None and took else ""
    right = f"{fin:%a %H:%M}" if start is None or fin.date() != start.date() or not left \
        else f"{fin:%H:%M}"
    return left + right + (f" ({_duration(took)})" if took else "")


def _plural(n, word: str) -> str:
    n = int(n)
    return f"{n:,} {word}" + ("" if n == 1 else "s")


_KIND_WORDS = {"not_found": "not covered", "empty": "not covered", "http_4xx": "HTTP 4xx",
               "http_5xx": "HTTP 5xx", "http_429": "rate limited"}


def _failure_text(src: dict) -> str:
    """9.7.0: 'why' behind a source's errors: '5 HTTP 4xx (AAA, BBB, ...), 1
    network (CCC)', the most common first."""
    named = src.get("failures")
    if not isinstance(named, dict) or not named:
        return ""
    counts = src.get("failure_counts") or {}
    bits = []
    for kind in sorted(named, key=lambda k: -int(counts.get(k, len(named[k])))):
        n, tickers = int(counts.get(kind, len(named[kind]))), [str(t) for t in named[kind][:8]]
        word = _KIND_WORDS.get(kind, kind.replace("_", " "))
        bits.append(f"{n:,} {word} ({', '.join(tickers)}{', ...' if n > len(tickers) else ''})")
    return ", ".join(bits)


def _newer_text(newer) -> str:
    """10.0.1: 'new quarter: DDS, GSHD, ... and 12 more'."""
    if not isinstance(newer, list) or not newer:
        return ""
    rest = f" and {len(newer) - NEWER_NAMED:,} more" if len(newer) > NEWER_NAMED else ""
    return f"new quarter: {', '.join(map(str, newer[:NEWER_NAMED]))}{rest}"


def _step_lines(step: dict) -> list:
    status = step.get("status") or "ok"
    title = step.get("title") or step.get("name") or "step"
    text = f"{STEP_MARK.get(status, '·')} {title}"
    if step.get("summary"):
        text += f": {step['summary']}"
    sec = step.get("seconds") or 0
    if sec >= 60:
        text += f" ({_duration(sec)})"
    lines = [text]
    counts = step.get("counts") or {}
    lb = counts.get("last_bar")
    if isinstance(lb, dict) and lb.get("on_session"):
        lines.append(f"    newest session {lb.get('session')}: {lb.get('null', 0):,} of "
                     f"{lb.get('on_session'):,} tickers without prices ({lb.get('pct', 0)}%)")
    failed = counts.get("failed")
    if isinstance(failed, list) and failed:
        more = counts.get("errors", len(failed))
        tail = f" and {more - 10:,} more" if isinstance(more, int) and more > 10 else ""
        lines.append(f"    failed: {', '.join(map(str, failed[:10]))}{tail}")
    sources = counts.get("sources") or ({counts["source"]: counts} if counts.get("source") else {})
    if not sources and _newer_text(counts.get("newer")):      # the weekly sweep
        lines.append(f"    {_newer_text(counts['newer'])}")
    for name, src in sources.items():
        if isinstance(src, dict) and _newer_text(src.get("newer")):
            lines.append(f"    {name}: {_newer_text(src['newer'])}")
        if isinstance(src, dict) and (src.get("errors") or src.get("stopped")
                                      or src.get("failures")):
            bits = []
            if src.get("errors"):
                bits.append(_plural(src["errors"], "error"))
            if src.get("stopped"):
                bits.append("stopped")
            why = _failure_text(src)
            lines.append(f"    {name}: {', '.join(bits)}" + (" - " if bits and why else "") + why)
    return lines


def details(entry: dict) -> list:
    """The account of one run, line by line (the summary line is separate)."""
    rec, out = entry["record"], entry.get("output") or {}
    lines: list = []
    st = state(entry)
    if st == HANDED:
        return ["Handed to the open app, which ran it; its own entry follows."]
    if rec.get("ran_in") == "app":
        lines.append("Run in the app.")
    for step in out.get("steps") or []:
        if isinstance(step, dict):
            lines += _step_lines(step)
    # A scan's periods carry their row counts; a validate lists its periods
    # without any (it scans nothing), so those are left out.
    scanned = [p for p in out.get("periods") or [] if isinstance(p, dict) and "rows" in p]
    for p in scanned:
        noun = "match" if out.get("kind") == "lookup" else "result"
        text = f"{p.get('label')}: {_plural(p.get('rows') or 0, noun)}"
        if isinstance(p.get("new"), list):
            text += f", {len(p['new']):,} new"
        lines.append(text)
    newest = (out.get("store") or {}).get("newest_ohlcv_date")
    if newest and scanned:
        lines.append(f"Prices through {newest}.")
    for w in out.get("warnings") or []:
        lines.append(f"! {w}")
    if out.get("refused"):
        lines.append(f"Refused: {out['refused']}")
    errs = out.get("errors") or []
    if errs and not out.get("periods"):
        for e in errs[:3]:
            lines.append(f"✗ {e if not isinstance(e, dict) else e.get('error') or e}")
    elif errs:
        lines.append(f"{_plural(len(errs), 'ticker')} could not be scanned.")
    res = rec.get("results") or out.get("outputs") or {}
    if isinstance(res, dict):
        for key in ("results", "styled", "folder", "summary"):
            if res.get(key):
                lines.append(f"Saved: {res[key]}")
                break
    chain = rec.get("chain") or {}
    if chain.get("started"):
        lines.append(f"Started after it: {', '.join(chain['started'])}.")
    if chain.get("failed"):
        lines.append(f"Could not start after it: {', '.join(chain['failed'])}.")
    if chain.get("skipped"):
        lines.append(f"Not run after it: {', '.join(chain['skipped'])}.")
    return lines


def summary(entry: dict) -> str:
    text = str(entry["record"].get("summary") or "")
    # The chain's note is said once, in the details.
    for key in (" Next: ", " Not run after it: ", " Could not start after it: "):
        if key in text:
            text = text.split(key)[0]
    return text


def heading(entries: list) -> str:
    """'3 jobs finished since Wed 23:58' / '1 job finished at Thu 02:32'."""
    if not entries:
        return "No background job has finished since this list was last closed."
    first = entries[0]["finished"]
    if len(entries) == 1:
        return f"1 job finished, at {first:%a %d %b %H:%M}"
    bad = sum(1 for e in entries if state(e) in (FAILED, STOPPED, WARNING, SKIPPED))
    tail = ("; all went well" if not bad else
            "; 1 needs a look" if bad == 1 else f"; {bad} need a look")
    return f"{len(entries)} jobs finished since {first:%a %d %b %H:%M}{tail}"


def as_text(entries: list) -> str:
    """The whole account, for the clipboard."""
    out = [heading(entries), ""]
    for e in entries:
        out.append(f"{MARK.get(state(e), '·')} {e['record'].get('job', 'Job')} - {when(e)}")
        if summary(e):
            out.append(f"  {summary(e)}")
        out += [f"  {ln}" for ln in details(e)]
        out.append("")
    return "\n".join(out).rstrip() + "\n"


# ── the window's one copy ────────────────────────────────────────────────────

def viewer_key() -> Path:
    return report_dir() / VIEWER_KEY


def ask_to_show() -> None:
    d = report_dir()
    d.mkdir(parents=True, exist_ok=True)
    (d / SHOW_FILE).write_text("show", encoding="utf-8")


def take_show_request() -> bool:
    try:
        (report_dir() / SHOW_FILE).unlink()
        return True
    except OSError:
        return False
