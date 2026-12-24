"""
Skip / blacklist persistence for the GUI (Step A2 extraction).

MainWindow manages four persisted ticker skip-lists, each a plain text
file under scanner_data/:

    universal OHLCV blacklist   blacklist.txt           "csv"   format
    Zacks-only skip list        zacks_blacklist.txt     "lines" format
    Finnhub-only skip list      finnhub_blacklist.txt   "lines" format
    finviz-only skip list       finviz_blacklist.txt    "lines" format

The eight load/save methods on MainWindow were near-identical
try/read/normalize boilerplate — BlacklistManager centralizes them.
MainWindow keeps thin delegate methods under the original names (GUI
menu wiring and tests reference them), so behavior is unchanged: same
file formats, same error handling, same log messages.

No Qt imports — the module stays importable headless. v9.0.0 (Phase 8):
moved out of `gui/` (whose package import pulls in Qt) so the headless run
spec / CLI can read the same skip lists; `gui.blacklists` re-exports it.
"""

from __future__ import annotations

import logging
import time
from datetime import date, timedelta
from pathlib import Path
from typing import Optional

from . import config

# Same logger as main_window — these warnings flowed through the
# "scanner" hierarchy (and thus the GUI log-panel handler) before the
# extraction and must keep doing so. Don't switch to getLogger(__name__):
# that would fall outside the "scanner" root the handlers attach to.
log = logging.getLogger("scanner.gui")


# v9.0.0 (Phase 8): lives in `trade_scanner_fh.tickers` (Qt-free, shared
# with the run spec / CLI); re-exported so every caller is unchanged.
from .tickers import normalize_ticker  # noqa: E402,F401


READ_ATTEMPTS = 4
READ_BACKOFF_SEC = 0.4
# Lists whose last read failed (their paths): saving one must not drop what is
# on disk (10.0.0).
_unread: set = set()


class BlacklistManager:
    """Load/save one persisted ticker skip-list file.

    Formats (``fmt``):
      ``"csv"``   — single comma-joined line (the universal OHLCV
                    blacklist). Load splits on commas; save writes
                    ``", ".join(sorted(...))`` with no trailing
                    newline. No comment-line support.
      ``"lines"`` — one ticker per line for easy diffing (the
                    per-source skip lists). Load also tolerates commas
                    within a line and skips ``#`` comment lines; save
                    defensively strips embedded newlines/CRs from each
                    ticker (so a crafted upstream symbol — or a
                    clipboard-paste mishap in the manual editor dialog
                    — can't inject phantom entries on the next line)
                    and ends with a trailing newline.

    ``label`` is the human-readable name used in the load-failure
    warning so the log text matches the pre-extraction per-method
    messages exactly.

    **Entry metadata (audit 2026-08-12, INT-5).** ``"lines"`` files now store
    ``TICKER<TAB>YYYY-MM-DD<TAB>reason`` so an entry's age and cause are
    recoverable. Previously they held bare ticker strings — no date, no reason —
    which made a re-validation cadence *impossible to implement*, and combined
    with routing a bare HTTP 404 to the permanent list, one bad afternoon could
    exclude a ticker forever. The live lists had reached 10,246 / 10,048 / 6,394
    entries with no way to tell a real coverage gap from a transient miss.

    Backward compatible in both directions: a bare legacy line loads with an
    unknown date (treated as eligible for re-check), and ``load()`` still returns
    a plain ``set[str]`` so every existing caller is unaffected. Use
    ``load_entries()`` / ``save_entries()`` for the metadata-aware form.
    """

    def __init__(self, path: Path, *, fmt: str = "lines",
                 label: str = "skip list") -> None:
        self.path = Path(path)
        self.fmt = fmt
        self.label = label

    def load(self) -> set[str]:
        """Read the list from disk → normalized ``set[str]``. A missing
        file or any read error (locked/corrupt/unreadable) degrades to
        an empty set with a warning — the loaders run in MainWindow's
        __init__ before the window is shown, so an unguarded read error
        would abort launch with no GUI to report it."""
        if self.path.exists():
            try:
                self._read_text()             # retries; the parser reads again
                return self._load_txt_set()
            except Exception as exc:
                log.warning("Failed to load %s: %s", self.label, exc)
                _unread.add(str(self.path))   # 10.0.0: see `save_entries`
        return set()

    def _read_text(self) -> str:
        """The file's text, waiting out a short hold by another program."""
        for attempt in range(READ_ATTEMPTS):
            try:
                return self.path.read_text(encoding="utf-8")
            except FileNotFoundError:
                raise
            except OSError:
                if attempt == READ_ATTEMPTS - 1:
                    raise
                time.sleep(READ_BACKOFF_SEC * (attempt + 1))
        raise OSError(f"{self.path.name} unreadable")

    def save(self, tickers: set[str]) -> None:
        """Persist ``tickers`` to disk (atomic write via temp + rename).

        Metadata for tickers already on disk is PRESERVED — only genuinely new
        entries get today's date — so a plain ``save()`` from legacy callers
        never destroys the added-on dates that drive re-validation.
        """
        self._save_txt_set(tickers)

    # ── Metadata-aware API (audit INT-5) ──────────────────────────────

    def load_entries(self) -> dict[str, tuple[Optional[date], str]]:
        """``{ticker: (added_on | None, reason)}``. ``None`` date = legacy
        entry with no recorded date, which re-validation treats as eligible."""
        out: dict[str, tuple[Optional[date], str]] = {}
        if not self.path.exists():
            return out
        try:
            text = self._read_text()
        except Exception as exc:
            log.warning("Failed to load %s: %s", self.label, exc)
            _unread.add(str(self.path))
            return out
        if self.fmt == "csv":
            for t in text.strip().split(","):
                if t.strip():
                    out[normalize_ticker(t)] = (None, "")
            return out
        for line in text.splitlines():
            if not line.strip() or line.lstrip().startswith("#"):
                continue
            parts = line.split("\t")
            head = parts[0]
            added: Optional[date] = None
            reason = ""
            if len(parts) >= 2:
                try:
                    added = date.fromisoformat(parts[1].strip())
                except ValueError:
                    added = None
            if len(parts) >= 3:
                reason = parts[2].strip()
            # A legacy line may still be comma-packed.
            for t in head.split(","):
                if t.strip():
                    out[normalize_ticker(t)] = (added, reason)
        return out

    def save_entries(
        self, entries: dict[str, tuple[Optional[date], str]],
    ) -> None:
        """Persist ticker → (added_on, reason). ``csv`` format drops metadata
        (the universal blacklist is hand-edited and has no re-check rule).

        10.0.0 (BUG-9.7.2-07): when this list could not be read earlier, the
        caller's set lacks what is on disk, and writing it would throw that
        away. The file is read again and its entries are kept; while it still
        can't be read, nothing is written (OSError)."""
        if str(self.path) in _unread and self.path.exists():
            _unread.discard(str(self.path))
            on_disk = self.load_entries()
            if str(self.path) in _unread:
                raise OSError(f"the {self.label} can't be read, so it isn't written either")
            entries = {**on_disk, **entries}
        if self.fmt == "csv":
            config.atomic_write_text(
                self.path, ", ".join(sorted(entries)),
            )
            return
        today = date.today()
        lines = []
        for tk in sorted(entries):
            if not tk or not tk.strip():
                continue
            added, reason = entries[tk]
            clean = tk.replace("\n", "").replace("\r", "").replace("\t", "").strip()
            if not clean:
                continue
            stamp = (added or today).isoformat()
            safe_reason = (reason or "").replace("\n", " ").replace(
                "\r", " ").replace("\t", " ").strip()
            lines.append(f"{clean}\t{stamp}\t{safe_reason}")
        header = (
            "# Trade_Scanner_FH skip list — TICKER<TAB>ADDED_ON<TAB>REASON\n"
            "# ADDED_ON drives periodic re-validation; edit or delete freely.\n"
        )
        config.atomic_write_text(self.path, header + "\n".join(lines) + "\n")

    def stale_entries(self, max_age_days: int,
                      *, reasons: Optional[set[str]] = None) -> set[str]:
        """Tickers eligible for a re-check: older than ``max_age_days`` (or with
        no recorded date), optionally restricted to specific ``reasons``.

        Audit 2026-08-12 (INT-5): this is what the old bare-ticker format could
        not support, and why the skip lists were a one-way ratchet.
        """
        cutoff = date.today() - timedelta(days=max_age_days)
        out: set[str] = set()
        for tk, (added, reason) in self.load_entries().items():
            if reasons is not None and reason not in reasons:
                continue
            if added is None or added <= cutoff:
                out.add(tk)
        return out

    # ── Generic text-set helpers ───────────────────────────────────────

    def _load_txt_set(self) -> set[str]:
        """Parse the file per ``self.fmt`` into a normalized set."""
        if self.fmt == "csv":
            text = self.path.read_text(encoding="utf-8").strip()
            return {
                normalize_ticker(t)
                for t in text.split(",") if t.strip()
            }
        # "lines": tolerate the legacy bare/comma form AND the tab-delimited
        # metadata form, so an old file and a new one both load correctly.
        text = self.path.read_text(encoding="utf-8")
        out: set[str] = set()
        for line in text.splitlines():
            if not line.strip() or line.lstrip().startswith("#"):
                continue
            head = line.split("\t")[0]
            for t in head.split(","):
                if t.strip():
                    out.add(normalize_ticker(t))
        return out

    def _save_txt_set(self, tickers: set[str]) -> None:
        """Serialize ``tickers`` per ``self.fmt`` and atomically write.

        Preserves existing (added_on, reason) metadata for tickers already on
        disk so a legacy set-based save doesn't reset every entry's age.
        """
        if self.fmt == "csv":
            self.save_entries({t: (None, "") for t in tickers})
            return
        prior = self.load_entries()
        entries = {
            t: prior.get(t, (None, ""))
            for t in tickers if t and t.strip()
        }
        self.save_entries(entries)


def add_entries(path, label: str, reasons: dict, *, today: Optional[date] = None) -> int:
    """Add `{ticker: reason}` to a per-source list, dated today, leaving every
    other entry alone (10.0.0). An entry that is there keeps its reason and
    gets today's date: the source was asked again. Returns how many are new.
    Raises OSError when the list can't be read or written."""
    mgr = BlacklistManager(path, label=label)
    entries = mgr.load_entries()
    day = today or date.today()
    new = 0
    for t, reason in reasons.items():
        t = (t or "").strip()
        if t:
            new += t not in entries
            entries[t] = (day, reason if t not in entries else (entries[t][1] or reason))
    mgr.save_entries(entries)
    return new


def manual_entries(path, label: str) -> set:
    """The tickers the owner put on a per-source list himself."""
    return {t for t, (_day, reason) in BlacklistManager(path, label=label).load_entries().items()
            if reason == "manual"}


def remove_entries(path, label: str, tickers) -> int:
    """Take `tickers` off a per-source list; returns how many were on it."""
    mgr = BlacklistManager(path, label=label)
    entries = mgr.load_entries()
    gone = [t for t in set(tickers) if t in entries]
    if gone:
        for t in gone:
            entries.pop(t)
        mgr.save_entries(entries)
    return len(gone)


def save_with_reasons(path, label: str, tickers, reasons: Optional[dict] = None) -> None:
    """Persist a per-source skip list keeping each entry's added-on date and
    reason (audit 2026-08-12, INT-5). Entries already on disk keep their
    metadata; new ones get today's date and the reason the fill recorded
    (`reasons`), else ``"unknown"`` — never ``"manual"``, which would exempt
    them from the stale-skip re-check (see the app's
    `_save_skip_list_with_reasons`). 9.4.0: shared by the app and the
    command line's refresh."""
    mgr = BlacklistManager(path, label=label)
    prior = mgr.load_entries()
    reasons = reasons or {}
    entries: dict = {}
    for t in tickers:
        if not t or not t.strip():
            continue
        entries[t] = prior[t] if t in prior else (None, reasons.get(t, "unknown"))
    mgr.save_entries(entries)
