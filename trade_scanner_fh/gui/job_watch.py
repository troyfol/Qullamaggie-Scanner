"""Background jobs that finish while the app is open (9.2.0).

A background job runs in its own process (Task Scheduler), so the app learns
it finished from the job's run record (`scanner_data/job_runs/<job>/<time>.json`,
written last by the runner). A timer looks for records newer than the app's
start every `CHECK_MS`; each new one shows a bar above the results:
"<summary> · Open · Dismiss". Open shows the run: its in-app file when the
job saved one (`--styled`), else the Runs tab at its results.

Settings → Open Finished Background Jobs Automatically (off by default) opens
it straight away when the window is idle (no scan running). The bar never
replaces what is on screen by itself.
"""
from __future__ import annotations

import json
import logging
import time
from pathlib import Path
from typing import Optional

from PyQt6.QtCore import QObject, QTimer

log = logging.getLogger("scanner.gui")

CHECK_MS = 15_000
AUTO_OPEN_KEY = "jobs/auto_open"


def new_records(root: Path, since: float, seen: set) -> list:
    """Run records (not the .out.json outputs) modified after `since` and not
    in `seen`, oldest first. Each is (path, record dict)."""
    found = []
    if not root.is_dir():
        return found
    for p in root.glob("*/*.json"):
        if p.name.endswith(".out.json") or str(p) in seen:
            continue
        try:
            if p.stat().st_mtime <= since:
                continue
            found.append((p.stat().st_mtime, p, json.loads(p.read_text(encoding="utf-8"))))
        except (OSError, ValueError):
            continue
    found.sort(key=lambda t: t[0])
    return [(p, rec) for _m, p, rec in found]


def openable(record: dict) -> Optional[Path]:
    """The file Open shows: the job's in-app file, else its results file."""
    res = record.get("results") or {}
    for key in ("styled", "results"):
        p = res.get(key)
        if p and Path(p).exists():
            return Path(p)
    return None


class JobWatcher(QObject):
    def __init__(self, win):
        super().__init__()
        self.win = win
        self.since = time.time()
        self.seen: set = set()
        self._timer: Optional[QTimer] = None

    def start(self) -> None:
        if self._timer is None:
            self._timer = QTimer(self)
            self._timer.setInterval(CHECK_MS)
            self._timer.timeout.connect(self.check)
            self._timer.start()

    def stop(self) -> None:
        if self._timer is not None:
            self._timer.stop()
            self._timer = None

    def check(self) -> list:
        try:
            from .. import jobs
            found = new_records(jobs.runs_root(), self.since, self.seen)
        except Exception as exc:                          # noqa: BLE001
            log.debug("job watch: %s", exc)
            return []
        for path, rec in found:
            self.seen.add(str(path))
            # 9.4.0: a refresh the app ran itself (it toasted and logged it),
            # and the job run that only handed it over, need no bar.
            # 9.7.0: nor does a run someone cancelled at its start.
            if rec.get("ran_in") == "app" or rec.get("handed_off") \
                    or rec.get("opened_app") or rec.get("cancelled"):
                continue
            try:
                self.win._on_background_job_finished(rec)
            except Exception as exc:                      # noqa: BLE001
                log.warning("background job notice failed: %s", exc)
        return found
