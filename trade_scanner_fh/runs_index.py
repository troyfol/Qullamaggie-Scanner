"""What the Runs tab lists (9.2.0). Qt-free.

`discover(folders)` walks each folder (and one level below it) and returns
one `Entry` per run output, newest first:

| kind       | what it is                                   | opens as            |
|------------|----------------------------------------------|---------------------|
| `styled`   | an in-app run file `*.tsfh.parquet`           | the results table   |
| `backtest` | a backtest folder (`run.json` + `summary.md`) | the rendered report |
| `results`  | a scan's results (`.csv` / `.xlsx` / `.parquet` / `.json`), with its `.report.json` when there is one | a table |
| `report`   | a `.report.json` whose results file is gone   | a readable report   |
| `markdown` | another `.md`                                 | rendered Markdown   |
| `text`     | `.txt` / `.log` / other `.json`               | text                |

A scan's results file, its report and its in-app file share a stem, so they
are shown once: as the in-app file when there is one (styled beats plain),
otherwise as the results file with its report attached. Files inside a
backtest folder belong to that backtest's entry.

Each entry carries the tickers its report lists (since 9.1.0) so a search for
a ticker finds every run it appeared in.
"""
from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Optional

from . import runfile

TABLE_EXT = (".csv", ".xlsx", ".parquet", ".json")
TEXT_EXT = (".txt", ".log", ".json")
MAX_ENTRIES = 5000
_TICKER = re.compile(r"^[A-Z][A-Z0-9.\-]{0,9}$")


@dataclass
class Entry:
    path: Path
    kind: str
    name: str
    when: float
    folder: Path
    source: str = ""
    rows: dict = field(default_factory=dict)
    symbols: frozenset = frozenset()
    report: Optional[Path] = None
    related: list = field(default_factory=list)       # other files of the same run

    @property
    def when_text(self) -> str:
        return datetime.fromtimestamp(self.when).strftime("%Y-%m-%d %H:%M")

    @property
    def rows_text(self) -> str:
        if not self.rows:
            return ""
        return ", ".join(f"{k} {v}" for k, v in self.rows.items())

    def matches(self, query: str) -> bool:
        q = query.strip()
        if not q:
            return True
        hay = f"{self.name} {self.path} {self.kind} {self.source}".lower()
        if all(w in hay for w in q.lower().split()):
            return True
        return bool(_TICKER.match(q.upper())) and q.upper() in self.symbols


def _symbols_from_report(rep: dict) -> frozenset:
    out = set()
    for p in (rep or {}).get("periods") or []:
        out.update(str(s) for s in p.get("symbols") or [])
    return frozenset(out)


def _rows_from_report(rep: dict) -> dict:
    return {p.get("label"): int(p.get("rows") or 0) for p in (rep or {}).get("periods") or []
            if p.get("label")}


def _read_json(p: Path) -> Optional[dict]:
    try:
        d = json.loads(p.read_text(encoding="utf-8"))
        return d if isinstance(d, dict) else None
    except (OSError, ValueError):
        return None


def _mtime(p: Path) -> float:
    try:
        return p.stat().st_mtime
    except OSError:
        return 0.0


def _is_backtest(d: Path) -> bool:
    return (d / "run.json").is_file() and (d / "summary.md").is_file()


def _walk(folder: Path, depth: int):
    """Files and backtest folders under `folder`, `depth` levels down."""
    try:
        children = sorted(folder.iterdir())
    except OSError:
        return
    for c in children:
        if c.name.startswith("."):
            continue
        if c.is_dir():
            if _is_backtest(c):
                yield c
            elif depth > 0 and c.name not in ("cache", "__pycache__"):
                yield from _walk(c, depth - 1)
        else:
            yield c


def discover(folders, *, depth: int = 1, limit: int = MAX_ENTRIES) -> list:
    entries, claimed = [], set()
    seen_folders = set()
    for folder in folders:
        folder = Path(folder)
        key = str(folder.resolve()).lower() if folder.exists() else str(folder).lower()
        if key in seen_folders or not folder.is_dir():
            continue
        seen_folders.add(key)
        items = list(_walk(folder, depth))
        files = [p for p in items if p.is_file()]
        # 1. backtest folders
        for d in (p for p in items if p.is_dir()):
            run = _read_json(d / "run.json") or {}
            dates = run.get("dates") if isinstance(run.get("dates"), dict) else {}
            variants = [v.get("name") for v in run.get("variants") or [] if isinstance(v, dict)]
            rows = {"dates": int(dates.get("count") or 0)} if dates.get("count") else {}
            if variants:
                rows["variants"] = len(variants)
            entries.append(Entry(path=d, kind="backtest", name=d.name, when=_mtime(d / "run.json"),
                                 folder=folder, source="backtest", rows=rows,
                                 related=[d / "summary.md", d / "summary.xlsx", d / "signals.csv"]))
        # 2. in-app run files
        for p in files:
            if not p.name.endswith(runfile.SUFFIX):
                continue
            meta = runfile.read_run_meta(p)
            if meta is None:
                continue
            rep = meta.get("report") or {}
            stem = p.name[:-len(runfile.SUFFIX)]
            sibs = [q for q in files if q is not p and (q.stem == stem or q.name == f"{stem}.report.json")]
            claimed.update(str(q) for q in sibs)
            created = meta.get("created")
            try:
                when = datetime.fromisoformat(created).timestamp() if created else _mtime(p)
            except ValueError:
                when = _mtime(p)
            entries.append(Entry(path=p, kind="styled", name=meta.get("name") or stem, when=when,
                                 folder=folder, source=meta.get("source", ""),
                                 rows=meta.get("rows") or _rows_from_report(rep),
                                 symbols=_symbols_from_report(rep), related=sibs))
        # 3. scan results with their reports
        for p in files:
            if str(p) in claimed or not p.name.endswith(".report.json"):
                continue
            rep = _read_json(p) or {}
            stem = p.name[:-len(".report.json")]
            out = (rep.get("outputs") or {}).get("results")
            res = Path(out) if out and Path(out).exists() else next(
                (q for q in files if q.stem == stem and q.suffix.lower() in TABLE_EXT
                 and not q.name.endswith((".report.json", runfile.SUFFIX))), None)
            claimed.add(str(p))
            if res is not None:
                claimed.add(str(res))
            entries.append(Entry(path=res or p, kind="results" if res else "report",
                                 name=stem, when=_mtime(res or p), folder=folder,
                                 source=rep.get("source") or (
                                     "cli" if rep.get("spec_file") is not None else ""),
                                 rows=_rows_from_report(rep), symbols=_symbols_from_report(rep),
                                 report=p))
        # 4. everything else
        for p in files:
            if str(p) in claimed or p.name.endswith(runfile.SUFFIX):
                continue
            ext = p.suffix.lower()
            if ext == ".md":
                kind = "markdown"
            elif ext in (".csv", ".xlsx", ".parquet"):
                kind = "results"
            elif ext in TEXT_EXT:
                kind = "text"
            else:
                continue
            entries.append(Entry(path=p, kind=kind, name=p.stem, when=_mtime(p), folder=folder))
        if len(entries) >= limit:
            break
    entries.sort(key=lambda e: e.when, reverse=True)
    return entries[:limit]


def default_folders() -> list:
    """The app's own run folder, then every background job's output folder."""
    from . import jobs
    from .gui import app_runs           # Qt-free; looked up live so tests can redirect it
    folders = [app_runs.app_runs_dir()]
    try:
        for job in jobs.load_jobs():
            folders.extend(job_output_folders(job.argv))
    except Exception:                                    # noqa: BLE001
        pass
    out, seen = [], set()
    for f in folders:
        k = str(f).lower()
        if k not in seen:
            seen.add(k)
            out.append(Path(f))
    return out


def job_output_folders(argv: list) -> list:
    """Where a job's command writes: --out's folder, else beside its spec or
    config (the command line's defaults)."""
    def opt(flag):
        try:
            return argv[argv.index(flag) + 1]
        except (ValueError, IndexError):
            return None
    out = opt("--out")
    if out:
        return [Path(out).parent]
    for flag in ("--spec", "--config"):
        v = opt(flag)
        if v:
            return [Path(v).parent]
    return []
