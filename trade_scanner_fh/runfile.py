"""Styled run files (9.2.0): `<name>.tsfh.parquet`.

A scan's ordinary outputs (CSV / XLSX / Parquet / JSON from the command line,
or the app's exports) keep only the visible columns. The app's styling lives
in hidden columns the table reads: `_display_only_fails` (red-on-fail),
`_earnings_aligned_dates` / `_earnings_aligned_canon` (match colours) and
`chg` (the watch-list diff). A run file keeps EVERY column of every period,
so the app can reopen a run exactly as it looked (the Runs tab).

Layout: one parquet table. The column `__tsfh_period__` says which period a
row belongs to; the rest are the period frames' own columns in their own
order. Object columns that are not plain text (dicts, lists, dates, mixed
values) are stored as JSON with type tags and listed in the metadata, so
they come back as the same Python values. The parquet's key-value metadata
`tsfh_run` holds a JSON document: the format version, the app version, the
kind (scan / lookup), where it came from (window / command / job / cli),
its name, when it was made, the period order, and the run report (with the
resolved settings, so "Load its settings" can re-apply them).

Qt-free: written by the command line (`scan --styled`), the job runner and
the app; read by the app.
"""
from __future__ import annotations

import json
import math
import os
from dataclasses import dataclass, field
from datetime import date, datetime
from pathlib import Path
from typing import Optional

import numpy as np
import pandas as pd

FORMAT = "tsfh-run"
FORMAT_VERSION = 1
SUFFIX = ".tsfh.parquet"
META_KEY = b"tsfh_run"
PERIOD_COL = "__tsfh_period__"


def styled_path_for(results_path) -> Path:
    """`x.csv` / `x.xlsx` / `x.parquet` → `x.tsfh.parquet` beside it."""
    p = Path(results_path)
    stem = p.name[:-len(SUFFIX)] if p.name.endswith(SUFFIX) else p.stem
    return p.with_name(stem + SUFFIX)


# ── value encoding ──────────────────────────────────────────────────────────

def _to_json(v):
    """A JSON-able form of `v` that `_from_json` turns back into `v`."""
    if v is None:
        return None
    if isinstance(v, (bool, np.bool_)):
        return bool(v)
    if isinstance(v, (int, np.integer)):
        return int(v)
    if isinstance(v, (float, np.floating)):
        f = float(v)
        return {"__f__": "nan"} if math.isnan(f) else (
            {"__f__": "inf" if f > 0 else "-inf"} if math.isinf(f) else f)
    if isinstance(v, str):
        return v
    if isinstance(v, pd.Timestamp):
        return {"__ts__": v.isoformat()} if not pd.isna(v) else None
    if isinstance(v, datetime):
        return {"__ts__": pd.Timestamp(v).isoformat()}
    if isinstance(v, date):
        return {"__d__": v.isoformat()}
    if isinstance(v, np.datetime64):
        return {"__ts__": pd.Timestamp(v).isoformat()} if not pd.isna(v) else None
    if isinstance(v, dict):
        if all(isinstance(k, str) for k in v):
            return {"__dict__": {k: _to_json(x) for k, x in v.items()}}
        return {"__pairs__": [[_to_json(k), _to_json(x)] for k, x in v.items()]}
    if isinstance(v, (set, frozenset)):
        return {"__set__": [_to_json(x) for x in sorted(v, key=repr)]}
    if isinstance(v, tuple):
        return {"__tuple__": [_to_json(x) for x in v]}
    if isinstance(v, (list, np.ndarray, pd.Series)):
        return [_to_json(x) for x in list(v)]
    return {"__repr__": repr(v)}


def _from_json(v):
    if isinstance(v, list):
        return [_from_json(x) for x in v]
    if not isinstance(v, dict):
        return v
    if "__f__" in v:
        return float(v["__f__"])
    if "__ts__" in v:
        return pd.Timestamp(v["__ts__"])
    if "__d__" in v:
        return date.fromisoformat(v["__d__"])
    if "__dict__" in v:
        return {k: _from_json(x) for k, x in v["__dict__"].items()}
    if "__pairs__" in v:
        return {_hashable(_from_json(k)): _from_json(x) for k, x in v["__pairs__"]}
    if "__set__" in v:
        return {_hashable(_from_json(x)) for x in v["__set__"]}
    if "__tuple__" in v:
        return tuple(_from_json(x) for x in v["__tuple__"])
    if "__repr__" in v:
        return v["__repr__"]
    return {k: _from_json(x) for k, x in v.items()}


def _hashable(v):
    return tuple(v) if isinstance(v, list) else v


def _is_missing(v) -> bool:
    try:
        return v is None or (not isinstance(v, (str, dict, list, tuple, set)) and bool(pd.isna(v)))
    except (TypeError, ValueError):
        return False


def _needs_json(col: pd.Series) -> bool:
    """An object column that is not plain text (or text with gaps)."""
    if col.dtype != object:
        return False
    return any(not isinstance(v, str) and not _is_missing(v) for v in col)


# ── write / read ────────────────────────────────────────────────────────────

def write_run_file(path, frames: dict, period_order: list, *, report: Optional[dict] = None,
                   kind: str = "scan", source: str = "cli", name: str = "",
                   created: Optional[str] = None, extra: Optional[dict] = None) -> Path:
    """Write every period frame (all columns) to `path` atomically."""
    import pyarrow as pa
    import pyarrow.parquet as pq
    from . import __version__

    path = Path(path)
    order = [lbl for lbl in period_order if lbl in frames]
    parts, columns = [], [PERIOD_COL]
    for lbl in order:
        df = frames[lbl]
        if df is None:
            continue
        part = df.reset_index(drop=True).copy()
        part.columns = [str(c) for c in part.columns]
        for c in part.columns:
            if c not in columns:
                columns.append(c)
        part.insert(0, PERIOD_COL, lbl)
        parts.append(part)
    table = (pd.concat(parts, ignore_index=True, sort=False) if parts
             else pd.DataFrame(columns=[PERIOD_COL]))
    table = table.reindex(columns=columns)
    encoded = []
    for c in table.columns:
        if c != PERIOD_COL and _needs_json(table[c]):
            table[c] = [None if _is_missing(v) and not isinstance(v, (dict, list))
                        else json.dumps(_to_json(v), separators=(",", ":"))
                        for v in table[c]]
            encoded.append(c)
    meta = {
        "format": FORMAT, "format_version": FORMAT_VERSION, "app_version": __version__,
        "kind": kind, "source": source, "name": name,
        "created": created or datetime.now().isoformat(timespec="seconds"),
        "period_order": order,
        "rows": {lbl: int(len(frames[lbl])) for lbl in order if frames[lbl] is not None},
        "frame_columns": {lbl: [str(c) for c in frames[lbl].columns]
                          for lbl in order if frames[lbl] is not None},
        "encoded": encoded,
        "report": report,
        **(extra or {}),
    }
    arrow = pa.Table.from_pandas(table, preserve_index=False)
    md = dict(arrow.schema.metadata or {})
    md[META_KEY] = json.dumps(meta, default=str, separators=(",", ":")).encode("utf-8")
    arrow = arrow.replace_schema_metadata(md)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    try:
        pq.write_table(arrow, tmp, compression="zstd")
        os.replace(tmp, path)
    finally:
        if tmp.exists():
            try:
                tmp.unlink()
            except OSError:
                pass
    return path


def read_run_meta(path) -> Optional[dict]:
    """The run's metadata (no rows read), or None when `path` is not a run file."""
    try:
        import pyarrow.parquet as pq
        md = pq.read_schema(path).metadata or {}
        raw = md.get(META_KEY)
        if not raw:
            return None
        meta = json.loads(raw.decode("utf-8"))
        return meta if meta.get("format") == FORMAT else None
    except Exception:                                   # noqa: BLE001
        return None


def is_run_file(path) -> bool:
    return read_run_meta(path) is not None


@dataclass
class RunFile:
    path: Path
    frames: dict
    period_order: list
    meta: dict = field(default_factory=dict)

    @property
    def report(self) -> dict:
        return self.meta.get("report") or {}

    @property
    def kind(self) -> str:
        return self.meta.get("kind", "scan")


def read_run_file(path) -> RunFile:
    """Read a run file back into per-period frames, each with its own columns
    in their original order and its hidden values restored."""
    path = Path(path)
    meta = read_run_meta(path)
    if meta is None:
        raise ValueError(f"{path.name} is not a Trade Scanner run file")
    table = pd.read_parquet(path)
    for c in meta.get("encoded", []):
        if c in table.columns:
            table[c] = [np.nan if v is None else _from_json(json.loads(v)) for v in table[c]]
    frames = {}
    cols = meta.get("frame_columns", {})
    for lbl in meta.get("period_order", []):
        part = table[table[PERIOD_COL] == lbl].drop(columns=[PERIOD_COL])
        keep = [c for c in cols.get(lbl, list(part.columns)) if c in part.columns]
        frames[lbl] = part[keep].reset_index(drop=True)
    return RunFile(path=path, frames=frames, period_order=list(meta.get("period_order", [])),
                   meta=meta)
