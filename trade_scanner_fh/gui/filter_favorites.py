"""
Filter favorites (v9.0.0, Phase 10) — the panel rows the user starred.

One small JSON file in DATA_DIR, shared by every preset and never saved in
one: ``{"version": 1, "favorites": ["hv_pct", "atr_ratio", ...]}``. Starred
rows also show in the panel's Favorites category, which comes first.

Pure data + JSON, no Qt. A missing, unreadable or malformed file is "no
favorites" (logged), never an error: a corrupt file must not cost the user
the panel. Writes are atomic (`config.atomic_write_text`).
"""

from __future__ import annotations

import json
import logging
from pathlib import Path

from .. import config

log = logging.getLogger("scanner.gui")

_FILE_VERSION = 1


def _favorites_path() -> Path:
    """Resolved at call time so tests that monkeypatch config.DATA_DIR (or
    this function) are honoured."""
    return config.DATA_DIR / config.FILTER_FAVORITES_FILE


def load_favorites(known=None) -> list:
    """The starred row keys, in the order saved, without duplicates.

    `known` (optional): the panel's row keys. A key the panel no longer has
    (a family removed in a later version) is dropped quietly, so the
    Favorites category never shows a hole."""
    try:
        data = json.loads(_favorites_path().read_text(encoding="utf-8"))
    except FileNotFoundError:
        return []
    except (OSError, UnicodeDecodeError, ValueError) as exc:
        log.warning("filter favorites unreadable, starting with none: %s", exc)
        return []
    items = data.get("favorites") if isinstance(data, dict) else None
    if not isinstance(items, list):
        log.warning("filter favorites: no list in the file, starting with none")
        return []
    keep = None if known is None else set(known)
    out, seen = [], set()
    for item in items:
        if not isinstance(item, str) or not item or item in seen:
            continue
        if keep is not None and item not in keep:
            continue
        seen.add(item)
        out.append(item)
    return out


def save_favorites(keys) -> bool:
    """Atomic write of the starred keys. Returns False (and logs) instead
    of raising: a read-only data folder costs the stars, not the app."""
    seen, ordered = set(), []
    for k in keys:
        if isinstance(k, str) and k and k not in seen:
            seen.add(k)
            ordered.append(k)
    payload = {"version": _FILE_VERSION, "favorites": ordered}
    try:
        config.atomic_write_text(_favorites_path(), json.dumps(payload, indent=1))
        return True
    except OSError as exc:
        log.warning("filter favorites write failed: %s", exc)
        return False
