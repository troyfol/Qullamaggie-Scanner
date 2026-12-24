"""The app's skip lists and the files they live in (10.0.1).

The app keeps each list in memory and writes the whole of it back. That was
safe while nothing else wrote the files; since 10.0.1 the finished-jobs window
does, in its own process, while the app is open. So the app remembers what a
file held when it last read or wrote it, and before it uses or writes a list
it takes over what changed there since: added entries are added, removed ones
go. Its own unsaved changes stay.
"""
from __future__ import annotations

import logging

from .. import earnings_sources, skiplists

log = logging.getLogger("scanner.gui")

# name (as in `skiplists.FILES`) -> (window's path attribute, its set, format, label)
LISTS = {
    "ohlcv": ("_BLACKLIST_FILE", "_blacklist", "csv", "blacklist"),
    **{s.key: (s.skip_path_attr, s.skip_attr, "lines", s.skip_label)
       for s in earnings_sources.SOURCES},
    "finviz_snapshot": ("_FINVIZ_SNAPSHOT_BLACKLIST_FILE", "_finviz_snapshot_blacklist",
                        "lines", "finviz snapshot skip list"),
}


def _manager(win, name: str):
    path_attr, _set, fmt, label = LISTS[name]
    return skiplists.BlacklistManager(getattr(win, path_attr), fmt=fmt, label=label)


def _version(path):
    try:
        st = path.stat()
        return st.st_mtime_ns, st.st_size
    except OSError:
        return None


def note(win, name: str) -> None:
    """The window's set and its file are the same now."""
    mgr = _manager(win, name)
    win.__dict__.setdefault("_skip_bases", {})[name] = (
        _version(mgr.path), frozenset(getattr(win, LISTS[name][1])))


def load(win, name: str) -> None:
    mgr = _manager(win, name)
    setattr(win, LISTS[name][1], mgr.load())
    if skiplists.could_read(mgr.path):
        note(win, name)


def take_over(win, name: str) -> tuple:
    """Bring what was changed in the file since into the window's set, in
    place. Returns `(added, removed)`."""
    known = win.__dict__.get("_skip_bases", {}).get(name)
    if known is None:
        return set(), set()
    mgr = _manager(win, name)
    version, base = known
    now = _version(mgr.path)
    if now is None or now == version:
        return set(), set()
    disk = mgr.load()
    if not skiplists.could_read(mgr.path):
        return set(), set()
    live = getattr(win, LISTS[name][1])
    added, removed = (disk - base) - live, (base - disk) & live
    live |= added
    live -= removed
    win._skip_bases[name] = (now, frozenset(disk))
    if added or removed:
        log.info("%s changed outside this window: %d added, %d removed",
                 LISTS[name][3], len(added), len(removed))
    return added, removed


def take_over_all(win) -> None:
    for name in LISTS:
        try:
            take_over(win, name)
        except Exception as exc:                          # noqa: BLE001
            log.warning("%s not read again: %s", LISTS[name][3], exc)


def save(win, name: str, write) -> None:
    """`write()` saves the window's set; what others added meanwhile stays."""
    with skiplists.exclusive():
        take_over(win, name)
        write()
        note(win, name)
