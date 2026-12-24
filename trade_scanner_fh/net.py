"""Is the internet there? (10.0.0) - Qt-free.

A refresh used to treat a lost connection like a source's refusal: the price
update gave up after three minutes, and a weekly sweep ran through its whole
list collecting errors, then counted as done for a week. Every long loop now
asks `online()` when several requests in a row failed, and `wait_online()`
holds it until the connection is back, so it goes on where it stopped.
"""
from __future__ import annotations

import logging
import socket
import time
from typing import Callable, Optional

from . import config

log = logging.getLogger("scanner.net")

# Class names of connection-level failures, across curl_cffi, requests, urllib
# and the standard library. Matched by name so this module imports none of them.
_CONNECTION_ERRORS = frozenset({
    "ConnectionError", "ConnectTimeout", "ReadTimeout", "Timeout", "TimeoutError", "DNSError",
    "ProxyError", "SSLError", "CurlError", "ChunkedEncodingError", "IncompleteRead",
    "InterfaceError", "gaierror", "URLError", "NewConnectionError", "MaxRetryError",
    "ConnectionResetError", "ConnectionAbortedError", "ConnectionRefusedError",
})
_ANSWERED = frozenset({"HTTPError"})          # the server answered, with an error


# What a refresh shows while a loop deep inside a source waits (`listen`).
_listener: Optional[Callable[[str], None]] = None


_waiting: Optional[Callable[[], None]] = None


def listen(say: Optional[Callable[[str], None]],
           waiting: Optional[Callable[[], None]] = None) -> None:
    """Where `wait_online` reports when its caller gave it no `say`; None ends it.
    `waiting`: called every so often during a wait on purpose, so that a refresh
    can tell it from a source that hangs (`refresh.Run.beat`)."""
    global _listener, _waiting
    _listener, _waiting = say, waiting


def still_waiting() -> None:
    """A loop that waits on purpose says so."""
    if _waiting is not None:
        _waiting()


def is_connection_error(exc: BaseException) -> bool:
    """Did the request fail before the server answered (no connection, a
    timeout, a reset)? An HTTP error status is an answer."""
    names = {c.__name__ for c in type(exc).__mro__}
    if names & _ANSWERED:
        return False
    return bool(names & _CONNECTION_ERRORS)


def online(timeout: Optional[float] = None) -> bool:
    """Can this PC open a new connection to any of a few well-known hosts?"""
    wait = float(config.NET_CHECK_TIMEOUT_SEC if timeout is None else timeout)
    for host in config.NET_CHECK_HOSTS:
        try:
            with socket.create_connection((host, 443), timeout=wait):
                return True
        except OSError as exc:
            log.debug("connection test: %s - %s", host, exc)
    return False


def wait_online(*, pause: Callable[[float], bool],
                say: Optional[Callable[[str], None]] = None,
                max_hours: Optional[float] = None) -> bool:
    """Hold until the connection is back. True: it is (at once when it was
    never gone); False: stopped, or still gone after `max_hours`.

    `pause(seconds)` waits and returns True to stop (`threading.Event.wait`)."""
    if online():
        return True
    say = say or _listener
    limit = float(config.NET_WAIT_MAX_HOURS if max_hours is None else max_hours) * 3600.0
    started = time.monotonic()
    every = float(config.NET_WAIT_EVERY_SEC)
    msg = (f"No internet connection: waiting, and testing again every {every:.0f} s "
           f"(for up to {limit / 3600.0:.0f} h)...")
    log.warning(msg)
    if say:
        say(msg)
    while time.monotonic() - started < limit:
        if pause(every):
            return False
        still_waiting()
        if online():
            msg = (f"The internet connection is back after "
                   f"{(time.monotonic() - started) / 60.0:.0f} min: going on.")
            log.info(msg)
            if say:
                say(msg)
            return True
    msg = f"Still no internet connection after {limit / 3600.0:.0f} h: stopping here."
    log.warning(msg)
    if say:
        say(msg)
    return False


GO_ON, BACK, STOP = "", "back", "stop"


class LossWatch:
    """Notices a lost connection in a loop over tickers, and waits it out.

        state = watch.note(i, failed)     # after ticker i; failed = no answer
        GO_ON   carry on
        BACK    the connection was gone and is back: ask again from `watch.first`
        STOP    stopped while waiting, or it stayed away
    """

    def __init__(self, *, pause: Callable[[float], bool], after: Optional[int] = None,
                 say: Optional[Callable[[str], None]] = None,
                 before: Optional[Callable[[], None]] = None):
        self._pause, self._say = pause, say
        self._before = before                 # called before a wait: save what there is
        self._after = int(after or config.FILL_NET_CHECK_AFTER)
        self._row = 0
        self.first = 0

    def note(self, i: int, failed: bool) -> str:
        if not failed:
            self._row = 0
            return GO_ON
        if not self._row:
            self.first = i
        self._row += 1
        if self._row % self._after or online():
            return GO_ON
        self._row = 0
        if self._before is not None:
            self._before()
        return BACK if wait_online(pause=self._pause, say=self._say) else STOP
