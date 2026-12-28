"""Rate-limited log records, the store outage, and the start back-off (spec 08, section 13.3).

Internal. A failing component is met again by every statement, so each event is
logged once a minute with a count of what was left out. Nothing here raises: a
log handler that fails must not reach a host request (H2).
"""

from __future__ import annotations

import logging
import math
import sys
import threading
import time
from collections import OrderedDict
from collections.abc import Callable, Mapping
from typing import Final

__all__: list[str] = []

INTERVAL_S: Final = 60.0
MAX_KEYS: Final = 64
_MAX_BACKOFF_S: Final = 60.0

Clock = Callable[[], float]


class DatabaseError(Exception):
    """Stands in a record for what a driver raised: its class and SQLSTATE, and none of its words.

    Postgres quotes the row that it refused, and SQLAlchemy the statement.
    """


def _without_words(exc: BaseException) -> BaseException:
    """``exc`` as it may be logged. An error that comes from no database stays as it is."""
    link: BaseException | None = exc
    seen: set[int] = set()
    while link is not None and id(link) not in seen:
        seen.add(id(link))
        wrapped = getattr(link, "orig", None)  # how SQLAlchemy keeps the driver's error
        if isinstance(wrapped, BaseException):
            cause = wrapped.__cause__ or wrapped
            state = getattr(cause, "sqlstate", None)
            words = f"{type(cause).__name__}, SQLSTATE {state}"
            return DatabaseError(words).with_traceback(exc.__traceback__)
        link = link.__cause__ or link.__context__
    return exc


def _emit(
    logger: logging.Logger,
    level: int,
    event: str,
    extra: Mapping[str, object],
    exc_info: bool | BaseException = False,
) -> None:
    try:
        raised = sys.exc_info()[1] if exc_info is True else exc_info or None
        shown = None if raised is None else _without_words(raised)
        logger.log(level, event, extra=dict(extra), exc_info=shown)
    except Exception:  # a handler of the host failed, and there is nobody to tell
        return


class RateLimitedLog:
    """Passes the first record of each event, then one a minute with ``suppressed=<n>``."""

    def __init__(self, logger: logging.Logger, *, now: Clock = time.monotonic) -> None:
        self._logger = logger
        self._now = now
        self._lock = threading.Lock()
        self._seen: OrderedDict[str, tuple[float, int]] = OrderedDict()  # last record, left out

    def __len__(self) -> int:
        return len(self._seen)

    def error(
        self,
        event: str,
        *,
        key: str = "",
        extra: Mapping[str, object] | None = None,
        exc_info: bool = False,
    ) -> None:
        self._log(logging.ERROR, event, key, extra, exc_info)

    def warning(
        self, event: str, *, key: str = "", extra: Mapping[str, object] | None = None
    ) -> None:
        self._log(logging.WARNING, event, key, extra, False)

    def _log(
        self,
        level: int,
        event: str,
        key: str,
        extra: Mapping[str, object] | None,
        exc_info: bool,
    ) -> None:
        """``key`` separates sources of one event, such as the rules that fail."""
        key = f"{event}:{key}"
        now = self._now()
        with self._lock:
            logged_at, suppressed = self._seen.get(key, (-math.inf, 0))
            passes = now - logged_at >= INTERVAL_S
            self._seen[key] = (now, 0) if passes else (logged_at, suppressed + 1)
            self._seen.move_to_end(key)
            if len(self._seen) > MAX_KEYS:
                self._seen.popitem(last=False)
        if passes:
            _emit(self._logger, level, event, {**(extra or {}), "suppressed": suppressed}, exc_info)


class OutageLog:
    """The store outage: one ERROR, a WARNING a minute while it lasts, one INFO at its end."""

    def __init__(self, logger: logging.Logger, *, now: Clock = time.monotonic) -> None:
        self._logger = logger
        self._now = now
        self._failures = 0
        self._logged_at = 0.0

    def failed(self, exc: Exception) -> None:
        self._failures += 1
        first, now = self._failures == 1, self._now()
        if not first and now - self._logged_at < INTERVAL_S:
            return
        self._logged_at = now
        _emit(
            self._logger,
            logging.ERROR if first else logging.WARNING,
            "slowquery_detective.store.unavailable",
            {"error": type(exc).__name__, "failures": self._failures},
            exc if first else False,
        )

    @property
    def active(self) -> bool:
        return self._failures > 0

    def recovered(self) -> None:
        failures, self._failures = self._failures, 0
        if failures:
            _emit(
                self._logger,
                logging.INFO,
                "slowquery_detective.store.recovered",
                {"failures": failures},
            )


class Backoff:
    """The wait between start attempts: 1, 2, 4, 8, 16, 32, then 60 seconds."""

    def __init__(self, *, now: Clock = time.monotonic) -> None:
        self._now = now
        self.reset()

    def reset(self) -> None:
        self._wait = 1.0
        self._until: float | None = None

    def ready(self) -> bool:
        return self._until is None or self._now() >= self._until

    def failed(self) -> None:
        self._until = self._now() + self._wait
        self._wait = min(self._wait * 2, _MAX_BACKOFF_S)
