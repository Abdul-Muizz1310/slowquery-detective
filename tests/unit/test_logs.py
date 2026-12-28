"""Spec 08 section 13.3: rate-limited records, the store outage, the start back-off (BD-12)."""

from __future__ import annotations

import logging
import threading

import pytest

from slowquery_detective.logs import Backoff, OutageLog, RateLimitedLog

LOGGER = logging.getLogger("slowquery_detective.test_logs")


class Clock:
    def __init__(self) -> None:
        self.now = 1_000.0

    def __call__(self) -> float:
        return self.now


@pytest.fixture()
def clock() -> Clock:
    return Clock()


@pytest.fixture()
def log(clock: Clock, caplog: pytest.LogCaptureFixture) -> RateLimitedLog:
    caplog.set_level(logging.DEBUG, logger=LOGGER.name)
    return RateLimitedLog(LOGGER, now=clock)


def test_the_first_record_passes_and_the_next_minute_is_counted(
    log: RateLimitedLog, clock: Clock, caplog: pytest.LogCaptureFixture
) -> None:
    for _ in range(5):
        log.error("event", extra={"service": "one"})
        clock.now += 11.0  # the fifth at 44 s
    assert [(r.getMessage(), r.levelname, r.service) for r in caplog.records] == [  # type: ignore[attr-defined]
        ("event", "ERROR", "one")
    ]
    clock.now = 1_060.0  # sixty seconds after the first
    log.error("event")
    log.error("event")
    assert [r.suppressed for r in caplog.records] == [0, 4]  # type: ignore[attr-defined]


def test_each_key_has_its_own_minute(log: RateLimitedLog, caplog: pytest.LogCaptureFixture) -> None:
    log.warning("a")
    log.error("b")
    log.warning("a")
    assert [(r.getMessage(), r.levelname) for r in caplog.records] == [
        ("a", "WARNING"),
        ("b", "ERROR"),
    ]


def test_a_traceback_is_logged_only_when_asked_for(
    log: RateLimitedLog, caplog: pytest.LogCaptureFixture
) -> None:
    try:
        raise RuntimeError("inside")
    except RuntimeError:
        log.error("with", exc_info=True)
        log.error("without")
    with_traceback, without = caplog.records
    assert with_traceback.exc_info is not None and with_traceback.exc_info[0] is RuntimeError
    assert not without.exc_info


class DriverError(Exception):
    sqlstate = "23514"


class WrappedError(Exception):
    """As SQLAlchemy wraps what a driver raised."""

    def __init__(self, orig: Exception) -> None:
        super().__init__(f"{orig} [parameters: zqparameter]")
        self.orig = orig


@pytest.mark.parametrize("nested", [False, True])
def test_a_database_error_is_logged_without_its_words(
    clock: Clock, log: RateLimitedLog, caplog: pytest.LogCaptureFixture, nested: bool
) -> None:
    """Postgres quotes the row it refused: DETAIL: Failing row contains (...)."""

    refused = DriverError("DETAIL: Failing row contains (zqrow)")

    def write() -> None:
        try:
            raise WrappedError(refused)
        except WrappedError as exc:
            if nested:
                raise RuntimeError("the write failed") from exc
            raise

    try:
        write()
    except Exception as exc:
        log.error("event", exc_info=True)
        OutageLog(LOGGER, now=clock).failed(exc)
    assert len(caplog.records) == 2
    assert "zq" not in caplog.text
    assert caplog.text.count("DriverError, SQLSTATE 23514") == 2
    assert caplog.text.count("in write") == 2  # where it happened


def test_another_error_keeps_its_words(
    log: RateLimitedLog, caplog: pytest.LogCaptureFixture
) -> None:
    try:
        raise ConnectionRefusedError("no route to 10.0.0.5")
    except ConnectionRefusedError:
        log.error("event", exc_info=True)
    assert "ConnectionRefusedError: no route to 10.0.0.5" in caplog.text


def test_BD_12_64_keys_are_kept_and_the_least_used_goes(
    log: RateLimitedLog, caplog: pytest.LogCaptureFixture
) -> None:
    for k in range(64):
        log.error(f"event-{k}")
    log.error("event-0")  # suppressed, and now the most recently used
    log.error("event-64")  # the 65th key evicts event-1
    assert len(log) == 64
    caplog.clear()
    log.error("event-0")
    assert caplog.records == []  # still remembered
    log.error("event-1")
    assert [r.getMessage() for r in caplog.records] == ["event-1"]  # forgotten, so new
    assert len(log) == 64


def test_threads_share_one_minute(log: RateLimitedLog, caplog: pytest.LogCaptureFixture) -> None:
    barrier = threading.Barrier(8)

    def shout() -> None:
        barrier.wait()
        for _ in range(200):
            log.error("event")

    threads = [threading.Thread(target=shout) for _ in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert len(caplog.records) == 1


def test_a_handler_that_fails_reaches_no_caller(clock: Clock) -> None:
    class Broken(logging.Logger):
        def log(self, *_: object, **__: object) -> None:
            raise OSError("disk full")

    RateLimitedLog(Broken("broken"), now=clock).error("event")
    OutageLog(Broken("broken"), now=clock).failed(OSError())


# ---------------------------------------------------------------------------
# The store outage
# ---------------------------------------------------------------------------


def test_an_outage_is_one_error_a_warning_a_minute_and_one_info(
    clock: Clock, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG, logger=LOGGER.name)
    outage = OutageLog(LOGGER, now=clock)
    outage.recovered()  # no outage: nothing to say
    for second in range(0, 130, 10):
        clock.now = 1_000.0 + second
        try:
            raise ConnectionRefusedError("no route")
        except ConnectionRefusedError as exc:
            outage.failed(exc)
    outage.recovered()
    outage.recovered()

    got = [(r.levelname, r.getMessage(), bool(r.exc_info)) for r in caplog.records]
    assert got == [
        ("ERROR", "slowquery_detective.store.unavailable", True),
        ("WARNING", "slowquery_detective.store.unavailable", False),
        ("WARNING", "slowquery_detective.store.unavailable", False),
        ("INFO", "slowquery_detective.store.recovered", False),
    ]
    assert [r.failures for r in caplog.records] == [1, 7, 13, 13]  # type: ignore[attr-defined]
    assert {r.error for r in caplog.records[:3]} == {"ConnectionRefusedError"}  # type: ignore[attr-defined]


def test_a_second_outage_starts_over(clock: Clock, caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.DEBUG, logger=LOGGER.name)
    outage = OutageLog(LOGGER, now=clock)
    for _ in range(2):
        outage.failed(OSError())
        outage.recovered()
    assert [r.levelname for r in caplog.records] == ["ERROR", "INFO", "ERROR", "INFO"]


# ---------------------------------------------------------------------------
# The start back-off
# ---------------------------------------------------------------------------


def test_the_back_off_doubles_to_a_minute_and_resets(clock: Clock) -> None:
    backoff = Backoff(now=clock)
    assert backoff.ready()
    waits = []
    for _ in range(8):
        backoff.failed()
        start = clock.now
        while not backoff.ready():
            clock.now += 0.5
        waits.append(clock.now - start)
    assert waits == [1, 2, 4, 8, 16, 32, 60, 60]
    backoff.failed()
    assert not backoff.ready()
    backoff.reset()
    assert backoff.ready()
    backoff.failed()
    clock.now += 1.0
    assert backoff.ready()  # from one second again
