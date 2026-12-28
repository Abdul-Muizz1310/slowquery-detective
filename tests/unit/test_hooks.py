"""The SQLAlchemy listeners without a server: ``docs/specs/02-hooks.md`` and H2.

The cases that need Postgres (1 to 12, 16 to 23) are in ``tests/integration/test_hooks.py``.
"""

from __future__ import annotations

import logging
from collections.abc import Iterator

import pytest
from sqlalchemy import Engine, create_engine, event
from sqlalchemy.ext.asyncio import create_async_engine

from slowquery_detective.buffer import RingBuffer
from slowquery_detective.hooks import Observation, attach, detach, is_attached


@pytest.fixture()
def engine() -> Iterator[Engine]:
    made = create_engine("sqlite://")
    yield made
    detach(made)
    made.dispose()


def run(engine: Engine, sql: str = "SELECT 1") -> None:
    with engine.connect() as conn:
        conn.exec_driver_sql(sql)


def test_13_attach_none_engine_raises() -> None:
    with pytest.raises(ValueError):
        attach(None, RingBuffer())


def test_14_attach_none_buffer_raises(engine: Engine) -> None:
    with pytest.raises(ValueError):
        attach(engine, None)  # type: ignore[arg-type]
    assert not is_attached(engine)


@pytest.mark.parametrize("bad_rate", [-0.1, 1.1, 2.0, -5.0])
def test_15_sample_rate_out_of_range(engine: Engine, bad_rate: float) -> None:
    with pytest.raises(ValueError):
        attach(engine, RingBuffer(), sample_rate=bad_rate)
    assert not is_attached(engine)


def test_02_an_async_engine_is_watched_through_its_sync_engine() -> None:
    engine = create_async_engine("sqlite+aiosqlite://")
    attach(engine, RingBuffer())
    assert is_attached(engine) and is_attached(engine.sync_engine)
    detach(engine)
    assert not is_attached(engine)


def test_06_a_second_attach_changes_nothing(
    engine: Engine, caplog: pytest.LogCaptureFixture
) -> None:
    first, second = RingBuffer(), RingBuffer()
    attach(engine, first)
    with caplog.at_level(logging.WARNING, logger="slowquery_detective.hooks"):
        attach(engine, second)
    assert [r.levelname for r in caplog.records] == ["WARNING"]
    run(engine)
    assert len(first.keys()) == 1 and not second.keys()


def test_07_detach_stops_recording_and_attach_starts_it_again(engine: Engine) -> None:
    buffer = RingBuffer()
    attach(engine, buffer)
    detach(engine)
    run(engine)
    assert not buffer.keys()
    attach(engine, buffer)
    run(engine)
    assert len(buffer.keys()) == 1


def test_invariant_8_detach_is_safe_at_any_time(engine: Engine) -> None:
    detach(None)
    detach(engine)
    attach(engine, RingBuffer())
    detach(engine)
    detach(engine)
    assert not is_attached(engine)


def test_H2_a_listener_that_cannot_be_removed_does_not_stop_the_host(
    engine: Engine, monkeypatch: pytest.MonkeyPatch
) -> None:
    buffer = RingBuffer()
    attach(engine, buffer)

    def broken(*_: object) -> None:
        raise RuntimeError("no such listener")

    with monkeypatch.context() as patch:
        patch.setattr(event, "remove", broken)
        detach(engine)
    assert not is_attached(engine)
    run(engine)  # the leftover listener does no harm


def test_11_a_failing_statement_is_recorded_and_still_raises(engine: Engine) -> None:
    seen: list[Observation] = []
    attach(engine, RingBuffer(), on_record=seen.append)
    with pytest.raises(Exception, match="no such table"):
        run(engine, "SELECT * FROM missing")
    assert [o.fingerprint.canonical_sql for o in seen] == ["select * from missing"]
