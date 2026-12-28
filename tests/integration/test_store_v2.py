"""Spec 08 section 12 on real Postgres: what the version 2 store writes and serves.

Cases ST-08 to ST-13 and ST-15 to ST-18 through the store contract, and ST-11's reader.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine
from testcontainers.community.postgres import PostgresContainer

from slowquery_detective.pg_store import PostgresStoreWriter
from slowquery_detective.recorder import Batch
from slowquery_detective.testing import _finding, _fingerprint, check_store_contract

pytestmark = pytest.mark.integration

A = "a" * 16
NOW = datetime(2026, 12, 28, tzinfo=UTC)


def asyncpg_url(pg: PostgresContainer) -> str:
    return pg.get_connection_url(driver="asyncpg")


@pytest.fixture()
async def url(pg: PostgresContainer) -> AsyncIterator[str]:
    """The test database without the ``slowquery`` schema."""
    engine = create_async_engine(asyncpg_url(pg))
    async with engine.begin() as conn:
        await conn.execute(text("DROP SCHEMA IF EXISTS slowquery CASCADE"))
    await engine.dispose()
    yield asyncpg_url(pg)


async def test_ST_15_postgres_keeps_the_store_contract(url: str) -> None:
    async def factory() -> PostgresStoreWriter:
        engine = create_async_engine(url)
        async with engine.begin() as conn:
            await conn.execute(text("DROP SCHEMA IF EXISTS slowquery CASCADE"))
        await engine.dispose()
        return PostgresStoreWriter(url)

    await check_store_contract(factory)


async def test_ST_11_a_reader_sees_the_old_set_or_the_new_one(url: str) -> None:
    store = PostgresStoreWriter(url)
    await store.start()
    await store.write_batch("one", Batch(fingerprints={A: _fingerprint()}))
    old, new = [_finding("old_rule", "a")], [_finding("new_rule", "b")]
    await store.replace_plan_suggestions("one", A, old, NOW)
    seen: set[tuple[str, ...]] = set()
    done = asyncio.Event()

    async def read() -> None:
        while not done.is_set():
            detail = await store.get_query("one", A)
            assert detail is not None
            seen.add(tuple(s.rule_name for s in detail.query.suggestions))

    readers = [asyncio.create_task(read()) for _ in range(2)]
    for k in range(60):
        await store.replace_plan_suggestions(
            "one", A, new if k % 2 == 0 else old, NOW + timedelta(seconds=k)
        )
    done.set()
    await asyncio.gather(*readers)
    assert seen <= {("old_rule",), ("new_rule",)}
    assert len(seen) == 2
    await store.close()


async def test_ST_11_two_workers_can_replace_at_once(url: str) -> None:
    store = PostgresStoreWriter(url)
    await store.start()
    await store.write_batch("one", Batch(fingerprints={A: _fingerprint()}))
    findings = [_finding("r", "a"), _finding("words")]
    await asyncio.gather(
        *(store.replace_plan_suggestions("one", A, findings, NOW) for _ in range(8))
    )
    detail = await store.get_query("one", A)
    assert detail is not None
    assert [s.rule_name for s in detail.query.suggestions] == ["r", "words"]
    await store.close()


async def test_ST_11_two_workers_with_different_sets_leave_one_of_them(url: str) -> None:
    store, other = PostgresStoreWriter(url), PostgresStoreWriter(url)
    await store.start()
    await store.write_batch("one", Batch(fingerprints={A: _fingerprint()}))
    sets = (["a", "b", "c"], ["c", "b", "d"])  # shared rows in opposite order, too
    for k in range(25):
        at = NOW + timedelta(seconds=k)
        await asyncio.gather(
            *(
                writer.replace_plan_suggestions("one", A, [_finding(r) for r in rules], at)
                for writer, rules in zip((store, other), sets, strict=True)
            )
        )
        detail = await store.get_query("one", A)
        assert detail is not None
        assert [s.rule_name for s in detail.query.suggestions] in sets
    # A rule both sets hold was there all along.
    first_seen = {s.rule_name: s.first_seen for s in detail.query.suggestions}
    assert first_seen["b"] == first_seen["c"] == NOW
    await store.close()
    await other.close()


async def test_ST_12_traffic_and_plan_writers_do_not_deadlock(url: str) -> None:
    store = PostgresStoreWriter(url)
    await store.start()
    await store.write_batch("one", Batch(fingerprints={A: _fingerprint()}))
    rules = ["a", "b", "c", "d"]
    for _ in range(15):
        await asyncio.gather(
            store.upsert_traffic_suggestions("one", A, [_finding(r) for r in rules], NOW),
            store.upsert_traffic_suggestions("one", A, [_finding(r) for r in rules[::-1]], NOW),
            store.replace_plan_suggestions("one", A, [_finding(r) for r in rules[::-1]], NOW),
        )
    await store.close()


async def test_the_store_says_what_it_is(url: str) -> None:
    store = PostgresStoreWriter(url)
    assert (store.store_kind, store.state) == ("postgres", "starting")
    assert await store.schema_version() is None  # nothing is there yet
    await store.start()
    assert (store.state, await store.schema_version()) == ("ready", 2)
    await store.close()
