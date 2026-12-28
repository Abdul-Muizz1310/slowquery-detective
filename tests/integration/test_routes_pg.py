"""Spec 08 section 15 on real Postgres: the v1 and alias routes, and read-after-write."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from typing import Any

import asyncpg
import pytest
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine
from testcontainers.community.postgres import PostgresContainer

from slowquery_detective import SlowquerySettings
from slowquery_detective.core.schemas import QueryListV1, RequestViewV1, StatusV1
from tests import route_checks

pytestmark = pytest.mark.integration


@pytest.fixture()
async def dsn(pg: PostgresContainer) -> AsyncIterator[str]:
    """The test database without the ``slowquery`` schema."""
    dsn = pg.get_connection_url(driver=None)
    conn = await asyncpg.connect(dsn)
    await conn.execute("DROP SCHEMA IF EXISTS slowquery CASCADE")
    yield dsn
    await conn.close()


def engine_of(dsn: str) -> AsyncEngine:
    return create_async_engine(dsn.replace("postgresql://", "postgresql+asyncpg://"))


@pytest.fixture()
async def engine(dsn: str) -> AsyncIterator[AsyncEngine]:
    made = engine_of(dsn)
    yield made
    await made.dispose()


async def test_API_13_to_API_15_API_17_API_27_on_postgres(dsn: str, engine: AsyncEngine) -> None:
    app, detective = route_checks.host(engine, store_url=dsn)
    async with route_checks.client(app) as c:
        await route_checks.fill(detective)
        for check in route_checks.CHECKS:
            await check(c)
        await route_checks.check_a_long_request(c, detective)


async def test_API_29_another_process_sees_it_within_the_bound(dsn: str) -> None:
    settings = SlowquerySettings(flush_interval_s=0.5)
    engines = engine_of(dsn), engine_of(dsn)
    (app_a, _), (app_b, _) = (
        route_checks.host(e, store_url=dsn, settings=settings) for e in engines
    )
    async with route_checks.client(app_a) as a, route_checks.client(app_b) as b:
        await a.get("/three", headers={"X-Request-Id": "R"})
        await route_checks.v1(b, RequestViewV1, "/requests/R")  # it may miss it
        await asyncio.sleep(settings.flush_interval_s + 1.0)
        view = await route_checks.v1(b, RequestViewV1, "/requests/R")
        assert len(view.statements) == 3
        assert len((await route_checks.v1(b, QueryListV1, "/queries")).items) == 3
    for e in engines:
        await e.dispose()


async def test_ST_05_a_newer_schema_answers_503_and_the_status_says_so(
    dsn: str, engine: AsyncEngine
) -> None:
    app, _ = route_checks.host(engine, store_url=dsn)
    async with route_checks.client(app) as c:
        await c.get("/three", headers={"X-Request-Id": "R"})
        assert (await route_checks.v1(c, StatusV1, "/status")).store.schema_version == 2
    conn = await asyncpg.connect(dsn)
    await conn.execute("INSERT INTO slowquery.schema_version (version) VALUES (3)")
    before = await conn.fetchval("SELECT sum(call_count) FROM slowquery.query_fingerprints")

    newer = engine_of(dsn)
    app, _ = route_checks.host(newer, store_url=dsn)
    async with route_checks.client(app) as c:
        await c.get("/three", headers={"X-Request-Id": "R"})
        for path, detail in (
            ("/v1/queries", "store_unavailable"),
            ("/v1/requests/R", "store_unavailable"),
            ("/queries", "slowquery store unavailable"),
        ):
            answer = await c.get(f"/_slowquery{path}")
            assert (answer.status_code, answer.json()) == (503, {"detail": detail})
        store = (await route_checks.v1(c, StatusV1, "/status")).store
        assert (store.kind, store.state, store.schema_version) == ("postgres", "schema_too_new", 3)
    after = await conn.fetchval("SELECT sum(call_count) FROM slowquery.query_fingerprints")
    assert after == before == 3
    await conn.close()
    await newer.dispose()


async def test_a_row_that_postgres_refuses_is_not_quoted_in_the_log(
    dsn: str, engine: AsyncEngine, caplog: pytest.LogCaptureFixture
) -> None:
    app, detective = route_checks.host(engine, store_url=dsn)
    async with route_checks.client(app) as c:
        conn = await asyncpg.connect(dsn)
        await conn.execute(
            "ALTER TABLE slowquery.query_fingerprints ADD CONSTRAINT no_more CHECK (false) NOT VALID"
        )
        await conn.close()
        await c.get("/three", headers={"X-Request-Id": "zqrequest"})
        await detective.flush()
    [record] = [r for r in caplog.records if r.getMessage().endswith("store.unavailable")]
    assert record.exc_info is not None and "23514" in caplog.text
    for word in ("select ?", "zqrequest", "Failing row"):
        assert word not in caplog.text, word


async def test_ST_20_a_row_of_0_2_has_the_v1_shape(dsn: str, engine: AsyncEngine) -> None:
    app, _ = route_checks.host(engine, store_url=dsn)
    async with route_checks.client(app) as c:
        conn = await asyncpg.connect(dsn)
        await conn.execute(
            "INSERT INTO slowquery.query_fingerprints (service, id, canonical_sql, first_seen,"
            " last_seen, call_count, total_ms, max_ms)"
            " VALUES ('one', $1, 'SELECT OLD', now(), now(), 2, 5, 4)",
            "e" * 16,
        )
        await conn.close()
        [row] = (await route_checks.v1(c, QueryListV1, "/queries")).items
        assert (row.scheme, row.kind, row.mean_ms, row.has_plan) == (1, "unknown", 2.5, False)
        unknown: Any = await route_checks.v1(c, QueryListV1, "/queries", kind="unknown")
        assert [r.id for r in unknown.items] == ["e" * 16]
