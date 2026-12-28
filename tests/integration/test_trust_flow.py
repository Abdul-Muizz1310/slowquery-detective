"""Spec 08 section 14 on real Postgres: TR-01, TR-02, TR-07, TR-11, TR-19 and RU-44."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import asyncpg
import httpx
import pytest
from fastapi import FastAPI, Request
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from slowquery_detective import install, request_scope
from tests.integration.hosts import PLATFORM, authorize, inkthread_host

pytestmark = pytest.mark.integration


@pytest.fixture()
async def store_url(lab: asyncpg.Connection, lab_dsn: str) -> AsyncIterator[str]:
    """The lab database, without a store when the test starts and when it ends."""
    await lab.execute("DROP SCHEMA IF EXISTS slowquery CASCADE")
    yield lab_dsn
    await lab.execute("DROP SCHEMA IF EXISTS slowquery CASCADE")


@pytest.fixture()
async def engine(lab_dsn: str) -> AsyncIterator[AsyncEngine]:
    made = create_async_engine(lab_dsn.replace("postgresql://", "postgresql+asyncpg://"))
    yield made
    await made.dispose()


@asynccontextmanager
async def client(app: FastAPI) -> AsyncIterator[httpx.AsyncClient]:
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://t") as made:
            yield made


async def request_rows(lab: asyncpg.Connection) -> dict[str, int]:
    rows = await lab.fetch(
        "SELECT request_id, sum(calls)::int AS calls FROM slowquery.request_stats GROUP BY 1"
    )
    return {row["request_id"]: row["calls"] for row in rows}


async def test_TR_02_TR_19_only_the_platform_request_is_stored(
    lab: asyncpg.Connection, store_url: str, engine: AsyncEngine
) -> None:
    app = inkthread_host(engine, store_url=store_url)
    async with client(app) as c:
        await c.get("/work", headers={"X-Request-Id": "OURS"} | PLATFORM)
        await c.get("/work", headers={"X-Request-Id": "THEIRS"})
        ours = await c.get("/_slowquery/queries", params={"request_id": "OURS"}, headers=PLATFORM)
        theirs = await c.get(
            "/_slowquery/queries", params={"request_id": "THEIRS"}, headers=PLATFORM
        )
        everything = await c.get("/_slowquery/queries", headers=PLATFORM)
    assert {r["fingerprint"]: r["call_count"] for r in ours.json()} == {
        "select cast(? as int) as first": 2,
        "select cast(? as int) as second": 1,
    }
    assert theirs.json() == []
    assert sum(r["call_count"] for r in everything.json()) == 6
    assert await request_rows(lab) == {"OURS": 3}
    with pytest.raises(TypeError, match="trust_request"):
        inkthread_host(engine, trust_request=authorize)


async def test_TR_01_TR_07_TR_11_anonymous_ids_leave_no_row(
    lab: asyncpg.Connection, store_url: str, engine: AsyncEngine
) -> None:
    app = FastAPI()

    @app.get("/one")
    async def one() -> None:
        async with engine.connect() as conn:
            await conn.execute(text("SELECT 1 AS one"))

    install(app, engine, service="one", store_url=store_url)
    async with client(app) as c:
        for k in range(2_000):
            await c.get("/one", headers={"X-Request-Id": f"R{k}"})
        with request_scope("JOB-1"):
            async with engine.connect() as conn:
                await conn.execute(text("SELECT 1 AS one"))
    assert await request_rows(lab) == {"JOB-1": 1}
    assert await lab.fetchval("SELECT sum(call_count) FROM slowquery.query_fingerprints") == 2_001


async def test_RU_44_LAB_4_through_an_endpoint(
    lab: asyncpg.Connection, store_url: str, engine: AsyncEngine
) -> None:
    await lab.execute("CREATE INDEX lab_orders_customer_id ON lab.orders (customer_id)")
    app = FastAPI()

    @app.get("/lab/n-plus-one")
    async def n_plus_one() -> int:
        found = 0
        async with engine.connect() as conn:
            for customer in range(1, 26):
                rows = await conn.execute(
                    text("SELECT id, total_cents FROM lab.orders WHERE customer_id = :c"),
                    {"c": customer},
                )
                found += len(rows.all())
        return found

    def trust(request: Request) -> bool:
        return True

    install(
        app, engine, service="one", store_url=store_url, authorize=authorize, trust_request=trust
    )
    async with client(app) as c:
        assert (await c.get("/lab/n-plus-one", headers={"X-Request-Id": "R"})).json() > 0
        runtime = app.state.slowquery._runtime
        [statement] = (await runtime.request_view("R", limit=10)).statements
        assert (statement.calls, statement.n_plus_one) == (25, True)
        [suggestion] = statement.suggestions
        assert (suggestion.rule_name, suggestion.origin) == ("n_plus_one", "traffic")
        assert "25 times" in suggestion.rationale
        assert runtime.worker.processed_jobs == 0  # every call stayed under the threshold
        assert not any(runtime.worker.outcomes.values())
