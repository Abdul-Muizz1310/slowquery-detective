"""API-26 on real Postgres: after ``drain()`` the plan and the findings are in the store."""

from __future__ import annotations

from collections.abc import AsyncIterator

import asyncpg
import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from slowquery_detective import testing
from tests import route_checks

pytestmark = pytest.mark.integration


@pytest.fixture()
async def engine(lab: asyncpg.Connection, lab_dsn: str) -> AsyncIterator[AsyncEngine]:
    await lab.execute("DROP SCHEMA IF EXISTS slowquery CASCADE")
    made = create_async_engine(lab_dsn.replace("postgresql://", "postgresql+asyncpg://"))
    yield made
    await made.dispose()
    await lab.execute("DROP SCHEMA IF EXISTS slowquery CASCADE")


async def test_API_26_drain_after_a_slow_statement(engine: AsyncEngine, lab_dsn: str) -> None:
    app, detective = route_checks.host(engine, store_url=lab_dsn, threshold_ms=1)

    @app.get("/customer")
    async def customer() -> int:
        async with engine.connect() as conn:
            rows = await conn.execute(
                text("SELECT id, pg_sleep(0.002) FROM lab.customers WHERE email = :e"),
                {"e": "customer-7@example.com"},
            )
            return len(rows.all())

    async with route_checks.client(app) as c:
        await c.get("/customer", headers={"X-Request-Id": "R"})
        await testing.drain(detective)
        [statement] = (await testing.request_statements(detective, "R")).statements
        assert [s.rule_name for s in statement.suggestions] == ["selective_seq_scan"]
        assert detective.store is not None
        detail = await detective.store.get_query("one", statement.id)
        assert detail is not None and detail.plan is not None
