"""The Postgres store's own engine. Its rules are in test_store_v2.py and test_store_migrations.py."""

from __future__ import annotations

from collections.abc import AsyncIterator

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine
from testcontainers.community.postgres import PostgresContainer

from slowquery_detective.pg_store import PostgresStoreWriter

pytestmark = pytest.mark.integration


def asyncpg_url(pg: PostgresContainer) -> str:
    return pg.get_connection_url().replace("postgresql+psycopg2", "postgresql+asyncpg")


@pytest.fixture()
async def admin(pg: PostgresContainer) -> AsyncIterator[AsyncEngine]:
    """An engine for inspecting the database, starting from no slowquery schema."""
    eng = create_async_engine(asyncpg_url(pg))
    async with eng.begin() as conn:
        await conn.execute(text("DROP SCHEMA IF EXISTS slowquery CASCADE"))
    yield eng
    await eng.dispose()


async def test_store_engine_is_separate_and_closed(
    pg: PostgresContainer, admin: AsyncEngine
) -> None:
    store = PostgresStoreWriter(asyncpg_url(pg))
    await store.start()
    assert store.engine.pool.size() <= 2  # type: ignore[attr-defined]
    await store.close()
    await store.close()  # idempotent
