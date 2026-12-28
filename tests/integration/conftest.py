"""Integration test conftest — opt-in only.

Integration tests depend on Testcontainers Postgres (Docker). They are
**skipped by default** and only run when explicitly requested:

    uv run pytest -m integration          # run only integration tests
    uv run pytest -m slow                 # the slow ones too, as the nightly does

This prevents accidental Docker waits during normal development. CI runs them:
its ``integration`` job selects ``(integration or not integration) and not slow``
(the expression names "integration", so these tests are let through) and gates
per-module branch coverage over both tiers.
"""

from __future__ import annotations

import os
from collections.abc import AsyncIterator, Iterator
from pathlib import Path

import asyncpg
import psycopg2
import pytest
from testcontainers.community.postgres import PostgresContainer
from testcontainers.core.image import DockerImage

TESTS = Path(__file__).resolve().parents[1]


def pytest_collection_modifyitems(
    config: pytest.Config,
    items: list[pytest.Item],
) -> None:
    """Skip integration tests unless explicitly selected via -m integration."""
    if not items:
        return

    # `-m integration`, `-m "integration and ..."` and the nightly's `-m slow` ask for them.
    markexpr = str(config.getoption("-m", default=""))
    if "integration" in markexpr or markexpr.strip() == "slow":
        if not _docker_is_available():
            skip_marker = pytest.mark.skip(reason="Docker daemon not available")
            for item in items:
                if "integration" in str(item.fspath):
                    item.add_marker(skip_marker)
        return

    # Default: skip all integration tests.
    skip_marker = pytest.mark.skip(
        reason="integration tests skipped by default (use: pytest -m integration)"
    )
    for item in items:
        if "integration" in str(item.fspath):
            item.add_marker(skip_marker)


def _docker_is_available() -> bool:
    """Return True if Docker is reachable, False otherwise."""
    try:
        import docker

        client = docker.from_env()
        client.ping()
        return True
    except Exception:
        return False


# ---------------------------------------------------------------------------
# Shared session-scoped Postgres container (boots once for ALL integration tests)
# ---------------------------------------------------------------------------


@pytest.fixture(scope="session")
def pg() -> Iterator[PostgresContainer]:
    """One Postgres with HypoPG, shared by every integration test file.

    ``SLOWQUERY_TEST_PG_MAJOR`` picks the major version (nightly.yml runs 16 and 18).
    """
    major = os.environ.get("SLOWQUERY_TEST_PG_MAJOR", "17")
    image = DockerImage(
        path=TESTS / "docker" / "postgres-hypopg",
        tag=f"slowquery-test-postgres:{major}-hypopg",
        clean_up=False,  # the next run reuses the layers
        buildargs={"PG_MAJOR": major},
    )
    with image, PostgresContainer(str(image)) as container:
        yield container


# ---------------------------------------------------------------------------
# The lab database (spec 08, section 19.2)
# ---------------------------------------------------------------------------


@pytest.fixture(scope="session")
def lab_dsn(pg: PostgresContainer) -> str:
    """A ``postgresql://`` DSN of the database ``lab``: HypoPG and the 550,000 lab rows."""
    server = pg.get_connection_url(driver=None)
    dsn = server.rsplit("/", 1)[0] + "/lab"
    for url, script in (
        (server, "CREATE DATABASE lab"),
        (dsn, "CREATE EXTENSION hypopg"),
        (dsn, (TESTS / "lab" / "schema.sql").read_text(encoding="utf-8")),
    ):
        conn = psycopg2.connect(url)
        conn.autocommit = True
        try:
            conn.cursor().execute(script)
        finally:
            conn.close()
    return dsn


@pytest.fixture(scope="session")
def plain_dsn(pg: PostgresContainer) -> str:
    """The lab data in a database without HypoPG: a stock Postgres."""
    server = pg.get_connection_url(driver=None)
    dsn = server.rsplit("/", 1)[0] + "/plain"
    for url, script in (
        (server, "CREATE DATABASE plain"),
        (dsn, (TESTS / "lab" / "schema.sql").read_text(encoding="utf-8")),
    ):
        conn = psycopg2.connect(url)
        conn.autocommit = True
        try:
            conn.cursor().execute(script)
        finally:
            conn.close()
    return dsn


async def drop_lab_indexes(conn: asyncpg.Connection) -> None:
    """Drop every index of the lab tables but the primary keys."""
    names = await conn.fetch(
        "SELECT i.indexrelid::regclass::text AS name FROM pg_index i "
        "JOIN pg_class t ON t.oid = i.indrelid "
        "WHERE t.relnamespace = 'lab'::regnamespace AND NOT i.indisprimary"
    )
    for row in names:
        await conn.execute(f"DROP INDEX {row['name']}")


@pytest.fixture()
async def lab(lab_dsn: str) -> AsyncIterator[asyncpg.Connection]:
    """A connection to the lab database; the test's indexes are dropped after it."""
    # A lock that never comes must fail the test, not hang the run.
    conn = await asyncpg.connect(lab_dsn, server_settings={"lock_timeout": "20s"})
    try:
        yield conn
    finally:
        await drop_lab_indexes(conn)
        await conn.close()
