"""Spec 08 section 12 on real Postgres: migrations, and a store 0.2.1 can still read.

Cases ST-01 to ST-07, ST-14, ST-20 and ST-21.
"""

from __future__ import annotations

import asyncio
import itertools
import logging
import re
from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import asyncpg
import pytest
from sqlalchemy import event, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine
from testcontainers.community.postgres import PostgresContainer

from slowquery_detective.buffer import RingBuffer
from slowquery_detective.errors import StoreSchemaTooNewError
from slowquery_detective.explain import ExplainWorker
from slowquery_detective.migrations import LATEST, MIGRATIONS
from slowquery_detective.pg_store import PostgresStoreWriter
from slowquery_detective.recorder import Batch, FingerprintDelta, Recorder, RequestDelta, SlowSample
from slowquery_detective.runtime import Runtime
from slowquery_detective.store import ListQuery
from tests.fixtures import sql_v0_2_1 as old

pytestmark = pytest.mark.integration

A, B = "a" * 16, "b" * 16
NOW = datetime(2026, 12, 28, 12, 0, tzinfo=UTC)
SPEC = Path(__file__).resolve().parents[2] / "docs" / "specs" / "08-v0.3-runtime.md"
TABLES = (
    "explain_plans",
    "query_fingerprints",
    "query_samples",
    "request_stats",
    "schema_version",
    "suggestions",
)
_numbers = itertools.count()

NewDatabase = Callable[[], Awaitable[str]]


@pytest.fixture()
async def database(pg: PostgresContainer) -> AsyncIterator[NewDatabase]:
    """Makes empty databases, and drops them after the test. Returns asyncpg SQLAlchemy URLs."""
    server = pg.get_connection_url(driver=None)
    admin = await asyncpg.connect(server)
    made: list[str] = []

    async def new() -> str:
        name = f"store_{next(_numbers)}"
        await admin.execute(f"CREATE DATABASE {name}")
        made.append(name)
        return f"{server.rsplit('/', 1)[0]}/{name}".replace(
            "postgresql://", "postgresql+asyncpg://"
        )

    yield new
    for name in made:
        await admin.execute(f"DROP DATABASE {name} WITH (FORCE)")
    await admin.close()


async def run(url: str, *statements: str) -> None:
    """Execute whole SQL texts, as psql would."""
    conn = await asyncpg.connect(url.replace("+asyncpg", ""))
    try:
        for statement in statements:
            await conn.execute(statement)
    finally:
        await conn.close()


async def fetch(url: str, query: str) -> list[asyncpg.Record]:
    conn = await asyncpg.connect(url.replace("+asyncpg", ""))
    try:
        rows: list[asyncpg.Record] = await conn.fetch(query)
        return rows
    finally:
        await conn.close()


async def shape(url: str) -> dict[str, list[tuple[Any, ...]]]:
    """Every column, constraint and index of the schema, as the catalogs describe them."""
    queries = {
        "columns": "SELECT table_name, column_name, data_type, is_nullable, column_default, "
        "is_identity, identity_generation FROM information_schema.columns "
        "WHERE table_schema = 'slowquery' ORDER BY 1, 2",
        "constraints": "SELECT conrelid::regclass::text, conname, pg_get_constraintdef(oid) "
        "FROM pg_constraint WHERE connamespace = 'slowquery'::regnamespace ORDER BY 1, 2",
        "indexes": "SELECT tablename, indexname, indexdef FROM pg_indexes "
        "WHERE schemaname = 'slowquery' ORDER BY 1, 2",
    }
    return {name: [tuple(row) for row in await fetch(url, sql)] for name, sql in queries.items()}


def spec_ddl() -> str:
    """The SQL block of section 12.1: the schema the spec promises."""
    section = SPEC.read_text(encoding="utf-8").split("### 12.1 ")[1]
    match = re.search(r"```sql\n(.*?)```", section, re.S)
    assert match is not None
    return match.group(1)


V1_ROWS = f"""
INSERT INTO slowquery.query_fingerprints VALUES
    ('one', '{A}', 'select ?', '2026-12-01Z', '2026-12-02Z', 3, 30, 20, 1, 2, 3),
    ('two', '{A}', 'select ?', '2026-12-01Z', '2026-12-02Z', 4, 40, 20, NULL, NULL, NULL);
INSERT INTO slowquery.request_stats VALUES
    ('one', 'R1', '{A}', 2, 5, 3, '2026-12-01Z', '2026-12-02Z');
INSERT INTO slowquery.query_samples (service, fingerprint_id, request_id, duration_ms, sampled_at)
    VALUES ('one', '{A}', 'R1', 120, '2026-12-02Z');
INSERT INTO slowquery.explain_plans VALUES ('{A}', '{{"Plan": {{}}}}', 12.5, '2026-12-02Z');
INSERT INTO slowquery.suggestions (fingerprint_id, kind, source, sql, rationale)
    VALUES ('{A}', 'index', 'rules', 'CREATE INDEX x ON y(z)', 'old advice');
"""


async def version_1(url: str, *, rows: bool = True) -> None:
    await run(url, *old.DDL, *([V1_ROWS] if rows else []))


async def versions(url: str) -> list[int]:
    return [
        row["version"]
        for row in await fetch(url, "SELECT version FROM slowquery.schema_version ORDER BY 1")
    ]


async def migrated(url: str) -> PostgresStoreWriter:
    store = PostgresStoreWriter(url)
    await store.start()
    return store


# --------------------------------------------------------------------------
# Migrating
# --------------------------------------------------------------------------


async def test_ST_01_an_empty_database_gets_the_schema_of_the_spec(database: NewDatabase) -> None:
    ours, promised = await database(), await database()
    store = await migrated(ours)
    assert await store.schema_version() == LATEST == 2
    await store.close()
    await run(promised, spec_ddl())
    assert await versions(ours) == [1, 2]
    got, wanted = await shape(ours), await shape(promised)
    for part in wanted:
        assert got[part] == wanted[part], part


async def test_ST_02_a_version_1_store_keeps_its_traffic(database: NewDatabase) -> None:
    url = await database()
    await version_1(url)
    store = await migrated(url)
    assert await versions(url) == [1, 2]
    detail = await store.get_query("one", A)
    assert detail is not None
    assert (detail.query.scheme, detail.query.kind) == (1, "unknown")
    assert (detail.query.call_count, detail.query.total_ms, detail.query.p95_ms) == (3, 30.0, 2.0)
    assert [s.duration_ms for s in detail.recent_samples] == [120.0]
    assert detail.plan is None  # scheme 1 plans and advice are recreated empty
    assert detail.query.suggestions == ()
    view = await store.request_view("one", "R1", limit=10)
    assert [(s.id, s.scheme, s.kind, s.calls) for s in view.statements] == [(A, 1, "unknown", 2)]
    await store.close()


async def test_ST_03_a_second_start_runs_no_ddl(database: NewDatabase) -> None:
    url = await database()
    await (await migrated(url)).close()
    store = PostgresStoreWriter(url)
    seen: list[str] = []
    event.listen(
        store.engine.sync_engine,
        "before_cursor_execute",
        lambda conn, cursor, statement, *_: seen.append(statement),
    )
    await store.start()
    await store.start()
    assert seen
    assert not [s for s in seen if not s.lstrip().upper().startswith("SELECT")]
    assert not [s for s in seen if "advisory" in s]  # the fast path takes no lock
    await store.close()


@pytest.mark.parametrize("rows", [True, False], ids=["version-1", "empty"])
async def test_ST_04_stores_that_start_together_all_succeed(
    database: NewDatabase, rows: bool
) -> None:
    url = await database()
    if rows:
        await version_1(url)
    stores = [PostgresStoreWriter(url) for _ in range(6)]
    await asyncio.gather(*(s.start() for s in stores))
    assert await versions(url) == [1, 2]
    assert {await s.schema_version() for s in stores} == {2}
    await asyncio.gather(*(s.close() for s in stores))


async def test_ST_04_a_store_that_waited_sees_what_the_other_one_built(
    database: NewDatabase,
) -> None:
    """It looked before it waited, and Postgres may answer the second look from a cache."""
    url = await database()
    store = PostgresStoreWriter(url)
    other = await asyncpg.connect(url.replace("+asyncpg", ""))
    try:
        async with asyncio.timeout(20), other.transaction():
            await other.execute("SELECT pg_advisory_xact_lock($1)", 0x736C6F77)
            start = asyncio.create_task(store.start())
            while not await other.fetchval(
                "SELECT count(*) FROM pg_locks l JOIN pg_database d ON d.oid = l.database"
                " WHERE d.datname = current_database() AND l.locktype = 'advisory' AND NOT granted"
            ):
                assert not start.done()
                await asyncio.sleep(0.01)
            for statements in MIGRATIONS:
                for statement in statements:
                    await other.execute(statement)
        await start
        assert await versions(url) == [1, 2]
    finally:
        await other.close()
        await store.close()


async def test_ST_04_the_database_default_isolation_does_not_matter(database: NewDatabase) -> None:
    """A transaction that keeps its first snapshot would miss what the other store built."""
    url = await database()
    await version_1(url)
    name = url.rsplit("/", 1)[1]
    await run(url, f"ALTER DATABASE {name} SET default_transaction_isolation = 'repeatable read'")
    stores = [PostgresStoreWriter(url) for _ in range(4)]
    await asyncio.gather(*(s.start() for s in stores))
    assert await versions(url) == [1, 2]
    await asyncio.gather(*(s.close() for s in stores))


async def test_the_role_needs_create_for_the_first_start_only(database: NewDatabase) -> None:
    """guides/stores.md says so."""
    url = await database()
    name = url.rsplit("/", 1)[1]
    owner = url.split("//")[1].split("@")[0]
    as_app = url.replace(owner, "slowquery_app:app")
    await run(url, "CREATE ROLE slowquery_app LOGIN PASSWORD 'app'")
    try:
        refused = PostgresStoreWriter(as_app)
        with pytest.raises(DBAPIError):
            await refused.start()
        await refused.close()
        await run(url, f"GRANT CREATE ON DATABASE {name} TO slowquery_app")
        await (await migrated(as_app)).close()
        await run(url, f"REVOKE CREATE ON DATABASE {name} FROM slowquery_app")
        again = await migrated(as_app)
        await again.write_batch("one", one_batch())
        assert len((await again.list_queries("one", ListQuery())).items) == 1
        await again.close()
    finally:
        await run(url, "DROP OWNED BY slowquery_app CASCADE", "DROP ROLE slowquery_app")


async def test_a_version_2_store_that_lost_its_version_table_starts_again(
    database: NewDatabase,
) -> None:
    url = await database()
    store = await migrated(url)
    await store.write_batch("one", one_batch())
    await run(url, "DROP TABLE slowquery.schema_version")
    built = await shape(url)
    again = PostgresStoreWriter(url)
    await again.start()
    assert await versions(url) == [1, 2]
    after = await shape(url)
    assert {k: [r for r in v if "schema_version" not in str(r)] for k, v in after.items()} == built
    assert [row.id for row in (await again.list_queries("one", ListQuery())).items] == [B]
    await store.close()
    await again.close()


def runtime_of(store: PostgresStoreWriter, **kw: Any) -> Runtime:
    host = create_async_engine(store.url)
    return Runtime(
        service="one",
        store=store,
        recorder=Recorder(threshold_ms=100),
        buffer=RingBuffer(),
        worker=ExplainWorker(host, store, [], None, service="one"),
        retention_s=60,
        **kw,
    )


def one_batch() -> Batch:
    seen = NOW.timestamp()
    return Batch(
        fingerprints={B: FingerprintDelta("select ?", "select", 1, 5.0, 5.0, seen, seen)},
        requests={("R9", B): RequestDelta(1, 5.0, 5.0, seen, seen)},
        samples=(SlowSample(B, 5.0, "R9", seen),),
    )


async def test_ST_05_a_newer_schema_is_never_written(database: NewDatabase) -> None:
    url = await database()
    await (await migrated(url)).close()
    await run(url, "INSERT INTO slowquery.schema_version (version) VALUES (3)")
    store = PostgresStoreWriter(url)
    seen: list[str] = []
    event.listen(
        store.engine.sync_engine,
        "before_cursor_execute",
        lambda conn, cursor, statement, *_: seen.append(statement),
    )
    with pytest.raises(StoreSchemaTooNewError):
        await store.start()
    assert store.state == "schema_too_new"
    for write in (
        store.write_batch("one", one_batch()),
        store.upsert_plan("one", B, {}, None, NOW),
        store.replace_plan_suggestions("one", B, [], NOW),
        store.upsert_traffic_suggestions("one", B, [], NOW),
        store.sweep("one", NOW),
    ):
        with pytest.raises(StoreSchemaTooNewError):
            await write
    assert not [s for s in seen if not s.lstrip().upper().startswith("SELECT")]
    assert await versions(url) == [1, 2, 3]
    await store.close()


async def test_ST_06_a_failed_migration_leaves_version_1_whole(
    database: NewDatabase, caplog: pytest.LogCaptureFixture
) -> None:
    url = await database()
    await version_1(url)
    before = await shape(url)
    await run(url, "CREATE VIEW public.watching AS SELECT * FROM slowquery.suggestions")
    minutes = itertools.count(0.0, 60.0)  # so no attempt has to wait for the back-off
    runtime = runtime_of(PostgresStoreWriter(url), now=lambda: next(minutes))
    with caplog.at_level(logging.ERROR, logger="slowquery_detective"):
        assert await runtime.ensure_ready() is False
    assert len([r for r in caplog.records if r.levelno == logging.ERROR]) == 1
    assert await versions(url) == [1]
    assert await shape(url) == before
    counts = [(await fetch(url, f"SELECT count(*) FROM slowquery.{t}"))[0][0] for t in TABLES]
    assert counts == [1, 2, 1, 1, 1, 1]
    await run(url, "DROP VIEW public.watching")
    assert await runtime.ensure_ready() is True  # nothing is left in the way
    assert await versions(url) == [1, 2]
    await runtime.store.close()


# --------------------------------------------------------------------------
# 0.2.1 against version 2
# --------------------------------------------------------------------------

READS: dict[str, tuple[str, dict[str, Any]]] = {
    "present": (old._SQL_SCHEMA_PRESENT, {}),
    "list": (old._SQL_LIST, {"service": "one", "limit": 50}),
    "list_since": (old._SQL_LIST_SINCE, {"service": "one", "since": NOW, "limit": 50}),
    "request": (old._SQL_LIST_REQUEST, {"service": "one", "request_id": "R9", "limit": 50}),
    "request_since": (
        old._SQL_LIST_REQUEST_SINCE,
        {"service": "one", "request_id": "R9", "since": NOW, "limit": 50},
    ),
    "suggestions": (old._SQL_SUGGESTIONS_FOR, {"ids": [A, B]}),
    "fingerprint": (old._SQL_GET_FINGERPRINT, {"service": "one", "fid": B}),
    "plan": (old._SQL_GET_PLAN, {"fid": B}),
    "samples": (old._SQL_RECENT_SAMPLES, {"service": "one", "fid": B, "limit": 20}),
}


async def old_reads(conn: Any) -> dict[str, list[tuple[Any, ...]]]:
    return {
        name: [tuple(row) for row in (await conn.execute(text(sql), values)).all()]
        for name, (sql, values) in READS.items()
    }


async def filled(url: str) -> PostgresStoreWriter:
    """A version 2 store with rows in every table, for two services."""
    from slowquery_detective.testing import _finding

    store = await migrated(url)
    for service in ("one", "two"):
        await store.write_batch(service, one_batch())
        await store.upsert_plan(service, B, {"Plan": {"Node Type": "Result"}}, 12.5, NOW)
        await store.replace_plan_suggestions(service, B, [_finding("rule", "a")], NOW)
    return store


async def test_ST_07_every_0_2_1_statement_against_version_2(database: NewDatabase) -> None:
    url = await database()
    store = await filled(url)
    engine = create_async_engine(url)
    async with engine.connect() as conn:
        rows = await old_reads(conn)
    assert rows["present"] == [(True,)]  # 0.2.1 sees its tables, so it runs no DDL
    assert [r[0] for r in rows["list"]] == [B]
    assert [r[0] for r in rows["request"]] == [B]
    # 0.2.1 does not scope these two by service: it sees both services' rows.
    for plan_json, cost, captured_at in rows["plan"]:
        assert isinstance(plan_json, str)
        assert (cost, captured_at) == (12.5, NOW)
    for fid, kind, source, sql, rationale, applied_at in rows["suggestions"]:
        assert (fid, kind, source, applied_at) == (B, "index", "rules", None)
        assert sql.startswith("CREATE INDEX")
        assert rationale
    assert len(rows["plan"]) == len(rows["suggestions"]) == 2

    fingerprint = {
        "service": "one", "id": A, "sql": "select ?", "first_seen": NOW, "last_seen": NOW,
        "calls": 1, "total_ms": 1.0, "max_ms": 1.0, "p50": None, "p95": None, "p99": None,
    }  # fmt: skip
    traffic = {"calls": 1, "total_ms": 1.0, "max_ms": 1.0, "first_seen": NOW, "last_seen": NOW}
    sample = {"service": "one", "fid": A, "request_id": None, "duration_ms": 1.0, "sampled_at": NOW}
    async with engine.begin() as conn:
        await conn.execute(text(old._SQL_UPSERT_FINGERPRINT), fingerprint)
        await conn.execute(
            text(old._SQL_UPSERT_REQUEST),
            {"service": "one", "request_id": "R1", "fid": A} | traffic,
        )
        await conn.execute(text(old._SQL_INSERT_SAMPLE), sample)
        cutoff = {"service": "one", "cutoff": datetime(2020, 1, 1, tzinfo=UTC)}
        await conn.execute(text(old._SQL_SWEEP_SAMPLES), cutoff)
        await conn.execute(text(old._SQL_SWEEP_REQUESTS), cutoff)
    detail = await store.get_query("one", A)
    assert detail is not None
    assert (detail.query.scheme, detail.query.kind) == (1, "unknown")
    plan = {"fid": A, "plan": "{}", "cost": 1.0, "captured_at": NOW}
    advice = {"fid": A, "kind": "index", "source": "rules", "sql": "x", "rationale": "y"}
    for statement, values in ((old._SQL_UPSERT_PLAN, plan), (old._SQL_INSERT_SUGGESTION, advice)):
        with pytest.raises(DBAPIError):
            async with engine.begin() as conn:
                await conn.execute(text(statement), values)
    await engine.dispose()
    await store.close()


async def test_ST_20_scheme_1_rows_read_back_as_scheme_1(database: NewDatabase) -> None:
    url = await database()
    await version_1(url)
    store = await migrated(url)
    await store.write_batch("one", one_batch())
    rows = {r.id: (r.scheme, r.kind) for r in (await store.list_queries("one", ListQuery())).items}
    assert rows == {A: (1, "unknown"), B: (2, "select")}
    unknown = await store.list_queries("one", ListQuery(kind="unknown"))
    assert [r.id for r in unknown.items] == [A]
    await store.close()


@pytest.mark.parametrize(
    "values",
    [
        {"sql": "''"},
        {"verification": "'unverified'"},
        {"verification": "'unverified'", "verification_reason": "'made_up'"},
        {"rule_name": "'Bad'"},
        {"confidence": "1.5"},
        {"est_cost_before": "NULL"},
        {"origin": "'elsewhere'"},
        {"rationale": "''"},
        {"fingerprint_id": "'short'"},
        {"kind": "'rewrite'"},
        {"applied_at": "now()"},
    ],
    ids=str,
)
async def test_ST_14_ST_21_postgres_rejects_a_broken_suggestion(
    database: NewDatabase, values: dict[str, str]
) -> None:
    url = await database()
    await (await migrated(url)).close()
    good = {
        "service": "'one'", "fingerprint_id": f"'{A}'", "rule_name": "'r'", "source": "'rules'",
        "origin": "'plan'", "kind": "'index'", "sql": "'CREATE'", "rationale": "'because'",
        "confidence": "0.5", "verification": "'verified'", "est_cost_before": "2",
        "est_cost_after": "1", "first_seen": "now()", "last_confirmed_at": "now()",
    }  # fmt: skip

    def insert(row: dict[str, str]) -> str:
        return f"INSERT INTO slowquery.suggestions ({', '.join(row)}) VALUES ({', '.join(row.values())})"

    await run(url, insert(good), "DELETE FROM slowquery.suggestions")
    with pytest.raises(asyncpg.CheckViolationError):
        await run(url, insert(good | values))


# --------------------------------------------------------------------------
# The deploy overlap
# --------------------------------------------------------------------------


async def old_engine(url: str) -> AsyncEngine:
    """The engine of 0.2.1's store, its prepared-statement cache at SQLAlchemy's default."""
    return create_async_engine(url, pool_size=2, max_overflow=2, pool_pre_ping=True)


async def on_every_connection(engine: AsyncEngine) -> list[dict[str, list[tuple[Any, ...]]]]:
    """Run each 0.2.1 read on every connection of the pool."""
    connections = [await engine.connect() for _ in range(4)]
    try:
        return [await old_reads(conn) for conn in connections]
    finally:
        for conn in connections:
            await conn.close()


async def test_ST_21_the_old_instance_keeps_reading_through_the_migration(
    database: NewDatabase,
) -> None:
    url = await database()
    await version_1(url)
    engine = await old_engine(url)
    for reads in await on_every_connection(engine):  # every connection now has cached plans
        assert reads["present"] == [(True,)]

    migration = await asyncpg.connect(url.replace("+asyncpg", ""))
    transaction = migration.transaction()
    await transaction.start()
    for statement in MIGRATIONS[1]:
        await migration.execute(statement)

    async def read(name: str) -> list[Any]:
        sql, values = READS[name]
        async with engine.connect() as conn:
            return list((await conn.execute(text(sql), values)).all())

    blocked = [asyncio.create_task(read(name)) for name in ("plan", "suggestions", "list")]
    await asyncio.sleep(0.3)
    assert not any(task.done() for task in blocked)  # waiting for the migration's locks
    await transaction.commit()
    await migration.close()
    plan, suggestions, listed = await asyncio.gather(*blocked)
    assert (plan, suggestions) == ([], [])
    assert [row[0] for row in listed] == [A]

    store = PostgresStoreWriter(url)
    await store.start()  # version 2 already: nothing to do
    await store.write_batch("one", one_batch())
    from slowquery_detective.testing import _finding

    await store.replace_plan_suggestions("one", B, [_finding("rule", "a")], NOW)
    for reads in await on_every_connection(engine):  # no InvalidCachedStatementError
        assert {row[0] for row in reads["list"]} == {A, B}
        assert [row[5] for row in reads["suggestions"]] == [None]
    await store.close()
    await engine.dispose()
