"""Spec 08 section 8.3 on real Postgres: what the lookup reads. EX-17, EX-18."""

from __future__ import annotations

from collections.abc import AsyncIterator

import asyncpg
import pytest
from sqlalchemy.ext.asyncio import AsyncConnection, create_async_engine

from slowquery_detective.catalog_lookup import CatalogLookup
from slowquery_detective.core.catalog import CatalogFacts
from slowquery_detective.core.fingerprint import fingerprint
from slowquery_detective.core.plan import PlanNode

pytestmark = pytest.mark.integration


@pytest.fixture()
async def conn(lab_dsn: str) -> AsyncIterator[AsyncConnection]:
    engine = create_async_engine(lab_dsn.replace("postgresql://", "postgresql+asyncpg://"))
    async with engine.connect() as connection:
        yield connection
    await engine.dispose()


def scan(schema: str, table: str, alias: str | None = None) -> PlanNode:
    return PlanNode(
        node_type="Seq Scan",
        schema_name=schema,
        relation_name=table,
        alias=alias or table,
        startup_cost=0,
        total_cost=1,
        plan_rows=1,
        plan_width=1,
    )


async def facts(conn: AsyncConnection, plan: PlanNode, sql: str = "SELECT 1") -> CatalogFacts:
    return await CatalogLookup().facts(conn, plan, fingerprint(sql).query)


async def test_EX_17_a_lab_table_matches_the_catalogs(
    conn: AsyncConnection, lab: asyncpg.Connection
) -> None:
    found = (await facts(conn, scan("lab", "orders"))).relation("lab", "orders")
    assert found is not None
    row = await lab.fetchrow(
        "SELECT reltuples, relpages FROM pg_class WHERE oid = 'lab.orders'::regclass"
    )
    assert (found.reltuples, found.relpages) == (row["reltuples"], row["relpages"])
    assert found.reltuples == 500_000
    stats = await lab.fetch(
        "SELECT attname, n_distinct FROM pg_stats WHERE schemaname = 'lab' AND tablename = 'orders'"
    )
    assert {c.name: c.n_distinct for c in found.columns} == {
        r["attname"]: r["n_distinct"] for r in stats
    }
    assert {c.name: c.type for c in found.columns} == {
        "id": "bigint",
        "customer_id": "bigint",
        "status": "text",
        "total_cents": "integer",
        "created_at": "timestamp with time zone",
    }
    assert [(i.name, i.keys, i.unique, i.valid, i.partial, i.method) for i in found.indexes] == [
        ("orders_pkey", ("id",), True, True, False, "btree")
    ]


async def test_EX_17_a_never_analyzed_table_has_no_statistics(
    conn: AsyncConnection, lab: asyncpg.Connection
) -> None:
    await lab.execute("CREATE TABLE public.fresh (id int); INSERT INTO public.fresh VALUES (1)")
    try:
        found = (await facts(conn, scan("public", "fresh"))).relation("public", "fresh")
        assert found is not None
        assert found.reltuples <= 0
        assert [c.n_distinct for c in found.columns] == [None]
    finally:
        await lab.execute("DROP TABLE public.fresh")


async def test_EX_17_types_and_index_flags(conn: AsyncConnection, lab: asyncpg.Connection) -> None:
    await lab.execute(
        'CREATE TABLE public."Raw Data" (id int, email varchar(20), price numeric(10, 2), gone int);'
        'ALTER TABLE public."Raw Data" DROP COLUMN gone;'
        "INSERT INTO public.\"Raw Data\" VALUES (1, 'a', 1), (1, 'b', 2);"
        'CREATE INDEX part ON public."Raw Data" (email) WHERE id > 5;'
        'CREATE INDEX expr ON public."Raw Data" (lower(email), id DESC) INCLUDE (price);'
        'CREATE INDEX hashed ON public."Raw Data" USING hash (id);'
    )
    try:
        with pytest.raises(asyncpg.UniqueViolationError):  # leaves an invalid index behind
            await lab.execute('CREATE UNIQUE INDEX CONCURRENTLY broken ON public."Raw Data" (id)')
        found = (await facts(conn, scan("public", "Raw Data"))).relation("public", "Raw Data")
        assert found is not None
        assert [(c.name, c.type, c.n_distinct) for c in found.columns] == [
            ("id", "integer", None),
            ("email", "character varying", None),  # no type modifier
            ("price", "numeric", None),
        ]
        shapes = {i.name: (i.unique, i.valid, i.partial, i.method) for i in found.indexes}
        assert shapes == {
            "broken": (True, False, False, "btree"),
            "expr": (False, True, False, "btree"),
            "hashed": (False, True, False, "hash"),
            "part": (False, True, True, "btree"),
        }
        keys = {i.name: i.keys for i in found.indexes}
        assert keys["part"] == ("email",)
        assert keys["expr"] == ("lower(email::text)", "id")  # INCLUDE columns are no keys
    finally:
        await lab.execute('DROP TABLE public."Raw Data"')


async def test_EX_17_an_inheritance_parent_uses_its_own_statistics(
    conn: AsyncConnection, lab: asyncpg.Connection
) -> None:
    """Postgres keeps two rows per column for a parent: its own, and one with its children."""
    await lab.execute(
        "CREATE TABLE public.parent (kind int); CREATE TABLE public.child () INHERITS (public.parent);"
        "INSERT INTO public.parent SELECT g % 3 FROM generate_series(1, 300) g;"
        "INSERT INTO public.child SELECT g FROM generate_series(1, 300) g; ANALYZE public.parent"
    )
    try:
        found = (await facts(conn, scan("public", "parent"))).relation("public", "parent")
        assert found is not None
        assert [(c.name, c.n_distinct) for c in found.columns] == [("kind", 3)]
    finally:
        await lab.execute("DROP TABLE public.child, public.parent")


async def test_EX_17_every_relation_of_the_plan_is_read_once(conn: AsyncConnection) -> None:
    plan = scan("lab", "orders").model_copy(
        update={
            "plans": (
                scan("lab", "customers", "c1"),
                scan("lab", "customers", "c2"),
                scan("lab", "no_such_table"),
            )
        }
    )
    found = await facts(conn, plan)
    assert [r.name for r in found.relations] == ["customers", "orders"]


@pytest.fixture()
async def overloads(lab: asyncpg.Connection) -> AsyncIterator[None]:
    await lab.execute(
        "CREATE TABLE public.dates (tz timestamptz, ts timestamp, n int, label varchar(9));"
        "CREATE FUNCTION public.mixed(int) RETURNS int LANGUAGE sql IMMUTABLE AS 'select 1';"
        "CREATE FUNCTION public.mixed(text) RETURNS int LANGUAGE sql STABLE AS 'select 1';"
        "CREATE FUNCTION public.steady(int) RETURNS int LANGUAGE sql IMMUTABLE AS 'select 1';"
        "CREATE FUNCTION public.steady(date) RETURNS int LANGUAGE sql IMMUTABLE AS 'select 1';"
    )
    yield
    await lab.execute(
        "DROP TABLE public.dates; DROP FUNCTION public.mixed(int), public.mixed(text), "
        "public.steady(int), public.steady(date)"
    )


async def test_EX_18_function_volatility(conn: AsyncConnection, overloads: None) -> None:
    async def volatility(call: str) -> str:
        sql = f"SELECT 1 FROM public.dates WHERE {call} = $1"
        [function] = (await facts(conn, scan("public", "dates"), sql)).functions
        return function.volatility

    assert await volatility("date(tz)") == "stable"
    assert await volatility("date(ts)") == "immutable"
    assert await volatility("mixed(n)") == "immutable"  # the exact signature exists
    # No function takes varchar, so every one-argument overload must be immutable.
    assert await volatility("lower(label)") == "immutable"
    assert await volatility("steady(label)") == "immutable"
    assert await volatility("mixed(label)") != "immutable"
    assert await volatility("no_such_function(n)") != "immutable"


async def test_EX_18_aggregates_sets_and_domains(
    conn: AsyncConnection, lab: asyncpg.Connection
) -> None:
    """pg_proc marks sum() and unnest() immutable, yet no index can hold them."""
    await lab.execute(
        "CREATE DOMAIN public.mail AS varchar(50); CREATE DOMAIN public.work_mail AS public.mail;"
        "CREATE TABLE public.mixed (n int, tags text[], address public.work_mail)"
    )
    try:
        plan = scan("public", "mixed")
        for call, usable in (
            ("sum(n)", False),
            ("count(n)", False),
            ("max(address)", False),
            ("unnest(tags)", False),
            ("lower(address)", True),
        ):
            found = await facts(conn, plan, f"SELECT 1 FROM public.mixed ORDER BY {call}")
            assert [f.volatility == "immutable" for f in found.functions] == [usable], call
        relation = found.relation("public", "mixed")
        assert relation is not None
        assert {c.name: c.type for c in relation.columns}["address"] == "character varying"
    finally:
        await lab.execute(
            "DROP TABLE public.mixed; DROP DOMAIN public.work_mail; DROP DOMAIN public.mail"
        )


async def test_EX_18_lower_text_and_the_order_by_functions(conn: AsyncConnection) -> None:
    plan = scan("lab", "customers", "c")
    found = await facts(
        conn,
        plan,
        "SELECT id FROM lab.customers AS c WHERE lower(c.email) = $1 ORDER BY upper(c.country)",
    )
    assert [(f.name, f.arg_type, f.volatility) for f in found.functions] == [
        ("lower", "text", "immutable"),
        ("upper", "text", "immutable"),
    ]
    # The statement names no schema; the plan says which table it is.
    unqualified = await facts(conn, plan, "SELECT id FROM customers AS c WHERE lower(email) = $1")
    assert [f.name for f in unqualified.functions] == ["lower"]
