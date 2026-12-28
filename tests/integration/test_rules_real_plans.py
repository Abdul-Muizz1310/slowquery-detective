"""Spec 08 sections 8.5 and 8.6: every rule on a real Postgres plan, its DDL executed (H1).

Each case plans a statement on the lab database (section 19.2), reads the catalog
facts the worker would read, runs the rules, and executes what they emit.
"""

from __future__ import annotations

import json
import os
from collections.abc import AsyncIterator, Iterator
from pathlib import Path
from typing import Any

import asyncpg
import pytest
from sqlalchemy.ext.asyncio import AsyncConnection, create_async_engine

from slowquery_detective.catalog_lookup import CatalogLookup
from slowquery_detective.core.ddl import (
    IndexCandidate,
    check_create_index,
    index_name,
    render_create_index,
)
from slowquery_detective.core.fingerprint import fingerprint
from slowquery_detective.core.plan import PlanNode, parse_plan
from slowquery_detective.core.rules import default_rules, run_rules
from slowquery_detective.core.rules.base import RuleContext, RuleSettings, Suggestion
from slowquery_detective.core.rules.compose import NO_BTREE_ORDER
from tests.lab_candidates import LAB_1, LAB_2, LAB_5
from tests.rule_contexts import candidate

pytestmark = pytest.mark.integration

LAB_1_SQL = "SELECT id, email, created_at FROM lab.customers WHERE email = $1"
LAB_2_SQL = (
    "SELECT id, total_cents, created_at FROM lab.orders WHERE customer_id = $1 AND status = $2 "
    "ORDER BY created_at DESC LIMIT 20"
)
LAB_3_SQL = (
    "SELECT o.id, o.total_cents FROM lab.customers c JOIN lab.orders o ON o.customer_id = c.id "
    "WHERE c.country = $1"
)
RU_27_SQL = "SELECT id, created_at FROM lab.orders ORDER BY created_at DESC LIMIT 20"
LAB_5_SQL = "SELECT id FROM lab.customers WHERE lower(email) = $1"
LAB_6_SQL = "SELECT id, total_cents FROM lab.orders WHERE status = $1"
EMAIL = "c4242@lab.test"

RECORDED = Path(__file__).resolve().parents[1] / "fixtures" / "lab_plans.json"


@pytest.fixture()
async def conn(lab_dsn: str) -> AsyncIterator[AsyncConnection]:
    """Autocommit: an open transaction here would block CREATE INDEX CONCURRENTLY for ever."""
    engine = create_async_engine(
        lab_dsn.replace("postgresql://", "postgresql+asyncpg://"), isolation_level="AUTOCOMMIT"
    )
    async with engine.connect() as connection:
        yield connection
    await engine.dispose()


class Advice:
    """One statement, planned and run through the rules."""

    def __init__(self, conn: AsyncConnection, sql: str, parameters: tuple[object, ...]) -> None:
        self.conn, self.sql, self.parameters = conn, sql, parameters
        self.raw: Any = None
        self.ctx: RuleContext
        self.suggestions: tuple[Suggestion, ...] = ()

    async def plan(self) -> PlanNode:
        result = await self.conn.exec_driver_sql(
            "EXPLAIN (FORMAT JSON, VERBOSE) " + self.sql, self.parameters
        )
        self.raw = result.scalar_one()
        return parse_plan(self.raw)

    async def run(self, **settings: Any) -> Advice:
        fp = fingerprint(self.sql)
        plan = await self.plan()
        self.ctx = RuleContext(
            fingerprint_id=fp.id,
            canonical_sql=fp.canonical_sql,
            kind=fp.kind,
            query=fp.query,
            plan=plan,
            catalog=await CatalogLookup().facts(self.conn, plan, fp.query),
            request_calls=None,
            settings=RuleSettings(**settings),
        )
        result = run_rules(self.ctx)
        assert result.failures == ()
        self.suggestions = result.suggestions
        return self

    def by(self, rule: str) -> IndexCandidate | None:
        """The candidate of one rule, before other rules' candidates are merged in."""
        found = run_rules(self.ctx, [r for r in default_rules() if r.name == rule]).suggestions
        return found[0].index if found else None

    def record(self, name: str) -> None:
        """Keep this plan for the unit and property tests (SLOWQUERY_RECORD=1)."""
        if os.environ.get("SLOWQUERY_RECORD") != "1":
            return
        data = json.loads(RECORDED.read_text()) if RECORDED.exists() else {}
        data[name] = {
            "sql": self.sql,
            "plan": self.raw,
            "catalog": self.ctx.catalog.model_dump(mode="json"),
        }
        RECORDED.write_text(json.dumps(data, indent=1, sort_keys=True) + "\n")


async def advise(conn: AsyncConnection, sql: str, *parameters: object, **settings: Any) -> Advice:
    return await Advice(conn, sql, parameters).run(**settings)


def nodes(plan: PlanNode) -> Iterator[PlanNode]:
    yield plan
    for child in plan.plans:
        yield from nodes(child)


async def apply(lab: asyncpg.Connection, which: IndexCandidate) -> None:
    """Execute the DDL a user would run, then refresh the statistics."""
    ddl = render_create_index(which)
    check_create_index(ddl, which)
    await lab.execute(ddl)
    await lab.execute(f'ANALYZE "{which.schema_name}"."{which.table}"')


async def uses(advice: Advice, which: IndexCandidate) -> bool:
    return index_name(which) in {n.index_name for n in nodes(await advice.plan())}


@pytest.fixture()
async def scratch(lab: asyncpg.Connection) -> AsyncIterator[asyncpg.Connection]:
    """The lab connection; the schemas ``scratch`` and ``reporting`` live for one test."""
    await lab.execute("CREATE SCHEMA scratch; CREATE SCHEMA reporting")
    yield lab
    await lab.execute("DROP SCHEMA scratch, reporting CASCADE")


# --------------------------------------------------------------------------
# selective_seq_scan
# --------------------------------------------------------------------------


async def test_RU_11_a_selective_lookup(conn: AsyncConnection, lab: asyncpg.Connection) -> None:
    advice = await advise(conn, LAB_1_SQL, EMAIL)
    advice.record("LAB-1")
    assert [(s.rule_name, s.index) for s in advice.suggestions] == [("selective_seq_scan", LAB_1)]
    await apply(lab, LAB_1)
    assert await uses(advice, LAB_1)


async def test_RU_12_a_common_value_gets_no_index(conn: AsyncConnection) -> None:
    advice = await advise(conn, LAB_6_SQL, "paid")
    advice.record("common-value")
    assert advice.suggestions == ()


async def test_RU_13_RU_14_small_and_never_analyzed_tables(
    conn: AsyncConnection, scratch: asyncpg.Connection
) -> None:
    await scratch.execute(
        "CREATE TABLE scratch.small AS SELECT g AS id, g::text AS v FROM generate_series(1, 500) g;"
        "ANALYZE scratch.small;"
        "CREATE TABLE scratch.fresh AS SELECT g AS id, g::text AS v FROM generate_series(1, 50000) g"
    )
    for table in ("small", "fresh"):
        advice = await advise(conn, f"SELECT id FROM scratch.{table} WHERE v = $1", "7")
        assert any(n.node_type == "Seq Scan" for n in nodes(advice.ctx.plan or advice_error()))
        assert advice.suggestions == ()


def advice_error() -> PlanNode:
    raise AssertionError("the advice has no plan")


async def test_RU_15_an_existing_index_is_not_suggested_again(
    conn: AsyncConnection, lab: asyncpg.Connection
) -> None:
    await apply(lab, LAB_1)
    for setting in ("enable_indexscan", "enable_bitmapscan", "enable_indexonlyscan"):
        await conn.exec_driver_sql(f"SET {setting} = off")
    advice = await advise(conn, LAB_1_SQL, EMAIL)
    assert advice.ctx.plan is not None
    assert advice.ctx.plan.node_type in ("Seq Scan", "Gather")
    assert advice.suggestions == ()


async def test_RU_16_the_index_goes_on_the_table_of_the_predicate(conn: AsyncConnection) -> None:
    advice = await advise(
        conn,
        "SELECT o.id FROM lab.orders o JOIN lab.customers c ON c.id = o.customer_id "
        "WHERE c.email = $1",
        EMAIL,
    )
    advice.record("join-on-email")
    assert advice.ctx.plan is not None
    assert "orders" in {n.relation_name for n in nodes(advice.ctx.plan) if "Scan" in n.node_type}
    assert advice.by("selective_seq_scan") == LAB_1
    for suggestion in advice.suggestions:
        assert suggestion.index is not None
        assert (suggestion.index.table, "email") not in {
            ("orders", key.column) for key in suggestion.index.keys
        }


async def test_RU_17_a_parallel_plan_counts_every_process(conn: AsyncConnection) -> None:
    advice = await advise(conn, LAB_6_SQL, "cancelled")
    advice.record("LAB-6")
    plan = advice.ctx.plan
    assert plan is not None
    assert plan.node_type == "Gather"
    [scan] = plan.plans
    assert scan.parallel_aware
    workers = plan.workers_planned
    assert workers is not None
    divisor = workers + max(0.0, 1 - 0.3 * workers)
    assert abs(scan.plan_rows * divisor - plan.plan_rows) <= divisor  # Postgres rounds per process
    # 4 percent of the rows is under the default limit of 5; one process reads far fewer.
    assert advice.by("selective_seq_scan") == candidate("orders", "status", schema="lab")
    strict = await advise(conn, LAB_6_SQL, "cancelled", seq_scan_max_selectivity=0.03)
    assert strict.suggestions == ()


async def test_RU_18_filters_and_a_sort_share_one_index(
    conn: AsyncConnection, lab: asyncpg.Connection
) -> None:
    advice = await advise(conn, LAB_2_SQL, 4242, "paid")
    advice.record("LAB-2")
    assert advice.by("selective_seq_scan") == LAB_2
    assert [s.index for s in advice.suggestions] == [LAB_2]
    await apply(lab, LAB_2)
    assert await uses(advice, LAB_2)


async def test_RU_20_RU_21_reserved_mixed_case_and_other_schemas(
    conn: AsyncConnection, scratch: asyncpg.Connection
) -> None:
    for table, column in (
        ('scratch."user"', '"select"'),
        ('scratch."Events"', '"Kind"'),
        ("reporting.daily", "label"),
    ):
        await scratch.execute(
            f"CREATE TABLE {table} AS SELECT g AS id, g::text AS {column} "
            f"FROM generate_series(1, 20000) g; ANALYZE {table}"
        )
        advice = await advise(conn, f"SELECT id FROM {table} WHERE {column} = $1", "7")
        [found] = advice.suggestions
        assert found.index is not None
        schema, name = table.replace('"', "").split(".")
        assert found.index == candidate(name, column.strip('"'), schema=schema)
        await apply(scratch, found.index)
        assert await uses(advice, found.index)


@pytest.mark.parametrize(
    ("sql", "parameters", "expected"),
    [
        (
            "SELECT id FROM scratch.o WHERE status = $1 "
            "UNION ALL SELECT id FROM scratch.o WHERE total = $2",
            (7, 11),
            {("status",), ("total",)},
        ),
        (
            "SELECT c.id FROM scratch.c c LEFT JOIN scratch.o o "
            "ON o.customer_id = c.id AND o.status = $1 WHERE o.id IS NULL",
            (7,),
            {("status",)},
        ),
        (
            "SELECT id FROM scratch.o WHERE status = $1 "
            "AND total > (SELECT max(total) FROM scratch.o WHERE customer_id = $2)",
            (7, 5),
            {("status", "total"), ("customer_id",)},
        ),
        ("SELECT id FROM scratch.o WHERE status = $1 AND doc IS NULL", (7,), {("status",)}),
        ("SELECT oid FROM pg_catalog.pg_proc WHERE prosrc = $1", ("x",), {None}),
    ],
    ids=["union", "anti-join", "scalar-subquery", "json", "system-catalog"],
)
async def test_RU_19_each_scan_gets_an_index_it_can_use(
    conn: AsyncConnection,
    scratch: asyncpg.Connection,
    sql: str,
    parameters: tuple[object, ...],
    expected: set[Any],
) -> None:
    await scratch.execute(
        "CREATE TABLE scratch.o AS SELECT g AS id, g % 5000 AS customer_id, g % 100 AS status, "
        "g % 997 AS total, NULL::json AS doc FROM generate_series(1, 200000) g;"
        "CREATE TABLE scratch.c AS SELECT g AS id FROM generate_series(1, 5000) g;"
        "ANALYZE scratch.o; ANALYZE scratch.c"
    )
    advice = await advise(conn, sql, *parameters)
    found = advice.by("selective_seq_scan")
    assert (None if found is None else tuple(k.column for k in found.keys)) in expected
    if found is not None:
        await apply(scratch, found)
        assert await uses(advice, found)


async def test_every_type_without_btree_order_is_known(lab: asyncpg.Connection) -> None:
    """The composer's list against pg_opclass: a missing type would give DDL that fails."""
    rows = await lab.fetch(
        "SELECT format_type(t.oid, NULL) AS name FROM pg_type t WHERE t.typtype = 'b' "
        "AND t.typnamespace = 'pg_catalog'::regnamespace AND t.typcategory <> 'A' AND NOT EXISTS ("
        "SELECT 1 FROM pg_opclass o JOIN pg_am m ON m.oid = o.opcmethod "
        "WHERE m.amname = 'btree' AND o.opcdefault AND (o.opcintype = t.oid OR EXISTS ("
        "SELECT 1 FROM pg_cast c WHERE c.castsource = t.oid AND c.casttarget = o.opcintype "
        "AND c.castmethod = 'b' AND c.castcontext = 'i')))"
    )
    assert {row["name"] for row in rows} - NO_BTREE_ORDER == set()


# --------------------------------------------------------------------------
# join_key_index
# --------------------------------------------------------------------------

ORDERS_BY_CUSTOMER = candidate("orders", "customer_id", schema="lab")


def join_types(advice: Advice) -> set[str]:
    assert advice.ctx.plan is not None
    return {n.node_type for n in nodes(advice.ctx.plan)} & {
        "Hash Join",
        "Merge Join",
        "Nested Loop",
    }


async def test_RU_22_a_hash_join_key(conn: AsyncConnection, lab: asyncpg.Connection) -> None:
    advice = await advise(conn, LAB_3_SQL, "NZ")
    advice.record("LAB-3")
    assert join_types(advice) == {"Hash Join"}
    assert advice.by("join_key_index") == ORDERS_BY_CUSTOMER
    await apply(lab, ORDERS_BY_CUSTOMER)


async def test_RU_23_a_merge_join_key(conn: AsyncConnection) -> None:
    await conn.exec_driver_sql("SET enable_hashjoin = off")
    await conn.exec_driver_sql("SET enable_nestloop = off")
    advice = await advise(conn, LAB_3_SQL, "NZ")
    advice.record("LAB-3-merge")
    assert join_types(advice) == {"Merge Join"}
    assert advice.by("join_key_index") == ORDERS_BY_CUSTOMER


async def test_RU_24_a_nested_loop_fires_only_without_an_inner_index(
    conn: AsyncConnection, lab: asyncpg.Connection
) -> None:
    for setting in ("enable_hashjoin", "enable_mergejoin", "enable_material", "enable_memoize"):
        await conn.exec_driver_sql(f"SET {setting} = off")
    # The primary key of customers would serve the loop the other way round.
    sql = (
        "SELECT o.id FROM (VALUES (1::bigint), (2), (3)) AS v(id) "
        "JOIN lab.orders o ON o.customer_id = v.id"
    )
    advice = await advise(conn, sql)
    advice.record("nested-loop")
    assert join_types(advice) == {"Nested Loop"}
    assert advice.by("join_key_index") == ORDERS_BY_CUSTOMER
    await apply(lab, ORDERS_BY_CUSTOMER)
    indexed = await advise(conn, sql)
    assert join_types(indexed) == {"Nested Loop"}
    assert indexed.by("join_key_index") is None


async def test_RU_25_the_key_goes_on_the_table_that_has_it(
    conn: AsyncConnection, scratch: asyncpg.Connection
) -> None:
    await scratch.execute(
        "CREATE TABLE scratch.users (id int PRIMARY KEY, name text);"
        "INSERT INTO scratch.users SELECT g, 'u' || g FROM generate_series(1, 20000) g;"
        "CREATE TABLE scratch.orders AS SELECT g AS id, g % 20000 AS user_id, g % 50 AS tenant_id "
        "FROM generate_series(1, 100000) g; ANALYZE scratch.users; ANALYZE scratch.orders"
    )
    advice = await advise(
        conn,
        "SELECT orders.id FROM scratch.orders JOIN scratch.users ON users.id = orders.user_id "
        "WHERE orders.tenant_id = $1",
        7,
    )
    for suggestion in advice.suggestions:
        assert suggestion.index is not None
        assert suggestion.index.table == "orders"
        await apply(scratch, suggestion.index)
    assert advice.by("join_key_index") in (None, candidate("orders", "user_id", schema="scratch"))


# --------------------------------------------------------------------------
# sort_without_index
# --------------------------------------------------------------------------


async def test_RU_27_a_top_n_sort(conn: AsyncConnection, lab: asyncpg.Connection) -> None:
    advice = await advise(conn, RU_27_SQL)
    advice.record("RU-27")
    wanted = candidate("orders", "created_at desc", schema="lab")
    assert [(s.rule_name, s.index) for s in advice.suggestions] == [("sort_without_index", wanted)]
    await apply(lab, wanted)
    assert await uses(advice, wanted)


async def test_RU_28_a_sort_on_an_expression(
    conn: AsyncConnection, scratch: asyncpg.Connection
) -> None:
    await scratch.execute(
        "CREATE TABLE scratch.people AS SELECT g AS id, 'P' || g AS name "
        "FROM generate_series(1, 50000) g; ANALYZE scratch.people"
    )
    advice = await advise(conn, "SELECT id FROM scratch.people ORDER BY lower(name) LIMIT 5")
    [found] = advice.suggestions
    assert found.index == candidate("people", "lower(name)", schema="scratch")
    await apply(scratch, found.index)
    assert await uses(advice, found.index)


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        ("SELECT id FROM scratch.o ORDER BY char_length(name) LIMIT 5", "char_length(name)"),
        ("SELECT id FROM scratch.o ORDER BY btrim(name) LIMIT 5", "btrim(name)"),
        ("SELECT id FROM scratch.o ORDER BY unnest(tags) LIMIT 5", None),
        ("SELECT k, sum(id) FROM scratch.o GROUP BY k ORDER BY sum(id) DESC LIMIT 5", None),
        ("SELECT k, count(id) FROM scratch.o GROUP BY k ORDER BY count(id) LIMIT 5", None),
        ("SELECT id FROM scratch.o WHERE k = 7 AND body IS NULL", "k"),
    ],
    ids=["char_length", "btrim", "set-returning", "sum", "count", "domain-over-json"],
)
async def test_RU_28_only_what_an_index_can_hold(
    conn: AsyncConnection, scratch: asyncpg.Connection, sql: str, expected: str | None
) -> None:
    await scratch.execute(
        "CREATE DOMAIN scratch.doc AS json;"
        "CREATE TABLE scratch.o AS SELECT g AS id, g % 5000 AS k, 'P' || g AS name, "
        "ARRAY['a', 'b'] AS tags, NULL::scratch.doc AS body FROM generate_series(1, 50000) g;"
        "ANALYZE scratch.o"
    )
    # Sorts of a few groups are cheap: count every sort.
    advice = await advise(conn, sql, sort_min_cost=0.0)
    found = [s.index for s in advice.suggestions if s.index is not None]
    assert found == ([candidate("o", expected, schema="scratch")] if expected else [])
    for which in found:
        await apply(scratch, which)


async def test_RU_29_a_sort_in_a_join_targets_the_table_of_the_key(
    conn: AsyncConnection, scratch: asyncpg.Connection
) -> None:
    await scratch.execute(
        "CREATE TABLE scratch.first AS SELECT g AS id, g % 100 AS k FROM generate_series(1, 50000) g;"
        "CREATE TABLE scratch.users AS SELECT g AS id, "
        "timestamptz '2026-01-01' + g * interval '1 min' AS created_at FROM generate_series(1, 50000) g;"
        "ANALYZE scratch.first; ANALYZE scratch.users"
    )
    advice = await advise(
        conn,
        "SELECT f.id FROM scratch.first f JOIN scratch.users u ON u.id = f.id ORDER BY u.created_at",
    )
    assert advice.by("sort_without_index") == candidate("users", "created_at", schema="scratch")


# --------------------------------------------------------------------------
# select_star_wide_table
# --------------------------------------------------------------------------


async def test_RU_35_select_star_on_a_wide_table(
    conn: AsyncConnection, scratch: asyncpg.Connection
) -> None:
    columns = ", ".join(f"c{k} int" for k in range(24))
    await scratch.execute(f"CREATE TABLE scratch.wide ({columns})")
    advice = await advise(conn, "SELECT * FROM scratch.wide WHERE c1 = $1", 1)
    [found] = advice.suggestions
    assert (found.rule_name, found.kind, found.sql) == ("select_star_wide_table", "rewrite", None)


# --------------------------------------------------------------------------
# function_in_where
# --------------------------------------------------------------------------


async def test_RU_31_a_function_needs_an_expression_index(
    conn: AsyncConnection, lab: asyncpg.Connection
) -> None:
    advice = await advise(conn, LAB_5_SQL, EMAIL)
    advice.record("LAB-5")
    assert [(s.rule_name, s.index) for s in advice.suggestions] == [("function_in_where", LAB_5)]
    await apply(lab, LAB_5)
    assert await uses(advice, LAB_5)
    assert (await advise(conn, LAB_5_SQL, EMAIL)).suggestions == ()


async def test_RU_32_only_an_immutable_function_gets_an_index(
    conn: AsyncConnection, scratch: asyncpg.Connection
) -> None:
    await scratch.execute(
        "CREATE TABLE scratch.logs AS SELECT g AS id, "
        "timestamptz '2026-01-01' + g * interval '1 hour' AS at_tz, "
        "timestamp '2026-01-01' + g * interval '1 hour' AS at_plain "
        "FROM generate_series(1, 20000) g; ANALYZE scratch.logs"
    )
    day = await scratch.fetchval("SELECT date '2026-02-03'")
    stable = await advise(conn, "SELECT id FROM scratch.logs WHERE date(at_tz) = $1", day)
    assert stable.suggestions == ()
    immutable = await advise(conn, "SELECT id FROM scratch.logs WHERE date(at_plain) = $1", day)
    [found] = immutable.suggestions
    assert found.index == candidate("logs", "date(at_plain)", schema="scratch")
    await apply(scratch, found.index)
    assert await uses(immutable, found.index)


# --------------------------------------------------------------------------
# The existing-index filter
# --------------------------------------------------------------------------


async def test_DDL_10_only_a_valid_full_index_covers_a_candidate(
    conn: AsyncConnection, scratch: asyncpg.Connection
) -> None:
    await scratch.execute(
        "CREATE TABLE scratch.items AS SELECT g AS id, (g % 5000)::text AS sku, g % 7 AS shelf "
        "FROM generate_series(1, 50000) g; ANALYZE scratch.items"
    )
    await conn.exec_driver_sql("SET enable_indexscan = off")
    await conn.exec_driver_sql("SET enable_bitmapscan = off")
    sql, wanted = (
        "SELECT id FROM scratch.items WHERE sku = $1",
        candidate("items", "sku", schema="scratch"),
    )

    async def suggested() -> list[IndexCandidate | None]:
        return [s.index for s in (await advise(conn, sql, "7")).suggestions]

    assert await suggested() == [wanted]
    await scratch.execute("CREATE INDEX part ON scratch.items (sku) WHERE shelf = 1")
    assert await suggested() == [wanted]
    with pytest.raises(asyncpg.UniqueViolationError):  # leaves an invalid index behind
        await scratch.execute("CREATE UNIQUE INDEX CONCURRENTLY broken ON scratch.items (sku)")
    assert await suggested() == [wanted]
    await scratch.execute("CREATE INDEX wide ON scratch.items (sku, shelf)")
    assert await suggested() == []


# --------------------------------------------------------------------------
# RU-45: no index rule without a real plan
# --------------------------------------------------------------------------

REAL_CASES: dict[str, tuple[str, tuple[object, ...]]] = {
    "selective_seq_scan": (LAB_1_SQL, (EMAIL,)),
    "join_key_index": (LAB_3_SQL, ("NZ",)),
    "sort_without_index": (RU_27_SQL, ()),
    "function_in_where": (LAB_5_SQL, (EMAIL,)),
}
NO_INDEX = {"select_star_wide_table", "n_plus_one"}


@pytest.mark.parametrize("rule", [r.name for r in default_rules() if r.name not in NO_INDEX])
async def test_RU_45_every_index_rule_emits_ddl_that_runs(
    rule: str, conn: AsyncConnection, lab: asyncpg.Connection
) -> None:
    assert rule in REAL_CASES, f"{rule} has no real-plan case"
    sql, parameters = REAL_CASES[rule]
    advice = await advise(conn, sql, *parameters)
    own = advice.by(rule)  # before other rules' candidates are merged in
    assert own is not None
    await apply(lab, own)
