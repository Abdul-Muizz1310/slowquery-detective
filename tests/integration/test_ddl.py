"""Spec 08 section 9.2 on real Postgres: every rendered statement executes. DDL-02, DDL-06, DDL-07."""

from __future__ import annotations

import asyncpg
import pytest

from slowquery_detective.core.ddl import (
    IndexCandidate,
    IndexKey,
    index_name,
    quote_ident,
    render_create_index,
    render_hypothetical_index,
)
from tests.lab_candidates import RENDERED

pytestmark = pytest.mark.integration


async def valid_index(conn: asyncpg.Connection, schema: str, name: str) -> bool | None:
    found: bool | None = await conn.fetchval(
        "SELECT i.indisvalid FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid "
        "JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = $1 AND c.relname = $2",
        schema,
        name,
    )
    return found


@pytest.mark.parametrize("candidate", RENDERED, ids=index_name)
async def test_DDL_02_the_lab_statements_execute(
    lab: asyncpg.Connection, candidate: IndexCandidate
) -> None:
    await lab.execute(render_create_index(candidate))
    assert await valid_index(lab, "lab", index_name(candidate)) is True


@pytest.mark.parametrize("candidate", RENDERED, ids=index_name)
async def test_DDL_08_hypopg_accepts_the_hypothetical_form(
    lab: asyncpg.Connection, candidate: IndexCandidate
) -> None:
    created = await lab.fetch(
        "SELECT * FROM hypopg_create_index($1)", render_hypothetical_index(candidate)
    )
    assert len(created) == 1


HOSTILE = [
    ("My Schema", "Order Items", ('weird"quote', "Événements")),
    ("public", "user", ("select",)),
    ("public", "a;b--c", ("x y", "/*z*/")),
]


@pytest.mark.parametrize(("schema", "table", "columns"), HOSTILE, ids=[h[1] for h in HOSTILE])
async def test_DDL_06_hostile_names_execute_twice(
    lab: asyncpg.Connection, schema: str, table: str, columns: tuple[str, ...]
) -> None:
    target = f"{quote_ident(schema)}.{quote_ident(table)}"
    body = ", ".join(f"{quote_ident(c)} text" for c in columns)
    await lab.execute(f"CREATE SCHEMA IF NOT EXISTS {quote_ident(schema)}")
    await lab.execute(f"CREATE TABLE {target} ({body})")
    try:
        candidate = IndexCandidate(
            schema_name=schema, table=table, keys=tuple(IndexKey(column=c) for c in columns)
        )
        ddl = render_create_index(candidate)
        await lab.execute(ddl)
        assert await valid_index(lab, schema, index_name(candidate)) is True
        await lab.execute(ddl)  # IF NOT EXISTS: the second run raises nothing
    finally:
        await lab.execute(f"DROP TABLE {target}")


async def test_DDL_07_long_names_with_one_prefix_stay_apart(lab: asyncpg.Connection) -> None:
    table = "t" * 40
    columns = ("c" * 30 + "_one", "c" * 30 + "_two")
    await lab.execute(f"CREATE TABLE {table} ({columns[0]} int, {columns[1]} int)")
    try:
        candidates = [
            IndexCandidate(schema_name="public", table=table, keys=(IndexKey(column=c),))
            for c in columns
        ]
        names = [index_name(c) for c in candidates]
        assert names[0][:54] == names[1][:54]
        assert names[0] != names[1]
        for candidate, name in zip(candidates, names, strict=True):
            await lab.execute(render_create_index(candidate))
            assert await valid_index(lab, "public", name) is True
    finally:
        await lab.execute(f"DROP TABLE {table}")
