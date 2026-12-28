"""Spec 08 section 9: identifiers, index names and DDL. Cases DDL-01 to DDL-05, DDL-08, DDL-09, DDL-11."""

from __future__ import annotations

import hashlib
from typing import Any

import pytest
import sqlglot
from pydantic import ValidationError
from sqlglot import exp

from slowquery_detective.core.ddl import (
    DdlCheckError,
    IndexCandidate,
    IndexKey,
    check_create_index,
    index_name,
    quote_ident,
    read_create_index,
    render_create_index,
    render_hypothetical_index,
)
from tests.lab_candidates import LAB_1, LAB_2, LAB_5, RENDERED


def candidate(table: str, *columns: str, schema: str = "s", **key: Any) -> IndexCandidate:
    return IndexCandidate(
        schema_name=schema, table=table, keys=tuple(IndexKey(column=c, **key) for c in columns)
    )


@pytest.mark.parametrize(
    ("name", "quoted"),
    [
        ("users", '"users"'),
        ("user", '"user"'),
        ("Events", '"Events"'),
        ('a"b', '"a""b"'),
        ("é" * 31, '"' + "é" * 31 + '"'),
    ],
)
def test_DDL_01_quote_ident(name: str, quoted: str) -> None:
    assert quote_ident(name) == quoted


@pytest.mark.parametrize("name", ["", "a\x00", "x" * 64, "é" * 32])
def test_DDL_01_quote_ident_rejects(name: str) -> None:
    with pytest.raises(ValueError):
        quote_ident(name)


@pytest.mark.parametrize("which", [LAB_1, LAB_2, LAB_5], ids=["LAB-1", "LAB-2", "LAB-5"])
def test_DDL_02_exact_statements(which: IndexCandidate) -> None:
    assert render_create_index(which) == RENDERED[which]


@pytest.mark.parametrize(
    ("which", "name"),
    [
        (candidate("orders", "id"), "ix_orders_id"),
        (candidate("Order Items", "Unit--Price"), "ix_order_items_unit_price"),
        (candidate("orders", "at", descending=True), "ix_orders_at_desc"),
        (candidate("orders", "at", function="date", descending=True), "ix_orders_date_at_desc"),
        (candidate("tëst", "größe"), "ix_t_st_gr_e"),
        (candidate("orders", "番目", "id"), "ix_orders_k1_id"),
        (candidate("番", "a", "目"), "ix_k0_a_k2"),
    ],
)
def test_DDL_03_index_names(which: IndexCandidate, name: str) -> None:
    assert index_name(which) == name
    assert index_name(which.model_copy(deep=True)) == name


def test_DDL_03_a_long_name_is_cut_and_keeps_a_digest() -> None:
    fits = candidate("t" * 30, "c" * 29)
    assert index_name(fits) == f"ix_{'t' * 30}_{'c' * 29}"
    assert len(index_name(fits)) == 63
    full = f"ix_{'t' * 30}_{'c' * 30}"
    digest = hashlib.sha256(full.encode()).hexdigest()[:8]
    assert index_name(candidate("t" * 30, "c" * 30)) == f"{full[:54]}_{digest}"


@pytest.mark.parametrize(
    "sql",
    [
        RENDERED[LAB_1] + " DROP TABLE lab.customers;",
        "CREATE TABLE lab.customers (a int)",
        "DROP INDEX CONCURRENTLY IF EXISTS lab.ix",
        "SELECT 1",
        "",
        "CREATE INDEX (",
        RENDERED[LAB_1].replace("CREATE INDEX", "CREATE UNIQUE INDEX"),
        RENDERED[LAB_1].replace("CONCURRENTLY ", ""),
        RENDERED[LAB_1].replace("IF NOT EXISTS ", ""),
        RENDERED[LAB_1].replace(";", " WHERE email IS NOT NULL;"),
        RENDERED[LAB_1].replace('"customers"', '"orders"'),
        RENDERED[LAB_1].replace('"customers"', '"Customers"'),
        RENDERED[LAB_1].replace('"lab"', '"other"'),
        RENDERED[LAB_1].replace('"lab".', ""),
        RENDERED[LAB_1].replace('"lab"', '"db"."lab"'),
    ],
)
def test_DDL_05_check_create_index_rejects(sql: str) -> None:
    with pytest.raises(DdlCheckError):
        check_create_index(sql, LAB_1)


@pytest.mark.parametrize("which", RENDERED, ids=index_name)
def test_DDL_05_check_create_index_accepts_what_the_library_renders(which: IndexCandidate) -> None:
    check_create_index(render_create_index(which), which)


def test_DDL_08_the_hypothetical_form() -> None:
    assert render_hypothetical_index(LAB_2) == (
        'CREATE INDEX ON "lab"."orders" USING btree ("customer_id", "status", "created_at" DESC)'
    )
    assert render_hypothetical_index(LAB_5) == (
        'CREATE INDEX ON "lab"."customers" USING btree ((lower("email")))'
    )


A, B, C, D = (IndexKey(column=c) for c in "abcd")


@pytest.mark.parametrize(
    "keys",
    [(), (A, B, C, D), (A, B, A), (A, IndexKey(column="a", descending=True))],
    ids=["none", "four", "duplicate", "duplicate-other-direction"],
)
def test_DDL_09_a_candidate_has_one_to_three_distinct_keys(keys: tuple[IndexKey, ...]) -> None:
    with pytest.raises(ValidationError):
        IndexCandidate(schema_name="s", table="t", keys=keys)


def test_DDL_09_a_function_key_differs_from_its_column() -> None:
    IndexCandidate(schema_name="s", table="t", keys=(A, IndexKey(column="a", function="lower")))


@pytest.mark.parametrize("function", ["Lower", "x;y", "", "a.b", "f(", "1f", "f" * 64, "é"])
def test_DDL_09_function_names(function: str) -> None:
    with pytest.raises(ValidationError):
        IndexKey(column="a", function=function)


@pytest.mark.parametrize("name", ["", "a\x00b", "x" * 64])
def test_DDL_09_names_that_postgres_cannot_hold(name: str) -> None:
    with pytest.raises(ValidationError):
        IndexKey(column=name)
    with pytest.raises(ValidationError):
        IndexCandidate(schema_name=name, table="t", keys=(A,))
    with pytest.raises(ValidationError):
        IndexCandidate(schema_name="s", table=name, keys=(A,))


FORBIDDEN = (exp.Drop, exp.Alter, exp.TruncateTable, exp.Grant, exp.Revoke, exp.Update, exp.Delete)


@pytest.mark.parametrize("which", RENDERED, ids=index_name)
def test_DDL_11_emitted_sql_only_creates_an_index(which: IndexCandidate) -> None:
    sql = render_create_index(which)
    assert sql.startswith("CREATE INDEX CONCURRENTLY IF NOT EXISTS ")
    [tree] = sqlglot.parse(sql, read="postgres")
    assert isinstance(tree, exp.Create)
    assert tree.find(*FORBIDDEN) is None


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        ("CREATE INDEX ix ON orders(user_id);", candidate("orders", "user_id", schema="public")),
        (
            'create index concurrently if not exists "I" on lab."Orders" using btree ("User", id)',
            candidate("Orders", "User", "id", schema="lab"),
        ),
        ("CREATE INDEX ON t (a DESC)", candidate("t", "a", schema="public", descending=True)),
        ("CREATE INDEX ON t ((lower(a)))", candidate("t", "a", schema="public", function="lower")),
        ("CREATE INDEX ON t (lower(a))", candidate("t", "a", schema="public", function="lower")),
    ],
)
def test_read_create_index_reduces_foreign_ddl(sql: str, expected: IndexCandidate) -> None:
    assert read_create_index(sql, default_schema="public") == expected


@pytest.mark.parametrize(
    "sql",
    [
        "DROP TABLE t",
        "CREATE INDEX ix ON t (a); DROP TABLE t",
        "CREATE UNIQUE INDEX ix ON t (a)",
        "CREATE INDEX ix ON t (a) WHERE a > 1",
        "CREATE INDEX ix ON t (a) INCLUDE (b)",
        "CREATE INDEX ix ON t USING hash (a)",
        "CREATE INDEX ix ON t USING gin (a)",
        "CREATE INDEX ix ON t (a, b, c, d)",
        "CREATE INDEX ix ON t (a, a)",
        "CREATE INDEX ix ON t ((a || 'x'))",
        "CREATE INDEX ix ON t (left(a, 3))",
        "not sql at all",
    ],
)
def test_read_create_index_rejects_every_other_form(sql: str) -> None:
    with pytest.raises(DdlCheckError):
        read_create_index(sql, default_schema="public")


def test_read_create_index_rejects_a_key_nested_too_deep() -> None:
    deep = "email" + "::text" * 1_000
    with pytest.raises(DdlCheckError):
        read_create_index(f"CREATE INDEX ON lab.customers (lower({deep}))", default_schema="lab")
