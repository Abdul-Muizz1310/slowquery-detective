"""Spec 08 section 8.2: ``ParsedQuery``. Cases RU-04 and RU-05."""

from __future__ import annotations

import pytest

from slowquery_detective.core.fingerprint import fingerprint
from slowquery_detective.core.query import ColumnRef, OrderKey, ParsedQuery, Predicate, TableRef


def query(sql: str) -> ParsedQuery:
    fp = fingerprint(sql)
    assert fp.path == "ast", fp
    assert fp.query is not None
    return fp.query


def predicates(sql: str) -> list[tuple[str | None, str, str, str | None]]:
    """``(table name, column, op, function)`` of each predicate."""
    return [
        (p.column.table.name if p.column.table else None, p.column.column, p.op, p.function)
        for p in query(sql).predicates
    ]


ORDERS = TableRef(schema_name="lab", name="orders", alias="o")
USERS = TableRef(schema_name=None, name="users", alias=None)


def test_RU_04_aliased_and_qualified_joins() -> None:
    q = query(
        "SELECT o.id FROM lab.orders AS o JOIN users ON users.id = o.user_id AND users.kind = 'a' "
        "WHERE o.status = 'paid' AND o.region IN (1, 2) AND users.deleted_at IS NULL "
        "AND o.total > 5 AND (o.a = 1 OR o.b = 2) AND o.x = users.y "
        "ORDER BY o.created_at DESC NULLS LAST, users.id"
    )
    assert q.tables == (ORDERS, USERS)
    assert q.predicates == (  # in the order of the text: ON, then WHERE
        Predicate(column=ColumnRef(table=USERS, column="kind"), op="eq", function=None),
        Predicate(column=ColumnRef(table=ORDERS, column="status"), op="eq", function=None),
        Predicate(column=ColumnRef(table=ORDERS, column="region"), op="in", function=None),
        Predicate(column=ColumnRef(table=USERS, column="deleted_at"), op="is_null", function=None),
        Predicate(column=ColumnRef(table=ORDERS, column="total"), op="range", function=None),
    )
    assert q.order_by == (
        OrderKey(
            column=ColumnRef(table=ORDERS, column="created_at"),
            function=None,
            descending=True,
            nulls_first=False,
        ),
        OrderKey(
            column=ColumnRef(table=USERS, column="id"),
            function=None,
            descending=False,
            nulls_first=None,
        ),
    )
    assert (q.select_star, q.locking) == (False, False)


@pytest.mark.parametrize(
    ("where", "expected"),
    [
        ("a = $1", [("t", "a", "eq", None)]),
        ("$1 = a", [("t", "a", "eq", None)]),
        ("a = $1::uuid", [("t", "a", "eq", None)]),
        ("a < $1 AND b <= $1 AND c > $1 AND d >= $1", [("t", c, "range", None) for c in "abcd"]),
        ("$1 < a", [("t", "a", "range", None)]),
        ("a BETWEEN $1 AND $2", [("t", "a", "range", None)]),
        ("(a = $1 AND (b = $2))", [("t", "a", "eq", None), ("t", "b", "eq", None)]),
        ("lower(a) = $1", [("t", "a", "eq", "lower")]),
        ("my_fn(a) IN ($1, $2)", [("t", "a", "in", "my_fn")]),
        ("date(a) >= $1", [("t", "a", "range", "date")]),
        ('"Col" = $1', [("t", "Col", "eq", None)]),
        ("t.a = $1", [("t", "a", "eq", None)]),
        # Not predicates.
        ("a = $1 OR b = $2", []),
        ("a <> $1", []),
        ("a LIKE $1", []),
        ("a = b", []),
        ("a IS NOT NULL", []),
        ("a IS TRUE", []),
        ("NOT a = $1", []),
        ("a NOT IN ($1)", []),
        ("a NOT BETWEEN $1 AND $2", []),
        ("a IN (SELECT 1)", []),
        ("a IN ($1, b)", []),
        ("a BETWEEN $1 AND b", []),
        ("a::text = $1", []),
        ("a + 1 = $1", []),
        ("a = lower($1)", []),
        ("coalesce(a, $1) = $2", []),
        ("lower(upper(a)) = $1", []),
        ("date_trunc('day', a) = $1", []),
        ("pg_catalog.lower(a) = $1", []),
        ('"MyFn"(a) = $1', []),
        ("$1 = ALL (a)", []),
        ("$1 = ANY (a)", []),
        ("$1 = SOME (a)", []),
    ],
)
def test_RU_04_which_conjuncts_are_predicates(
    where: str, expected: list[tuple[str, str, str, str | None]]
) -> None:
    assert predicates(f"SELECT x FROM t WHERE {where}") == expected


@pytest.mark.parametrize(
    "tables",
    [
        "t, u",
        "t JOIN u ON t.id = u.id",
        "t JOIN (SELECT 1) AS s ON true",
        "t, generate_series(1, 5) AS g(i)",
        "t, LATERAL (SELECT 1) AS l",
        "(SELECT a FROM t) AS s",
    ],
)
def test_RU_04_an_unqualified_column_resolves_only_with_one_table(tables: str) -> None:
    assert (None, "a", "eq", None) in predicates(f"SELECT 1 FROM {tables} WHERE a = $1")


def test_RU_04_a_qualifier_must_name_a_table_of_the_scope() -> None:
    assert predicates("SELECT 1 FROM t WHERE other.a = $1") == [(None, "a", "eq", None)]
    assert predicates("SELECT 1 FROM t AS x WHERE t.a = $1") == [(None, "a", "eq", None)]
    assert predicates("SELECT 1 FROM t, (SELECT 1 AS a) s WHERE s.a = $1") == [
        (None, "a", "eq", None)
    ]
    assert predicates("SELECT 1 FROM s.t WHERE s.t.a = $1") == [("t", "a", "eq", None)]
    assert predicates("SELECT 1 FROM s.t WHERE z.t.a = $1") == [(None, "a", "eq", None)]
    assert predicates("SELECT 1 FROM s.t AS x WHERE s.x.a = $1") == [(None, "a", "eq", None)]


def test_RU_04_a_column_alias_list_renames_columns() -> None:
    q = query("SELECT * FROM users AS u(email) WHERE u.email = $1 ORDER BY email")
    assert [p.column.table for p in q.predicates] == [None]
    assert [k.column.table for k in q.order_by] == [None]


@pytest.mark.parametrize(
    ("sql", "star"),
    [
        ("SELECT * FROM t", True),
        ("SELECT t.* FROM t JOIN u ON t.id = u.id", True),
        ("SELECT a, t.* FROM t", True),
        ("SELECT a FROM t", False),
        ("SELECT count(*) FROM t", False),
        ("SELECT a FROM (SELECT * FROM t) s", False),
        ("SELECT a FROM t WHERE EXISTS (SELECT * FROM u)", False),
        ("(SELECT * FROM t)", True),
    ],
)
def test_RU_04_select_star_reads_the_outermost_projection(sql: str, star: bool) -> None:
    assert query(sql).select_star is star


@pytest.mark.parametrize(
    ("order", "expected"),
    [
        ("a", [("a", None, False, None)]),
        ("a DESC", [("a", None, True, None)]),
        ("a ASC NULLS LAST", [("a", None, False, None)]),  # the default, stated
        ("a NULLS FIRST", [("a", None, False, True)]),
        ("a DESC NULLS LAST", [("a", None, True, False)]),
        ("lower(a) DESC", [("a", "lower", True, None)]),
        ("b_alias", [("b", None, False, None)]),  # an output name wins over a column
        ("fn_alias", [("c", "lower", False, None)]),
        ("sum_alias", []),
        ("t.b_alias", [("b_alias", None, False, None)]),  # a qualified name is never an output
        # One key that is no column hides the order, so no rule reads a prefix as the whole.
        ("a, 1", []),
        ("a, a + 1", []),
    ],
)
def test_RU_04_order_keys(order: str, expected: list[tuple[str, str | None, bool, bool]]) -> None:
    q = query(
        "SELECT a, b AS b_alias, lower(c) AS fn_alias, a + b AS sum_alias FROM t "
        f"WHERE a = 1 ORDER BY {order} LIMIT 5"
    )
    assert [
        (k.column.column, k.function, k.descending, k.nulls_first) for k in q.order_by
    ] == expected
    for key in q.order_by:
        assert key.column.table == TableRef(schema_name=None, name="t", alias=None)


@pytest.mark.parametrize(
    "projection",
    [
        "created_at::date",
        "(created_at::date)",
        "(SELECT x.created_at FROM x LIMIT 1)",
        "f(a, b) AS created_at",
        "created_at(a, b)",
    ],
)
def test_RU_04_an_output_name_hides_the_column(projection: str) -> None:
    """Postgres names each of these outputs ``created_at`` and sorts by the output."""
    assert query(f"SELECT {projection} FROM t ORDER BY created_at").order_by == ()
    [key] = query(f"SELECT {projection} FROM t ORDER BY t.created_at").order_by
    assert key.column.table is not None


def test_RU_04_a_parenthesized_root_keeps_its_order() -> None:
    assert [k.column.column for k in query("(SELECT a FROM t ORDER BY a)").order_by] == ["a"]


def test_RU_04_only_the_outermost_order_counts() -> None:
    assert query("SELECT a FROM (SELECT a FROM t ORDER BY b) s").order_by == ()
    union = query("SELECT a FROM t UNION SELECT a FROM u ORDER BY a")
    assert [(k.column.table, k.column.column) for k in union.order_by] == [(None, "a")]


def test_RU_05_each_scope_resolves_its_own_aliases() -> None:
    q = query(
        "WITH recent AS (SELECT x.id FROM lab.orders AS x WHERE x.status = 'new') "
        "SELECT x.email FROM users AS x JOIN recent ON recent.id = x.id "
        "WHERE x.active = $1 AND recent.id = $2 "
        "AND x.id IN (SELECT x.user_id FROM logins x WHERE x.ip = $3)"
    )
    assert {
        (p.column.table.name if p.column.table else None, p.column.column) for p in q.predicates
    } == {("users", "active"), (None, "id"), ("orders", "status"), ("logins", "ip")}
    assert len(q.predicates) == 4
    assert {t.name for t in q.tables} == {"users", "orders", "logins"}  # `recent` is no table


def test_RU_05_a_table_named_like_a_cte_needs_its_schema() -> None:
    q = query("WITH t AS (SELECT 1 AS a) SELECT 1 FROM t JOIN s.t AS real ON true WHERE real.b = 1")
    assert [t.name for t in q.tables] == ["t"]
    assert q.tables[0].schema_name == "s"


def test_RU_05_inside_its_own_definition_a_cte_name_is_the_table() -> None:
    q = query(
        "WITH orders AS (SELECT * FROM orders WHERE a = $1), late AS (SELECT * FROM orders WHERE b = $2) "
        "SELECT * FROM orders JOIN late ON true WHERE orders.c = $3 AND late.d = $4"
    )
    assert [t.name for t in q.tables] == ["orders"]
    resolved = {p.column.column: p.column.table is not None for p in q.predicates}
    assert resolved == {"a": True, "b": False, "c": False, "d": False}


def test_RU_05_a_recursive_cte_names_itself() -> None:
    q = query(
        "WITH RECURSIVE tree AS (SELECT * FROM nodes WHERE root = $1 UNION ALL "
        "SELECT n.* FROM nodes n JOIN tree ON tree.id = n.parent WHERE tree.depth < $2) "
        "SELECT * FROM tree"
    )
    assert [t.name for t in q.tables] == ["nodes", "nodes"]  # with and without the alias
    assert {p.column.column: p.column.table is not None for p in q.predicates} == {
        "root": True,
        "depth": False,
    }
