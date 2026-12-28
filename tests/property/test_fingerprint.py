"""Spec 08 section 6.5, FP-20 to FP-22: fingerprint properties over generated statements."""

from __future__ import annotations

from hypothesis import assume, given, settings
from hypothesis import strategies as st

from slowquery_detective.core.fingerprint import clear_caches, fingerprint

EXAMPLES = 300

names = st.sampled_from(["a", "b_1", "t.c", '"UserId"', '"a ""q"""', "größe", "u.created_at"])
values = st.one_of(
    st.integers(min_value=0, max_value=10**12).map(str),
    st.decimals(min_value=0, max_value=10**6, places=2).map(str),
    st.text(alphabet="abcXYZ '\\;-%", max_size=12).map(lambda v: "'" + v.replace("'", "''") + "'"),
)
types = st.sampled_from(
    ["integer", "varchar(20)", "numeric(10, 2)", "timestamptz", "text[]", "uuid", "jsonb"]
)


@st.composite
def scalars(draw: st.DrawFn) -> str:
    name, value, cast = draw(names), draw(values), draw(types)
    return draw(
        st.sampled_from(
            [
                name,
                value,
                "$1",
                f"$2::{cast}",
                f"{name}::{cast}",
                f"CAST({value} AS {cast})",
                f"lower({name})",
                f"coalesce({name}, {value})",
                f"date_trunc({value}, {name})",
                f"my_fn({name}, {value})",
                f"({name} + {value}) * 2",
                f"{name} ->> {value}",
                f"now() - interval {value}",
                f"interval {value} day",
                f"CASE WHEN {name} = {value} THEN {value} ELSE {name} END",
                f"count(*) FILTER (WHERE {name} > {value})",
                f"array[{value}, {value}]",
                f"(SELECT max({name}) FROM s)",
            ]
        )
    )


@st.composite
def conditions(draw: st.DrawFn) -> str:
    left, right = draw(names), draw(scalars())
    value = draw(values)
    return draw(
        st.sampled_from(
            [
                f"{left} = {right}",
                f"{left} <> {right}",
                f"{left} IN ({value}, {value}, $3)",
                f"{left} IN (SELECT id FROM s WHERE x = {value})",
                f"{left} BETWEEN {value} AND {value}",
                f"{left} LIKE {value}",
                f"{left} IS NULL",
                f"{left} IS NOT NULL",
                f"NOT {left} = {right}",
                f"({left} = {value} OR {left} >= {right})",
                f"{left} = ANY({value}::int[])",
                f"{left} @> {value}::jsonb",
                f"EXISTS (SELECT 1 FROM s WHERE s.id = {left})",
            ]
        )
    )


@st.composite
def selects(draw: st.DrawFn) -> str:
    columns = ", ".join(draw(st.lists(scalars(), min_size=1, max_size=3)))
    sql = f"SELECT {columns} FROM {draw(st.sampled_from(['t', 's.t AS u', 't JOIN u ON t.id = u.id']))}"
    where = draw(st.lists(conditions(), max_size=3))
    if where:
        sql += " WHERE " + " AND ".join(where)
    if draw(st.booleans()):
        sql += f" ORDER BY {draw(names)} {draw(st.sampled_from(['', 'DESC', 'ASC NULLS FIRST']))}"
    if draw(st.booleans()):
        sql += f" LIMIT {draw(values)}"
    return sql + draw(st.sampled_from(["", "", " FOR UPDATE", " FOR SHARE SKIP LOCKED"]))


@settings(max_examples=EXAMPLES, deadline=None)
@given(selects())
def test_FP_20_the_canonical_text_is_a_fixed_point(sql: str) -> None:
    fp = fingerprint(sql)
    assume(fp.path == "ast")
    clear_caches()
    again = fingerprint(fp.canonical_sql)
    assert (again.id, again.canonical_sql) == (fp.id, fp.canonical_sql)
    assert (again.path, again.kind, again.query) == (fp.path, fp.kind, fp.query)


TEMPLATES = [
    "SELECT a FROM t WHERE b = {} AND c > {}",
    "SELECT a, {} FROM t WHERE b IN ({}, {}) LIMIT {}",
    "INSERT INTO t (a, b) VALUES ({}, {}), ({}, {})",
    "UPDATE t SET a = {} WHERE b = {}",
    "DELETE FROM t WHERE a BETWEEN {} AND {}",
    "WITH w AS (SELECT {} AS a) SELECT a FROM w WHERE a <> {}",
    "CALL f({}, {})",
]


def _fill(template: str, draw: st.DrawFn) -> str:
    while "{}" in template:
        template = template.replace("{}", draw(values).replace("{}", ""), 1)
    return template


@st.composite
def filled_twice(draw: st.DrawFn) -> tuple[str, str]:
    template = draw(st.sampled_from(TEMPLATES))
    return _fill(template, draw), _fill(template, draw)


@settings(max_examples=EXAMPLES, deadline=None)
@given(filled_twice())
def test_FP_21_literal_values_never_change_the_id(pair: tuple[str, str]) -> None:
    a, b = pair
    assert fingerprint(a) == fingerprint(b)


@settings(max_examples=EXAMPLES, deadline=None)
@given(
    st.sampled_from(
        ["SELECT a FROM t WHERE id IN ({})", "SELECT a FROM t WHERE id = ANY (ARRAY[{}])"]
    ),
    types,
    st.integers(min_value=1, max_value=200),
    st.integers(min_value=1, max_value=200),
)
def test_FP_22_list_lengths_never_change_the_id(
    template: str, cast: str, one: int, other: int
) -> None:
    def sql(size: int) -> str:
        return template.format(", ".join(f"${k}::{cast}" for k in range(1, size + 1)))

    assert fingerprint(sql(one)) == fingerprint(sql(other))
