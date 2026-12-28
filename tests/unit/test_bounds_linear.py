"""BD-15: a cold ``fingerprint()`` costs linear time in every B3 shape (spec 08, 13.2)."""

from __future__ import annotations

import pytest

from slowquery_detective.core.fingerprint import clear_caches, fingerprint
from slowquery_detective.core.sqltext import normalize
from tests.b3_shapes import B3_SHAPES, MAX_NORMALIZED, MAX_RAW, STATEMENTS, orm_select
from tests.linear import SIZES, broken_bounds


def cold(sql: str) -> object:
    clear_caches()
    return fingerprint(sql)


@pytest.mark.parametrize("shape", B3_SHAPES)
def test_BD_15_a_cold_fingerprint_is_linear(shape: str) -> None:
    assert broken_bounds(cold, B3_SHAPES[shape]) == []


def test_BD_15_the_shapes_are_what_they_say() -> None:
    assert 580 <= len(orm_select("orders_1")) <= 660
    for name, make in B3_SHAPES.items():
        assert [len(make(size)) for size in SIZES] == list(SIZES), name
    # Statements, not noise: these reach the syntax tree, so sqlglot's cost is measured.
    for name in ("ORM selects with an IN list", "asyncpg IN list", "string literal"):
        assert cold(STATEMENTS[name](MAX_RAW)).query is not None, name  # type: ignore[attr-defined]
    normalized = normalize(STATEMENTS["ORM selects with an IN list"](MAX_RAW)).text
    assert 0.8 * MAX_NORMALIZED < len(normalized) <= MAX_NORMALIZED
