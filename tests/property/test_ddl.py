"""Spec 08 section 9.2, DDL-04: hostile identifiers never escape their quotes."""

from __future__ import annotations

import sqlglot
from hypothesis import given, settings
from hypothesis import strategies as st

from slowquery_detective.core.ddl import (
    IndexCandidate,
    IndexKey,
    check_create_index,
    index_name,
    render_create_index,
)

hostile = st.sampled_from(
    ['"', '""', '";', "'", " ", ";", "--", "/*", "*/", "$$", "\\", "\n", ")", "%s", "\u202e", "番"]
)
words = st.sampled_from(["user", "select", "table", "Order", "id", "drop table x", "a.b"])
identifiers = (
    st.lists(st.one_of(hostile, words, st.characters(codec="utf-8", exclude_characters="\x00"))
    , min_size=1, max_size=12)
    .map("".join)
    .filter(lambda name: 1 <= len(name.encode("utf-8")) <= 63)
)  # fmt: skip
keys = st.builds(
    IndexKey,
    column=st.one_of(identifiers, st.just("x" * 63)),
    function=st.sampled_from([None, "lower", "date"]),
    descending=st.booleans(),
)
candidates = st.builds(
    IndexCandidate,
    schema_name=identifiers,
    table=identifiers,
    keys=st.lists(keys, min_size=1, max_size=3, unique_by=lambda k: (k.column, k.function)).map(
        tuple
    ),
)


@settings(max_examples=300, deadline=None)
@given(candidates)
def test_DDL_04_hostile_identifiers_stay_inside_one_statement(candidate: IndexCandidate) -> None:
    sql = render_create_index(candidate)
    check_create_index(sql, candidate)
    assert len(sqlglot.parse(sql, read="postgres")) == 1
    name = index_name(candidate)
    assert len(name) <= 63
    assert name.isascii()
