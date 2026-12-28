"""Spec 08 section 13.4, BD-10: the catalog cache holds 512 relations for 300 seconds."""

from __future__ import annotations

from typing import cast

import pytest
from sqlalchemy.ext.asyncio import AsyncConnection

from slowquery_detective.catalog_lookup import CatalogLookup
from slowquery_detective.core.catalog import RelationFacts
from slowquery_detective.core.plan import PlanNode


class Clock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now


@pytest.fixture()
def reads(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """The relations read from the catalogs, in order. ``missing`` relations do not exist."""
    seen: list[str] = []

    async def _read(_: AsyncConnection, schema: str, name: str) -> RelationFacts | None:
        seen.append(f"{schema}.{name}")
        if name == "missing":
            return None
        return RelationFacts(
            schema_name=schema, name=name, reltuples=1, relpages=1, columns=(), indexes=()
        )

    monkeypatch.setattr("slowquery_detective.catalog_lookup.read_relation", _read)
    return seen


def scan(table: str) -> PlanNode:
    return PlanNode(
        node_type="Seq Scan",
        schema_name="s",
        relation_name=table,
        startup_cost=0,
        total_cost=0,
        plan_rows=0,
        plan_width=0,
    )


CONNECTION = cast(AsyncConnection, None)  # the stub above never uses it


async def test_BD_10_the_cache_holds_512_relations(reads: list[str]) -> None:
    lookup = CatalogLookup(now=Clock())
    for k in range(513):
        assert (await lookup.facts(CONNECTION, scan(f"t{k}"), None)).relations[0].name == f"t{k}"
    assert len(reads) == 513
    await lookup.facts(CONNECTION, scan("t1"), None)
    assert len(reads) == 513  # still held
    await lookup.facts(CONNECTION, scan("t0"), None)
    assert reads[513:] == ["s.t0"]  # the least recently used one was evicted
    await lookup.facts(CONNECTION, scan("t1"), None)
    assert len(reads) == 514  # the read above kept it


async def test_BD_10_facts_expire_after_300_seconds(reads: list[str]) -> None:
    clock = Clock()
    lookup = CatalogLookup(now=clock)
    await lookup.facts(CONNECTION, scan("t"), None)
    clock.now = 299.0
    await lookup.facts(CONNECTION, scan("t"), None)
    assert reads == ["s.t"]
    clock.now = 301.0
    await lookup.facts(CONNECTION, scan("t"), None)
    assert reads == ["s.t", "s.t"]  # a read does not extend the life of an entry
    clock.now = 500.0
    await lookup.facts(CONNECTION, scan("t"), None)
    assert len(reads) == 2


async def test_BD_10_an_unknown_relation_is_asked_for_again(reads: list[str]) -> None:
    lookup = CatalogLookup(now=Clock())
    for _ in range(2):
        assert (await lookup.facts(CONNECTION, scan("missing"), None)).relations == ()
    assert reads == ["s.missing"] * 2  # it may be created at any moment
