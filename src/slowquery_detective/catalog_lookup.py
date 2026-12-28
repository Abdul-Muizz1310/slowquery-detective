"""Read ``CatalogFacts`` from the system catalogs (spec 08, section 8.3).

The worker calls this on the EXPLAIN connection, inside the job's read-only
transaction, for the relations of one plan. Facts are cached per relation.

Internal: not part of the public API.
"""

from __future__ import annotations

import re
import time
from collections import OrderedDict
from collections.abc import Callable, Iterator
from typing import Final, Literal

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

from slowquery_detective.core.catalog import (
    CatalogFacts,
    ColumnFacts,
    ExistingIndex,
    FunctionFacts,
    RelationFacts,
)
from slowquery_detective.core.plan import PlanNode
from slowquery_detective.core.query import ColumnRef, OrderKey, ParsedQuery, Predicate

__all__: list[str] = []

MAX_CACHED: Final = 512
CACHE_TTL_S: Final = 300.0

Volatility = Literal["immutable", "stable", "volatile"]

_RELATION = text(
    "SELECT c.oid, c.reltuples, c.relpages FROM pg_catalog.pg_class c "
    "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
    "WHERE n.nspname = :schema AND c.relname = :name"
)
_COLUMNS = text(
    # A domain reads as its base type: that is what its functions and operators take.
    "SELECT a.attname, s.n_distinct, pg_catalog.format_type(("
    "WITH RECURSIVE base(oid, next) AS ("
    "SELECT t.oid, t.typbasetype FROM pg_catalog.pg_type t WHERE t.oid = a.atttypid UNION ALL "
    "SELECT t.oid, t.typbasetype FROM base JOIN pg_catalog.pg_type t ON t.oid = base.next"
    ") SELECT oid FROM base WHERE next = 0), NULL) AS type "
    "FROM pg_catalog.pg_attribute a "
    "LEFT JOIN pg_catalog.pg_stats s ON s.schemaname = :schema AND s.tablename = :name "
    "AND s.attname = a.attname AND NOT s.inherited "
    "WHERE a.attrelid = :oid AND a.attnum > 0 AND NOT a.attisdropped ORDER BY a.attnum"
)
_INDEXES = text(
    "SELECT c.relname AS name, i.indisunique, i.indisvalid, i.indpred IS NOT NULL AS partial, "
    "m.amname AS method, ARRAY(SELECT pg_catalog.pg_get_indexdef(i.indexrelid, k, true) "
    "FROM pg_catalog.generate_series(1, CAST(i.indnkeyatts AS int)) AS k ORDER BY k) AS keys "
    "FROM pg_catalog.pg_index i JOIN pg_catalog.pg_class c ON c.oid = i.indexrelid "
    "JOIN pg_catalog.pg_am m ON m.oid = c.relam WHERE i.indrelid = :oid ORDER BY c.relname"
)
# Plain functions that return one value: pg_proc calls sum() and unnest() immutable too, and an
# index can hold neither.
_EXACT_FUNCTION = text(
    "SELECT CAST(provolatile AS text) FROM pg_catalog.pg_proc "
    "WHERE oid = pg_catalog.to_regprocedure(:signature) AND prokind = 'f' AND NOT proretset"
)
_OVERLOADS = text(
    "SELECT coalesce(bool_and(provolatile = 'i' AND prokind = 'f' AND NOT proretset), false) "
    "FROM pg_catalog.pg_proc "
    "WHERE proname = :name AND pronargs = 1"
)
_VOLATILITY: Final[dict[str, Volatility]] = {"i": "immutable", "s": "stable", "v": "volatile"}
_FUNCTION_RE = re.compile(r"[a-z_][a-z0-9_]{0,62}")


class _TtlCache[K, V]:
    """An LRU map whose entries also expire."""

    def __init__(self, now: Callable[[], float]) -> None:
        self._now = now
        self._entries: OrderedDict[K, tuple[float, V]] = OrderedDict()

    def get(self, key: K) -> V | None:
        entry = self._entries.get(key)
        if entry is None:
            return None
        if self._now() - entry[0] >= CACHE_TTL_S:
            del self._entries[key]
            return None
        self._entries.move_to_end(key)
        return entry[1]

    def put(self, key: K, value: V) -> None:
        self._entries[key] = (self._now(), value)
        self._entries.move_to_end(key)
        if len(self._entries) > MAX_CACHED:
            self._entries.popitem(last=False)


async def read_relation(conn: AsyncConnection, schema: str, name: str) -> RelationFacts | None:
    """The facts of one relation, or ``None`` when it does not exist."""
    names = {"schema": schema, "name": name}
    relation = (await conn.execute(_RELATION, names)).one_or_none()
    if relation is None:
        return None
    columns = (await conn.execute(_COLUMNS, names | {"oid": relation.oid})).all()
    indexes = (await conn.execute(_INDEXES, {"oid": relation.oid})).all()
    return RelationFacts(
        schema_name=schema,
        name=name,
        reltuples=relation.reltuples,
        relpages=relation.relpages,
        columns=tuple(
            ColumnFacts(name=c.attname, type=c.type, n_distinct=c.n_distinct) for c in columns
        ),
        indexes=tuple(
            ExistingIndex(
                name=i.name,
                keys=tuple(i.keys),
                unique=i.indisunique,
                valid=i.indisvalid,
                partial=i.partial,
                method=i.method,
            )
            for i in indexes
        ),
    )


async def read_volatility(conn: AsyncConnection, name: str, arg_type: str) -> Volatility:
    """The volatility of ``name(arg_type)``.

    When no function has exactly that signature Postgres would cast the
    argument. The result is then ``immutable`` only if every one-argument
    overload is, and ``volatile`` otherwise.
    """
    exact = await conn.execute(_EXACT_FUNCTION, {"signature": f"{name}({arg_type})"})
    code = exact.scalar_one_or_none()
    if code is not None:
        return _VOLATILITY[code]
    every = (await conn.execute(_OVERLOADS, {"name": name})).scalar_one()
    return "immutable" if every else "volatile"


def _nodes(plan: PlanNode) -> Iterator[PlanNode]:
    stack = [plan]
    while stack:
        node = stack.pop()
        yield node
        stack.extend(node.plans)


def _calls(query: ParsedQuery | None) -> Iterator[tuple[ColumnRef, str]]:
    """Each ``function(column)`` of the statement's predicates and sort keys."""
    if query is not None:
        items: tuple[Predicate | OrderKey, ...] = (*query.predicates, *query.order_by)
        for item in items:
            if item.function is not None and _FUNCTION_RE.fullmatch(item.function):
                yield item.column, item.function


class CatalogLookup:
    """Fills ``CatalogFacts`` for a plan, reading each relation at most once per 300 seconds."""

    def __init__(self, *, now: Callable[[], float] = time.monotonic) -> None:
        self._relations: _TtlCache[tuple[str, str], RelationFacts] = _TtlCache(now)
        self._functions: _TtlCache[tuple[str, str], Volatility] = _TtlCache(now)

    async def facts(
        self, conn: AsyncConnection, plan: PlanNode, query: ParsedQuery | None
    ) -> CatalogFacts:
        """The facts of every relation in ``plan`` and of the functions ``query`` applies to them."""
        scanned = [
            (node.schema_name, node.relation_name)
            for node in _nodes(plan)
            if node.schema_name is not None and node.relation_name is not None
        ]
        relations: dict[tuple[str, str], RelationFacts] = {}
        for schema, name in sorted(set(scanned)):
            relation = await self._relation(conn, schema, name)
            if relation is not None:
                relations[schema, name] = relation
        functions: dict[tuple[str, str], FunctionFacts] = {}
        for column, function in _calls(query):
            for relation in relations.values():
                for facts in relation.columns if _may_name(column, relation) else ():
                    if facts.name == column.column and (function, facts.type) not in functions:
                        functions[function, facts.type] = FunctionFacts(
                            name=function,
                            arg_type=facts.type,
                            volatility=await self._volatility(conn, function, facts.type),
                        )
        return CatalogFacts(
            relations=tuple(relations.values()), functions=tuple(functions.values())
        )

    async def _relation(
        self, conn: AsyncConnection, schema: str, name: str
    ) -> RelationFacts | None:
        found = self._relations.get((schema, name))
        if found is None:
            found = await read_relation(conn, schema, name)
            if found is not None:
                self._relations.put((schema, name), found)
        return found

    async def _volatility(self, conn: AsyncConnection, name: str, arg_type: str) -> Volatility:
        found = self._functions.get((name, arg_type))
        if found is None:
            found = await read_volatility(conn, name, arg_type)
            self._functions.put((name, arg_type), found)
        return found


def _may_name(column: ColumnRef, relation: RelationFacts) -> bool:
    """True when the statement's column can belong to ``relation``: it may leave the schema out."""
    table = column.table
    return (
        table is not None
        and table.name == relation.name
        and table.schema_name in (None, relation.schema_name)
    )
