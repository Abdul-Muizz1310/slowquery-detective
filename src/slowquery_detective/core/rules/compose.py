"""The index composer: one candidate from what a statement asks of a table (spec 08, section 8.4).

Internal: not part of the public API.
"""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass
from typing import Final

from slowquery_detective.core.catalog import CatalogFacts, RelationFacts
from slowquery_detective.core.ddl import IndexCandidate, IndexKey
from slowquery_detective.core.plan import PlanNode
from slowquery_detective.core.query import ParsedQuery, Predicate, TableRef
from slowquery_detective.core.rules.plan_text import applied_columns

__all__: list[str] = []

MAX_KEYS: Final = 3
_EQUALITY: Final = ("eq", "in", "is_null")
# Built-in types without a default btree operator class: an index on one fails to build.
NO_BTREE_ORDER: Final = frozenset(
    {
        "aclitem", "box", "cid", "circle", "gtsvector", "json", "jsonpath", "line", "lseg", "path",
        "pg_brin_bloom_summary", "pg_brin_minmax_multi_summary", "pg_dependencies", "pg_mcv_list",
        "pg_ndistinct", "pg_node_tree", "pg_snapshot", "point", "polygon", "refcursor",
        "txid_snapshot", "xid", "xml",
    }
)  # fmt: skip


def walk(plan: PlanNode, workers: int | None = None) -> Iterator[tuple[PlanNode, int | None]]:
    """Each node, depth first, with the workers of the nearest ``Gather`` above it."""
    stack = [(plan, workers)]
    while stack:
        node, above = stack.pop()
        yield node, above
        below = node.workers_planned if node.workers_planned is not None else above
        stack.extend((child, below) for child in reversed(node.plans))


def table_refs(query: ParsedQuery, node: PlanNode) -> frozenset[TableRef]:
    """The names the statement gives the table ``node`` scans.

    A self-join has two; the plan's alias then says which one this scan is.
    """
    refs = [
        ref
        for ref in query.tables
        if ref.name == node.relation_name and ref.schema_name in (None, node.schema_name)
    ]
    if len(refs) > 1:
        refs = [ref for ref in refs if (ref.alias or ref.name) == node.alias]
    return frozenset(refs)


def distinct_count(relation: RelationFacts, column: str) -> float | None:
    """How many distinct values a column holds; ``None`` when the statistics do not say."""
    for facts in relation.columns:
        if facts.name == column and facts.n_distinct:
            if facts.n_distinct > 0:
                return facts.n_distinct
            return -facts.n_distinct * relation.reltuples if relation.reltuples > 0 else None
    return None


def is_immutable(
    catalog: CatalogFacts, relation: RelationFacts, column: str, function: str
) -> bool:
    """True when Postgres can index ``function(column)``: the function is immutable for its type."""
    types = {facts.type for facts in relation.columns if facts.name == column}
    return any(
        facts.name == function and facts.arg_type in types and facts.volatility == "immutable"
        for facts in catalog.functions
    )


def indexable(relation: RelationFacts) -> frozenset[str]:
    """The columns a btree index can hold."""
    return frozenset(
        facts.name
        for facts in relation.columns
        if facts.type.removesuffix("[]") not in NO_BTREE_ORDER
    )


@dataclass(frozen=True, slots=True)
class ScanTarget:
    """One scan of one table: what the statement calls it, and what is known about it."""

    query: ParsedQuery
    refs: frozenset[TableRef]
    relation: RelationFacts
    applied: frozenset[str]  # the columns this scan tests

    @classmethod
    def of(cls, query: ParsedQuery, scan: PlanNode, relation: RelationFacts) -> ScanTarget:
        return cls(query, table_refs(query, scan), relation, applied_columns(scan))

    def predicates(self) -> Iterator[Predicate]:
        """The statement's predicates that this scan applies."""
        for predicate in self.query.predicates:
            if predicate.column.table in self.refs and predicate.column.column in self.applied:
                yield predicate

    def plain_columns(self, ops: tuple[str, ...]) -> list[str]:
        """Columns under a plain ``column op value`` predicate, in the order of the text."""
        usable = indexable(self.relation)
        return list(
            dict.fromkeys(
                p.column.column
                for p in self.predicates()
                if p.op in ops and p.function is None and p.column.column in usable
            )
        )


def equality_keys(target: ScanTarget) -> list[IndexKey]:
    """Equality columns, the most selective first; those without statistics come last."""
    counts = {
        name: distinct_count(target.relation, name) for name in target.plain_columns(_EQUALITY)
    }
    return [
        IndexKey(column=name) for name in sorted(counts, key=lambda name: -(counts[name] or 0.0))
    ]


def _sort_key(target: ScanTarget) -> IndexKey | None:
    """The first ``ORDER BY`` key, when an index on this table alone can serve the order."""
    order = target.query.order_by
    if not order or any(key.column.table not in target.refs for key in order):
        return None
    first = order[0]
    known = indexable(target.relation)
    if (
        first.function is not None
        or first.nulls_first is not None
        or first.column.column not in known
    ):
        return None
    return IndexKey(column=first.column.column, descending=first.descending)


def compose(
    target: ScanTarget,
    *,
    first: IndexKey | None = None,
    trailing: IndexKey | None = None,
) -> IndexCandidate | None:
    """Build the index one scan wants, or ``None`` when the statement names no usable key.

    The keys are the equality columns, then one range column or else one sort
    key. ``first`` puts an expression in front and leaves no room for a trailing
    key; ``trailing`` fixes the last key.
    """
    equality = equality_keys(target)
    if first is not None:
        keys = [first, *equality][:MAX_KEYS]
    else:
        taken = {key.column for key in equality}
        if trailing is None:
            ranges = [c for c in target.plain_columns(("range",)) if c not in taken]
            trailing = IndexKey(column=ranges[0]) if ranges else _sort_key(target)
        if trailing is not None and trailing.function is None and trailing.column in taken:
            trailing = None
        keys = equality[:MAX_KEYS] if trailing is None else [*equality[: MAX_KEYS - 1], trailing]
    if not keys:
        return None
    return IndexCandidate(
        schema_name=target.relation.schema_name, table=target.relation.name, keys=tuple(keys)
    )
