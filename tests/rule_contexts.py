"""Builders for the unit tests of the rules: plans, catalog facts and rule contexts (spec 08, 8.4)."""

from __future__ import annotations

from typing import Any

from slowquery_detective.core.catalog import (
    CatalogFacts,
    ColumnFacts,
    ExistingIndex,
    FunctionFacts,
    RelationFacts,
)
from slowquery_detective.core.ddl import IndexCandidate, IndexKey
from slowquery_detective.core.fingerprint import fingerprint
from slowquery_detective.core.plan import PlanNode
from slowquery_detective.core.rules.base import RuleContext, RuleSettings


def node(node_type: str = "Seq Scan", *plans: PlanNode, **fields: Any) -> PlanNode:
    values: dict[str, Any] = {
        "startup_cost": 0.0,
        "total_cost": 10_000.0,
        "plan_rows": 10.0,
        "plan_width": 8,
    }
    return PlanNode(node_type=node_type, plans=plans, **(values | fields))


def scan(table: str, *, schema: str = "s", alias: str | None = None, **fields: Any) -> PlanNode:
    """A filtered seq scan that keeps 10 rows. By default it applies a predicate on every column."""
    names = ["a", "b", "c", "d", "r", "x", "y", "id", "up", "email", "ghost"]
    applied = " AND ".join(f"({alias or table}.{name} = $1)" for name in names)
    values: dict[str, Any] = {"filter": f"({applied})"} | fields
    return node(schema_name=schema, relation_name=table, alias=alias or table, **values)


def index(*keys: str, **flags: Any) -> ExistingIndex:
    values: dict[str, Any] = {"unique": False, "valid": True, "partial": False, "method": "btree"}
    return ExistingIndex(name="ix_" + "_".join(keys), keys=keys, **(values | flags))


def relation(
    name: str,
    *indexes: ExistingIndex,
    schema: str = "s",
    reltuples: float = 100_000.0,
    **columns: float | tuple[str, float | None] | None,
) -> RelationFacts:
    """``column=n_distinct``, or ``column=(type, n_distinct)`` for a type other than text."""
    facts = []
    for column, given in columns.items():
        kind, n_distinct = given if isinstance(given, tuple) else ("text", given)
        facts.append(ColumnFacts(name=column, type=kind, n_distinct=n_distinct))
    return RelationFacts(
        schema_name=schema,
        name=name,
        reltuples=reltuples,
        relpages=1_000,
        columns=tuple(facts),
        indexes=indexes,
    )


def function(name: str, arg_type: str = "text", volatility: Any = "immutable") -> FunctionFacts:
    return FunctionFacts(name=name, arg_type=arg_type, volatility=volatility)


def context(
    sql: str,
    plan: PlanNode | None,
    *relations: RelationFacts,
    functions: tuple[FunctionFacts, ...] = (),
    request_calls: int | None = None,
    **settings: Any,
) -> RuleContext:
    fp = fingerprint(sql)
    return RuleContext(
        fingerprint_id=fp.id,
        canonical_sql=fp.canonical_sql,
        kind=fp.kind,
        query=fp.query,
        plan=plan,
        catalog=CatalogFacts(relations=relations, functions=functions),
        request_calls=request_calls,
        settings=RuleSettings(**settings),
    )


def candidate(table: str, *keys: str | IndexKey, schema: str = "s") -> IndexCandidate:
    """Keys as text: ``"a"``, ``"a desc"`` or ``"lower(a)"``."""
    parsed = []
    for key in keys:
        if isinstance(key, str):
            text = key.removesuffix(" desc")
            name, _, rest = text.partition("(")
            parsed.append(
                IndexKey(
                    column=rest.rstrip(")") if rest else name,
                    function=name if rest else None,
                    descending=key != text,
                )
            )
        else:
            parsed.append(key)
    return IndexCandidate(schema_name=schema, table=table, keys=tuple(parsed))
