"""Rule: a join whose key has no index on the side that is read in full (spec 08, section 8.5).

Internal: not part of the public API.
"""

from __future__ import annotations

from typing import Final

from sqlglot import exp

from slowquery_detective.core.catalog import RelationFacts
from slowquery_detective.core.ddl import IndexCandidate, IndexKey
from slowquery_detective.core.plan import PlanNode
from slowquery_detective.core.rules.base import RuleContext, Suggestion, leads_an_index
from slowquery_detective.core.rules.compose import indexable, walk
from slowquery_detective.core.rules.plan_text import equal_columns, scans_by_alias

__all__: list[str] = []

_JOINS: Final = ("Hash Join", "Merge Join", "Nested Loop")


class JoinKeyIndex:
    name = "join_key_index"

    def apply(self, ctx: RuleContext) -> Suggestion | None:
        if ctx.plan is None:
            return None
        scans = scans_by_alias(ctx.plan)
        joins = [node for node, _ in walk(ctx.plan) if node.node_type in _JOINS]
        for join in sorted(joins, key=lambda node: -node.total_cost):
            condition = join.hash_cond or join.merge_cond or join.join_filter
            if condition is None:
                continue
            sides = [
                side
                for pair in equal_columns(condition)
                for column in pair
                if (side := self._unindexed(ctx, scans, column)) is not None
            ]
            if sides:
                relation, key = max(sides, key=lambda side: side[0].reltuples)
                return Suggestion(
                    kind="index",
                    rule_name=self.name,
                    source="rules",
                    rationale=(
                        f"The {join.node_type.lower()} matches on {key}, and no index of "
                        f"{relation.schema_name}.{relation.name} starts with it, so the planner "
                        f"reads all {relation.reltuples:,.0f} rows."
                    ),
                    confidence=0.85,
                    index=IndexCandidate(
                        schema_name=relation.schema_name,
                        table=relation.name,
                        keys=(IndexKey(column=key),),
                    ),
                )
        return None

    def _unindexed(
        self, ctx: RuleContext, scans: dict[str, PlanNode], column: exp.Column
    ) -> tuple[RelationFacts, str] | None:
        """The table and column of a join side that an index would help, or ``None``."""
        scan = scans.get(column.table)
        if scan is None or scan.node_type != "Seq Scan":
            return None
        relation = ctx.catalog.relation(scan.schema_name or "", scan.relation_name or "")
        if (
            relation is None
            or relation.reltuples < ctx.settings.seq_scan_min_table_rows
            or column.name not in indexable(relation)
            or leads_an_index(relation, column.name)
        ):
            return None
        return relation, column.name
