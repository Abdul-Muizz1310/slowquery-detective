"""Rule: an expensive sort that an index could replace (spec 08, section 8.5).

Internal: not part of the public API.
"""

from __future__ import annotations

from typing import Final

from slowquery_detective.core.ddl import IndexCandidate, IndexKey
from slowquery_detective.core.plan import PlanNode
from slowquery_detective.core.rules.base import RuleContext, Suggestion
from slowquery_detective.core.rules.compose import (
    ScanTarget,
    compose,
    indexable,
    is_immutable,
    walk,
)
from slowquery_detective.core.rules.plan_text import scans_by_alias, sort_key

__all__: list[str] = []

_FULL_READS: Final = ("Seq Scan", "Bitmap Heap Scan")


class SortWithoutIndex:
    name = "sort_without_index"

    def apply(self, ctx: RuleContext) -> Suggestion | None:
        if ctx.plan is None or ctx.query is None:
            return None
        sorts = [
            node
            for node, _ in walk(ctx.plan)
            if node.node_type == "Sort"
            and node.sort_key
            and node.total_cost >= ctx.settings.sort_min_cost
        ]
        for node in sorted(sorts, key=lambda node: -node.total_cost):
            index = self._index(ctx, node)
            if index is not None:
                return Suggestion(
                    kind="index",
                    rule_name=self.name,
                    source="rules",
                    rationale=(
                        f"The planner sorts {node.plan_rows:,.0f} rows of {index.schema_name}."
                        f"{index.table} at an estimated cost of {node.total_cost:,.0f}. An index "
                        f"in that order returns them sorted."
                    ),
                    confidence=0.8,
                    index=index,
                )
        return None

    def _index(self, ctx: RuleContext, node: PlanNode) -> IndexCandidate | None:
        assert ctx.query is not None
        key = sort_key(node.sort_key[0])
        if key is None:
            return None
        column, function, descending = key
        scan = scans_by_alias(node).get(column.table)
        if scan is None or scan.node_type not in _FULL_READS:
            return None
        relation = ctx.catalog.relation(scan.schema_name or "", scan.relation_name or "")
        if relation is None or column.name not in indexable(relation):
            return None
        if function is not None and not is_immutable(ctx.catalog, relation, column.name, function):
            return None
        return compose(
            ScanTarget.of(ctx.query, scan, relation),
            trailing=IndexKey(column=column.name, function=function, descending=descending),
        )
