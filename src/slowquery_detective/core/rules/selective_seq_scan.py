"""Rule: a sequential scan of a large table that keeps few of its rows (spec 08, section 8.5).

Internal: not part of the public API.
"""

from __future__ import annotations

from slowquery_detective.core.rules.base import RuleContext, Suggestion
from slowquery_detective.core.rules.compose import ScanTarget, compose, walk

__all__: list[str] = []


def parallel_divisor(workers: int) -> float:
    """How many processes share a parallel scan, as Postgres's planner counts them.

    The leader helps less the more workers there are.
    """
    return workers + max(0.0, 1.0 - 0.3 * workers)


class SelectiveSeqScan:
    name = "selective_seq_scan"

    def apply(self, ctx: RuleContext) -> Suggestion | None:
        if ctx.plan is None or ctx.query is None:
            return None
        best: Suggestion | None = None
        best_cost = -1.0
        for node, workers in walk(ctx.plan):
            if (
                node.node_type != "Seq Scan"
                or node.filter is None
                or node.schema_name is None
                or node.relation_name is None
                or node.total_cost <= best_cost
            ):
                continue
            relation = ctx.catalog.relation(node.schema_name, node.relation_name)
            if relation is None or relation.reltuples < ctx.settings.seq_scan_min_table_rows:
                continue
            rows = node.plan_rows
            if node.parallel_aware and workers:
                rows *= parallel_divisor(workers)  # Plan Rows is a per-process estimate
            fraction = rows / relation.reltuples
            if fraction > ctx.settings.seq_scan_max_selectivity:
                continue
            target = ScanTarget.of(ctx.query, node, relation)
            if not any(p.function is None for p in target.predicates()):
                continue  # a sort key alone does not make the scan selective
            index = compose(target)
            if index is None:
                continue
            best_cost = node.total_cost
            best = Suggestion(
                kind="index",
                rule_name=self.name,
                source="rules",
                rationale=(
                    f"The planner reads all {relation.reltuples:,.0f} rows of "
                    f"{relation.schema_name}.{relation.name} and expects to keep {rows:,.0f} "
                    f"({fraction:.2%})."
                ),
                confidence=0.9,
                index=index,
            )
        return best
