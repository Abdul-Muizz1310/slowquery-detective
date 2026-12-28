"""Rule: a filter on ``function(column)``, which no plain index can serve (spec 08, section 8.5)."""

from __future__ import annotations

from slowquery_detective.core.ddl import IndexKey
from slowquery_detective.core.rules.base import RuleContext, Suggestion
from slowquery_detective.core.rules.compose import compose, is_immutable, table_refs, walk


class FunctionInWhere:
    name = "function_in_where"

    def apply(self, ctx: RuleContext) -> Suggestion | None:
        if ctx.plan is None or ctx.query is None:
            return None
        for node, _ in walk(ctx.plan):
            if (
                node.node_type != "Seq Scan"
                or node.schema_name is None
                or node.relation_name is None
            ):
                continue
            relation = ctx.catalog.relation(node.schema_name, node.relation_name)
            if relation is None:
                continue
            refs = table_refs(ctx.query, node)
            for predicate in ctx.query.predicates:
                function, column = predicate.function, predicate.column
                if (
                    function is None
                    or column.table not in refs
                    or not is_immutable(ctx.catalog, relation, column.column, function)
                ):
                    continue
                call = f"{function}({column.column})"
                return Suggestion(
                    kind="index",
                    rule_name=self.name,
                    source="rules",
                    rationale=(
                        f"The filter applies {call} to every row of "
                        f"{relation.schema_name}.{relation.name}. An index on {column.column} "
                        f"cannot serve it; an index on {call} can."
                    ),
                    confidence=0.85,
                    index=compose(
                        ctx.query,
                        refs,
                        relation,
                        first=IndexKey(column=column.column, function=function),
                    ),
                )
        return None
