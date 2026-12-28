"""Rule: ``SELECT *`` on a wide table (spec 08, section 8.5).

Internal: not part of the public API.
"""

from __future__ import annotations

from slowquery_detective.core.rules.base import RuleContext, Suggestion

__all__: list[str] = []


class SelectStarWideTable:
    name = "select_star_wide_table"

    def apply(self, ctx: RuleContext) -> Suggestion | None:
        if ctx.plan is None or ctx.query is None or not ctx.query.select_star:
            return None
        columns = len(ctx.plan.output)
        if columns <= ctx.settings.select_star_min_columns:
            return None
        return Suggestion(
            kind="rewrite",
            rule_name=self.name,
            source="rules",
            rationale=(
                f"SELECT * puts out {columns} columns. Name the columns the code reads: fewer bytes "
                f"to send, and an index that holds them all can answer alone."
            ),
            confidence=0.7,
        )
