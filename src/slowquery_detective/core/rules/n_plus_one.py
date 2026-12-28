"""Rule: one request repeats a statement (spec 08, section 8.5).

A traffic rule: it reads how often one trusted request ran the statement, never a
plan. Fifty requests with one call each are ordinary traffic.

Internal: not part of the public API.
"""

from __future__ import annotations

from slowquery_detective.core.rules.base import RuleContext, Suggestion

__all__: list[str] = []


class NPlusOne:
    name = "n_plus_one"

    def apply(self, ctx: RuleContext) -> Suggestion | None:
        calls = ctx.request_calls
        if calls is None or not is_n_plus_one(ctx.kind, calls, ctx.settings.n_plus_one_min_calls):
            return None
        return Suggestion(
            kind="rewrite",
            rule_name=self.name,
            source="rules",
            rationale=(
                f"One request ran this statement {calls} times. Fetch the rows with one query: "
                f"a join, an IN list, or the ORM's eager loading."
            ),
            confidence=0.75,
        )


def is_n_plus_one(kind: str, calls: int, min_calls: int) -> bool:
    """True when ``calls`` of one request make a repeated read. The request view marks it too."""
    return kind == "select" and calls >= min_calls
