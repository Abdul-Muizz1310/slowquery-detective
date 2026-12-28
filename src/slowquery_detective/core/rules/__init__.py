"""The rules engine (spec 08, sections 8.4 and 8.5).

``base`` holds the rule API and the engine, ``compose`` builds index
candidates, ``plan_text`` reads the expressions of a plan, and each other
module holds one rule.

Internal: not part of the public API.
"""

from __future__ import annotations

from collections.abc import Sequence

from slowquery_detective.core.rules.base import (
    Rule,
    RuleContext,
    RuleFailure,
    RuleResult,
    RuleSettings,
    Suggestion,
    apply_rules,
)
from slowquery_detective.core.rules.function_in_where import FunctionInWhere
from slowquery_detective.core.rules.join_key_index import JoinKeyIndex
from slowquery_detective.core.rules.n_plus_one import NPlusOne
from slowquery_detective.core.rules.select_star_wide_table import SelectStarWideTable
from slowquery_detective.core.rules.selective_seq_scan import SelectiveSeqScan
from slowquery_detective.core.rules.sort_without_index import SortWithoutIndex

__all__ = [
    "Rule",
    "RuleContext",
    "RuleFailure",
    "RuleResult",
    "RuleSettings",
    "Suggestion",
    "default_rules",
    "run_rules",
]


def default_rules() -> tuple[Rule, ...]:
    """New instances of the library's rules, in a fixed order."""
    return (
        SelectiveSeqScan(),
        JoinKeyIndex(),
        SortWithoutIndex(),
        FunctionInWhere(),
        SelectStarWideTable(),
        NPlusOne(),
    )


def run_rules(ctx: RuleContext, rules: Sequence[Rule] | None = None) -> RuleResult:
    """Run ``rules``, or :func:`default_rules`, on one statement. Pure; never raises for a rule."""
    return apply_rules(ctx, default_rules() if rules is None else rules)
