"""What the planner says about a suggestion (spec 08, sections 10.2 to 10.4). Pure.

Internal: not part of the public API.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

from slowquery_detective.core.catalog import CatalogFacts
from slowquery_detective.core.ddl import IndexCandidate
from slowquery_detective.core.query import ColumnRef, ParsedQuery
from slowquery_detective.core.rules.base import Suggestion
from slowquery_detective.core.rules.compose import distinct_count

__all__: list[str] = []

VerificationStatus = Literal["verified", "unverified", "not_applicable"]
VerificationReason = Literal[
    "extension_missing",
    "verification_disabled",
    "planner_did_not_use_index",
    "cost_reduction_below_margin",
    "baseline_cost_below_minimum",
    "low_selectivity",
    "no_statistics",
    "verification_failed",
    "verification_cap",
]
GuardReason = Literal["no_statistics", "low_selectivity"]
Cost = Annotated[float, Field(ge=0.0)]


class Verdict(BaseModel):
    """Whether the planner would use an index. The costs are planner estimates, not latency."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    status: VerificationStatus
    reason: VerificationReason | None = None  # set exactly when status is "unverified"
    est_cost_before: Cost | None = None
    est_cost_after: Cost | None = None

    @model_validator(mode="after")
    def _is_consistent(self) -> Verdict:
        if (self.status == "unverified") != (self.reason is not None):
            raise ValueError("a reason goes with status unverified, and only with it")
        if self.est_cost_after is not None and self.est_cost_before is None:
            raise ValueError("est_cost_after needs est_cost_before")
        return self


@dataclass(frozen=True, slots=True)
class Finding:
    suggestion: Suggestion
    verdict: Verdict


class VerifySettings(BaseModel):
    """The ``SLOWQUERY_VERIFY_*`` settings and the selectivity guard's limit (spec 08, section 5)."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    enabled: bool = True
    min_cost_reduction: Annotated[float, Field(ge=0.05, lt=1.0)] = 0.5
    min_baseline_cost: Annotated[float, Field(ge=0.0, le=1e12)] = 100.0
    max_candidates: Annotated[int, Field(ge=1, le=10)] = 3
    low_cardinality_fraction: Annotated[float, Field(ge=0.001, le=1.0)] = 0.1


@dataclass(frozen=True, slots=True)
class Probe:
    """What came of planning the statement with one hypothetical index."""

    state: Literal["disabled", "extension_missing", "capped", "failed", "planned"]
    est_cost_before: float | None = None
    est_cost_after: float | None = None
    used: bool = False  # a node of the hypothetical plan reads the index


_NOT_PLANNED: dict[str, VerificationReason] = {
    "disabled": "verification_disabled",
    "extension_missing": "extension_missing",
    "capped": "verification_cap",
    "failed": "verification_failed",
}


def decide(
    suggestion: Suggestion,
    probe: Probe,
    *,
    guard: GuardReason | None,
    settings: VerifySettings,
) -> Verdict:
    """The verdict on one suggestion. The first matching condition of spec 10.2 wins."""
    if suggestion.kind != "index":
        return Verdict(status="not_applicable")
    before, after = probe.est_cost_before, probe.est_cost_after
    if probe.state != "planned" or before is None or after is None:
        return Verdict(
            status="unverified", reason=_NOT_PLANNED.get(probe.state, "verification_failed")
        )
    reason: VerificationReason | None = guard
    if reason is None:
        if before < settings.min_baseline_cost:
            reason = "baseline_cost_below_minimum"
        elif not probe.used:
            reason = "planner_did_not_use_index"
        elif before == 0 or (before - after) / before < settings.min_cost_reduction:
            reason = "cost_reduction_below_margin"
    return Verdict(
        status="verified" if reason is None else "unverified",
        reason=reason,
        est_cost_before=before,
        est_cost_after=after,
    )


def selectivity_guard(
    index: IndexCandidate, query: ParsedQuery | None, catalog: CatalogFacts, *, fraction: float
) -> GuardReason | None:
    """Doubt an index whose keys are all plain equality columns and match many rows (spec 10.3).

    The planner's estimate can favor such an index and still leave tens of
    thousands of rows to read. A key counts as an equality key unless the
    statement ranges over it or sorts by it.
    """

    def may_be_ours(column: ColumnRef) -> bool:
        table = column.table  # None: the statement alone does not say whose the column is
        return table is None or (
            table.name == index.table and table.schema_name in (None, index.schema_name)
        )

    equality: set[str] = set()
    ordered: set[str] = set()
    if query is not None:
        for predicate in query.predicates:
            if predicate.function is None and may_be_ours(predicate.column):
                (ordered if predicate.op == "range" else equality).add(predicate.column.column)
        ordered.update(k.column.column for k in query.order_by if may_be_ours(k.column))
    if any(k.function or k.descending or k.column in ordered - equality for k in index.keys):
        return None
    relation = catalog.relation(index.schema_name, index.table)
    matching = 1.0
    for key in index.keys:
        distinct = None if relation is None else distinct_count(relation, key.column)
        if distinct is None:
            return "no_statistics"
        matching /= max(distinct, 1.0)
    return "low_selectivity" if matching > fraction else None


def one_index_per_table(findings: Sequence[Finding]) -> tuple[Finding, ...]:
    """Keep the best index finding of each table, and every other finding (spec 10.4)."""

    def rank(finding: Finding) -> tuple[bool, float, str]:
        after = finding.verdict.est_cost_after
        if finding.verdict.status == "verified" and after is not None:
            return (False, after, finding.suggestion.rule_name)
        return (True, -finding.suggestion.confidence, finding.suggestion.rule_name)

    best: dict[tuple[str, str], Finding] = {}
    for finding in findings:
        index = finding.suggestion.index
        if index is not None:
            table = (index.schema_name, index.table)
            if table not in best or rank(finding) < rank(best[table]):
                best[table] = finding
    kept = {id(finding) for finding in best.values()}
    return tuple(f for f in findings if f.suggestion.index is None or id(f) in kept)
