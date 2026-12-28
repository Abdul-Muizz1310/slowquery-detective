"""Response models for the read routes — spec 07 cases 24-25 (interface I-2).

``QueryRow`` carries exactly the fields interface I-2 pins; ``extra="forbid"``
keeps it that way. ``fingerprint`` is the canonical (literal-free) SQL.
"""

from __future__ import annotations

from datetime import datetime
from typing import Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, JsonValue

from slowquery_detective.core.rules.base import SuggestionKind, SuggestionSource
from slowquery_detective.core.verdict import Finding, VerificationReason, VerificationStatus

SuggestionOrigin = Literal["plan", "traffic"]

_FROZEN = ConfigDict(extra="forbid", frozen=True)


class SuggestionOut(BaseModel):
    model_config = _FROZEN

    kind: SuggestionKind
    source: SuggestionSource
    sql: str | None
    rationale: str
    applied_at: datetime | None


class QueryRow(BaseModel):
    model_config = _FROZEN

    id: str
    fingerprint: str
    first_seen: datetime
    last_seen: datetime
    call_count: int
    total_ms: float
    p50_ms: float | None
    p95_ms: float | None
    p99_ms: float | None
    max_ms: float
    suggestions: list[SuggestionOut]


class ExplainPlanOut(BaseModel):
    model_config = _FROZEN

    plan_json: dict[str, JsonValue]
    cost: float | None
    captured_at: datetime


class SampleOut(BaseModel):
    model_config = _FROZEN

    duration_ms: float
    request_id: str | None
    sampled_at: datetime


class QueryDetail(BaseModel):
    model_config = _FROZEN

    fingerprint: QueryRow
    canonical_sql: str
    explain_plan: ExplainPlanOut | None
    suggestions: list[SuggestionOut]
    recent_samples: list[SampleOut]


# --------------------------------------------------------------------------
# The v1 shapes (spec 08, section 15.2)
# --------------------------------------------------------------------------


class VerdictV1(BaseModel):
    model_config = _FROZEN

    status: VerificationStatus
    reason: VerificationReason | None
    est_cost_before: float | None
    est_cost_after: float | None


class SuggestionV1(BaseModel):
    model_config = _FROZEN

    rule_name: str
    source: SuggestionSource
    origin: SuggestionOrigin
    kind: SuggestionKind
    sql: str | None
    rationale: str
    confidence: float
    verification: VerdictV1
    first_seen: AwareDatetime
    last_confirmed_at: AwareDatetime


def suggestion_v1(
    finding: Finding,
    *,
    origin: SuggestionOrigin,
    first_seen: datetime,
    last_confirmed_at: datetime,
) -> SuggestionV1:
    """The served form of a finding."""
    suggestion = finding.suggestion
    return SuggestionV1(
        rule_name=suggestion.rule_name,
        source=suggestion.source,
        origin=origin,
        kind=suggestion.kind,
        sql=suggestion.sql,
        rationale=suggestion.rationale,
        confidence=suggestion.confidence,
        verification=VerdictV1(**finding.verdict.model_dump()),
        first_seen=first_seen,
        last_confirmed_at=last_confirmed_at,
    )
