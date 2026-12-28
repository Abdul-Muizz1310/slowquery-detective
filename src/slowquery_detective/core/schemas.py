"""The response models: v1 (spec 08, section 15.2) and the exact 0.2 shapes.

``extra="forbid"`` keeps each model at the fields its spec lists. ``fingerprint``
is the canonical, literal-free SQL.

Internal: not part of the public API.
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime
from typing import Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, JsonValue
from pydantic.json_schema import models_json_schema

from slowquery_detective.core.catalog import CatalogFacts
from slowquery_detective.core.fingerprint import FINGERPRINT_SCHEME, Fingerprint
from slowquery_detective.core.rules.base import Suggestion, SuggestionKind, SuggestionSource
from slowquery_detective.core.verdict import Finding, VerificationReason, VerificationStatus

__all__: list[str] = []

SuggestionOrigin = Literal["plan", "traffic"]
QueryKind = Literal["select", "insert", "update", "delete", "merge", "utility", "unknown"]

# A default is always written, so the schema calls the field required.
_FROZEN = ConfigDict(extra="forbid", frozen=True, json_schema_serialization_defaults_required=True)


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


class QueryRowV1(BaseModel):
    model_config = _FROZEN

    id: str
    scheme: Literal[1, 2]
    fingerprint: str  # canonical SQL
    kind: QueryKind  # "unknown" for rows a 0.2 release wrote
    first_seen: AwareDatetime
    last_seen: AwareDatetime
    call_count: int
    total_ms: float
    max_ms: float
    mean_ms: float
    p50_ms: float | None
    p95_ms: float | None
    p99_ms: float | None
    percentiles_window_s: Literal[60] = 60  # the rolling window of the process that last flushed
    has_plan: bool
    suggestions: tuple[SuggestionV1, ...]


class PlanV1(BaseModel):
    model_config = _FROZEN

    plan_json: dict[str, JsonValue]  # scrubbed
    est_total_cost: float | None
    captured_at: AwareDatetime


class SampleV1(BaseModel):
    model_config = _FROZEN

    duration_ms: float
    request_id: str | None
    sampled_at: AwareDatetime


class RequestStatementV1(BaseModel):
    model_config = _FROZEN

    id: str
    scheme: Literal[1, 2]
    fingerprint: str
    kind: QueryKind
    calls: int
    total_ms: float
    max_ms: float
    first_seen: AwareDatetime
    last_seen: AwareDatetime
    n_plus_one: bool
    suggestions: tuple[SuggestionV1, ...]


class RequestTotalsV1(BaseModel):
    model_config = _FROZEN

    fingerprints: int
    calls: int
    total_ms: float


class QueryListV1(BaseModel):
    model_config = _FROZEN

    api_version: Literal["1"] = "1"
    service: str
    items: tuple[QueryRowV1, ...]
    next_cursor: str | None  # None on the last page


class QueryDetailV1(BaseModel):
    model_config = _FROZEN

    api_version: Literal["1"] = "1"
    service: str
    query: QueryRowV1
    plan: PlanV1 | None
    recent_samples: tuple[SampleV1, ...]  # at most 20, newest first


class RequestViewV1(BaseModel):
    model_config = _FROZEN

    api_version: Literal["1"] = "1"
    service: str
    request_id: str
    statements: tuple[RequestStatementV1, ...]  # by first_seen, then id; at most 500
    totals: RequestTotalsV1  # of the whole request, also when the list is cut
    truncated: bool


StoreKind = Literal["memory", "postgres", "custom"]
StoreState = Literal["starting", "ready", "unavailable", "backoff", "schema_too_new", "disabled"]
TrustSource = Literal["hook", "manual", "all"]


class StoreStatusV1(BaseModel):
    model_config = _FROZEN

    kind: StoreKind
    state: StoreState
    schema_version: int | None
    retention_s: int
    last_flush_at: AwareDatetime | None  # the last write that reached the store
    last_sweep_at: AwareDatetime | None


class ExplainStatusV1(BaseModel):
    model_config = _FROZEN

    state: Literal["enabled", "disabled_setting", "disabled_not_postgres", "disabled"]
    hypopg: Literal["available", "missing", "unknown", "disabled"]
    hypopg_version: str | None
    queue_depth: int
    processed: int
    dropped: int
    outcomes: dict[str, int]


class RecorderStatusV1(BaseModel):
    model_config = _FROZEN

    dropped_observations: int
    pending_fingerprints: int


class RequestIdsStatusV1(BaseModel):
    model_config = _FROZEN

    trust: TrustSource
    untrusted_statements: int
    dropped_request_ids: int


class RulesStatusV1(BaseModel):
    model_config = _FROZEN

    names: tuple[str, ...]
    failures: int


class LlmStatusV1(BaseModel):
    model_config = _FROZEN

    state: Literal["disabled", "enabled"]
    calls_this_hour: int
    calls_per_hour: int | None


class ThresholdsV1(BaseModel):
    model_config = _FROZEN

    threshold_ms: int
    n_plus_one_min_calls: int


class StatusV1(BaseModel):
    """The library's health. Counters run from process start."""

    model_config = _FROZEN

    api_version: Literal["1"] = "1"
    library_version: str
    fingerprint_scheme: int
    service: str
    enabled: bool
    store: StoreStatusV1
    explain: ExplainStatusV1
    recorder: RecorderStatusV1
    request_ids: RequestIdsStatusV1
    rules: RulesStatusV1
    llm: LlmStatusV1
    thresholds: ThresholdsV1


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


# --------------------------------------------------------------------------
# From v1 data to the 0.2 shapes (spec 08, section 15.5)
# --------------------------------------------------------------------------


def _legacy_suggestions(suggestions: Sequence[SuggestionV1]) -> list[SuggestionOut]:
    """0.2 clients cannot read a verdict, so advice that failed its check is left out."""
    return [
        SuggestionOut(
            kind=s.kind, source=s.source, sql=s.sql, rationale=s.rationale, applied_at=None
        )
        for s in suggestions
        if s.verification.status != "unverified"
    ]


def legacy_row(row: QueryRowV1) -> QueryRow:
    return QueryRow(
        id=row.id,
        fingerprint=row.fingerprint,
        first_seen=row.first_seen,
        last_seen=row.last_seen,
        call_count=row.call_count,
        total_ms=row.total_ms,
        p50_ms=row.p50_ms,
        p95_ms=row.p95_ms,
        p99_ms=row.p99_ms,
        max_ms=row.max_ms,
        suggestions=_legacy_suggestions(row.suggestions),
    )


def legacy_request_row(statement: RequestStatementV1) -> QueryRow:
    """One statement of a request, with that request's numbers. It has no percentiles."""
    return QueryRow(
        id=statement.id,
        fingerprint=statement.fingerprint,
        first_seen=statement.first_seen,
        last_seen=statement.last_seen,
        call_count=statement.calls,
        total_ms=statement.total_ms,
        p50_ms=None,
        p95_ms=None,
        p99_ms=None,
        max_ms=statement.max_ms,
        suggestions=_legacy_suggestions(statement.suggestions),
    )


def legacy_detail(row: QueryRowV1, plan: PlanV1 | None, samples: Sequence[SampleV1]) -> QueryDetail:
    query = legacy_row(row)
    return QueryDetail(
        fingerprint=query,
        canonical_sql=row.fingerprint,
        explain_plan=None
        if plan is None
        else ExplainPlanOut(
            plan_json=plan.plan_json, cost=plan.est_total_cost, captured_at=plan.captured_at
        ),
        suggestions=query.suggestions,
        recent_samples=[
            SampleOut(duration_ms=s.duration_ms, request_id=s.request_id, sampled_at=s.sampled_at)
            for s in samples
        ],
    )


class FingerprintV1(BaseModel):
    """A fingerprint as the evidence bundle records it."""

    model_config = _FROZEN

    id: str
    scheme: int
    canonical_sql: str


def fingerprint_v1(fp: Fingerprint) -> FingerprintV1:
    return FingerprintV1(id=fp.id, scheme=FINGERPRINT_SCHEME, canonical_sql=fp.canonical_sql)


def _schema_of(title: str, *models: type[BaseModel]) -> dict[str, JsonValue]:
    _, schema = models_json_schema([(model, "serialization") for model in models], title=title)
    return schema


def json_schema() -> dict[str, JsonValue]:
    """The JSON Schema of the v1 bodies, as ``docs/site/reference/http-v1.schema.json`` holds it."""
    return _schema_of(
        "slowquery-detective HTTP v1", QueryListV1, QueryDetailV1, RequestViewV1, StatusV1
    )


def core_json_schema() -> dict[str, JsonValue]:
    """The JSON Schema of the bundle's objects: ``docs/site/reference/core.schema.json``."""
    return _schema_of(
        "slowquery-detective core v1",
        FingerprintV1,
        CatalogFacts,
        Suggestion,
        SuggestionV1,
        VerdictV1,
    )
