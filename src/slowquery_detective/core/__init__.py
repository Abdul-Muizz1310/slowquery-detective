"""The framework-free core (spec 08 section 4.2).

Imports only the standard library, ``sqlglot`` and ``pydantic``: no FastAPI,
Starlette, SQLAlchemy, httpx, asyncpg, psycopg or pydantic-settings.
"""

from __future__ import annotations

from slowquery_detective.core.bundle import bundle_value
from slowquery_detective.core.catalog import (
    CatalogFacts,
    ColumnFacts,
    ExistingIndex,
    FunctionFacts,
    RelationFacts,
)
from slowquery_detective.core.ddl import (
    DdlCheckError,
    IndexCandidate,
    IndexKey,
    check_create_index,
    index_name,
    quote_ident,
    render_create_index,
    render_hypothetical_index,
)
from slowquery_detective.core.entry import BROWSER_API, replay_json, versions_json
from slowquery_detective.core.fingerprint import (
    FINGERPRINT_SCHEME,
    Fingerprint,
    FingerprintPath,
    fingerprint,
)
from slowquery_detective.core.plan import PlanNode, PlanParseError, parse_plan
from slowquery_detective.core.query import ColumnRef, OrderKey, ParsedQuery, Predicate, TableRef
from slowquery_detective.core.rules import default_rules, run_rules
from slowquery_detective.core.rules.base import (
    Rule,
    RuleContext,
    RuleFailure,
    RuleResult,
    RuleSettings,
    Suggestion,
    SuggestionKind,
    SuggestionSource,
)
from slowquery_detective.core.schemas import (
    ExplainPlanOut,
    FingerprintV1,
    PlanV1,
    QueryDetail,
    QueryDetailV1,
    QueryListV1,
    QueryRow,
    QueryRowV1,
    RequestStatementV1,
    RequestTotalsV1,
    RequestViewV1,
    SampleOut,
    SampleV1,
    StatusV1,
    SuggestionOut,
    SuggestionV1,
    VerdictV1,
    core_json_schema,
    fingerprint_v1,
    json_schema,
)
from slowquery_detective.core.scrub import scrub_expression, scrub_plan
from slowquery_detective.core.sqltext import StatementKind
from slowquery_detective.core.verdict import (
    Finding,
    Verdict,
    VerificationReason,
    VerificationStatus,
)

__all__ = [
    "BROWSER_API",
    "FINGERPRINT_SCHEME",
    "CatalogFacts",
    "ColumnFacts",
    "ColumnRef",
    "DdlCheckError",
    "ExistingIndex",
    "ExplainPlanOut",
    "Finding",
    "Fingerprint",
    "FingerprintPath",
    "FingerprintV1",
    "FunctionFacts",
    "IndexCandidate",
    "IndexKey",
    "OrderKey",
    "ParsedQuery",
    "PlanNode",
    "PlanParseError",
    "PlanV1",
    "Predicate",
    "QueryDetail",
    "QueryDetailV1",
    "QueryListV1",
    "QueryRow",
    "QueryRowV1",
    "RelationFacts",
    "RequestStatementV1",
    "RequestTotalsV1",
    "RequestViewV1",
    "Rule",
    "RuleContext",
    "RuleFailure",
    "RuleResult",
    "RuleSettings",
    "SampleOut",
    "SampleV1",
    "StatementKind",
    "StatusV1",
    "Suggestion",
    "SuggestionKind",
    "SuggestionOut",
    "SuggestionSource",
    "SuggestionV1",
    "TableRef",
    "Verdict",
    "VerdictV1",
    "VerificationReason",
    "VerificationStatus",
    "bundle_value",
    "check_create_index",
    "core_json_schema",
    "default_rules",
    "fingerprint",
    "fingerprint_v1",
    "index_name",
    "json_schema",
    "parse_plan",
    "quote_ident",
    "render_create_index",
    "render_hypothetical_index",
    "replay_json",
    "run_rules",
    "scrub_expression",
    "scrub_plan",
    "versions_json",
]
