"""The framework-free core (spec 08 section 4.2).

Imports only the standard library, ``sqlglot`` and ``pydantic``: no FastAPI,
Starlette, SQLAlchemy, httpx, asyncpg, psycopg or pydantic-settings.
"""

from __future__ import annotations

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
    QueryDetail,
    QueryRow,
    SampleOut,
    SuggestionOut,
    SuggestionV1,
    VerdictV1,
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
    "FunctionFacts",
    "IndexCandidate",
    "IndexKey",
    "OrderKey",
    "ParsedQuery",
    "PlanNode",
    "PlanParseError",
    "Predicate",
    "QueryDetail",
    "QueryRow",
    "RelationFacts",
    "Rule",
    "RuleContext",
    "RuleFailure",
    "RuleResult",
    "RuleSettings",
    "SampleOut",
    "StatementKind",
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
    "check_create_index",
    "default_rules",
    "fingerprint",
    "index_name",
    "parse_plan",
    "quote_ident",
    "render_create_index",
    "render_hypothetical_index",
    "run_rules",
    "scrub_expression",
    "scrub_plan",
]
