"""The framework-free core (spec 08 section 4.2).

Imports only the standard library, ``sqlglot`` and ``pydantic``: no FastAPI,
Starlette, SQLAlchemy, httpx, asyncpg, psycopg or pydantic-settings.
"""

from __future__ import annotations

from slowquery_detective.core.fingerprint import fingerprint
from slowquery_detective.core.rules.base import (
    Rule,
    Suggestion,
    SuggestionKind,
    SuggestionSource,
    run_rules,
)
from slowquery_detective.core.schemas import (
    ExplainPlanOut,
    QueryDetail,
    QueryRow,
    SampleOut,
    SuggestionOut,
)
from slowquery_detective.core.scrub import scrub_expression, scrub_plan

__all__ = [
    "ExplainPlanOut",
    "QueryDetail",
    "QueryRow",
    "Rule",
    "SampleOut",
    "Suggestion",
    "SuggestionKind",
    "SuggestionOut",
    "SuggestionSource",
    "fingerprint",
    "run_rules",
    "scrub_expression",
    "scrub_plan",
]
