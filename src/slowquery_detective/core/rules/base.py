"""The rule API and its engine (spec 08, section 8.4). Pure.

A rule reads a :class:`RuleContext` and returns a :class:`Suggestion` or
``None``. :func:`run_rules` calls every rule, so one that raises never hides
the others, then merges the index candidates.

Internal: not part of the public API.
"""

from __future__ import annotations

import re
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Annotated, Final, Literal, Protocol

from pydantic import BaseModel, ConfigDict, Field, model_validator

from slowquery_detective.core.catalog import CatalogFacts, RelationFacts
from slowquery_detective.core.ddl import IndexCandidate, IndexKey, render_create_index
from slowquery_detective.core.plan import PlanNode
from slowquery_detective.core.query import ParsedQuery
from slowquery_detective.core.sqltext import StatementKind

__all__: list[str] = []

SuggestionKind = Literal["index", "rewrite", "denormalize", "partition"]
SuggestionSource = Literal["rules", "llm"]
RULE_NAME_PATTERN: Final = r"^[a-z][a-z0-9_]{0,47}$"


class Suggestion(BaseModel):
    """One piece of advice from a rule or the LLM. An index suggestion holds a candidate, never SQL."""

    model_config = ConfigDict(
        extra="forbid", strict=True, frozen=True, json_schema_serialization_defaults_required=True
    )

    kind: SuggestionKind
    rule_name: Annotated[str, Field(pattern=RULE_NAME_PATTERN)]  # "llm_fallback" for the LLM
    source: SuggestionSource
    rationale: Annotated[str, Field(min_length=1, max_length=1_000)]
    confidence: Annotated[float, Field(ge=0.0, le=1.0)]
    index: IndexCandidate | None = None

    @model_validator(mode="after")
    def _index_goes_with_its_kind(self) -> Suggestion:
        if (self.kind == "index") != (self.index is not None):
            raise ValueError('index is required for kind "index" and forbidden otherwise')
        return self

    @property
    def sql(self) -> str | None:
        """The DDL to run, or ``None`` for advice that is no index."""
        return None if self.index is None else render_create_index(self.index)


class RuleSettings(BaseModel):
    """The thresholds of the rules (spec 08, section 5)."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    seq_scan_min_table_rows: Annotated[int, Field(ge=1, le=10**12)] = 1_000
    seq_scan_max_selectivity: Annotated[float, Field(ge=0.000001, le=0.5)] = 0.05
    low_cardinality_fraction: Annotated[float, Field(ge=0.001, le=1.0)] = 0.1
    sort_min_cost: Annotated[float, Field(ge=0.0, le=1e12)] = 1_000.0
    select_star_min_columns: Annotated[int, Field(ge=1, le=1_600)] = 20
    n_plus_one_min_calls: Annotated[int, Field(ge=2, le=10_000)] = 10


@dataclass(frozen=True, slots=True)
class RuleContext:
    """Everything a rule may read about one statement."""

    fingerprint_id: str
    canonical_sql: str
    kind: StatementKind
    query: ParsedQuery | None
    plan: PlanNode | None  # None when traffic rules run, at flush time
    catalog: CatalogFacts  # empty when traffic rules run
    request_calls: int | None  # set only when traffic rules run
    settings: RuleSettings


class Rule(Protocol):
    @property
    def name(self) -> str: ...

    def apply(self, ctx: RuleContext) -> Suggestion | None: ...


@dataclass(frozen=True, slots=True)
class RuleFailure:
    rule_name: str
    error: str  # the exception's class name only


@dataclass(frozen=True, slots=True)
class RuleResult:
    suggestions: tuple[Suggestion, ...]
    failures: tuple[RuleFailure, ...]


Key = tuple[str, str | None]  # (column, function)

# One key of ``pg_get_indexdef``, with each quoted identifier replaced by ``<n>`` first.
_QUOTED_RE = re.compile(r'"((?:[^"]|"")+)"')
_CAST_RE = re.compile(
    r"::(?:<\d+>|[a-z_][a-z0-9_.]*)(?: (?:varying|precision))?(?:\([0-9, ]+\))?"
    r"(?: with(?:out)? time zone)?(?:\[\])*"
)
_REDUNDANT_PARENS_RE = re.compile(r"\((\([^()]*\))\)|(?<![a-z0-9_])\(([^(), ]*)\)")
_KEY_RE = re.compile(
    r"(?:(?P<function>[a-z_][a-z0-9_]*)\()?(?:<(?P<quoted>\d+)>|(?P<plain>[a-z_][a-z0-9_$]*))"
    r"(?P<close>\))?"
)


def _existing_key(definition: str) -> Key | None:
    """Read one key of ``pg_get_indexdef``; ``None`` for an expression no candidate can equal.

    Postgres writes ``lower((email)::text)`` for ``lower(email)`` on a varchar
    column, so casts and redundant parentheses go first. A cast outside a call
    is the index's own: ``(at::date)`` does not serve ``at``.
    """
    quoted: list[str] = []

    def keep(match: re.Match[str]) -> str:
        quoted.append(match[1].replace('""', '"'))
        return f"<{len(quoted) - 1}>"

    text, casts = _CAST_RE.subn("", _QUOTED_RE.sub(keep, definition))
    changed = 1
    while changed:
        text, changed = _REDUNDANT_PARENS_RE.subn(lambda m: m[1] or m[2] or "", text)
    match = _KEY_RE.fullmatch(text)
    if match is None or (match["function"] is None) != (match["close"] is None):
        return None
    if casts and match["function"] is None:
        return None
    column = match["plain"] if match["quoted"] is None else quoted[int(match["quoted"])]
    return column, match["function"]


def _keys(candidate: IndexCandidate) -> tuple[Key, ...]:
    return tuple((key.column, key.function) for key in candidate.keys)


def _is_system_schema(name: str) -> bool:
    """True where Postgres lets nobody create an index: the catalogs and temporary schemas."""
    return name.startswith("pg_") or name == "information_schema"


def _is_covered(candidate: IndexCandidate, catalog: CatalogFacts) -> bool:
    """True when a valid, full btree index already starts with the candidate's keys."""
    relation = catalog.relation(candidate.schema_name, candidate.table)
    wanted = _keys(candidate)
    return relation is not None and any(
        index.valid
        and not index.partial
        and index.method == "btree"
        and tuple(map(_existing_key, index.keys[: len(wanted)])) == wanted
        for index in relation.indexes
    )


def leads_an_index(relation: RelationFacts, column: str) -> bool:
    """True when a valid, full index has ``column`` as its first key, so an equality can use it."""
    return any(
        index.valid
        and not index.partial
        and index.method in ("btree", "hash")
        and bool(index.keys)
        and _existing_key(index.keys[0]) == (column, None)
        for index in relation.indexes
    )


def _is_prefix(short: tuple[IndexKey, ...], long: tuple[IndexKey, ...]) -> bool:
    return len(short) < len(long) and long[: len(short)] == short


def merge_suggestions(suggestions: Sequence[Suggestion], catalog: CatalogFacts) -> list[Suggestion]:
    """Drop index candidates that repeat, start, or are covered by another index."""
    best: dict[IndexCandidate, Suggestion] = {}
    for suggestion in suggestions:
        if suggestion.index is not None:
            kept = best.get(suggestion.index)
            if kept is None or suggestion.confidence > kept.confidence:
                best[suggestion.index] = suggestion

    def survives(suggestion: Suggestion) -> bool:
        index = suggestion.index
        if index is None:
            return True
        return (
            best[index] is suggestion
            and not _is_system_schema(index.schema_name)
            and not _is_covered(index, catalog)
            and not any(
                (other.schema_name, other.table) == (index.schema_name, index.table)
                and _is_prefix(index.keys, other.keys)
                for other in best
            )
        )

    return [s for s in suggestions if survives(s)]


def apply_rules(ctx: RuleContext, rules: Sequence[Rule]) -> RuleResult:
    """Call each rule, then merge, filter and sort what they return."""
    found: list[Suggestion] = []
    failures: list[RuleFailure] = []
    for rule in rules:
        try:
            suggestion: object = rule.apply(ctx)
            if suggestion is not None and not isinstance(suggestion, Suggestion):
                raise TypeError("a rule must return a Suggestion or None")
        except (
            Exception
        ) as exc:  # a rule is third-party code: one that fails must not stop the rest
            failures.append(RuleFailure(rule_name=rule.name, error=type(exc).__name__))
            continue
        if suggestion is not None:
            found.append(suggestion)
    kept = sorted(merge_suggestions(found, ctx.catalog), key=lambda s: (-s.confidence, s.rule_name))
    return RuleResult(suggestions=tuple(kept), failures=tuple(failures))
