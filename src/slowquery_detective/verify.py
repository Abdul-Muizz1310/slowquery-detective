"""Check index suggestions against hypothetical indexes (spec 08, section 10).

HypoPG lets the planner consider an index that does not exist. A suggestion is
``verified`` when the planner uses it and the statement's estimated cost falls
by a stated margin. The steps run inside one read-only transaction, which the
EXPLAIN worker and :func:`verify_suggestions` share.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from collections.abc import AsyncIterator, Callable, Mapping, Sequence
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Any, Final, Literal, get_args

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from slowquery_detective.core.catalog import CatalogFacts
from slowquery_detective.core.ddl import IndexCandidate, render_hypothetical_index
from slowquery_detective.core.fingerprint import fingerprint, is_explainable
from slowquery_detective.core.plan import PlanNode, PlanParseError, parse_plan
from slowquery_detective.core.query import ParsedQuery
from slowquery_detective.core.rules.base import Suggestion
from slowquery_detective.core.rules.compose import walk
from slowquery_detective.core.schemas import SuggestionOrigin, SuggestionV1, suggestion_v1
from slowquery_detective.core.verdict import (
    Finding,
    Probe,
    VerifySettings,
    decide,
    one_index_per_table,
    selectivity_guard,
)
from slowquery_detective.settings import SlowquerySettings, load_settings

__all__ = ["verify_suggestions"]

_LOG = logging.getLogger("slowquery_detective.verify")

EXPLAIN_PREFIX: Final = "EXPLAIN (FORMAT JSON, VERBOSE) "
EXTENSION_CHECK_S: Final = 600.0
_PARTIAL_INDEX_NOTE: Final = (
    " The column has few distinct values; for a rare one, a partial index may suit it."
)

HypoPgState = Literal["available", "missing", "unknown", "disabled"]

# The function form of SET LOCAL: transaction-local, so it holds behind a transaction-mode
# pooler, and it takes bound parameters.
_SET_TIMEOUTS = text(
    "SELECT set_config('statement_timeout', :statement_timeout, true), "
    "set_config('lock_timeout', :lock_timeout, true)"
)
_EXTENSION = text("SELECT extversion FROM pg_catalog.pg_extension WHERE extname = 'hypopg'")
_RESET = text("SELECT hypopg_reset()")
_CREATE = text("SELECT indexrelid, indexname FROM hypopg_create_index(:ddl)")
_DROP = text("SELECT hypopg_drop_index(:indexrelid)")


def driver_parameters(parameters: Any) -> Any:
    """Parameters as one execution: a tuple (positional) or a dict (named).

    A list would be read by ``exec_driver_sql`` as several parameter sets.
    """
    if parameters is None or isinstance(parameters, tuple | dict):
        return parameters
    if isinstance(parameters, Mapping):
        return dict(parameters)
    if isinstance(parameters, Sequence) and not isinstance(parameters, str | bytes):
        return tuple(parameters)
    return None


@asynccontextmanager
async def read_only(
    conn: AsyncConnection, *, statement_timeout_ms: int, lock_timeout_ms: int
) -> AsyncIterator[None]:
    """One read-only, time-boxed transaction on ``conn`` that always rolls back (spec 11.2)."""
    # An AUTOCOMMIT engine would run each statement alone, outside any envelope. The engine's own
    # setting returns with the connection.
    await conn.execution_options(isolation_level="READ COMMITTED")
    try:
        await conn.exec_driver_sql("SET TRANSACTION READ ONLY")
        await conn.execute(
            _SET_TIMEOUTS,
            {
                "statement_timeout": f"{statement_timeout_ms}ms",
                "lock_timeout": f"{lock_timeout_ms}ms",
            },
        )
        yield
        await conn.rollback()
    except asyncio.CancelledError:
        # The server may still be busy with the statement: drop the connection.
        await conn.invalidate()
        raise


async def explain(conn: AsyncConnection, statement: str, parameters: Any) -> object:
    """Ask the planner. The statement itself never runs."""
    result = await conn.exec_driver_sql(EXPLAIN_PREFIX + statement, driver_parameters(parameters))
    return result.scalar_one()


def read_plan(raw: object) -> PlanNode:
    """The typed plan of an EXPLAIN result, whether the driver decoded its JSON or not."""
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except ValueError:
            raise PlanParseError("the plan is not JSON") from None
    return parse_plan(raw)


class Verifier:
    """Runs the HypoPG steps on a connection that is inside :func:`read_only`."""

    def __init__(
        self, settings: VerifySettings, *, now: Callable[[], float] = time.monotonic
    ) -> None:
        self.settings = settings
        self._now = now
        self._checked_at: float | None = None
        self._version: str | None = None

    @property
    def hypopg(self) -> HypoPgState:
        if not self.settings.enabled:
            return "disabled"
        if self._checked_at is None:
            return "unknown"
        return "missing" if self._version is None else "available"

    @property
    def hypopg_version(self) -> str | None:
        return self._version

    async def prepare(self, conn: AsyncConnection) -> None:
        """Before the baseline EXPLAIN: look for the extension, and drop leftover indexes.

        The library never runs ``CREATE EXTENSION``.
        """
        if not self.settings.enabled:
            return
        now = self._now()
        if self._checked_at is None or now - self._checked_at >= EXTENSION_CHECK_S:
            self._version = (await conn.execute(_EXTENSION)).scalar_one_or_none()
            self._checked_at = now
        if self._version is not None:
            await conn.execute(_RESET)

    async def verify(
        self,
        conn: AsyncConnection,
        statement: str,
        parameters: Any,
        baseline: PlanNode,
        suggestions: Sequence[Suggestion],
        query: ParsedQuery | None,
        catalog: CatalogFacts,
    ) -> tuple[Finding, ...]:
        """A verdict on each suggestion, in the order given, one index finding per table."""
        findings: list[Finding] = []
        ranked = sorted(
            (s for s in suggestions if s.index is not None),
            key=lambda s: (-s.confidence, s.rule_name),
        )
        chosen = {id(s) for s in ranked[: self.settings.max_candidates]}
        tried = False
        try:
            for suggestion in suggestions:
                index = suggestion.index
                if not self.settings.enabled:
                    probe = Probe("disabled")
                elif self._version is None:
                    probe = Probe("extension_missing")
                elif index is not None and id(suggestion) not in chosen:
                    probe = Probe("capped")
                elif index is not None:
                    tried = True
                    probe = await self._probe(conn, index, statement, parameters, baseline)
                else:
                    probe = Probe("disabled")  # decide() needs none for advice that is no index
                findings.append(self._finding(suggestion, probe, query, catalog))
        finally:
            if tried:
                await self._clean_up(conn)
        return one_index_per_table(findings)

    async def _probe(
        self,
        conn: AsyncConnection,
        index: IndexCandidate,
        statement: str,
        parameters: Any,
        baseline: PlanNode,
    ) -> Probe:
        """Plan the statement with one hypothetical index, inside a savepoint.

        Raises when the connection is lost: that says nothing about the index.
        """
        try:
            async with conn.begin_nested():
                created = (
                    await conn.execute(_CREATE, {"ddl": render_hypothetical_index(index)})
                ).one()
                raw = await explain(conn, statement, parameters)
                plan = await asyncio.to_thread(read_plan, raw)
                await conn.execute(_DROP, {"indexrelid": created.indexrelid})
        except Exception as exc:
            if conn.invalidated:
                raise
            # The class only: a driver message can quote a parameter.
            _LOG.debug(
                "slowquery_detective.verify.candidate_failed", extra={"error": type(exc).__name__}
            )
            # Rolling back the savepoint keeps the hypothetical index, and the next candidate
            # would be costed with it in place.
            await conn.execute(_RESET)
            return Probe("failed")
        return Probe(
            "planned",
            est_cost_before=baseline.total_cost,
            est_cost_after=plan.total_cost,
            used=any(node.index_name == created.indexname for node, _ in walk(plan)),
        )

    async def _clean_up(self, conn: AsyncConnection) -> None:
        """Drop every hypothetical index, or the connection that may still hold one."""
        try:
            await conn.execute(_RESET)
        except Exception:
            await conn.invalidate()

    def _finding(
        self,
        suggestion: Suggestion,
        probe: Probe,
        query: ParsedQuery | None,
        catalog: CatalogFacts,
    ) -> Finding:
        guard = None
        if suggestion.index is not None:
            guard = selectivity_guard(
                suggestion.index, query, catalog, fraction=self.settings.low_cardinality_fraction
            )
        verdict = decide(suggestion, probe, guard=guard, settings=self.settings)
        # A finding that is checked again has the note of its last check.
        rationale = suggestion.rationale.removesuffix(_PARTIAL_INDEX_NOTE)
        if verdict.reason == "low_selectivity":
            rationale = rationale[: 1_000 - len(_PARTIAL_INDEX_NOTE)] + _PARTIAL_INDEX_NOTE
        if rationale != suggestion.rationale:
            suggestion = suggestion.model_copy(update={"rationale": rationale})
        return Finding(suggestion, verdict)


async def verify_in_new_transaction(
    conn: AsyncConnection,
    verifier: Verifier,
    *,
    statement: str,
    parameters: Any,
    suggestions: Sequence[Suggestion],
    query: ParsedQuery | None,
    catalog: CatalogFacts,
    statement_timeout_ms: int,
    lock_timeout_ms: int,
) -> tuple[Finding, ...]:
    """Verify ``suggestions`` against a baseline EXPLAIN of their own, in one transaction."""
    async with read_only(
        conn, statement_timeout_ms=statement_timeout_ms, lock_timeout_ms=lock_timeout_ms
    ):
        await verifier.prepare(conn)
        raw = await explain(conn, statement, parameters)
        baseline = await asyncio.to_thread(read_plan, raw)
        return await verifier.verify(
            conn, statement, parameters, baseline, suggestions, query, catalog
        )


async def verify_suggestions(
    engine: AsyncEngine,
    *,
    sql: str,
    parameters: Sequence[object],
    suggestions: Sequence[Suggestion],
    catalog: CatalogFacts,
    origin: SuggestionOrigin,
    confirmed_at: datetime,
    settings: SlowquerySettings | None = None,
) -> tuple[SuggestionV1, ...]:
    """Check rule findings in process, as the EXPLAIN worker does (spec 08, section 10.6).

    ``sql`` is a driver statement and ``parameters`` its positional values. The
    baseline is a fresh EXPLAIN on ``engine``, never the plan the rules read.

    Raises:
        TypeError, ValueError: an argument is invalid, or an index suggestion
            comes with a statement EXPLAIN may not see.
        Exception: the database cannot be reached or refuses the baseline EXPLAIN.
    """
    if isinstance(parameters, str | bytes) or not isinstance(parameters, Sequence):
        raise TypeError("parameters must be a sequence of positional values")
    if not isinstance(suggestions, Sequence) or not all(
        isinstance(s, Suggestion) for s in suggestions
    ):
        raise TypeError("suggestions must be a sequence of Suggestion objects")
    if origin not in get_args(SuggestionOrigin):
        raise ValueError("origin must be 'plan' or 'traffic'")
    if not isinstance(confirmed_at, datetime):
        raise TypeError("confirmed_at must be a datetime")
    if confirmed_at.tzinfo is None:
        raise ValueError("confirmed_at must have a time zone")
    fp = fingerprint(sql)
    chosen = load_settings() if settings is None else settings
    verifier = Verifier(chosen.verify_settings())
    if any(s.index is not None for s in suggestions):
        if not is_explainable(fp):
            raise ValueError("an index suggestion needs a statement that EXPLAIN can read")
        async with engine.connect() as conn:
            findings = await verify_in_new_transaction(
                conn,
                verifier,
                statement=sql,
                parameters=tuple(parameters),
                suggestions=suggestions,
                query=fp.query,
                catalog=catalog,
                statement_timeout_ms=chosen.explain_statement_timeout_ms,
                lock_timeout_ms=chosen.explain_lock_timeout_ms,
            )
    else:
        findings = tuple(
            Finding(s, decide(s, Probe("disabled"), guard=None, settings=verifier.settings))
            for s in suggestions
        )
    return tuple(
        suggestion_v1(f, origin=origin, first_seen=confirmed_at, last_confirmed_at=confirmed_at)
        for f in findings
    )
