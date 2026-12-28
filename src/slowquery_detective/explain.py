"""Background EXPLAIN worker (spec 08, section 11).

Drains an in-process asyncio queue of slow statements. For each one it runs
``EXPLAIN (FORMAT JSON, VERBOSE)`` **with the statement's real, driver-level
parameters**, feeds the plan to the rules engine and, on a miss, the LLM
explainer, and persists the plan and suggestions. The statement itself is
never executed.

The worker owns a private engine with one connection, so it never borrows from
the host's pool, and the hooks never see it. One job is one read-only
transaction with server-side timeouts, bounded on the client too, that always
rolls back.

Because a plan made with real parameters prints their values, everything that
leaves the worker (the stored plan and the plan sent to an LLM) is scrubbed by
:func:`~slowquery_detective.core.scrub.scrub_plan`. A driver error is logged by
class and SQLSTATE only: its message can quote a parameter.

Internal: not part of the public API.
"""

from __future__ import annotations

import asyncio
import json
import logging
import threading
import time
from collections import OrderedDict
from collections.abc import AsyncIterator, Callable, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any, Final, Literal, Protocol, get_args

import sqlglot
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, create_async_engine
from sqlalchemy.pool import AsyncAdaptedQueuePool
from sqlglot import exp

from slowquery_detective.catalog_lookup import CatalogLookup
from slowquery_detective.core.catalog import CatalogFacts
from slowquery_detective.core.ddl import read_create_index
from slowquery_detective.core.fingerprint import Fingerprint, is_explainable, quiet_parse
from slowquery_detective.core.plan import PlanNode
from slowquery_detective.core.rules import run_rules
from slowquery_detective.core.rules.base import (
    Rule,
    RuleContext,
    RuleResult,
    RuleSettings,
    Suggestion,
    merge_suggestions,
)
from slowquery_detective.core.schemas import SuggestionV1
from slowquery_detective.core.scrub import scrub_plan
from slowquery_detective.core.verdict import Finding, Verdict, VerifySettings
from slowquery_detective.logs import RateLimitedLog
from slowquery_detective.pg_store import connect_args_for
from slowquery_detective.settings import SlowquerySettings
from slowquery_detective.store import StoreWriter
from slowquery_detective.store_url import normalise_store_url
from slowquery_detective.tagging import spawn_untagged
from slowquery_detective.verify import Verifier, explain, read_only, read_plan

__all__: list[str] = []

_LOG = logging.getLogger("slowquery_detective.explain")

SUMMARY_INTERVAL_S: Final = 300.0

ExplainState = Literal["enabled", "disabled_setting", "disabled_not_postgres"]
ExplainOutcome = Literal[
    "ok",
    "refused_not_explainable",
    "client_timeout",
    "statement_timeout",
    "lock_timeout",
    "permission_denied",
    "undefined_object",
    "connect_failed",
    "other",
]
OUTCOMES: Final[tuple[ExplainOutcome, ...]] = get_args(ExplainOutcome)

_SQLSTATE_OUTCOMES: Final[dict[str, ExplainOutcome]] = {
    "57014": "statement_timeout",
    "55P03": "lock_timeout",
    "42501": "permission_denied",
    "42P01": "undefined_object",
    "42883": "undefined_object",
    "42704": "undefined_object",
}

# Fingerprints that cool down at once. One more ends the oldest cooldown early.
MAX_COOLDOWNS: Final = 10_000

# Statement kinds that mutate data if they reach the server. A plain EXPLAIN does
# not execute its target; the worker still never sends any of these to it,
# including data-modifying CTEs like ``WITH x AS (INSERT ...) SELECT ...``.
_WRITE_EXPRESSIONS: tuple[type[exp.Expression], ...] = (
    exp.Insert,
    exp.Update,
    exp.Delete,
    exp.Merge,
)

# Top-level statement types that are provably read-only. Anything else
# (DDL, ``exp.Command`` for DO/CALL/VACUUM/raw statements, etc.) is denied.
_READ_EXPRESSIONS: tuple[type[exp.Expression], ...] = (
    exp.Select,
    exp.Union,
    exp.Intersect,
    exp.Except,
    exp.Subquery,
    exp.Values,
)


def is_read_only_sql(canonical_sql: str, dialect: str = "postgres") -> bool:
    """Return ``True`` only if ``canonical_sql`` is a provably read-only query.

    Default-deny: any statement we cannot parse into a pure read (SELECT /
    VALUES / set-operation of SELECTs, including read-only CTEs) is rejected.
    Defense in depth: jobs exist only for explainable statements, and the job's
    transaction is read-only.
    """
    try:
        with quiet_parse():
            tree = sqlglot.parse_one(canonical_sql, dialect=dialect)
    except Exception:
        return False
    if tree is None:
        return False
    # A data-modifying node anywhere in the tree disqualifies the statement,
    # even when it is nested inside a CTE that resolves to a SELECT.
    for write_type in _WRITE_EXPRESSIONS:
        if tree.find(write_type) is not None:
            return False
    return isinstance(tree, _READ_EXPRESSIONS)


@dataclass(frozen=True, slots=True)
class ExplainJob:
    """A slow statement to explain. ``parameters`` never leave the worker."""

    fingerprint: Fingerprint
    statement: str
    parameters: Any
    observed_ms: float
    enqueued_at: float


class Model(Protocol):
    """Asked for advice when no rule has an index for a statement (spec 08, section 17)."""

    @property
    def calls_this_hour(self) -> int: ...

    @property
    def calls_per_hour(self) -> int: ...

    async def suggest(
        self, fp: Fingerprint, plan: dict[str, Any], catalog: CatalogFacts
    ) -> Suggestion | None: ...


class Cooldowns:
    """Keys that rest for one fixed time. Bounded: a key too many ends the oldest rest early."""

    def __init__(self, length_s: float, limit: int, *, now: Callable[[], float]) -> None:
        self._length_s = length_s
        self._limit = limit
        self._now = now
        # One length for all, so the order of insertion is the order of expiry.
        self._until: OrderedDict[str, float] = OrderedDict()

    def __len__(self) -> int:
        return len(self._until)

    def active(self, key: str) -> bool:
        until = self._until.get(key)
        return until is not None and self._now() < until

    def start(self, key: str) -> None:
        now = self._now()
        self._until[key] = now + self._length_s
        self._until.move_to_end(key)
        while self._until:
            soonest = next(iter(self._until))
            if self._until[soonest] > now and len(self._until) <= self._limit:
                return
            del self._until[soonest]

    def clear(self) -> None:
        self._until.clear()


@dataclass(frozen=True, slots=True)
class ExplainOptions:
    """The ``SLOWQUERY_EXPLAIN_*`` settings of the worker (spec 08, section 5)."""

    enabled: bool = True
    url: str | None = field(default=None, repr=False)  # None: the host engine's URL
    statement_timeout_ms: int = 2_000
    lock_timeout_ms: int = 500
    job_timeout_s: float = 10.0
    cooldown_s: float = 60.0
    queue_size: int = 256

    @classmethod
    def of(cls, settings: SlowquerySettings) -> ExplainOptions:
        url = settings.explain_url
        return cls(
            enabled=settings.explain_enabled,
            url=None if url is None else url.get_secret_value(),
            statement_timeout_ms=settings.explain_statement_timeout_ms,
            lock_timeout_ms=settings.explain_lock_timeout_ms,
            job_timeout_s=settings.explain_job_timeout_s,
            cooldown_s=settings.explain_cooldown_s,
            queue_size=settings.explain_queue_size,
        )


@dataclass(frozen=True, slots=True)
class _Explained:
    """What one job's transaction found."""

    plan: PlanNode
    stored_plan: dict[str, Any]  # scrubbed
    catalog: CatalogFacts
    findings: tuple[Finding, ...]


class _JobError(Exception):
    """A job that ended without a plan. Holds the class and SQLSTATE of the cause, no message."""

    def __init__(self, outcome: ExplainOutcome, error: str, sqlstate: str | None) -> None:
        super().__init__(outcome)
        self.outcome: ExplainOutcome = outcome
        self.error = error
        self.sqlstate = sqlstate


def _failure(exc: Exception, *, connected: bool) -> _JobError:
    """Classify what stopped a job (spec 11.3)."""
    cause: BaseException = exc
    if isinstance(exc, DBAPIError) and exc.orig is not None:
        cause = exc.orig.__cause__ or exc.orig  # SQLAlchemy wraps asyncpg's error once more
    sqlstate = getattr(cause, "sqlstate", None)
    outcome: ExplainOutcome
    if not connected:
        outcome = "connect_failed"
    elif isinstance(exc, TimeoutError):
        outcome = "client_timeout"
    else:
        outcome = _SQLSTATE_OUTCOMES.get(sqlstate or "", "other")
    return _JobError(outcome, type(cause).__name__, sqlstate)


# One connection, never the host's pool.
_POOL_SIZE: Final = 1
_POOL_TIMEOUT_S: Final = 2
_POOL_RECYCLE_S: Final = 300


def _engine_for_url(url: str) -> AsyncEngine:
    """The worker's engine on an ``explain_url`` of its own."""
    return create_async_engine(
        url,
        pool_size=_POOL_SIZE,
        max_overflow=0,
        pool_timeout=_POOL_TIMEOUT_S,
        pool_pre_ping=True,
        pool_recycle=_POOL_RECYCLE_S,
        hide_parameters=True,  # a host that logs SQLAlchemy's statements must not log ours (H4)
        connect_args=connect_args_for(url),
    )


def _engine_like(host: AsyncEngine) -> AsyncEngine:
    """The worker's engine on the host's database, connecting exactly as the host does.

    The URL alone would lose what the host passes in ``connect_args`` (a TLS
    context) or sets in a ``do_connect`` hook (a rotating password). The pool's
    creator holds both; it opens a new connection and never takes one from the
    host's pool.
    """
    pool = AsyncAdaptedQueuePool(
        host.sync_engine.pool._creator,
        pool_size=_POOL_SIZE,
        max_overflow=0,
        timeout=_POOL_TIMEOUT_S,
        recycle=_POOL_RECYCLE_S,
        pre_ping=True,
    )
    return create_async_engine(host.url, pool=pool, hide_parameters=True)


def _private_engine(host: AsyncEngine, url: str | None) -> AsyncEngine:
    return _engine_like(host) if url is None else _engine_for_url(url)


def _explain_url(options: ExplainOptions) -> str | None:
    if options.url is None:
        return None
    try:
        return normalise_store_url(options.url)
    except ValueError as exc:  # its message never holds the URL
        raise ValueError(str(exc).replace("store_url", "explain_url")) from None


def _utcnow() -> datetime:
    return datetime.now(UTC)


def _read_both(raw: object) -> tuple[PlanNode, dict[str, Any]]:
    """The typed plan the rules read, and the scrubbed JSON object the store keeps."""
    plan = read_plan(raw)
    top = json.loads(raw) if isinstance(raw, str) else raw
    if isinstance(top, list):
        top = top[0]
    assert isinstance(top, dict)  # read_plan() accepted it
    return plan, scrub_plan(top)


class ExplainWorker:
    """Background asyncio task that runs EXPLAIN and feeds the rules/LLM pipe."""

    def __init__(
        self,
        host: AsyncEngine,
        store: StoreWriter,
        rules: Sequence[Rule],
        model: Model | None,
        *,
        service: str,
        options: ExplainOptions | None = None,
        rule_settings: RuleSettings | None = None,
        verify_settings: VerifySettings | None = None,
        catalog: CatalogLookup | None = None,
        engine_factory: Callable[[AsyncEngine, str | None], AsyncEngine] = _private_engine,
        now: Callable[[], float] = time.monotonic,
        wall_clock: Callable[[], datetime] = _utcnow,
    ) -> None:
        self._options = options or ExplainOptions()
        self._state: ExplainState = "enabled"
        self._url: str | None = None
        if not self._options.enabled:
            self._state = "disabled_setting"
        elif host.dialect.name != "postgresql":
            self._state = "disabled_not_postgres"
        else:
            self._url = _explain_url(self._options)
        self._host = host
        self._engine_factory = engine_factory
        self._engine: AsyncEngine | None = None
        self._store = store
        self._service = service
        self._rules = tuple(rules)
        self.rule_failures = 0
        self._rule_settings = rule_settings or RuleSettings()
        self._catalog = catalog or CatalogLookup(now=now)
        self.verifier = Verifier(verify_settings or VerifySettings(), now=now)
        self.model = model
        self._now = now
        self._wall_clock = wall_clock

        self._queue: asyncio.Queue[ExplainJob] = asyncio.Queue(maxsize=self._options.queue_size)
        self._drain_lock = asyncio.Lock()  # one caller at a time runs jobs without a worker
        # Fingerprints in the queue or on their way to it, so never more than the queue holds.
        self._queued: set[str] = set()
        self._queued_lock = threading.Lock()  # hooks of a sync engine run on any thread
        self._task: asyncio.Task[None] | None = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self._cooldowns = Cooldowns(self._options.cooldown_s, MAX_COOLDOWNS, now=now)
        # Jobs dropped because the queue was full; logged at WARNING.
        self._dropped_jobs = 0
        self._processed_jobs = 0
        self._outcomes: dict[ExplainOutcome, int] = dict.fromkeys(OUTCOMES, 0)
        self._settled = False  # the running job has its outcome
        self._logged_failures: set[ExplainOutcome] = set()
        self._log = RateLimitedLog(_LOG, now=now)
        self._summary_at = now()
        self._summarized_jobs = 0

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    @property
    def state(self) -> ExplainState:
        return self._state

    @property
    def enabled(self) -> bool:
        return self._state == "enabled"

    @property
    def explain_engine(self) -> AsyncEngine | None:
        """The private engine; ``None`` while the worker is stopped or disabled."""
        return self._engine

    @property
    def outcomes(self) -> dict[ExplainOutcome, int]:
        """How many statements ended in each outcome since the process started."""
        return dict(self._outcomes)

    @property
    def rule_names(self) -> tuple[str, ...]:
        return tuple(rule.name for rule in self._rules)

    def refuse(self) -> None:
        """Count a slow statement the runtime declined: a write, a locking read, or no syntax tree."""
        self._outcomes["refused_not_explainable"] += 1

    async def open(self) -> None:
        """Create the private engine. It connects on the first job."""
        if self._engine is None and self.enabled:
            self._engine = self._engine_factory(self._host, self._url)

    async def close(self) -> None:
        engine, self._engine = self._engine, None
        if engine is not None:
            await engine.dispose()

    async def start(self) -> None:
        if not self.enabled or (self._task is not None and not self._task.done()):
            return
        loop = asyncio.get_running_loop()
        if self._loop is not None and self._loop is not loop:
            # A new event loop (a host test suite re-entering its TestClient):
            # an asyncio.Queue stays bound to the loop it first waited on, so
            # start over with a fresh one. Jobs queued on the old loop are dropped.
            self._dropped_jobs += self._queue.qsize()
            self._queue = asyncio.Queue(maxsize=self._queue.maxsize)
            self._drain_lock = asyncio.Lock()
            self._queued.clear()
        self._loop = loop
        await self.open()
        # An empty context: nothing the worker runs is attributed to a request,
        # even when the worker is first started from inside one.
        self._task = spawn_untagged(self._work(), name="ExplainWorker")

    async def stop(self) -> None:
        task, self._task = self._task, None
        if task is not None and not task.done():
            task.cancel()
            try:
                await asyncio.wait_for(task, timeout=5.0)
            except (TimeoutError, asyncio.CancelledError):
                pass
            except Exception:
                _LOG.debug("slowquery_detective.worker.stop_error", exc_info=True)
        self._summarize()
        await self.close()

    def accepts(self, fingerprint_id: str) -> bool:
        """False while the fingerprint is queued or cooling down, and always when disabled."""
        if not self.enabled or fingerprint_id in self._queued:
            return False
        return not self._cooldowns.active(fingerprint_id)

    def submit(self, job: ExplainJob) -> bool:
        """Queue ``job`` without blocking; safe to call from any thread."""
        fid = job.fingerprint.id
        with self._queued_lock:
            if not self.accepts(fid):
                return False
            full = len(self._queued) >= self._queue.maxsize
            if full:
                self._dropped_jobs += 1
            else:
                self._queued.add(fid)
        if full:
            self._log.warning(
                "slowquery_detective.worker.queue_full", extra={"dropped_total": self._dropped_jobs}
            )
            return False
        loop = self._loop
        if loop is None or loop.is_closed() or _running_on(loop):
            self._queue.put_nowait(job)
        else:
            loop.call_soon_threadsafe(self._queue.put_nowait, job)
        return True

    @property
    def queued(self) -> int:
        return self._queue.qsize()

    @property
    def cooling_down(self) -> int:
        """Fingerprints currently held in the cooldown map."""
        return len(self._cooldowns)

    @property
    def processed_jobs(self) -> int:
        """Total jobs taken off the queue and handled (explained or refused)."""
        return self._processed_jobs

    @property
    def dropped_jobs(self) -> int:
        """Total jobs dropped due to a full queue (backpressure counter)."""
        return self._dropped_jobs

    async def drain(self) -> None:
        """Return when every job submitted so far has ended, whoever runs it.

        A worker that stops meanwhile ends the wait: what is left in its queue is never run.
        """
        worker = self._task
        if worker is None or worker.done():
            async with self._drain_lock:  # another caller may have the last job in hand
                await self.process_pending()
            return
        joined = asyncio.ensure_future(self._queue.join())
        try:
            await asyncio.wait({joined, worker}, return_when=asyncio.FIRST_COMPLETED)
        finally:
            joined.cancel()

    async def process_pending(self, limit: int | None = None) -> int:
        """Process up to ``limit`` queued jobs now; return how many were processed."""
        await self.open()
        processed = 0
        while limit is None or processed < limit:
            try:
                job = self._queue.get_nowait()
            except asyncio.QueueEmpty:
                break
            await self._run(job)
            processed += 1
        return processed

    # ------------------------------------------------------------------
    # Internals
    # ------------------------------------------------------------------

    async def _work(self) -> None:
        while True:
            try:
                job = await asyncio.wait_for(self._queue.get(), timeout=self._until_summary())
            except TimeoutError:
                self._summarize_if_due()
                continue
            await self._run(job)

    async def _run(self, job: ExplainJob) -> None:
        queue = self._queue  # start() on another event loop makes a new one
        self._queued.discard(job.fingerprint.id)
        self._settled = False
        try:
            await self._process_one(job)
        except asyncio.CancelledError:  # stop() during the job: it still has one outcome
            if not self._settled:
                self._settle("other")
            raise
        except Exception:
            self._log.error("slowquery_detective.worker.process_error", exc_info=True)
        finally:
            self._processed_jobs += 1
            queue.task_done()
        self._summarize_if_due()

    def _settle(self, outcome: ExplainOutcome) -> None:
        """Count the outcome of the job that is running."""
        self._outcomes[outcome] += 1
        self._settled = True

    def _count_failure(self, failure: _JobError) -> None:
        self._settle(failure.outcome)
        if failure.outcome in self._logged_failures:
            return
        self._logged_failures.add(failure.outcome)
        _LOG.info(
            "slowquery_detective.explain.failure",
            extra={
                "outcome": failure.outcome,
                "error": failure.error,
                "sqlstate": failure.sqlstate,
            },
        )

    def _until_summary(self) -> float:
        """Seconds to wait for a job before the next summary is due."""
        if self._processed_jobs == self._summarized_jobs:
            return SUMMARY_INTERVAL_S  # nothing to report yet
        return max(0.0, self._summary_at + SUMMARY_INTERVAL_S - self._now())

    def _summarize_if_due(self) -> None:
        if self._now() - self._summary_at >= SUMMARY_INTERVAL_S:
            self._summarize()

    def _summarize(self) -> None:
        """Log the outcome counters when a job ran since the last summary."""
        self._summary_at = self._now()
        if self._processed_jobs == self._summarized_jobs:
            return
        self._summarized_jobs = self._processed_jobs
        counts = {name: count for name, count in self._outcomes.items() if count}
        _LOG.info("slowquery_detective.explain.summary", extra={"outcomes": counts})

    async def _process_one(self, job: ExplainJob) -> None:
        fp = job.fingerprint
        if self._cooldowns.active(fp.id):
            return
        # Defense in depth: the runtime submits only explainable statements.
        if not is_explainable(fp) or not is_read_only_sql(fp.canonical_sql):
            self._settle("refused_not_explainable")
            self._cooldowns.start(fp.id)
            return
        try:
            result = await self._explain(job)
        except _JobError as failure:
            self._count_failure(failure)
            self._cooldowns.start(fp.id)
            return
        self._settle("ok")

        findings = result.findings
        if self.model is not None and not any(f.suggestion.index for f in findings):
            findings += await self._model_findings(self.model, job, result)

        self._cooldowns.start(fp.id)
        confirmed_at = self._wall_clock()
        try:
            await self._store.upsert_plan(
                self._service, fp.id, result.stored_plan, result.plan.total_cost, confirmed_at
            )
        except Exception:
            self._log.error("slowquery_detective.worker.store_upsert_plan_error", exc_info=True)

        try:
            # Also when nothing was found: advice of an earlier plan must not stay.
            await self._store.replace_plan_suggestions(self._service, fp.id, findings, confirmed_at)
        except Exception:
            self._log.error(
                "slowquery_detective.worker.store_insert_suggestions_error", exc_info=True
            )

    async def _model_findings(
        self, model: Model, job: ExplainJob, result: _Explained
    ) -> tuple[Finding, ...]:
        """A model's advice: what the store still holds of it, else a new answer.

        The statement's plan findings are replaced after every EXPLAIN, and a model
        may be asked once an hour, so a stored answer is checked again and kept.
        Runs outside any transaction, but for the check itself.
        """
        fp = job.fingerprint
        try:
            if await self._store.has_suggestions(self._service, fp.id):
                detail = await self._store.get_query(self._service, fp.id)
                stored = () if detail is None else detail.query.suggestions
                advice = [_as_suggestion(s) for s in stored if s.source == "llm"]
            else:
                new = await model.suggest(fp, result.stored_plan, result.catalog)
                advice = [] if new is None else [new]
        except Exception as exc:
            self._model_failed(exc)
            return ()
        advice = merge_suggestions(advice, result.catalog)
        if not any(s.index for s in advice):
            return tuple(Finding(s, Verdict(status="not_applicable")) for s in advice)
        try:
            async with self._transaction() as conn:
                await self.verifier.prepare(conn)
                raw = await self._plan(conn, job)
                baseline = await asyncio.to_thread(read_plan, raw)
                return await self.verifier.verify(
                    conn,
                    job.statement,
                    job.parameters,
                    baseline,
                    advice,
                    fp.query,
                    result.catalog,
                )
        except Exception as exc:
            self._model_failed(exc)
            failed = Verdict(status="unverified", reason="verification_failed")
            return tuple(Finding(s, failed) for s in advice)

    def _model_failed(self, exc: Exception) -> None:
        # The class only: a driver message can quote a parameter.
        self._log.error(
            "slowquery_detective.worker.model_error", extra={"error": type(exc).__name__}
        )

    @asynccontextmanager
    async def _transaction(self) -> AsyncIterator[AsyncConnection]:
        """A connection of the private engine inside the job's envelope (spec 11.2).

        Raises :class:`_JobError` for every way the transaction can end early.
        """
        engine = self._engine
        assert engine is not None
        options = self._options
        connected = False
        try:
            async with asyncio.timeout(options.job_timeout_s), engine.connect() as conn:
                connected = True
                async with read_only(
                    conn,
                    statement_timeout_ms=options.statement_timeout_ms,
                    lock_timeout_ms=options.lock_timeout_ms,
                ):
                    yield conn
        except Exception as exc:
            raise _failure(exc, connected=connected) from None

    async def _explain(self, job: ExplainJob) -> _Explained:
        """Run the job's transaction: plan, look up the catalog, run the rules, verify."""
        fp = job.fingerprint
        async with self._transaction() as conn:
            await self.verifier.prepare(conn)
            raw = await self._plan(conn, job)
            # Parsing, scrubbing and the rules run off the event loop (H3).
            plan, stored = await asyncio.to_thread(_read_both, raw)
            catalog = await self._catalog.facts(conn, plan, fp.query)
            suggestions = await asyncio.to_thread(self._advise, fp, plan, catalog)
            findings = await self.verifier.verify(
                conn, job.statement, job.parameters, plan, suggestions, fp.query, catalog
            )
        return _Explained(plan, stored, catalog, findings)

    async def _plan(self, conn: AsyncConnection, job: ExplainJob) -> object:
        """The baseline EXPLAIN. ``conn`` is inside the job's transaction."""
        return await explain(conn, job.statement, job.parameters)

    def _advise(
        self, fp: Fingerprint, plan: PlanNode, facts: CatalogFacts
    ) -> tuple[Suggestion, ...]:
        """Run the rules. Pure CPU work, called in a thread."""
        result = run_rules(
            RuleContext(
                fingerprint_id=fp.id,
                canonical_sql=fp.canonical_sql,
                kind=fp.kind,
                query=fp.query,
                plan=plan,
                catalog=facts,
                request_calls=None,
                settings=self._rule_settings,
            ),
            self._rules,
        )
        self.rule_failures += log_rule_failures(self._log, result)
        return result.suggestions


def _as_suggestion(stored: SuggestionV1) -> Suggestion:
    """A stored finding as the suggestion it was. Its SQL is this library's own text."""
    return Suggestion(
        kind=stored.kind,
        rule_name=stored.rule_name,
        source=stored.source,
        rationale=stored.rationale,
        confidence=stored.confidence,
        index=None if stored.sql is None else read_create_index(stored.sql, default_schema=""),
    )


def log_rule_failures(log: RateLimitedLog, result: RuleResult) -> int:
    """Log each failure, at most once a minute per rule; return how many there were."""
    for failure in result.failures:
        log.warning(
            "slowquery_detective.rules.failure",
            key=failure.rule_name,
            extra={"rule_name": failure.rule_name, "error": failure.error},
        )
    return len(result.failures)


def _running_on(loop: asyncio.AbstractEventLoop) -> bool:
    try:
        return asyncio.get_running_loop() is loop
    except RuntimeError:
        return False
