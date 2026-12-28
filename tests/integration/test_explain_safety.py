"""Spec 08 section 11 on real Postgres: the EXPLAIN envelope. EX-01 to EX-05, EX-08, EX-09, EX-16, PV-12, PV-15."""

from __future__ import annotations

import asyncio
import json
import logging
import time
from collections.abc import AsyncIterator
from typing import Any

import asyncpg
import pytest
import respx
from pydantic import SecretStr
from sqlalchemy import event, text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, create_async_engine

from slowquery_detective.buffer import RingBuffer
from slowquery_detective.core.fingerprint import fingerprint
from slowquery_detective.explain import ExplainJob, ExplainOptions, ExplainWorker
from slowquery_detective.hooks import attach, detach
from slowquery_detective.llm_explainer import LlmConfig
from slowquery_detective.llm_explainer import explain as llm_explain
from slowquery_detective.store import InMemoryStoreWriter

pytestmark = pytest.mark.integration

SECRET = "sk-live-zq7e3f"
BY_EMAIL = "SELECT id, email FROM lab.customers WHERE email = $1"


def job(sql: str, *parameters: object) -> ExplainJob:
    return ExplainJob(
        fingerprint=fingerprint(sql),
        statement=sql,
        parameters=parameters,
        observed_ms=500.0,
        enqueued_at=0.0,
    )


class PlanStore(InMemoryStoreWriter):
    def __init__(self) -> None:
        super().__init__()
        self.plans: dict[str, Any] = {}

    async def upsert_plan(
        self,
        service: str,
        fingerprint_id: str,
        plan_json: Any,
        est_total_cost: float | None,
        captured_at: Any,
    ) -> None:
        self.plans[fingerprint_id] = plan_json
        await super().upsert_plan(service, fingerprint_id, plan_json, est_total_cost, captured_at)


@pytest.fixture()
async def host(lab_dsn: str) -> AsyncIterator[AsyncEngine]:
    engine = create_async_engine(lab_dsn.replace("postgresql://", "postgresql+asyncpg://"))
    yield engine
    await engine.dispose()


class Harness:
    """A worker on the lab database, run job by job."""

    def __init__(self, host: AsyncEngine, **options: Any) -> None:
        self.store = PlanStore()
        self.worker = ExplainWorker(
            host, self.store, [], None, service="svc", options=ExplainOptions(**options)
        )

    async def explain(self, sql: str, *parameters: object) -> Any:
        """Run one job; return its stored plan, or ``None``."""
        assert self.worker.submit(job(sql, *parameters))
        await self.worker.process_pending()
        return self.store.plans.get(fingerprint(sql).id)

    def outcomes(self) -> dict[str, int]:
        return {name: count for name, count in self.worker.outcomes.items() if count}


def in_the_envelope(monkeypatch: pytest.MonkeyPatch, worker: ExplainWorker, probe: Any) -> None:
    """Run ``probe(connection)`` inside the job's transaction, just before its EXPLAIN."""
    real = worker._plan

    async def _plan(conn: AsyncConnection, *args: Any) -> Any:
        await probe(conn)
        return await real(conn, *args)

    monkeypatch.setattr(worker, "_plan", _plan)


async def test_EX_01_the_host_pool_is_never_used(
    host: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    h = Harness(host)
    await h.worker.open()
    seen: list[int] = []

    async def probe(_: AsyncConnection) -> None:
        seen.append(host.pool.checkedout())  # type: ignore[attr-defined]

    in_the_envelope(monkeypatch, h.worker, probe)
    assert await h.explain(BY_EMAIL, "a") is not None
    assert seen == [0]
    engine = h.worker.explain_engine
    assert engine is not None
    assert engine is not host
    assert (engine.pool.size(), engine.pool._max_overflow) == (1, 0)  # type: ignore[attr-defined]
    await h.worker.close()


async def test_EX_02_the_envelope_is_read_only_and_time_boxed(
    host: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    h = Harness(host, statement_timeout_ms=1_234, lock_timeout_ms=321)
    seen: dict[str, str] = {}

    async def probe(conn: AsyncConnection) -> None:
        for name in ("transaction_read_only", "statement_timeout", "lock_timeout"):
            row = await conn.execute(text("SELECT current_setting(:name)"), {"name": name})
            seen[name] = row.scalar_one()

    in_the_envelope(monkeypatch, h.worker, probe)
    assert await h.explain(BY_EMAIL, "a") is not None
    assert seen == {
        "transaction_read_only": "on",
        "statement_timeout": "1234ms",
        "lock_timeout": "321ms",
    }
    # The settings are transaction-local, so a pooled server connection keeps none of them.
    engine = h.worker.explain_engine
    assert engine is not None
    async with engine.connect() as conn:
        row = await conn.execute(text("SELECT current_setting('lock_timeout')"))
        assert row.scalar_one() == "0"
    await h.worker.close()


async def test_EX_03_the_plan_is_verbose(host: AsyncEngine) -> None:
    h = Harness(host)
    plan = await h.explain(BY_EMAIL, "a")
    assert plan["Plan"]["Schema"] == "lab"
    assert plan["Plan"]["Output"] == ["id", "email"]
    assert h.outcomes() == {"ok": 1}
    await h.worker.close()


async def test_EX_04_a_held_lock_ends_the_job_at_the_lock_timeout(
    host: AsyncEngine, lab: asyncpg.Connection
) -> None:
    h = Harness(host)
    await h.worker.open()
    await h.explain("SELECT id FROM lab.orders WHERE id = $1", 1)  # connects, so it is not timed
    lock = lab.transaction()
    await lock.start()
    try:
        await lab.execute("LOCK TABLE lab.customers IN ACCESS EXCLUSIVE MODE")
        assert h.worker.submit(job(BY_EMAIL, "a"))
        start = time.perf_counter()
        running = asyncio.create_task(h.worker.process_pending())
        await asyncio.sleep(0.05)
        async with host.connect() as conn:  # a host query on another table
            before = time.perf_counter()
            await conn.execute(text("SELECT count(*) FROM lab.orders WHERE id < 10"))
            assert time.perf_counter() - before < 0.4
        await running
        assert time.perf_counter() - start < 0.7
    finally:
        await lock.rollback()
    assert h.outcomes() == {"ok": 1, "lock_timeout": 1}
    assert not h.worker.accepts(fingerprint(BY_EMAIL).id)  # cooling down
    await h.worker.close()


@pytest.fixture()
async def slow_planner(lab: asyncpg.Connection) -> AsyncIterator[str]:
    """A function the planner runs: an immutable call on constants is folded at plan time."""
    await lab.execute(
        "CREATE FUNCTION public.stall(seconds float8) RETURNS int LANGUAGE plpgsql IMMUTABLE AS "
        "$$ BEGIN PERFORM pg_sleep(seconds); RETURN 1; END $$"
    )
    yield "SELECT id FROM lab.orders WHERE id = public.stall(3)"
    await lab.execute("DROP FUNCTION public.stall(float8)")


async def test_EX_05_a_stalled_job_is_dropped_and_the_next_one_runs(
    host: AsyncEngine, slow_planner: str
) -> None:
    h = Harness(host, job_timeout_s=0.5, statement_timeout_ms=30_000)
    start = time.perf_counter()
    assert await h.explain(slow_planner) is None
    assert time.perf_counter() - start < 1.5
    assert h.outcomes() == {"client_timeout": 1}
    assert await h.explain(BY_EMAIL, "a") is not None
    assert h.outcomes() == {"client_timeout": 1, "ok": 1}
    await h.worker.close()


async def test_EX_05_the_server_stops_a_slow_statement_first(
    host: AsyncEngine, slow_planner: str
) -> None:
    h = Harness(host, statement_timeout_ms=100)
    assert await h.explain(slow_planner) is None
    assert h.outcomes() == {"statement_timeout": 1}
    await h.worker.close()


async def test_EX_06_postgres_failures_have_their_outcome(
    host: AsyncEngine, lab: asyncpg.Connection, lab_dsn: str
) -> None:
    h = Harness(host)
    await h.explain("SELECT a FROM lab.no_such_table WHERE a = $1", 1)
    await h.explain("SELECT no_such_function(id) FROM lab.orders")
    assert h.outcomes() == {"undefined_object": 2}
    await h.worker.close()

    await lab.execute("CREATE ROLE sq_blind LOGIN PASSWORD 'zqblind'")
    try:
        other = Harness(host, url=lab_dsn.replace("//test:test@", "//sq_blind:zqblind@"))
        await other.explain(BY_EMAIL, "a")
        assert other.outcomes() == {"permission_denied": 1}
        await other.worker.close()
    finally:
        await lab.execute("DROP ROLE sq_blind")

    gone = Harness(host, url="postgresql://u:zqpass@127.0.0.1:1/none")
    await gone.explain(BY_EMAIL, "a")
    assert gone.outcomes() == {"connect_failed": 1}
    await gone.worker.close()


async def test_EX_08_explain_runs_on_its_own_url(
    host: AsyncEngine, lab: asyncpg.Connection
) -> None:
    await lab.execute("CREATE DATABASE sq_other")
    url = host.url.set(database="sq_other")
    other = create_async_engine(url)
    try:
        async with other.begin() as conn:
            await conn.execute(text("CREATE TABLE only_there (id int)"))
        h = Harness(host, url=url.render_as_string(hide_password=False))
        plan = await h.explain("SELECT id FROM only_there WHERE id = $1", 1)
        assert plan["Plan"]["Relation Name"] == "only_there"
        await h.worker.close()
    finally:
        await other.dispose()
        await lab.execute("DROP DATABASE sq_other WITH (FORCE)")


async def test_EX_09_the_hooks_never_see_the_explain_engine(host: AsyncEngine) -> None:
    seen: list[str] = []
    attach(host, RingBuffer(), on_record=lambda obs: seen.append(obs.statement))
    try:
        h = Harness(host)
        assert await h.explain(BY_EMAIL, "a") is not None
        await h.worker.close()
        assert seen == []
        async with host.connect() as conn:
            await conn.execute(text("SELECT 1"))
        assert seen == ["SELECT 1"]  # the hooks do record the host
    finally:
        detach(host)


async def test_EX_16_a_volatile_function_does_not_run(
    host: AsyncEngine, lab: asyncpg.Connection
) -> None:
    await lab.execute("CREATE SEQUENCE lab.ticks")
    try:
        h = Harness(host)
        plan = await h.explain("SELECT nextval('lab.ticks') FROM lab.orders WHERE id = $1", 1)
        assert plan is not None
        assert await lab.fetchval("SELECT is_called FROM lab.ticks") is False
        await h.worker.close()
    finally:
        await lab.execute("DROP SEQUENCE lab.ticks")


async def test_a_job_is_one_transaction_that_rolls_back(host: AsyncEngine) -> None:
    h = Harness(host)
    await h.worker.open()
    engine = h.worker.explain_engine
    assert engine is not None
    log: list[str] = []
    event.listen(engine.sync_engine, "begin", lambda _: log.append("begin"))
    event.listen(engine.sync_engine, "rollback", lambda _: log.append("rollback"))
    event.listen(engine.sync_engine, "commit", lambda _: log.append("commit"))
    event.listen(
        engine.sync_engine,
        "before_cursor_execute",
        lambda conn, cursor, statement, *_: log.append(statement.split("(")[0].strip()),
    )
    assert await h.explain(BY_EMAIL, "a") is not None
    assert log[:2] == ["begin", "SET TRANSACTION READ ONLY"]
    assert log[-1] == "rollback"
    assert (log.count("begin"), log.count("rollback"), log.count("commit")) == (1, 1, 0)
    await h.worker.close()


class Capture(logging.Handler):
    def __init__(self) -> None:
        super().__init__(logging.DEBUG)
        self.text = ""

    def emit(self, record: logging.LogRecord) -> None:
        fields = {k: str(v) for k, v in vars(record).items()}
        self.text += self.format(record) + json.dumps(fields) + "\n"


@pytest.fixture()
def library_log() -> Any:
    """Every record of the library, at DEBUG, with its extra fields."""
    handler, logger = Capture(), logging.getLogger("slowquery_detective")
    level = logger.level
    logger.setLevel(logging.DEBUG)
    logger.addHandler(handler)
    yield handler
    logger.removeHandler(handler)
    logger.setLevel(level)


async def test_PV_12_a_secret_parameter_reaches_no_store_log_or_model(
    host: AsyncEngine, library_log: Capture
) -> None:
    config = LlmConfig(enabled=True, api_key=SecretStr("key"))
    store = PlanStore()

    async def explainer(canonical: str, plan: Any, *, fingerprint_id: str) -> Any:
        return await llm_explain(canonical, plan, config=config, fingerprint_id=fingerprint_id)

    worker = ExplainWorker(host, store, [], explainer, service="svc")
    sql = "SELECT id, email || $2::text FROM lab.customers WHERE email = $1 AND country <> $3"
    with respx.mock(assert_all_called=False) as mocked:
        route = mocked.route(host="openrouter.ai").respond(500)
        assert worker.submit(job(sql, SECRET, SECRET + "b", SECRET + "c"))
        await worker.process_pending()
        bodies = [call.request.content.decode() for call in route.calls]
    await worker.close()
    stored = json.dumps(store.plans)
    assert "customers" in stored
    assert '"Filter"' in stored
    assert bodies  # the model was asked
    for where in (stored, library_log.text, *bodies):
        assert "zq7e3f" not in where


async def test_PV_15_a_driver_message_is_never_logged(
    host: AsyncEngine, library_log: Capture
) -> None:
    h = Harness(host)
    # Postgres quotes the value: invalid input syntax for type integer: "sk-live-..."
    assert await h.explain("SELECT id FROM lab.orders WHERE id = ($1::text)::int", SECRET) is None
    assert h.outcomes() == {"other": 1}
    await h.worker.close()
    assert "22P02" in library_log.text  # the SQLSTATE is there
    assert "zq7e3f" not in library_log.text
    assert "invalid input syntax" not in library_log.text
