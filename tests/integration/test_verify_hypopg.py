"""Spec 08 section 10 on real Postgres: suggestions checked against hypothetical indexes.

Cases HY-01 to HY-05, HY-07 to HY-09, HY-11 to HY-13, HY-16 and HY-19.
"""

from __future__ import annotations

import json
from collections.abc import AsyncIterator, Sequence
from datetime import UTC, datetime
from typing import Any

import asyncpg
import pytest
from sqlalchemy import event, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, create_async_engine

from slowquery_detective import verify as verify_module
from slowquery_detective.catalog_lookup import CatalogLookup
from slowquery_detective.core.catalog import CatalogFacts
from slowquery_detective.core.ddl import IndexCandidate, render_create_index
from slowquery_detective.core.fingerprint import fingerprint
from slowquery_detective.core.plan import parse_plan
from slowquery_detective.core.rules import default_rules, run_rules
from slowquery_detective.core.rules.base import (
    Rule,
    RuleContext,
    RuleResult,
    RuleSettings,
    Suggestion,
)
from slowquery_detective.core.verdict import Finding, VerifySettings
from slowquery_detective.explain import ExplainJob, ExplainOptions, ExplainWorker
from slowquery_detective.store import InMemoryStoreWriter
from slowquery_detective.verify import verify_suggestions
from tests.lab_candidates import LAB_1, LAB_5
from tests.rule_contexts import candidate

pytestmark = pytest.mark.integration

LAB_1_SQL = "SELECT id, email, created_at FROM lab.customers WHERE email = $1"
LAB_5_SQL = "SELECT id FROM lab.customers WHERE lower(email) = $1"
LAB_6_SQL = "SELECT id, total_cents FROM lab.orders WHERE status = $1"
EMAIL = "c4242@lab.test"
NOW = datetime(2026, 12, 28, tzinfo=UTC)


def asyncpg_url(dsn: str) -> str:
    return dsn.replace("postgresql://", "postgresql+asyncpg://")


@pytest.fixture()
async def engine(lab_dsn: str) -> AsyncIterator[AsyncEngine]:
    """One connection, so every statement runs on the same backend."""
    made = create_async_engine(asyncpg_url(lab_dsn), pool_size=1, max_overflow=0)
    yield made
    await made.dispose()


class Proposes:
    """A rule that always proposes these keys."""

    def __init__(
        self, which: IndexCandidate, name: str = "custom", confidence: float = 0.5
    ) -> None:
        self.name = name
        self.suggestion = Suggestion(
            kind="index",
            rule_name=name,
            source="rules",
            rationale="a test rule",
            confidence=confidence,
            index=which,
        )

    def apply(self, ctx: RuleContext) -> Suggestion | None:
        return self.suggestion


class Bench:
    """A worker whose findings the test can read."""

    def __init__(
        self,
        host: AsyncEngine,
        rules: Sequence[Rule] | None = None,
        *,
        explainer: Any = None,
        options: ExplainOptions | None = None,
        **verify: Any,
    ) -> None:
        self.findings: list[Finding] = []
        self.worker = ExplainWorker(
            host,
            InMemoryStoreWriter(),
            default_rules() if rules is None else rules,
            explainer,
            options=options,
            verify_settings=VerifySettings(**verify),
        )
        real = self.worker._store_findings

        async def _spy(fingerprint_id: str, findings: Sequence[Finding]) -> None:
            self.findings.extend(findings)
            await real(fingerprint_id, findings)

        self.worker._store_findings = _spy  # type: ignore[method-assign]

    async def run(self, sql: str, *parameters: object) -> list[Finding]:
        self.findings.clear()
        job = ExplainJob(
            fingerprint=fingerprint(sql),
            statement=sql,
            parameters=parameters,
            observed_ms=500.0,
            enqueued_at=0.0,
        )
        assert self.worker.submit(job)
        await self.worker.process_pending()
        assert self.worker.outcomes["ok"] >= 1
        return list(self.findings)

    async def hypothetical_indexes(self) -> int:
        """How many the worker's one backend still holds."""
        engine = self.worker.explain_engine
        assert engine is not None
        async with engine.connect() as conn:
            count: int = (
                await conn.execute(text("SELECT count(*) FROM hypopg_list_indexes"))
            ).scalar_one()
        return count


async def root_cost(engine: AsyncEngine, sql: str, *parameters: object) -> float:
    async with engine.connect() as conn:
        result = await conn.exec_driver_sql("EXPLAIN (FORMAT JSON, VERBOSE) " + sql, parameters)
        return parse_plan(result.scalar_one()).total_cost


async def test_HY_01_HY_13_a_selective_index_is_verified(engine: AsyncEngine) -> None:
    bench = Bench(engine)
    [found] = await bench.run(LAB_1_SQL, EMAIL)
    verdict = found.verdict
    assert (found.suggestion.index, verdict.status, verdict.reason) == (LAB_1, "verified", None)
    assert verdict.est_cost_before == await root_cost(engine, LAB_1_SQL, EMAIL)
    assert verdict.est_cost_after is not None
    assert verdict.est_cost_after <= 0.5 * verdict.est_cost_before
    # The hypothetical plan's root cost, asked for by hand on another backend.
    async with engine.connect() as conn:
        await conn.exec_driver_sql(
            "SELECT * FROM hypopg_create_index('CREATE INDEX ON lab.customers USING btree (email)')"
        )
        result = await conn.exec_driver_sql("EXPLAIN (FORMAT JSON) " + LAB_1_SQL, (EMAIL,))
        assert parse_plan(result.scalar_one()).total_cost == verdict.est_cost_after
        await conn.exec_driver_sql("SELECT hypopg_reset()")
    await bench.worker.close()


async def test_HY_02_without_the_extension_nothing_is_verified(plain_dsn: str) -> None:
    host = create_async_engine(asyncpg_url(plain_dsn))
    bench = Bench(host)
    [found] = await bench.run(LAB_1_SQL, EMAIL)
    assert (found.verdict.status, found.verdict.reason) == ("unverified", "extension_missing")
    assert (found.verdict.est_cost_before, found.verdict.est_cost_after) == (None, None)
    assert bench.worker.verifier.hypopg == "missing"
    conn = await asyncpg.connect(plain_dsn)
    try:
        await conn.execute(render_create_index(LAB_1))  # the advice is still good DDL
        await conn.execute('DROP INDEX lab."ix_customers_email"')
    finally:
        await conn.close()
    await bench.worker.close()
    await host.dispose()


async def test_HY_03_an_index_the_planner_ignores(engine: AsyncEngine) -> None:
    bench = Bench(engine, [Proposes(candidate("customers", "created_at", schema="lab"))])
    [found] = await bench.run(LAB_1_SQL, EMAIL)
    assert found.verdict.reason == "planner_did_not_use_index"
    assert found.verdict.est_cost_before == found.verdict.est_cost_after
    await bench.worker.close()


async def test_HY_04_a_margin_the_index_does_not_reach(engine: AsyncEngine) -> None:
    bench = Bench(engine, min_cost_reduction=0.999)
    [found] = await bench.run(LAB_1_SQL, EMAIL)
    before, after = found.verdict.est_cost_before, found.verdict.est_cost_after
    assert before is not None
    assert after is not None
    reached = (before - after) / before
    assert 0.95 < reached < 1
    assert found.verdict.reason == ("cost_reduction_below_margin" if reached < 0.999 else None)
    await bench.worker.close()


async def test_HY_05_a_low_cardinality_column_is_refused(engine: AsyncEngine) -> None:
    bench = Bench(engine)
    [found] = await bench.run(LAB_6_SQL, "cancelled")
    verdict = found.verdict
    assert (verdict.status, verdict.reason) == ("unverified", "low_selectivity")
    assert verdict.est_cost_before is not None
    assert verdict.est_cost_after is not None
    assert "partial index" in found.suggestion.rationale
    await bench.worker.close()


async def test_HY_07_verification_runs_in_the_jobs_envelope(
    engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    bench = Bench(engine, options=ExplainOptions(statement_timeout_ms=1_234, lock_timeout_ms=321))
    seen: list[tuple[str, ...]] = []
    real = bench.worker.verifier._probe

    async def _probe(conn: AsyncConnection, *args: Any) -> Any:
        row = await conn.execute(
            text(
                "SELECT current_setting('transaction_read_only'), "
                "current_setting('statement_timeout'), current_setting('lock_timeout')"
            )
        )
        seen.append(tuple(row.one()))
        return await real(conn, *args)

    monkeypatch.setattr(bench.worker.verifier, "_probe", _probe)
    await bench.run(LAB_1_SQL, EMAIL)
    assert seen == [("on", "1234ms", "321ms")]
    await bench.worker.close()


async def test_HY_08_no_hypothetical_index_outlives_its_job(
    engine: AsyncEngine, lab: asyncpg.Connection
) -> None:
    bench = Bench(engine)
    [found] = await bench.run(LAB_1_SQL, EMAIL)
    assert found.verdict.status == "verified"
    assert await bench.hypothetical_indexes() == 0
    await bench.worker.close()

    # The planner folds an immutable call on constants, so this function runs at plan time. It
    # stalls only once a hypothetical index exists: the baseline plans, the second EXPLAIN hangs.
    await lab.execute(
        "CREATE FUNCTION public.stall_later(v text) RETURNS text LANGUAGE plpgsql IMMUTABLE AS "
        "$$ BEGIN IF EXISTS (SELECT 1 FROM hypopg_list_indexes) THEN PERFORM pg_sleep(5); END IF; "
        "RETURN v; END $$"
    )
    try:
        stalled = Bench(
            engine,
            [Proposes(LAB_1)],
            options=ExplainOptions(statement_timeout_ms=300),
        )
        sql = "SELECT id FROM lab.customers WHERE email = public.stall_later('x')"
        [failed] = await stalled.run(sql)
        assert failed.verdict.reason == "verification_failed"
        assert await stalled.hypothetical_indexes() == 0
        await stalled.worker.close()
    finally:
        await lab.execute("DROP FUNCTION public.stall_later(text)")


def transaction_log(engine: AsyncEngine) -> list[str]:
    log: list[str] = []
    sync = engine.sync_engine
    event.listen(sync, "begin", lambda _: log.append("BEGIN"))
    event.listen(sync, "commit", lambda _: log.append("COMMIT"))
    event.listen(sync, "rollback", lambda _: log.append("ROLLBACK"))
    event.listen(
        sync,
        "before_cursor_execute",
        lambda conn, cursor, statement, *_: log.append(statement),
    )
    return log


def assert_one_transaction(log: list[str]) -> None:
    assert (log.count("BEGIN"), log.count("ROLLBACK"), log.count("COMMIT")) == (1, 1, 0)
    hypopg = [k for k, line in enumerate(log) if "hypopg_" in line]
    assert len(hypopg) >= 4  # reset, create, drop, reset
    assert log.index("BEGIN") < hypopg[0]
    assert hypopg[-1] < log.index("ROLLBACK")


async def test_HY_09_one_job_is_one_transaction(engine: AsyncEngine) -> None:
    bench = Bench(engine)
    await bench.worker.open()
    private = bench.worker.explain_engine
    assert private is not None
    log = transaction_log(private)
    await bench.run(LAB_1_SQL, EMAIL)
    assert_one_transaction(log)
    await bench.worker.close()


async def test_HY_11_one_failing_candidate_does_not_stop_the_next(engine: AsyncEngine) -> None:
    broken = Proposes(candidate("customers", "no_such_column", schema="lab"), "broken", 0.9)
    good = Proposes(LAB_1, "good", 0.8)
    other = Proposes(candidate("orders", "customer_id", schema="lab"), "other", 0.7)
    bench = Bench(engine, [broken, good, other])
    found = {f.suggestion.rule_name: f.verdict for f in await bench.run(LAB_1_SQL, EMAIL)}
    # Per table one finding survives: the verified one on customers, and the one on orders.
    assert found["good"].status == "verified"
    assert found["other"].reason == "no_statistics"  # the statement never reads orders
    alone = Bench(engine, [broken])
    [failed] = await alone.run(LAB_1_SQL, EMAIL)
    assert (failed.verdict.reason, failed.verdict.est_cost_before) == ("verification_failed", None)
    await bench.worker.close()
    await alone.worker.close()


ON_BOTH = (
    "SELECT o.id FROM lab.customers c JOIN lab.orders o ON o.customer_id = c.id WHERE c.email = $1"
)
ORDERS = candidate("orders", "customer_id", schema="lab")


async def test_HY_11_a_failed_candidate_leaves_no_index_behind(
    engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A savepoint's rollback keeps the hypothetical index: the next plan must not use it."""
    alone = Bench(engine, [Proposes(ORDERS)])
    [expected] = await alone.run(ON_BOTH, EMAIL)
    await alone.worker.close()

    calls = 0
    real = verify_module.explain

    async def _explain(conn: AsyncConnection, statement: str, parameters: Any) -> object:
        nonlocal calls
        calls += 1
        if calls == 1:  # the first candidate's EXPLAIN; the baseline goes through the worker
            await conn.exec_driver_sql("SELECT 1 / 0")
        return await real(conn, statement, parameters)

    monkeypatch.setattr(verify_module, "explain", _explain)
    both = Bench(engine, [Proposes(LAB_1, "first", 0.9), Proposes(ORDERS, "second", 0.8)])
    found = {f.suggestion.rule_name: f.verdict for f in await both.run(ON_BOTH, EMAIL)}
    assert found["first"].reason == "verification_failed"
    assert found["second"] == expected.verdict
    await both.worker.close()


async def test_HY_11_a_lost_connection_is_no_verdict(
    engine: AsyncEngine, lab: asyncpg.Connection, monkeypatch: pytest.MonkeyPatch
) -> None:
    result, catalog = await advice(engine, LAB_1_SQL, EMAIL)
    real = verify_module.explain
    calls = 0

    async def _explain(conn: AsyncConnection, statement: str, parameters: Any) -> object:
        nonlocal calls
        calls += 1
        if calls == 2:  # after the baseline
            pid = (await conn.execute(text("SELECT pg_backend_pid()"))).scalar_one()
            await lab.fetchval("SELECT pg_terminate_backend($1)", pid)
        return await real(conn, statement, parameters)

    monkeypatch.setattr(verify_module, "explain", _explain)
    with pytest.raises(DBAPIError):
        await verify_suggestions(
            engine,
            sql=LAB_1_SQL,
            parameters=(EMAIL,),
            suggestions=result.suggestions,
            catalog=catalog,
            origin="plan",
            confirmed_at=NOW,
        )


async def test_HY_19_an_autocommit_engine_gets_the_envelope_too(
    lab_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    host = create_async_engine(asyncpg_url(lab_dsn), isolation_level="AUTOCOMMIT")
    seen: list[tuple[str, ...]] = []
    real = verify_module.explain

    async def _explain(conn: AsyncConnection, statement: str, parameters: Any) -> object:
        row = await conn.execute(
            text(
                "SELECT current_setting('transaction_read_only'), "
                "current_setting('statement_timeout'), current_setting('lock_timeout')"
            )
        )
        seen.append(tuple(row.one()))
        return await real(conn, statement, parameters)

    result, catalog = await advice(host, LAB_1_SQL, EMAIL)
    monkeypatch.setattr(verify_module, "explain", _explain)
    [found] = await verify_suggestions(
        host,
        sql=LAB_1_SQL,
        parameters=(EMAIL,),
        suggestions=result.suggestions,
        catalog=catalog,
        origin="plan",
        confirmed_at=NOW,
    )
    assert found.verification.status == "verified"
    assert seen == [("on", "2s", "500ms")] * 2
    async with host.connect() as conn:  # the engine's own setting is back
        assert (
            await conn.execute(text("SELECT current_setting('transaction_read_only')"))
        ).scalar_one() == "off"
    await host.dispose()


async def test_HY_12_a_models_index_passes_the_same_check(engine: AsyncEngine) -> None:
    def model(which: IndexCandidate) -> Any:
        async def explainer(*_: Any, **__: Any) -> Suggestion:
            return Proposes(which, "llm_fallback").suggestion.model_copy(update={"source": "llm"})

        return explainer

    good = Bench(engine, [], explainer=model(LAB_1))
    [found] = await good.run(LAB_1_SQL, EMAIL)
    assert (found.suggestion.source, found.verdict.status) == ("llm", "verified")
    bad = Bench(engine, [], explainer=model(candidate("orders", "status", schema="lab")))
    [refused] = await bad.run(LAB_6_SQL, "cancelled")
    assert refused.verdict.reason == "low_selectivity"
    await good.worker.close()
    await bad.worker.close()


async def test_HY_16_an_expression_index_is_verified(engine: AsyncEngine) -> None:
    bench = Bench(engine)
    [found] = await bench.run(LAB_5_SQL, EMAIL)
    assert (found.suggestion.index, found.verdict.status) == (LAB_5, "verified")
    await bench.worker.close()


async def advice(
    engine: AsyncEngine, sql: str, *parameters: object, cost_factor: float = 1.0
) -> tuple[RuleResult, CatalogFacts]:
    """Run the rules on a recorded plan, its costs multiplied by ``cost_factor``."""
    async with engine.connect() as conn:
        result = await conn.exec_driver_sql("EXPLAIN (FORMAT JSON, VERBOSE) " + sql, parameters)
        raw = json.loads(json.dumps(result.scalar_one()))
        raw[0]["Plan"]["Total Cost"] *= cost_factor
        plan, fp = parse_plan(raw), fingerprint(sql)
        catalog = await CatalogLookup().facts(conn, plan, fp.query)
    ctx = RuleContext(
        fingerprint_id=fp.id,
        canonical_sql=fp.canonical_sql,
        kind=fp.kind,
        query=fp.query,
        plan=plan,
        catalog=catalog,
        request_calls=None,
        settings=RuleSettings(),
    )
    return run_rules(ctx), catalog


@pytest.mark.parametrize("cost_factor", [1.0, 7.0], ids=["recorded-plan", "edited-plan"])
async def test_HY_19_verify_suggestions_equals_the_worker(
    engine: AsyncEngine, cost_factor: float
) -> None:
    bench = Bench(engine)
    stored = await bench.run(LAB_1_SQL, EMAIL)
    await bench.worker.close()
    result, catalog = await advice(engine, LAB_1_SQL, EMAIL, cost_factor=cost_factor)
    log = transaction_log(engine)
    found = await verify_suggestions(
        engine,
        sql=LAB_1_SQL,
        parameters=(EMAIL,),
        suggestions=result.suggestions,
        catalog=catalog,
        origin="plan",
        confirmed_at=NOW,
    )
    assert_one_transaction(log)
    assert [(s.rule_name, s.sql) for s in found] == [
        (f.suggestion.rule_name, f.suggestion.sql) for f in stored
    ]
    assert [s.verification.model_dump() for s in found] == [f.verdict.model_dump() for f in stored]
    for suggestion in found:
        assert suggestion.origin == "plan"
        assert suggestion.first_seen == suggestion.last_confirmed_at == NOW
        # The baseline is its own EXPLAIN, whatever plan the rules read.
        assert suggestion.verification.est_cost_before == await root_cost(engine, LAB_1_SQL, EMAIL)
