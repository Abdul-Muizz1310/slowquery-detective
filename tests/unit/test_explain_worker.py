"""Specs 06, 07 and 08 (section 11) — the EXPLAIN worker, unit level.

Spec 06 numbering is kept where a case survived 0.2.0; spec 07 cases 28-33
(real parameters, no re-execution, scrubbing, submit gating, threads) are
marked ``07_``. The real-database versions live in
``tests/integration/test_explain_worker.py`` and ``test_fleet_flow.py``.
"""

from __future__ import annotations

import asyncio
import json
import logging
import re
import ssl
import threading
import time
from collections.abc import Callable
from dataclasses import replace
from datetime import datetime
from pathlib import Path
from types import MappingProxyType
from typing import Any, cast

import asyncpg
import pytest
from fastapi import FastAPI
from sqlalchemy import event
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

import slowquery_detective.explain as explain_module
from slowquery_detective import install
from slowquery_detective.core.fingerprint import fingerprint
from slowquery_detective.core.rules.base import RuleContext, Suggestion
from slowquery_detective.explain import OUTCOMES, ExplainJob, ExplainOptions, ExplainWorker
from slowquery_detective.pg_store import connect_args_for
from slowquery_detective.store import InMemoryStoreWriter
from tests.rule_contexts import candidate

FID = "abcdef0123456789"
CANONICAL = "select * from orders where user_id = ?"
STATEMENT = "SELECT * FROM orders WHERE user_id = $1"
SECRET = "sk-live-0xdeadbeef"

SEQ_PLAN: dict[str, Any] = {
    "Plan": {
        "Node Type": "Seq Scan",
        "Relation Name": "orders",
        "Plan Rows": 50_000,
        "Plan Width": 8,
        "Startup Cost": 0.0,
        "Total Cost": 1234.5,
        "Filter": f"(note = '{SECRET}'::text)",
    }
}


# ---------------------------------------------------------------------------
# Fakes
# ---------------------------------------------------------------------------


class EmptyResult:
    """What the catalogs give for a relation that does not exist, and for no HypoPG."""

    def one_or_none(self) -> None:
        return None

    def scalar_one_or_none(self) -> None:
        return None


class FakeEngine:
    """Stands in for the worker's private engine.

    Records every EXPLAIN in ``calls`` and answers with a canned result. The
    envelope's own statements go to ``setup``.
    """

    def __init__(
        self,
        result: Any = None,
        *,
        delay: float = 0.0,
        error: Exception | None = None,
    ) -> None:
        self.result = [SEQ_PLAN] if result is None else result
        self.delay = delay
        self.error = error
        self.calls: list[tuple[str, Any]] = []
        self.setup: list[str] = []
        self.invalidated = 0
        self.disposed = 0

    async def dispose(self) -> None:
        self.disposed += 1

    def connect(self) -> FakeEngine._Conn:
        return FakeEngine._Conn(self)

    class _Conn:
        def __init__(self, engine: FakeEngine) -> None:
            self.engine = engine

        async def __aenter__(self) -> FakeEngine._Conn:
            return self

        async def __aexit__(self, *_: object) -> None:
            return None

        async def execute(self, statement: Any, parameters: Any = None) -> Any:
            self.engine.setup.append(str(statement))
            return EmptyResult()

        async def execution_options(self, **_: Any) -> None:
            return None

        async def rollback(self) -> None:
            self.engine.setup.append("ROLLBACK")

        async def invalidate(self) -> None:
            self.engine.invalidated += 1

        async def exec_driver_sql(self, statement: str, parameters: Any = None) -> Any:
            if not statement.startswith("EXPLAIN"):
                self.engine.setup.append(statement)
                return None
            self.engine.calls.append((statement, parameters))
            if self.engine.delay:
                await asyncio.sleep(self.engine.delay)
            if self.engine.error is not None:
                raise self.engine.error
            result = self.engine.result

            class _Result:
                def scalar_one(self) -> Any:
                    return result

            return _Result()


class SpyStore(InMemoryStoreWriter):
    def __init__(self, *, fail_plan: bool = False, fail_suggestions: bool = False) -> None:
        super().__init__()
        self.plans: list[tuple[str, dict[str, Any], float | None]] = []
        self.suggestion_calls: list[tuple[str, list[Suggestion]]] = []
        self.services: set[str] = set()
        self.fail_plan = fail_plan
        self.fail_suggestions = fail_suggestions

    async def upsert_plan(
        self,
        service: str,
        fingerprint_id: str,
        plan_json: Any,
        est_total_cost: float | None,
        captured_at: datetime,
    ) -> None:
        if self.fail_plan:
            raise RuntimeError("store down")
        self.services.add(service)
        self.plans.append((fingerprint_id, plan_json, est_total_cost))
        await super().upsert_plan(service, fingerprint_id, plan_json, est_total_cost, captured_at)

    async def replace_plan_suggestions(
        self, service: str, fingerprint_id: str, findings: Any, confirmed_at: datetime
    ) -> None:
        if self.fail_suggestions:
            raise RuntimeError("store down")
        self.services.add(service)
        self.suggestion_calls.append((fingerprint_id, [f.suggestion for f in findings]))
        await super().replace_plan_suggestions(service, fingerprint_id, findings, confirmed_at)


def suggestion() -> Suggestion:
    return Suggestion(
        kind="index",
        index=candidate("orders", "user_id"),
        rationale="seq scan on 50k rows",
        confidence=0.9,
        source="rules",
        rule_name="selective_seq_scan",
    )


class RulesSpy:
    """One rule that records what it is asked and returns canned advice."""

    name = "rules_spy"

    def __init__(self, result: list[Suggestion] | None = None, error: bool = False) -> None:
        self.result = result if result is not None else [suggestion()]
        self.error = error
        self.calls: list[RuleContext] = []

    def apply(self, ctx: RuleContext) -> Suggestion | None:
        self.calls.append(ctx)
        if self.error:
            raise RuntimeError("rule crashed")
        return self.result[0] if self.result else None


class ExplainerSpy:
    def __init__(self, result: Suggestion | None = None, error: bool = False) -> None:
        self.result = result
        self.error = error
        self.calls: list[tuple[str, dict[str, Any], str]] = []

    async def __call__(
        self, canonical_sql: str, plan_json: dict[str, Any], *, fingerprint_id: str
    ) -> Suggestion | None:
        self.calls.append((canonical_sql, plan_json, fingerprint_id))
        if self.error:
            raise RuntimeError("llm crashed")
        return self.result


def job(
    fid: str = FID,
    *,
    statement: str = STATEMENT,
    parameters: Any = (7,),
    canonical: str = CANONICAL,
) -> ExplainJob:
    return ExplainJob(
        fingerprint=replace(fingerprint(canonical), id=fid),
        statement=statement,
        parameters=parameters,
        observed_ms=500.0,
        enqueued_at=0.0,
    )


HOST = create_async_engine("postgresql+asyncpg://u:pw-secret@127.0.0.1:1/db")


def worker(
    engine: FakeEngine | None = None,
    store: InMemoryStoreWriter | None = None,
    rules: RulesSpy | None = None,
    explainer: ExplainerSpy | None = None,
    *,
    now: Callable[[], float] = time.monotonic,
    host: AsyncEngine = HOST,
    **options: Any,
) -> ExplainWorker:
    fake = engine or FakeEngine()
    return ExplainWorker(
        host,
        store or SpyStore(),
        [rules or RulesSpy()],
        explainer,
        service="svc",
        options=ExplainOptions(**options),
        engine_factory=lambda _host, _url: cast(AsyncEngine, fake),
        now=now,
    )


# ---------------------------------------------------------------------------
# Happy path (06: 1-6; 07: 28, 30, 33)
# ---------------------------------------------------------------------------


async def test_01_job_is_explained_with_its_real_parameters_and_persisted() -> None:
    engine, store = FakeEngine(), SpyStore()
    w = worker(engine, store)
    w.submit(job())
    assert await w.process_pending() == 1
    assert engine.calls == [(f"EXPLAIN (FORMAT JSON, VERBOSE) {STATEMENT}", (7,))]
    assert [fp for fp, _plan, _cost in store.plans] == [FID]
    assert store.plans[0][2] == 1234.5
    assert store.suggestion_calls == [(FID, [suggestion()])]
    assert store.services == {"svc"}


@pytest.mark.parametrize(
    ("given", "sent"),
    [
        ((1, "a"), (1, "a")),
        ([1, "a"], (1, "a")),
        ({"u": 1}, {"u": 1}),
        (MappingProxyType({"u": 1}), {"u": 1}),
        (None, None),
        ((), ()),
        ("not-a-parameter-set", None),
        (42, None),
    ],
)
async def test_07_28_parameter_shapes_are_forwarded_as_single_execution(
    given: Any, sent: Any
) -> None:
    engine = FakeEngine()
    w = worker(engine)
    w.submit(job(parameters=given))
    await w.process_pending()
    assert engine.calls[0][1] == sent
    assert "ANALYZE" not in engine.calls[0][0]


async def test_03_07_30_stored_plan_is_scrubbed() -> None:
    store = SpyStore()
    w = worker(store=store)
    w.submit(job(parameters=(SECRET,)))
    await w.process_pending()
    stored = store.plans[0][1]
    assert SECRET not in json.dumps(stored)
    assert stored["Plan"]["Filter"] == "(note = ?::text)"
    assert stored["Plan"]["Relation Name"] == "orders"


async def test_07_33_rules_see_the_unscrubbed_plan_and_the_fingerprint() -> None:
    rules = RulesSpy()
    w = worker(rules=rules)
    w.submit(job())
    await w.process_pending()
    (ctx,) = rules.calls
    assert ctx.plan is not None
    assert ctx.plan.filter == f"(note = '{SECRET}'::text)"
    assert (ctx.canonical_sql, ctx.fingerprint_id, ctx.kind) == (CANONICAL, FID, "select")
    assert ctx.query is not None
    assert ctx.request_calls is None


async def test_04_07_30_llm_gets_the_scrubbed_plan_when_rules_are_empty() -> None:
    llm_suggestion = suggestion().model_copy(update={"source": "llm", "rule_name": "llm_fallback"})
    explainer = ExplainerSpy(result=llm_suggestion)
    store = SpyStore()
    w = worker(store=store, rules=RulesSpy([]), explainer=explainer)
    w.submit(job())
    await w.process_pending()
    ((sql, plan, fid),) = explainer.calls
    assert SECRET not in json.dumps(plan)
    assert (sql, fid) == (CANONICAL, FID)
    assert store.suggestion_calls == [(FID, [llm_suggestion])]


async def test_05_rules_hit_skips_llm() -> None:
    explainer = ExplainerSpy(result=suggestion())
    w = worker(explainer=explainer)
    w.submit(job())
    await w.process_pending()
    assert explainer.calls == []


async def test_06_no_explainer_and_no_rules_still_stores_the_plan() -> None:
    store = SpyStore()
    w = worker(store=store, rules=RulesSpy([]))
    w.submit(job())
    await w.process_pending()
    assert len(store.plans) == 1
    assert store.suggestion_calls == [(FID, [])]  # advice of an earlier plan goes away


@pytest.mark.parametrize(
    "result",
    [SEQ_PLAN, json.dumps([SEQ_PLAN]), [SEQ_PLAN]],
)
async def test_result_shapes_are_accepted(result: Any) -> None:
    store = SpyStore()
    w = worker(FakeEngine(result=result), store)
    w.submit(job())
    await w.process_pending()
    assert len(store.plans) == 1


@pytest.mark.parametrize("result", [[], "not json", 42, ["x"], "[]"])
async def test_unusable_results_store_nothing_and_cool_down(result: Any) -> None:
    store = SpyStore()
    w = worker(FakeEngine(result=result), store, now=lambda: 0.0)
    w.submit(job())
    await w.process_pending()
    assert store.plans == []
    assert w.submit(job()) is False  # cooling down


# ---------------------------------------------------------------------------
# Cooldown and submit gating (06: 7-14; 07: 31)
# ---------------------------------------------------------------------------


async def test_07_31_cooling_down_fingerprint_is_not_queued() -> None:
    clock = [0.0]
    w = worker(now=lambda: clock[0], cooldown_s=60.0)
    assert w.submit(job()) is True
    await w.process_pending()
    assert w.submit(job()) is False
    assert w.accepts(FID) is False
    clock[0] = 61.0
    assert w.accepts(FID) is True
    assert w.submit(job()) is True


async def test_07_31_already_queued_fingerprint_is_not_queued_twice() -> None:
    engine = FakeEngine()
    w = worker(engine)
    assert w.submit(job()) is True
    assert w.submit(job()) is False
    assert w.submit(job(fid="1" * 16)) is True
    assert await w.process_pending() == 2
    assert len(engine.calls) == 2


async def test_09_different_fingerprints_do_not_share_cooldown() -> None:
    w = worker(now=lambda: 0.0)
    w.submit(job())
    await w.process_pending()
    assert w.submit(job(fid="2" * 16)) is True


async def test_10_cooldown_starts_when_explain_finishes() -> None:
    clock = [0.0]

    class SlowEngine(FakeEngine):
        class _Conn(FakeEngine._Conn):
            async def exec_driver_sql(self, statement: str, parameters: Any = None) -> Any:
                clock[0] = 30.0  # EXPLAIN took 30 s
                return await super().exec_driver_sql(statement, parameters)

        def connect(self) -> FakeEngine._Conn:
            return SlowEngine._Conn(self)

    w = worker(SlowEngine(), now=lambda: clock[0], cooldown_s=60.0)
    w.submit(job())
    await w.process_pending()
    clock[0] = 85.0  # 85 s after enqueue, 55 s after completion
    assert w.submit(job()) is False
    clock[0] = 91.0
    assert w.submit(job()) is True


async def test_processed_jobs_counts_every_dequeued_job() -> None:
    w = worker(now=lambda: 0.0)
    assert w.processed_jobs == 0
    w.submit(job())
    w.submit(job(fid="9" * 16, canonical="update t set a = ?"))  # refused by the guard
    await w.process_pending()
    assert w.processed_jobs == 2


async def test_11_full_queue_returns_false_and_counts() -> None:
    w = worker(queue_size=2)
    assert w.submit(job(fid="1" * 16)) is True
    assert w.submit(job(fid="2" * 16)) is True
    assert w.submit(job(fid="3" * 16)) is False
    assert w.dropped_jobs == 1


async def test_13_submit_is_fast() -> None:
    w = worker(queue_size=10_000)
    t0 = time.perf_counter()
    for i in range(1_000):
        w.submit(job(fid=f"{i:016x}"))
    assert (time.perf_counter() - t0) / 1_000 < 1e-3


async def test_14_fifo_order() -> None:
    engine = FakeEngine()
    w = worker(engine)
    for i in range(3):
        w.submit(job(fid=f"{i:016x}", statement=f"SELECT {i}"))
    await w.process_pending()
    assert [c[0] for c in engine.calls] == [
        f"EXPLAIN (FORMAT JSON, VERBOSE) SELECT {i}" for i in range(3)
    ]


async def test_07_32_submit_from_another_thread_reaches_the_worker_loop() -> None:
    engine = FakeEngine()
    w = worker(engine)
    await w.start()
    try:
        t = threading.Thread(target=lambda: w.submit(job()))
        t.start()
        t.join()
        for _ in range(50):
            if engine.calls:
                break
            await asyncio.sleep(0.02)
        assert len(engine.calls) == 1
    finally:
        await w.stop()


# ---------------------------------------------------------------------------
# Errors (06: 15-19)
# ---------------------------------------------------------------------------


async def test_15_timeout_stores_nothing_and_continues() -> None:
    store = SpyStore()
    w = worker(FakeEngine(delay=0.5), store, job_timeout_s=0.05, now=lambda: 0.0)
    w.submit(job())
    w.submit(job(fid="2" * 16))
    assert await w.process_pending() == 2
    assert store.plans == []
    assert w.accepts(FID) is False


async def test_16_db_error_stores_nothing_without_retrying_analyze(
    caplog: pytest.LogCaptureFixture,
) -> None:
    engine = FakeEngine(error=RuntimeError(f"bad value {SECRET}"))
    store = SpyStore()
    w = worker(engine, store, now=lambda: 0.0)
    with caplog.at_level(logging.DEBUG):
        w.submit(job(parameters=(SECRET,)))
        await w.process_pending()
    assert len(engine.calls) == 1
    assert store.plans == []
    assert w.accepts(FID) is False
    # The driver's message may echo a parameter: it must not reach the logs.
    assert not any(SECRET in r.getMessage() for r in caplog.records)
    assert not any(r.exc_info for r in caplog.records)


async def test_17_store_errors_are_logged_not_fatal(caplog: pytest.LogCaptureFixture) -> None:
    store = SpyStore(fail_plan=True, fail_suggestions=True)
    w = worker(store=store)
    with caplog.at_level(logging.ERROR):
        w.submit(job())
        w.submit(job(fid="2" * 16))
        assert await w.process_pending() == 2
    messages = [r.getMessage() for r in caplog.records]
    assert any("store_upsert_plan_error" in m for m in messages)
    assert any("store_insert_suggestions_error" in m for m in messages)


async def test_18_rules_crash_is_treated_as_no_suggestion() -> None:
    explainer = ExplainerSpy(result=None)
    store = SpyStore()
    w = worker(store=store, rules=RulesSpy(error=True), explainer=explainer)
    w.submit(job())
    await w.process_pending()
    assert len(explainer.calls) == 1
    assert len(store.plans) == 1


async def test_19_explainer_crash_keeps_the_plan() -> None:
    store = SpyStore()
    w = worker(store=store, rules=RulesSpy([]), explainer=ExplainerSpy(error=True))
    w.submit(job())
    await w.process_pending()
    assert len(store.plans) == 1
    assert store.suggestion_calls == [(FID, [])]


# ---------------------------------------------------------------------------
# Lifecycle (06: 20-23)
# ---------------------------------------------------------------------------


async def test_20_stop_leaves_no_task() -> None:
    w = worker(FakeEngine(delay=0.2))
    await w.start()
    w.submit(job())
    await asyncio.sleep(0.01)
    await w.stop()
    assert not [t for t in asyncio.all_tasks() if t.get_name() == "ExplainWorker"]


async def test_21_pending_jobs_are_not_drained_on_stop() -> None:
    engine = FakeEngine()
    w = worker(engine)
    for i in range(5):
        w.submit(job(fid=f"{i:016x}"))
    await w.stop()  # never started
    assert engine.calls == []


async def test_22_23_stop_twice_and_restart() -> None:
    engine = FakeEngine()
    w = worker(engine)
    await w.start()
    await w.start()  # idempotent
    await w.stop()
    await w.stop()
    await w.start()
    w.submit(job())
    for _ in range(50):
        if engine.calls:
            break
        await asyncio.sleep(0.02)
    await w.stop()
    assert len(engine.calls) == 1


async def test_07_10_worker_task_runs_in_an_empty_context() -> None:
    from slowquery_detective.tagging import _REQUEST_ID, current_request_id

    seen: list[str | None] = []

    class Peek(FakeEngine):
        class _Conn(FakeEngine._Conn):
            async def exec_driver_sql(self, statement: str, parameters: Any = None) -> Any:
                seen.append(current_request_id())
                return await super().exec_driver_sql(statement, parameters)

        def connect(self) -> FakeEngine._Conn:
            return Peek._Conn(self)

    w = worker(Peek())
    token = _REQUEST_ID.set("R-started-inside-a-request")
    try:
        await w.start()
    finally:
        _REQUEST_ID.reset(token)
    w.submit(job())
    for _ in range(50):
        if seen:
            break
        await asyncio.sleep(0.02)
    await w.stop()
    assert set(seen) == {None}


# ---------------------------------------------------------------------------
# Security (06: 29, 31, 32)
# ---------------------------------------------------------------------------


async def test_29_no_parameter_value_in_logs_or_store(caplog: pytest.LogCaptureFixture) -> None:
    store = SpyStore()
    w = worker(store=store, rules=RulesSpy([]), explainer=ExplainerSpy(result=None))
    with caplog.at_level(logging.DEBUG):
        w.submit(job(parameters=(SECRET,)))
        await w.process_pending()
    assert not any(SECRET in r.getMessage() for r in caplog.records)
    assert len(store.plans) == 1
    assert SECRET not in json.dumps([p for _f, p, _c in store.plans])


def test_32_no_fstring_sql_besides_the_explain_prefix() -> None:
    import inspect

    import slowquery_detective.explain as mod

    source = inspect.getsource(mod)
    assert "text(f" not in source


def test_EX_16_no_source_file_asks_for_explain_analyze() -> None:
    import slowquery_detective

    files = sorted(Path(slowquery_detective.__file__).parent.rglob("*.py"))
    assert len(files) > 20
    for path in files:
        source = path.read_text(encoding="utf-8")
        assert not re.search(r"EXPLAIN\s*(\([^)]*)?\bANALY[SZ]E", source, re.IGNORECASE), path.name


async def test_BD_07_the_cooldown_map_holds_10000_and_drops_the_soonest_to_expire() -> None:
    clock = [0.0]
    w = worker(now=lambda: clock[0], cooldown_s=60.0)
    ids = [f"{i:016x}" for i in range(10_001)]
    w._cool_down(ids[0])
    clock[0] = 1.0
    for fid in ids[1:10_000]:
        w._cool_down(fid)
    clock[0] = 2.0
    w._cool_down(ids[0])  # cools down again, so ids[1] now expires first
    w._cool_down(ids[10_000])
    assert w.cooling_down == 10_000
    assert w.accepts(ids[1])
    assert not w.accepts(ids[0])
    assert not w.accepts(ids[2])
    assert not w.accepts(ids[10_000])


async def test_BD_07_expired_entries_leave_the_map() -> None:
    clock = [0.0]
    w = worker(now=lambda: clock[0], cooldown_s=10.0)
    for i in range(3):
        w._cool_down(f"{i:016x}")
    clock[0] = 100.0
    w._cool_down("f" * 16)
    assert w.cooling_down == 1


@pytest.mark.parametrize("from_a_thread", [False, True])
async def test_BD_16_a_full_queue_drops_and_counts(
    from_a_thread: bool, caplog: pytest.LogCaptureFixture
) -> None:
    w = worker(queue_size=256)
    held = 0

    def submit_300() -> None:
        nonlocal held
        for i in range(300):
            w.submit(job(fid=f"{i:016x}"))
            held = max(held, len(w._queued))

    if from_a_thread:
        w._loop = asyncio.get_running_loop()  # as after start(), without the task that drains
        await asyncio.to_thread(submit_300)
        await asyncio.sleep(0)
    else:
        submit_300()
    assert (w.queued, w.dropped_jobs, held) == (256, 44, 256)
    assert len(w._queued) == 256
    assert [r.levelname for r in caplog.records if "queue_full" in r.getMessage()] == ["WARNING"]


# ---------------------------------------------------------------------------
# Outcomes and their log records (08: EX-06)
# ---------------------------------------------------------------------------


class DriverError(Exception):
    """A driver exception as asyncpg shapes it: a message that quotes a value, and a SQLSTATE."""

    def __init__(self, sqlstate: str | None) -> None:
        super().__init__(f"invalid value {SECRET}")
        self.sqlstate = sqlstate


def db_error(sqlstate: str | None) -> DBAPIError:
    return DBAPIError(f"SELECT '{SECRET}'", (SECRET,), DriverError(sqlstate))


def counted(w: ExplainWorker) -> dict[str, int]:
    return {name: n for name, n in w.outcomes.items() if n}


@pytest.mark.parametrize(
    ("sqlstate", "outcome"),
    [
        ("57014", "statement_timeout"),
        ("55P03", "lock_timeout"),
        ("42501", "permission_denied"),
        ("42P01", "undefined_object"),
        ("42883", "undefined_object"),
        ("42704", "undefined_object"),
        ("22P02", "other"),
        (None, "other"),
    ],
)
async def test_EX_06_a_sqlstate_names_the_outcome(sqlstate: str | None, outcome: str) -> None:
    w = worker(FakeEngine(error=db_error(sqlstate)))
    w.submit(job())
    await w.process_pending()
    assert counted(w) == {outcome: 1}


async def test_EX_06_failures_log_once_and_a_summary_every_300_seconds(
    caplog: pytest.LogCaptureFixture,
) -> None:
    clock = [0.0]
    engine = FakeEngine()
    w = worker(engine, now=lambda: clock[0])
    errors = [db_error("57014"), db_error("55P03"), db_error("57014"), db_error("22P02"), None]
    with caplog.at_level(logging.INFO, logger="slowquery_detective.explain"):
        for k, error in enumerate(errors):
            engine.error = error
            w.submit(job(fid=f"{k:016x}"))
            await w.process_pending()
        failures = [r for r in caplog.records if r.message == "slowquery_detective.explain.failure"]
        assert [(r.outcome, r.error, r.sqlstate) for r in failures] == [  # type: ignore[attr-defined]
            ("statement_timeout", "DriverError", "57014"),
            ("lock_timeout", "DriverError", "55P03"),
            ("other", "DriverError", "22P02"),
        ]
        assert all(r.levelno == logging.INFO for r in failures)
        assert not [r for r in caplog.records if "summary" in r.message]
        clock[0] = 300.0
        w.submit(job(fid="f" * 16))
        await w.process_pending()
        w.submit(job(fid="e" * 16))  # within the next 300 seconds: no second summary
        await w.process_pending()
    [summary] = [r for r in caplog.records if r.message == "slowquery_detective.explain.summary"]
    assert summary.outcomes == {  # type: ignore[attr-defined]
        "ok": 2,
        "statement_timeout": 2,
        "lock_timeout": 1,
        "other": 1,
    }
    for record in caplog.records:
        assert SECRET not in str(vars(record))
        assert "orders" not in str(vars(record))
        assert record.exc_info is None


async def test_EX_06_stop_logs_a_summary_only_after_work(caplog: pytest.LogCaptureFixture) -> None:
    with caplog.at_level(logging.INFO, logger="slowquery_detective.explain"):
        idle = worker()
        await idle.start()
        await idle.stop()
        assert caplog.records == []
        busy = worker()
        await busy.start()
        busy.submit(job())
        await busy.process_pending()
        await busy.stop()
        await busy.stop()
    assert [r.message for r in caplog.records] == ["slowquery_detective.explain.summary"]


async def test_EX_06_a_job_that_stop_cancels_still_counts(
    caplog: pytest.LogCaptureFixture,
) -> None:
    class Stuck(ExplainerSpy):
        async def __call__(self, *_: Any, **__: Any) -> Suggestion | None:
            await asyncio.sleep(60)
            return None

    in_explain = worker(FakeEngine(delay=60.0))
    after_explain = worker(rules=RulesSpy([]), explainer=Stuck())
    with caplog.at_level(logging.INFO, logger="slowquery_detective.explain"):
        for w in (in_explain, after_explain):
            await w.start()
            w.submit(job())
            await asyncio.sleep(0.05)
            await w.stop()
            assert w.processed_jobs == 1
    assert (counted(in_explain), counted(after_explain)) == ({"other": 1}, {"ok": 1})
    summaries = [r for r in caplog.records if r.message == "slowquery_detective.explain.summary"]
    assert len(summaries) == 2


async def test_EX_06_an_idle_worker_logs_its_summary_on_time(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """The wait counts from the last summary, not from the last job."""
    monkeypatch.setattr(explain_module, "SUMMARY_INTERVAL_S", 0.4)
    w = worker()
    with caplog.at_level(logging.INFO, logger="slowquery_detective.explain"):
        await w.start()
        await asyncio.sleep(0.3)
        w.submit(job())
        await asyncio.sleep(0.25)  # 0.55 s after the start; a full wait after the job ends at 0.7
        assert [r.message for r in caplog.records] == ["slowquery_detective.explain.summary"]
        await w.stop()


def test_a_job_left_on_a_dead_loop_can_be_queued_again() -> None:
    w = worker()

    async def leave_one() -> None:
        await w.start()
        w.submit(job())
        await w.stop()

    async def again() -> None:
        await w.start()
        assert w.accepts(FID)
        await w.stop()

    asyncio.run(leave_one())
    asyncio.run(again())


def test_EX_06_the_outcomes_are_the_specs() -> None:
    assert OUTCOMES == (
        "ok",
        "refused_not_explainable",
        "client_timeout",
        "statement_timeout",
        "lock_timeout",
        "permission_denied",
        "undefined_object",
        "connect_failed",
        "other",
    )
    assert worker().outcomes == dict.fromkeys(OUTCOMES, 0)


async def test_EX_05_a_client_timeout_invalidates_the_connection() -> None:
    engine = FakeEngine(delay=1.0)
    w = worker(engine, job_timeout_s=0.05)
    w.submit(job())
    await w.process_pending()
    assert counted(w) == {"client_timeout": 1}
    assert engine.invalidated == 1


# ---------------------------------------------------------------------------
# The private engine (08: EX-07, EX-08, EX-10, EX-14, EX-15, PV-16)
# ---------------------------------------------------------------------------


@pytest.fixture()
def built(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, dict[str, Any]]]:
    """Every engine the worker module creates: its URL and its options."""
    calls: list[tuple[str, dict[str, Any]]] = []

    def _create(url: str, **options: Any) -> AsyncEngine:
        calls.append((url, options))
        return create_async_engine(url, **options)

    monkeypatch.setattr(explain_module, "create_async_engine", _create)
    return calls


def real_worker(host: AsyncEngine = HOST, **options: Any) -> ExplainWorker:
    return ExplainWorker(
        host, SpyStore(), [RulesSpy([])], None, service="svc", options=ExplainOptions(**options)
    )


async def test_EX_08_without_a_url_explain_connects_as_the_host_does(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A TLS context in ``connect_args`` and a password hook are no part of the engine's URL."""
    seen: list[dict[str, Any]] = []

    async def _connect(*_: object, **kwargs: Any) -> None:
        seen.append(kwargs)
        raise OSError("stop here")

    monkeypatch.setattr(asyncpg, "connect", _connect)
    tls = ssl.create_default_context()
    host = create_async_engine(
        "postgresql+asyncpg://u:old@db.example.test/app",
        connect_args={"ssl": tls, "server_settings": {"application_name": "host"}},
    )

    @event.listens_for(host.sync_engine, "do_connect")
    def _rotate(_dialect: Any, _record: Any, _args: Any, params: dict[str, Any]) -> None:
        params["password"] = "fresh"

    w = real_worker(host)
    w.submit(job())
    await w.process_pending()
    assert counted(w) == {"connect_failed": 1}
    assert seen[-1]["ssl"] is tls
    assert seen[-1]["password"] == "fresh"
    assert seen[-1]["server_settings"] == {"application_name": "host"}
    engine = w.explain_engine
    assert engine is not None
    assert engine.pool is not host.pool
    assert engine.sync_engine.hide_parameters  # SQLAlchemy's own log would show them (H4)
    assert (engine.pool.size(), engine.pool._max_overflow) == (1, 0)  # type: ignore[attr-defined]
    await w.close()


async def test_EX_10_each_start_has_a_new_engine(built: list[tuple[str, dict[str, Any]]]) -> None:
    w = real_worker(url="postgresql://u:pw-secret@127.0.0.1:1/db")
    assert w.explain_engine is None
    await w.start()
    first = w.explain_engine
    assert first is not None
    await w.stop()
    assert w.explain_engine is None
    await w.start()
    assert w.explain_engine not in (None, first)
    await w.stop()
    url, options = built[0]
    assert url == "postgresql+asyncpg://u:pw-secret@127.0.0.1:1/db"
    assert options == {
        "pool_size": 1,
        "max_overflow": 0,
        "pool_timeout": 2,
        "pool_pre_ping": True,
        "pool_recycle": 300,
        "hide_parameters": True,
        "connect_args": connect_args_for(url),
    }
    assert len(built) == 2


async def test_EX_15_a_pooler_host_turns_the_statement_cache_off(
    built: list[tuple[str, dict[str, Any]]],
) -> None:
    w = real_worker(url="postgres://u:p@ep-x-pooler.example.test/db?sslmode=require")
    await w.start()
    await w.stop()
    [(url, options)] = built
    assert url == "postgresql+asyncpg://u:p@ep-x-pooler.example.test/db?ssl=require"
    assert options["connect_args"]["statement_cache_size"] == 0


def test_EX_08_an_explain_url_of_another_database_is_rejected() -> None:
    with pytest.raises(ValueError, match="mysql") as caught:
        real_worker(url="mysql://u:pw-secret@h/db")
    assert "explain_url" in str(caught.value)
    assert "pw-secret" not in str(caught.value)


@pytest.mark.parametrize("enabled", [True, False])
async def test_EX_14_the_switch_turns_the_worker_off(
    enabled: bool, built: list[tuple[str, dict[str, Any]]]
) -> None:
    w = real_worker(enabled=enabled)
    assert w.state == ("enabled" if enabled else "disabled_setting")
    assert w.accepts(FID) is enabled
    await w.start()
    assert len(built) == int(enabled)
    assert w.submit(job()) is enabled
    await w.stop()


async def test_EX_07_another_dialect_runs_with_explain_off(
    caplog: pytest.LogCaptureFixture,
) -> None:
    engine = create_async_engine("sqlite+aiosqlite://")
    app = FastAPI()
    install(app, engine, service="lite", threshold_ms=1)
    runtime = app.state.slowquery_runtime
    with caplog.at_level(logging.DEBUG, logger="slowquery_detective"):
        async with app.router.lifespan_context(app), engine.connect() as conn:
            await conn.exec_driver_sql(
                "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 200000) "
                "SELECT count(*) FROM c"
            )
            assert runtime.worker.state == "disabled_not_postgres"
            assert runtime.worker.queued == 0
            [delta] = runtime.recorder.drain().fingerprints.values()
            assert delta.max_ms >= 1  # it was slow, so only the dialect kept it out
            assert not any(runtime.worker.outcomes.values())
    assert [r for r in caplog.records if r.levelno >= logging.WARNING] == []
    await engine.dispose()


async def test_PV_16_a_password_reaches_no_record_and_no_repr(
    caplog: pytest.LogCaptureFixture,
) -> None:
    dead = "postgresql://u:pw-secret@127.0.0.1:1/db"
    options = ExplainOptions(url=dead)
    w = ExplainWorker(HOST, SpyStore(), [RulesSpy([])], None, service="svc", options=options)
    app = FastAPI()
    host = create_async_engine(dead.replace("postgresql:", "postgresql+asyncpg:"))
    install(app, host, service="dead", store_url=dead)
    with caplog.at_level(logging.DEBUG):
        w.submit(job())
        await w.process_pending()
        async with app.router.lifespan_context(app):
            app.state.slowquery_runtime.recorder.observe(FID, "select ?", 1.0, None, "select")
            await app.state.slowquery_runtime.flush()
        await w.stop()
    assert counted(w) == {"connect_failed": 1}
    formatted = "".join(logging.Formatter().format(r) + str(vars(r)) for r in caplog.records)
    assert "store.unavailable" in formatted  # both failures were logged
    assert "explain.failure" in formatted
    assert "pw-secret" not in formatted
    assert "pw-secret" not in repr(options) + repr(w)
