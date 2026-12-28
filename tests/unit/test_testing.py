"""Spec 08 section 15.7: ``slowquery_detective.testing`` for a host's own test suite."""

from __future__ import annotations

import asyncio
import subprocess
import sys
from collections.abc import AsyncIterator
from typing import cast

import pytest
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from slowquery_detective import Detective, SlowquerySettings, testing
from slowquery_detective.core.fingerprint import fingerprint
from slowquery_detective.core.schemas import RequestViewV1
from slowquery_detective.explain import ExplainWorker
from slowquery_detective.hooks import Observation
from tests import route_checks
from tests.unit.test_explain_worker import FakeEngine


@pytest.fixture()
async def engine() -> AsyncIterator[AsyncEngine]:
    made = create_async_engine("postgresql+asyncpg://u:p@127.0.0.1:1/db")
    yield made
    await made.dispose()


def test_the_public_names() -> None:
    assert set(testing.__all__) == {"check_store_contract", "drain", "request_statements"}


def test_the_module_imports_no_test_runner() -> None:
    code = (
        "import sys, slowquery_detective.testing;"
        "print([m for m in ('pytest', '_pytest', 'unittest', 'fastapi') if m in sys.modules])"
    )
    done = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True)
    assert done.stdout.strip() == "[]"


@pytest.mark.parametrize("started", [True, False], ids=["worker running", "no lifespan yet"])
async def test_API_26_drain_waits_for_every_job(engine: AsyncEngine, started: bool) -> None:
    app, detective = route_checks.host(engine)
    runtime = detective._runtime
    assert runtime is not None
    fake = FakeEngine(delay=0.02)
    runtime.worker._engine_factory = lambda *_: cast(AsyncEngine, fake)

    async def slow_statements() -> None:
        for name in ("a", "b", "c"):
            sql = f"SELECT {name} FROM orders WHERE x = $1"
            runtime.observe(Observation(fingerprint(sql), 500.0, sql, (1,), False, "R"))
        await asyncio.sleep(0.005)  # the worker takes the first one
        await testing.drain(detective)
        assert runtime.worker.queued == 0
        assert runtime.worker.outcomes["ok"] == 3
        store = detective.store
        assert store is not None
        for name in ("a", "b", "c"):
            fid = fingerprint(f"SELECT {name} FROM orders WHERE x = $1").id
            detail = await store.get_query("one", fid)
            assert detail is not None and detail.plan is not None

    if started:
        async with app.router.lifespan_context(app):
            await slow_statements()
    else:
        await slow_statements()


def _worker(detective: Detective, *, delay: float) -> ExplainWorker:
    """The worker, with a server that takes ``delay`` for each job."""
    assert detective._runtime is not None
    worker = detective._runtime.worker
    fake = FakeEngine(delay=delay)
    worker._engine_factory = lambda *_: cast(AsyncEngine, fake)
    return worker


def _three_slow_statements(detective: Detective) -> None:
    runtime = detective._runtime
    assert runtime is not None
    for name in ("a", "b", "c"):
        sql = f"SELECT {name} FROM orders WHERE x = $1"
        runtime.observe(Observation(fingerprint(sql), 500.0, sql, (1,), False, "R"))


async def test_drain_ends_when_the_worker_stops(engine: AsyncEngine) -> None:
    """The jobs that are left go with the app; nobody would ever finish them."""
    app, detective = route_checks.host(engine)
    worker = _worker(detective, delay=0.2)
    async with app.router.lifespan_context(app):
        _three_slow_statements(detective)
        draining = asyncio.create_task(testing.drain(detective))
        await asyncio.sleep(0.05)
        await worker.stop()
        async with asyncio.timeout(1.0):
            await draining


async def test_two_drains_both_wait_for_the_running_job(engine: AsyncEngine) -> None:
    _, detective = route_checks.host(engine)
    worker = _worker(detective, delay=0.02)
    _three_slow_statements(detective)
    done: list[int] = []

    async def one() -> None:
        await testing.drain(detective)
        done.append(worker.outcomes["ok"])

    await asyncio.gather(one(), one())
    assert done == [3, 3]


async def test_drain_can_leave_explain_out(engine: AsyncEngine) -> None:
    _, detective = route_checks.host(engine)
    runtime = detective._runtime
    assert runtime is not None
    sql = "SELECT a FROM orders WHERE x = $1"
    runtime.observe(Observation(fingerprint(sql), 500.0, sql, (1,), False, "R"))
    await testing.drain(detective, explain=False)
    assert runtime.worker.queued == 1
    view = await testing.request_statements(detective, "R")
    assert isinstance(view, RequestViewV1)
    assert (view.service, view.request_id, view.totals.calls) == ("one", "R", 1)
    assert [s.fingerprint for s in view.statements] == ["select a from orders where x = ?"]


async def test_request_statements_flushes_first(engine: AsyncEngine) -> None:
    _, detective = route_checks.host(engine)
    assert detective._runtime is not None
    detective._runtime.recorder.observe("a" * 16, "select ?", 1.0, "R", "select")
    assert len((await testing.request_statements(detective, "R")).statements) == 1
    assert (await testing.request_statements(detective, "nobody")).statements == ()


async def test_a_disabled_library_has_nothing_to_drain(engine: AsyncEngine) -> None:
    _, detective = route_checks.host(
        engine, settings=SlowquerySettings(enabled=False), trust_request=None
    )
    for call in (testing.drain(detective), testing.request_statements(detective, "R")):
        with pytest.raises(RuntimeError, match="disabled"):
            await call
