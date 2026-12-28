"""BD-17 and H2: a library component that raises never reaches a host request."""

from __future__ import annotations

import asyncio
import logging
from collections import Counter
from collections.abc import AsyncIterator, Callable
from types import SimpleNamespace
from typing import Any, cast

import httpx
import pytest
from fastapi import FastAPI, Request
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

import slowquery_detective.hooks as hooks_module
import slowquery_detective.runtime as runtime_module
import slowquery_detective.tagging as tagging_module
from slowquery_detective import InMemoryStoreWriter, install
from slowquery_detective.buffer import RingBuffer
from slowquery_detective.explain import ExplainWorker
from slowquery_detective.recorder import Recorder
from slowquery_detective.runtime import Runtime
from slowquery_detective.verify import Verifier
from tests.unit.test_explain_worker import HOST, FakeEngine, RulesSpy

SECRET = "sk-live-0xdeadbeef"
Patch = pytest.MonkeyPatch


def boom(*_: object, **__: object) -> Any:
    raise RuntimeError(f"broken on {SECRET}")


async def async_boom(*_: object, **__: object) -> Any:
    boom()


class BrokenRule:
    name = "broken_rule"
    apply = staticmethod(boom)


class BrokenStore(InMemoryStoreWriter):
    """Starts, then fails every call."""

    write_batch = async_boom  # type: ignore[assignment]
    upsert_plan = async_boom  # type: ignore[assignment]
    replace_plan_suggestions = async_boom  # type: ignore[assignment]
    sweep = async_boom  # type: ignore[assignment]
    list_queries = async_boom  # type: ignore[assignment]
    request_view = async_boom  # type: ignore[assignment]
    get_query = async_boom  # type: ignore[assignment]


class StoreThatNeverStarts(BrokenStore):
    start = async_boom  # type: ignore[assignment]


FAULTS: dict[str, Callable[[Patch], None]] = {
    "tagger": lambda patch: patch.setattr(tagging_module, "_header_request_id", boom),
    "hook: before": lambda patch: patch.setattr(
        hooks_module, "time", SimpleNamespace(perf_counter=boom)
    ),
    "hook: after": lambda patch: patch.setattr(hooks_module, "_take_start", boom),
    "hook: request id": lambda patch: patch.setattr(hooks_module, "current_tag", boom),
    "trust hook": lambda _: None,
    "hook: fingerprint": lambda patch: patch.setattr(hooks_module, "_fingerprint", boom),
    "buffer": lambda patch: patch.setattr(RingBuffer, "record", boom),
    "recorder: observe": lambda patch: patch.setattr(Recorder, "observe", boom),
    "recorder: take": lambda patch: patch.setattr(Recorder, "take", boom),
    "runtime: observe": lambda patch: patch.setattr(runtime_module, "is_explainable", boom),
    "runtime: flush": lambda patch: patch.setattr(Runtime, "flush", async_boom),
    "worker: submit": lambda patch: patch.setattr(ExplainWorker, "submit", boom),
    "worker: job": lambda patch: patch.setattr(ExplainWorker, "_explain", async_boom),
    "verifier": lambda patch: patch.setattr(Verifier, "verify", async_boom),
    "lifespan: attach": lambda patch: patch.setattr(hooks_module, "attach", boom),
    "lifespan: detach": lambda patch: patch.setattr(hooks_module, "detach", boom),
    "lifespan: worker start": lambda patch: patch.setattr(ExplainWorker, "start", async_boom),
    "lifespan: worker stop": lambda patch: patch.setattr(ExplainWorker, "stop", async_boom),
    "store": lambda _: None,
    "store: start": lambda _: None,
    "rules": lambda _: None,
    "LLM": lambda _: None,
}


@pytest.fixture()
async def engine() -> AsyncIterator[AsyncEngine]:
    made = create_async_engine("sqlite+aiosqlite://")
    yield made
    await made.dispose()


async def allow(_: Request) -> bool:
    return True


@pytest.mark.parametrize("fault", [None, *FAULTS])
async def test_BD_17_a_broken_component_never_reaches_the_host(
    engine: AsyncEngine, monkeypatch: Patch, caplog: pytest.LogCaptureFixture, fault: str | None
) -> None:
    caplog.set_level(logging.INFO, logger="slowquery_detective")
    store = {"store": BrokenStore, "store: start": StoreThatNeverStarts}.get(
        fault or "", InMemoryStoreWriter
    )()
    app = FastAPI()

    @app.get("/double/{n}")
    async def double(n: int) -> dict[str, int]:
        async with engine.connect() as conn:
            # Another column name is another statement, so each request makes an EXPLAIN job.
            row = (await conn.execute(text(f"SELECT :n * 2 AS twice_{n}"), {"n": n})).scalar_one()
        return {"twice": row}

    trust = boom if fault == "trust hook" else lambda request: True
    install(app, engine, service="one", store=store, authorize=allow, trust_request=trust)
    runtime: Runtime = app.state.slowquery._runtime
    # The host is SQLite, which has no EXPLAIN (FORMAT JSON): give the worker a stand-in server.
    monkeypatch.setattr(runtime.recorder, "threshold_ms", 0.0)
    runtime.worker = ExplainWorker(
        HOST,
        store,
        [BrokenRule() if fault == "rules" else RulesSpy([])],
        cast(Any, SimpleNamespace(suggest=async_boom, calls_this_hour=0, calls_per_hour=1))
        if fault == "LLM"
        else None,
        service="one",
        engine_factory=lambda *_: cast(AsyncEngine, FakeEngine(delay=0.01)),
    )
    if fault == "lifespan: attach":
        hooks_module.detach(engine)  # as after an earlier lifespan of the same app
    if fault is not None:
        FAULTS[fault](monkeypatch)
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://t") as client:
            for n in range(1, 6):
                response = await client.get(f"/double/{n}", headers={"X-Request-Id": f"R{n}"})
                assert (response.status_code, response.json()) == (200, {"twice": 2 * n})
                for _ in range(20):  # let the worker take the job
                    await asyncio.sleep(0)
                own = await client.get("/_slowquery/queries")
                assert own.status_code in (200, 503), own.text
            async with asyncio.timeout(10):  # the worker may still hold the last job
                while runtime.worker.queued or (
                    fault is None and runtime.worker.processed_jobs < 5
                ):
                    await runtime.worker.process_pending()
                    await asyncio.sleep(0.005)

    records = [r for r in caplog.records if r.name.startswith("slowquery_detective")]
    shown = "\n".join(
        logging.Formatter("%(message)s %(error)s", defaults={"error": ""}).format(r)
        for r in records
    )
    if fault is None:
        assert [r for r in records if r.levelno >= logging.WARNING] == [], shown
        assert runtime.worker.outcomes["ok"] == 5
        return
    problems = Counter(
        r.getMessage()
        for r in records
        if "failure" in r.getMessage() or r.levelno >= logging.WARNING
    )
    assert problems, "the fault left no trace in the log"
    assert max(problems.values()) == 1, f"not rate-limited: {problems}"
