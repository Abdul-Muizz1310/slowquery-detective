"""Spec 08 section 14: which request ids count, and N+1 per request (TR, BD-06, RU-37 to RU-43)."""

from __future__ import annotations

import asyncio
import contextvars
import logging
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from typing import Any

import httpx
import pytest
from fastapi import BackgroundTasks, Depends, FastAPI, Request
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.responses import Response

from slowquery_detective import (
    current_request_id,
    install,
    request_scope,
    trust_current_request,
)
from slowquery_detective.recorder import Recorder
from slowquery_detective.runtime import Runtime
from tests.integration.hosts import PLATFORM, authorize, inkthread_host

UNTRUSTED = "slowquery_detective.install.request_ids_untrusted"


@pytest.fixture()
async def engine() -> AsyncIterator[AsyncEngine]:
    made = create_async_engine("sqlite+aiosqlite://")
    yield made
    await made.dispose()


async def allow(_: Request) -> bool:
    return True


def runtime_of(app: FastAPI) -> Runtime:
    runtime: Runtime = app.state.slowquery._runtime
    return runtime


@asynccontextmanager
async def client(app: FastAPI) -> AsyncIterator[httpx.AsyncClient]:
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://t") as made:
            yield made


async def attributed(app: FastAPI, request_id: str) -> dict[str, int]:
    """The statements the library charges to the request, with their calls."""
    view = await runtime_of(app).request_view(request_id, limit=500)
    return {s.fingerprint: s.calls for s in view.statements}


async def recorded(app: FastAPI) -> dict[str, int]:
    from slowquery_detective.store import ListQuery

    page = await runtime_of(app).read(lambda s: s.list_queries("one", ListQuery(limit=500)))
    return {row.fingerprint: row.call_count for row in page.items}


Query = Callable[[str], Awaitable[None]]


def host(engine: AsyncEngine, **options: Any) -> tuple[FastAPI, Query]:
    """An app with ``/three`` (three statements); ``run(name)`` runs a statement of that name."""
    app = FastAPI()

    async def run(name: str) -> None:
        async with engine.connect() as conn:
            await conn.execute(text(f"SELECT :n AS {name}"), {"n": 1})

    @app.get("/three")
    async def three() -> dict[str, str | None]:
        for _ in range(3):
            await run("a")
        return {"id": current_request_id()}

    install(app, engine, service="one", authorize=allow, **options)
    return app, run


# ---------------------------------------------------------------------------
# Where trust comes from
# ---------------------------------------------------------------------------


async def test_TR_01_header_ids_are_not_trusted_by_default(
    engine: AsyncEngine, caplog: pytest.LogCaptureFixture
) -> None:
    with caplog.at_level(logging.INFO, logger="slowquery_detective"):
        app, _ = host(engine)
    [record] = [r for r in caplog.records if r.getMessage() == UNTRUSTED]
    assert record.levelno == logging.INFO
    ways = str(record.enable_with)  # type: ignore[attr-defined]
    for way in ("trust_request", "trust_current_request()", "SLOWQUERY_TRUST_ALL_REQUEST_IDS"):
        assert way in ways
    async with client(app) as c:
        await c.get("/three", headers={"X-Request-Id": "R"})
        assert await attributed(app, "R") == {}
        assert await recorded(app) == {"select ? as a": 3}
        listed = await c.get("/_slowquery/queries", params={"request_id": "R"})
        assert (listed.status_code, listed.json()) == (200, [])


@pytest.mark.parametrize("trusts", [True, False])
async def test_TR_02_TR_03_the_hook_decides(
    engine: AsyncEngine, caplog: pytest.LogCaptureFixture, trusts: bool
) -> None:
    with caplog.at_level(logging.INFO, logger="slowquery_detective"):
        app, _ = host(engine, trust_request=lambda request: trusts)
    assert UNTRUSTED not in caplog.messages
    runtime_of(app).recorder.threshold_ms = 0.0  # every statement is a slow sample
    async with client(app) as c:
        await c.get("/three", headers={"X-Request-Id": "R"})
        assert await attributed(app, "R") == ({"select ? as a": 3} if trusts else {})
        [row] = (await c.get("/_slowquery/queries")).json()
        detail = (await c.get(f"/_slowquery/queries/{row['id']}")).json()
    expected = "R" if trusts else None
    assert [s["request_id"] for s in detail["recent_samples"]] == [expected] * 3


async def test_TR_04_a_hook_that_raises_trusts_nothing_and_logs_its_class(
    engine: AsyncEngine, caplog: pytest.LogCaptureFixture
) -> None:
    def broken(request: Request) -> bool:
        raise RuntimeError("token-xyz")

    app, _ = host(engine, trust_request=broken)
    with caplog.at_level(logging.DEBUG):
        async with client(app) as c:
            assert (await c.get("/three", headers={"X-Request-Id": "R"})).status_code == 200
            assert await attributed(app, "R") == {}
    warnings = [r for r in caplog.records if r.levelno >= logging.WARNING]
    assert [(r.levelname, r.error) for r in warnings] == [("WARNING", "RuntimeError")]  # type: ignore[attr-defined]
    formatted = "".join(logging.Formatter().format(r) + str(vars(r)) for r in caplog.records)
    assert "token-xyz" not in formatted


@pytest.mark.parametrize("answer", ["bastion", 1, None])
async def test_only_true_is_trust(
    engine: AsyncEngine, caplog: pytest.LogCaptureFixture, answer: object
) -> None:
    app, _ = host(engine, trust_request=lambda request: answer)
    with caplog.at_level(logging.WARNING):
        async with client(app) as c:
            await c.get("/three", headers={"X-Request-Id": "R"})
            assert await attributed(app, "R") == {}
    assert len(caplog.records) == 1  # it says why a truthy answer does not count
    assert "bastion" not in str(vars(caplog.records[0]))


async def test_TR_05_statements_before_the_trust_are_not_attributed(engine: AsyncEngine) -> None:
    app, run = host(engine)

    async def early() -> None:
        await run("before")

    async def auth() -> None:
        assert trust_current_request() is True

    @app.get("/order", dependencies=[Depends(early), Depends(auth)])
    async def order() -> None:
        await run("after")

    async with client(app) as c:
        await c.get("/order", headers={"X-Request-Id": "R"})
        assert await attributed(app, "R") == {"select ? as after": 1}
        assert set(await recorded(app)) == {"select ? as before", "select ? as after"}


async def test_TR_06_outside_a_request_there_is_nothing_to_trust(engine: AsyncEngine) -> None:
    app, _ = host(engine)

    @app.get("/untagged")
    async def untagged() -> bool:
        return trust_current_request()

    assert trust_current_request() is False
    assert current_request_id() is None
    async with client(app) as c:
        assert (await c.get("/untagged")).json() is False


async def test_TR_07_a_request_scope_is_trusted(engine: AsyncEngine) -> None:
    app, run = host(engine)
    async with client(app):
        with request_scope("JOB-1"):
            await run("job")
        assert await attributed(app, "JOB-1") == {"select ? as job": 1}


async def test_TR_08_work_that_started_earlier_sees_the_trust(engine: AsyncEngine) -> None:
    app, run = host(engine)
    trusted = asyncio.Event()

    async def later(name: str) -> None:
        await trusted.wait()
        await run(name)

    @app.get("/spawn")
    async def spawn(background: BackgroundTasks) -> None:
        background.add_task(later, "background")
        task = asyncio.create_task(later("task"))
        assert trust_current_request()
        trusted.set()
        await task

    async with client(app) as c:
        await c.get("/spawn", headers={"X-Request-Id": "R"})
        assert set(await attributed(app, "R")) == {"select ? as background", "select ? as task"}


@pytest.mark.parametrize("value", ["true", "1"])
async def test_TR_09_every_header_id_can_be_trusted(
    engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    value: str,
) -> None:
    monkeypatch.setenv("SLOWQUERY_TRUST_ALL_REQUEST_IDS", value)
    with caplog.at_level(logging.INFO, logger="slowquery_detective"):
        app, _ = host(engine)
    assert UNTRUSTED not in caplog.messages
    async with client(app) as c:
        await c.get("/three", headers={"X-Request-Id": "R"})
        await c.get("/three", headers={"X-Request-Id": "not valid"})
        assert await attributed(app, "R") == {"select ? as a": 3}
        assert await recorded(app) == {"select ? as a": 6}


@pytest.mark.parametrize("trusts", [True, False])
async def test_TR_10_sampling_drops_untrusted_statements_only(
    engine: AsyncEngine, trusts: bool
) -> None:
    app, _ = host(engine, sample_rate=0.0, trust_request=lambda request: trusts)
    async with client(app) as c:
        await c.get("/three", headers={"X-Request-Id": "R"})
        await c.get("/three")
        assert await recorded(app) == ({"select ? as a": 3} if trusts else {})


async def test_TR_12_the_header_id_stays_readable(engine: AsyncEngine) -> None:
    app, _ = host(engine)
    async with client(app) as c:
        assert (await c.get("/three", headers={"X-Request-Id": "R"})).json() == {"id": "R"}


class AsyncCallable:
    async def __call__(self, request: Request) -> bool:
        return True


@pytest.mark.parametrize("hook", [authorize, AsyncCallable(), "yes", 1])
async def test_TR_13_the_hook_must_be_a_plain_function(engine: AsyncEngine, hook: Any) -> None:
    with pytest.raises(TypeError, match="trust_request"):
        host(engine, trust_request=hook)


async def test_TR_14_a_hook_and_trust_for_all_contradict_each_other(
    engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("SLOWQUERY_TRUST_ALL_REQUEST_IDS", "true")
    with pytest.raises(ValueError, match="trust_request"):
        host(engine, trust_request=lambda request: True)


async def test_TR_15_the_hook_is_asked_once_a_statement_until_it_says_yes(
    engine: AsyncEngine,
) -> None:
    answers: list[bool] = []

    def counting(request: Request) -> bool:
        answers.append(len(answers) >= 2)
        return answers[-1]

    app, run = host(engine, trust_request=counting)

    @app.get("/five")
    async def five() -> None:
        for _ in range(5):
            await run("a")

    async with client(app) as c:
        await c.get("/five", headers={"X-Request-Id": "R"})
        assert await attributed(app, "R") == {"select ? as a": 3}
    assert answers == [False, False, True]


async def test_TR_16_the_library_never_tags_its_own_routes(engine: AsyncEngine) -> None:
    asked: list[str | None] = []

    async def spying(_: Request) -> bool:
        asked.append(current_request_id())
        return True

    app = FastAPI()
    install(app, engine, service="one", authorize=spying, trust_request=lambda request: True)
    async with client(app) as c:
        await c.get("/_slowquery/queries", headers={"X-Request-Id": "R"})
    assert asked == [None]


async def test_TR_17_trust_from_a_base_http_middleware(engine: AsyncEngine) -> None:
    app = FastAPI()

    async def auth(request: Request, call_next: Callable[[Request], Awaitable[Response]]) -> Any:
        assert trust_current_request()
        return await call_next(request)

    app.add_middleware(BaseHTTPMiddleware, dispatch=auth)

    @app.get("/one")
    async def one() -> None:
        async with engine.connect() as conn:
            await conn.execute(text("SELECT :n AS a"), {"n": 1})

    install(app, engine, service="one", authorize=allow)
    async with client(app) as c:
        await c.get("/one", headers={"X-Request-Id": "R"})
        assert await attributed(app, "R") == {"select ? as a": 1}


async def test_TR_18_anonymous_ids_cost_a_counter(engine: AsyncEngine) -> None:
    app, run = host(engine)

    @app.get("/one")
    async def one() -> None:
        await run("a")

    async with client(app) as c:
        for k in range(2_000):
            await c.get("/one", headers={"X-Request-Id": f"R{k}"})
        recorder = runtime_of(app).recorder
        assert (recorder.untrusted_statements, recorder.dropped_request_ids) == (2_000, 0)
        assert await recorded(app) == {"select ? as a": 2_000}


async def test_TR_19_a_host_shaped_like_inkthread(engine: AsyncEngine) -> None:
    app = inkthread_host(engine)
    async with client(app) as c:
        await c.get("/work", headers={"X-Request-Id": "OURS"} | PLATFORM)
        await c.get("/work", headers={"X-Request-Id": "THEIRS"})
        assert await attributed(app, "OURS") == {
            "select cast(? as int) as first": 2,
            "select cast(? as int) as second": 1,
        }
        assert await attributed(app, "THEIRS") == {}
        assert (await c.get("/_slowquery/queries")).status_code == 403
        assert (await c.get("/_slowquery/queries", headers=PLATFORM)).status_code == 200
    with pytest.raises(TypeError, match="trust_request"):
        inkthread_host(engine, trust_request=authorize)


async def test_a_tag_belongs_to_its_request_only(engine: AsyncEngine) -> None:
    """Trust never leaks to the next request, nor out of a scope."""
    app, run = host(engine)

    @app.get("/trusting")
    async def trusting() -> None:
        trust_current_request()

    async with client(app) as c:
        await c.get("/trusting", headers={"X-Request-Id": "R"})
        await c.get("/three", headers={"X-Request-Id": "R"})
        assert await attributed(app, "R") == {}
        with request_scope("A"):
            contextvars.copy_context().run(trust_current_request)
        await run("outside")
        assert await attributed(app, "A") == {}


# ---------------------------------------------------------------------------
# The cap on new ids (BD-06)
# ---------------------------------------------------------------------------


def test_BD_06_a_flush_window_takes_256_new_ids() -> None:
    recorder = Recorder(threshold_ms=1.0)
    for k in range(257):
        recorder.observe("a" * 16, "select ?", 5.0, f"R{k}", "select")
    recorder.observe("a" * 16, "select ?", 5.0, "R0", "select")  # a known id still adds up
    assert recorder.dropped_request_ids == 1
    batch = recorder.drain()
    assert len({rid for rid, _ in batch.requests}) == 256
    assert batch.requests[("R0", "a" * 16)].calls == 2
    assert batch.fingerprints["a" * 16].calls == 258  # the statement itself counts
    assert [s.request_id for s in batch.samples][255:] == ["R255", None, "R0"]
    assert batch.dropped == 1
    recorder.observe("a" * 16, "select ?", 5.0, "R256", "select")  # a new window
    assert recorder.dropped_request_ids == 1
    assert list(recorder.drain().requests) == [("R256", "a" * 16)]


# ---------------------------------------------------------------------------
# N+1 per request (RU-37 to RU-43)
# ---------------------------------------------------------------------------


def looping(engine: AsyncEngine, **options: Any) -> FastAPI:
    app, run = host(engine, **options)

    @app.get("/loop/{calls}")
    async def loop(calls: int, flush_after: int = 0) -> None:
        for k in range(calls):
            if k and k == flush_after:
                await runtime_of(app).flush()
            await run("child")

    @app.get("/insert/{calls}")
    async def insert(calls: int) -> None:
        async with engine.begin() as conn:
            await conn.execute(text("CREATE TABLE IF NOT EXISTS t (n int)"))
            for k in range(calls):
                await conn.execute(text("INSERT INTO t (n) VALUES (:n)"), {"n": k})

    return app


async def advice(app: FastAPI) -> list[tuple[str, str, str, str]]:
    from slowquery_detective.store import ListQuery

    page = await runtime_of(app).read(lambda s: s.list_queries("one", ListQuery(limit=500)))
    return [
        (row.fingerprint, s.rule_name, s.origin, s.verification.status)
        for row in page.items
        for s in row.suggestions
    ]


def trusted(_: Request) -> bool:
    return True


FOUND = [("select ? as child", "n_plus_one", "traffic", "not_applicable")]


@pytest.mark.parametrize(("calls", "found"), [(10, FOUND), (9, [])])
async def test_RU_37_RU_38_one_request_repeats_a_select(
    engine: AsyncEngine, calls: int, found: list[Any]
) -> None:
    app = looping(engine, trust_request=trusted)
    async with client(app) as c:
        await c.get(f"/loop/{calls}", headers={"X-Request-Id": "R"})
        assert await advice(app) == found
        view = await runtime_of(app).request_view("R", limit=10)
        assert [(s.calls, s.n_plus_one) for s in view.statements] == [(calls, bool(found))]


async def test_RU_39_an_untrusted_request_proves_nothing(engine: AsyncEngine) -> None:
    app = looping(engine)
    async with client(app) as c:
        await c.get("/loop/50", headers={"X-Request-Id": "R"})
        assert await advice(app) == []


async def test_RU_40_fifty_requests_with_one_call_each_are_no_n_plus_one(
    engine: AsyncEngine,
) -> None:
    app = looping(engine, trust_request=trusted)
    async with client(app) as c:
        for k in range(50):
            await c.get("/loop/1", headers={"X-Request-Id": f"R{k}"})
        assert await advice(app) == []


async def test_RU_41_repeated_writes_are_no_n_plus_one(engine: AsyncEngine) -> None:
    app = looping(engine, trust_request=trusted)
    async with client(app) as c:
        await c.get("/insert/20", headers={"X-Request-Id": "R"})
        assert await advice(app) == []
        view = await runtime_of(app).request_view("R", limit=10)
        assert {s.kind: s.n_plus_one for s in view.statements}["insert"] is False


async def test_RU_42_a_request_split_by_a_flush_is_marked_in_its_view(engine: AsyncEngine) -> None:
    app = looping(engine, trust_request=trusted)
    async with client(app) as c:
        await c.get("/loop/12", params={"flush_after": 6}, headers={"X-Request-Id": "R"})
        assert await advice(app) == []  # neither half reaches ten
        view = await runtime_of(app).request_view("R", limit=10)
        assert [(s.calls, s.n_plus_one) for s in view.statements] == [(12, True)]


async def test_RU_43_the_next_request_confirms_the_same_finding(engine: AsyncEngine) -> None:
    app = looping(engine, trust_request=trusted)
    clock = [datetime(2026, 12, 28, tzinfo=UTC).timestamp()]
    runtime_of(app)._clock = lambda: clock[0]
    async with client(app) as c:
        await c.get("/loop/10", headers={"X-Request-Id": "R1"})
        [first] = (await runtime_of(app).request_view("R1", limit=10)).statements
        clock[0] += 60
        await c.get("/loop/15", headers={"X-Request-Id": "R2"})
        [second] = (await runtime_of(app).request_view("R2", limit=10)).statements
    [before], [after] = first.suggestions, second.suggestions
    assert after.first_seen == before.first_seen == before.last_confirmed_at
    assert (after.last_confirmed_at - before.last_confirmed_at).total_seconds() == 60
    assert "15 times" in after.rationale
    assert "R1" not in before.rationale + after.rationale
