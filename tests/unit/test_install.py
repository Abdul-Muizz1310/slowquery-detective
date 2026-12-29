"""The ``install()`` contract: spec 07 cases 1 to 6, spec 08 sections 4.3 and 15.6.

Cases API-07 to API-10, API-12, API-20, API-21, API-24 and API-31.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager
from importlib import metadata
from types import SimpleNamespace
from typing import Any, cast

import httpx
import pytest
from fastapi import FastAPI, Request
from sqlalchemy import event
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

import slowquery_detective.hooks as hooks_mod
from slowquery_detective import (
    InMemoryStoreWriter,
    PostgresStoreWriter,
    SlowquerySettings,
    __version__,
    install,
)
from slowquery_detective.core.fingerprint import fingerprint
from slowquery_detective.core.rules import default_rules
from slowquery_detective.core.rules.base import RuleContext, Suggestion
from slowquery_detective.explain import OUTCOMES
from slowquery_detective.hooks import Observation
from slowquery_detective.store import ListQuery
from slowquery_detective.tagging import RequestIdMiddleware
from tests.unit.test_explain_worker import FakeEngine

# Port 1 is never listening: any accidental connection attempt fails loudly.
UNREACHABLE = "postgresql+asyncpg://u:p@127.0.0.1:1/db"


@pytest.fixture()
def engine() -> Iterator[AsyncEngine]:
    eng = create_async_engine(UNREACHABLE)
    yield eng
    hooks_mod.detach(eng)


async def _allow(_request: Request) -> bool:
    return True


def _trust(_request: Request) -> bool:
    return True


def _rule(**over: Any) -> Any:
    return SimpleNamespace(**{"name": "my_rule", "apply": lambda ctx: None} | over)


TRUST_ALL = SlowquerySettings(trust_all_request_ids=True)


def _kwargs(**over: Any) -> dict[str, Any]:
    base: dict[str, Any] = {"service": "paper-trail"}
    base.update(over)
    return base


# ---------------------------------------------------------------------------
# Case 1 — argument contract
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("over", "exc"),
    [
        ({"service": ""}, ValueError),
        ({"service": "Paper-Trail"}, ValueError),
        ({"service": "-lead"}, ValueError),
        ({"service": "a" * 65}, ValueError),
        ({"service": "has space"}, ValueError),
        ({"threshold_ms": 0}, ValueError),
        ({"threshold_ms": -5}, ValueError),
        ({"threshold_ms": True}, TypeError),
        ({"threshold_ms": 1.5}, TypeError),
        ({"sample_rate": -0.01}, ValueError),
        ({"sample_rate": 1.01}, ValueError),
        ({"sample_rate": float("nan")}, ValueError),
        ({"retention_s": 0}, ValueError),
        ({"retention_s": False}, TypeError),
        ({"retention_s": 60.0}, TypeError),
        ({"store_url": UNREACHABLE, "store": InMemoryStoreWriter()}, ValueError),
        ({"store_url": "sqlite+aiosqlite:///x.db"}, ValueError),
        ({"store_url": "mysql://u:p@h/db"}, ValueError),
        ({"mount_path": ""}, ValueError),
        ({"mount_path": "_slowquery"}, ValueError),
        ({"mount_path": "/_slowquery/"}, ValueError),
        ({"mount_path": "/"}, ValueError),
        ({"mount_path": "/a b"}, ValueError),
        ({"mount_path": "/a//b"}, ValueError),
        ({"authorize": "yes"}, TypeError),
        ({"enable_llm": True}, ValueError),  # no key and no models
        ({"llm_config": {"api_key": "k"}}, TypeError),
        ({"threshold_ms": 600_001}, ValueError),
        ({"retention_s": 59}, ValueError),
        ({"store": object()}, TypeError),
        ({"trust_request": "yes"}, TypeError),
        ({"trust_request": _allow}, TypeError),
        ({"trust_request": _trust, "settings": TRUST_ALL}, ValueError),
        ({"rules": 5}, TypeError),
        ({"rules": "rules"}, TypeError),
        ({"rules": [object()]}, TypeError),
        ({"rules": [_rule(name="Bad Name")]}, TypeError),
        ({"rules": [_rule(name="a" * 49)]}, TypeError),
        ({"rules": [_rule(apply=None)]}, TypeError),
        ({"rules": [_rule(), _rule()]}, ValueError),
        ({"settings": {"threshold_ms": 5}}, TypeError),
        ({"explain_url": "x"}, TypeError),
    ],
)
def test_01_API_07_API_21_invalid_arguments_are_rejected(
    engine: AsyncEngine, over: dict[str, Any], exc: type[Exception]
) -> None:
    app = FastAPI()
    with pytest.raises(exc):
        install(app, engine, **_kwargs(**over))
    # Nothing was wired on a rejected call, and the engine is still free.
    assert not getattr(app.state, "slowquery_installed", False)
    assert not hasattr(app.state, "slowquery")
    assert app.user_middleware == []
    assert not getattr(engine.sync_engine, "_slowquery_attached", False)
    install(app, engine, service="ok")


@pytest.mark.parametrize("url", ["mysql://u:zqpass@h/db", "zqpass", "postgresql://u:zqpass"])
def test_API_07_a_rejected_store_url_is_not_repeated(engine: AsyncEngine, url: str) -> None:
    with pytest.raises(ValueError) as caught:
        install(FastAPI(), engine, service="x", store_url=url)
    assert "zqpass" not in str(caught.value) + repr(caught.value)
    assert "store_url" in str(caught.value)


def test_API_11_a_bad_variable_stops_the_install(
    engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("SLOWQUERY_THRESHOLD_MS", "abc")
    with pytest.raises(ValueError, match="SLOWQUERY_THRESHOLD_MS"):
        install(FastAPI(), engine, service="x")


def test_API_12_a_misspelled_variable_is_named_once(
    engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.setenv("SLOWQUERY_THRESHHOLD_MS", "zq5")
    with caplog.at_level(logging.WARNING):
        install(FastAPI(), engine, service="x")
    [record] = caplog.records
    assert record.getMessage() == "slowquery_detective.settings.unknown_variables"
    assert record.names == ["SLOWQUERY_THRESHHOLD_MS"]  # type: ignore[attr-defined]
    assert "zq5" not in str(vars(record))


def test_01_service_is_required(engine: AsyncEngine) -> None:
    with pytest.raises(TypeError):
        install(FastAPI(), engine)  # type: ignore[call-arg]


def test_01_none_and_wrong_types_for_app_and_engine(engine: AsyncEngine) -> None:
    with pytest.raises(ValueError):
        install(None, engine, service="x")  # type: ignore[arg-type]
    with pytest.raises(ValueError):
        install(FastAPI(), None, service="x")  # type: ignore[arg-type]
    with pytest.raises(TypeError):
        install(object(), engine, service="x")  # type: ignore[arg-type]
    with pytest.raises(TypeError):
        install(FastAPI(), engine.sync_engine, service="x")  # type: ignore[arg-type]


# ---------------------------------------------------------------------------
# Case 2 / 3 — wiring and idempotency
# ---------------------------------------------------------------------------


async def _status(app: FastAPI, path: str) -> int:
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://t") as client:
            return (await client.get(path)).status_code


async def test_02_valid_install_wires_middleware_routes_and_hooks(engine: AsyncEngine) -> None:
    app = FastAPI()
    install(app, engine, service="paper-trail", authorize=_allow, mount_path="/obs/sq")
    assert app.state.slowquery_installed is True
    assert [m.cls for m in app.user_middleware] == [RequestIdMiddleware]
    assert engine.sync_engine._slowquery_attached is True
    # The library's routes stay out of the host's OpenAPI document.
    assert not any("/obs/sq" in p for p in app.openapi()["paths"])
    assert await _status(app, "/obs/sq/queries") == 200
    assert await _status(app, "/obs/sq/queries/0123456789abcdef") == 404
    assert await _status(app, "/_slowquery/queries") == 404


def test_03_API_08_second_install_warns_and_changes_nothing(
    engine: AsyncEngine, caplog: pytest.LogCaptureFixture
) -> None:
    app = FastAPI()
    first = install(app, engine, service="paper-trail")
    routes_before = len(app.routes)
    listeners = engine.sync_engine._slowquery_listeners
    with caplog.at_level(logging.WARNING, logger="slowquery_detective.fastapi"):
        assert install(app, engine, service="paper-trail", mount_path="/other") is first
    assert app.state.slowquery is first
    assert caplog.messages == ["slowquery_detective.install.already_installed"]
    assert len(app.routes) == routes_before
    assert len(app.user_middleware) == 1
    assert engine.sync_engine._slowquery_listeners is listeners
    before, after, _err = listeners
    assert event.contains(engine.sync_engine, "after_cursor_execute", after)


# ---------------------------------------------------------------------------
# Case 4 — store selection
# ---------------------------------------------------------------------------


def test_04_default_store_is_in_memory(engine: AsyncEngine) -> None:
    app = FastAPI()
    assert isinstance(install(app, engine, service="paper-trail").store, InMemoryStoreWriter)


def test_04_injected_store_is_used_as_given(engine: AsyncEngine) -> None:
    app = FastAPI()
    store = InMemoryStoreWriter()
    assert install(app, engine, service="paper-trail", store=store).store is store


def test_04_store_url_selects_postgres_without_connecting(engine: AsyncEngine) -> None:
    app = FastAPI()
    store = install(
        app,
        engine,
        service="paper-trail",
        store_url="postgres://u:p@127.0.0.1:1/db?sslmode=disable",
    ).store
    assert isinstance(store, PostgresStoreWriter)
    assert store.url.startswith("postgresql+asyncpg://")


def test_04_a_given_store_wins_over_the_environment(
    engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("SLOWQUERY_STORE_URL", "postgres://u:p@127.0.0.1:1/db")
    assert isinstance(install(FastAPI(), engine, service="a").store, PostgresStoreWriter)
    store = InMemoryStoreWriter()
    other = create_async_engine(UNREACHABLE)
    assert install(FastAPI(), other, service="b", store=store).store is store
    hooks_mod.detach(other)


# ---------------------------------------------------------------------------
# Settings: argument, object, environment, default (API-09)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("argument", "field", "values"),
    [
        ("threshold_ms", "threshold_ms", (100, 1, 2, 3)),
        ("sample_rate", "sample_rate", (1.0, 0.1, 0.2, 0.0)),
        ("retention_s", "retention_s", (604_800, 61, 62, 63)),
        ("mount_path", "mount_path", ("/_slowquery", "/env", "/object", "/argument")),
    ],
)
def test_API_09_the_closest_value_wins(
    monkeypatch: pytest.MonkeyPatch, argument: str, field: str, values: tuple[Any, ...]
) -> None:
    default, env, given, explicit = values

    def effective(**options: Any) -> Any:
        engine = create_async_engine(UNREACHABLE)
        settings = install(FastAPI(), engine, service="x", **options).settings
        hooks_mod.detach(engine)
        return getattr(settings, field)

    assert effective() == default
    settings = SlowquerySettings(**{field: given})
    monkeypatch.setenv(f"SLOWQUERY_{field.upper()}", str(env))
    assert effective() == env
    assert effective(settings=settings) == given
    assert effective(settings=settings, **{argument: explicit}) == explicit


def test_the_settings_reach_the_runtime(engine: AsyncEngine) -> None:
    settings = SlowquerySettings(
        flush_interval_s=7.0,
        max_request_ids_per_flush=3,
        explain_enabled=False,
        n_plus_one_min_calls=4,
        verify_max_candidates=9,
        retention_s=99,
    )
    detective = install(FastAPI(), engine, service="x", settings=settings)
    assert detective.settings == settings
    runtime = detective._runtime
    assert runtime is not None
    assert (runtime._flush_interval_s, runtime._retention_s) == (7.0, 99)
    assert runtime.recorder._max_request_ids == 3
    assert runtime.worker.state == "disabled_setting"
    assert runtime.worker.verifier.settings == settings.verify_settings()
    assert runtime._rule_settings == runtime.worker._rule_settings == settings.rule_settings()
    assert runtime._rules == ()  # explain_enabled=False runs no rules at all


async def test_EX_08_EX_14_the_variables_of_explain(
    engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("SLOWQUERY_EXPLAIN_URL", "mysql://u:zqpass@h/db")
    with pytest.raises(ValueError, match="SLOWQUERY_EXPLAIN_URL.*'mysql'") as caught:
        install(FastAPI(), engine, service="x")
    assert "zqpass" not in str(caught.value)
    monkeypatch.setenv("SLOWQUERY_EXPLAIN_URL", "postgres://u:p@replica/db")
    monkeypatch.setenv("SLOWQUERY_EXPLAIN_ENABLED", "false")
    app = FastAPI()
    detective = install(app, engine, service="x")
    assert (await detective.status()).explain.state == "disabled_setting"
    assert detective._runtime is not None
    detective._runtime.observe(
        Observation(fingerprint("SELECT 1"), 900.0, "SELECT 1", (), False, None)
    )
    assert (await detective.status()).explain.queue_depth == 0

    monkeypatch.setenv("SLOWQUERY_EXPLAIN_ENABLED", "true")
    other = create_async_engine(UNREACHABLE)
    runtime = install(FastAPI(), other, service="y")._runtime
    assert runtime is not None
    await runtime.worker.open()
    explain_engine = runtime.worker.explain_engine
    assert explain_engine is not None and explain_engine.url.host == "replica"
    await runtime.worker.close()
    hooks_mod.detach(other)


# ---------------------------------------------------------------------------
# The kill switch (API-10) and status (API-24)
# ---------------------------------------------------------------------------


@asynccontextmanager
async def _client(app: FastAPI) -> AsyncIterator[httpx.AsyncClient]:
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://t") as client:
            yield client


async def test_API_10_the_kill_switch(
    engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.setenv("SLOWQUERY_ENABLED", "false")
    app = FastAPI()
    with caplog.at_level(logging.INFO):
        detective = install(
            app, engine, service="off", authorize=_allow, store_url="postgres://u:p@127.0.0.1:1/db"
        )
    assert (detective.enabled, detective.store) == (False, None)
    assert app.state.slowquery is detective and app.state.slowquery_installed is True
    assert not hooks_mod.is_attached(engine)
    assert app.user_middleware == []
    assert caplog.records == []
    await detective.flush()
    async with _client(app) as c:
        tasks = {task.get_name() for task in asyncio.all_tasks()}
        assert not tasks & {"slowquery-flush", "ExplainWorker"}  # the lifespan is the host's own
        status = await c.get("/_slowquery/v1/status")
        assert status.status_code == 200
        body = status.json()
        for path in ("/queries", "/queries/0123456789abcdef", "/queries?request_id=R"):
            answer = await c.get(f"/_slowquery{path}")
            assert (answer.status_code, answer.json()) == (503, {"detail": "disabled"})
    assert body["enabled"] is False
    assert body["store"]["state"] == body["explain"]["state"] == "disabled"
    assert body["explain"]["hypopg"] == body["llm"]["state"] == "disabled"
    assert body["service"] == "off"


async def test_API_10_a_disabled_library_still_checks_the_caller(
    engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("SLOWQUERY_ENABLED", "false")
    app = FastAPI()
    install(app, engine, service="off")
    async with _client(app) as c:
        for path in ("/v1/status", "/queries"):
            assert (await c.get(f"/_slowquery{path}")).status_code == 403


async def test_API_24_the_handle_and_the_route_say_the_same(engine: AsyncEngine) -> None:
    app = FastAPI()
    settings = SlowquerySettings(threshold_ms=42, n_plus_one_min_calls=7, retention_s=77)
    detective = install(app, engine, service="one", authorize=_allow, settings=settings)
    before = await detective.status()
    assert (before.store.state, before.store.schema_version) == ("starting", None)
    async with _client(app) as c:
        runtime = detective._runtime
        assert runtime is not None
        runtime.recorder.observe("a" * 16, "select ?", 1.0, "R", "select")
        runtime.recorder.observe("a" * 16, "select ?", 1.0, None, "select", untrusted=True)
        runtime.recorder.observe("a" * 16, "select ?", -1.0, None, "select")
        pending = await detective.status()
        assert pending.recorder.pending_fingerprints == 1
        await detective.flush()
        status = await detective.status()
        assert (await c.get("/_slowquery/v1/status")).json() == status.model_dump(mode="json")
    assert status.model_dump(
        mode="json", exclude={"store": {"last_flush_at", "last_sweep_at"}}
    ) == {
        "api_version": "1",
        "library_version": __version__,
        "fingerprint_scheme": 2,
        "service": "one",
        "enabled": True,
        "store": {
            "kind": "memory",
            "state": "ready",
            "schema_version": None,
            "retention_s": 77,
        },
        "explain": {
            "state": "enabled",
            "hypopg": "unknown",
            "hypopg_version": None,
            "queue_depth": 0,
            "processed": 0,
            "dropped": 0,
            "outcomes": dict.fromkeys(OUTCOMES, 0),
        },
        "recorder": {"dropped_observations": 1, "pending_fingerprints": 0},
        "request_ids": {
            "trust": "manual",
            "untrusted_statements": 1,
            "dropped_request_ids": 0,
        },
        "rules": {"names": [r.name for r in default_rules()], "failures": 0},
        "llm": {"state": "disabled", "calls_this_hour": 0, "calls_per_hour": None},
        "thresholds": {"threshold_ms": 42, "n_plus_one_min_calls": 7},
    }
    assert status.store.last_flush_at is not None and status.store.last_sweep_at is not None


@pytest.mark.parametrize(
    ("options", "trust"),
    [
        ({}, "manual"),
        ({"trust_request": _trust}, "hook"),
        ({"settings": TRUST_ALL}, "all"),
    ],
)
async def test_the_status_names_the_source_of_trust(
    engine: AsyncEngine, options: dict[str, Any], trust: str
) -> None:
    status = await install(FastAPI(), engine, service="one", **options).status()
    assert status.request_ids.trust == trust


async def test_the_status_of_a_store_that_is_down(engine: AsyncEngine) -> None:
    class Down(InMemoryStoreWriter):
        broken = True

        async def start(self) -> None:
            if self.broken:
                raise ConnectionRefusedError

        async def write_batch(self, *_: Any) -> None:
            if self.broken:
                raise ConnectionResetError

    store = Down()
    app = FastAPI()
    detective = install(app, engine, service="one", store=store)
    runtime = detective._runtime
    assert runtime is not None
    clock = [0.0]
    runtime._backoff._now = lambda: clock[0]

    async def state() -> str:
        return (await detective.status()).store.state

    async with app.router.lifespan_context(app):
        assert await state() == "backoff"
        clock[0] = 1.0
        assert await state() == "unavailable"  # the next flush or read may try again
        store.broken = False
        assert await runtime.ensure_ready()
        assert await state() == "ready"
        store.broken = True
        runtime.recorder.observe("a" * 16, "select ?", 1.0, None, "select")
        await detective.flush()
        assert await state() == "unavailable"
        store.broken = False
        await detective.flush()
        assert await state() == "ready"


# ---------------------------------------------------------------------------
# Rules (API-20)
# ---------------------------------------------------------------------------


async def test_API_20_a_custom_rule_fires_and_a_broken_one_is_counted(
    engine: AsyncEngine, caplog: pytest.LogCaptureFixture
) -> None:
    class MyRule:
        name = "my_rule"

        def apply(self, ctx: RuleContext) -> Suggestion | None:
            if ctx.plan is None:
                return None
            return Suggestion(
                kind="partition", rule_name=self.name, source="rules", rationale="x", confidence=0.5
            )

    class Broken:
        name = "broken_rule"

        def apply(self, ctx: RuleContext) -> Suggestion | None:
            raise RuntimeError("zq")

    app = FastAPI()
    detective = install(
        app, engine, service="one", rules=(*default_rules(), MyRule(), Broken()), threshold_ms=1
    )
    runtime = detective._runtime
    assert runtime is not None and detective.store is not None
    runtime.worker._engine_factory = lambda *_: cast(AsyncEngine, FakeEngine())
    for name in ("a", "b"):
        sql = f"SELECT {name} FROM t WHERE x = $1"
        runtime.observe(Observation(fingerprint(sql), 50.0, sql, (1,), False, None))
        await runtime.worker.process_pending()
    await detective.flush()
    page = await detective.store.list_queries("one", ListQuery())
    assert [[s.rule_name for s in row.suggestions] for row in page.items] == [["my_rule"]] * 2
    status = await detective.status()
    assert status.rules.names == (*(r.name for r in default_rules()), "my_rule", "broken_rule")
    assert status.rules.failures == 2
    failures = [r for r in caplog.records if r.getMessage() == "slowquery_detective.rules.failure"]
    assert [(r.rule_name, r.error) for r in failures] == [("broken_rule", "RuntimeError")]  # type: ignore[attr-defined]


# ---------------------------------------------------------------------------
# One engine, one app (API-31)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("a_enabled", [True, False])
async def test_API_31_an_engine_belongs_to_the_first_app(a_enabled: bool) -> None:
    engine = create_async_engine("postgresql+asyncpg://u:zqpass@127.0.0.1:1/db")
    a = FastAPI()
    detective = install(
        a, engine, service="service-a", settings=SlowquerySettings(enabled=a_enabled)
    )

    def b_is_refused(enabled: bool) -> None:
        b = FastAPI()
        lifespan, routes = b.router.lifespan_context, len(b.routes)
        with pytest.raises(ValueError, match="service-a") as caught:
            install(b, engine, service="service-b", settings=SlowquerySettings(enabled=enabled))
        shown = str(caught.value) + repr(caught.value)
        assert "zqpass" not in shown and "127.0.0.1" not in shown
        assert b.user_middleware == [] and len(b.routes) == routes
        assert b.router.lifespan_context is lifespan
        assert not hasattr(b.state, "slowquery") and not hasattr(b.state, "slowquery_installed")

    listeners = getattr(engine.sync_engine, "_slowquery_listeners", None)
    b_is_refused(True)
    b_is_refused(False)
    assert getattr(engine.sync_engine, "_slowquery_listeners", None) is listeners
    assert hooks_mod.is_attached(engine) is a_enabled
    async with a.router.lifespan_context(a):
        b_is_refused(True)
    b_is_refused(True)
    b_is_refused(False)
    assert a.state.slowquery is detective
    assert len(a.user_middleware) == int(a_enabled)
    hooks_mod.detach(engine)


def test_API_31_a_failed_install_leaves_the_engine_free(engine: AsyncEngine) -> None:
    """The driver of this URL is not installed, which shows after the arguments were checked."""
    app = FastAPI()
    with pytest.raises(ModuleNotFoundError, match="psycopg"):
        install(app, engine, service="a", store_url="postgresql+psycopg://u:p@h/db")
    assert not hasattr(app.state, "slowquery") and app.user_middleware == []
    install(FastAPI(), engine, service="b")


# ---------------------------------------------------------------------------
# Case 5 — install after start
# ---------------------------------------------------------------------------


async def test_05_install_after_the_app_started_raises(engine: AsyncEngine) -> None:
    app = FastAPI()

    @app.get("/ping")
    async def ping() -> dict[str, str]:
        return {"ok": "1"}

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://t") as client:
        assert (await client.get("/ping")).status_code == 200
    with pytest.raises(RuntimeError, match="before the app serves"):
        install(app, engine, service="paper-trail")
    install(FastAPI(), engine, service="other")  # the engine is still free
    hooks_mod.detach(engine)
    assert not getattr(app.state, "slowquery_installed", False)
    assert not getattr(engine.sync_engine, "_slowquery_attached", False)


# ---------------------------------------------------------------------------
# Public surface
# ---------------------------------------------------------------------------


def test_public_surface() -> None:
    import slowquery_detective as sd

    assert sd.__version__ == metadata.version("slowquery-detective")
    assert set(sd.__all__) == {
        "Detective",
        "InMemoryStoreWriter",
        "LlmConfig",
        "MissingExtraError",
        "PostgresStoreWriter",
        "QueryDetail",
        "QueryRow",
        "Rule",
        "RuleContext",
        "SlowquerySettings",
        "StoreWriter",
        "Suggestion",
        "SuggestionOut",
        "__version__",
        "current_request_id",
        "default_rules",
        "install",
        "request_scope",
        "trust_current_request",
    }
    assert not hasattr(sd, "dashboard_router")
