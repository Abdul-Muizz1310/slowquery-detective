"""``install()`` — validation and wiring. See ``docs/specs/07-fleet-observability.md``.

``install(app, engine, service=...)`` checks every argument before it touches
anything, then:

1. picks the store (``store``, else ``PostgresStoreWriter(store_url)``, else
   the in-memory store);
2. builds the ring buffer, recorder, EXPLAIN worker and runtime;
3. adds the request-tagging ASGI middleware;
4. mounts the read routes at ``mount_path`` behind ``authorize``;
5. wraps the app's lifespan so the runtime starts after the host's startup and
   stops before the host's shutdown (Starlette 1.x has no
   ``add_event_handler``; upstreamed from slowquery-demo-backend's shim 1);
6. attaches the SQLAlchemy hooks with ``runtime.observe`` as the callback.

It must run before the app serves its first request or lifespan event.

The read routes (merged from the 0.2 ``router`` module, spec 07 §Routes, cases
23-26) depend on the host's ``authorize`` hook. No hook means 403: the library
never decides on its own that a caller may read a service's query log. The 0.1
static shared secret (``SLOWQUERY_PLATFORM_TOKEN`` / ``X-Platform-Token``) is
gone; a host that wants a token check puts it in the hook. Authorization is a
router-level dependency, so FastAPI runs it before it validates query
parameters and an unauthorized caller gets 403, never 422.
"""

from __future__ import annotations

import inspect
import logging
import math
import os
import re
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from typing import Annotated, Any, Final, TypeVar

import httpx
from fastapi import APIRouter, Depends, FastAPI, HTTPException, Query, Request
from pydantic import AwareDatetime
from sqlalchemy.ext.asyncio import AsyncEngine
from starlette.exceptions import HTTPException as StarletteHTTPException
from starlette.types import Scope

import slowquery_detective.hooks as hooks
from slowquery_detective.buffer import RingBuffer
from slowquery_detective.core import default_rules
from slowquery_detective.core.rules.base import Suggestion
from slowquery_detective.core.schemas import (
    QueryDetail,
    QueryRow,
    legacy_detail,
    legacy_request_row,
    legacy_row,
)
from slowquery_detective.explain import ExplainerCallable, ExplainWorker
from slowquery_detective.llm_explainer import LlmConfig
from slowquery_detective.llm_explainer import explain as llm_explain
from slowquery_detective.logs import RateLimitedLog
from slowquery_detective.pg_store import PostgresStoreWriter
from slowquery_detective.recorder import Recorder
from slowquery_detective.runtime import Runtime, StoreUnavailableError
from slowquery_detective.store import InMemoryStoreWriter, ListQuery, StoreWriter
from slowquery_detective.tagging import REQUEST_ID_PATTERN, RequestIdMiddleware

_LOG = logging.getLogger("slowquery_detective.fastapi")

Authorize = Callable[[Request], Awaitable[bool]]
TrustRequest = Callable[[Request], bool]
"""Synchronous: it runs inside the SQLAlchemy listener, which cannot await."""
_T = TypeVar("_T")

_FINGERPRINT_ID: Final = re.compile(r"[0-9a-f]{16}")
MAX_REQUEST_STATEMENTS: Final = 500


def build_router(runtime: Runtime, authorize: Authorize | None) -> APIRouter:
    """The two read routes for one installed runtime."""

    async def _authorized(request: Request) -> None:
        if authorize is None:
            raise HTTPException(status_code=403, detail="forbidden")
        try:
            verdict: object = authorize(request)
            if inspect.isawaitable(verdict):
                verdict = await verdict
        except StarletteHTTPException:  # FastAPI's HTTPException is a subclass
            raise
        except Exception as exc:
            # Class only: a verifier's message may quote the credential.
            _LOG.warning("slowquery.router.authorize_failed", extra={"error": type(exc).__name__})
            raise HTTPException(status_code=403, detail="forbidden") from None
        if verdict is not True:
            raise HTTPException(status_code=403, detail="forbidden")

    async def _answer(read: Awaitable[_T]) -> _T:
        try:
            return await read
        except StoreUnavailableError:
            raise HTTPException(status_code=503, detail="slowquery store unavailable") from None

    router = APIRouter(dependencies=[Depends(_authorized)], include_in_schema=False)

    @router.get("/queries", response_model=list[QueryRow])
    async def list_queries(
        request_id: Annotated[str | None, Query(pattern=REQUEST_ID_PATTERN)] = None,
        since: Annotated[AwareDatetime | None, Query()] = None,
        limit: Annotated[int, Query(ge=1, le=500)] = 50,
    ) -> list[QueryRow]:
        service = runtime.service
        if request_id is None:
            query = ListQuery(since=since, limit=limit)
            page = await _answer(runtime.read(lambda s: s.list_queries(service, query)))
            return [legacy_row(row) for row in page.items]
        view = await _answer(runtime.request_view(request_id, limit=MAX_REQUEST_STATEMENTS))
        rows = [
            legacy_request_row(s) for s in view.statements if since is None or s.last_seen >= since
        ]
        return sorted(rows, key=lambda row: (-row.total_ms, row.id))[:limit]

    @router.get("/queries/{fingerprint_id}", response_model=QueryDetail)
    async def query_detail(fingerprint_id: str) -> QueryDetail:
        if _FINGERPRINT_ID.fullmatch(fingerprint_id) is None:
            raise HTTPException(status_code=404, detail="not found")
        detail = await _answer(runtime.read(lambda s: s.get_query(runtime.service, fingerprint_id)))
        if detail is None:
            raise HTTPException(status_code=404, detail="not found")
        return legacy_detail(detail.query, detail.plan, detail.recent_samples)

    return router


_INSTALLED_ATTR: Final = "slowquery_installed"
_SERVICE_RE: Final = re.compile(r"[a-z0-9][a-z0-9_-]{0,63}")
_MOUNT_RE: Final = re.compile(r"(/[A-Za-z0-9._~-]+)+")


def _trust(hook: TrustRequest) -> Callable[[Scope], bool]:
    """The host's hook as the tagger calls it. Whatever is not ``True`` trusts nothing."""
    log = RateLimitedLog(_LOG)

    def trusts(scope: Scope) -> bool:
        try:
            # A new Request each time: its state is what the host's auth layer has set by now.
            answer: object = hook(Request(scope))
        except Exception as exc:  # the class only: the message can quote a token
            log.warning(
                "slowquery_detective.trust.hook_failed", extra={"error": type(exc).__name__}
            )
            return False
        if not isinstance(answer, bool):
            log.warning(
                "slowquery_detective.trust.not_a_bool", extra={"returned": type(answer).__name__}
            )
        return answer is True

    return trusts


def _trusts_all_request_ids() -> bool:
    return os.environ.get("SLOWQUERY_TRUST_ALL_REQUEST_IDS", "").lower() in ("1", "true")


def _require_int(name: str, value: object) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{name} must be an int")
    if value <= 0:
        raise ValueError(f"{name} must be > 0")
    return value


def _validate(
    app: object,
    engine: object,
    *,
    service: object,
    threshold_ms: object,
    sample_rate: object,
    store_url: str | None,
    store: StoreWriter | None,
    authorize: object,
    mount_path: object,
    retention_s: object,
    enable_llm: bool,
    llm_config: LlmConfig | None,
    trust_request: object,
) -> None:
    if app is None:
        raise ValueError("app must not be None")
    if not isinstance(app, FastAPI):
        raise TypeError("app must be a fastapi.FastAPI")
    if engine is None:
        raise ValueError("engine must not be None")
    if not isinstance(engine, AsyncEngine):
        raise TypeError("engine must be a sqlalchemy.ext.asyncio.AsyncEngine")
    if not isinstance(service, str) or _SERVICE_RE.fullmatch(service) is None:
        raise ValueError("service must match [a-z0-9][a-z0-9_-]{0,63}")
    _require_int("threshold_ms", threshold_ms)
    _require_int("retention_s", retention_s)
    if (
        isinstance(sample_rate, bool)
        or not isinstance(sample_rate, int | float)
        or not math.isfinite(sample_rate)
        or not 0.0 <= sample_rate <= 1.0
    ):
        raise ValueError("sample_rate must be in [0.0, 1.0]")
    if store_url is not None and store is not None:
        raise ValueError("pass store_url or store, not both")
    if store is not None and not isinstance(store, StoreWriter):
        raise TypeError("store must be a StoreWriter")
    if not isinstance(mount_path, str) or _MOUNT_RE.fullmatch(mount_path) is None:
        raise ValueError("mount_path must look like /_slowquery (leading /, no trailing /)")
    if authorize is not None and not callable(authorize):
        raise TypeError("authorize must be an async callable taking the Request, or None")
    if enable_llm and llm_config is None:
        raise ValueError("enable_llm=True requires llm_config")
    if trust_request is not None:
        if not callable(trust_request):
            raise TypeError("trust_request must be a function taking the Request, or None")
        if inspect.iscoroutinefunction(trust_request) or inspect.iscoroutinefunction(
            type(trust_request).__call__
        ):
            raise TypeError("trust_request must not be async: the SQLAlchemy hook cannot await it")
        if _trusts_all_request_ids():
            raise ValueError(
                "trust_request contradicts SLOWQUERY_TRUST_ALL_REQUEST_IDS: set one of them"
            )


class _LlmClient:
    """The keep-alive HTTP client for OpenRouter, one per lifespan.

    One client is reused across cascades instead of a new TLS handshake per
    fallback. It is closed at shutdown and opened again at the next startup,
    so an app whose lifespan runs more than once keeps its LLM fallback.
    """

    def __init__(self) -> None:
        self._client: httpx.AsyncClient | None = None

    def open(self) -> httpx.AsyncClient:
        if self._client is None or self._client.is_closed:
            self._client = httpx.AsyncClient()
        return self._client

    @property
    def client(self) -> httpx.AsyncClient:
        return self.open()

    async def aclose(self) -> None:
        if self._client is not None:
            await self._client.aclose()
            self._client = None


def _llm(
    enable_llm: bool, llm_config: LlmConfig | None
) -> tuple[ExplainerCallable | None, _LlmClient | None]:
    if not enable_llm or llm_config is None:
        return None, None
    cfg = llm_config
    holder = _LlmClient()

    async def _explainer(
        canonical_sql: str, plan_json: dict[str, Any], *, fingerprint_id: str
    ) -> Suggestion | None:
        return await llm_explain(
            canonical_sql,
            plan_json,
            config=cfg,
            fingerprint_id=fingerprint_id,
            client=holder.client,
        )

    return _explainer, holder


def _wrap_lifespan(app: FastAPI, runtime: Runtime) -> None:
    host: Callable[[Any], AbstractAsyncContextManager[Any]] = app.router.lifespan_context

    @asynccontextmanager
    async def lifespan(app_: Any) -> AsyncIterator[Any]:
        async with host(app_) as state:
            await runtime.start()
            try:
                yield state
            finally:
                await runtime.stop()

    app.router.lifespan_context = lifespan


def install(
    app: FastAPI,
    engine: AsyncEngine,
    *,
    service: str,
    threshold_ms: int = 100,
    sample_rate: float = 1.0,
    store_url: str | None = None,
    store: StoreWriter | None = None,
    authorize: Authorize | None = None,
    mount_path: str = "/_slowquery",
    retention_s: int = 604_800,
    enable_llm: bool = False,
    llm_config: LlmConfig | None = None,
    trust_request: TrustRequest | None = None,
) -> None:
    """Attach slowquery-detective to a FastAPI app and its async engine.

    Fleet integration::

        from slowquery_detective import install
        install(app, engine, service="paper-trail",
                store_url=settings.database_url, authorize=verify_platform_token,
                trust_request=lambda request: request.state.principal == "bastion")

    Without ``trust_request`` an ``X-Request-Id`` header counts only after
    :func:`~slowquery_detective.trust_current_request`.
    """
    _validate(
        app,
        engine,
        service=service,
        threshold_ms=threshold_ms,
        sample_rate=sample_rate,
        store_url=store_url,
        store=store,
        authorize=authorize,
        mount_path=mount_path,
        retention_s=retention_s,
        enable_llm=enable_llm,
        llm_config=llm_config,
        trust_request=trust_request,
    )
    if getattr(app.state, _INSTALLED_ATTR, False):
        _LOG.warning("slowquery.middleware.already_installed")
        return
    if app.middleware_stack is not None:
        raise RuntimeError("install() must run before the app serves its first request")

    chosen: StoreWriter
    if store is not None:
        chosen = store
    elif store_url is not None:
        chosen = PostgresStoreWriter(store_url)
    else:
        chosen = InMemoryStoreWriter()

    buffer = RingBuffer()
    explainer, llm_client = _llm(enable_llm, llm_config)
    rules = default_rules()
    worker = ExplainWorker(engine, chosen, rules, explainer, service=service)

    def _on_start() -> None:
        # A lifespan that ran before detached the hooks and closed the client.
        if not hooks.is_attached(engine):
            hooks.attach(engine, buffer, sample_rate=float(sample_rate), on_record=runtime.observe)
        if llm_client is not None:
            llm_client.open()

    async def _on_stop() -> None:
        hooks.detach(engine)
        buffer.clear()
        if llm_client is not None:
            await llm_client.aclose()

    runtime = Runtime(
        service=service,
        store=chosen,
        recorder=Recorder(threshold_ms=threshold_ms),
        buffer=buffer,
        worker=worker,
        retention_s=retention_s,
        rules=rules,
        on_start=_on_start,
        on_stop=_on_stop,
    )

    trust_all = _trusts_all_request_ids()
    if trust_request is None and not trust_all:
        _LOG.info(
            "slowquery_detective.install.request_ids_untrusted",
            extra={
                "enable_with": "install(trust_request=...), trust_current_request(), "
                "or SLOWQUERY_TRUST_ALL_REQUEST_IDS=true"
            },
        )
    app.add_middleware(
        RequestIdMiddleware,
        exclude_prefix=mount_path,
        trust=None if trust_request is None else _trust(trust_request),
        trust_all=trust_all,
    )
    app.include_router(build_router(runtime, authorize), prefix=mount_path)
    _wrap_lifespan(app, runtime)
    hooks.attach(engine, buffer, sample_rate=float(sample_rate), on_record=runtime.observe)

    app.state.slowquery_runtime = runtime
    app.state.slowquery_store = chosen
    app.state.slowquery_worker = worker
    app.state.slowquery_buffer = buffer
    setattr(app.state, _INSTALLED_ATTR, True)
