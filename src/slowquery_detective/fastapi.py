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

Internal: not part of the public API.
"""

from __future__ import annotations

import base64
import hashlib
import inspect
import json
import logging
import math
import re
import weakref
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Annotated, Any, Final, Literal, TypeVar

from fastapi import APIRouter, Depends, FastAPI, HTTPException, Query, Request
from pydantic import AfterValidator, AwareDatetime, BaseModel, ConfigDict, Field
from sqlalchemy.ext.asyncio import AsyncEngine
from starlette.exceptions import HTTPException as StarletteHTTPException
from starlette.types import Scope

import slowquery_detective.hooks as hooks
from slowquery_detective.buffer import RingBuffer
from slowquery_detective.core import default_rules
from slowquery_detective.core.rules.base import Rule
from slowquery_detective.core.schemas import (
    QueryDetail,
    QueryDetailV1,
    QueryKind,
    QueryListV1,
    QueryRow,
    RequestViewV1,
    StatusV1,
    legacy_detail,
    legacy_request_row,
    legacy_row,
)
from slowquery_detective.detective import Detective
from slowquery_detective.errors import MissingExtraError
from slowquery_detective.explain import ExplainOptions, ExplainWorker
from slowquery_detective.llm_config import LlmConfig
from slowquery_detective.logs import RateLimitedLog
from slowquery_detective.pg_store import PostgresStoreWriter
from slowquery_detective.recorder import Recorder
from slowquery_detective.runtime import Runtime, StoreUnavailableError
from slowquery_detective.settings import (
    SlowquerySettings,
    effective_settings,
    from_environment,
    unknown_variables,
)
from slowquery_detective.store import (
    InMemoryStoreWriter,
    ListOrder,
    ListQuery,
    PageKey,
    StoreWriter,
)
from slowquery_detective.tagging import (
    REQUEST_ID_PATTERN,
    RequestIdMiddleware,
    parse_request_id,
)

if TYPE_CHECKING:
    from slowquery_detective.llm import ModelFallback

__all__: list[str] = []

_LOG = logging.getLogger("slowquery_detective.fastapi")

Authorize = Callable[[Request], bool | Awaitable[bool]]
TrustRequest = Callable[[Request], bool]
"""Synchronous: it runs inside the SQLAlchemy listener, which cannot await."""
_T = TypeVar("_T")

_FINGERPRINT_ID: Final = re.compile(r"[0-9a-f]{16}")
_MAX_BIGINT: Final = 2**63 - 1
_ALIAS_ROWS: Final = 10_000  # as many rows as the recorder takes between two writes


def _filter_digest(query: ListQuery) -> str:
    """A cursor belongs to one set of filters: this names it."""
    filters = {
        "since": None if query.since is None else query.since.isoformat(),
        "min_max_ms": query.min_max_ms,
        "has_suggestion": query.has_suggestion,
        "has_plan": query.has_plan,
        "kind": query.kind,
    }
    pairs = "\n".join(f"{name}={value}" for name, value in sorted(filters.items()))
    return hashlib.sha256(pairs.encode()).hexdigest()[:16]


def encode_cursor(key: PageKey, query: ListQuery) -> str:
    """The end of a page as base64url JSON, without padding (spec 08, section 15.1)."""
    value = key.value.isoformat() if isinstance(key.value, datetime) else key.value
    cursor = {"v": 1, "o": query.order, "k": value, "i": key.id, "f": _filter_digest(query)}
    raw = json.dumps(cursor, separators=(",", ":")).encode()
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


class _Cursor(BaseModel):
    """What a cursor must hold. ``k`` is a number, or a datetime with its offset."""

    model_config = ConfigDict(extra="forbid", strict=True)

    v: Literal[1]
    o: str
    k: int | float | str
    i: Annotated[str, Field(pattern=r"^[0-9a-f]{16}$")]
    f: str


def _in_utc(value: datetime) -> datetime:
    """The same instant in UTC, which is how both stores compare it."""
    try:
        return value.astimezone(UTC)
    except OverflowError:  # an offset takes it out of the years 1 to 9999
        raise ValueError("the time is out of range") from None


_Since = Annotated[AwareDatetime, AfterValidator(_in_utc)]


def _key(order: ListOrder, given: int | float | str) -> int | float | datetime:
    """The sort key of a cursor, as the column of ``order`` can hold it."""
    if order == "last_seen":
        if not isinstance(given, str):
            raise ValueError("the key is not a time")
        value = datetime.fromisoformat(given)
        if value.tzinfo is None:
            raise ValueError("the key has no offset")
        return _in_utc(value)
    if isinstance(given, str):
        raise ValueError("the key is not a number")
    if order == "calls":
        if not isinstance(given, int) or not 0 <= given <= _MAX_BIGINT:
            raise ValueError("the key is not a count")
        return given
    try:
        number = float(given)
    except OverflowError:
        raise ValueError("the key is too large") from None
    if not math.isfinite(number):
        raise ValueError("the key is not finite")
    return number


def decode_cursor(cursor: str, query: ListQuery) -> PageKey:
    """Read a cursor made for the same order and filters. Anything else is a ``ValueError``."""
    padded = cursor.encode("ascii") + b"=" * (-len(cursor) % 4)
    raw = base64.b64decode(padded, altchars=b"-_", validate=True)
    parsed = _Cursor.model_validate_json(raw)
    if type(json.loads(raw)["v"]) is not int:
        raise ValueError("the version is not a number")
    if (parsed.o, parsed.f) != (query.order, _filter_digest(query)):
        raise ValueError("the cursor belongs to another list")
    return PageKey(_key(query.order, parsed.k), parsed.i)


def build_router(detective: Detective, authorize: Authorize | None) -> APIRouter:
    """The routes of one install. Every one of them asks ``authorize`` first."""
    log = RateLimitedLog(_LOG)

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
            log.warning(
                "slowquery_detective.router.authorize_failed", extra={"error": type(exc).__name__}
            )
            raise HTTPException(status_code=403, detail="forbidden") from None
        if verdict is not True:
            raise HTTPException(status_code=403, detail="forbidden")

    async def _enabled() -> None:
        if not detective.enabled:
            raise HTTPException(status_code=503, detail="disabled")

    def _runtime() -> Runtime:
        assert detective._runtime is not None  # _enabled ran
        return detective._runtime

    async def _answer(read: Awaitable[_T], unavailable: str = "slowquery store unavailable") -> _T:
        try:
            return await read
        except StoreUnavailableError:
            raise HTTPException(status_code=503, detail=unavailable) from None

    router = APIRouter(dependencies=[Depends(_authorized)], include_in_schema=False)

    @router.get("/v1/status", response_model=StatusV1)
    async def status() -> StatusV1:
        return await detective.status()

    reads = [Depends(_enabled)]

    @router.get("/v1/queries", response_model=QueryListV1, dependencies=reads)
    async def v1_queries(
        order: Annotated[ListOrder, Query()] = "total_ms",
        since: Annotated[_Since | None, Query()] = None,
        min_max_ms: Annotated[float | None, Query(ge=0.0, allow_inf_nan=False)] = None,
        has_suggestion: Annotated[bool | None, Query()] = None,
        has_plan: Annotated[bool | None, Query()] = None,
        kind: Annotated[QueryKind | None, Query()] = None,
        limit: Annotated[int, Query(ge=1, le=500)] = 50,
        cursor: Annotated[str | None, Query(max_length=512)] = None,
    ) -> QueryListV1:
        query = ListQuery(
            order=order,
            since=since,
            min_max_ms=min_max_ms,
            has_suggestion=has_suggestion,
            has_plan=has_plan,
            kind=kind,
            limit=limit,
        )
        if cursor is not None:
            try:
                query = replace(query, cursor=decode_cursor(cursor, query))
            except ValueError:
                raise HTTPException(status_code=422, detail="invalid cursor") from None
        runtime = _runtime()
        page = await _answer(
            runtime.read(lambda s: s.list_queries(runtime.service, query)), "store_unavailable"
        )
        return QueryListV1(
            service=runtime.service,
            items=page.items,
            next_cursor=None if page.next_key is None else encode_cursor(page.next_key, query),
        )

    @router.get("/v1/queries/{fingerprint_id}", response_model=QueryDetailV1, dependencies=reads)
    async def v1_query(fingerprint_id: str) -> QueryDetailV1:
        runtime = _runtime()
        if _FINGERPRINT_ID.fullmatch(fingerprint_id) is None:
            raise HTTPException(status_code=404, detail="not found")
        detail = await _answer(
            runtime.read(lambda s: s.get_query(runtime.service, fingerprint_id)),
            "store_unavailable",
        )
        if detail is None:
            raise HTTPException(status_code=404, detail="not found")
        return QueryDetailV1(
            service=runtime.service,
            query=detail.query,
            plan=detail.plan,
            recent_samples=detail.recent_samples,
        )

    @router.get("/v1/requests/{request_id}", response_model=RequestViewV1, dependencies=reads)
    async def v1_request(request_id: str) -> RequestViewV1:
        runtime = _runtime()
        if parse_request_id(request_id) is None:
            raise HTTPException(status_code=404, detail="not found")
        return await _answer(runtime.request_view(request_id), "store_unavailable")

    # The 0.2 routes: the same data in the exact 0.2 shapes.

    @router.get("/queries", response_model=list[QueryRow], dependencies=reads)
    async def list_queries(
        request_id: Annotated[str | None, Query(pattern=REQUEST_ID_PATTERN)] = None,
        since: Annotated[_Since | None, Query()] = None,
        limit: Annotated[int, Query(ge=1, le=500)] = 50,
    ) -> list[QueryRow]:
        runtime = _runtime()
        service = runtime.service
        if request_id is None:
            query = ListQuery(since=since, limit=limit)
            page = await _answer(runtime.read(lambda s: s.list_queries(service, query)))
            return [legacy_row(row) for row in page.items]
        # 0.2 ordered the whole request and then cut it.
        view = await _answer(runtime.request_view(request_id, limit=_ALIAS_ROWS))
        rows = [
            legacy_request_row(s) for s in view.statements if since is None or s.last_seen >= since
        ]
        return sorted(rows, key=lambda row: (-row.total_ms, row.id))[:limit]

    @router.get("/queries/{fingerprint_id}", response_model=QueryDetail, dependencies=reads)
    async def query_detail(fingerprint_id: str) -> QueryDetail:
        runtime = _runtime()
        if _FINGERPRINT_ID.fullmatch(fingerprint_id) is None:
            raise HTTPException(status_code=404, detail="not found")
        detail = await _answer(runtime.read(lambda s: s.get_query(runtime.service, fingerprint_id)))
        if detail is None:
            raise HTTPException(status_code=404, detail="not found")
        return legacy_detail(detail.query, detail.plan, detail.recent_samples)

    return router


_CLAIM_ATTR: Final = "_slowquery_claim"
_RULE_NAME_RE: Final = re.compile(r"[a-z][a-z0-9_]{0,47}")
_SERVICE_RE: Final = re.compile(r"[a-z0-9][a-z0-9_-]{0,63}")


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


def _require_int(name: str, value: object) -> None:
    if value is not None and (isinstance(value, bool) or not isinstance(value, int)):
        raise TypeError(f"{name} must be an int")


def _checked_rules(rules: object) -> tuple[Rule, ...]:
    if isinstance(rules, str | bytes) or not isinstance(rules, Sequence):
        raise TypeError("rules must be a sequence of rules")
    names = []
    for rule in rules:
        name = getattr(rule, "name", None)
        if (
            not isinstance(name, str)
            or _RULE_NAME_RE.fullmatch(name) is None
            or not callable(getattr(rule, "apply", None))
        ):
            raise TypeError(
                "each rule needs a name matching [a-z][a-z0-9_]{0,47} and an apply(ctx) method"
            )
        names.append(name)
    if len(set(names)) < len(names):
        raise ValueError("two rules have one name")
    return tuple(rules)


def _check_types(
    app: object,
    engine: object,
    *,
    service: object,
    threshold_ms: object,
    sample_rate: object,
    store_url: object,
    store: object,
    authorize: object,
    retention_s: object,
    trust_request: object,
    settings: object,
) -> None:
    """What the types of ``install()`` promise, for a host that does not check them.

    The bounds are those of :class:`SlowquerySettings`.
    """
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
    if isinstance(sample_rate, bool) or not isinstance(sample_rate, int | float | None):
        raise ValueError("sample_rate must be in [0.0, 1.0]")
    if store_url is not None and store is not None:
        raise ValueError("pass store_url or store, not both")
    if store is not None and not isinstance(store, StoreWriter):
        raise TypeError("store must be a StoreWriter")
    if authorize is not None and not callable(authorize):
        raise TypeError("authorize must be a callable taking the Request, or None")
    if trust_request is not None:
        if not callable(trust_request):
            raise TypeError("trust_request must be a function taking the Request, or None")
        if inspect.iscoroutinefunction(trust_request) or inspect.iscoroutinefunction(
            type(trust_request).__call__
        ):
            raise TypeError("trust_request must not be async: the SQLAlchemy hook cannot await it")
    if settings is not None and not isinstance(settings, SlowquerySettings):
        raise TypeError("settings must be a SlowquerySettings")


@dataclass(frozen=True, slots=True)
class _Claim:
    """The app an engine reports to. It lasts as long as the engine."""

    app: weakref.ref[FastAPI]
    service: str


def _claim(engine: AsyncEngine, app: FastAPI, service: str) -> bool:
    """One engine, one app: a second app's statements would be stored under the first's service.

    True when the claim is new.
    """
    target = engine.sync_engine
    claim: _Claim | None = getattr(target, _CLAIM_ATTR, None)
    if claim is None:
        setattr(target, _CLAIM_ATTR, _Claim(weakref.ref(app), service))
    elif claim.app() is not app:
        raise ValueError(
            f"engine already belongs to the app installed as service {claim.service!r}; "
            "give each app an engine of its own"
        )
    return claim is None


def _model_fallback(config: LlmConfig | None) -> ModelFallback:
    """The LLM client. Imported here only: httpx is the ``[llm]`` extra."""
    chosen = from_environment(LlmConfig) if config is None else config
    try:
        from slowquery_detective.llm import ModelFallback
    except ModuleNotFoundError as exc:
        if (exc.name or "").partition(".")[0] != "httpx":
            raise
        raise MissingExtraError(
            'the LLM fallback needs the [llm] extra: pip install "slowquery-detective[llm]"'
        ) from exc
    return ModelFallback(chosen)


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
    threshold_ms: int | None = None,
    sample_rate: float | None = None,
    store_url: str | None = None,
    store: StoreWriter | None = None,
    authorize: Authorize | None = None,
    mount_path: str | None = None,
    retention_s: int | None = None,
    enable_llm: bool | None = None,
    llm_config: LlmConfig | None = None,
    trust_request: TrustRequest | None = None,
    rules: Sequence[Rule] | None = None,
    settings: SlowquerySettings | None = None,
) -> Detective:
    """Attach slowquery-detective to a FastAPI app and its async engine.

    ::

        from slowquery_detective import install
        install(app, engine, service="paper-trail",
                store_url=settings.database_url, authorize=verify_platform_token,
                trust_request=lambda request: request.state.principal == "bastion")

    An argument left out comes from ``settings``, else from its ``SLOWQUERY_*``
    variable, else from the default. Without ``authorize`` every route answers
    403. Without ``trust_request`` an ``X-Request-Id`` header counts only after
    :func:`~slowquery_detective.trust_current_request`.

    Raises:
        TypeError, ValueError: an argument or a variable is invalid, or the
            engine belongs to another app. The app is unchanged then.
        RuntimeError: the app has served a request already.
    """
    _check_types(
        app,
        engine,
        service=service,
        threshold_ms=threshold_ms,
        sample_rate=sample_rate,
        store_url=store_url,
        store=store,
        authorize=authorize,
        retention_s=retention_s,
        trust_request=trust_request,
        settings=settings,
    )
    chosen_rules = default_rules() if rules is None else _checked_rules(rules)
    effective = effective_settings(
        settings,
        {
            "threshold_ms": threshold_ms,
            "sample_rate": sample_rate,
            "store_url": store_url,
            "mount_path": mount_path,
            "retention_s": retention_s,
            "llm_enabled": enable_llm,
        },
    )
    if trust_request is not None and effective.trust_all_request_ids:
        raise ValueError("trust_request contradicts trust_all_request_ids: set one of them")
    if llm_config is not None and not isinstance(llm_config, LlmConfig):
        raise TypeError("llm_config must be an LlmConfig")
    model = _model_fallback(llm_config) if effective.llm_enabled and effective.enabled else None
    installed: Detective | None = getattr(app.state, "slowquery", None)
    if installed is not None:
        _LOG.warning("slowquery_detective.install.already_installed")
        return installed
    if app.middleware_stack is not None:
        raise RuntimeError("install() must run before the app serves its first request")
    claimed = _claim(engine, app, service)

    if unknown := unknown_variables(LlmConfig):
        _LOG.warning("slowquery_detective.settings.unknown_variables", extra={"names": unknown})
    try:
        runtime = (
            _wire(app, engine, service, effective, store, chosen_rules, model, trust_request)
            if effective.enabled
            else None
        )
    except Exception:  # a driver that is not installed
        if claimed:
            delattr(engine.sync_engine, _CLAIM_ATTR)
        raise
    detective = Detective(
        service=service,
        settings=effective,
        trust="hook"
        if trust_request is not None
        else "all"
        if effective.trust_all_request_ids
        else "manual",
        runtime=runtime,
    )
    app.include_router(build_router(detective, authorize), prefix=effective.mount_path)
    app.state.slowquery = detective
    app.state.slowquery_installed = True
    return detective


def _wire(
    app: FastAPI,
    engine: AsyncEngine,
    service: str,
    settings: SlowquerySettings,
    store: StoreWriter | None,
    rules: tuple[Rule, ...],
    model: ModelFallback | None,
    trust_request: TrustRequest | None,
) -> Runtime:
    """Everything that works while the app runs: hooks, tagger, store, worker and lifespan."""
    chosen: StoreWriter
    if store is not None:
        chosen = store
    elif settings.store_url is not None:
        chosen = PostgresStoreWriter(settings.store_url.get_secret_value())
    else:
        chosen = InMemoryStoreWriter()

    buffer = RingBuffer()
    worker = ExplainWorker(
        engine,
        chosen,
        rules,
        model,
        service=service,
        options=ExplainOptions.of(settings),
        rule_settings=settings.rule_settings(),
        verify_settings=settings.verify_settings(),
    )

    def _attach() -> None:
        hooks.attach(engine, buffer, sample_rate=settings.sample_rate, on_record=runtime.observe)

    def _on_start() -> None:
        if not hooks.is_attached(engine):  # a lifespan that ran before detached them
            _attach()

    async def _on_stop() -> None:
        hooks.detach(engine)
        buffer.clear()
        if model is not None:
            await model.aclose()

    runtime = Runtime(
        service=service,
        store=chosen,
        recorder=Recorder(
            threshold_ms=settings.threshold_ms, max_request_ids=settings.max_request_ids_per_flush
        ),
        buffer=buffer,
        worker=worker,
        retention_s=settings.retention_s,
        rules=rules if settings.explain_enabled else (),
        rule_settings=settings.rule_settings(),
        flush_interval_s=settings.flush_interval_s,
        on_start=_on_start,
        on_stop=_on_stop,
    )

    if trust_request is None and not settings.trust_all_request_ids:
        _LOG.info(
            "slowquery_detective.install.request_ids_untrusted",
            extra={
                "enable_with": "install(trust_request=...), trust_current_request(), "
                "or SLOWQUERY_TRUST_ALL_REQUEST_IDS=true"
            },
        )
    app.add_middleware(
        RequestIdMiddleware,
        exclude_prefix=settings.mount_path,
        trust=None if trust_request is None else _trust(trust_request),
        trust_all=settings.trust_all_request_ids,
    )
    _wrap_lifespan(app, runtime)
    _attach()
    return runtime
