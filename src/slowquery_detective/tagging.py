"""Request tagging — see ``docs/specs/07-fleet-observability.md`` §Request tagging.

An ASGI middleware puts a :class:`RequestTag` with a valid ``X-Request-Id`` into
a context variable for the duration of the request. The SQLAlchemy hooks read it
for every statement a request causes: in the endpoint, in a dependency, in a
Starlette ``BackgroundTasks`` function or in an ``asyncio`` task the request
spawned.

Anyone can send the header, so a tag counts only once it is trusted (spec 08,
section 14). All tasks of a request share its one tag object, so trust set in
one place holds in every other.

The library's own background tasks are started with :func:`spawn_untagged`,
in an empty context, so nothing they execute is ever attributed to a request.
"""

from __future__ import annotations

import asyncio
import contextvars
import logging
import re
from collections.abc import Callable, Coroutine
from functools import partial
from typing import TYPE_CHECKING, Any, Final

from slowquery_detective.logs import RateLimitedLog

if TYPE_CHECKING:  # starlette ships with the [fastapi] extra; the hooks need only the var
    from starlette.types import ASGIApp, Receive, Scope, Send

__all__ = [
    "REQUEST_ID_PATTERN",
    "RequestIdMiddleware",
    "current_request_id",
    "request_scope",
    "trust_current_request",
]

_LOG = logging.getLogger("slowquery_detective.tagging")

REQUEST_ID_PATTERN: Final = r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$"
_REQUEST_ID_RE: Final = re.compile(REQUEST_ID_PATTERN)
_HEADER: Final = b"x-request-id"


class RequestTag:
    """The request a statement runs for, and whether its id may be recorded."""

    __slots__ = ("_predicate", "id", "trusted")

    def __init__(
        self,
        request_id: str,
        *,
        trusted: bool = False,
        predicate: Callable[[], bool] | None = None,
    ) -> None:
        self.id = request_id
        self.trusted = trusted
        self._predicate = predicate

    def is_trusted(self) -> bool:
        """Ask the predicate until it says yes. Called once per recorded statement."""
        if not self.trusted and self._predicate is not None:
            self.trusted = self._predicate()
        return self.trusted


_TAG: contextvars.ContextVar[RequestTag | None] = contextvars.ContextVar(
    "slowquery_request_tag", default=None
)


def parse_request_id(value: str | None) -> str | None:
    """Return ``value`` if it is an acceptable request id, else ``None``.

    Accepted: 1-128 ASCII characters from ``[A-Za-z0-9._:-]``, starting with
    a letter or digit. Anything else is treated as "no request id" rather than
    an error, so a malformed header never breaks the host request.
    """
    if value is None:
        return None
    # ``re.match`` with ``$`` would accept a trailing newline; fullmatch does not.
    if _REQUEST_ID_RE.fullmatch(value) is None or not value.isascii():
        return None
    return value


def current_tag() -> RequestTag | None:
    return _TAG.get()


def current_request_id() -> str | None:
    """The request id of the request this code runs on behalf of, if any, trusted or not.

    It is what the client sent. Before the host has verified the client, do not
    keep it for a later :class:`request_scope`, which would trust it.
    """
    tag = _TAG.get()
    return None if tag is None else tag.id


def trust_current_request() -> bool:
    """Let the current request's id be recorded, from here on.

    Call it where the host has verified who is asking: a dependency, a
    middleware or a handler. Returns ``False``, without effect, when no request
    with a valid ``X-Request-Id`` is running. Never raises.
    """
    tag = _TAG.get()
    if tag is None:
        return False
    tag.trusted = True
    return True


class request_scope:  # noqa: N801 - used like contextlib's lower-case managers
    """Attribute the statements run inside the block to ``request_id``.

    For work that runs outside the request that caused it — a background job
    runner processing an upload later — so its queries are still charged to
    the upload's request id::

        with request_scope(upload.request_id):
            await process(upload)

    Works as ``with`` and as ``async with``. On exit, normal or by exception,
    the previous id is restored (nested scopes restore the outer id; inside a
    tagged request, the request's id). Tasks created inside the scope keep the
    id. ``request_id`` must pass the same rule as the ``X-Request-Id`` header:
    an id the middleware would ignore raises ``ValueError``, a non-``str``
    raises ``TypeError``.

    The id is trusted, because the host chose it. An id that came from a client,
    as :func:`current_request_id` returns it, belongs here only when the host
    trusted that request: otherwise anyone who can start a job can have rows
    written under an id of their choice.
    """

    __slots__ = ("_request_id", "_token")

    def __init__(self, request_id: str) -> None:
        if not isinstance(request_id, str):
            raise TypeError("request_id must be a str")
        if parse_request_id(request_id) is None:
            raise ValueError(
                "request_id must be 1-128 characters of [A-Za-z0-9._:-], "
                "starting with a letter or digit"
            )
        self._request_id = request_id
        self._token: contextvars.Token[RequestTag | None] | None = None

    def __enter__(self) -> request_scope:
        if self._token is not None:
            raise RuntimeError("this request_scope is already entered")
        self._token = _TAG.set(RequestTag(self._request_id, trusted=True))
        return self

    def __exit__(self, *_exc: object) -> None:
        token, self._token = self._token, None
        if token is not None:
            _TAG.reset(token)

    async def __aenter__(self) -> request_scope:
        return self.__enter__()

    async def __aexit__(self, *exc: object) -> None:
        self.__exit__(*exc)


def spawn_untagged(coro: Coroutine[Any, Any, None], *, name: str) -> asyncio.Task[None]:
    """Start ``coro`` as a task in a fresh, empty context."""
    return asyncio.get_running_loop().create_task(coro, name=name, context=contextvars.Context())


def _header_request_id(scope: Scope) -> str | None:
    values = [v for k, v in scope.get("headers", ()) if k.lower() == _HEADER]
    if len(values) != 1:
        return None
    try:
        decoded = values[0].decode("ascii")
    except UnicodeDecodeError:
        return None
    return parse_request_id(decoded)


def _route_path(scope: Scope) -> str:
    path: str = scope.get("path", "")
    root: str = scope.get("root_path", "")
    return path[len(root) :] if root and path.startswith(root) else path


class RequestIdMiddleware:
    """Pure ASGI middleware: tag each HTTP request with its ``X-Request-Id``.

    Requests under ``exclude_prefix`` (the library's own routes) are never
    tagged: a caller measuring request R sends ``X-Request-Id: R`` on the
    measure call too, and whatever runs during that call must not be charged
    to R.

    ``trust`` decides from the ASGI scope whether a request's id counts;
    ``trust_all`` lets every valid id count. With neither, the host trusts a
    request with :func:`trust_current_request`.
    """

    def __init__(
        self,
        app: ASGIApp,
        exclude_prefix: str | None = None,
        *,
        trust: Callable[[Scope], bool] | None = None,
        trust_all: bool = False,
    ) -> None:
        self.app = app
        self._exclude = exclude_prefix
        self._trust = trust
        self._trust_all = trust_all
        self._log = RateLimitedLog(_LOG)

    def _excluded(self, scope: Scope) -> bool:
        if self._exclude is None:
            return False
        path = _route_path(scope)
        return path == self._exclude or path.startswith(self._exclude + "/")

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        token = _TAG.set(self._tag(scope))
        try:
            await self.app(scope, receive, send)
        finally:
            _TAG.reset(token)

    def _tag(self, scope: Scope) -> RequestTag | None:
        try:
            request_id = None if self._excluded(scope) else _header_request_id(scope)
        except Exception as exc:  # the request goes on, untagged; the header is not logged
            self._log.error(
                "slowquery_detective.tagging.failed", extra={"error": type(exc).__name__}
            )
            return None
        if request_id is None:
            return None
        predicate = None if self._trust is None else partial(self._trust, scope)
        return RequestTag(request_id, trusted=self._trust_all, predicate=predicate)
