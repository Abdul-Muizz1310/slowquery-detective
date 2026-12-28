"""A host shaped like the fleet's backends (TR-19): the upgrade page's example runs against it."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from fastapi import FastAPI, Request
from sqlalchemy import text

from slowquery_detective import install

if TYPE_CHECKING:
    from sqlalchemy.ext.asyncio import AsyncEngine
    from starlette.types import ASGIApp, Receive, Scope, Send

PLATFORM = {"Authorization": "Bearer platform"}


class PlatformAuth:
    """Pure ASGI: verifies the token and leaves the principal in ``scope["state"]``."""

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "http":
            token = dict(scope["headers"]).get(b"authorization")
            principal = "gateway" if token == b"Bearer platform" else None
            scope.setdefault("state", {})["principal"] = principal
        await self.app(scope, receive, send)


async def authorize(request: Request) -> bool:
    """Who may read the library's own routes. It may await."""
    return request.state.principal is not None


def trust_request(request: Request) -> bool:
    """Whose ``X-Request-Id`` counts. Synchronous: it only reads what the middleware set."""
    return request.state.principal == "gateway"


def inkthread_host(engine: AsyncEngine, **install_options: Any) -> FastAPI:
    app = FastAPI()

    @app.get("/work")
    async def work() -> dict[str, int]:
        async with engine.connect() as conn:
            for n in (1, 2):
                await conn.execute(text("SELECT CAST(:n AS INTEGER) AS first"), {"n": n})
            await conn.execute(text("SELECT CAST(:n AS INTEGER) AS second"), {"n": 3})
        return {"statements": 3}

    app.add_middleware(PlatformAuth)
    options = {"authorize": authorize, "trust_request": trust_request} | install_options
    install(app, engine, service="inkthread", **options)
    return app
