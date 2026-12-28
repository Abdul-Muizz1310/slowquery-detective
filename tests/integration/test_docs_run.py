"""DOC-05 and DOC-10: the examples in the docs run as they are written.

Each page's fences run in order in one namespace, as a reader would paste them. A fence
marked ``illustrative`` is only parsed, by ``tests/unit/test_docs.py``.
"""

from __future__ import annotations

import ast
import inspect
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import asyncpg
import httpx
import pytest
from docs_markdown import Page, fences, pages
from fastapi import FastAPI, Request

from slowquery_detective import Detective, testing
from tests.integration.hosts import PlatformAuth

pytestmark = pytest.mark.integration

SITE = Path(__file__).resolve().parents[2] / "docs" / "site"
UPGRADE = "guides/upgrade-to-0-3.md"


def runnable(page: Page) -> list[tuple[int, str]]:
    return [
        (fence.line, fence.code)
        for fence in fences(page.body)
        if fence.language == "python" and not fence.illustrative
    ]


PAGES = [
    page
    for page in pages(SITE)
    if page.path.startswith(("getting-started/", "guides/", "reference/browser")) and runnable(page)
]


async def run(page: Page, namespace: dict[str, Any]) -> dict[str, Any]:
    for line, code in runnable(page):
        compiled = compile(
            "\n" * line + code, page.path, "exec", flags=ast.PyCF_ALLOW_TOP_LEVEL_AWAIT
        )
        result = eval(compiled, namespace)
        if inspect.isawaitable(result):
            await result
    return namespace


@pytest.fixture()
async def database(
    lab: asyncpg.Connection, lab_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> AsyncIterator[str]:
    monkeypatch.setenv("SLOWQUERY_STORE_URL", lab_dsn)
    clean = "DROP SCHEMA IF EXISTS slowquery CASCADE; DROP TABLE IF EXISTS public.customers"
    await lab.execute(clean)
    yield lab_dsn
    await lab.execute(clean)


async def dispose(namespace: dict[str, Any]) -> None:
    for value in list(namespace.values()):
        if hasattr(value, "sync_engine"):
            await value.dispose()


@pytest.mark.parametrize("page", PAGES, ids=lambda page: page.path)
async def test_DOC_05_the_examples_run(page: Page, database: str) -> None:
    namespace = await run(page, {"__name__": "docs", "app": FastAPI()})
    await dispose(namespace)


@pytest.mark.parametrize(
    "path", ["guides/testing.md", "getting-started/follow-a-request.md"], ids=str
)
async def test_an_example_for_a_test_suite_passes_twice(path: str, database: str) -> None:
    """A suite runs again and again, and the variable of the real store may be set."""
    [page] = [page for page in PAGES if page.path == path]
    for _ in range(2):
        await dispose(await run(page, {"__name__": "docs", "app": FastAPI()}))


def test_DOC_05_most_guides_have_an_example_that_runs() -> None:
    assert len(PAGES) >= 11
    assert {"getting-started/first-slow-query.md", "getting-started/follow-a-request.md"} <= {
        page.path for page in PAGES
    }


async def test_DOC_10_the_upgrade_example_on_a_host_like_the_fleets(database: str) -> None:
    app = FastAPI()
    app.add_middleware(PlatformAuth)
    [page] = [page for page in PAGES if page.path == UPGRADE]
    namespace = await run(page, {"__name__": "docs", "app": app})
    assert inspect.iscoroutinefunction(namespace["authorize"])
    assert not inspect.iscoroutinefunction(namespace["trust_request"])
    assert "request.state.principal" in inspect_source(page)
    detective: Detective = namespace["detective"]
    engine = namespace["install"] and detective._runtime.worker._host  # type: ignore[union-attr]

    @app.get("/work")
    async def work(request: Request) -> None:
        async with engine.connect() as conn:
            await conn.exec_driver_sql("SELECT 1 AS work")

    transport = httpx.ASGITransport(app=app)
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(transport=transport, base_url="http://t") as client,
    ):
        platform = {"Authorization": "Bearer platform"}
        await client.get("/work", headers={"X-Request-Id": "OURS"} | platform)
        await client.get("/work", headers={"X-Request-Id": "THEIRS"})
        assert len((await testing.request_statements(detective, "OURS")).statements) == 1
        assert (await testing.request_statements(detective, "THEIRS")).statements == ()
        read = await client.get("/_slowquery/v1/queries", headers=platform)
        refused = await client.get("/_slowquery/v1/queries")
    assert (read.status_code, refused.status_code) == (200, 403)
    await engine.dispose()


def inspect_source(page: Page) -> str:
    return "\n".join(code for _, code in runnable(page))
