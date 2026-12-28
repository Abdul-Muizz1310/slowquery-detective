"""A typed consumer of the public API, checked with ``mypy --strict`` in CI (PK-13).

It is never executed: it fails the lint job when a public name loses its type.
"""

from __future__ import annotations

from typing import assert_type

from fastapi import FastAPI, Request
from sqlalchemy.ext.asyncio import AsyncEngine

import slowquery_detective
from slowquery_detective import (
    Detective,
    Rule,
    RuleContext,
    SlowquerySettings,
    StoreWriter,
    Suggestion,
    current_request_id,
    default_rules,
    install,
    request_scope,
    trust_current_request,
)


def library_version() -> str:
    assert_type(slowquery_detective.__version__, str)
    return slowquery_detective.__version__


def charged_request() -> str | None:
    assert_type(current_request_id(), str | None)
    return current_request_id()


def trust_caller() -> bool:
    assert_type(trust_current_request(), bool)
    return trust_current_request()


def run_job(request_id: str) -> str | None:
    with request_scope(request_id) as scope:
        assert_type(scope, request_scope)
        return charged_request()


async def run_async_job(request_id: str) -> str | None:
    async with request_scope(request_id) as scope:
        assert_type(scope, request_scope)
        return charged_request()


def may_read(request: Request) -> bool:
    """A sync ``authorize``; an async one is as good."""
    return request.headers.get("x-role") == "admin"


async def may_read_async(request: Request) -> bool:
    return may_read(request)


def trusts(request: Request) -> bool:
    return may_read(request)


class LongText:
    """A rule of the host's own."""

    name = "long_text"

    def apply(self, ctx: RuleContext) -> Suggestion | None:
        if len(ctx.canonical_sql) < ctx.settings.select_star_min_columns:
            return None
        return Suggestion(
            kind="rewrite", rule_name=self.name, source="rules", rationale="Long.", confidence=0.5
        )


def set_up(app: FastAPI, engine: AsyncEngine) -> Detective:
    rules: tuple[Rule, ...] = (*default_rules(), LongText())
    detective = install(
        app,
        engine,
        service="consumer",
        authorize=may_read,
        trust_request=trusts,
        rules=rules,
        settings=SlowquerySettings(threshold_ms=50),
    )
    assert_type(detective, Detective)
    return detective


def set_up_async(app: FastAPI, engine: AsyncEngine) -> Detective:
    return install(app, engine, service="consumer", authorize=may_read_async, threshold_ms=50)


async def inspect(detective: Detective) -> str:
    assert_type(detective.enabled, bool)
    assert_type(detective.store, StoreWriter | None)
    assert_type(detective.settings, SlowquerySettings)
    await detective.flush()
    status = await detective.status()
    assert_type(status.explain.queue_depth, int)
    return status.store.state
