"""Spec 08 section 17 on real Postgres with HypoPG: LLM-04 and LLM-15, and the composed flow."""

from __future__ import annotations

import json
from collections.abc import AsyncIterator, Iterator
from typing import Any

import asyncpg
import httpx
import pytest
import respx
from pydantic import SecretStr
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from slowquery_detective import LlmConfig, testing
from slowquery_detective.core.schemas import QueryDetailV1, SuggestionV1
from tests import route_checks

pytestmark = pytest.mark.integration

SECRET = "customer-4242@zqsecret.test"
CONFIG = LlmConfig(api_key=SecretStr("sk-or-test"), models=("a/one",))


@pytest.fixture()
async def engine(lab: asyncpg.Connection, lab_dsn: str) -> AsyncIterator[AsyncEngine]:
    await lab.execute("DROP SCHEMA IF EXISTS slowquery CASCADE")
    made = create_async_engine(lab_dsn.replace("postgresql://", "postgresql+asyncpg://"))
    yield made
    await made.dispose()
    await lab.execute("DROP SCHEMA IF EXISTS slowquery CASCADE")


@pytest.fixture()
def provider() -> Iterator[respx.Route]:
    with respx.mock(assert_all_called=False) as mock:
        yield mock.post("https://openrouter.ai/api/v1/chat/completions")


def answers(suggestion: str) -> httpx.Response:
    content = {
        "diagnosis": "a sequential scan filters the table",
        "suggestion": suggestion,
        "confidence": 0.8,
        "kind": "index",
    }
    return httpx.Response(200, json={"choices": [{"message": {"content": json.dumps(content)}}]})


async def ask(
    engine: AsyncEngine, dsn: str, sql: str, value: str, *, lifespans: int = 1, **options: Any
) -> tuple[list[SuggestionV1], str]:
    """Run ``sql`` through an endpoint with the rules off; return its advice and its row's body."""
    app, detective = route_checks.host(
        engine, store_url=dsn, threshold_ms=1, rules=(), enable_llm=True, llm_config=CONFIG,
        **options,
    )  # fmt: skip

    @app.get("/slow")
    async def slow() -> None:
        async with engine.connect() as conn:
            await conn.execute(text(sql), {"v": value})

    for _ in range(lifespans):
        async with route_checks.client(app) as c:
            await c.get("/slow", headers={"X-Request-Id": "R"})
            await testing.drain(detective)
            [row] = (await testing.request_statements(detective, "R")).statements
            detail = await route_checks.v1(c, QueryDetailV1, f"/queries/{row.id}")
            body = (await c.get(f"/_slowquery/queries/{row.id}")).text
    return list(detail.query.suggestions), body


async def test_LLM_04_a_models_index_is_verified_like_a_rules_one(
    engine: AsyncEngine, lab_dsn: str, provider: respx.Route
) -> None:
    provider.mock(return_value=answers("CREATE INDEX ix ON lab.customers (email)"))
    [found], body = await ask(
        engine, lab_dsn, "SELECT id, pg_sleep(0.002) FROM lab.customers WHERE email = :v", SECRET
    )
    assert found.sql == (
        'CREATE INDEX CONCURRENTLY IF NOT EXISTS "ix_customers_email" ON "lab"."customers" '
        'USING btree ("email");'
    )
    assert (found.source, found.rule_name) == ("llm", "llm_fallback")
    verdict = found.verification
    assert (verdict.status, verdict.reason) == ("verified", None)
    assert verdict.est_cost_before is not None and verdict.est_cost_after is not None
    assert verdict.est_cost_after < verdict.est_cost_before / 2
    assert "ix_customers_email" in body  # verified, so the 0.2 route lists it too
    assert provider.call_count == 1
    sent = provider.calls[0].request.content.decode()
    assert "lab.customers" in sent and SECRET not in sent


async def test_LLM_15_a_low_selectivity_index_of_a_model_stays_unverified(
    engine: AsyncEngine, lab_dsn: str, provider: respx.Route
) -> None:
    provider.mock(return_value=answers("CREATE INDEX ix ON lab.orders (status)"))
    # Without the pauses it takes less than the threshold on a fast machine, and has no plan then.
    sql = "SELECT id, pg_sleep(0.002) FROM lab.orders WHERE status = :v ORDER BY id LIMIT 5"
    [found], body = await ask(engine, lab_dsn, sql, "paid")
    assert (found.verification.status, found.verification.reason) == (
        "unverified",
        "low_selectivity",
    )
    assert "ix_orders_status" not in body
    assert found.rationale.count("a partial index may suit it") == 1
    restarted = create_async_engine(engine.url)
    [again], _ = await ask(restarted, lab_dsn, sql, "paid", lifespans=3)
    await restarted.dispose()
    assert (again.rationale, again.first_seen) == (found.rationale, found.first_seen)
    assert again.last_confirmed_at > found.last_confirmed_at


async def test_LLM_09_a_verified_index_survives_a_restart_without_a_request(
    engine: AsyncEngine, lab_dsn: str, provider: respx.Route
) -> None:
    provider.mock(return_value=answers("CREATE INDEX ix ON lab.customers (email)"))
    sql = "SELECT id, pg_sleep(0.002) FROM lab.customers WHERE email = :v"
    [first], _ = await ask(engine, lab_dsn, sql, SECRET)
    restarted = create_async_engine(engine.url)
    [again], _ = await ask(restarted, lab_dsn, sql, SECRET, lifespans=2)
    await restarted.dispose()
    assert (again.sql, again.first_seen) == (first.sql, first.first_seen)
    assert again.verification.status == "verified"
    assert again.last_confirmed_at > first.last_confirmed_at
    assert provider.call_count == 1
