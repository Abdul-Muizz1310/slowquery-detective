"""Spec 08 section 17: the model fallback (LLM-01 to LLM-16 without a database, BD-08).

The provider is stubbed at the HTTP layer, so the request the library sends is the one under test.
"""

from __future__ import annotations

import json
import logging
import subprocess
import sys
from collections.abc import Callable, Iterator
from datetime import UTC, datetime
from typing import Any, cast

import httpx
import pytest
import respx
from fastapi import FastAPI
from pydantic import SecretStr, ValidationError
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from slowquery_detective import (
    Detective,
    InMemoryStoreWriter,
    LlmConfig,
    MissingExtraError,
    default_rules,
    install,
)
from slowquery_detective.core.catalog import (
    CatalogFacts,
    ColumnFacts,
    ExistingIndex,
    FunctionFacts,
    RelationFacts,
)
from slowquery_detective.core.fingerprint import fingerprint
from slowquery_detective.core.schemas import SuggestionV1
from slowquery_detective.explain import ExplainJob, ExplainOptions, ExplainWorker
from slowquery_detective.llm import ModelFallback
from slowquery_detective.recorder import Batch
from slowquery_detective.testing import _finding, _fingerprint
from tests.unit.test_explain_worker import HOST, FakeEngine

KEY = "sk-or-zqkey"
NOW = datetime(2026, 12, 28, tzinfo=UTC)
SECRET = "zqsecret"
URL = "https://openrouter.ai/api/v1/chat/completions"
SQL = "SELECT id FROM lab.customers WHERE email = $1"
FID = fingerprint(SQL).id
PLAN = {
    "Plan": {
        "Node Type": "Seq Scan",
        "Schema": "lab",
        "Relation Name": "customers",
        "Alias": "customers",
        "Startup Cost": 0.0,
        "Total Cost": 1042.0,
        "Plan Rows": 1,
        "Plan Width": 40,
        "Filter": f"(email = '{SECRET}'::text)",
    }
}


def facts(*indexes: ExistingIndex) -> CatalogFacts:
    return CatalogFacts(
        relations=(
            RelationFacts(
                schema_name="lab",
                name="customers",
                reltuples=50_000,
                relpages=417,
                columns=(
                    ColumnFacts(name="email", type="text", n_distinct=-1),
                    ColumnFacts(name="country", type="text", n_distinct=5),
                ),
                indexes=indexes,
            ),
            RelationFacts(  # in the catalog, and not in the statement
                schema_name="lab",
                name="orders",
                reltuples=500_000,
                relpages=4_167,
                columns=(ColumnFacts(name="email", type="text", n_distinct=-1),),
                indexes=(),
            ),
        ),
        functions=(
            FunctionFacts(name="lower", arg_type="text", volatility="immutable"),
            FunctionFacts(name="to_date", arg_type="text", volatility="stable"),
        ),
    )


def config(**changes: Any) -> LlmConfig:
    values: dict[str, Any] = {"api_key": SecretStr(KEY), "models": ("a/one", "b/two")}
    return LlmConfig(**(values | changes))


def reply(**changes: Any) -> httpx.Response:
    answer = {
        "diagnosis": "a scan reads the whole table for one email",
        "suggestion": "CREATE INDEX ix ON lab.customers (email)",
        "confidence": 0.8,
        "kind": "index",
    } | changes
    return httpx.Response(200, json={"choices": [{"message": {"content": json.dumps(answer)}}]})


@pytest.fixture()
def provider() -> Iterator[respx.Route]:
    with respx.mock(assert_all_called=False) as mock:
        yield mock.post(URL).mock(return_value=reply())


class Clock:
    def __init__(self) -> None:
        self.now = 1_800_000_000.0 - 1_800_000_000.0 % 3600  # the start of an hour

    def __call__(self) -> float:
        return self.now


class StaticCatalog:
    def __init__(self, found: CatalogFacts) -> None:
        self.found = found

    async def facts(self, *_: object) -> CatalogFacts:
        return self.found


class Bench:
    """A worker without rules, so each job asks the model."""

    def __init__(self, *, clock: Clock | None = None, rules: Any = (), **changes: Any) -> None:
        self.clock = clock or Clock()
        self.store = InMemoryStoreWriter()
        self.catalog = StaticCatalog(facts())
        self.model = ModelFallback(config(**changes), now=self.clock, wall_clock=self.clock)
        self.engine = FakeEngine([PLAN])
        self.worker = ExplainWorker(
            HOST,
            self.store,
            rules,
            self.model,
            service="one",
            options=ExplainOptions(cooldown_s=1.0),
            catalog=cast(Any, self.catalog),
            engine_factory=lambda *_: cast(AsyncEngine, self.engine),
            now=self.clock,
        )

    async def run(self, sql: str = SQL) -> list[SuggestionV1]:
        fp = fingerprint(sql)
        self.clock.now += 2.0  # past the EXPLAIN cooldown
        await self.store.write_batch("one", Batch(fingerprints={fp.id: _fingerprint()}))
        assert self.worker.submit(ExplainJob(fp, sql, (SECRET,), 500.0, 0.0))
        await self.worker.process_pending()
        advice = self.store._advice.get(("one", fp.id))
        return [] if advice is None else list(advice.suggestions.values())


# ---------------------------------------------------------------------------
# Off by default, and an extra (LLM-01 to LLM-03)
# ---------------------------------------------------------------------------


def test_LLM_01_httpx_stays_out_of_a_default_install() -> None:
    code = """
import asyncio, sys
from fastapi import FastAPI
from sqlalchemy.ext.asyncio import create_async_engine
from slowquery_detective import install, testing

async def main():
    app = FastAPI()
    engine = create_async_engine("sqlite+aiosqlite://")
    detective = install(app, engine, service="one", threshold_ms=1)
    async with app.router.lifespan_context(app), engine.connect() as conn:
        await conn.exec_driver_sql("SELECT 1")
        await testing.drain(detective)
        assert (await detective.status()).llm.state == "disabled"
    print("httpx" in sys.modules)

asyncio.run(main())
"""
    done = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)
    assert (done.stdout.strip(), done.returncode) == ("False", 0), done.stderr


async def test_LLM_02_without_httpx_the_error_names_the_extra(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setitem(sys.modules, "httpx", None)
    monkeypatch.delitem(sys.modules, "slowquery_detective.llm", raising=False)
    engine = create_async_engine("sqlite+aiosqlite://")
    app = FastAPI()
    with pytest.raises(MissingExtraError, match=r"slowquery-detective\[llm\]"):
        install(app, engine, service="one", enable_llm=True, llm_config=config())
    assert app.user_middleware == [] and not hasattr(app.state, "slowquery")
    install(app, engine, service="one")  # the engine and the app are still free


@pytest.mark.parametrize(
    ("variables", "named"),
    [
        ({"API_KEY": KEY}, "SLOWQUERY_LLM_MODELS"),
        ({"MODELS": "a/one"}, "SLOWQUERY_LLM_API_KEY"),
        ({"API_KEY": "", "MODELS": "a/one"}, "SLOWQUERY_LLM_API_KEY"),
        ({"API_KEY": KEY, "MODELS": "a/1,a/2,a/3,a/4"}, "SLOWQUERY_LLM_MODELS"),
        ({"API_KEY": KEY, "MODELS": "bad slug"}, "SLOWQUERY_LLM_MODELS"),
        ({"API_KEY": KEY, "MODELS": "a/1,a/1"}, "SLOWQUERY_LLM_MODELS"),
        ({"API_KEY": KEY, "MODELS": ""}, "SLOWQUERY_LLM_MODELS"),
        ({"API_KEY": KEY, "MODELS": "a/1", "BASE_URL": "http://h/v1"}, "SLOWQUERY_LLM_BASE_URL"),
    ],
)
def test_LLM_03_an_incomplete_config_stops_the_install(
    monkeypatch: pytest.MonkeyPatch, variables: dict[str, str], named: str
) -> None:
    for name, value in variables.items():
        monkeypatch.setenv(f"SLOWQUERY_LLM_{name}", value)
    engine = create_async_engine("sqlite+aiosqlite://")
    with pytest.raises(ValueError, match=named) as caught:
        install(FastAPI(), engine, service="one", enable_llm=True)
    shown = str(caught.value) + repr(caught.value)
    assert KEY not in shown and "bad slug" not in shown


@pytest.mark.parametrize(
    ("field", "good", "bad"),
    [
        ("calls_per_hour", (1, 100), (0, 101)),
        ("cooldown_s", (60.0, 86_400.0), (59.0, 86_401.0)),
        ("per_model_timeout_s", (1.0, 60.0), (0.9, 61.0)),
        ("deadline_s", (1.0, 120.0), (0.9, 121.0)),
        ("temperature", (0.0, 0.3), (-0.1, 0.31)),
        ("min_confidence", (0.0, 1.0), (-0.1, 1.1)),
        ("models", (("a/b",), ("a/b", "c-1/d.e:free", "E/f_g")), ((), ("a",), ("a/b/c",), ("/b",))),
        ("base_url", ("https://h/v1",), ("http://h/v1", "ftp://h")),
    ],
)
def test_the_bounds_of_the_config(field: str, good: Any, bad: Any) -> None:
    for value in good:
        assert getattr(config(**{field: value}), field) is not None
    for value in bad:
        with pytest.raises(ValidationError):
            config(**{field: value})


@pytest.mark.parametrize(
    "removed", ["enabled", "model_primary", "model_fast", "model_fallback",
                "per_fingerprint_cooldown_seconds"],
)  # fmt: skip
def test_LLM_03_a_removed_field_is_refused(removed: str) -> None:
    with pytest.raises(ValidationError):
        config(**{removed: True})


def test_the_config_comes_from_the_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SLOWQUERY_LLM_API_KEY", KEY)
    monkeypatch.setenv("SLOWQUERY_LLM_MODELS", " a/one , b/two ")
    found = LlmConfig()  # type: ignore[call-arg]
    assert found.models == ("a/one", "b/two")
    assert KEY not in repr(found)
    with pytest.raises(ValidationError):
        found.temperature = 0.2  # type: ignore[misc]


# ---------------------------------------------------------------------------
# What a reply may become (LLM-05 to LLM-07, LLM-16)
# ---------------------------------------------------------------------------


async def test_LLM_04_LLM_16_an_index_is_rendered_again(provider: respx.Route) -> None:
    bench = Bench()
    [found] = await bench.run()
    assert found.sql == (
        'CREATE INDEX CONCURRENTLY IF NOT EXISTS "ix_customers_email" ON "lab"."customers" '
        'USING btree ("email");'
    )
    assert (found.source, found.rule_name, found.origin) == ("llm", "llm_fallback", "plan")
    assert found.verification.reason == "extension_missing"
    assert (found.confidence, provider.call_count) == (0.8, 1)


@pytest.mark.parametrize(
    "suggestion",
    [
        "CREATE INDEX ix ON orders(user_id); DROP TABLE orders;",
        "DROP TABLE lab.customers",
        "CREATE UNIQUE INDEX ix ON lab.customers (email)",
        "CREATE INDEX ix ON lab.customers (email) WHERE country = 'x'",
        "CREATE INDEX ix ON lab.customers (email) INCLUDE (country)",
        "CREATE INDEX ix ON lab.customers USING gin (email)",
        "CREATE INDEX ix ON lab.orders (email)",
        "CREATE INDEX ix ON other.customers (email)",
        "CREATE INDEX ix ON lab.customers (email, country, id, note)",
        "CREATE INDEX ix ON lab.customers (missing)",
        "CREATE INDEX ix ON lab.customers (to_date(email))",
        "CREATE INDEX ix ON lab.customers (unknown_function(email))",
        "CREATE INDEX ix ON lab.customers ((email || country))",
        "please add an index",
        "",
        None,
    ],
)
async def test_LLM_05_LLM_06_a_bad_index_is_discarded(
    provider: respx.Route, suggestion: str | None
) -> None:
    provider.mock(return_value=reply(suggestion=suggestion))
    bench = Bench()
    assert await bench.run() == []
    assert (provider.call_count, bench.model.discarded) == (1, 1)


@pytest.mark.parametrize(
    ("suggestion", "keys"),
    [
        ("CREATE INDEX ON lab.customers (country, email DESC)", '("country", "email" DESC)'),
        ("CREATE INDEX ON lab.customers (lower(email))", '((lower("email")))'),
        ('CREATE INDEX "x" ON "lab"."customers" ("email")', '("email")'),
    ],
)
async def test_an_index_the_catalog_knows_is_kept(
    provider: respx.Route, suggestion: str, keys: str
) -> None:
    provider.mock(return_value=reply(suggestion=suggestion))
    [found] = await Bench().run()
    assert found.sql is not None and found.sql.endswith(f"USING btree {keys};")


async def test_an_unqualified_table_is_the_one_of_the_query(provider: respx.Route) -> None:
    provider.mock(return_value=reply(suggestion="CREATE INDEX ix ON customers (email)"))
    [found] = await Bench().run()
    assert found.sql is not None and '"lab"."customers"' in found.sql


@pytest.mark.parametrize(("length", "kept"), [(2_000, 1), (2_001, 0)])
async def test_LLM_05_an_index_text_has_a_limit(
    provider: respx.Route, length: int, kept: int
) -> None:
    """Reading it is CPU work on the event loop (H3): 2.4 MB took 13 seconds."""
    provider.mock(
        return_value=reply(suggestion="CREATE INDEX ix ON lab.customers (email)".ljust(length))
    )
    bench = Bench()
    assert len(await bench.run()) == kept
    assert bench.model.discarded == 1 - kept


async def test_a_nul_in_a_reply_is_dropped(provider: respx.Route) -> None:
    """Postgres refuses it in text, and the whole write with it."""
    provider.mock(return_value=reply(diagnosis="a scan\x00 of the table"))
    [found] = await Bench().run()
    assert found.rationale == "a scan of the table"


async def test_an_index_that_exists_is_not_suggested(provider: respx.Route) -> None:
    bench = Bench()
    bench.catalog.found = facts(EXISTING)
    assert await bench.run() == []


EXISTING = ExistingIndex(
    name="customers_email", keys=("email",), unique=False, valid=True, partial=False, method="btree"
)


async def test_LLM_07_other_advice_keeps_its_words_and_no_sql(provider: respx.Route) -> None:
    provider.mock(
        return_value=reply(
            kind="rewrite", suggestion=f"SELECT 1 -- {SECRET}", diagnosis="Batch it."
        )
    )
    [found] = await Bench().run()
    assert (found.kind, found.sql, found.rationale) == ("rewrite", None, "Batch it.")
    assert found.verification.status == "not_applicable"


async def test_a_long_diagnosis_is_cut_to_the_rationale_limit(provider: respx.Route) -> None:
    provider.mock(return_value=reply(diagnosis="d" * 1_001))
    [found] = await Bench().run()
    assert found.rationale == "d" * 997 + "..."
    provider.mock(return_value=reply(diagnosis="d" * 1_000))
    [found] = await Bench().run()
    assert found.rationale == "d" * 1_000


@pytest.mark.parametrize(
    "changes",
    [
        {"confidence": 0.39},
        {"confidence": 1.5},
        {"confidence": "high"},
        {"diagnosis": ""},
        {"diagnosis": "d" * 4_001},
        {"diagnosis": None},
        {"kind": "magic"},
        {"suggestion": 5},
        {"extra": "field", "kind": 1},
    ],
)
async def test_a_reply_outside_its_shape_is_dropped(
    provider: respx.Route, changes: dict[str, Any]
) -> None:
    provider.mock(return_value=reply(**changes))
    assert await Bench().run() == []


@pytest.mark.parametrize(
    "response",
    [
        httpx.Response(200, text="not json"),
        httpx.Response(200, json=[]),
        httpx.Response(200, json={"wrong_key": 1}),
        httpx.Response(200, json={"choices": []}),
        httpx.Response(200, json={"choices": [{"message": {"content": None}}]}),
        httpx.Response(200, json={"choices": [{"message": {"content": "not json"}}]}),
        httpx.Response(200, json={"choices": [{"message": {"content": "[1]"}}]}),
    ],
)
async def test_a_reply_that_is_no_answer_is_dropped(
    provider: respx.Route, response: httpx.Response
) -> None:
    provider.mock(return_value=response)
    assert await Bench().run() == []


# ---------------------------------------------------------------------------
# When a model is asked (LLM-08 to LLM-11)
# ---------------------------------------------------------------------------


def other(k: int) -> str:
    return f"SELECT id AS c{k} FROM lab.customers WHERE email = $1"


async def test_LLM_08_the_budget_counts_requests_per_hour(provider: respx.Route) -> None:
    bench = Bench(calls_per_hour=2)
    for k in range(3):
        await bench.run(other(k))
    assert provider.call_count == 2
    assert (bench.model.calls_this_hour, bench.model.calls_per_hour) == (2, 2)
    assert await bench.run(other(2)) == []  # nothing was asked, so nothing cools down either
    bench.clock.now += 3_600
    assert bench.model.calls_this_hour == 0
    assert len(await bench.run(other(2))) == 1
    assert (provider.call_count, bench.model.calls_this_hour) == (3, 1)


async def test_LLM_08_a_second_model_counts_too(provider: respx.Route) -> None:
    provider.mock(return_value=httpx.Response(429))
    bench = Bench(calls_per_hour=3)
    await bench.run(other(0))
    await bench.run(other(1))
    assert (provider.call_count, bench.model.calls_this_hour) == (3, 3)


async def test_LLM_09_a_stored_suggestion_means_no_request(provider: respx.Route) -> None:
    bench = Bench()
    await bench.store.replace_plan_suggestions("one", FID, [_finding("old_rule")], NOW)
    assert await bench.run() == []  # the rules have nothing to say any more
    assert provider.call_count == 0


async def test_LLM_09_a_models_index_is_checked_again_and_stays(provider: respx.Route) -> None:
    bench = Bench()
    [first] = await bench.run()
    [second] = await bench.run()
    assert provider.call_count == 1
    assert second.model_copy(update={"last_confirmed_at": first.last_confirmed_at}) == first
    assert second.last_confirmed_at >= first.last_confirmed_at

    bench.engine.error = None
    bench.catalog.found = facts(EXISTING)
    assert await bench.run() == []  # someone created it
    assert provider.call_count == 1


async def test_LLM_09_other_advice_of_a_model_stays_too(provider: respx.Route) -> None:
    provider.mock(return_value=reply(kind="rewrite"))
    bench = Bench()
    assert await bench.run() != []
    assert [s.kind for s in await bench.run()] == ["rewrite"]
    assert provider.call_count == 1


async def test_LLM_09_a_failed_check_keeps_the_index_as_unverified(
    provider: respx.Route, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def broken(*_: object, **__: object) -> None:
        raise RuntimeError(SECRET)

    bench = Bench()
    await bench.run()
    monkeypatch.setattr(bench.worker.verifier, "verify", broken_after(bench, broken))
    [found] = await bench.run()
    assert (found.verification.status, found.verification.reason) == (
        "unverified",
        "verification_failed",
    )


def broken_after(bench: Bench, broken: Callable[..., Any]) -> Callable[..., Any]:
    """The rules' own (empty) verification passes; the model's fails."""
    real = bench.worker.verifier.verify

    async def verify(
        conn: Any, sql: Any, params: Any, plan: Any, suggestions: Any, *rest: Any
    ) -> Any:
        if suggestions:
            return await broken()
        return await real(conn, sql, params, plan, suggestions, *rest)

    return verify


async def test_LLM_10_an_index_of_the_rules_means_no_request(provider: respx.Route) -> None:
    bench = Bench(rules=default_rules())
    assert [s.rule_name for s in await bench.run()] == ["selective_seq_scan"]
    assert provider.call_count == 0


async def test_LLM_11_one_cascade_per_statement_and_cooldown(provider: respx.Route) -> None:
    provider.mock(return_value=httpx.Response(500))
    bench = Bench(cooldown_s=60.0)
    await bench.run()
    await bench.run()
    assert provider.call_count == 2  # one cascade: both models
    bench.clock.now += 60
    await bench.run()
    assert provider.call_count == 4


async def test_the_cooldown_map_is_bounded(provider: respx.Route) -> None:
    model = ModelFallback(config(calls_per_hour=1), now=Clock(), wall_clock=Clock())
    for k in range(2_049):
        model.cooldowns.start(f"{k:016x}")
    assert len(model.cooldowns) == 2_048
    assert not model.cooldowns.active(f"{0:016x}") and model.cooldowns.active(f"{2_048:016x}")


# ---------------------------------------------------------------------------
# What is sent, and what is logged (LLM-12 to LLM-14)
# ---------------------------------------------------------------------------


async def test_LLM_12_the_request_holds_no_literal(provider: respx.Route) -> None:
    await Bench(temperature=0.25).run()
    request = provider.calls[0].request
    raw = request.content.decode()
    assert SECRET not in raw
    body = json.loads(raw)
    assert set(body) == {"model", "temperature", "response_format", "messages"}
    assert (body["model"], body["temperature"]) == ("a/one", 0.25)
    assert body["response_format"] == {"type": "json_object"}
    system, user = body["messages"]
    assert (system["role"], user["role"]) == ("system", "user")
    assert "select id from lab.customers where email = ?" in user["content"]
    assert '"Node Type": "Seq Scan"' in user["content"]
    prompt = " ".join(system["content"].split())
    assert "EXPLAIN (FORMAT JSON, VERBOSE)" in prompt
    assert "estimates" in prompt and "without ANALYZE" in prompt
    for field in ("diagnosis", "suggestion", "confidence", "kind"):
        assert field in prompt
    assert request.headers["authorization"] == f"Bearer {KEY}"


@pytest.mark.parametrize(
    ("answers", "requests", "found"),
    [
        ([httpx.Response(401), reply()], 1, 0),
        ([httpx.Response(429), reply()], 2, 1),
        ([httpx.Response(500), reply()], 2, 1),
        ([httpx.Response(404), reply()], 2, 1),
        ([httpx.Response(302, headers={"location": "https://elsewhere.test"}), reply()], 2, 1),
        ([httpx.ConnectError("no"), reply()], 2, 1),
        ([httpx.ReadTimeout("slow"), reply()], 2, 1),
        ([httpx.Response(500), httpx.Response(503)], 2, 0),
        ([httpx.ConnectError(KEY), httpx.ReadError(SECRET)], 2, 0),
    ],
    ids=["401", "429", "500", "404", "redirect", "connect", "timeout", "all 5xx", "no network"],
)
async def test_LLM_13_LLM_14_the_cascade_and_its_records(
    provider: respx.Route,
    caplog: pytest.LogCaptureFixture,
    answers: list[Any],
    requests: int,
    found: int,
) -> None:
    provider.side_effect = answers
    with caplog.at_level(logging.DEBUG):
        assert len(await Bench().run()) == found
    assert provider.call_count == requests
    text = "".join(logging.Formatter().format(r) + str(vars(r)) for r in caplog.records)
    assert KEY not in text and SECRET not in text
    ours = [r for r in caplog.records if r.name.startswith("slowquery_detective")]
    if found == 0:
        assert [r for r in ours if r.levelno >= logging.WARNING]


async def test_repeated_failures_are_logged_once_a_minute(
    provider: respx.Route, caplog: pytest.LogCaptureFixture
) -> None:
    provider.mock(return_value=httpx.Response(401))
    bench = Bench(calls_per_hour=100)
    with caplog.at_level(logging.INFO, logger="slowquery_detective"):
        for k in range(5):
            await bench.run(other(k))
    assert provider.call_count == 5
    assert [r.levelname for r in caplog.records if "llm" in r.getMessage()] == ["ERROR"]


async def test_the_deadline_ends_the_cascade(provider: respx.Route) -> None:
    import asyncio
    import time

    asked: list[httpx.Request] = []

    async def slow(request: httpx.Request) -> httpx.Response:
        asked.append(request)
        await asyncio.sleep(30)
        return reply()

    provider.side_effect = slow
    bench = Bench(deadline_s=1.0)
    start = time.perf_counter()
    assert await bench.run() == []
    assert time.perf_counter() - start < 3
    assert len(asked) == 1  # the second model gets no turn


# ---------------------------------------------------------------------------
# Installs (BD-08) and lifespans
# ---------------------------------------------------------------------------


def installed(**changes: Any) -> tuple[FastAPI, Detective, ModelFallback]:
    app = FastAPI()
    engine = create_async_engine("postgresql+asyncpg://u:p@127.0.0.1:1/db")
    detective = install(
        app, engine, service="one", enable_llm=True, llm_config=config(**changes), rules=()
    )
    runtime = detective._runtime
    assert runtime is not None
    runtime.worker._engine_factory = lambda *_: cast(AsyncEngine, FakeEngine([PLAN]))
    runtime.worker._catalog = cast(Any, StaticCatalog(facts()))
    model = runtime.worker.model
    assert isinstance(model, ModelFallback)
    return app, detective, model


async def explain_one(detective: Detective) -> None:
    runtime = detective._runtime
    assert runtime is not None
    runtime.worker.submit(ExplainJob(fingerprint(SQL), SQL, (SECRET,), 500.0, 0.0))
    await runtime.worker.drain()


async def test_BD_08_two_installs_share_nothing(provider: respx.Route) -> None:
    app_a, a, model_a = installed(calls_per_hour=1)
    app_b, b, model_b = installed(calls_per_hour=5)
    async with app_a.router.lifespan_context(app_a), app_b.router.lifespan_context(app_b):
        await explain_one(a)
        assert (model_a.calls_this_hour, model_b.calls_this_hour) == (1, 0)
        assert model_a.cooldowns.active(FID) and not model_b.cooldowns.active(FID)
        await explain_one(b)  # neither a's cooldown nor its spent budget counts here
        llm = (await b.status()).llm
        assert (llm.state, llm.calls_this_hour, llm.calls_per_hour) == ("enabled", 1, 5)
        assert (await a.status()).llm.calls_per_hour == 1
    assert provider.call_count == 2


async def test_the_client_closes_with_the_lifespan_and_opens_again(provider: respx.Route) -> None:
    app, detective, model = installed()
    for expected in (1, 2):
        async with app.router.lifespan_context(app):
            model.cooldowns.clear()
            assert detective.store is not None
            await detective.store.replace_plan_suggestions("one", FID, [], NOW)
            runtime = detective._runtime
            assert runtime is not None
            runtime.worker._cooldowns.clear()
            await explain_one(detective)
            assert provider.call_count == expected
        assert model.closed
