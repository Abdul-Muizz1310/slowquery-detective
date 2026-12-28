"""Run the lab cases against Postgres and record what the library says (spec 08, 19.1).

``showcase.py`` starts this file in an environment of its own that holds the built wheel, not this
checkout. A case is a real request to a FastAPI app that has the library installed; what is
recorded comes back through the library's own v1 routes.

    SHOWCASE_LAB_DSN=... SHOWCASE_CANARY=... python scripts/lab_run.py \\
        --version 0.3.0rc1 --built-at 2026-12-28T12:00:00Z --evidence evidence.json
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import platform
import statistics
import sys
import time
import uuid
from collections.abc import AsyncIterator, Callable, Iterator, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from importlib import metadata
from pathlib import Path
from typing import Any, Final

import asyncpg
import httpx
from bundle_json import (
    CANARY_VARIABLE,
    REQUEST_LABEL,
    STATISTIC,
    BundleError,
    scan,
    write_rule5,
)
from fastapi import FastAPI, Request
from lab_cases import CANARY_SQL, CASES, SHORT_IN_LIST, LabCase, Values
from pydantic import JsonValue
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

import slowquery_detective
from slowquery_detective import Detective, install
from slowquery_detective.catalog_lookup import CatalogLookup
from slowquery_detective.core.bundle import bundle_value, canonical_json
from slowquery_detective.core.catalog import CatalogFacts
from slowquery_detective.core.ddl import render_hypothetical_index
from slowquery_detective.core.fingerprint import Fingerprint, fingerprint
from slowquery_detective.core.plan import parse_plan
from slowquery_detective.core.rules import run_rules
from slowquery_detective.core.rules.base import RuleContext, RuleSettings, Suggestion
from slowquery_detective.core.schemas import SuggestionV1, fingerprint_v1
from slowquery_detective.core.scrub import scrub_plan
from slowquery_detective.testing import drain
from slowquery_detective.verify import verify_suggestions

DSN_VARIABLE: Final = "SHOWCASE_LAB_DSN"
WARMUPS: Final = 3
RUNS: Final = 30
WAIT_S: Final = 0.01  # how long a call that must be slow waits: ten times the threshold
DEADLINE_S: Final = 30.0
ENGINES: Final = ("sqlglot", "pydantic", "sqlalchemy", "asyncpg", "fastapi")
SETTINGS: Final = (
    "random_page_cost",
    "effective_cache_size",
    "work_mem",
    "max_parallel_workers_per_gather",
    "jit",
)
_LAB_INDEXES: Final = (
    "SELECT i.indexrelid::regclass::text AS name, i.indisprimary, i.indisvalid FROM pg_index i "
    "JOIN pg_class t ON t.oid = i.indrelid WHERE t.relnamespace = 'lab'::regnamespace"
)


def time_of(text: str) -> datetime:
    """The contract's form of a time, ``2026-12-28T12:00:00Z``."""
    return datetime.strptime(text, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=UTC)


def _sqlalchemy_url(dsn: str) -> str:
    return dsn.replace("postgresql://", "postgresql+asyncpg://", 1)


# ---------------------------------------------------------------------------
# The app that has the library installed
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class Host:
    """A FastAPI app with the library on it, and a client that talks to it."""

    client: httpx.AsyncClient
    detective: Detective
    work: dict[str, tuple[str, Sequence[Values]]] = field(default_factory=dict)

    async def send(self, name: str, sql: str, calls: Sequence[Values]) -> str:
        """Run ``sql`` once per entry of ``calls``, all in one request; returns the request's id."""
        self.work[name] = (sql, calls)
        request_id = uuid.uuid4().hex
        answer = await self.client.get(f"/lab/{name}", headers={"X-Request-Id": request_id})
        answer.raise_for_status()
        return request_id

    async def read(self, path: str) -> dict[str, Any]:
        """The body of one of the library's v1 routes."""
        answer = await self.client.get(f"{self.detective.settings.mount_path}/v1/{path}")
        answer.raise_for_status()
        body: dict[str, Any] = answer.json()
        return body


@asynccontextmanager
async def host(dsn: str, *, threshold_ms: int | None = None) -> AsyncIterator[Host]:
    """The app on the lab database, with its store in the same database, while it runs."""
    engine = create_async_engine(_sqlalchemy_url(dsn))
    app = FastAPI()

    async def everyone(_: Request) -> bool:
        return True

    detective = install(
        app,
        engine,
        service="showcase-lab",
        store_url=dsn,
        threshold_ms=threshold_ms,
        authorize=everyone,
        trust_request=lambda _: True,  # every request here is the harness's own
    )
    transport = httpx.ASGITransport(app=app)
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(transport=transport, base_url="http://lab") as client,
    ):
        made = Host(client, detective)

        @app.get("/lab/{name}")
        async def run(name: str) -> int:
            sql, calls = made.work[name]
            rows = 0
            async with engine.connect() as conn:
                for values in calls:
                    rows += len((await conn.exec_driver_sql(sql, values or None)).all())
            return rows

        yield made
    await engine.dispose()


# ---------------------------------------------------------------------------
# The database around the cases
# ---------------------------------------------------------------------------


async def reset_store(direct: asyncpg.Connection) -> None:
    """Drop all that an earlier detective stored: the next one migrates and explains anew."""
    await direct.execute("DROP SCHEMA IF EXISTS slowquery CASCADE")


async def drop_indexes(direct: asyncpg.Connection) -> None:
    for index in await direct.fetch(_LAB_INDEXES):
        if not index["indisprimary"]:
            await direct.execute(f"DROP INDEX {index['name']}")


async def build_index(direct: asyncpg.Connection, case_id: str, sql: str) -> None:
    """Run the suggested statement as a user would.

    Raises:
        BundleError: P-11, the statement failed or left no valid index. ``IF NOT EXISTS`` skips
            without an error when the name is taken.
    """

    async def valid() -> int:
        return sum(index["indisvalid"] for index in await direct.fetch(_LAB_INDEXES))

    before = await valid()
    try:
        await direct.execute(sql)
    except asyncpg.PostgresError as exc:
        raise BundleError("P-11", f"{case_id}: {type(exc).__name__}") from exc
    if await valid() != before + 1:
        raise BundleError("P-11", f"{case_id}: no new valid index")


@asynccontextmanager
async def _held(direct: asyncpg.Connection, table: str | None) -> AsyncIterator[Callable[[], Any]]:
    """Lock ``table``; the caller awaits the yielded function once its statement is on its way."""
    if table is None:

        async def nothing() -> None:
            return

        yield nothing
        return
    async with direct.transaction():
        await direct.execute(f"LOCK TABLE {table} IN ACCESS EXCLUSIVE MODE")

        async def until_it_waits() -> None:
            waiting = "SELECT count(*) FROM pg_locks WHERE NOT granted AND relation = $1::regclass"
            async with asyncio.timeout(DEADLINE_S):
                while not await direct.fetchval(waiting, table):
                    await asyncio.sleep(0.001)
            await asyncio.sleep(WAIT_S)

        yield until_it_waits


async def _send(target: Host, direct: asyncpg.Connection, case: LabCase) -> str:
    name = case.id.replace("_", "-")
    async with asyncio.TaskGroup() as group, _held(direct, case.waits_for) as until_it_waits:
        request = group.create_task(target.send(name, case.sql, case.calls))
        await until_it_waits()
    return request.result()


async def _explain(direct: asyncpg.Connection, case: LabCase) -> dict[str, Any]:
    raw = await direct.fetchval("EXPLAIN (FORMAT JSON, VERBOSE) " + case.sql, *case.values)
    plan: dict[str, Any] = json.loads(raw)[0]
    return plan


def _nodes(node: Mapping[str, Any]) -> Iterator[Mapping[str, Any]]:
    yield node
    for child in node.get("Plans", ()):
        yield from _nodes(child)


async def _time(direct: asyncpg.Connection, case: LabCase) -> dict[str, JsonValue]:
    """Client wall time of the statement: ``RUNS`` runs after ``WARMUPS``, in microseconds."""
    took = []
    for run in range(WARMUPS + RUNS):
        start = time.perf_counter_ns()
        await direct.fetch(case.sql, *case.values)
        if run >= WARMUPS:
            took.append((time.perf_counter_ns() - start) / 1000)
    took.sort()
    nearest_rank = -(-95 * len(took) // 100) - 1
    return {"median_us": round(statistics.median(took)), "p95_us": round(took[nearest_rank])}


# ---------------------------------------------------------------------------
# The canary (19.5)
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class Canary:
    """What the library stored of the canary statement. None of it may be published."""

    fingerprint_id: str
    plan: JsonValue
    record: str


async def send_canary(target: Host, env: Mapping[str, str]) -> Canary:
    """Run the statement with the secret in it, and scan all that the library kept of it.

    Raises:
        BundleError: P-14 when the record holds the secret; SH-09 when the record is too thin to
            prove anything.
    """
    secret = env.get(CANARY_VARIABLE, "")
    if not secret or "'" in secret:
        raise BundleError("P-14", f"{CANARY_VARIABLE} is not set, or has a quote")
    request_id = await target.send("canary", CANARY_SQL.format(secret), [()])
    await drain(target.detective)
    fingerprint_id = fingerprint(CANARY_SQL).id
    detail = await target.read(f"queries/{fingerprint_id}")
    request = await target.read(f"requests/{request_id}")
    if detail["plan"] is None or not detail["recent_samples"] or not request["statements"]:
        raise BundleError("SH-09", "the canary's record lacks a plan, a sample or its request")
    record = write_rule5({"query": bundle_value(detail), "request": bundle_value(request)}).decode()
    scan(record, env)
    return Canary(fingerprint_id, bundle_value(detail["plan"]["plan_json"]), record)


def check_canary_absent(cases: Sequence[Mapping[str, JsonValue]], canary: Canary) -> None:
    """SH-09: what is published has neither the canary's fingerprint nor its plan."""
    text = canonical_json([dict(case) for case in cases])
    if canary.fingerprint_id in text or canonical_json(canary.plan) in text:
        raise BundleError("SH-09", "a case holds the canary's fingerprint or plan")


# ---------------------------------------------------------------------------
# One case
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class Lab:
    """All that a pass uses."""

    slow: Host  # threshold 1 ms: every call of a case is explained
    quiet: Host  # the default threshold: a fast call is counted, not explained
    direct: asyncpg.Connection
    engine: AsyncEngine  # the harness's own: the library does not watch it
    built_at: datetime


async def _recorded(
    target: Host, case: LabCase, request_id: str
) -> tuple[Fingerprint, dict[str, JsonValue] | None, int]:
    """What the library recorded of the case: its fingerprint, its plan and the number of calls."""
    fp = fingerprint(case.sql)
    [statement] = (await target.read(f"requests/{request_id}"))["statements"]
    if (statement["id"], statement["fingerprint"]) != (fp.id, fp.canonical_sql):
        raise BundleError("P-28", f"{case.id}: the request recorded another statement")
    plan = (await target.read(f"queries/{fp.id}"))["plan"]
    if plan is None:
        return fp, None, statement["calls"]
    encoded = bundle_value(plan["plan_json"])
    assert isinstance(encoded, dict)
    return fp, encoded, statement["calls"]


async def _rules(
    lab: Lab, case: LabCase, fp: Fingerprint, plan: dict[str, JsonValue] | None, calls: int
) -> tuple[CatalogFacts, tuple[Suggestion, ...]]:
    """The rules on what the bundle records, as the browser entry runs them."""
    typed = None if plan is None else parse_plan(plan)
    catalog = CatalogFacts()
    if typed is not None:
        async with lab.engine.connect() as conn:
            catalog = await CatalogLookup().facts(conn, typed, fp.query)
    result = run_rules(
        RuleContext(
            fingerprint_id=fp.id,
            canonical_sql=fp.canonical_sql,
            kind=fp.kind,
            query=fp.query,
            plan=typed,
            catalog=catalog,
            request_calls=calls if case.origin == "traffic" else None,
            settings=RuleSettings(),
        )
    )
    if result.failures:
        raise BundleError("P-28", f"{case.id}: the rule {result.failures[0].rule_name} failed")
    return catalog, result.suggestions


async def _hypopg(
    lab: Lab, case: LabCase, rules: Sequence[Suggestion], findings: Sequence[SuggestionV1]
) -> dict[str, JsonValue] | None:
    """Plan the statement with the hypothetical index once more, apart from the library.

    The verdict does not say whether the planner used the index. This does, and its costs must
    be those of the verdict.
    """
    costed = [
        k
        for k, finding in enumerate(findings)
        if finding.kind == "index" and finding.verification.est_cost_after is not None
    ]
    if not costed:
        return None
    verified = [k for k in costed if findings[k].verification.status == "verified"]
    chosen = (verified or costed)[0]
    [index] = [s.index for s in rules if s.rule_name == findings[chosen].rule_name]
    assert index is not None
    async with lab.direct.transaction():
        await lab.direct.execute("SELECT hypopg_reset()")
        before = await _explain(lab.direct, case)
        name = await lab.direct.fetchval(
            "SELECT indexname FROM hypopg_create_index($1)", render_hypothetical_index(index)
        )
        after = await _explain(lab.direct, case)
        await lab.direct.execute("SELECT hypopg_reset()")
    costs = (before["Plan"]["Total Cost"], after["Plan"]["Total Cost"])
    verdict = findings[chosen].verification
    if costs != (verdict.est_cost_before, verdict.est_cost_after):
        raise BundleError("P-10", f"{case.id}: the verdict's costs are not HypoPG's")
    return {
        "finding_index": chosen,
        "version": await lab.direct.fetchval(
            "SELECT extversion FROM pg_extension WHERE extname = 'hypopg'"
        ),
        "est_cost_before": bundle_value(costs[0]),
        "est_cost_after": bundle_value(costs[1]),
        "used_index": any(node.get("Index Name") == name for node in _nodes(after["Plan"])),
    }


async def run_case(lab: Lab, case: LabCase) -> dict[str, JsonValue]:
    """Everything the contract wants of one case (contract 4.2)."""
    await drop_indexes(lab.direct)
    if case.needs_index is not None:
        await lab.direct.execute(case.needs_index)
    target = lab.quiet if case.origin == "traffic" else lab.slow
    request_id = await _send(target, lab.direct, case)
    await drain(target.detective)

    fp, plan, calls = await _recorded(target, case, request_id)
    catalog, rules = await _rules(lab, case, fp, plan, calls)
    findings = await verify_suggestions(
        lab.engine,
        sql=case.sql,
        parameters=case.values,
        suggestions=rules,
        catalog=catalog,
        origin=case.origin,
        confirmed_at=lab.built_at,
    )
    result: dict[str, JsonValue] = {
        "id": case.id,
        "title": case.title,
        "demonstrates": case.demonstrates,
        "rows": {
            table: await lab.direct.fetchval(f"SELECT count(*) FROM {table}")
            for table in case.tables
        },
        "sql": case.sql,
        "parameters": [
            {"position": k, "pg_type": pg_type, "value": value, "synthetic": True}
            for k, (pg_type, value) in enumerate(case.parameters, 1)
        ],
        "fingerprint": bundle_value(fingerprint_v1(fp)),
        "plan_before": plan,
        "catalog_facts": bundle_value(catalog),
        "rule_findings": bundle_value(rules),
        "findings": bundle_value(findings),
        "hypopg": await _hypopg(lab, case, rules, findings),
        "ddl_executed": False,
        "plan_after_create_index": None,
        "est_cost_after_real_index": None,
        "timings": None,
        "request": {"request_label": REQUEST_LABEL, "calls": calls}
        if case.origin == "traffic"
        else None,
    }
    if any(finding.kind == "index" for finding in findings):
        before = await _time(lab.direct, case)
        after = None
        for finding in findings:
            if finding.verification.status == "verified" and finding.sql is not None:
                await build_index(lab.direct, case.id, finding.sql)
                for table in case.tables:
                    await lab.direct.execute(f"ANALYZE {table}")
                real = await _explain(lab.direct, case)
                result |= {
                    "ddl_executed": True,
                    "plan_after_create_index": bundle_value(scrub_plan(real)),
                    "est_cost_after_real_index": bundle_value(real["Plan"]["Total Cost"]),
                }
                after = await _time(lab.direct, case)
        result["timings"] = {
            "method": {
                "runs": RUNS,
                "warmup": WARMUPS,
                "statistic": STATISTIC,
                "client": f"asyncpg {metadata.version('asyncpg')}",
            },
            "before_us": before,
            "after_us": after,
        }
    return result


# ---------------------------------------------------------------------------
# The run
# ---------------------------------------------------------------------------


async def run_pass(
    dsn: str, direct: asyncpg.Connection, built_at: datetime, env: Mapping[str, str]
) -> list[dict[str, JsonValue]]:
    """Every case once, on a store that starts empty and a detective that starts new."""
    await drop_indexes(direct)
    await reset_store(direct)
    engine = create_async_engine(_sqlalchemy_url(dsn))
    try:
        async with host(dsn, threshold_ms=1) as slow, host(dsn) as quiet:
            canary = await send_canary(slow, env)
            lab = Lab(slow, quiet, direct, engine, built_at)
            cases = [await run_case(lab, case) for case in CASES]
    finally:
        await engine.dispose()
    check_canary_absent(cases, canary)
    return cases


async def run_lab(dsn: str, built_at: datetime, env: Mapping[str, str]) -> dict[str, JsonValue]:
    """Both passes (SH-06), and the versions and settings they ran with."""
    if fingerprint(SHORT_IN_LIST).id != fingerprint(CASES[-1].sql).id:
        raise BundleError("P-28", "in_list_collapse: a list of three has another fingerprint")
    direct: asyncpg.Connection = await asyncpg.connect(dsn)
    try:
        await direct.execute("VACUUM (ANALYZE) lab.customers")
        await direct.execute("VACUUM (ANALYZE) lab.orders")
        passes: list[JsonValue] = []
        for _ in range(2):
            cases = await run_pass(dsn, direct, built_at, env)
            passes.append([*cases])
        return {
            "python": platform.python_version(),
            "engines": {
                "postgres": await direct.fetchval("SHOW server_version"),
                "hypopg": await direct.fetchval(
                    "SELECT extversion FROM pg_extension WHERE extname = 'hypopg'"
                ),
                **{name: metadata.version(name) for name in ENGINES},
            },
            "engine_settings": {name: await direct.fetchval(f"SHOW {name}") for name in SETTINGS},
            "passes": passes,
        }
    finally:
        await drop_indexes(direct)
        await direct.close()


def check_library(version: str) -> None:
    """The library under test is the installed wheel, not a checkout."""
    module = Path(slowquery_detective.__file__).resolve()
    if metadata.version("slowquery-detective") != version:
        raise BundleError("P-09", "the lab has another version of the library")
    if not module.is_relative_to(Path(sys.prefix).resolve()):
        raise BundleError("P-09", "the lab did not import the installed wheel")


def main() -> int:
    parser = argparse.ArgumentParser(description="Run the lab cases with the installed library.")
    parser.add_argument("--version", required=True, help="the wheel's version")
    parser.add_argument("--built-at", required=True, help="UTC, as 2026-12-28T12:00:00Z")
    parser.add_argument("--evidence", type=Path, required=True, help="the file to write")
    given = parser.parse_args()
    try:
        check_library(given.version)
        evidence = asyncio.run(
            run_lab(os.environ[DSN_VARIABLE], time_of(given.built_at), os.environ)
        )
    except BundleError as exc:
        print(f"failed: {exc}", file=sys.stderr)
        return 1
    given.evidence.write_bytes(write_rule5(evidence))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
