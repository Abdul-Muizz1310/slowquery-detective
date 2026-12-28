"""Spec 08 sections 19.1 to 19.5: the producer on Postgres, with the wheel in its own environment.

One run of ``scripts/showcase.py`` serves most cases: it builds the wheel, installs it apart from
this checkout, runs every lab case twice and writes the bundle.
"""

from __future__ import annotations

import copy
import json
import os
import subprocess
from collections.abc import AsyncIterator, Iterator
from contextlib import nullcontext
from datetime import UTC, datetime
from importlib import metadata
from pathlib import Path
from typing import Any

import asyncpg
import lab_run
import pytest
from bundle_json import (
    BundleError,
    check_files,
    check_parity,
    load_strict,
    validate_envelope,
    write_rule5,
)
from lab_cases import CANARY_SQL, CASES

import showcase
from slowquery_detective import explain as explain_module
from slowquery_detective.core.fingerprint import fingerprint
from tests.integration.conftest import drop_lab_indexes

pytestmark = pytest.mark.integration

ROOT = Path(__file__).resolve().parents[2]
CANARY = "canary-3f9a7c1e-not-a-secret"
ENV = {"SHOWCASE_CANARY": CANARY}
COMMIT, BUILT_AT = "0123456789abcdef0123456789abcdef01234567", "2026-12-28T12:00:00Z"
PINS = json.loads((ROOT / "showcase" / "runtime-pins.json").read_text())
LIBRARY_FIELDS = (
    "fingerprint",
    "plan_before",
    "catalog_facts",
    "rule_findings",
    "findings",
    "plan_after_create_index",
)


@pytest.fixture(scope="module")
def dist(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """The wheel of this checkout, as the release builds it."""
    folder = tmp_path_factory.mktemp("dist")
    subprocess.run(
        ["uv", "build", "--wheel", "--out-dir", str(folder), str(ROOT)],
        check=True,
        capture_output=True,
    )
    return folder


@pytest.fixture(scope="module")
def out(dist: Path, lab_dsn: str, tmp_path_factory: pytest.TempPathFactory) -> Path:
    """The folder that a whole run leaves."""
    [wheel] = dist.glob("*.whl")
    version = wheel.name.split("-")[1]
    folder = tmp_path_factory.mktemp("showcase")
    header = {
        "schema": "muizz.docs/1",
        "package": "slowquery-detective",
        "version": version,
        "tag": f"v{version}",
        "commit": COMMIT,
        "built_at": BUILT_AT,
        "files": [],
    }
    (folder / f"docs-slowquery-detective-{version}.json").write_bytes(write_rule5(header))
    with pytest.MonkeyPatch.context() as patch:
        patch.setenv("SHOWCASE_CANARY", CANARY)
        patch.setenv("SLOWQUERY_THRESHOLD_MS", "600000")  # a stray setting must not reach the lab
        code = showcase.main(
            [
                *("--dist", str(dist), "--out", str(folder), "--tag", f"v{version}"),
                *("--commit", COMMIT, "--built-at", BUILT_AT, "--ci-run-url"),
                "https://github.com/Abdul-Muizz1310/slowquery-detective/actions/runs/0",
            ],
            lab=lambda: nullcontext(lab_dsn),
        )
    assert code == 0
    return folder


@pytest.fixture(scope="module")
def written(out: Path) -> bytes:
    [path] = out.glob("showcase-slowquery-detective-*.json")
    return path.read_bytes()


@pytest.fixture(scope="module")
def envelope(written: bytes) -> dict[str, Any]:
    value = load_strict(written)
    assert isinstance(value, dict)
    return value


@pytest.fixture(scope="module")
def cases(envelope: dict[str, Any]) -> dict[str, dict[str, Any]]:
    return {case["id"]: case for case in envelope["payload"]["cases"]}


@pytest.fixture()
async def direct(lab_dsn: str) -> AsyncIterator[asyncpg.Connection]:
    conn = await asyncpg.connect(lab_dsn)
    try:
        yield conn
    finally:
        await drop_lab_indexes(conn)
        await conn.close()


# ---------------------------------------------------------------------------
# The whole run
# ---------------------------------------------------------------------------


def test_SH_01_the_run_writes_a_valid_bundle(
    out: Path, dist: Path, written: bytes, envelope: dict[str, Any]
) -> None:
    validate_envelope(envelope)
    assert write_rule5(envelope) == written  # P-23
    [wheel] = dist.glob("*.whl")
    check_files(envelope, {wheel.name: wheel.read_bytes()})
    check_parity(envelope, PINS)
    assert len(list(out.iterdir())) == 2  # the snapshot and the envelope: nothing else is left


async def test_P_35_the_engines_are_those_that_ran(
    envelope: dict[str, Any], direct: asyncpg.Connection
) -> None:
    engines = envelope["engines"]
    assert engines["postgres"] == await direct.fetchval("SHOW server_version")
    assert engines["hypopg"] == await direct.fetchval(
        "SELECT extversion FROM pg_extension WHERE extname = 'hypopg'"
    )
    for name, value in envelope["engine_settings"].items():
        assert value == await direct.fetchval(f"SHOW {name}")
    assert envelope["machine"]["label"] == (
        "local run"
        if os.environ.get("RUNNER_ENVIRONMENT") != "github-hosted"
        else f"github-hosted {envelope['machine']['runner_image']}"
    )


async def test_SH_11_the_fields_and_the_real_row_counts(
    cases: dict[str, dict[str, Any]], direct: asyncpg.Connection
) -> None:
    for case in CASES:
        found = cases[case.id]
        assert found["title"] == case.title
        assert found["parameters"] == [
            {"position": k, "pg_type": pg_type, "value": value, "synthetic": True}
            for k, (pg_type, value) in enumerate(case.parameters, 1)
        ]
        assert found["rows"] == {
            table: await direct.fetchval(f"SELECT count(*) FROM {table}") for table in case.tables
        }
    assert cases["join_key"]["rows"] == {"lab.customers": 50_000, "lab.orders": 500_000}


async def test_SH_11_the_types_are_those_postgres_resolves(direct: asyncpg.Connection) -> None:
    for case in CASES:
        statement = await direct.prepare(case.sql, name=case.id)
        types = await direct.fetchval(
            "SELECT parameter_types::text[] FROM pg_prepared_statements WHERE name = $1", case.id
        )
        assert types == [pg_type for pg_type, _ in case.parameters], statement.get_name()


def test_SH_05_no_parameter_value_in_what_the_library_made(
    cases: dict[str, dict[str, Any]],
) -> None:
    for case in cases.values():
        showcase.check_no_parameters(case)
        made = json.dumps({key: case[key] for key in LIBRARY_FIELDS})
        for text in ("c4242@lab.test", "'NZ'", "'paid'", "'cancelled'", "= 4242"):
            assert text not in made, (case["id"], text)


def test_the_join_condition_that_the_rule_read(cases: dict[str, dict[str, Any]]) -> None:
    """Contract 4.5, join_key: it reads `Hash Cond: (o.customer_id = c.id)`."""
    assert '"Hash Cond": "(o.customer_id = c.id)"' in json.dumps(cases["join_key"]["plan_before"])


def test_the_in_list_case_has_a_plan_and_no_finding(cases: dict[str, dict[str, Any]]) -> None:
    case = cases["in_list_collapse"]
    assert case["plan_before"] is not None
    assert (case["rule_findings"], case["findings"], case["timings"]) == ([], [], None)


async def test_SH_06_the_second_pass_starts_from_an_empty_store(
    cases: dict[str, dict[str, Any]], direct: asyncpg.Connection
) -> None:
    calls = {
        row["id"]: row["call_count"]
        for row in await direct.fetch("SELECT id, call_count FROM slowquery.query_fingerprints")
    }
    for case in CASES:
        expected = 25 if case.id == "n_plus_one" else 1
        assert calls[cases[case.id]["fingerprint"]["id"]] == expected, case.id


async def test_SH_06_the_store_is_of_another_time_than_the_first_pass(
    lab_dsn: str, direct: asyncpg.Connection, out: Path
) -> None:
    """A row that an earlier detective left is gone when a pass starts."""
    assert out.is_dir()
    await direct.execute("UPDATE slowquery.query_fingerprints SET call_count = 999")
    await lab_run.reset_store(direct)
    assert await direct.fetchval("SELECT to_regnamespace('slowquery')") is None


# ---------------------------------------------------------------------------
# SH-09: the canary
# ---------------------------------------------------------------------------


@pytest.fixture()
async def host(lab_dsn: str, direct: asyncpg.Connection) -> AsyncIterator[lab_run.Host]:
    await lab_run.reset_store(direct)
    async with lab_run.host(lab_dsn, threshold_ms=1) as made:
        yield made


async def test_SH_09_the_canary_passes_through_the_library(
    host: lab_run.Host, cases: dict[str, dict[str, Any]], written: bytes
) -> None:
    before = (await host.detective.status()).explain.outcomes.get("ok", 0)
    canary = await lab_run.send_canary(host, ENV)
    assert (await host.detective.status()).explain.outcomes["ok"] == before + 1
    assert canary.fingerprint_id == fingerprint(CANARY_SQL).id
    assert canary.fingerprint_id not in {case["fingerprint"]["id"] for case in cases.values()}
    detail = json.loads(canary.record)["query"]
    assert detail["plan"]["plan_json"]["Plan"]["Relation Name"] == "customers"
    assert len(detail["recent_samples"]) >= 1
    assert CANARY not in canary.record
    # Nothing of it is in the bundle.
    assert canary.fingerprint_id.encode() not in written
    lab_run.check_canary_absent(list(cases.values()), canary)


async def test_SH_09_a_pass_looks_for_the_canary_in_its_cases(
    lab_dsn: str, direct: asyncpg.Connection, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def leaking(*_: object) -> dict[str, object]:
        return {"fingerprint": {"id": fingerprint(CANARY_SQL).id}}

    monkeypatch.setattr(lab_run, "run_case", leaking)
    with pytest.raises(BundleError, match="SH-09"):
        await lab_run.run_pass(lab_dsn, direct, lab_run.time_of(BUILT_AT), ENV)


async def test_SH_06_the_lab_runs_two_passes(lab_dsn: str, monkeypatch: pytest.MonkeyPatch) -> None:
    runs: list[str] = []

    async def one(*_: object) -> list[dict[str, object]]:
        runs.append("pass")
        return [{"run": len(runs)}]

    monkeypatch.setattr(lab_run, "run_pass", one)
    evidence = await lab_run.run_lab(lab_dsn, lab_run.time_of(BUILT_AT), ENV)
    assert evidence["passes"] == [[{"run": 1}], [{"run": 2}]]


async def test_SH_09_a_scrubber_that_does_nothing_fails_the_job(
    host: lab_run.Host, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(explain_module, "scrub_plan", lambda plan: dict(plan))
    with pytest.raises(BundleError) as caught:
        await lab_run.send_canary(host, ENV)
    assert (caught.value.case_id, caught.value.item) == ("P-14", "S-7")


async def test_SH_09_a_canary_without_a_plan_proves_nothing(
    host: lab_run.Host, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def failing(*_: object) -> object:
        raise RuntimeError("no plan")

    monkeypatch.setattr(explain_module, "explain", failing)
    with pytest.raises(BundleError, match="SH-09"):
        await lab_run.send_canary(host, ENV)


async def test_SH_09_a_case_that_holds_the_canary_fails(
    host: lab_run.Host, cases: dict[str, dict[str, Any]]
) -> None:
    canary = await lab_run.send_canary(host, ENV)
    for key, value in (
        ("fingerprint", {"id": canary.fingerprint_id}),
        ("plan_before", canary.plan),
    ):
        changed = copy.deepcopy(cases["composite"]) | {key: value}
        with pytest.raises(BundleError, match="SH-09"):
            lab_run.check_canary_absent([changed], canary)


# ---------------------------------------------------------------------------
# P-11: the index is built, or the job fails
# ---------------------------------------------------------------------------


async def test_P_11_an_index_that_cannot_be_built_fails(direct: asyncpg.Connection) -> None:
    with pytest.raises(BundleError, match="P-11: composite"):
        await lab_run.build_index(
            direct,
            "composite",
            'CREATE INDEX CONCURRENTLY IF NOT EXISTS "x" ON "lab"."missing" USING btree ("a");',
        )


async def test_P_11_a_name_that_is_taken_is_not_an_index(direct: asyncpg.Connection) -> None:
    """``IF NOT EXISTS`` skips without an error when any relation has the name."""
    await direct.execute('CREATE TABLE lab."taken" (a int)')
    try:
        with pytest.raises(BundleError, match="P-11: composite"):
            await lab_run.build_index(
                direct,
                "composite",
                'CREATE INDEX CONCURRENTLY IF NOT EXISTS "taken" ON "lab"."orders" '
                'USING btree ("status");',
            )
    finally:
        await direct.execute('DROP TABLE lab."taken"')


async def test_P_11_a_verified_index_is_built(direct: asyncpg.Connection) -> None:
    await lab_run.build_index(
        direct,
        "composite",
        'CREATE INDEX CONCURRENTLY IF NOT EXISTS "ix_t" ON "lab"."orders" USING btree ("status");',
    )
    assert await direct.fetchval("SELECT to_regclass('lab.ix_t')") is not None


# ---------------------------------------------------------------------------
# P-21 and P-31: the wheel with only what a browser has
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def browser(dist: Path, tmp_path_factory: pytest.TempPathFactory) -> Iterator[Path]:
    [wheel] = dist.glob("*.whl")
    yield showcase.browser_environment(wheel, PINS, tmp_path_factory.mktemp("browser"))


def test_P_21_the_environment_holds_the_browser_set_and_the_wheel(browser: Path) -> None:
    listed = subprocess.run(
        ["uv", "pip", "list", "--python", str(browser), "--format", "json"],
        check=True,
        capture_output=True,
        text=True,
    )
    names = {entry["name"] for entry in json.loads(listed.stdout)}
    allowed = json.loads((ROOT / "showcase" / "browser-set.json").read_text())["packages"]
    assert names == {*allowed, "slowquery-detective"}


def test_P_21_the_wheel_repeats_every_case(browser: Path, envelope: dict[str, Any]) -> None:
    showcase.check_replay(browser, envelope, PINS)


@pytest.mark.parametrize("case_id", ["join_key", "n_plus_one"])
def test_P_21_a_recorded_result_that_the_wheel_does_not_give(
    browser: Path, envelope: dict[str, Any], case_id: str
) -> None:
    changed = copy.deepcopy(envelope)
    case = next(c for c in changed["payload"]["cases"] if c["id"] == case_id)
    case["rule_findings"][0]["confidence"] = "0.123"
    with pytest.raises(BundleError, match=f"P-21: {case_id}"):
        showcase.check_replay(browser, changed, PINS)


def test_P_31_the_wheel_names_its_version(browser: Path, envelope: dict[str, Any]) -> None:
    with pytest.raises(BundleError, match="P-31"):
        showcase.check_replay(browser, envelope | {"version": "9.9.9"}, PINS)


def test_P_09_the_lab_refuses_a_library_that_is_not_the_wheel() -> None:
    """This process imports the checkout, whatever version it has."""
    version = metadata.version("slowquery-detective")
    with pytest.raises(BundleError, match="P-09: the lab did not import the installed wheel"):
        lab_run.check_library(version)
    with pytest.raises(BundleError, match="P-09: the lab has another version"):
        lab_run.check_library("9.9.9")


def test_the_time_of_the_findings() -> None:
    assert lab_run.time_of(BUILT_AT) == datetime(2026, 12, 28, 12, tzinfo=UTC)
