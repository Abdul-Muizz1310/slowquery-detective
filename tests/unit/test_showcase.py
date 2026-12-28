"""Spec 08 sections 19.1 to 19.5: what the producer decides without a database.

The run on Postgres, and the wheel in its own environment, are in
``tests/integration/test_showcase.py``.
"""

from __future__ import annotations

import copy
import json
import zipfile
from collections.abc import Callable
from contextlib import nullcontext
from importlib import metadata
from pathlib import Path
from typing import Any

import lab_run
import pytest
from bundle_json import MANDATORY_CASES, BundleError, load_strict, write_rule5
from lab_cases import CANARY_SQL, CASES, SHORT_IN_LIST, driver_value

import showcase
from slowquery_detective.core.fingerprint import fingerprint

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "evidence-bundle"
VALID: Any = load_strict((FIXTURES / "slowquery.valid.json").read_bytes())
VERSION, COMMIT, BUILT_AT = (
    "0.3.0rc1",
    "0123456789abcdef0123456789abcdef01234567",
    "2026-12-28T12:00:00Z",
)
RUN = "https://github.com/Abdul-Muizz1310/slowquery-detective/actions/runs/0"
HEADER = {
    "schema": "muizz.docs/1",
    "package": "slowquery-detective",
    "version": VERSION,
    "tag": f"v{VERSION}",
    "commit": COMMIT,
    "built_at": BUILT_AT,
    "files": [],
}
BY_ID = {case.id: case for case in CASES}


# ---------------------------------------------------------------------------
# The cases (19.3)
# ---------------------------------------------------------------------------


def test_P_02_every_mandatory_case_in_order_then_the_optional_one() -> None:
    assert [case.id for case in CASES] == [*MANDATORY_CASES, "in_list_collapse"]


@pytest.mark.parametrize(
    ("case_id", "title", "parameters", "tables"),
    [
        (
            "selective_seq_scan",
            "Selective lookup on an unindexed column",
            [("text", "c4242@lab.test")],
            ["lab.customers"],
        ),
        (
            "composite",
            "Two filters and a sort need one composite index",
            [("bigint", "4242"), ("text", "paid")],
            ["lab.orders"],
        ),
        (
            "join_key",
            "Join key without an index on the many side",
            [("text", "NZ")],
            ["lab.customers", "lab.orders"],
        ),
        (
            "n_plus_one",
            "One request runs the same lookup 25 times",
            [("bigint", "1")],
            ["lab.orders"],
        ),
        (
            "function_index",
            "A function in the filter needs an expression index",
            [("text", "c4242@lab.test")],
            ["lab.customers"],
        ),
        (
            "honest_refusal",
            "An unselective filter gets an honest refusal",
            [("text", "cancelled")],
            ["lab.orders"],
        ),
        (
            "in_list_collapse",
            "Bound IN lists collapse to one fingerprint",
            [("integer", str(n)) for n in range(1, 11)],
            ["lab.orders"],
        ),
    ],
)
def test_SH_11_the_case_fields_of_the_spec(
    case_id: str, title: str, parameters: list[tuple[str, str]], tables: list[str]
) -> None:
    case = BY_ID[case_id]
    assert (case.title, list(case.parameters), list(case.tables)) == (title, parameters, tables)
    assert case.sql.count("$") == len(parameters)


def test_SH_11_the_n_plus_one_case_runs_for_25_customers() -> None:
    assert BY_ID["n_plus_one"].calls == tuple((n,) for n in range(1, 26))
    assert BY_ID["n_plus_one"].origin == "traffic"
    others = [case for case in CASES if case.id != "n_plus_one"]
    assert {case.origin for case in others} == {"plan"}
    for case in others:
        assert case.calls == (case.values,)


@pytest.mark.parametrize(
    ("pg_type", "value", "expected"),
    [("bigint", "4242", 4242), ("integer", "10", 10), ("text", "4242", "4242")],
)
def test_SH_11_a_value_in_its_type(pg_type: str, value: str, expected: object) -> None:
    converted = driver_value(pg_type, value)
    assert (converted, type(converted)) == (expected, type(expected))


@pytest.mark.parametrize("pg_type", ["numeric", "int8", "", "TEXT"])
def test_SH_11_an_unknown_type_fails(pg_type: str) -> None:
    with pytest.raises(BundleError, match="SH-11") as caught:
        driver_value(pg_type, "12.5")
    assert "12.5" not in str(caught.value)


def test_SH_09_the_canary_has_a_fingerprint_of_its_own() -> None:
    canary = fingerprint(CANARY_SQL.format("canary-3f9a7c1e-not-a-secret"))
    assert canary.id == fingerprint(CANARY_SQL).id
    assert canary.id not in {fingerprint(case.sql).id for case in CASES}
    assert "canary" not in canary.canonical_sql


def test_the_two_in_lists_have_one_fingerprint() -> None:
    assert SHORT_IN_LIST.count("$") == 3
    assert fingerprint(SHORT_IN_LIST).id == fingerprint(BY_ID["in_list_collapse"].sql).id


# ---------------------------------------------------------------------------
# SH-05: no parameter value in what the library made
# ---------------------------------------------------------------------------


def _case(case_id: str) -> dict[str, Any]:
    found: dict[str, Any] = next(c for c in VALID["payload"]["cases"] if c["id"] == case_id)
    return copy.deepcopy(found)


def test_SH_05_the_valid_bundle_holds_no_parameter_value() -> None:
    for case in VALID["payload"]["cases"]:
        showcase.check_no_parameters(case)


@pytest.mark.parametrize(
    ("case_id", "leak"),
    [
        ("composite", lambda c: c["fingerprint"].update(canonical_sql="select 1 where a = 'paid'")),
        ("composite", lambda c: c["plan_before"]["Plan"].update(Filter="(customer_id = 4242)")),
        ("composite", lambda c: c["plan_before"]["Plan"].update(Filter="(x = '4242'::bigint)")),
        ("composite", lambda c: c["plan_before"]["Plan"].update({"4242": "x"})),
        ("composite", lambda c: c["findings"][0].update(rationale="for customer 4242")),
        ("composite", lambda c: c["rule_findings"][0].update(rationale="status paid")),
        ("composite", lambda c: c["plan_after_create_index"]["Plan"].update(Filter="= 'paid'")),
        ("selective_seq_scan", lambda c: c["catalog_facts"]["relations"][0].update(
            name="c4242@lab.test")),
        ("in_list_collapse", lambda c: c["plan_before"]["Plan"].update(
            {"Index Cond": "(id = ANY ('{4241,4242}'::integer[]))"})),
    ],
)  # fmt: skip
def test_SH_05_a_leaked_value_fails(case_id: str, leak: Callable[[dict[str, Any]], None]) -> None:
    case = _case(case_id)
    leak(case)
    with pytest.raises(BundleError, match=f"SH-05: {case_id}"):
        showcase.check_no_parameters(case)


def test_SH_05_a_short_number_is_looked_for_in_plans_only() -> None:
    """The ids 1 to 25: '25 times in one request' is no leak, `customer_id = 1` is one."""
    case = _case("in_list_collapse")
    case["parameters"] = [{"position": 1, "pg_type": "integer", "value": "3", "synthetic": True}]
    case["findings"] = [{"rationale": "it ran 3 times", "est": "3.0"}]
    case["plan_before"] = {"Plan": {"Plan Rows": 3, "Total Cost": "3.0", "Filter": "(id = $3)"}}
    showcase.check_no_parameters(case)
    case["plan_before"]["Plan"]["Filter"] = "(id = 3)"
    with pytest.raises(BundleError, match="SH-05"):
        showcase.check_no_parameters(case)


# ---------------------------------------------------------------------------
# SH-06: two passes, one result
# ---------------------------------------------------------------------------


def test_SH_06_timings_and_nothing_else_may_differ() -> None:
    first = VALID["payload"]["cases"]
    second = copy.deepcopy(first)
    second[0]["timings"]["before_us"]["median_us"] += 1000
    showcase.check_same(first, second)


@pytest.mark.parametrize(
    ("field", "change"),
    [
        ("fingerprint", lambda c: c["fingerprint"].update(id="0" * 16)),
        ("plan_before", lambda c: c["plan_before"]["Plan"].update({"Total Cost": "1.0"})),
        ("catalog_facts", lambda c: c["catalog_facts"]["relations"][0].update(relpages=1)),
        ("rule_findings", lambda c: c["rule_findings"].reverse() or c["rule_findings"].pop()),
        ("findings", lambda c: c["findings"][0].update(confidence="0.1")),
        ("hypopg", lambda c: c["hypopg"].update(est_cost_after="1.0")),
        ("est_cost_after_real_index", lambda c: c.update(est_cost_after_real_index="1.0")),
        ("plan_after_create_index", lambda c: c["plan_after_create_index"]["Plan"].update(x=1)),
        ("rows", lambda c: c["rows"].update({"lab.orders": 1})),
    ],
)
def test_SH_06_a_result_that_differs_fails(
    field: str, change: Callable[[dict[str, Any]], object]
) -> None:
    second = copy.deepcopy(VALID["payload"]["cases"])
    change(second[1])
    with pytest.raises(BundleError, match=f"SH-06: composite: {field}"):
        showcase.check_same(VALID["payload"]["cases"], second)


def test_SH_06_a_missing_case_fails() -> None:
    cases = VALID["payload"]["cases"]
    with pytest.raises(BundleError, match="SH-06"):
        showcase.check_same(cases, cases[:-1])


# ---------------------------------------------------------------------------
# The machine and the command line
# ---------------------------------------------------------------------------


def test_the_machine_of_a_hosted_runner() -> None:
    env = {
        "RUNNER_ENVIRONMENT": "github-hosted",
        "ImageOS": "ubuntu24",
        "ImageVersion": "20261224.1",
    }
    machine = showcase.machine_of(env)
    assert machine["runner_image"] == "ubuntu24-20261224.1"
    assert machine["label"] == "github-hosted ubuntu24-20261224.1"
    assert set(machine) == {"label", "os", "cpu_model", "runner_image", "cores", "memory_mb"}
    assert isinstance(machine["cores"], int) and machine["cores"] > 0
    assert isinstance(machine["memory_mb"], int) and machine["memory_mb"] > 100
    assert machine["cpu_model"] and "\n" not in machine["cpu_model"]


def test_a_local_run_does_not_claim_a_hosted_runner() -> None:
    machine = showcase.machine_of({})
    assert (machine["label"], machine["runner_image"]) == ("local run", "none")


def _wheel(folder: Path) -> None:
    folder.mkdir()
    with zipfile.ZipFile(
        folder / f"slowquery_detective-{VERSION}-py3-none-any.whl", "w"
    ) as archive:
        archive.writestr(
            f"slowquery_detective-{VERSION}.dist-info/METADATA",
            f"Metadata-Version: 2.4\nName: slowquery-detective\nVersion: {VERSION}\n\n",
        )


@pytest.fixture()
def release(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> dict[str, str]:
    for name in ("GITHUB_SHA", "GITHUB_SERVER_URL", "GITHUB_REPOSITORY", "GITHUB_RUN_ID"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("SHOWCASE_CANARY", "canary-3f9a7c1e-not-a-secret")
    _wheel(tmp_path / "dist")
    (tmp_path / "out").mkdir()
    (tmp_path / "out" / f"docs-slowquery-detective-{VERSION}.json").write_bytes(write_rule5(HEADER))
    return {
        "--dist": str(tmp_path / "dist"),
        "--out": str(tmp_path / "out"),
        "--tag": f"v{VERSION}",
        "--commit": COMMIT,
        "--built-at": BUILT_AT,
        "--ci-run-url": RUN,
    }


def _main(flags: dict[str, str]) -> int:
    def no_lab() -> Any:
        raise AssertionError("the lab started before the inputs were checked")

    return showcase.main([part for pair in flags.items() for part in pair], lab=no_lab)


@pytest.mark.parametrize("flag", ["--tag", "--commit", "--built-at", "--ci-run-url"])
def test_a_missing_value_exits_2_and_names_the_flag(
    release: dict[str, str], capsys: pytest.CaptureFixture[str], flag: str
) -> None:
    del release[flag]
    with pytest.raises(SystemExit) as caught:
        _main(release)
    assert caught.value.code == 2
    assert flag in capsys.readouterr().err


def test_the_run_url_comes_from_the_workflow(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("GITHUB_SERVER_URL", "https://github.com")
    monkeypatch.setenv("GITHUB_REPOSITORY", "Abdul-Muizz1310/slowquery-detective")
    monkeypatch.setenv("GITHUB_RUN_ID", "42")
    assert showcase.default_run_url() == RUN.removesuffix("/0") + "/42"
    monkeypatch.delenv("GITHUB_RUN_ID")
    assert showcase.default_run_url() is None


@pytest.mark.parametrize(
    ("flag", "value", "case_id"),
    [
        ("--tag", "v0.3.0", "P-09"),
        ("--commit", "abc", "P-35"),
        ("--built-at", "2026-12-28", "P-35"),
        ("--ci-run-url", "https://example.com/runs/1", "P-35"),
        ("--ci-run-url", RUN + "/attempts/1", "P-35"),
    ],
)
def test_a_wrong_value_exits_1_before_the_lab_starts(
    release: dict[str, str], capsys: pytest.CaptureFixture[str], flag: str, value: str, case_id: str
) -> None:
    release[flag] = value
    assert _main(release) == 1
    assert case_id in capsys.readouterr().err


def test_a_run_without_a_canary_stops_before_the_lab_starts(
    release: dict[str, str],
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("SHOWCASE_CANARY")
    assert _main(release) == 1
    assert "SHOWCASE_CANARY" in capsys.readouterr().err


def test_P_15_the_snapshot_must_be_there(
    release: dict[str, str], capsys: pytest.CaptureFixture[str]
) -> None:
    next(Path(release["--out"]).glob("docs-*.json")).unlink()
    assert _main(release) == 1
    assert "P-15" in capsys.readouterr().err


@pytest.mark.parametrize("key", ["package", "version", "tag", "commit", "built_at"])
def test_P_15_the_snapshot_must_be_of_this_release(
    release: dict[str, str], capsys: pytest.CaptureFixture[str], key: str
) -> None:
    path = next(Path(release["--out"]).glob("docs-*.json"))
    path.write_bytes(write_rule5(HEADER | {key: "other"}))
    assert _main(release) == 1
    error = capsys.readouterr().err
    assert "P-15" in error and key in error


def test_P_14_the_snapshot_is_scanned_before_the_lab_starts(
    release: dict[str, str], capsys: pytest.CaptureFixture[str]
) -> None:
    path = next(Path(release["--out"]).glob("docs-*.json"))
    path.write_bytes(write_rule5(HEADER | {"files": [{"content": "see /home/someone"}]}))
    assert _main(release) == 1
    assert "S-5" in capsys.readouterr().err


# ---------------------------------------------------------------------------
# P-21 and P-31: what the replay must return
# ---------------------------------------------------------------------------


def _replayed(case: dict[str, Any], **changes: Any) -> str:
    answer = {
        "api": 1,
        "ok": True,
        "error": None,
        "fingerprint": case["fingerprint"],
        "rule_findings": case["rule_findings"],
    }
    return json.dumps(answer | changes)


def test_P_21_the_same_result_passes() -> None:
    showcase.check_replayed(_case("composite"), _replayed(_case("composite")))


@pytest.mark.parametrize(
    "changes",
    [
        {"rule_findings": []},
        {"fingerprint": {"id": "0" * 16, "scheme": 2, "canonical_sql": "x"}},
        {"ok": False, "error": {"message": "internal error: KeyError", "source": None}},
        {"api": 2},
    ],
)
def test_P_21_another_result_fails(changes: dict[str, Any]) -> None:
    with pytest.raises(BundleError, match="P-21: composite"):
        showcase.check_replayed(_case("composite"), _replayed(_case("composite"), **changes))


def test_P_21_the_input_is_what_the_bundle_records() -> None:
    case = _case("n_plus_one")
    assert json.loads(showcase.replay_input(case)) == {
        "sql": case["sql"],
        "plan": None,
        "catalog_facts": case["catalog_facts"],
        "request_calls": 25,
    }
    assert json.loads(showcase.replay_input(_case("composite")))["request_calls"] is None


PINS = {"pyodide": "314.0.8", "engines": {"pydantic": "2.12.5", "sqlglot": "30.38.0"}}


def _versions(**changes: Any) -> str:
    package = {"name": "slowquery-detective", "version": VERSION}
    return json.dumps(
        {"api": 1, "ok": True, "error": None, "package": package, "engines": PINS["engines"]}
        | changes
    )


def test_P_31_the_versions_of_the_wheel_and_the_pins() -> None:
    showcase.check_versions(_versions(), VERSION, PINS)


@pytest.mark.parametrize(
    "changes",
    [
        {"package": {"name": "slowquery-detective", "version": "0.2.1"}},
        {"engines": {"pydantic": "2.12.5", "sqlglot": "30.36.0"}},
        {"engines": {"pydantic": "2.12.5"}},
        {"engines": PINS["engines"] | {"fastapi": "0.136.1"}},
        {"ok": False},
    ],
)
def test_P_31_other_versions_fail(changes: dict[str, Any]) -> None:
    with pytest.raises(BundleError, match="P-31"):
        showcase.check_versions(_versions(**changes), VERSION, PINS)


# ---------------------------------------------------------------------------
# Each check of the job stops the job (19.1, step 9)
# ---------------------------------------------------------------------------


@pytest.fixture()
def job(release: dict[str, str], monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """A run whose lab is the contract's valid bundle. A test spoils ``evidence`` first."""
    evidence: dict[str, Any] = {
        "python": "3.12.1",
        "engines": copy.deepcopy(VALID["engines"]),
        "engine_settings": VALID["engine_settings"],
        "passes": [copy.deepcopy(VALID["payload"]["cases"]) for _ in range(2)],
    }
    for case in (case for cases in evidence["passes"] for case in cases):
        for finding in case["findings"]:
            finding |= {"first_seen": BUILT_AT, "last_confirmed_at": BUILT_AT}
    evidence["passes"][1][0]["timings"]["before_us"]["median_us"] = 4_321
    monkeypatch.setattr(showcase, "_run_lab", lambda *_: evidence)
    monkeypatch.setattr(showcase, "lab_environment", lambda *_: Path("python"))
    monkeypatch.setattr(showcase, "browser_environment", lambda *_: Path("python"))
    monkeypatch.setattr(showcase, "check_replay", lambda *_: None)
    return evidence


def _job(flags: dict[str, str]) -> tuple[int, Path]:
    code = showcase.main(
        [part for pair in flags.items() for part in pair], lab=lambda: nullcontext("dsn")
    )
    return code, Path(flags["--out"]) / f"showcase-slowquery-detective-{VERSION}.json"


def test_SH_06_the_second_pass_is_published(job: dict[str, Any], release: dict[str, str]) -> None:
    code, path = _job(release)
    assert code == 0
    cases = json.loads(path.read_bytes())["payload"]["cases"]
    assert cases[0]["timings"]["before_us"]["median_us"] == 4_321


def _both(change: Callable[[Any], object]) -> Callable[[dict[str, Any]], None]:
    def spoil(evidence: dict[str, Any]) -> None:
        for cases in evidence["passes"]:
            change({case["id"]: case for case in cases})

    return spoil


@pytest.mark.parametrize(
    ("spoil", "case_id"),
    [
        (lambda e: e["passes"][0][1]["rows"].update({"lab.orders": 1}), "SH-06"),
        (lambda e: [cases.pop(0) for cases in e["passes"]], "P-02"),
        (_both(lambda c: c["composite"]["findings"][0].update(rationale="for 4242")), "SH-05"),
        (lambda e: e["engines"].update(sqlglot="30.36.0"), "P-24"),
        (_both(lambda c: c["composite"].update(demonstrates="see /home/someone")), "P-14"),
        (_both(lambda c: c["composite"]["findings"][0].update(rationale="x" * 1_500_000)), "P-08"),
    ],
)
def test_a_check_that_fails_stops_the_job(
    job: dict[str, Any],
    release: dict[str, str],
    capsys: pytest.CaptureFixture[str],
    spoil: Callable[[dict[str, Any]], object],
    case_id: str,
) -> None:
    spoil(job)
    code, path = _job(release)
    assert (code, path.exists()) == (1, False)
    assert case_id in capsys.readouterr().err


def test_P_03_a_wheel_that_changes_during_the_run_stops_the_job(
    job: dict[str, Any],
    release: dict[str, str],
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    [wheel] = Path(release["--dist"]).glob("*.whl")
    written = showcase.write_rule5

    def change(value: Any) -> bytes:
        wheel.write_bytes(wheel.read_bytes() + b"x")
        return written(value)

    monkeypatch.setattr(showcase, "write_rule5", change)
    code, path = _job(release)
    assert (code, path.exists()) == (1, False)
    assert "P-03" in capsys.readouterr().err


def test_P_21_a_replay_that_differs_stops_the_job(
    job: dict[str, Any],
    release: dict[str, str],
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    def differs(python: Path, envelope: Any, pins: Any) -> None:
        raise BundleError("P-21", envelope["payload"]["cases"][0]["id"])

    monkeypatch.setattr(showcase, "check_replay", differs)
    code, path = _job(release)
    assert (code, path.exists()) == (1, False)
    assert "P-21: selective_seq_scan" in capsys.readouterr().err


def test_P_09_the_lab_starts_with_the_check_of_its_library(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """This process imports the checkout, so the lab must refuse before it opens a connection."""
    evidence = tmp_path / "evidence.json"
    version = metadata.version("slowquery-detective")
    monkeypatch.setenv(lab_run.DSN_VARIABLE, "postgresql://user:pass@127.0.0.1:1/none")
    monkeypatch.setattr(
        "sys.argv",
        ["lab_run.py", "--version", version, "--built-at", BUILT_AT, "--evidence", str(evidence)],
    )
    assert lab_run.main() == 1
    assert "P-09" in capsys.readouterr().err
    assert not evidence.exists()
