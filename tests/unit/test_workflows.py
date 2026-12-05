"""Workflow cases of spec 08 section 16 (PK-05 to PK-07, PK-09, PK-12, PK-13)."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

import pytest
import yaml

WORKFLOWS = Path(__file__).resolve().parents[2] / ".github" / "workflows"
FILES = sorted(WORKFLOWS.glob("*.yml"))
USES = re.compile(r"^\s*(?:-\s+)?uses:\s*(?P<ref>\S+)(?P<rest>.*)$")
PINNED = re.compile(r"^[\w.-]+/[\w./-]+@[0-9a-f]{40}$")


def load(name: str) -> dict[str, Any]:
    data = yaml.safe_load((WORKFLOWS / name).read_text(encoding="utf-8"))
    assert isinstance(data, dict)
    if True in data:  # YAML 1.1 reads the bare key `on` as the boolean True
        data["on"] = data.pop(True)
    return data


def test_the_workflow_files_exist() -> None:
    assert {f.name for f in FILES} >= {"ci.yml", "nightly.yml", "publish.yml"}


def test_PK_05_test_matrix_covers_312_313_314() -> None:
    matrix = load("ci.yml")["jobs"]["test"]["strategy"]["matrix"]
    assert [str(v) for v in matrix["python-version"]] == ["3.12", "3.13", "3.14"]


@pytest.mark.parametrize("path", FILES, ids=lambda p: p.name)
def test_PK_06_every_uses_is_a_full_sha_with_a_version_comment(path: Path) -> None:
    found = 0
    for line in path.read_text(encoding="utf-8").splitlines():
        match = USES.match(line)
        if not match:
            continue
        found += 1
        assert PINNED.match(match["ref"]), line
        assert re.search(r"#\s*v\d+\.\d+\.\d+\s*$", match["rest"]), line
    assert found, path.name


def test_PK_06_setup_uv_is_pinned_to_a_full_tag() -> None:
    for path in FILES:
        for line in path.read_text(encoding="utf-8").splitlines():
            if "astral-sh/setup-uv@" in line:
                assert re.search(r"#\s*v\d+\.\d+\.\d+\s*$", line), line


def test_PK_07_nightly_has_triggers_and_jobs() -> None:
    nightly = load("nightly.yml")
    assert set(nightly["on"]) == {"schedule", "workflow_dispatch"}
    assert nightly["on"]["schedule"] == [{"cron": "17 3 * * *"}]
    assert set(nightly["jobs"]) == {"slow", "highest", "postgres-versions"}


def commands(job: str) -> list[str]:
    steps = load("ci.yml")["jobs"][job]["steps"]
    return [str(s["run"]).strip() for s in steps if "run" in s]


def test_PK_09_build_job_smoke_tests_the_wheel() -> None:
    ci = load("ci.yml")
    assert set(ci["jobs"]) >= {"lint", "test", "integration", "lowest", "build"}
    runs = commands("build")
    assert "uv build" in runs
    smoke = [r for r in runs if "fingerprint" in r]
    assert len(smoke) == 1
    script = smoke[0]
    assert script.startswith("set -euo pipefail")
    lines = [ln.strip() for ln in script.splitlines()]
    assert not [ln for ln in lines if ln.startswith("#") and "fingerprint" in ln and "python" in ln]
    assert any(ln.startswith("bare/bin/python") and "fingerprint" in ln for ln in lines)
    assert any(ln.startswith("uv pip install") and "[fastapi,postgres]" in ln for ln in lines)
    assert any(ln.startswith("full/bin/python") and "import install" in ln for ln in lines)
    assert ".dist-info/licenses/LICENSE" in script
    assert 'n.endswith("/LICENSE")' in script


def test_PK_13_lint_job_runs_ruff_mypy_and_the_typed_consumer() -> None:
    runs = commands("lint")
    for command in (
        "uv run ruff check .",
        "uv run ruff format --check .",
        "uv run mypy src/",
        "uv run mypy --strict tests/typing/consumer.py",
    ):
        assert command in runs, command


def test_PK_04_lowest_job_resolves_lowest_direct() -> None:
    assert "uv sync --resolution lowest-direct --all-extras" in commands("lowest")


@pytest.mark.parametrize("path", FILES, ids=lambda p: p.name)
def test_PK_12_permissions_are_least_privilege(path: Path) -> None:
    workflow = load(path.name)
    assert workflow["permissions"] == {}
    for name, job in workflow["jobs"].items():
        perms = job.get("permissions", {})
        assert isinstance(perms, dict), name
        if perms.get("id-token") == "write":
            assert name == "publish", name
        if perms.get("contents") == "write":
            assert name == "release-assets", name
