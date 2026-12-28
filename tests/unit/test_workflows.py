"""Workflow cases of spec 08 section 16 (PK-05 to PK-07, PK-09, PK-12, PK-13, PK-16, RB-11, RB-38)."""

from __future__ import annotations

import ast
import os
import re
import subprocess
import tomllib
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
import yaml

from tests.integration import conftest as integration_conftest

ROOT = Path(__file__).resolve().parents[2]
WORKFLOWS = ROOT / ".github" / "workflows"
FILES = sorted(WORKFLOWS.glob("*.yml"))
USES = re.compile(r"^\s*(?:-\s+)?uses:\s*(?P<ref>\S+)(?P<rest>.*)$")
PINNED = re.compile(r"^[\w.-]+/[\w./-]+@[0-9a-f]{40}$")


def load(name: str) -> dict[str, Any]:
    data = yaml.safe_load((WORKFLOWS / name).read_text(encoding="utf-8"))
    assert isinstance(data, dict)
    if True in data:  # YAML 1.1 reads the bare key `on` as the boolean True
        data["on"] = data.pop(True)
    return data


def pyproject() -> dict[str, Any]:
    return tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))


def test_the_workflow_files_exist() -> None:
    assert {f.name for f in FILES} >= {
        "ci.yml",
        "nightly.yml",
        "release.yml",
        "showcase-rehearsal.yml",
    }


def test_PK_05_RB_07_test_matrix_covers_312_313_314() -> None:
    matrix = load("ci.yml")["jobs"]["test"]["strategy"]["matrix"]
    assert [str(v) for v in matrix["python-version"]] == ["3.12", "3.13", "3.14"]


@pytest.mark.parametrize("path", FILES, ids=lambda p: p.name)
def test_PK_06_RB_10_every_uses_is_a_full_sha_with_a_version_comment(path: Path) -> None:
    found = 0
    for line in path.read_text(encoding="utf-8").splitlines():
        match = USES.match(line)
        if not match:
            continue
        found += 1
        assert PINNED.match(match["ref"]), line
        assert re.search(r"#\s*v\d+\.\d+\.\d+\s*$", match["rest"]), line
    assert found, path.name


def test_PK_07_nightly_has_triggers_and_jobs() -> None:
    nightly = load("nightly.yml")
    assert set(nightly["on"]) == {"schedule", "workflow_dispatch"}
    assert nightly["on"]["schedule"] == [{"cron": "17 3 * * *"}]
    assert set(nightly["jobs"]) == {"slow", "highest", "postgres-versions", "py315"}


def test_BD_14_the_nightly_slow_job_keeps_its_bounds_report() -> None:
    slow = load("nightly.yml")["jobs"]["slow"]
    assert slow["runs-on"] == "ubuntu-24.04"  # the image the published number names (13.2)
    [run] = [s for s in slow["steps"] if "pytest -m slow" in str(s.get("run", ""))]
    report = run["env"]["SLOWQUERY_BOUNDS_REPORT"]
    [upload] = [s for s in slow["steps"] if "actions/upload-artifact@" in str(s.get("uses", ""))]
    assert upload["with"]["path"] == report
    assert upload["if"] == "always()"  # a breach fails the job and still leaves its numbers


@pytest.mark.parametrize(
    ("markers", "runs"),
    [("", False), ("not slow", False), ("slow", True), ("integration and not slow", True)],
)
def test_the_slow_job_runs_the_slow_integration_tests(
    monkeypatch: pytest.MonkeyPatch, markers: str, runs: bool
) -> None:
    """``-m slow`` skipped them for a while, and one broke without a red run."""
    monkeypatch.setattr(integration_conftest, "_docker_is_available", lambda: True)
    marked: list[object] = []
    item = SimpleNamespace(fspath="tests/integration/test_x.py", add_marker=marked.append)
    config = SimpleNamespace(getoption=lambda *_, **__: markers)
    integration_conftest.pytest_collection_modifyitems(config, [item])  # type: ignore[arg-type,list-item]
    assert bool(marked) is not runs


def test_RB_38_python_315_runs_only_in_the_nightly() -> None:
    steps = load("nightly.yml")["jobs"].get("py315", {}).get("steps", [])
    runs = [str(s["run"]).strip() for s in steps if "run" in s]
    assert runs == [
        "uv python install 3.15",
        "uv sync --frozen --all-extras --python 3.15",
        'uv run --python 3.15 pytest -m "not slow and not integration"',
    ]
    assert "3.15" not in (WORKFLOWS / "ci.yml").read_text(encoding="utf-8")
    for path in FILES:
        assert "continue-on-error" not in path.read_text(encoding="utf-8"), path.name
    classifiers = pyproject()["project"]["classifiers"]
    assert not [c for c in classifiers if c.endswith(":: 3.15")]


def commands(job: str) -> list[str]:
    steps = load("ci.yml")["jobs"][job]["steps"]
    return [str(s["run"]).strip() for s in steps if "run" in s]


def test_PK_09_build_job_smoke_tests_the_wheel() -> None:
    ci = load("ci.yml")
    assert set(ci["jobs"]) >= {"lint", "test", "integration", "lowest", "build"}
    assert commands("build").index("uv build") < commands("build").index("scripts/smoke_test.sh")
    script = (ROOT / "scripts" / "smoke_test.sh").read_text(encoding="utf-8")
    lines = [line.strip() for line in script.splitlines()]
    assert any(ln.startswith("bare/bin/python") and "fingerprint" in ln for ln in lines)
    assert any(ln.startswith("uv pip install") and "[fastapi,postgres]" in ln for ln in lines)
    assert any(ln.startswith("full/bin/python") and "import install" in ln for ln in lines)
    for part in (
        ".dist-info/licenses/LICENSE",  # RB-03
        "slowquery_detective/py.typed",  # RB-04
        "slowquery_detective/prompts/llm_explain.md",
        'n.endswith("/LICENSE")',
    ):
        assert part in script, part


def test_PK_08_no_test_is_written_for_a_line_number() -> None:
    tests = ROOT / "tests"
    assert not (tests / "unit" / "test_coverage_gaps.py").exists()
    assert not (tests / "unit" / "test_hooks_coverage.py").exists()
    cited = re.compile(r"\b" + "line" + r"s? \d+", re.IGNORECASE)
    for path in tests.rglob("test_*.py"):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, ast.Module | ast.ClassDef | ast.FunctionDef | ast.AsyncFunctionDef):
                text = f"{getattr(node, 'name', '')} {ast.get_docstring(node) or ''}"
                assert not cited.search(text.replace("_", " ")), f"{path.name}: {text[:80]}"


def test_PK_17_no_module_is_exempt_from_a_floor() -> None:
    assert pyproject()["tool"]["coverage"]["run"]["omit"] == []


def test_PK_13_RB_13_lint_job_runs_ruff_mypy_and_the_typed_consumer() -> None:
    runs = commands("lint")
    for command in (
        "uv run ruff check .",
        "uv run ruff format --check .",
        "uv run mypy src/",
        "uv run mypy scripts/",
        "uv run mypy --strict tests/typing/consumer.py",
        "uv run python scripts/build_docs.py --check",
    ):
        assert command in runs, command


def test_PK_04_RB_08_lowest_job_resolves_lowest_direct() -> None:
    runs = commands("lowest")
    assert "uv python install 3.12" in runs
    assert "uv sync --resolution lowest-direct --all-extras" in runs
    assert 'uv run --no-sync pytest -m "(integration or not integration) and not slow"' in runs


def test_PK_07_RB_09_highest_job_takes_pre_releases() -> None:
    steps = load("nightly.yml")["jobs"]["highest"]["steps"]
    runs = [step["run"] for step in steps if "run" in step]
    lock = runs.index("uv lock --upgrade --prerelease allow")
    # Without --frozen, uv resolves once more, without pre-releases, and the lock says so.
    assert runs[lock + 1] == "uv sync --frozen --all-extras"


@pytest.mark.parametrize("path", FILES, ids=lambda p: p.name)
def test_PK_12_RB_11_permissions_are_least_privilege(path: Path) -> None:
    workflow = load(path.name)
    assert workflow["permissions"] == {}
    for name, job in workflow["jobs"].items():
        perms = job.get("permissions", {})
        assert isinstance(perms, dict), name
        if perms.get("id-token") == "write":
            assert name == "publish", name
        if perms.get("contents") == "write":
            assert name == "release-assets", name


@pytest.mark.parametrize("path", FILES, ids=lambda p: p.name)
def test_RB_11_checkout_does_not_persist_credentials(path: Path) -> None:
    checkouts = [
        (name, step)
        for name, job in load(path.name)["jobs"].items()
        for step in job["steps"]
        if str(step.get("uses", "")).startswith("actions/checkout@")
    ]
    assert checkouts, path.name
    for name, step in checkouts:
        assert step.get("with", {}).get("persist-credentials") is False, name


TASK_COMMENT = re.compile(r'^\s*"(?P<file>[^"]+)",\s*#\s*T\d+[a-z]?\d?\b')


def floor_loop() -> str:
    [script] = [r for r in commands("integration") if "coverage report" in r]
    return script


def test_PK_16_coverage_exemptions_name_their_task() -> None:
    omit = pyproject()["tool"]["coverage"]["run"]["omit"]
    lines = (ROOT / "pyproject.toml").read_text(encoding="utf-8").splitlines()
    named = {m["file"] for line in lines if (m := TASK_COMMENT.match(line))}
    for entry in omit:
        assert entry in named, f"{entry} has no comment naming the task that removes it"
        assert (ROOT / entry).is_file(), entry


def test_PK_16_the_floor_literals_stay() -> None:
    assert any("--cov-fail-under=90" in run for run in commands("test"))
    assert any("--cov-fail-under=95" in run for run in commands("integration"))
    assert re.findall(r"--fail-under=(\d+)", floor_loop()) == ["85"]


def test_PK_16_the_per_module_loop_skips_exactly_the_exemption_list(tmp_path: Path) -> None:
    """Run the CI step on a small tree, with a stand-in ``uv`` that fails two files."""
    package = tmp_path / "src" / "slowquery_detective"
    (package / "core").mkdir(parents=True)
    for name in ("good.py", "low.py", "exempt.py", "core/exempt.py", "__init__.py"):
        (package / name).touch()
    (tmp_path / "pyproject.toml").write_text(
        "[tool.coverage.run]\nomit = [\n"
        '    "src/slowquery_detective/exempt.py",  # T9\n'
        '    "src/slowquery_detective/core/exempt.py",  # T7a\n]\n',
        encoding="utf-8",
    )
    uv = tmp_path / "bin" / "uv"
    uv.parent.mkdir()
    uv.write_text(
        '#!/bin/sh\necho "$@" >> calls.txt\n'
        'case "$*" in *low.py*--fail-under=*|*exempt.py*--fail-under=*) exit 1;; esac\n',
        encoding="utf-8",
    )
    uv.chmod(0o755)
    env = {**os.environ, "PATH": f"{uv.parent}{os.pathsep}{os.environ['PATH']}"}

    done = subprocess.run(
        ["bash", "-e", "-c", floor_loop()],
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )

    asked = (tmp_path / "calls.txt").read_text(encoding="utf-8")
    assert "good.py" in asked
    assert "exempt.py" not in asked
    assert done.returncode == 1
    assert "::error file=src/slowquery_detective/low.py::" in done.stdout
