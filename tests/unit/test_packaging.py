"""Packaging cases of spec 08 section 16 (PK) and API-06."""

from __future__ import annotations

import re
import tomllib
from importlib import metadata
from pathlib import Path

from packaging.requirements import Requirement

import slowquery_detective

ROOT = Path(__file__).resolve().parents[2]
PYPROJECT = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))

EXPECTED_CLASSIFIERS = {
    "Development Status :: 4 - Beta",
    "Framework :: FastAPI",
    "Framework :: AsyncIO",
    "Intended Audience :: Developers",
    "Operating System :: OS Independent",
    "Programming Language :: Python :: 3",
    "Programming Language :: Python :: 3.12",
    "Programming Language :: Python :: 3.13",
    "Programming Language :: Python :: 3.14",
    "Topic :: Database",
    "Typing :: Typed",
}


def test_API_06_version_matches_metadata_and_pyproject() -> None:
    assert slowquery_detective.__version__ == metadata.version("slowquery-detective")
    assert slowquery_detective.__version__ == PYPROJECT["project"]["version"]


def test_PK_02_license_is_a_pep639_expression() -> None:
    project = PYPROJECT["project"]
    assert project["license"] == "MIT"
    assert project["license-files"] == ["LICENSE"]
    meta = metadata.metadata("slowquery-detective")
    assert meta["License-Expression"] == "MIT"
    assert not [c for c in meta.get_all("Classifier", []) if c.startswith("License ::")]


def test_PK_03_each_extra_brings_its_own_dependency() -> None:
    found: dict[str, set[str]] = {}
    for line in metadata.requires("slowquery-detective") or ():
        requirement = Requirement(line)
        extra = "" if requirement.marker is None else str(requirement.marker)
        found.setdefault(extra, set()).add(requirement.name)
    assert found == {
        "": {"pydantic", "pydantic-settings", "sqlalchemy", "sqlglot"},
        'extra == "fastapi"': {"fastapi"},
        'extra == "postgres"': {"asyncpg"},
        'extra == "llm"': {"httpx"},
    }


def test_PK_02_classifiers_match_the_spec() -> None:
    assert set(PYPROJECT["project"]["classifiers"]) == EXPECTED_CLASSIFIERS
    assert set(metadata.metadata("slowquery-detective").get_all("Classifier", [])) == (
        EXPECTED_CLASSIFIERS
    )


RETIRED_URL_PARTS = (
    "slowquery-demo-backend",
    "slowquery-dashboard-frontend",
    "slowquery-demo-backend.onrender.com",
    "slowquery-dashboard-frontend.vercel.app",
)


def test_PK_11_project_urls_have_repository_issues_changelog() -> None:
    urls = PYPROJECT["project"]["urls"]
    for key in ("Repository", "Issues", "Changelog"):
        assert key in urls, key
    for url in urls.values():
        assert url.startswith("https://github.com/Abdul-Muizz1310/slowquery-detective"), url
        for retired in RETIRED_URL_PARTS:
            assert retired not in url, url


def test_PK_14_sqlglot_has_a_floor_and_the_upper_bound_below_31() -> None:
    requirements = [r for r in PYPROJECT["project"]["dependencies"] if r.startswith("sqlglot")]
    assert len(requirements) == 1
    assert re.fullmatch(r"sqlglot>=\d+(\.\d+)*,<31", requirements[0]), requirements[0]


def test_PK_10_security_policy_names_a_channel_and_supported_versions() -> None:
    text = (ROOT / "SECURITY.md").read_text(encoding="utf-8")
    assert "private vulnerability reporting" in text.lower()
    assert "0.3.x" in text
    assert re.search(r"\|\s*Version\s*\|\s*Supported\s*\|", text)
    assert re.search(r"within \d+ (business )?days", text)
