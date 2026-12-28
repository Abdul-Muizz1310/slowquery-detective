"""Packaging cases of spec 08 section 16 (PK) and API-06."""

from __future__ import annotations

import re
import tomllib
from importlib import metadata
from pathlib import Path

from packaging.requirements import Requirement
from packaging.version import Version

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


def test_PK_02_RB_03_license_is_a_pep639_expression() -> None:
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


def test_PK_02_RB_04_classifiers_match_the_spec() -> None:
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


REPOSITORY = "https://github.com/Abdul-Muizz1310/slowquery-detective"


def test_PK_11_project_urls_are_of_this_repository() -> None:
    urls = PYPROJECT["project"]["urls"]
    assert set(urls) == {"Homepage", "Repository", "Issues", "Changelog"}
    for url in urls.values():
        # "…/slowquery-detective-old" starts with the address and is another repository.
        assert url == REPOSITORY or url.startswith(f"{REPOSITORY}/"), url
        for retired in RETIRED_URL_PARTS:
            assert retired not in url, url


def test_RB_04_the_package_is_typed_and_names_its_api() -> None:
    package = ROOT / "src" / "slowquery_detective"
    assert (package / "py.typed").is_file()
    assert slowquery_detective.__all__


def test_RB_05_the_build_backend_writes_the_license_fields() -> None:
    [backend] = [Requirement(line) for line in PYPROJECT["build-system"]["requires"]]
    assert backend.name == "uv_build"
    [floor] = [s.version for s in backend.specifier if s.operator == ">="]
    assert Version(floor) >= Version("0.7.19")


def test_RB_06_no_extra_is_for_developers() -> None:
    """A user cannot install a tool of ours by accident, or the GPL parser that one test reads."""
    extras = PYPROJECT["project"]["optional-dependencies"]
    assert set(extras) == {"fastapi", "llm", "postgres"}
    assert not [line for lines in extras.values() for line in lines if "pglast" in line]
    for path in (ROOT / "src").rglob("*.py"):
        assert not re.search(r"^\s*(import|from) pglast", path.read_text("utf-8"), re.MULTILINE)


def test_PK_14_sqlglot_has_a_floor_and_the_upper_bound_below_31() -> None:
    requirements = [r for r in PYPROJECT["project"]["dependencies"] if r.startswith("sqlglot")]
    assert len(requirements) == 1
    assert re.fullmatch(r"sqlglot>=\d+(\.\d+)*,<31", requirements[0]), requirements[0]


def test_PK_10_RB_01_security_policy_names_a_channel_and_supported_versions() -> None:
    text = (ROOT / "SECURITY.md").read_text(encoding="utf-8")
    assert "private vulnerability reporting" in text.lower()
    assert "0.3.x" in text
    assert re.search(r"\|\s*Version\s*\|\s*Supported\s*\|", text)
    assert re.search(r"within \d+ (business )?days", text)
