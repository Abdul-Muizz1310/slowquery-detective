"""REL-07: the form of ``CHANGELOG.md`` and what the 0.3 entry must say (spec 08, 20.2 and 4.6)."""

from __future__ import annotations

import re
import tomllib
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
TEXT = (ROOT / "CHANGELOG.md").read_text(encoding="utf-8")
REPOSITORY = "https://github.com/Abdul-Muizz1310/slowquery-detective"
ENTRY = TEXT.split("\n## ")[1]
PARTS = {
    part.split("\n", 1)[0]: " ".join(part.split("\n", 1)[1].split())
    for part in ENTRY.split("\n### ")[1:]
}


def test_REL_07_every_release_heading_has_one_form() -> None:
    headings = re.findall(r"^## .*$", TEXT, re.MULTILINE)
    assert len(headings) >= 4
    for heading in headings:
        assert re.fullmatch(r"## \d+\.\d+\.\d+(rc\d+)? - \d{4}-\d{2}-\d{2}", heading), heading
    assert TEXT.startswith("# Changelog\n")
    assert "Unreleased" not in TEXT
    assert not re.search(r"^ {0,3}\[[^\]]+\]:", TEXT, re.MULTILINE)


def test_REL_06_the_newest_entry_is_the_version_of_the_package() -> None:
    """The release takes its notes from the entry, so the two move together."""
    project = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))["project"]
    assert ENTRY.split(" - ")[0] == project["version"]


def test_REL_07_every_link_is_absolute() -> None:
    for target in re.findall(r"\]\(([^)]*)\)", TEXT):
        assert target.startswith((f"{REPOSITORY}/", "https://")), target


def test_REL_07_the_entry_and_its_subsections() -> None:
    assert ENTRY.startswith("0.3.0rc1 - ")
    assert list(PARTS) == ["Breaking", "Added", "Changed", "Removed", "Fixed", "Security"]


@pytest.mark.parametrize(
    "words",
    [
        # spec 4.6, "Changed", in its order
        ("install()", "returns a `Detective`"),
        ("request id counts only once it is trusted",),
        ("sample_rate", "outside a trusted request"),
        ("authorize", "async"),
        ("httpx", "`llm` extra", "LlmConfig", "models", "calls_per_hour", "cooldown_s"),
        ("StoreWriter", "new interface"),
        ("modules moved",),
        ("Loggers", "slowquery_detective.*"),
        ("`fastapi` extra lists `fastapi` only",),
        ("Beta", "3.12", "3.13", "3.14"),
        # the migration note, 20.3
        ("slowquery-detective[fastapi,postgres]==0.3.0rc1",),
        ("trust_request=", "TypeError"),
        ("SLOWQUERY_*",),
        ("slowquery_detective.tagging.RequestIdMiddleware",),
        ("schema version 2", "dropped"),
        ("Fingerprint ids change",),
        ("SLOWQUERY_FLUSH_INTERVAL_S",),
        ("CREATE EXTENSION hypopg",),
        ("SLOWQUERY_ENABLED=false",),
    ],
)
def test_REL_07_breaking_holds_each_change_and_the_migration_note(words: tuple[str, ...]) -> None:
    for word in words:
        assert word in PARTS["Breaking"], word


@pytest.mark.parametrize(
    "words",
    [
        # spec 4.6, "Data changes", in its order
        ("scheme 2", "every fingerprint id changes"),
        ("`IS NULL`", "lists collapse", "quoted identifiers keep their case"),
        ("schema version 2", "explain_plans", "suggestions"),
        ("selective_seq_scan", "join_key_index", "n_plus_one"),
        ("CREATE INDEX CONCURRENTLY IF NOT EXISTS",),
        ("select_star_wide_table",),
        ("0.2 routes", "`applied_at` is always `null`"),
        ("llm_fallback",),
    ],
)
def test_REL_07_changed_holds_each_data_change(words: tuple[str, ...]) -> None:
    for word in words:
        assert word in PARTS["Changed"], word


def test_REL_07_the_default_models_went() -> None:
    assert "model" in PARTS["Removed"] and "default" in PARTS["Removed"].lower()
