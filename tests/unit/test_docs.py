"""Spec 08 section 18: the user docs (DOC-01, DOC-03 to DOC-06, DOC-08, DOC-09, RB-32, RB-33)."""

from __future__ import annotations

import ast
import hashlib
import json
import logging
import re
from collections.abc import Iterator
from importlib import metadata
from pathlib import Path
from typing import Any

import build_docs
import pytest
from docs_markdown import Fence, Page, fences, links, pages, parse, prose, read_page

from slowquery_detective import LlmConfig, SlowquerySettings

ROOT = Path(__file__).resolve().parents[2]
SITE = ROOT / "docs" / "site"
README = ROOT / "README.md"
SRC = ROOT / "src" / "slowquery_detective"
SPEC = ROOT / "docs" / "specs" / "08-v0.3-release.md"
PINS = json.loads((ROOT / "showcase" / "runtime-pins.json").read_text(encoding="utf-8"))
PAGES = pages(SITE)
by_path = {page.path: page for page in PAGES}


# ---------------------------------------------------------------------------
# DOC-01: the pages
# ---------------------------------------------------------------------------


def test_DOC_01_the_pages_are_those_of_the_spec() -> None:
    table = SPEC.read_text(encoding="utf-8").split("### 18.1 ")[1].split("### 18.2 ")[0]
    expected = {
        path: (section, int(order))
        for path, section, order in re.findall(
            r"^\| `([a-z0-9/-]+\.md)` \| ([a-z-]+) \| (\d+) \|", table, re.M
        )
    }
    assert len(expected) == 30
    assert {page.path: (page.section, page.order) for page in PAGES} == expected


def test_the_frontmatter_keeps_the_limits_of_the_site() -> None:
    for page in PAGES:
        assert 1 <= len(page.title) <= 60, page.path
        assert 50 <= len(page.description) <= 160, (page.path, len(page.description))
        assert max(map(ord, page.title + page.description)) <= 0xFFFF
    assert len({page.description for page in PAGES}) == len(PAGES)


def test_every_page_link_leads_somewhere() -> None:
    """The snapshot checks fragments and hosts too (P-16)."""
    for page in PAGES:
        for target in links(page.body):
            if target.startswith(("https://", "#")):
                continue
            path = (SITE / page.path).parent / target.partition("#")[0]
            assert path.resolve().exists(), f"{page.path}: {target}"


# ---------------------------------------------------------------------------
# DOC-03 (RB-32): the generator
# ---------------------------------------------------------------------------

pinned = metadata.version("pydantic") == PINS["engines"]["pydantic"]


def test_DOC_03_the_generated_pages_are_current() -> None:
    for path, content in build_docs.generated().items():
        if path.endswith(".json") and not pinned:
            continue  # another pydantic writes another schema text (15.3)
        assert (SITE / path).read_text(encoding="utf-8") == content, f"run build_docs.py: {path}"


@pytest.mark.skipif(not pinned, reason="another pydantic writes another schema text (15.3)")
def test_DOC_03_check_reports_drift_and_writes_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    assert build_docs.main(["--check"]) == 0
    assert capsys.readouterr().out == ""
    monkeypatch.setattr(build_docs, "SITE", tmp_path)
    assert build_docs.main(["--check"]) == 1
    printed = capsys.readouterr().out.splitlines()
    assert printed == [f"docs/site/{path}" for path in sorted(build_docs.generated())]
    assert list(tmp_path.iterdir()) == []
    assert build_docs.main([]) == 0
    assert build_docs.main(["--check"]) == 0
    (tmp_path / "changelog.md").write_text("stale")
    capsys.readouterr()
    assert build_docs.main(["--check"]) == 1
    assert capsys.readouterr().out == "docs/site/changelog.md\n"
    assert build_docs.main(["--what"]) == 2


@pytest.mark.parametrize(
    "changelog",
    [
        "# Changes\n\n## 0.1.0 - 2026-01-01\n",
        "# Changelog\n\n## [0.1.0] - 2026-01-01\n",
        "# Changelog\n\n## Unreleased\n",
        "# Changelog\n\n## 0.1.0 - 2026-1-1\n",
        "# Changelog\n\n## 0.1.0 - 2026-01-01\n\n[0.1.0]: https://example.com\n",
    ],
)
def test_a_changelog_in_another_form_is_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, changelog: str
) -> None:
    (tmp_path / "CHANGELOG.md").write_text(changelog)
    monkeypatch.setattr(build_docs, "ROOT", tmp_path)
    with pytest.raises(ValueError, match=r"CHANGELOG\.md"):
        build_docs.changelog_page()


def test_docstrings_become_markdown() -> None:
    text = """Do ``x`` as :func:`~slowquery_detective.core.run_rules` does (spec 08, section 1).

    Example::

        a = 1

        b = 2

    Raises:
        ValueError: it is
            wrong.
        TypeError: never.
    """
    assert build_docs.markdown(text) == (
        "Do `x` as `run_rules` does.\n\nExample:\n\n```python illustrative\na = 1\n\nb = 2\n```"
        "\n\nRaises:\n\n- `ValueError`: it is wrong.\n- `TypeError`: never."
    )


def test_every_internal_module_says_so() -> None:
    public = {"__init__", "errors", "testing", "tagging", "verify", "llm_config", "settings"}
    public |= {"detective", "core/__init__"}
    frozen = {"core/sqltext"}  # the tokenizer changes no more, not even here
    for path in SRC.rglob("*.py"):
        name = path.relative_to(SRC).with_suffix("").as_posix()
        if name in public | frozen:
            continue
        tree = ast.parse(path.read_text(encoding="utf-8"))
        assert "nternal" in (ast.get_docstring(tree) or ""), f"{name} does not say it is internal"
        listed = [n for n in tree.body if "__all__" in ast.unparse(n).partition("=")[0]]
        assert len(listed) == 1, name
        if name != "core/rules/__init__":
            assert ast.unparse(listed[0]) == "__all__: list[str] = []", name


# ---------------------------------------------------------------------------
# DOC-04: the words
# ---------------------------------------------------------------------------

BANNED = re.compile(r"\b(simply|just|easy|easily|obviously|basically)\b", re.IGNORECASE)
EMOJI = re.compile("[\u2600-\u27bf\u2b00-\u2bff\ufe0f\U0001f000-\U0001faff]")


def readme() -> Page:
    return Page("README.md", "", "", "", 0, README.read_text(encoding="utf-8"))


@pytest.mark.parametrize("page", [*PAGES, readme()], ids=lambda page: page.path)
def test_DOC_04_the_writing_rules(page: Page) -> None:
    text = "\n".join([page.title, page.description, *prose(page.body)])
    assert not BANNED.search(text), BANNED.search(text)
    assert "!" not in text
    assert not EMOJI.search(page.body), EMOJI.search(page.body)


# ---------------------------------------------------------------------------
# DOC-05: the code
# ---------------------------------------------------------------------------


def python_fences() -> Iterator[tuple[Page, Fence]]:
    for page in PAGES:
        if page.path.startswith(("getting-started/", "guides/")) or page.path == "index.md":
            for fence in fences(page.body):
                if fence.language == "python":
                    yield page, fence


@pytest.mark.parametrize(
    ("page", "fence"), list(python_fences()), ids=lambda v: getattr(v, "path", None) or f"L{v.line}"
)
def test_DOC_05_every_python_fence_parses(page: Page, fence: Fence) -> None:
    compile(fence.code, page.path, "exec", flags=ast.PyCF_ALLOW_TOP_LEVEL_AWAIT | ast.PyCF_ONLY_AST)
    if not fence.illustrative:
        assert not re.search(r"postgres\w*(\+\w+)?://", fence.code), (
            "read the URL from the environment"
        )


def test_every_fence_names_its_language() -> None:
    for page in PAGES:
        assert all(fence.language for fence in fences(page.body)), page.path
        assert not [t for t in parse(page.body) if t.type in ("code_block", "html_block")], (
            page.path
        )


# ---------------------------------------------------------------------------
# DOC-06: the README
# ---------------------------------------------------------------------------

# SHA-256 of hosts that must never be used again. The names stay out of this public repo.
NEVER_USE = frozenset(
    line.split()[0]
    for line in (ROOT / "scripts" / "never-use-hosts.sha256").read_text().splitlines()
    if line and not line.startswith("#")
)
HOST = re.compile(r"\b(?:[a-z0-9](?:[a-z0-9-]*[a-z0-9])?\.)+[a-z]{2,}\b", re.IGNORECASE)


def never_use(text: str) -> list[str]:
    """Each host in ``text`` that is on the list, or below a host on it."""
    found = []
    for host in {match.lower() for match in HOST.findall(text)}:
        labels = host.split(".")
        parents = [".".join(labels[k:]) for k in range(len(labels) - 1)]
        if any(hashlib.sha256(parent.encode()).hexdigest() in NEVER_USE for parent in parents):
            found.append(host)
    return found


def test_DOC_06_the_never_use_check_can_fail(monkeypatch: pytest.MonkeyPatch) -> None:
    assert len(NEVER_USE) >= 5
    listed = hashlib.sha256(b"old.example.org").hexdigest()
    monkeypatch.setattr(f"{__name__}.NEVER_USE", frozenset({listed}))
    assert never_use("see api.old.example.org/x, or OLD.example.org") != []
    assert never_use("see example.org and new.example.org") == []


def test_DOC_06_the_readme_names_no_retired_place() -> None:
    text = README.read_text(encoding="utf-8")
    assert never_use(text) == []
    for retired in ("slowquery-demo-backend", "slowquery-dashboard-frontend", "inkprint"):
        assert retired not in text
    assert [target for target in links(text) if not target.startswith("https://")] == []


def test_the_docs_name_no_retired_host() -> None:
    for page in PAGES:
        assert never_use(page.body) == [], page.path


def test_RB_33_the_versioning_page_and_its_link() -> None:
    page = by_path["reference/versioning.md"]
    words = " ".join(page.body.split())
    for part in (
        "Before 1.0",
        "`>=0.3,<0.4`",
        "at least one minor release and three months",
        "end of life",
    ):
        assert part in words, part
    assert any(t.endswith("docs/site/reference/versioning.md") for t in links(readme().body))


# ---------------------------------------------------------------------------
# DOC-08: numbers and their method
# ---------------------------------------------------------------------------


def test_DOC_08_every_table_of_numbers_says_how_it_was_measured() -> None:
    body = by_path["concepts/performance.md"].body
    sections = re.split(r"^## ", body, flags=re.M)[1:]
    measured = [s for s in sections if re.search(r"^\|.*\d.*\|$", s, re.M)]
    assert len(measured) >= 2
    for section in measured:
        title = section.splitlines()[0]
        _, found, method = section.partition("### Method")
        assert found, f"{title} has no Method subsection"
        for item in ("Tool:", "Versions:", "Inputs:", "Runs:", "Statistic:", "Hardware:"):
            assert item in method, f"{title}: {item}"
    b3 = next(s for s in measured if "B3" in s)
    assert re.search(r"nightly run \[?\d+", b3), "B3 names the nightly run"
    assert "actions/runs/" in b3


# ---------------------------------------------------------------------------
# DOC-09: HypoPG on Neon
# ---------------------------------------------------------------------------

NOT_YET = "HypoPG is not yet verified on Neon."


def test_DOC_09_the_page_says_what_the_probe_found() -> None:
    probe: dict[str, Any] = json.loads((ROOT / "docs" / "neon-probe.json").read_text())
    text = " ".join(by_path["guides/verified-suggestions.md"].body.split())
    if probe["status"] == "pass":
        assert set(probe) == {"status", "date", "postgres", "hypopg"}
        assert NOT_YET not in text
        for key in ("date", "postgres", "hypopg"):
            assert probe[key] in text, key
    else:
        assert probe == {"status": "not_verified"}
        assert NOT_YET in text


# ---------------------------------------------------------------------------
# The log catalogue
# ---------------------------------------------------------------------------


def logged_events() -> dict[str, set[str]]:
    """``{event: levels}`` of every record the library writes, read from the source."""
    found: dict[str, set[str]] = {}
    levels = {"debug", "info", "warning", "error"}
    for path in SRC.rglob("*.py"):
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if not isinstance(node, ast.Call):
                continue
            for value in [*node.args, *(k.value for k in node.keywords)]:
                if (
                    isinstance(value, ast.Constant)
                    and isinstance(value.value, str)
                    and re.fullmatch(r"slowquery_detective(\.[a-z0-9_]+){2}", value.value)
                ):
                    called = node.func.attr if isinstance(node.func, ast.Attribute) else ""
                    found.setdefault(value.value, set()).add(called if called in levels else "?")
    loggers = {name for name in found if name in logging.Logger.manager.loggerDict}
    return {name: found[name] for name in found if name not in loggers}


def test_the_log_page_lists_every_event() -> None:
    body = by_path["reference/logs.md"].body
    rows = {
        event: level.lower()
        for event, level in re.findall(
            r"^\| `(slowquery_detective\.[a-z0-9_.]+)` \| ([A-Z]+)", body, re.M
        )
    }
    events = logged_events()
    assert len(events) > 35
    assert set(rows) == set(events), set(rows) ^ set(events)
    for event, called in events.items():
        assert "?" in called or rows[event] in called, (event, called)


# ---------------------------------------------------------------------------
# What a stranger must not trip over
# ---------------------------------------------------------------------------

USER_TEXTS = {
    **{page.path: page.body for page in by_path.values()},
    "README.md": (ROOT / "README.md").read_text(encoding="utf-8"),
}


def test_no_page_names_a_service_of_ours() -> None:
    for name, text in USER_TEXTS.items():
        assert not re.search(r"bastion|paper-trail|inkthread|magpie|inkprint", text), name


def test_every_install_line_gets_the_version_it_describes() -> None:
    """Before the final release a plain install gives 0.2, which has another API."""
    changelog = (ROOT / "CHANGELOG.md").read_text(encoding="utf-8")
    newest = re.search(r"^## (\S+) - ", changelog, re.MULTILINE)
    assert newest is not None
    lines = [
        (name, line)
        for name, text in USER_TEXTS.items()
        for line in re.findall(r"^(?:pip install|uv add) .*slowquery-detective.*$", text, re.M)
    ]
    assert {name for name, _ in lines} >= {"README.md", "index.md"}
    if "rc" in newest[1]:
        for name, line in lines:
            assert f"=={newest[1]}" in line, (name, line)


def test_every_variable_on_a_page_exists() -> None:
    """Another name with our prefix logs a warning, so no example may suggest one."""
    known = {
        f"{model.model_config.get('env_prefix', '')}{field}".upper()
        for model in (SlowquerySettings, LlmConfig)
        for field in model.model_fields
    }
    for name, text in USER_TEXTS.items():
        used = set(re.findall(r"\bSLOWQUERY_[A-Z0-9_]*[A-Z0-9]\b", text)) - known
        used -= {"SLOWQUERY_BOUNDS_REPORT"}  # read by our own benchmark
        if name == "changelog.md":
            continue  # it names what older releases read
        assert not used, (name, used)


# ---------------------------------------------------------------------------
# Older specs point to the current one
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "path", sorted((ROOT / "docs/specs").glob("0[0-7]-*.md")), ids=lambda p: p.name
)
def test_the_old_specs_point_to_this_one(path: Path) -> None:
    lines = path.read_text(encoding="utf-8").splitlines()
    assert any("08-v0.3.md" in line and line.startswith("> ") for line in lines[:6]), path.name


def test_read_page_refuses_other_frontmatter(tmp_path: Path) -> None:
    good = '---\ntitle: "A \\"b\\""\ndescription: "d"\nsection: guides\norder: 0\n---\n\nText.\n'
    path = tmp_path / "x.md"
    path.write_text(good)
    assert read_page(tmp_path, path).title == 'A "b"'
    for bad in (good.replace("order: 0", "order: 00"), good.replace('"d"', "d"), "\n" + good):
        path.write_text(bad)
        with pytest.raises(ValueError, match=r"x\.md"):
            read_page(tmp_path, path)
