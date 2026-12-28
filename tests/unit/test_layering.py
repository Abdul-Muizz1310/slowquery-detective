"""Spec 08 section 4.1, 4.2 and 4.5: lazy root, framework-free core, layering rule.

Cases API-01 to API-05 and API-22 (section 15.8).
"""

from __future__ import annotations

import ast
import json
import logging
import subprocess
import sys
import textwrap
from collections.abc import Mapping, Sequence
from pathlib import Path

import pytest

import slowquery_detective

SRC = Path(slowquery_detective.__file__).resolve().parent
PACKAGE = "slowquery_detective"

# --------------------------------------------------------------------------
# Committed snapshots (API-05). A later task that adds a public name updates
# these on purpose. The spec's final surface (4.1, 4.2) lists names whose
# modules a later task creates; the snapshot holds what exists today.
# --------------------------------------------------------------------------

ROOT_ALL = [
    "Detective",
    "InMemoryStoreWriter",
    "LlmConfig",
    "MissingExtraError",
    "PostgresStoreWriter",
    "QueryDetail",
    "QueryRow",
    "Rule",
    "RuleContext",
    "SlowquerySettings",
    "StoreWriter",
    "Suggestion",
    "SuggestionOut",
    "__version__",
    "current_request_id",
    "default_rules",
    "install",
    "request_scope",
    "trust_current_request",
]

CORE_ALL = [
    "BROWSER_API",
    "CatalogFacts",
    "ColumnFacts",
    "ColumnRef",
    "DdlCheckError",
    "ExistingIndex",
    "ExplainPlanOut",
    "FINGERPRINT_SCHEME",
    "Finding",
    "Fingerprint",
    "FingerprintPath",
    "FingerprintV1",
    "FunctionFacts",
    "IndexCandidate",
    "IndexKey",
    "OrderKey",
    "ParsedQuery",
    "PlanNode",
    "PlanParseError",
    "PlanV1",
    "Predicate",
    "QueryDetail",
    "QueryDetailV1",
    "QueryListV1",
    "QueryRow",
    "QueryRowV1",
    "RelationFacts",
    "RequestStatementV1",
    "RequestTotalsV1",
    "RequestViewV1",
    "Rule",
    "RuleContext",
    "RuleFailure",
    "RuleResult",
    "RuleSettings",
    "SampleOut",
    "SampleV1",
    "StatementKind",
    "StatusV1",
    "Suggestion",
    "SuggestionKind",
    "SuggestionOut",
    "SuggestionSource",
    "SuggestionV1",
    "TableRef",
    "Verdict",
    "VerdictV1",
    "VerificationReason",
    "VerificationStatus",
    "bundle_value",
    "check_create_index",
    "core_json_schema",
    "default_rules",
    "fingerprint",
    "fingerprint_v1",
    "index_name",
    "json_schema",
    "parse_plan",
    "quote_ident",
    "render_create_index",
    "render_hypothetical_index",
    "replay_json",
    "run_rules",
    "scrub_expression",
    "scrub_plan",
    "versions_json",
]

# --------------------------------------------------------------------------
# Subprocess helpers
# --------------------------------------------------------------------------

_BLOCKER = textwrap.dedent(
    """
    import importlib.abc, sys

    class _Refuse(importlib.abc.MetaPathFinder):
        BLOCKED = ("fastapi", "starlette", "httpx")

        def find_spec(self, name, path=None, target=None):
            if name.split(".")[0] in self.BLOCKED:
                raise ModuleNotFoundError(f"No module named {name!r}", name=name)
            return None

    sys.meta_path.insert(0, _Refuse())
    """
)


def _run(code: str, *, blocked: bool) -> subprocess.CompletedProcess[str]:
    prelude = _BLOCKER if blocked else ""
    return subprocess.run(
        [sys.executable, "-c", prelude + textwrap.dedent(code)],
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )


def test_API_01_root_and_core_work_with_fastapi_httpx_blocked() -> None:
    proc = _run(
        """
        import slowquery_detective
        import slowquery_detective.core as core
        fp = core.fingerprint("SELECT 1")
        ctx = core.RuleContext(
            fingerprint_id=fp.id, canonical_sql=fp.canonical_sql, kind=fp.kind, query=fp.query,
            plan=None, catalog=core.CatalogFacts(), request_calls=None, settings=core.RuleSettings(),
        )
        assert core.run_rules(ctx) == core.RuleResult(suggestions=(), failures=())
        for name in ("fastapi", "starlette", "httpx"):
            assert name not in sys.modules, name
        print("ok")
        """,
        blocked=True,
    )
    assert proc.returncode == 0, proc.stderr
    assert proc.stdout.strip() == "ok"


def test_API_02_install_without_fastapi_raises_missing_extra() -> None:
    proc = _run(
        """
        import slowquery_detective
        from slowquery_detective.errors import MissingExtraError
        try:
            slowquery_detective.install
        except MissingExtraError as exc:
            assert isinstance(exc, ImportError)
            print(exc)
        else:
            raise SystemExit("no error")
        """,
        blocked=True,
    )
    assert proc.returncode == 0, proc.stderr
    assert proc.stdout.strip() == (
        "slowquery_detective.install needs the [fastapi] extra: "
        'pip install "slowquery-detective[fastapi]"'
    )


def test_API_03_core_import_loads_no_framework_modules() -> None:
    proc = _run(
        """
        import json, sys
        import slowquery_detective.core
        banned = ("fastapi", "starlette", "sqlalchemy", "httpx", "asyncpg", "psycopg",
                  "pydantic_settings")
        loaded = sorted(m for m in banned if m in sys.modules)
        print(json.dumps(loaded))
        """,
        blocked=False,
    )
    assert proc.returncode == 0, proc.stderr
    assert json.loads(proc.stdout) == []


def test_API_03_root_import_loads_no_third_party_modules() -> None:
    proc = _run(
        """
        import json, sys
        import slowquery_detective
        loaded = sorted(m for m in ("sqlglot", "pydantic", "sqlalchemy", "fastapi", "httpx")
                        if m in sys.modules)
        print(json.dumps(loaded))
        """,
        blocked=False,
    )
    assert proc.returncode == 0, proc.stderr
    assert json.loads(proc.stdout) == []


def test_lazy_root_names_resolve_to_the_real_objects() -> None:
    from slowquery_detective.core import rules as core_rules
    from slowquery_detective.core.rules.base import Suggestion
    from slowquery_detective.fastapi import install
    from slowquery_detective.store import StoreWriter

    assert slowquery_detective.install is install
    assert slowquery_detective.Suggestion is Suggestion
    assert slowquery_detective.StoreWriter is StoreWriter
    assert slowquery_detective.Rule is core_rules.Rule
    with pytest.raises(AttributeError):
        slowquery_detective.does_not_exist  # noqa: B018


def test_API_05_all_snapshots() -> None:
    import slowquery_detective.core as core

    assert sorted(slowquery_detective.__all__) == ROOT_ALL
    assert sorted(core.__all__) == CORE_ALL
    for name in ROOT_ALL:
        assert getattr(slowquery_detective, name) is not None
    for name in CORE_ALL:
        assert getattr(core, name) is not None


def test_removed_module_paths_are_gone() -> None:
    for old in ("fingerprint", "plan_scrub", "schemas", "rules", "middleware", "router"):
        assert not (SRC / f"{old}.py").exists()
        assert not (SRC / old).exists()


# --------------------------------------------------------------------------
# API-04: the layering rule, by AST scan
# --------------------------------------------------------------------------

L0, L1, L2, L3 = 0, 1, 2, 3

_LAYER: dict[str, int] = {
    "errors": L0,
    "logs": L0,
    "tagging": L0,
    "settings": L2,
    "llm_config": L2,
    "buffer": L2,
    "recorder": L2,
    "hooks": L2,
    "catalog_lookup": L2,
    "explain": L2,
    "verify": L2,
    "runtime": L2,
    "detective": L2,
    "store": L2,
    "pg_store": L2,
    "migrations": L2,
    "store_url": L2,
    "fastapi": L3,
    "llm": L3,
    "testing": L3,
}

_THIRD_PARTY: dict[int, set[str]] = {
    L0: set(),
    L1: {"sqlglot", "pydantic"},
    L2: {"sqlglot", "pydantic", "sqlalchemy", "pydantic_settings"},
    L3: {"sqlglot", "pydantic", "sqlalchemy", "pydantic_settings"},
}
_MODULE_EXTRA: dict[str, set[str]] = {
    "fastapi": {"fastapi", "starlette"},
    "llm": {"httpx"},
}

# Core modules that import nothing but the standard library (spec 4.5 and the
# privacy design: the tokenizer is the root of the no-literal promise).
_STDLIB_ONLY: frozenset[str] = frozenset({"core.sqltext"})


def _module_name(path: Path) -> str:
    rel = path.relative_to(SRC).with_suffix("")
    parts = list(rel.parts)
    if parts[-1] == "__init__":
        parts.pop()
    return ".".join(parts)


def _layer_of(module: str) -> int | None:
    if module == "":
        return None  # root
    if module == "core" or module.startswith("core."):
        return L1
    return _LAYER.get(module)


def _scan(path: Path) -> list[tuple[str, int]]:
    """Every import in ``path``, function-level included, TYPE_CHECKING excluded."""
    tree = ast.parse(path.read_text(encoding="utf-8"))
    found: list[tuple[str, int]] = []

    def is_type_checking(test: ast.expr) -> bool:
        return (isinstance(test, ast.Name) and test.id == "TYPE_CHECKING") or (
            isinstance(test, ast.Attribute) and test.attr == "TYPE_CHECKING"
        )

    def visit(node: ast.AST) -> None:
        for child in ast.iter_child_nodes(node):
            if isinstance(child, ast.If) and is_type_checking(child.test):
                for orelse in child.orelse:
                    visit_one(orelse)
                continue
            visit_one(child)

    def visit_one(child: ast.AST) -> None:
        if isinstance(child, ast.Import):
            for alias in child.names:
                found.append((alias.name, child.lineno))
        elif isinstance(child, ast.ImportFrom):
            if child.level:
                pkg = _module_name(path).split(".")
                if path.name != "__init__.py":
                    pkg = pkg[:-1]
                base = pkg[: len(pkg) - (child.level - 1)]
                mod = ".".join([PACKAGE, *base] + ([child.module] if child.module else []))
            else:
                mod = child.module or ""
            found.append((mod, child.lineno))
            for alias in child.names:  # ``from pkg import submodule``
                if _first_party(f"{mod}.{alias.name}") is not None:
                    found.append((f"{mod}.{alias.name}", child.lineno))
        visit(child)

    visit(tree)
    return found


def _first_party(target: str) -> str | None:
    """The module a first-party import names, relative to the package, if it exists."""
    if target != PACKAGE and not target.startswith(PACKAGE + "."):
        return None
    rel = target[len(PACKAGE) :].lstrip(".")
    as_file = SRC.joinpath(*rel.split(".")) if rel else SRC
    if (as_file.with_suffix(".py")).exists() or (as_file / "__init__.py").exists():
        return rel
    return None


def _sources() -> list[Path]:
    return sorted(p for p in SRC.rglob("*.py"))


def _violations(
    imports: Mapping[str, Sequence[str]] | None = None,
) -> tuple[set[tuple[str, str]], dict[str, set[str]]]:
    """What breaks the layer table. ``imports`` adds imports to a module, to test the scanner."""
    bad: set[tuple[str, str]] = set()
    graph: dict[str, set[str]] = {}
    for path in _sources():
        module = _module_name(path)
        layer = _layer_of(module)
        if module == "":
            continue  # the root imports lazily; checked by the subprocess tests
        assert layer is not None, f"{module}: not in the layer table of spec 4.5"
        edges = graph.setdefault(module, set())
        added = () if imports is None else imports.get(module, ())
        for target in [*(name for name, _ in _scan(path)), *added]:
            rel = _first_party(target)
            if rel is not None:
                if module in _STDLIB_ONLY and rel != module:
                    bad.add((module, target))
                    continue
                if rel == "":
                    bad.add((module, "slowquery_detective (root)"))
                    continue
                if rel != module:
                    edges.add(rel)
                target_layer = _layer_of(rel)
                if target_layer is None:
                    # a package directory such as ``core`` resolves to L1
                    target_layer = L1 if rel.split(".")[0] == "core" else None
                if target_layer is None or target_layer > layer:
                    bad.add((module, target))
                continue
            top = target.split(".")[0]
            if top in sys.stdlib_module_names or top == "__future__":
                continue
            if top == PACKAGE:
                bad.add((module, target))  # names a first-party module that does not exist
                continue
            if module in _STDLIB_ONLY:
                bad.add((module, top))
                continue
            allowed = _THIRD_PARTY[layer] | _MODULE_EXTRA.get(module, set())
            if top not in allowed:
                bad.add((module, top))
    return bad, graph


def _cycles(graph: dict[str, set[str]]) -> list[set[str]]:
    """Strongly connected components with more than one module (Tarjan)."""
    index: dict[str, int] = {}
    low: dict[str, int] = {}
    stack: list[str] = []
    on_stack: set[str] = set()
    out: list[set[str]] = []
    counter = 0

    def strong(v: str) -> None:
        nonlocal counter
        index[v] = low[v] = counter
        counter += 1
        stack.append(v)
        on_stack.add(v)
        for w in graph.get(v, ()):
            if w not in index:
                strong(w)
                low[v] = min(low[v], low[w])
            elif w in on_stack:
                low[v] = min(low[v], index[w])
        if low[v] == index[v]:
            comp: set[str] = set()
            while True:
                w = stack.pop()
                on_stack.discard(w)
                comp.add(w)
                if w == v:
                    break
            if len(comp) > 1:
                out.append(comp)

    for node in list(graph):
        if node not in index:
            strong(node)
    return out


def test_API_04_layering_rule_holds() -> None:
    bad, _ = _violations()
    assert not bad, f"layering violations: {sorted(bad)}"


@pytest.mark.parametrize(
    ("module", "target"),
    [
        ("core.plan", "slowquery_detective.store"),  # core knows no store
        ("core.fingerprint", "sqlalchemy"),
        ("core.sqltext", "slowquery_detective.core.plan"),  # the tokenizer imports nothing of ours
        ("core.sqltext", "sqlglot"),
        ("tagging", "slowquery_detective.core"),
        ("runtime", "slowquery_detective.fastapi"),
        ("runtime", "fastapi"),
        ("verify", "slowquery_detective.testing"),
        ("store", "slowquery_detective"),
        ("explain", "httpx"),
        ("store", "slowquery_detective.missing"),
    ],
)
def test_API_04_an_upward_import_is_caught(module: str, target: str) -> None:
    bad, _ = _violations({module: [target]})
    assert {name for name, _ in bad} == {module}


def test_API_04_no_first_party_import_cycles() -> None:
    _, graph = _violations()
    assert _cycles(graph) == []


def test_API_04_asyncpg_and_psycopg_are_never_imported_by_name() -> None:
    for path in _sources():
        names = {target.split(".")[0] for target, _ in _scan(path)}
        assert not names & {"asyncpg", "psycopg", "psycopg2"}, path


def test_API_04_scanner_catches_a_function_level_import(tmp_path: Path) -> None:
    sample = tmp_path / "sample.py"
    sample.write_text(
        "from typing import TYPE_CHECKING\n"
        "if TYPE_CHECKING:\n    import fastapi\n"
        "def f():\n    import httpx\n",
        encoding="utf-8",
    )
    names = {target for target, _ in _scan(sample)}
    assert "httpx" in names
    assert "fastapi" not in names


# --------------------------------------------------------------------------
# API-22: loggers
# --------------------------------------------------------------------------


def test_API_22_every_logger_is_named_slowquery_detective_or_a_child() -> None:
    for path in _sources():
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if not (isinstance(node, ast.Call) and _is_get_logger(node.func)):
                continue
            assert len(node.args) == 1, f"{path}: getLogger() needs a name"
            arg = node.args[0]
            if isinstance(arg, ast.Name) and arg.id == "__name__":
                continue
            assert isinstance(arg, ast.Constant) and isinstance(arg.value, str), path
            assert arg.value == PACKAGE or arg.value.startswith(PACKAGE + "."), (
                f"{path}: logger {arg.value!r}"
            )


def _is_get_logger(func: ast.expr) -> bool:
    return (isinstance(func, ast.Attribute) and func.attr == "getLogger") or (
        isinstance(func, ast.Name) and func.id == "getLogger"
    )


def test_API_22_library_logger_holds_a_null_handler() -> None:
    logger = logging.getLogger(PACKAGE)
    assert any(isinstance(h, logging.NullHandler) for h in logger.handlers)


def test_API_22_no_legacy_logger_names_exist_after_import() -> None:
    import slowquery_detective.explain
    import slowquery_detective.fastapi
    import slowquery_detective.hooks
    import slowquery_detective.llm
    import slowquery_detective.runtime  # noqa: F401

    names = [n for n in logging.root.manager.loggerDict if n.startswith("slowquery")]
    assert names, "the library creates loggers"
    assert all(n == PACKAGE or n.startswith(PACKAGE + ".") for n in names), names
