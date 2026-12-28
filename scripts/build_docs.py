"""Write the generated docs pages: the API, the settings, both JSON Schemas and the changelog.

    uv run python scripts/build_docs.py            # write them
    uv run python scripts/build_docs.py --check    # print what differs, exit 1

The pages come from the source, its docstrings, ``.env.example`` and
``CHANGELOG.md``, so none of them can fall behind. The output holds no date and
no path of the machine it ran on.
"""

from __future__ import annotations

import ast
import importlib
import inspect
import itertools
import json
import re
import sys
import textwrap
from collections.abc import Iterator, Sequence
from pathlib import Path
from typing import Final

from pydantic import SecretStr
from pydantic.fields import FieldInfo
from pydantic_settings import BaseSettings

from slowquery_detective.core.schemas import core_json_schema, json_schema
from slowquery_detective.llm_config import LlmConfig
from slowquery_detective.settings import SlowquerySettings

ROOT: Final = Path(__file__).resolve().parents[1]
SITE: Final = ROOT / "docs" / "site"
SOURCE: Final = ROOT / "src"

MODULES: Final = (
    ("slowquery_detective", "The package itself. Each name loads on first use."),
    (
        "slowquery_detective.core",
        "The part without a framework: fingerprints, plans, rules and schemas. It needs only "
        "`sqlglot` and `pydantic`.",
    ),
    ("slowquery_detective.tagging", "Which request a statement belongs to."),
    ("slowquery_detective.testing", "Helpers for your own test suite."),
    ("slowquery_detective.verify", "Index checks in process, without a web app."),
    ("slowquery_detective.errors", "Exceptions."),
)


# Described once, under StoreWriter.
_STORE_METHODS: Final = frozenset(
    {"start", "close", "schema_version", "write_batch", "upsert_plan", "replace_plan_suggestions"}
    | {"upsert_traffic_suggestions", "has_suggestions", "sweep"}
    | {"list_queries", "request_view", "get_query"}
)
_MADE_FOR_YOU: Final = frozenset({"Detective"})  # install() returns it


def frontmatter(title: str, description: str, section: str, order: int) -> str:
    assert 50 <= len(description) <= 160, len(description)
    return (
        f'---\ntitle: "{title}"\ndescription: "{description}"\n'
        f"section: {section}\norder: {order}\n---\n"
    )


# ---------------------------------------------------------------------------
# Docstrings
# ---------------------------------------------------------------------------


def _inline(text: str) -> str:
    text = re.sub(r":[a-z]+:`~?(?:[\w.]*\.)?(\w+)`", r"`\1`", text)
    text = text.replace("``", "`")
    return re.sub(r" ?\((?:contract [\d.]+; )?spec 08,[^)]*\)", "", text)


def _section(block: str) -> str | None:
    """``Raises:`` with its indented entries, as a list."""
    head, _, rest = block.partition("\n")
    if head not in ("Args:", "Raises:", "Returns:") or not rest:
        return None
    entries = re.split(r"\n(?=\S)", textwrap.dedent(rest))
    lines = []
    for entry in entries:
        name, colon, words = " ".join(entry.split()).partition(": ")
        lines.append(f"- `{name}`: {_inline(words)}" if colon else f"- {_inline(name)}")
    return f"{head}\n\n" + "\n".join(lines)


def markdown(docstring: str) -> str:
    """A docstring of this library as Markdown: prose, code after ``::``, and lists."""
    out: list[str] = []
    code: list[str] = []
    expects_code = False
    for block in [*re.split(r"\n\s*\n", inspect.cleandoc(docstring)), ""]:
        if expects_code and block.startswith("    "):
            code.append(textwrap.dedent(block))
            continue
        if code:
            out.append("```python illustrative\n" + "\n\n".join(code) + "\n```")
            code = []
        expects_code = block.endswith("::")
        if expects_code:
            block = block[:-1] if len(block) > 2 else ""
        if block:
            section = _section(block)
            out.append(_inline(" ".join(block.split())) if section is None else section)
    return "\n\n".join(out)


# ---------------------------------------------------------------------------
# The API page
# ---------------------------------------------------------------------------


class _Source:
    """The parsed source of one module."""

    def __init__(self, module: str) -> None:
        path = SOURCE.joinpath(*module.split("."))
        file = path / "__init__.py" if path.is_dir() else path.with_suffix(".py")
        self.lines = file.read_text(encoding="utf-8").splitlines()
        self.tree = ast.parse("\n".join(self.lines))

    def find(self, name: str) -> ast.stmt | None:
        for node in self.tree.body:
            if isinstance(node, ast.ClassDef | ast.FunctionDef | ast.AsyncFunctionDef):
                if node.name == name:
                    return node
            elif isinstance(node, ast.Assign):
                if any(isinstance(t, ast.Name) and t.id == name for t in node.targets):
                    return node
            elif (
                isinstance(node, ast.AnnAssign)
                and isinstance(node.target, ast.Name)
                and node.target.id == name
            ):
                return node
        return None

    def text(self, first: int, last: int) -> str:
        return textwrap.dedent("\n".join(self.lines[first - 1 : last]))

    def signature(self, node: ast.FunctionDef | ast.AsyncFunctionDef) -> str:
        return self.text(node.lineno, _header_end(node)).rstrip().removesuffix(":")


def _header_end(node: ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef) -> int:
    first = node.body[0]
    return first.lineno - 1 if first.lineno > node.lineno else node.lineno


def _origin(module: str, name: str) -> str:
    """The module that defines ``name``, which ``module`` offers."""
    source = _Source(module)
    if source.find(name) is not None:
        return module
    value = getattr(importlib.import_module(module), name)
    defined = getattr(value, "__module__", None)
    if isinstance(defined, str) and defined.startswith("slowquery_detective"):
        return defined
    for node in source.tree.body:  # a constant or an alias: follow the import
        if isinstance(node, ast.ImportFrom) and any(a.name == name for a in node.names):
            return _origin(str(node.module), name)
    raise LookupError(f"{module}.{name} has no source")


def _is_property(node: ast.FunctionDef | ast.AsyncFunctionDef) -> bool:
    return any(isinstance(d, ast.Name) and d.id == "property" for d in node.decorator_list)


def _class(source: _Source, node: ast.ClassDef) -> str:
    fields = [
        source.text(item.lineno, item.end_lineno or item.lineno)
        for item in node.body
        if isinstance(item, ast.AnnAssign)
        and isinstance(item.target, ast.Name)
        and not item.target.id.startswith("_")
    ]
    bases = ", ".join(ast.unparse(base) for base in node.bases)
    block = f"class {node.name}({bases})" if bases else f"class {node.name}"
    if fields:
        block += ":\n" + textwrap.indent("\n".join(fields), "    ")
    parts = [f"```python\n{block}\n```", markdown(ast.get_docstring(node) or "")]
    members = []
    inherited = _STORE_METHODS if bases == "StoreWriter" else frozenset()
    for item in node.body:
        if (
            not isinstance(item, ast.FunctionDef | ast.AsyncFunctionDef)
            or (item.name.startswith("_") and item.name != "__init__")
            or item.name in inherited
            or (item.name == "__init__" and node.name in _MADE_FOR_YOU)
        ):
            continue
        if any("validator" in ast.unparse(d) for d in item.decorator_list):
            continue
        summary = markdown(ast.get_docstring(item) or "").split("\n\n")[0]
        returns = "" if item.returns is None else f" -> {ast.unparse(item.returns)}"
        if _is_property(item):
            text = f"`{item.name}{returns.replace(' ->', ':')}`"
        else:
            arguments = ast.unparse(item.args).removeprefix("self").removeprefix(", ")
            name = node.name if item.name == "__init__" else item.name
            prefix = "await " if isinstance(item, ast.AsyncFunctionDef) else ""
            text = f"`{prefix}{name}({arguments}){'' if item.name == '__init__' else returns}`"
        members.append(f"- {text}" + (f": {summary}" if summary else ""))
    if members:
        parts.append("\n".join(members))
    return "\n\n".join(part for part in parts if part)


def _entry(module: str, name: str) -> str:
    if name == "__version__":  # assigned inside a try, so it has no statement of its own
        return "```python\n__version__: str\n```\n\nThe installed version of this package."
    origin = _origin(module, name)
    source = _Source(origin)
    node = source.find(name)
    if isinstance(node, ast.ClassDef):
        return _class(source, node)
    if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef):
        doc = markdown(ast.get_docstring(node) or "")
        return f"```python\n{source.signature(node)}\n```\n\n{doc}".rstrip()
    assert node is not None
    return f"```python\n{source.text(node.lineno, node.end_lineno or node.lineno)}\n```"


def api_page() -> str:
    parts = [
        frontmatter(
            "API reference",
            "Every public name of slowquery-detective with its signature, its fields and what it "
            "raises, generated from the source.",
            "reference",
            0,
        ),
        "These names are the public API. Everything else in the package is internal and can change "
        "in any release; see [versioning](versioning.md). This page is generated from the source.",
    ]
    core = set(importlib.import_module("slowquery_detective.core").__all__)
    for module, about in MODULES:
        parts += [f"## {module}", about]
        names = list(importlib.import_module(module).__all__)
        elsewhere = [name for name in names if module == "slowquery_detective" and name in core]
        if elsewhere:
            listed = ", ".join(f"`{name}`" for name in elsewhere)
            parts.append(f"Also here, and described under `slowquery_detective.core`: {listed}.")
        for name in names:
            if name not in elsewhere:
                parts += [f"### {name}", _entry(module, name)]
    return "\n\n".join(parts).replace("---\n\n\n", "---\n\n") + "\n"


# ---------------------------------------------------------------------------
# The settings page
# ---------------------------------------------------------------------------

_BOUNDS: Final = {
    "store_url": "a `postgres://`, `postgresql://`, `postgresql+asyncpg://` or "
    "`postgresql+psycopg://` URL",
    "explain_url": "as `SLOWQUERY_STORE_URL`",
    "mount_path": "starts with `/`, does not end with it",
    "api_key": "not empty",
    "models": "1 to 3 different slugs, `vendor/model`",
    "base_url": "`https` only",
}


def _number(value: float) -> str:
    return f"{value:,}" if isinstance(value, int) else f"{value:,.6f}".rstrip("0").rstrip(".")


def _bounds(name: str, field: FieldInfo) -> str:
    if name in _BOUNDS:
        return _BOUNDS[name]
    limits = {type(m).__name__: m for m in field.metadata}
    if "Ge" in limits and "Le" in limits:
        return f"{_number(limits['Ge'].ge)} to {_number(limits['Le'].le)}"
    return "`true` or `false`"


def _meanings() -> dict[str, str]:
    """The line above each variable in ``.env.example``."""
    lines = (ROOT / ".env.example").read_text(encoding="utf-8").splitlines()
    found = {}
    for above, line in itertools.pairwise(lines):
        if match := re.fullmatch(r"#?(SLOWQUERY_\w+)=.*", line):
            found[match[1]] = above.removeprefix("# ")
    return found


def _default(field: FieldInfo) -> str:
    if field.is_required():
        return "required"
    value = field.default
    if value is None:
        return "not set"
    return f"`{str(value).lower() if isinstance(value, bool) else value}`"


def _kind(field: FieldInfo) -> str:
    annotation = field.annotation
    if annotation in (SecretStr, SecretStr | None):
        return "secret text"
    names = {bool: "bool", int: "int", float: "float", tuple[str, ...]: "list, with commas"}
    return next((text for kind, text in names.items() if annotation == kind), "text")


def _settings_table(model: type[BaseSettings]) -> Iterator[str]:
    meanings = _meanings()
    yield "| Variable | Type | Default | Allowed | Meaning |"
    yield "|---|---|---|---|---|"
    for name, field in model.model_fields.items():
        variable = f"{model.model_config.get('env_prefix', '')}{name}".upper()
        meaning = meanings[variable].replace("|", "\\|")
        yield (
            f"| `{variable}` | {_kind(field)} | {_default(field)} | {_bounds(name, field)} "
            f"| {meaning} |"
        )


def settings_page() -> str:
    return (
        frontmatter(
            "Settings",
            "Every SLOWQUERY environment variable: its type, its default, the values it takes and "
            "what it changes.",
            "reference",
            1,
        )
        + "\nEach variable is a field of `SlowquerySettings` or `LlmConfig`: `SLOWQUERY_THRESHOLD_MS` is "
        "`threshold_ms`.\nAn argument of `install()` wins over a `settings` object, which wins over "
        "the environment. See\n[configure](../guides/configure.md) for how to choose values. This "
        "page is generated from the source.\n\n## The library\n\n"
        + "\n".join(_settings_table(SlowquerySettings))
        + "\n\n## The LLM fallback\n\n"
        "These are read only when `SLOWQUERY_LLM_ENABLED` is `true`. See\n"
        "[the LLM fallback](../guides/llm-fallback.md).\n\n"
        + "\n".join(_settings_table(LlmConfig))
        + "\n"
    )


# ---------------------------------------------------------------------------
# The changelog
# ---------------------------------------------------------------------------

_RELEASE_RE: Final = re.compile(r"## \d+\.\d+\.\d+(?:(?:a|b|rc)\d+)? - \d{4}-\d{2}-\d{2}")


def changelog_page() -> str:
    """``CHANGELOG.md`` without its title.

    Raises:
        ValueError: it breaks the one form a changelog has here.
    """
    text = (ROOT / "CHANGELOG.md").read_text(encoding="utf-8")
    title, newline, body = text.partition("\n")
    if title != "# Changelog" or not newline:
        raise ValueError("CHANGELOG.md does not start with '# Changelog'")
    for line in body.splitlines():
        if line.startswith("## ") and _RELEASE_RE.fullmatch(line) is None:
            raise ValueError(f"CHANGELOG.md: {line!r} is not '## <version> - <YYYY-MM-DD>'")
        if re.match(r"\s{0,3}\[[^\]]+\]:", line):
            raise ValueError(f"CHANGELOG.md: {line!r} is a link reference definition")
    return (
        frontmatter(
            "Changelog",
            "Every slowquery-detective release, newest first, with its breaking changes.",
            "changelog",
            0,
        )
        + body
    )


# ---------------------------------------------------------------------------


def _schema(schema: object) -> str:
    return json.dumps(schema, indent=2, sort_keys=True) + "\n"


def generated() -> dict[str, str]:
    """Each generated file under ``docs/site``, by its path."""
    return {
        "changelog.md": changelog_page(),
        "reference/api.md": api_page(),
        "reference/core.schema.json": _schema(core_json_schema()),
        "reference/http-v1.schema.json": _schema(json_schema()),
        "reference/settings.md": settings_page(),
    }


def main(arguments: Sequence[str] | None = None) -> int:
    given = list(sys.argv[1:] if arguments is None else arguments)
    if given not in ([], ["--check"]):
        print(__doc__, file=sys.stderr)
        return 2
    differing = []
    for path, content in sorted(generated().items()):
        target = SITE / path
        if target.is_file() and target.read_text(encoding="utf-8") == content:
            continue
        differing.append(path)
        if not given:
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(content, encoding="utf-8")
    if given:
        for path in differing:
            print(f"docs/site/{path}")
        return int(bool(differing))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
