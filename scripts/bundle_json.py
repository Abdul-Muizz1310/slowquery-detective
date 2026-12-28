"""The producer's JSON: the written form, a strict reader, and the validators.

The one home of the evidence bundle's file rules (contract ``muizz.showcase/1``,
section 1), so no script carries a second copy. Not part of the wheel.
"""

from __future__ import annotations

import hashlib
import json
import posixpath
import re
import unicodedata
from collections.abc import Iterable, Iterator, Mapping
from datetime import datetime
from decimal import Decimal
from itertools import pairwise
from pathlib import Path
from typing import Any, Final, NoReturn, get_args
from urllib.parse import unquote, urlsplit

from docs_markdown import SECTIONS, Page, headings, links_of, parse, slug_base, slugs, split_page
from markdown_it.token import Token
from pydantic import JsonValue

from slowquery_detective.core.bundle import canonical_json, refuse_floats
from slowquery_detective.core.fingerprint import FINGERPRINT_SCHEME
from slowquery_detective.core.verdict import VerificationReason

__all__ = [
    "BundleError",
    "check_files",
    "check_parity",
    "check_sizes",
    "load_strict",
    "scan",
    "validate_docs_snapshot",
    "validate_envelope",
    "validate_pins",
    "write_rule5",
]

MAX_INTEGER: Final = 2**53 - 1
EXPANDED_DEPTHS: Final = 6  # depth 0 to 5
ENGINES: Final = ("pydantic", "sqlglot")
_VERSION_RE: Final = re.compile(r"[0-9]+(\.[0-9]+)+([a-z0-9.+-]*)")


class BundleError(Exception):
    """A file breaks the contract: the producer case it fails, and the item at fault."""

    def __init__(self, case_id: str, item: str) -> None:
        super().__init__(f"{case_id}: {item}")
        self.case_id = case_id
        self.item = item


# ---------------------------------------------------------------------------
# Writing
# ---------------------------------------------------------------------------


def _written(value: JsonValue, depth: int) -> str:
    if depth >= EXPANDED_DEPTHS or not isinstance(value, dict | list) or not value:
        return canonical_json(value)
    pad = "  " * (depth + 1)
    if isinstance(value, dict):
        lines = [
            f"{pad}{canonical_json(key)}: {_written(value[key], depth + 1)}"
            for key in sorted(value)
        ]
        opening, closing = "{", "}"
    else:
        lines = [pad + _written(item, depth + 1) for item in value]
        opening, closing = "[", "]"
    return opening + "\n" + ",\n".join(lines) + "\n" + "  " * depth + closing


def write_rule5(value: JsonValue) -> bytes:
    """``value`` as the contract writes a file: expanded to depth 5, compact below, one newline."""
    refuse_floats(value)
    return (_written(value, 0) + "\n").encode()


# ---------------------------------------------------------------------------
# Reading
# ---------------------------------------------------------------------------


def _no_float(token: str) -> NoReturn:
    raise BundleError("P-06", f"the number {token}")


def _integer(token: str) -> int:
    value = int(token)
    if token == "-0" or abs(value) > MAX_INTEGER:
        raise BundleError("P-06", f"the number {token}")
    return value


def _object(pairs: list[tuple[str, JsonValue]]) -> dict[str, JsonValue]:
    found = dict(pairs)
    if len(found) < len(pairs):
        raise BundleError("P-35", "an object that holds one key twice")
    return found


def _check_text(value: JsonValue) -> None:
    if isinstance(value, str) and not unicodedata.is_normalized("NFC", value):
        raise BundleError("P-35", "text that is not NFC")
    if isinstance(value, dict):
        for key, item in value.items():
            _check_text(key)
            _check_text(item)
    elif isinstance(value, list):
        for item in value:
            _check_text(item)


def load_strict(data: bytes) -> JsonValue:
    """Parse a contract file: UTF-8 without a mark, whole numbers that a double holds, NFC text."""
    try:
        value: JsonValue = json.loads(
            data.decode("utf-8"),
            parse_float=_no_float,
            parse_int=_integer,
            parse_constant=_no_float,
            object_pairs_hook=_object,
        )
    except ValueError as exc:  # UnicodeDecodeError and JSONDecodeError are ValueErrors
        raise BundleError("P-35", f"a file that is not JSON ({type(exc).__name__})") from None
    _check_text(value)
    return value


# ---------------------------------------------------------------------------
# Validators
# ---------------------------------------------------------------------------


def _closed(
    case_id: str, value: JsonValue, keys: tuple[str, ...], where: str
) -> dict[str, JsonValue]:
    """``value`` as an object with exactly ``keys``. Names the first key at fault."""
    if not isinstance(value, dict):
        raise BundleError(case_id, where or "the file")
    prefix = f"{where}." if where else ""
    for key in sorted(value.keys() ^ set(keys)):
        raise BundleError(case_id, prefix + key)
    return value


def validate_pins(value: JsonValue) -> None:
    """Check ``showcase/runtime-pins.json`` (contract 8.3): closed, and exactly this parity set."""
    pins = _closed("P-24", value, ("engines", "pyodide"), "")
    engines = pins["engines"]
    if not isinstance(engines, dict) or set(engines) != set(ENGINES):
        raise BundleError("P-24", "engines")
    versions = {f"engines.{name}": engines[name] for name in ENGINES} | {"pyodide": pins["pyodide"]}
    for item, version in versions.items():
        if not isinstance(version, str) or _VERSION_RE.fullmatch(version) is None:
            raise BundleError("P-24", item)


# ---------------------------------------------------------------------------
# The docs snapshot (contract 6)
# ---------------------------------------------------------------------------

DOCS_SCHEMA: Final = "muizz.docs/1"
MAX_FILES: Final = 60
MAX_FILE_BYTES: Final = 100_000
OWNER: Final = "Abdul-Muizz1310"
REPOSITORIES: Final = {
    "feathers-cli": f"{OWNER}/feathers",
    "inkgrid": f"{OWNER}/inkgrid",
    "slowquery-detective": f"{OWNER}/slowquery-detective",
}
ROUTE_KEYS: Final = {
    "feathers-cli": "feathers",
    "inkgrid": "inkgrid",
    "slowquery-detective": "slowquery",
}
SITE_HOST: Final = "bastion-six.vercel.app"  # the site that shows the docs: it adds its own links
_NEVER_USE: Final = frozenset(
    line
    for line in (Path(__file__).parent / "never-use-hosts.sha256").read_text().splitlines()
    if line and not line.startswith("#")
)

VERSION_RE: Final = re.compile(r"[0-9]+\.[0-9]+\.[0-9]+((a|b|rc)[0-9]+)?")
COMMIT_RE: Final = re.compile(r"[0-9a-f]{40}")
_PAGE_RE: Final = re.compile(r"([a-z0-9-]+/)?[a-z0-9-]+\.md")
_ASSET_RE: Final = re.compile(r"reference/[a-z0-9-]+\.schema\.json")
_INFO_RE: Final = re.compile(r'[a-z0-9+-]+( (illustrative|tab="[A-Za-z0-9._-]{1,20}"))*')
_RELEASE_RE: Final = re.compile(rf"## {VERSION_RE.pattern} - [0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}}")
_DEFINITION_RE: Final = re.compile(r" {0,3}\[[^\]]+\]:")


def is_timestamp(value: JsonValue) -> bool:
    """RFC 3339 in UTC, to the second, with a ``Z``."""
    if not isinstance(value, str) or not re.fullmatch(r"[0-9-]{10}T[0-9:]{8}Z", value):
        return False
    try:
        datetime.strptime(value, "%Y-%m-%dT%H:%M:%SZ")
    except ValueError:
        return False
    return True


def never_use(host: str) -> bool:
    """True for a host on the never-use list, and for any host below one."""
    labels = host.lower().split(".")
    return any(
        hashlib.sha256(".".join(labels[k:]).encode()).hexdigest() in _NEVER_USE
        for k in range(len(labels) - 1)
    )


def _tabs(tokens: list[Token]) -> Iterator[str]:
    """Each tab label that its group of consecutive fences holds twice."""
    group: list[str] = []
    for token in tokens:
        label = re.search(r'tab="([^"]*)"', token.info) if token.type == "fence" else None
        if label is None:
            group = []
        elif label[1] in group:
            yield label[1]
        else:
            group.append(label[1])


def _check_markdown(path: str, tokens: list[Token]) -> None:
    """Contract 6.4 and 6.6: what a page may hold, and headings that make an anchor."""

    def fail(what: str, case_id: str = "P-16") -> NoReturn:
        raise BundleError(case_id, f"{path}: {what}")

    for token in tokens:
        inside = [child.type for child in token.children or ()]
        if token.type == "html_block" or "html_inline" in inside:
            fail("raw HTML")
        if "image" in inside:
            fail("an image")
        if token.type == "code_block":
            fail("an indented code block")
        if token.type == "fence":
            attributes = [part.partition("=")[0] for part in token.info.split(" ")[1:]]
            if _INFO_RE.fullmatch(token.info) is None or len(set(attributes)) < len(attributes):
                fail(f"the info string {token.info!r}")
    for label in _tabs(tokens):
        fail(f"two tabs named {label!r} in one group")
    for heading in headings(tokens):
        if not 2 <= heading.level <= 4:
            fail(f"a heading of level {heading.level}")
        if not heading.plain:
            fail(f"a link, a footnote, an image or HTML in the heading {heading.text!r}")
        if not heading.text.isascii() or not heading.text.isprintable():
            fail(f"the heading {heading.text!r} is not printable ASCII", "P-25")
        if not slug_base(heading.text):
            fail(f"the heading {heading.text!r} makes no anchor", "P-25")


def _check_link(
    page: str,
    target: str,
    anchors: Mapping[str, list[str]],
    assets: frozenset[str],
    repo: str,
    tag: str,
) -> None:
    """Contract 6.5: each link is a page, an asset, this tag's code, another package or https."""

    def fail(why: str) -> NoReturn:
        raise BundleError("P-16", f"{page}: the link {target!r} {why}")

    if target.startswith("//"):
        fail("names no protocol")
    url = urlsplit(target)
    if url.scheme:
        if url.scheme != "https" or not url.hostname:
            fail("is not https")
        if url.username is not None or url.password is not None:
            fail("holds a user name")
        host = url.hostname.lower()
        if host == SITE_HOST or host.endswith("." + SITE_HOST):
            fail("leads to the site that shows this page")
        if never_use(host):
            fail("leads to a host that must not be used")
        code = re.match(
            rf"/{re.escape(repo)}/(?:blob|tree)/([^/]+)(?:/|$)", url.path, re.IGNORECASE
        )
        if host in ("github.com", "www.github.com") and code is not None and code[1] != tag:
            fail(f"names {code[1]!r} instead of the tag")
        return
    if target.startswith("/"):
        other = re.fullmatch(r"/docs/([a-z]+)/([a-z0-9/-]+\.md)", url.path)
        if other is None or other[1] not in ROUTE_KEYS.values() or not _PAGE_RE.fullmatch(other[2]):
            fail("is no page of a package")
        return
    path = (
        page
        if not url.path
        else posixpath.normpath(posixpath.join(posixpath.dirname(page), url.path))
    )
    if path in assets:
        if url.fragment:
            fail("points into a JSON file")
        return
    if path not in anchors:
        fail("leads to no page of this snapshot")
    if url.fragment and unquote(url.fragment) not in anchors[path]:
        fail("names a heading that the page does not have")


def _check_changelog(page: Page, package: str) -> None:
    expected = f"Every {package} release, newest first, with its breaking changes."
    if (page.title, page.description, page.section, page.order) != (
        "Changelog", expected, "changelog", 0,
    ):  # fmt: skip
        raise BundleError("P-15", "changelog.md: the frontmatter")
    fenced = False
    for line in page.body.splitlines():
        fenced ^= line.startswith("```")
        if fenced:
            continue
        if line.startswith("## ") and _RELEASE_RE.fullmatch(line) is None:
            raise BundleError("P-15", f"changelog.md: the heading {line!r}")
        if _DEFINITION_RE.match(line):
            raise BundleError("P-15", f"changelog.md: the link definition {line!r}")


def _check_frontmatter(found: list[Page]) -> None:
    orders: set[tuple[str, int]] = set()
    descriptions: set[str] = set()
    for page in found:

        def fail(what: str, path: str = page.path) -> NoReturn:
            raise BundleError("P-15", f"{path}: {what}")

        if not 1 <= len(page.title) <= 60:
            fail("the title has 1 to 60 characters")
        if not 50 <= len(page.description) <= 160:
            fail("the description has 50 to 160 characters")
        if any(ord(char) > 0xFFFF for char in page.title + page.description):
            fail("a character above U+FFFF")
        if page.section not in SECTIONS:
            fail(f"the section {page.section!r}")
        if (page.section, page.order) in orders:
            fail("another page of the section has this order")
        if page.description in descriptions:
            fail("another page has this description")
        orders.add((page.section, page.order))
        descriptions.add(page.description)


def _text_of(file: JsonValue, before: str | None) -> tuple[str, str]:
    """The path and content of one entry, once its size, hash and place are right."""
    entry = _closed("P-15", file, ("path", "bytes", "sha256", "content"), "files[]")
    path, content = entry["path"], entry["content"]
    if not isinstance(path, str) or not isinstance(content, str):
        raise BundleError("P-15", "files[]: a path or a content that is no text")
    if not (_PAGE_RE.fullmatch(path) or _ASSET_RE.fullmatch(path)):
        raise BundleError("P-15", f"{path}: the path")
    if before is not None and path <= before:
        raise BundleError("P-15", f"{path}: the files are not sorted")
    data = content.encode()
    if entry["bytes"] != len(data) or entry["sha256"] != hashlib.sha256(data).hexdigest():
        raise BundleError("P-03", f"{path}: the size or the hash")
    if len(data) > MAX_FILE_BYTES:
        raise BundleError("P-15", f"{path}: over {MAX_FILE_BYTES} bytes")
    return path, content


def validate_docs_snapshot(value: JsonValue) -> None:
    """Check a docs snapshot as the site that shows it would (contract 6.1 to 6.6 and 6.8).

    Raises:
        BundleError: the first rule it breaks, with the file.
    """
    keys = ("schema", "package", "version", "tag", "commit", "built_at", "files")
    snapshot = _closed("P-15", value, keys, "")
    package, version, tag, commit = (snapshot[k] for k in ("package", "version", "tag", "commit"))
    checks = {
        "schema": snapshot["schema"] == DOCS_SCHEMA,
        "package": isinstance(package, str) and package in REPOSITORIES,
        "version": isinstance(version, str) and VERSION_RE.fullmatch(version) is not None,
        "tag": tag == f"v{version}",
        "commit": isinstance(commit, str) and COMMIT_RE.fullmatch(commit) is not None,
        "built_at": is_timestamp(snapshot["built_at"]),
        "files": isinstance(snapshot["files"], list) and len(snapshot["files"]) <= MAX_FILES,
    }
    for item, holds in checks.items():
        if not holds:
            raise BundleError("P-15", item)
    assert isinstance(snapshot["files"], list) and isinstance(package, str) and isinstance(tag, str)

    found: list[Page] = []
    assets: set[str] = set()
    before: str | None = None
    for file in snapshot["files"]:
        path, content = _text_of(file, before)
        before = path
        if path.endswith(".json"):
            try:
                json.loads(content)
            except ValueError:
                raise BundleError("P-15", f"{path}: it is not JSON") from None
            assets.add(path)
            continue
        try:
            found.append(split_page(path, content))
        except ValueError as exc:
            raise BundleError("P-15", str(exc)) from None

    _check_frontmatter(found)
    pages = {page.path: page for page in found}
    for path in ("index.md", "changelog.md"):
        if path not in pages:
            raise BundleError("P-02", path)
    for section in ("guides", "concepts", "reference"):
        if not any(page.section == section for page in found):
            raise BundleError("P-02", f"a page in {section}")
    if (pages["index.md"].section, pages["index.md"].order) != ("getting-started", 0):
        raise BundleError("P-15", "index.md: the section or the order")
    _check_changelog(pages["changelog.md"], package)

    parsed = {page.path: parse(page.body) for page in found}
    for path, tokens in parsed.items():
        _check_markdown(path, tokens)
    anchors = {page.path: slugs(page.body) for page in found}
    for path, tokens in parsed.items():
        for target in links_of(tokens):
            _check_link(path, target, anchors, frozenset(assets), REPOSITORIES[package], tag)


# ---------------------------------------------------------------------------
# The envelope (contract 2 and 4)
# ---------------------------------------------------------------------------

ENVELOPE_SCHEMA: Final = "muizz.showcase/1"
PACKAGE: Final = "slowquery-detective"
MAX_ENVELOPE_BYTES: Final = 1_500_000
MAX_TEXT_BYTES: Final = 2_000_000
LAB_LABEL: Final = (
    "Synthetic lab data. Timings are client wall time on a CI runner against a local container, "
    "not production latency."
)
RUN_URL_RE: Final = re.compile(
    rf"https://github\.com/{re.escape(REPOSITORIES[PACKAGE])}/actions/runs/[0-9]+"
)
REQUEST_LABEL: Final = "lab-request-0001"
STATISTIC: Final = "median and p95 of client wall time"
MANDATORY_CASES: Final = (
    "selective_seq_scan",
    "composite",
    "join_key",
    "n_plus_one",
    "function_index",
    "honest_refusal",
)
OPTIONAL_CASE: Final = "in_list_collapse"
_DEC_RE: Final = re.compile(r"-?(0|[1-9][0-9]*)\.[0-9]+")
_REASONS: Final = frozenset(get_args(VerificationReason))


class _Text:
    """Text that matches a pattern, all of it. One line unless the pattern allows more."""

    def __init__(self, pattern: str = r"[^\n\r]+") -> None:
        self.pattern = re.compile(pattern)


class _Map:
    """An object with free keys and values of one shape."""

    def __init__(self, value: object) -> None:
        self.value = value


_TEXT: Final = _Text()
_ANY_TEXT: Final = _Text(r"(?s).*")
_DEC: Final = _Text(_DEC_RE.pattern)
_COUNT: Final = "count"  # a whole number, 0 or more
_OPEN: Final = "open"  # a Postgres plan: checked for {"Plan": {...}} only


def _or_null(shape: object) -> tuple[object, None]:
    return (shape, None)


_VERDICT: Final = {
    "status": _Text("verified|unverified|not_applicable"),
    "reason": _or_null(_ANY_TEXT),  # P-22 checks which
    "est_cost_before": _or_null(_DEC),
    "est_cost_after": _or_null(_DEC),
}
_KIND: Final = _Text("index|rewrite|denormalize|partition")
_RULE_NAME: Final = _Text("[a-z][a-z0-9_]{0,47}")
_SOURCE: Final = _Text("rules|llm")
_CATALOG: Final = {
    "relations": [
        {
            "schema_name": _TEXT,
            "name": _TEXT,
            "reltuples": _DEC,
            "relpages": _COUNT,
            "columns": [{"name": _TEXT, "type": _TEXT, "n_distinct": _or_null(_DEC)}],
            "indexes": [
                {
                    "name": _TEXT,
                    "keys": [_TEXT],
                    "unique": bool,
                    "valid": bool,
                    "partial": bool,
                    "method": _TEXT,
                }
            ],
        }
    ],
    "functions": [
        {"name": _TEXT, "arg_type": _TEXT, "volatility": _Text("immutable|stable|volatile")}
    ],
}
_TIMES: Final = {"median_us": _COUNT, "p95_us": _COUNT}
_CASE: Final = {
    "id": _Text("[a-z0-9_]+"),
    "title": _TEXT,
    "demonstrates": _TEXT,
    "rows": _Map(_COUNT),
    "sql": _ANY_TEXT,
    "parameters": [{"position": _COUNT, "pg_type": _TEXT, "value": _ANY_TEXT, "synthetic": bool}],
    "fingerprint": {
        "id": _Text("[0-9a-f]{16}"),
        "scheme": _COUNT,
        "canonical_sql": _Text(r"(?s).{1,16384}"),
    },
    "plan_before": _or_null(_OPEN),
    "catalog_facts": _CATALOG,
    "rule_findings": [
        {
            "kind": _KIND,
            "rule_name": _RULE_NAME,
            "source": _SOURCE,
            "rationale": _ANY_TEXT,
            "confidence": _DEC,
            "index": _or_null(
                {
                    "schema_name": _TEXT,
                    "table": _TEXT,
                    "keys": [{"column": _TEXT, "function": _or_null(_TEXT), "descending": bool}],
                }
            ),
        }
    ],
    "findings": [
        {
            "rule_name": _RULE_NAME,
            "source": _SOURCE,
            "kind": _KIND,
            "origin": _Text("plan|traffic"),
            "sql": _or_null(_ANY_TEXT),
            "rationale": _ANY_TEXT,
            "confidence": _DEC,
            "verification": _VERDICT,
            "first_seen": _TEXT,
            "last_confirmed_at": _TEXT,
        }
    ],
    "hypopg": _or_null(
        {
            "finding_index": _COUNT,
            "version": _TEXT,
            "est_cost_before": _DEC,
            "est_cost_after": _DEC,
            "used_index": bool,
        }
    ),
    "ddl_executed": bool,
    "plan_after_create_index": _or_null(_OPEN),
    "est_cost_after_real_index": _or_null(_DEC),
    "timings": _or_null(
        {
            "method": {"runs": _COUNT, "warmup": _COUNT, "statistic": _TEXT, "client": _TEXT},
            "before_us": _TIMES,
            "after_us": _or_null(_TIMES),
        }
    ),
    "request": _or_null({"request_label": _TEXT, "calls": _COUNT}),
}


def _first(places: Iterable[str | None]) -> str | None:
    return next((place for place in places if place), None)


def _misfit(value: Any, shape: object, where: str) -> str | None:
    """Where ``value`` first differs from ``shape``: a key too many or missing, or a wrong type."""
    if isinstance(shape, tuple):
        return None if value is None else _misfit(value, shape[0], where)
    if isinstance(shape, _Text):
        fits = isinstance(value, str) and shape.pattern.fullmatch(value) is not None
        return None if fits else where
    if shape is bool:
        return None if isinstance(value, bool) else where
    if shape is _COUNT:
        whole = isinstance(value, int) and not isinstance(value, bool) and value >= 0
        return None if whole else where
    if shape is _OPEN:
        plan = (
            isinstance(value, dict) and set(value) == {"Plan"} and isinstance(value["Plan"], dict)
        )
        return None if plan else where
    if isinstance(shape, list):
        if not isinstance(value, list):
            return where
        return _first(_misfit(item, shape[0], f"{where}[{k}]") for k, item in enumerate(value))
    if not isinstance(value, dict):
        return where
    prefix = f"{where}." if where else ""
    if isinstance(shape, _Map):
        return _first(_misfit(item, shape.value, prefix + key) for key, item in value.items())
    assert isinstance(shape, dict)
    if differing := sorted(value.keys() ^ shape.keys()):
        return prefix + str(differing[0])
    return _first(_misfit(value[key], item, prefix + key) for key, item in shape.items())


_TOP: Final = {
    "schema": _Text(re.escape(ENVELOPE_SCHEMA)),
    "package": _Text(PACKAGE),
    "version": _ANY_TEXT,
    "tag": _ANY_TEXT,
    "repository": _Text(re.escape(REPOSITORIES[PACKAGE])),
    "commit": _Text(COMMIT_RE.pattern),
    "ci_run_url": _Text(RUN_URL_RE.pattern),
    "built_at": _ANY_TEXT,
    "tools": {"python": _TEXT, "uv": _TEXT},
    "engines": {
        "postgres": _TEXT,
        "hypopg": _or_null(_TEXT),
        "sqlglot": _TEXT,
        "pydantic": _TEXT,
        "sqlalchemy": _TEXT,
        "asyncpg": _TEXT,
        "fastapi": _TEXT,
    },
    "engine_settings": {
        "random_page_cost": _TEXT,
        "effective_cache_size": _TEXT,
        "work_mem": _TEXT,
        "max_parallel_workers_per_gather": _TEXT,
        "jit": _TEXT,
    },
    "machine": {
        "label": _TEXT,
        "os": _TEXT,
        "cpu_model": _TEXT,
        "runner_image": _TEXT,
        "cores": _COUNT,
        "memory_mb": _COUNT,
    },
}
_FILE: Final = {
    "path": _TEXT,
    "bytes": _COUNT,
    "sha256": _Text("[0-9a-f]{64}"),
    "media_type": _Text("application/zip"),
}


class _CaseChecks:
    """Contract 4.4, 4.5 and 9.2.1 for one case whose shape is right."""

    def __init__(self, case: dict[str, Any], asyncpg: str, built_at: str) -> None:
        self.case = case
        self.asyncpg = asyncpg
        self.built_at = built_at
        self.findings: list[dict[str, Any]] = case["findings"]
        self.rules: list[dict[str, Any]] = case["rule_findings"]
        self.verified = [
            k for k, f in enumerate(self.findings) if f["verification"]["status"] == "verified"
        ]

    def fail(self, rule: str, what: str, case_id: str = "P-28") -> NoReturn:
        prefix = f"{rule}: " if rule else ""
        raise BundleError(case_id, f"{prefix}{self.case['id']}: {what}")

    def run(self) -> None:
        self._own_rules()
        self._verdicts()
        self._request()
        self._hypopg()
        self._after_the_index()
        self._demonstrates()
        self._origins()

    def _own_rules(self) -> None:
        """28b, 28h and 28i: fixed texts, positions and times."""
        for k, parameter in enumerate(self.case["parameters"]):
            if parameter["position"] != k + 1 or not parameter["synthetic"]:
                self.fail("28h", f"parameters[{k}]")
        for k, rule in enumerate(self.rules):
            if (rule["kind"] == "index") != (rule["index"] is not None):
                self.fail("28h", f"rule_findings[{k}].index")
        if self.case["fingerprint"]["scheme"] != FINGERPRINT_SCHEME:
            self.fail("28h", "fingerprint.scheme")
        for k, finding in enumerate(self.findings):
            if (finding["kind"] == "index") != (finding["sql"] is not None):
                self.fail("28h", f"findings[{k}].sql")
            if {finding["first_seen"], finding["last_confirmed_at"]} != {self.built_at}:
                self.fail("28i", f"findings[{k}] is not of built_at")
        if self.case["plan_before"] is None and self.case["id"] != "n_plus_one":
            self.fail("28h", "plan_before")
        if (timings := self.case["timings"]) is not None:
            method = timings["method"]
            if method["statistic"] != STATISTIC or method["client"] != f"asyncpg {self.asyncpg}":
                self.fail("28b", "timings.method")
            if method["runs"] < 30:
                self.fail("28h", "timings.method.runs")

    def _origins(self) -> None:
        """28h: a verdict is about something that a rule said (contract 4.3)."""
        given = {(rule["rule_name"], rule["kind"]) for rule in self.rules}
        for k, finding in enumerate(self.findings):
            if (finding["rule_name"], finding["kind"]) not in given:
                self.fail("28h", f"findings[{k}].rule_name has no rule finding")

    def _verdicts(self) -> None:
        """28d, P-10 and P-22: what each verdict may carry."""
        for k, finding in enumerate(self.findings):
            verdict = finding["verification"]
            costs = [verdict["est_cost_before"], verdict["est_cost_after"]]
            if (verdict["status"] == "not_applicable") != (finding["kind"] != "index"):
                self.fail("28d", f"findings[{k}].verification.status")
            if verdict["status"] == "unverified":
                if verdict["reason"] not in _REASONS:
                    self.fail("", f"findings[{k}].verification.reason", "P-22")
            elif verdict["reason"] is not None:
                self.fail("28d", f"findings[{k}].verification.reason")
            if verdict["status"] == "not_applicable" and costs != [None, None]:
                self.fail("28d", f"findings[{k}] has costs")
            if verdict["status"] == "verified" and None in costs:
                self.fail("", f"findings[{k}] is verified without costs", "P-10")
        if len(self.verified) > 1:
            self.fail("28d", "two verified findings")

    def _request(self) -> None:
        """28c, and 28b for the label."""
        request = self.case["request"]
        if self.case["id"] != "n_plus_one":
            if request is not None:
                self.fail("28c", "request")
            return
        empty = ("plan_before", "hypopg", "plan_after_create_index", "timings")
        for key in empty:
            if self.case[key] is not None:
                self.fail("28c", key)
        if request is None or request["calls"] != 25:
            self.fail("28c", "request.calls")
        if request["request_label"] != REQUEST_LABEL:
            self.fail("28b", "request.request_label")
        if self.case["ddl_executed"] or any(self.case["catalog_facts"].values()):
            self.fail("28c", "ddl_executed or catalog_facts")
        if [rule["rule_name"] for rule in self.rules] != ["n_plus_one"]:
            self.fail("28c", "rule_findings")

    def _hypopg(self) -> None:
        """28e and P-10: the check that the finding reports is the one recorded."""
        hypopg = self.case["hypopg"]
        with_costs = [
            k
            for k, finding in enumerate(self.findings)
            if finding["kind"] == "index" and finding["verification"]["est_cost_after"] is not None
        ]
        if (hypopg is None) != (not with_costs):
            self.fail("28e", "hypopg")
        if hypopg is None:
            return
        if hypopg["finding_index"] != (self.verified or with_costs)[0]:
            self.fail("28e", "hypopg.finding_index")
        verdict = self.findings[hypopg["finding_index"]]["verification"]
        for key in ("est_cost_before", "est_cost_after"):
            if hypopg[key] != verdict[key]:
                self.fail("28e", f"hypopg.{key}")
        lower = Decimal(hypopg["est_cost_after"]) < Decimal(hypopg["est_cost_before"])
        if self.verified and not (hypopg["used_index"] and lower):
            self.fail("", "a verified index that the planner did not use, or not for less", "P-10")

    def _after_the_index(self) -> None:
        """28f and P-11: a verified index was built, and only a verified one."""
        after = {
            "plan_after_create_index": self.case["plan_after_create_index"],
            "est_cost_after_real_index": self.case["est_cost_after_real_index"],
        }
        timings = self.case["timings"]
        if (timings is not None) != any(f["kind"] == "index" for f in self.findings):
            self.fail("28f", "timings")
        if timings is not None:
            after["timings.after_us"] = timings["after_us"]
        if self.verified and not self.case["ddl_executed"]:
            self.fail("", "the verified index was not built", "P-11")
        if self.case["ddl_executed"] and not self.verified:
            self.fail("28f", "ddl_executed")
        for key, value in after.items():
            if (value is not None) != bool(self.verified):
                self.fail("28f", key)

    # -- 28g: what each mandatory case must show ---------------------------------

    def _candidate(self, rule: str | None, table: str) -> list[tuple[str, str | None, bool]]:
        for found in self.rules:
            index = found["index"]
            if index is not None and index["table"] == table and rule in (None, found["rule_name"]):
                return [(k["column"], k["function"], k["descending"]) for k in index["keys"]]
        return []

    def _verdict_of(self, rule: str) -> dict[str, Any]:
        for finding in self.findings:
            if finding["rule_name"] == rule:
                verdict: dict[str, Any] = finding["verification"]
                return verdict
        self.fail("28g", f"no finding of {rule}")

    def _need(self, holds: bool, what: str) -> None:
        if not holds:
            self.fail("28g", what)

    def _demonstrates(self) -> None:
        check = getattr(self, f"_shows_{self.case['id']}", None)
        if check is not None:
            check()

    def _shows_selective_seq_scan(self) -> None:
        self._need(
            self._candidate("selective_seq_scan", "customers") == [("email", None, False)],
            "the candidate",
        )
        self._need(bool(self.verified), "it is not verified")
        plan = self.case["plan_before"]["Plan"]
        self._need(self.case["rows"].get("lab.customers") == 50_000, "rows")
        self._need((plan.get("Node Type"), plan.get("Plan Rows")) == ("Seq Scan", 1), "plan_before")
        after = self.case["plan_after_create_index"]["Plan"]
        self._need(after.get("Node Type") == "Index Scan", "plan_after_create_index")
        timings = self.case["timings"]
        self._need(
            timings["after_us"]["median_us"] < timings["before_us"]["median_us"], "the medians"
        )

    def _shows_composite(self) -> None:
        keys = [("customer_id", None, False), ("status", None, False), ("created_at", None, True)]
        self._need(self._candidate(None, "orders") == keys, "the candidate")
        self._need(sum(rule["index"] is not None for rule in self.rules) == 1, "one candidate")
        self._need(bool(self.verified), "it is not verified")

    def _shows_join_key(self) -> None:
        self._need(
            self._candidate("join_key_index", "orders") == [("customer_id", None, False)],
            "the join key",
        )
        self._need(self._verdict_of("join_key_index")["status"] == "verified", "it is not verified")
        country = self._verdict_of("selective_seq_scan")
        self._need(
            (country["status"], country["reason"]) == ("unverified", "low_selectivity"),
            "the country index",
        )

    def _shows_function_index(self) -> None:
        self._need(
            self._candidate("function_in_where", "customers") == [("email", "lower", False)],
            "the candidate",
        )
        self._need(
            self._verdict_of("function_in_where")["status"] == "verified", "it is not verified"
        )

    def _shows_in_list_collapse(self) -> None:
        self._need(not self.rules and not self.findings, "it has a finding")

    def _shows_honest_refusal(self) -> None:
        self._need(not self.verified, "an index is verified")
        self._need(
            self._candidate("selective_seq_scan", "orders") == [("status", None, False)],
            "the candidate",
        )
        verdict = self._verdict_of("selective_seq_scan")
        self._need(
            (verdict["status"], verdict["reason"]) == ("unverified", "low_selectivity"),
            "the verdict",
        )
        self._need(
            None not in (verdict["est_cost_before"], verdict["est_cost_after"]), "both costs"
        )


def _check_cases(cases: list[Any], asyncpg: str, built_at: str) -> None:
    names = [str(case.get("id")) if isinstance(case, dict) else "" for case in cases]
    for mandatory in MANDATORY_CASES:
        if mandatory not in names:
            raise BundleError("P-02", mandatory)
    for case, name in zip(cases, names, strict=True):
        if (where := _misfit(case, _CASE, "")) is not None:
            raise BundleError("P-28", f"28h: {name}: {where}")
    if names not in ([*MANDATORY_CASES], [*MANDATORY_CASES, OPTIONAL_CASE]):
        raise BundleError("P-28", "28a: the mandatory cases in order, then the optional one")
    for case in cases:
        _CaseChecks(case, asyncpg, built_at).run()


def _unsorted(value: JsonValue, where: str) -> str | None:
    """The first object whose keys are not in code point order (contract rule 7)."""
    if isinstance(value, dict):
        if list(value) != sorted(value):
            return where or "the top level"
        return _first(_unsorted(item, f"{where}.{key}") for key, item in value.items())
    if isinstance(value, list):
        return _first(_unsorted(item, f"{where}[{k}]") for k, item in enumerate(value))
    return None


def validate_envelope(value: JsonValue) -> None:
    """Check a slowquery bundle against the contract, before anything is uploaded.

    Raises:
        BundleError: the first rule it breaks: the producer case, and the case and field at fault.
    """
    keys = (*_TOP, "files", "payload")
    envelope: dict[str, Any] = _closed("P-35", value, keys, "")
    version, tag = envelope["version"], envelope["tag"]
    if (where := _misfit({key: envelope[key] for key in _TOP}, _TOP, "")) is not None:
        raise BundleError("P-35", where)
    if VERSION_RE.fullmatch(version) is None:
        raise BundleError("P-09", "version")
    if tag != f"v{version}":
        raise BundleError("P-09", "tag")
    if not is_timestamp(envelope["built_at"]):
        raise BundleError("P-06", "built_at")
    if (where := _misfit(envelope["files"], [_FILE], "files")) is not None:
        raise BundleError("P-36", where)
    wheel = f"slowquery_detective-{version}-py3-none-any.whl"
    if len(envelope["files"]) != 1:
        raise BundleError("P-36", "files: one wheel and nothing else")
    if envelope["files"][0]["path"] != wheel:
        raise BundleError("P-36", "files[0].path")

    payload = _closed(
        "P-35", envelope["payload"], ("kind", "library_version", "lab_label", "cases"), "payload"
    )
    if payload["kind"] != "slowquery":
        raise BundleError("P-35", "payload.kind")
    if payload["library_version"] != version:
        raise BundleError("P-35", "payload.library_version")
    if payload["lab_label"] != LAB_LABEL:
        raise BundleError("P-28", "28b: payload.lab_label")
    if not isinstance(payload["cases"], list):
        raise BundleError("P-35", "payload.cases")
    _check_cases(payload["cases"], envelope["engines"]["asyncpg"], envelope["built_at"])
    if (place := _unsorted(value, "")) is not None:
        raise BundleError("P-23", f"{place}: the keys are not sorted")


def check_files(envelope: Mapping[str, Any], files: Mapping[str, bytes]) -> None:
    """P-03: ``files`` are the assets the envelope lists, byte for byte."""
    listed = {entry["path"]: entry for entry in envelope["files"]}
    for path in sorted(listed.keys() ^ files.keys()):
        raise BundleError("P-03", path)
    for path, data in files.items():
        entry = listed[path]
        if (entry["bytes"], entry["sha256"]) != (len(data), hashlib.sha256(data).hexdigest()):
            raise BundleError("P-03", path)


def check_sizes(envelope: bytes, docs: bytes) -> None:
    """P-08: the ceilings of the text that the site loads."""
    if len(envelope) > MAX_ENVELOPE_BYTES:
        raise BundleError("P-08", f"the envelope has {len(envelope)} bytes")
    if len(envelope) + len(docs) > MAX_TEXT_BYTES:
        raise BundleError("P-08", f"envelope and docs have {len(envelope) + len(docs)} bytes")


def check_parity(envelope: Mapping[str, Any], pins: Mapping[str, Any]) -> None:
    """P-24: the engines that decide a result are the ones a browser will load."""
    for engine, version in pins["engines"].items():
        if envelope["engines"][engine] != version:
            raise BundleError("P-24", f"{engine} {envelope['engines'][engine]}, pinned {version}")


# ---------------------------------------------------------------------------
# The scan (contract 9.3)
# ---------------------------------------------------------------------------

CANARY_VARIABLE: Final = "SHOWCASE_CANARY"
_PATTERNS: Final = {
    # The contract's scheme has no length. Without one, each letter of a long word is tried to its end.
    "S-1": re.compile(r"[a-z][a-z0-9+.-]{0,63}://(?!user:pass(?:word)?@)[^\s/:@]+:[^\s/@]+@"),
    "S-3": re.compile(r"Bearer [A-Za-z0-9._~+/-]{20,}"),
    "S-4": re.compile(r"-----BEGIN [A-Z ]*PRIVATE KEY-----"),
    "S-5": re.compile(r"/home/|/Users/|/runner/|C:\\"),
}
_PLACES: Final = ("HOME", "RUNNER_TEMP", "GITHUB_WORKSPACE")
_SECRET_NAME_RE: Final = re.compile(
    r"token|secret|key|pass|pwd|credential|dsn|database_url|auth|cookie|session", re.IGNORECASE
)


# A URL's credentials inside one word: no user name, or a password that is not encoded.
_CREDENTIALS_RE: Final = re.compile(
    r"[a-z][a-z0-9+.-]{0,63}://(?!user:pass(?:word)?@)[^\s/:@]*:[^\s@]+@"
)
_DOTTED_RE: Final = re.compile(r"[A-Za-z0-9_.-]+")


def _has_credentials(text: str) -> bool:
    """S-1, wider than the contract. A word is read up to its last @, so no search runs past it."""
    words = (word[: word.rfind("@") + 1] for word in text.split() if "@" in word)
    return any(_CREDENTIALS_RE.search(word) for word in words)


def _has_jwt(text: str) -> bool:
    """S-2: ``eyJ`` and 10 more characters, a dot, 10 characters, a dot. One pass over the text."""
    for word in _DOTTED_RE.findall(text):
        parts = word.split(".")
        for head, body in pairwise(parts[:-1]):
            start = head.find("eyJ")
            if start >= 0 and len(head) - start - 3 >= 10 and len(body) >= 10:
                return True
    return False


def _strings_of(value: Any) -> Iterator[str]:
    """Every key and string of a JSON value, as a reader sees them."""
    if isinstance(value, str):
        yield value
    elif isinstance(value, dict):
        for key, item in value.items():
            yield key
            yield from _strings_of(item)
    elif isinstance(value, list):
        for item in value:
            yield from _strings_of(item)


def _read(text: str) -> list[str]:
    try:
        return list(_strings_of(json.loads(text)))
    except ValueError:
        return [text]  # not JSON: the text is what a reader sees


def scan(text: str, env: Mapping[str, str]) -> None:
    """P-14: look for secrets, machine paths and the canary in what is about to be published.

    The contract's patterns run over the file's text. Everything runs over each string in it too,
    since JSON writes a quote, a backslash or a line end in another way than the secret has it.

    Raises:
        BundleError: with the number of the pattern, never with what matched.
    """
    canary = env.get(CANARY_VARIABLE, "").strip()
    if not canary:
        raise BundleError("P-14", f"{CANARY_VARIABLE} is not set")
    strings = _read(text)
    parts = [text, *strings]

    def holds(value: str) -> bool:
        return any(value in part for part in parts)

    for name, pattern in _PATTERNS.items():
        if any(pattern.search(part) for part in parts):
            raise BundleError("P-14", name)
    if any(map(_has_credentials, strings)):
        raise BundleError("P-14", "S-1")
    if any(map(_has_jwt, parts)):
        raise BundleError("P-14", "S-2")
    places = [env.get(name, "").strip() for name in _PLACES] + [str(Path.cwd())]
    if any(len(place) > 1 and holds(place) for place in places):
        raise BundleError("P-14", "S-5")
    if holds(canary):
        raise BundleError("P-14", "S-7")
    for name, value in env.items():
        secret = value.strip()
        if _SECRET_NAME_RE.search(name) and len(secret) >= 8 and holds(secret):
            raise BundleError("P-14", "S-6")
