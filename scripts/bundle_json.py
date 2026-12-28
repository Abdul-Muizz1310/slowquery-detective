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
from collections.abc import Iterator, Mapping
from datetime import datetime
from pathlib import Path
from typing import Final, NoReturn
from urllib.parse import unquote, urlsplit

from docs_markdown import SECTIONS, Page, headings, links_of, parse, slug_base, slugs, split_page
from markdown_it.token import Token
from pydantic import JsonValue

from slowquery_detective.core.bundle import canonical_json, refuse_floats

__all__ = [
    "BundleError",
    "load_strict",
    "validate_docs_snapshot",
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
