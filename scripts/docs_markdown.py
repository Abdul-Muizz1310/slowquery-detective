"""How this repo reads its own docs pages: frontmatter, fences, links, headings and slugs.

One parser for the generator, the snapshot and the tests: CommonMark with GitHub's
tables, task lists, alerts, footnotes and autolinks. A development tool, not in the wheel.
"""

from __future__ import annotations

import re
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Final

from markdown_it import MarkdownIt
from markdown_it.token import Token
from mdit_py_plugins.footnote import footnote_plugin

SECTIONS: Final = ("getting-started", "guides", "concepts", "reference", "changelog")
_FRONTMATTER_RE: Final = re.compile(
    r'---\ntitle: "((?:[^"\\\n]|\\["\\])*)"\ndescription: "((?:[^"\\\n]|\\["\\])*)"\n'
    r"section: ([a-z-]+)\norder: (0|[1-9][0-9]*)\n---\n"
)
_INFO_RE: Final = re.compile(r'([a-z0-9+-]+)((?: (?:illustrative|tab="[A-Za-z0-9._-]{1,20}"))*)')


@dataclass(frozen=True, slots=True)
class Page:
    """One page: its frontmatter and the Markdown below it."""

    path: str  # relative to docs/site, with forward slashes
    title: str
    description: str
    section: str
    order: int
    body: str


@dataclass(frozen=True, slots=True)
class Fence:
    """One fenced block. ``line`` counts from 1 in the page's body."""

    language: str
    illustrative: bool
    code: str
    line: int


def _unquoted(text: str) -> str:
    return re.sub(r'\\(["\\])', r"\1", text)


def read_page(root: Path, path: Path) -> Page:
    """Split a page into its six frontmatter lines and its body.

    Raises:
        ValueError: the page does not start with exactly those six lines.
    """
    text = path.read_text(encoding="utf-8")
    name = path.relative_to(root).as_posix()
    match = _FRONTMATTER_RE.match(text)
    if match is None:
        raise ValueError(f"{name}: the frontmatter is not the six expected lines")
    title, description, section, order = match.groups()
    return Page(
        name, _unquoted(title), _unquoted(description), section, int(order), text[match.end() :]
    )


def pages(root: Path) -> list[Page]:
    return [read_page(root, path) for path in sorted(root.rglob("*.md"))]


def parse(body: str) -> list[Token]:
    # HTML is on so that it can be found: the site allows none.
    return MarkdownIt("gfm-like2", {"html": True}).use(footnote_plugin, inline=False).parse(body)


def fences(body: str) -> Iterator[Fence]:
    for token in parse(body):
        if token.type != "fence":
            continue
        match = _INFO_RE.fullmatch(token.info)
        line = token.map[0] + 1 if token.map else 0
        if match is None:
            raise ValueError(f"line {line}: the fence's info string {token.info!r} is not allowed")
        yield Fence(match[1], "illustrative" in match[2].split(), token.content, line)


def prose(body: str) -> Iterator[str]:
    """The words a reader sees, without code spans and fences."""
    for token in parse(body):
        for child in token.children or ():
            if child.type == "text":
                yield child.content


def links(body: str) -> Iterator[str]:
    """Every link target, autolinks and reference-style links included."""
    for token in parse(body):
        for child in token.children or ():
            if child.type == "link_open":
                yield str(child.attrs["href"])
