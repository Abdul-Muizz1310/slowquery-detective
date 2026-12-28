"""How this repo reads its own docs pages: frontmatter, fences, links, headings and slugs.

One parser for the generator, the snapshot and the tests: CommonMark with GitHub's
tables, task lists, alerts, footnotes and autolinks. A development tool, not in the wheel.
"""

from __future__ import annotations

import re
from collections.abc import Iterator
from dataclasses import dataclass
from itertools import pairwise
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


def split_page(name: str, text: str) -> Page:
    """Split a page into its six frontmatter lines and its body.

    Raises:
        ValueError: the page does not start with exactly those six lines.
    """
    match = _FRONTMATTER_RE.match(text)
    if match is None:
        raise ValueError(f"{name}: the frontmatter is not the six expected lines")
    title, description, section, order = match.groups()
    return Page(
        name, _unquoted(title), _unquoted(description), section, int(order), text[match.end() :]
    )


def read_page(root: Path, path: Path) -> Page:
    return split_page(path.relative_to(root).as_posix(), path.read_text(encoding="utf-8"))


def pages(root: Path) -> list[Page]:
    return [read_page(root, path) for path in sorted(root.rglob("*.md"))]


def parse(body: str) -> list[Token]:
    # HTML and every kind of link are on so that they can be found: the site allows few of them.
    reader = MarkdownIt("gfm-like2", {"html": True}).use(footnote_plugin, inline=False)
    reader.validateLink = lambda url: True  # type: ignore[method-assign]
    return reader.parse(body)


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
    yield from links_of(parse(body))


def links_of(tokens: list[Token]) -> Iterator[str]:
    for token in tokens:
        for child in token.children or ():
            if child.type == "link_open":
                yield str(child.attrs["href"])


# ---------------------------------------------------------------------------
# Headings
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class Heading:
    level: int
    text: str
    plain: bool  # False when it holds a link, a footnote, an image or HTML


def headings(tokens: list[Token]) -> Iterator[Heading]:
    for token, inline in pairwise(tokens):
        if token.type != "heading_open":
            continue
        children = inline.children or []
        yield Heading(
            level=int(token.tag[1:]),
            text="".join(c.content for c in children if c.type in ("text", "code_inline")),
            plain=not any(
                c.type in ("link_open", "footnote_ref", "image", "html_inline") for c in children
            ),
        )


def slug_base(text: str) -> str:
    """The anchor of a heading before repeats are counted, as github-slugger makes it."""
    return re.sub(r"[^a-z0-9 _-]", "", text.lower()).replace(" ", "-")


def slugs(body: str) -> list[str]:
    """The anchor of each heading of a page, in order."""
    seen: dict[str, int] = {}
    found = []
    for heading in headings(parse(body)):
        base = slug = slug_base(heading.text)
        while slug in seen:
            seen[base] += 1
            slug = f"{base}-{seen[base]}"
        seen[slug] = 0
        found.append(slug)
    return found
