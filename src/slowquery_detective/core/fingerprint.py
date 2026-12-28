"""Fingerprint scheme 2: one id per statement shape (spec 08, sections 6.1, 6.3 and 6.4).

The tokenizer in :mod:`slowquery_detective.core.sqltext` removes every literal
first, so sqlglot only ever sees literal-free text. A statement then takes one
of three paths:

- ``keyword``: a utility statement. Its normalized text is the canonical text.
- ``cheap``: a statement that is cut, long, or that sqlglot cannot read. Its
  normalized text is the canonical text.
- ``ast``: everything else. sqlglot parses the text once and renders it.

The id hashes the canonical text. A change to any id needs a new
:data:`FINGERPRINT_SCHEME`.

Internal: not part of the public API.
"""

from __future__ import annotations

import hashlib
import logging
import re
import threading
from collections import OrderedDict
from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from typing import Any, ClassVar, Final, Literal

import sqlglot
from sqlglot import exp
from sqlglot.dialects.postgres import Postgres
from sqlglot.generators.postgres import PostgresGenerator
from sqlglot.parsers.postgres import PostgresParser

from slowquery_detective.core.query import ParsedQuery, parsed_query
from slowquery_detective.core.sqltext import (
    TRUNCATED_SUFFIX,
    Normalized,
    StatementKind,
    normalize,
    statement_kind,
)

__all__: list[str] = []

FINGERPRINT_SCHEME: Final[int] = 2
FingerprintPath = Literal["ast", "cheap", "keyword"]

MAX_AST_CHARS: Final = 8_192  # a longer normalized text is not parsed
MAX_TYPE_DEPTH: Final = 6  # Postgres's MAXDIM; see _type_depth()
MAX_CANONICAL_CHARS: Final = 16_384  # a longer canonical text is stored cut
MAX_KEY_CHARS: Final = 4_096  # a longer cache key is a digest
_HASH_PREFIX: Final = b"slowquery-fingerprint/2\n"


@dataclass(frozen=True, slots=True)
class Fingerprint:
    """The identity of a statement shape."""

    id: str  # 16 lowercase hex characters
    canonical_sql: str  # literal-free, at most MAX_CANONICAL_CHARS
    kind: StatementKind
    path: FingerprintPath
    query: ParsedQuery | None  # set only when path is "ast" and kind is "select"
    truncated: bool  # the statement or its canonical text was cut


def is_explainable(fp: Fingerprint) -> bool:
    """True for a read that EXPLAIN may see: a parsed ``select`` that takes no row lock (spec 6.3)."""
    return (
        fp.path == "ast" and fp.kind == "select" and fp.query is not None and not fp.query.locking
    )


# --------------------------------------------------------------------------
# Quiet parsing (spec 7.1). sqlglot logs the text it cannot read. A filter on
# the ``sqlglot`` logger drops records emitted while the library itself parses;
# the host's own sqlglot calls run with the flag unset and log as before.
# --------------------------------------------------------------------------

_QUIET: ContextVar[bool] = ContextVar("slowquery_quiet_parse", default=False)
_FILTER_LOCK = threading.Lock()


class _QuietFilter(logging.Filter):
    def filter(self, record: logging.LogRecord) -> bool:
        return not _QUIET.get()


def _ensure_quiet_filter() -> None:
    logger = sqlglot.logger  # the one logger every sqlglot module logs to
    if any(isinstance(f, _QuietFilter) for f in logger.filters):
        return
    with _FILTER_LOCK:
        if not any(isinstance(f, _QuietFilter) for f in logger.filters):
            logger.addFilter(_QuietFilter())


@contextmanager
def quiet_parse() -> Iterator[None]:
    """Run a library call into sqlglot without its log records (spec 08, 7.1)."""
    _ensure_quiet_filter()
    token = _QUIET.set(True)
    try:
        yield
    finally:
        _QUIET.reset(token)


# --------------------------------------------------------------------------
# Caches (spec 6.1, steps 2 and 4, and 13.1)
# --------------------------------------------------------------------------

CacheKey = str | bytes


def cache_key(text: str) -> CacheKey:
    """The text itself, or its SHA-256 digest when it is long."""
    if len(text) <= MAX_KEY_CHARS:
        return text
    return hashlib.sha256(text.encode("utf-8", "surrogatepass")).digest()


class FingerprintCache:
    """A thread-safe LRU map, bounded by entries and, optionally, by bytes of canonical text."""

    def __init__(self, *, max_entries: int, max_bytes: int | None) -> None:
        self.max_entries: Final = max_entries
        self.max_bytes: Final = max_bytes
        self._entries: OrderedDict[CacheKey, tuple[Fingerprint, int]] = OrderedDict()
        self._total = 0
        self._lock = threading.Lock()

    def __len__(self) -> int:
        return len(self._entries)

    @property
    def total_bytes(self) -> int:
        """UTF-8 bytes of canonical text held."""
        return self._total

    def get(self, key: CacheKey) -> Fingerprint | None:
        with self._lock:
            found = self._entries.get(key)
            if found is None:
                return None
            self._entries.move_to_end(key)
            return found[0]

    def put(self, key: CacheKey, fp: Fingerprint) -> None:
        size = len(fp.canonical_sql.encode("utf-8"))
        with self._lock:
            replaced = self._entries.pop(key, None)
            if replaced is not None:
                self._total -= replaced[1]
            self._entries[key] = (fp, size)
            self._total += size
            while len(self._entries) > self.max_entries or (
                self.max_bytes is not None and self._total > self.max_bytes
            ):
                _, (_, evicted) = self._entries.popitem(last=False)
                self._total -= evicted

    def clear(self) -> None:
        with self._lock:
            self._entries.clear()
            self._total = 0


FRONT_CACHE: Final = FingerprintCache(max_entries=1_024, max_bytes=None)  # by raw statement
NORMALIZED_CACHE: Final = FingerprintCache(max_entries=2_048, max_bytes=8 * 1_024 * 1_024)


def clear_caches() -> None:
    """Forget every fingerprint, so the next call does the full work."""
    FRONT_CACHE.clear()
    NORMALIZED_CACHE.clear()


# --------------------------------------------------------------------------
# The AST path
# --------------------------------------------------------------------------


_OWN_SYNTAX: Final = frozenset(
    {
        "CAST", "EXTRACT", "JSON_OBJECT", "JSON_OBJECTAGG", "JSON_TABLE", "JSON_VALUE", "NORMALIZE",
        "OVERLAY", "POSITION", "SUBSTRING", "TRIM", "XMLELEMENT", "XMLTABLE",
    }
)  # fmt: skip


class VerbatimCalls(Postgres):
    """The postgres dialect with every function call read as written.

    sqlglot maps calls it knows to nodes shared between dialects and renders
    those: ``sha512(a)`` would become ``sha256(a)``, and ``date_add`` would gain
    text of its own. The calls Postgres gives a syntax of their own, such as
    ``extract(year from x)``, keep their parsers. The generator keeps the arguments
    of ``string_agg(DISTINCT a, b)`` as they are.
    """

    class Parser(PostgresParser):
        FUNCTIONS: ClassVar[dict[str, Any]] = {}
        FUNCTION_PARSERS: ClassVar[dict[str, Any]] = {
            name: parser
            for name, parser in PostgresParser.FUNCTION_PARSERS.items()
            if name in _OWN_SYNTAX
        }

    class Generator(PostgresGenerator):
        MULTI_ARG_DISTINCT = True


# The last word of each keyword sqlglot reads as a type, such as ``varchar`` and ``array``.
_TYPE_WORDS: Final = frozenset(
    keyword.lower().split()[-1]
    for keyword, token in Postgres.Tokenizer.KEYWORDS.items()
    if token in PostgresParser.TYPE_TOKENS
)
_BRACKET_RE = re.compile(r'"(?:[^"]|"")*"|[()\[\]]')
_LAST_WORD_RE = re.compile(r"[a-z0-9_]+\Z")
_LITERAL_NODES: Final = (
    exp.Literal,
    exp.RawString,
    exp.ByteString,
    exp.HexString,
    exp.BitString,
    exp.UnicodeString,
    exp.National,
)
_WRITES: Final[dict[type[exp.Expression], StatementKind]] = {
    exp.Insert: "insert",
    exp.Update: "update",
    exp.Delete: "delete",
    exp.Merge: "merge",
}
_ASCII_LOWER: Final = str.maketrans("ABCDEFGHIJKLMNOPQRSTUVWXYZ", "abcdefghijklmnopqrstuvwxyz", "'")
_QUOTED_OR_NOT_RE = re.compile(r'"(?:[^"]|"")*"|[^"]+')


def _is_value(node: object) -> bool:
    """True for a placeholder or a literal, with or without a cast."""
    if isinstance(node, exp.Cast):
        node = node.this
    return isinstance(node, (exp.Placeholder, *_LITERAL_NODES))


def replace_literals(tree: exp.Expression) -> exp.Expression:
    """Replace each literal with a placeholder and collapse ``IN`` lists of values, in one pass.

    The normalized text holds no literal, so this is a second guard. Literals in
    a type modifier stay: ``numeric(10, 2)`` is structure. A collapsed list keeps
    its first element, with that element's cast.
    """

    def visit(node: exp.Expression) -> exp.Expression:
        if isinstance(node, _LITERAL_NODES):
            return node if node.find_ancestor(exp.DataType) else exp.Placeholder(jdbc=True)
        if isinstance(node, exp.In):
            items = node.expressions
            if len(items) > 1 and all(map(_is_value, items)):
                node.set("expressions", items[:1])
        return node

    return tree.transform(visit, copy=False)


def _lowercase(text: str) -> str:
    """Lowercase ASCII letters outside double-quoted identifiers, and drop single quotes there.

    The text sqlglot read held no string, so a single quote it writes is its own:
    it renders ``interval ?`` as ``INTERVAL '?'``.
    """
    return _QUOTED_OR_NOT_RE.sub(
        lambda m: m.group() if m.group().startswith('"') else m.group().translate(_ASCII_LOWER),
        text,
    )


def _type_depth(text: str) -> int:
    """The deepest nesting of ``[`` and of calls named like a type, such as ``varchar(``.

    sqlglot tries each of these as a type first and reads its content again when
    it is none, so its cost doubles with each level.
    """
    counted: list[bool] = []  # the open brackets, innermost last
    depth = deepest = 0
    for m in _BRACKET_RE.finditer(text):
        bracket = m.group()
        if bracket in ("(", "["):
            word = _LAST_WORD_RE.search(text, max(0, m.start() - 24), m.start())
            counted.append(bracket == "[" or (word is not None and word.group() in _TYPE_WORDS))
            depth += counted[-1]
            deepest = max(deepest, depth)
        elif bracket in (")", "]") and counted:
            depth -= counted.pop()
    return deepest


def _read_ast(
    text: str, kind: StatementKind
) -> tuple[str, StatementKind, ParsedQuery | None] | None:
    """Parse a normalized text and return its canonical text, kind and query.

    Returns ``None`` when sqlglot cannot read the text, for any reason: a parse
    error, a stack it exhausts, a ``Command`` it falls back to, or a slice such
    as ``a[: n]``, which it reads as a named placeholder. Also for types nested
    too deep to parse in bounded time, and for ``SELECT ... INTO``, a write.
    """
    if _type_depth(text) > MAX_TYPE_DEPTH:
        return None
    try:
        with quiet_parse():
            tree = sqlglot.parse_one(text, read=VerbatimCalls)
            if not isinstance(tree, exp.Expression) or isinstance(tree, exp.Command):
                return None
            if tree.find(exp.Into) is not None:
                return None
            if any(node.args.get("this") for node in tree.find_all(exp.Placeholder)):
                return None
            tree = replace_literals(tree)
            rendered = tree.sql(dialect=VerbatimCalls, comments=False, normalize_functions=False)
            if kind == "select":
                write = tree.find(*_WRITES, bfs=False)
                if write is not None:
                    kind = next(k for node, k in _WRITES.items() if isinstance(write, node))
            query = parsed_query(tree) if kind == "select" else None
    except Exception:  # the host must never see a failure of the parser (H2)
        return None
    return _lowercase(rendered), kind, query


# --------------------------------------------------------------------------
# The pipeline
# --------------------------------------------------------------------------


def _from_normalized(normalized: Normalized) -> Fingerprint:
    """Spec 6.1, steps 5 to 8."""
    canonical = normalized.text
    kind = statement_kind(normalized)
    path: FingerprintPath = "keyword" if kind == "utility" else "cheap"
    query: ParsedQuery | None = None
    if kind != "utility" and not normalized.truncated and len(canonical) <= MAX_AST_CHARS:
        read = _read_ast(canonical, kind)
        if read is not None:
            canonical, kind, query = read
            path = "ast"
    digest = hashlib.sha256(_HASH_PREFIX + canonical.encode("utf-8")).hexdigest()
    truncated = normalized.truncated
    if len(canonical) > MAX_CANONICAL_CHARS:
        canonical = canonical[: MAX_CANONICAL_CHARS - len(TRUNCATED_SUFFIX)] + TRUNCATED_SUFFIX
        truncated = True
    return Fingerprint(
        id=digest[:16],
        canonical_sql=canonical,
        kind=kind,
        path=path,
        query=query,
        truncated=truncated,
    )


def fingerprint_uncached(sql: str) -> Fingerprint:
    """The work of :func:`fingerprint` without its caches, for measurements."""
    return _from_normalized(normalize(sql))


def fingerprint(sql: str, *, dialect: Literal["postgres"] = "postgres") -> Fingerprint:
    """Return the fingerprint of one driver-level statement.

    Raises:
        TypeError: ``sql`` is not a ``str``.
        ValueError: ``sql`` is empty or whitespace, or ``dialect`` is not ``"postgres"``.
    """
    if not isinstance(sql, str):
        raise TypeError("sql must be a str")
    if dialect != "postgres":
        raise ValueError("dialect must be 'postgres'")
    if not sql or sql.isspace():
        raise ValueError("sql must not be empty")

    front_key = cache_key(sql)
    fp = FRONT_CACHE.get(front_key)
    if fp is not None:
        return fp
    normalized = normalize(sql)
    key = cache_key(normalized.text)
    fp = NORMALIZED_CACHE.get(key)
    if fp is None:
        fp = _from_normalized(normalized)
        NORMALIZED_CACHE.put(key, fp)
    FRONT_CACHE.put(front_key, fp)
    return fp
