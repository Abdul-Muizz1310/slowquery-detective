"""Index candidates and the only DDL this library writes (spec 08, sections 8.4 and 9.1).

Every identifier is quoted, every statement is one ``CREATE INDEX CONCURRENTLY
IF NOT EXISTS``, and :func:`check_create_index` re-reads a rendered statement
with a parser before it is stored.

Internal: not part of the public API.
"""

from __future__ import annotations

import hashlib
import re
from typing import Annotated, Final

import sqlglot
from pydantic import AfterValidator, BaseModel, ConfigDict, Field, ValidationError, field_validator
from sqlglot import exp

from slowquery_detective.core.fingerprint import quiet_parse
from slowquery_detective.core.query import column_of

__all__: list[str] = []

MAX_NAME_BYTES: Final = 63  # NAMEDATALEN - 1
_CUT_NAME_BYTES: Final = 54  # leaves room for "_" and 8 hex characters


class DdlCheckError(ValueError):
    """A statement is not the one ``CREATE INDEX`` its candidate asks for."""


def _check_name(name: str) -> str:
    if not name:
        raise ValueError("an identifier must not be empty")
    if "\x00" in name:
        raise ValueError("an identifier must not hold a NUL character")
    if len(name.encode("utf-8", "surrogatepass")) > MAX_NAME_BYTES:
        raise ValueError(f"an identifier must be at most {MAX_NAME_BYTES} UTF-8 bytes")
    return name


Name = Annotated[str, AfterValidator(_check_name)]


class IndexKey(BaseModel):
    """One index key: a column, or ``function(column)``."""

    model_config = ConfigDict(
        frozen=True, extra="forbid", json_schema_serialization_defaults_required=True
    )

    column: Name
    function: Annotated[str, Field(pattern=r"^[a-z_][a-z0-9_]{0,62}$")] | None = None
    descending: bool = False


class IndexCandidate(BaseModel):
    """A btree index a rule proposes: one to three distinct keys on one table."""

    model_config = ConfigDict(
        frozen=True, extra="forbid", json_schema_serialization_defaults_required=True
    )

    schema_name: Name
    table: Name
    keys: Annotated[tuple[IndexKey, ...], Field(min_length=1, max_length=3)]

    @field_validator("keys")
    @classmethod
    def _distinct(cls, keys: tuple[IndexKey, ...]) -> tuple[IndexKey, ...]:
        if len({(key.column, key.function) for key in keys}) != len(keys):
            raise ValueError("an index must not repeat a key")
        return keys


def quote_ident(name: str) -> str:
    """Quote an identifier, always. Raises ``ValueError`` for a name Postgres cannot hold."""
    return '"' + _check_name(name).replace('"', '""') + '"'


def _name_part(text: str, position: int) -> str:
    """Lowercase ``text`` and keep ``[a-z0-9]`` runs joined by ``_``; ``k<position>`` when none is left."""
    return re.sub(r"[^a-z0-9]+", "_", text.lower()).strip("_") or f"k{position}"


def index_name(candidate: IndexCandidate) -> str:
    """The deterministic name of a candidate's index: at most 63 ASCII characters."""
    parts = [candidate.table]
    for key in candidate.keys:
        part = f"{key.function}_{key.column}" if key.function else key.column
        parts.append(part + "_desc" if key.descending else part)
    name = "_".join(["ix", *(_name_part(part, k) for k, part in enumerate(parts))])
    if len(name) <= MAX_NAME_BYTES:
        return name
    return f"{name[:_CUT_NAME_BYTES]}_{hashlib.sha256(name.encode('utf-8')).hexdigest()[:8]}"


def _target(candidate: IndexCandidate) -> str:
    """``schema.table USING btree (keys)``."""
    keys = []
    for key in candidate.keys:
        column = quote_ident(key.column)
        text = f"({key.function}({column}))" if key.function else column
        keys.append(text + " DESC" if key.descending else text)
    table = f"{quote_ident(candidate.schema_name)}.{quote_ident(candidate.table)}"
    return f"{table} USING btree ({', '.join(keys)})"


def render_create_index(candidate: IndexCandidate) -> str:
    """The statement a user runs: safe to repeat, and it does not block writes."""
    name = quote_ident(index_name(candidate))
    return f"CREATE INDEX CONCURRENTLY IF NOT EXISTS {name} ON {_target(candidate)};"


def render_hypothetical_index(candidate: IndexCandidate) -> str:
    """The statement for ``hypopg_create_index``, in the form HypoPG documents."""
    return f"CREATE INDEX ON {_target(candidate)}"


def _parse_one_index(sql: str) -> exp.Create:
    """Parse ``sql`` as exactly one plain ``CREATE INDEX``; raise :class:`DdlCheckError` otherwise."""
    try:
        with quiet_parse():
            statements = sqlglot.parse(sql, read="postgres")
    except Exception:
        raise DdlCheckError("the statement does not parse") from None
    if len(statements) != 1:
        raise DdlCheckError("the text is not one statement")
    tree = statements[0]
    if not isinstance(tree, exp.Create) or not isinstance(tree.this, exp.Index):
        raise DdlCheckError("the statement does not create an index")
    if tree.args.get("unique") or tree.this.args.get("unique"):
        raise DdlCheckError("the index is unique")
    if tree.find(exp.Where) is not None:
        raise DdlCheckError("the index is partial")
    return tree


def read_create_index(sql: str, *, default_schema: str) -> IndexCandidate:
    """Reduce someone else's ``CREATE INDEX`` to a candidate, so only this module's DDL is ever kept.

    Raises :class:`DdlCheckError` for anything but one plain btree index on one
    to three columns or one-argument functions of columns.
    """
    index = _parse_one_index(sql).this
    table, params = index.args.get("table"), index.args.get("params")
    if not isinstance(table, exp.Table) or not isinstance(params, exp.IndexParameters):
        raise DdlCheckError("the index names no table or no keys")
    using = params.args.get("using")
    if params.args.get("include") or (using is not None and using.name.lower() != "btree"):
        raise DdlCheckError("the index is no plain btree index")
    keys = []
    for item in params.args.get("columns") or []:
        node = item.this if isinstance(item, exp.Ordered) else item
        while isinstance(node, exp.Paren):
            node = node.this
        try:
            with quiet_parse():
                read = column_of(node)
        except RecursionError:  # casts in casts in casts
            read = None
        if read is None:
            raise DdlCheckError("an index key is neither a column nor a function of one")
        keys.append((read[0].name, read[1], bool(item.args.get("desc"))))
    try:
        return IndexCandidate(
            schema_name=table.db or default_schema,
            table=table.name,
            keys=tuple(IndexKey(column=c, function=f, descending=d) for c, f, d in keys),
        )
    except ValidationError:
        raise DdlCheckError("the index has names or keys this library does not write") from None


def check_create_index(sql: str, candidate: IndexCandidate) -> None:
    """Raise :class:`DdlCheckError` unless ``sql`` only creates an index on the candidate's table."""
    tree = _parse_one_index(sql)
    if not tree.args.get("concurrently") or not tree.args.get("exists"):
        raise DdlCheckError("the statement lacks CONCURRENTLY or IF NOT EXISTS")
    table = tree.this.args.get("table")
    if not isinstance(table, exp.Table) or (table.catalog, table.db, table.name) != (
        "",
        candidate.schema_name,
        candidate.table,
    ):
        raise DdlCheckError("the index is on another table")
