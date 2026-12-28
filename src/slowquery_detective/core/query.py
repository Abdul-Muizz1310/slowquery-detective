"""The parsed query the rules read (spec 08, section 8.2).

Built once from the syntax tree the fingerprint parsed, so it holds names and
shapes only: the text had no literal left when sqlglot read it.

Internal: not part of the public API.
"""

from __future__ import annotations

import re
from collections.abc import Iterator
from dataclasses import dataclass
from typing import Final, Literal

from pydantic import BaseModel, ConfigDict
from sqlglot import exp

__all__: list[str] = []

PredicateOp = Literal["eq", "in", "is_null", "range"]


class _Query(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")


class TableRef(_Query):
    """A table as the statement names it."""

    schema_name: str | None
    name: str
    alias: str | None


class ColumnRef(_Query):
    """A column. ``table`` is ``None`` when the statement alone does not say whose it is."""

    table: TableRef | None
    column: str


class Predicate(_Query):
    """``column op value``, or ``function(column) op value``."""

    column: ColumnRef
    op: PredicateOp
    function: str | None


class OrderKey(_Query):
    """One ``ORDER BY`` key. ``nulls_first`` is set only when it differs from the default.

    Postgres sorts nulls last in ascending order and first in descending order.
    """

    column: ColumnRef
    function: str | None
    descending: bool
    nulls_first: bool | None


class ParsedQuery(_Query):
    """What a ``select`` statement asks for."""

    tables: tuple[TableRef, ...]
    predicates: tuple[Predicate, ...]
    order_by: tuple[OrderKey, ...]  # the outermost keys; empty when one of them is no column
    select_star: bool
    locking: bool  # FOR UPDATE, FOR NO KEY UPDATE, FOR SHARE or FOR KEY SHARE, at any depth


_CALL_RE = re.compile(r"(?P<name>[A-Za-z_][A-Za-z0-9_]{0,62})\((?P<argument>.*)\)", re.DOTALL)
_FUNCTION_RE = re.compile(r"[a-z_][a-z0-9_]*")
_QUANTIFIERS: Final = frozenset({"all", "any", "some"})  # ``= ALL (array)`` only looks like a call
_RANGE_OPS: Final = (exp.LT, exp.LTE, exp.GT, exp.GTE)


@dataclass(frozen=True, slots=True)
class _Source:
    """One entry of a ``FROM`` list. ``table`` is ``None`` for a subquery, a function or a CTE."""

    label: str
    schema_name: str  # empty once an alias hides it
    table: TableRef | None


class _Scope:
    """The sources one ``SELECT`` can name, and how a column resolves among them."""

    def __init__(self, select: exp.Select, ctes: frozenset[str]) -> None:
        source = select.args.get("from_")
        joins = select.args.get("joins") or []
        nodes = [source.this] if source is not None else []
        nodes.extend(join.this for join in joins)
        self.sources = [_source(node, ctes) for node in nodes]
        self.conditions = [join.args.get("on") for join in joins]
        where = select.args.get("where")
        if where is not None:
            self.conditions.append(where.this)

    def resolve(self, column: exp.Column) -> ColumnRef:
        if column.table:
            found = [
                s.table
                for s in self.sources
                if s.label == column.table and column.db in ("", s.schema_name)
            ]
        else:
            found = [s.table for s in self.sources]  # sure only when there is one
        return ColumnRef(table=found[0] if len(found) == 1 else None, column=column.name)


def _source(node: exp.Expression, ctes: frozenset[str]) -> _Source:
    alias = node.alias
    if not isinstance(node, exp.Table) or not isinstance(node.this, exp.Identifier):
        return _Source(alias, "", None)
    if node.alias_column_names:  # ``users u(email)`` renames columns by position
        return _Source(alias, "", None)
    if not node.db and node.name in ctes:
        return _Source(alias or node.name, "", None)
    table = TableRef(schema_name=node.db or None, name=node.name, alias=alias or None)
    return _Source(alias or node.name, "" if alias else node.db, table)


def _visible_ctes(select: exp.Select) -> frozenset[str]:
    """The CTE names ``select`` can read.

    Inside a CTE's own definition only the ones before it are visible, so
    ``WITH orders AS (SELECT ... FROM orders)`` reads the table. ``RECURSIVE``
    makes every sibling visible.
    """
    names: set[str] = set()
    node: exp.Expr | None = select
    inside_with = False
    while node is not None:
        own = node.args.get("with_")
        if own is not None and not inside_with:
            names.update(cte.alias for cte in own.expressions)
        inside_with = isinstance(node, exp.CTE)
        parent = node.parent
        if inside_with and isinstance(parent, exp.With):
            for cte in parent.expressions:
                if cte is node and not parent.args.get("recursive"):
                    break
                names.add(cte.alias)
            parent = parent.parent
        node = parent
    return frozenset(names)


def _output_name(node: exp.Expression) -> str:
    """The name Postgres gives a select-list entry; empty when it is not worth a match."""
    if isinstance(node, exp.Alias):
        return node.alias
    if isinstance(node, exp.Column | exp.Anonymous):
        return node.name
    if isinstance(node, exp.Cast | exp.Paren):
        return _output_name(node.this)
    if isinstance(node, exp.Dot):
        return _output_name(node.expression)
    if isinstance(node, exp.Subquery) and isinstance(node.this, exp.Select):
        return _output_name(node.this.expressions[0])
    return ""


def conjuncts(node: exp.Expression | None) -> Iterator[exp.Expression]:
    """The top-level ``AND`` operands of a condition, left to right."""
    stack = [node]
    while stack:
        current = stack.pop()
        if isinstance(current, exp.Paren):
            stack.append(current.this)
        elif isinstance(current, exp.And):
            stack.extend((current.expression, current.this))
        elif current is not None:
            yield current


def _is_value(node: object) -> bool:
    """True for a placeholder, with any cast, sign or parentheses around it."""
    while isinstance(node, exp.Cast | exp.Neg | exp.Paren):
        node = node.this
    return isinstance(node, exp.Placeholder)


def column_of(node: object) -> tuple[exp.Column, str | None] | None:
    """Read ``column`` or ``function(column)``: the column, and the function's name."""
    if isinstance(node, exp.Column):
        return None if isinstance(node.this, exp.Star) else (node, None)
    if not isinstance(node, exp.Func):
        return None
    column = node.find(exp.Column)
    if column is None:
        return None
    # sqlglot has a class per known function; the rendered call is the one form they share.
    call = _CALL_RE.fullmatch(node.sql(dialect="postgres", normalize_functions=False))
    if call is None or call["argument"] != column.sql(dialect="postgres"):
        return None
    # A known function renders in capitals. Another one keeps its case, which matters when quoted.
    name = call["name"] if isinstance(node, exp.Anonymous) else call["name"].lower()
    return (column, name) if _FUNCTION_RE.fullmatch(name) and name not in _QUANTIFIERS else None


def _predicate(node: exp.Expression, scope: _Scope) -> Predicate | None:
    subject: object = node.this
    op: PredicateOp
    if isinstance(node, exp.EQ | exp.LT | exp.LTE | exp.GT | exp.GTE):
        op = "range" if isinstance(node, _RANGE_OPS) else "eq"
        if _is_value(subject):
            subject = node.expression
        elif not _is_value(node.expression):
            return None
    elif isinstance(node, exp.Between):
        op = "range"
        if not (_is_value(node.args.get("low")) and _is_value(node.args.get("high"))):
            return None
    elif isinstance(node, exp.In):
        op = "in"
        if not node.expressions or not all(map(_is_value, node.expressions)):
            return None
    elif isinstance(node, exp.Is) and isinstance(node.expression, exp.Null):
        op = "is_null"
        if node.args.get("negate"):  # IS NOT NULL
            return None
    else:
        return None
    read = column_of(subject)
    if read is None:
        return None
    return Predicate(column=scope.resolve(read[0]), op=op, function=read[1])


def _order_by(
    order: exp.Expression | None, root: exp.Expression, scope: _Scope | None
) -> tuple[OrderKey, ...]:
    if order is None:
        return ()
    # In ORDER BY an unqualified name is an output of the select list first.
    selected = root.expressions if isinstance(root, exp.Select) else []
    outputs = {_output_name(e): e.this if isinstance(e, exp.Alias) else e for e in selected}
    keys = []
    for item in order.expressions:
        node = item.this
        if isinstance(node, exp.Column) and not node.table:
            node = outputs.get(node.name, node)
        read = column_of(node)
        if read is None:
            return ()
        column, function = read
        descending = bool(item.args.get("desc"))
        nulls_first = bool(item.args.get("nulls_first"))
        keys.append(
            OrderKey(
                column=scope.resolve(column)
                if scope
                else ColumnRef(table=None, column=column.name),
                function=function,
                descending=descending,
                nulls_first=None if nulls_first == descending else nulls_first,
            )
        )
    return tuple(keys)


def _is_star(node: exp.Expression) -> bool:
    return isinstance(node.this if isinstance(node, exp.Column) else node, exp.Star)


def parsed_query(tree: exp.Expression) -> ParsedQuery:
    """Read the parsed query of a ``select`` tree whose literals are already placeholders."""
    root, order = tree, tree.args.get("order")
    while isinstance(root, exp.Subquery | exp.Paren):
        root = root.this
        order = order or root.args.get("order")
    scopes = {id(s): _Scope(s, _visible_ctes(s)) for s in tree.find_all(exp.Select, bfs=False)}
    tables: dict[TableRef, None] = {}
    predicates = []
    for scope in scopes.values():
        tables.update((s.table, None) for s in scope.sources if s.table is not None)
        for condition in scope.conditions:
            for conjunct in conjuncts(condition):
                predicate = _predicate(conjunct, scope)
                if predicate is not None:
                    predicates.append(predicate)
    return ParsedQuery(
        tables=tuple(tables),
        predicates=tuple(predicates),
        order_by=_order_by(order, root, scopes.get(id(root))),
        select_star=isinstance(root, exp.Select) and any(map(_is_star, root.expressions)),
        locking=tree.find(exp.Lock) is not None,
    )
