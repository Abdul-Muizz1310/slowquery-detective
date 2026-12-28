"""Read the expressions Postgres prints into a plan (spec 08, sections 7.1 and 8.4).

Every text is scrubbed before sqlglot sees it, so a literal of the plan never
reaches the parser. A text that does not parse gives nothing.

Internal: not part of the public API.
"""

from __future__ import annotations

import re
from collections.abc import Iterator

import sqlglot
from sqlglot import exp

from slowquery_detective.core.fingerprint import VerbatimCalls, quiet_parse
from slowquery_detective.core.plan import PlanNode
from slowquery_detective.core.query import column_of, conjuncts
from slowquery_detective.core.scrub import scrub_expression

__all__: list[str] = []

_WORD_RE = re.compile(r'"((?:[^"]|"")+)"|([a-z_][a-z0-9_$]*)')


def _parse(text: str) -> exp.Expression | None:
    try:
        with quiet_parse():
            tree = sqlglot.parse_one(scrub_expression(text), read=VerbatimCalls)
    except Exception:  # the plan text is Postgres's; sqlglot may not know all of it
        return None
    return tree if isinstance(tree, exp.Expression) else None


def applied_columns(scan: PlanNode) -> frozenset[str]:
    """The columns ``scan`` itself tests: those in its ``Filter`` and ``Recheck Cond``.

    A predicate of another scope or join side is not among them. When sqlglot
    cannot parse a condition (``hashed SubPlan 1``), every word in it counts.
    """
    found: set[str] = set()
    for text in (scan.filter, scan.recheck_cond):
        if text is None:
            continue
        tree = _parse(text)
        if tree is None:
            words = _WORD_RE.findall(scrub_expression(text))
            found.update(quoted.replace('""', '"') or plain for quoted, plain in words)
        else:
            found.update(
                column.name
                for column in tree.find_all(exp.Column)
                if column.table in ("", scan.alias)
            )
    return frozenset(found)


def _bare(node: exp.Expr) -> exp.Expr:
    """``node`` without the casts and parentheses around it."""
    while isinstance(node, exp.Cast | exp.Paren):
        node = node.this
    return node


def equal_columns(condition: str) -> Iterator[tuple[exp.Column, exp.Column]]:
    """Each ``a.x = b.y`` between two aliases among the top-level conjuncts of ``condition``."""
    tree = _parse(condition)
    if tree is None:
        return
    for conjunct in conjuncts(tree):
        if isinstance(conjunct, exp.EQ):
            left, right = _bare(conjunct.this), _bare(conjunct.expression)
            if (
                isinstance(left, exp.Column)
                and isinstance(right, exp.Column)
                and left.table
                and right.table
                and left.table != right.table
            ):
                yield left, right


def sort_key(text: str) -> tuple[exp.Column, str | None, bool] | None:
    """Read one ``Sort Key``: its column, the function around it, and whether it descends.

    ``None`` for any other expression and for a NULLS order that a plain index
    key does not have.
    """
    tree = _parse(f"SELECT 1 ORDER BY {text}")
    order = tree.args.get("order") if tree is not None else None
    if order is None or len(order.expressions) != 1:
        return None
    item = order.expressions[0]
    descending = bool(item.args.get("desc"))
    if bool(item.args.get("nulls_first")) != descending:
        return None
    node = item.this
    while isinstance(node, exp.Paren):
        node = node.this
    if isinstance(node, exp.Func) and not isinstance(node, exp.Cast):
        # Postgres casts the argument: lower((email)::text) for a varchar column.
        node = node.transform(lambda n: _bare(n) if isinstance(n, exp.Cast | exp.Paren) else n)
    with quiet_parse():
        read = column_of(node)
    return None if read is None else (read[0], read[1], descending)


def scans_by_alias(plan: PlanNode) -> dict[str, PlanNode]:
    """The table scans under ``plan``. Postgres gives each one an alias of its own."""
    found: dict[str, PlanNode] = {}
    stack = [plan]
    while stack:
        node = stack.pop()
        if node.alias and node.relation_name and node.schema_name:
            found[node.alias] = node
        stack.extend(node.plans)
    return found
