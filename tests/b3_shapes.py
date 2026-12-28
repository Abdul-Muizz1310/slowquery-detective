"""The B3 shapes of spec 08 section 13.2: statements that cost ``fingerprint()`` the most.

Each function makes a statement of exactly ``size`` characters. BD-15 checks that the
cost grows linearly; BD-14 publishes the cost at the caps.
"""

from __future__ import annotations

import string
from collections.abc import Callable
from itertools import count
from typing import Final

MAX_RAW: Final = 65_536
MAX_NORMALIZED: Final = 8_192

Shape = Callable[[int], str]

_COLUMNS = [
    "id",
    "tenant_id",
    "customer_id",
    "placed_at",
    "shipped_at",
    "status",
    "currency",
    "total_cents",
    "note",
    "channel",
]


def orm_select(alias: str) -> str:
    """An asyncpg select as SQLAlchemy renders it, about 620 characters long."""
    columns = ", ".join(f"{alias}.{column} AS {alias}_{column}" for column in _COLUMNS)
    return (
        f"SELECT {columns} \nFROM orders AS {alias} \nWHERE {alias}.tenant_id = $1::INTEGER "
        f"AND {alias}.status = $2::VARCHAR AND {alias}.total_cents > $3::INTEGER "
        f"ORDER BY {alias}.placed_at DESC \n LIMIT $4::INTEGER"
    )


def _orm_selects(size: int) -> str:
    text = ""
    for k in count():
        text += ("" if k == 0 else " UNION ALL ") + orm_select(f"orders_{k}")
        if len(text) >= size:
            return text[:size]
    raise AssertionError


def _in_list(size: int, head: str = "SELECT t.id FROM t WHERE t.id IN (") -> str:
    text = head + ", ".join(f"${k}::INTEGER" for k in range(1, size // 10))
    assert len(text) >= size
    return text[: size - 1].rstrip("$:, ").ljust(size - 1) + ")"


def _orm_selects_with_in_list(size: int) -> str:
    """The most sqlglot ever reads, 8,192 normalized characters, inside the most raw text."""
    text, k = "", 0
    while len(more := text + orm_select(f"orders_{k}") + " UNION ALL ") < MAX_NORMALIZED:
        text, k = more, k + 1
    return _in_list(size, head=text + "SELECT t.id FROM t WHERE t.id IN (")


def _run(unit: str) -> Shape:
    return lambda size: (unit * (size // len(unit) + 1))[:size]


def _string_literal(size: int) -> str:
    head = "SELECT id FROM t WHERE note = '"
    return head + "x" * (size - len(head) - 1) + "'"


def _nested_comments(size: int) -> str:
    depth = (size - len("SELECT 1 ")) // 4
    return ("SELECT 1 " + "/*" * depth + "*/" * depth).ljust(size)


STATEMENTS: Final[dict[str, Shape]] = {
    "ORM selects": _orm_selects,
    "ORM selects with an IN list": _orm_selects_with_in_list,
    "asyncpg IN list": _in_list,
    "%( run": _run("%("),
    "$%( run": _run("$%("),
    "%(a run": _run("%(a"),
    "string literal": _string_literal,
    "nested comments": _nested_comments,
}

# BD-18's classes: each punctuation character alone, and between letters and digits.
PUNCTUATION: Final[dict[str, Shape]] = {
    f"{char} {name}": _run(unit)
    for char in string.punctuation
    for name, unit in (("alone", char), ("between a letter and a digit", f"a{char}1{char}"))
}

B3_SHAPES: Final = STATEMENTS | PUNCTUATION
