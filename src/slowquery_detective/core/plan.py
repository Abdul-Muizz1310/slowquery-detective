"""The typed plan the rules read (spec 08, section 8.1).

Internal: not part of the public API.
"""

from __future__ import annotations

import json
from typing import Annotated, Final

from pydantic import BaseModel, ConfigDict, Field, ValidationError

__all__: list[str] = []

MAX_NODES: Final = 5_000
MAX_DEPTH: Final = 200
MAX_STRING_CHARS: Final = 65_536

NonNegative = Annotated[float, Field(ge=0)]


class PlanParseError(ValueError):
    """The input is not a plan this library reads. The message holds no plan text."""


class PlanNode(BaseModel):
    """One node of an ``EXPLAIN (FORMAT JSON)`` plan. Unknown keys are ignored."""

    model_config = ConfigDict(
        frozen=True, extra="ignore", populate_by_name=True, allow_inf_nan=False
    )

    node_type: str = Field(alias="Node Type")
    parallel_aware: bool = Field(default=False, alias="Parallel Aware")
    relation_name: str | None = Field(default=None, alias="Relation Name")
    schema_name: str | None = Field(default=None, alias="Schema")
    alias: str | None = Field(default=None, alias="Alias")
    index_name: str | None = Field(default=None, alias="Index Name")
    startup_cost: NonNegative = Field(alias="Startup Cost")
    total_cost: NonNegative = Field(alias="Total Cost")
    plan_rows: NonNegative = Field(alias="Plan Rows")
    plan_width: Annotated[int, Field(ge=0)] = Field(alias="Plan Width")
    workers_planned: int | None = Field(default=None, alias="Workers Planned")
    filter: str | None = Field(default=None, alias="Filter")
    index_cond: str | None = Field(default=None, alias="Index Cond")
    recheck_cond: str | None = Field(default=None, alias="Recheck Cond")
    hash_cond: str | None = Field(default=None, alias="Hash Cond")
    merge_cond: str | None = Field(default=None, alias="Merge Cond")
    join_filter: str | None = Field(default=None, alias="Join Filter")
    join_type: str | None = Field(default=None, alias="Join Type")
    sort_key: tuple[str, ...] = Field(default=(), alias="Sort Key")
    output: tuple[str, ...] = Field(default=(), alias="Output")
    plans: tuple[PlanNode, ...] = Field(default=(), alias="Plans")


# The model also builds by field name. No Postgres key is one of these, so a plan that
# holds one is refused: ``plans`` would hide a subtree from _check_size().
_FIELD_NAMES: Final = frozenset(PlanNode.model_fields)


def _root(raw: object) -> dict[str, object]:
    """Return the root node of the forms ``EXPLAIN (FORMAT JSON)`` comes in."""
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except (ValueError, RecursionError):
            raise PlanParseError("the plan is not JSON") from None
    if isinstance(raw, list):
        if len(raw) != 1:
            raise PlanParseError("the plan is not a list of one object")
        raw = raw[0]
    if not isinstance(raw, dict):
        raise PlanParseError("the plan is not an object")
    root = raw.get("Plan")
    if not isinstance(root, dict):
        raise PlanParseError("the plan has no Plan object")
    return root


def _check_size(root: dict[str, object]) -> None:
    """Reject a tree over the limits before pydantic walks it. Uses no recursion."""
    count = 0
    stack: list[tuple[object, int]] = [(root, 1)]
    while stack:
        node, depth = stack.pop()
        count += 1
        if count > MAX_NODES:
            raise PlanParseError(f"the plan has more than {MAX_NODES} nodes")
        if depth > MAX_DEPTH:
            raise PlanParseError(f"the plan is deeper than {MAX_DEPTH} nodes")
        if not isinstance(node, dict):
            raise PlanParseError("a plan node is not an object")
        if not _FIELD_NAMES.isdisjoint(node):
            raise PlanParseError("a plan node holds a key that EXPLAIN never writes")
        for value in node.values():
            for text in value if isinstance(value, list) else (value,):
                if isinstance(text, str) and len(text) > MAX_STRING_CHARS:
                    raise PlanParseError(f"a plan string is over {MAX_STRING_CHARS} characters")
        children = node.get("Plans", [])
        if not isinstance(children, list):
            raise PlanParseError("Plans is not a list")
        stack.extend((child, depth + 1) for child in children)


def parse_plan(raw: object) -> PlanNode:
    """Parse an ``EXPLAIN (FORMAT JSON)`` result: its list, its object, or the JSON text of either.

    Raises:
        PlanParseError: for anything else, a plan over the limits, a missing
            field, or a cost or row estimate that is negative or not a number.
    """
    root = _root(raw)
    _check_size(root)
    try:
        return PlanNode.model_validate(root)
    except ValidationError as exc:
        # The location only: pydantic's message quotes the value.
        where = ".".join(str(part) for part in exc.errors(include_input=False)[0]["loc"])
        raise PlanParseError(f"the plan field {where} is missing or invalid") from None
