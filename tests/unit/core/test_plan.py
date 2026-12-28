"""Spec 08 section 8.1: ``PlanNode`` and ``parse_plan``. Cases RU-01 to RU-03."""

from __future__ import annotations

import json
from typing import Any

import pytest
from pydantic import ValidationError

from slowquery_detective.core.plan import PlanNode, PlanParseError, parse_plan


def node(**extra: Any) -> dict[str, Any]:
    base = {
        "Node Type": "Seq Scan",
        "Startup Cost": 0.0,
        "Total Cost": 12.5,
        "Plan Rows": 3,
        "Plan Width": 8,
    }
    return base | extra


SORT = node(
    **{
        "Node Type": "Sort",
        "Sort Key": ["orders.created_at DESC"],
        "Output": ["orders.id"],
        "Plans": [
            node(
                **{
                    "Parallel Aware": True,
                    "Relation Name": "orders",
                    "Schema": "lab",
                    "Alias": "o",
                    "Filter": "(o.status = $1)",
                }
            )
        ],
    }
)


@pytest.mark.parametrize(
    "raw",
    [
        [{"Plan": SORT}],
        {"Plan": SORT},
        json.dumps([{"Plan": SORT}]),
        json.dumps({"Plan": SORT}),
        {"Plan": SORT, "Planning Time": 0.1},
    ],
    ids=["list", "object", "list-text", "object-text", "extra-top-level-key"],
)
def test_RU_01_every_form_gives_one_tree(raw: object) -> None:
    tree = parse_plan(raw)
    assert tree == parse_plan([{"Plan": SORT}])
    assert (tree.node_type, tree.sort_key, tree.output) == (
        "Sort",
        ("orders.created_at DESC",),
        ("orders.id",),
    )
    [scan] = tree.plans
    assert isinstance(scan, PlanNode)
    assert (scan.schema_name, scan.relation_name, scan.alias) == ("lab", "orders", "o")
    assert (scan.parallel_aware, scan.filter, scan.plan_rows) == (True, "(o.status = $1)", 3.0)
    assert scan.plans == ()


def nested(depth: int) -> dict[str, Any]:
    tree = node()
    for _ in range(depth - 1):
        tree = node(Plans=[tree])
    return tree


def without(key: str) -> dict[str, Any]:
    return {k: v for k, v in node().items() if k != key}


@pytest.mark.parametrize(
    "raw",
    [
        "not json",
        "",
        "[" * 100_000,
        None,
        42,
        b'{"Plan": {}}',
        [],
        {},
        [{"Plan": node()}, {"Plan": node()}],
        [[{"Plan": node()}]],
        {"Plan": None},
        {"Plan": [node()]},
        {"Plan": without("Node Type")},
        {"Plan": without("Total Cost")},
        {"Plan": node(**{"Total Cost": -1})},
        {"Plan": node(**{"Startup Cost": -0.5})},
        {"Plan": node(**{"Plan Rows": -1})},
        {"Plan": node(**{"Plan Width": -1})},
        {"Plan": node(**{"Total Cost": float("nan")})},
        {"Plan": node(**{"Total Cost": float("inf")})},
        {"Plan": node(Plans=[node(**{"Plan Rows": -1})])},
        {"Plan": node(Plans="x")},
        {"Plan": node(Plans=[3])},
        {"Plan": node(Plans=[node()] * 5_000)},
        {"Plan": nested(201)},
        {"Plan": node(Filter="x" * 70_000)},
        {"Plan": node(**{"Sort Key": ["x" * 70_000]})},
        {"Plan": node(**{"Made Up": "x" * 70_000})},
        # The model's field names are no Postgres keys: they must not slip past the limits.
        {"Plan": node(plans=[node()])},
        {"Plan": without("Node Type") | {"node_type": "Seq Scan"}},
    ],
    ids=lambda raw: repr(raw)[:40],
)
def test_RU_02_anything_else_raises(raw: object) -> None:
    with pytest.raises(PlanParseError):
        parse_plan(raw)


def test_RU_02_the_limits_themselves_pass() -> None:
    assert len(parse_plan({"Plan": node(Plans=[node()] * 4_999)}).plans) == 4_999
    deep, depth = parse_plan({"Plan": nested(200)}), 1
    while deep.plans:
        [deep] = deep.plans
        depth += 1
    assert depth == 200
    assert parse_plan({"Plan": node(Filter="x" * 65_536)}).filter == "x" * 65_536


def test_RU_02_the_error_names_no_plan_text() -> None:
    bad = {"Plan": node(Filter="(email = 'zqsecret')", **{"Plan Rows": "zqsecret"})}
    with pytest.raises(PlanParseError) as caught:
        parse_plan(bad)
    assert "zqsecret" not in str(caught.value)
    assert caught.value.__cause__ is None
    assert caught.value.__suppress_context__


def test_RU_03_unknown_keys_and_node_types_are_ignored() -> None:
    tree = parse_plan(
        {
            "Plan": node(
                **{
                    "Node Type": "Quantum Scan",
                    "Async Capable": False,
                    "Disabled": True,
                    "Plans": [node(**{"Relation Name": "t"})],
                }
            )
        }
    )
    assert tree.node_type == "Quantum Scan"
    assert tree.plans[0].relation_name == "t"


def test_RU_01_a_node_is_frozen_and_builds_by_field_name() -> None:
    built = PlanNode(
        node_type="Seq Scan", startup_cost=0, total_cost=12.5, plan_rows=3, plan_width=8
    )
    assert built == parse_plan({"Plan": node()})
    with pytest.raises(ValidationError):
        built.total_cost = 1.0  # type: ignore[misc]
