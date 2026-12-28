"""Spec 08 section 8.6, RU-06: the rules read a scrubbed plan as they read the raw one.

The plans are real: ``tests/fixtures/lab_plans.json`` holds what Postgres 17 returned for
the lab statements (recorded by ``tests/integration/test_rules_real_plans.py`` with
``SLOWQUERY_RECORD=1``). Hypothesis puts literals into their expressions.
"""

from __future__ import annotations

import copy
import json
from pathlib import Path
from typing import Any

from hypothesis import given, settings
from hypothesis import strategies as st

from slowquery_detective.core.catalog import CatalogFacts
from slowquery_detective.core.fingerprint import fingerprint
from slowquery_detective.core.plan import parse_plan
from slowquery_detective.core.rules import run_rules
from slowquery_detective.core.rules.base import RuleContext, RuleResult, RuleSettings
from slowquery_detective.core.scrub import scrub_plan

RECORDED: dict[str, Any] = json.loads(
    (Path(__file__).resolve().parents[1] / "fixtures" / "lab_plans.json").read_text(
        encoding="utf-8"
    )
)
CONDITIONS = ("Filter", "Hash Cond", "Merge Cond", "Join Filter", "Index Cond", "Recheck Cond")

literals = st.one_of(
    st.text(alphabet="abcXYZ '\"\\;-$%=().", max_size=15).map(
        lambda v: "'" + v.replace("'", "''") + "'::text"
    ),
    st.integers(min_value=-(10**9), max_value=10**12).map(str),
    st.decimals(min_value=0, max_value=999, places=2).map(lambda v: f"'{v}'::numeric"),
)


def rules_on(name: str, raw: dict[str, Any]) -> RuleResult:
    entry = RECORDED[name]
    fp = fingerprint(entry["sql"])
    return run_rules(
        RuleContext(
            fingerprint_id=fp.id,
            canonical_sql=fp.canonical_sql,
            kind=fp.kind,
            query=fp.query,
            plan=parse_plan(raw),
            catalog=CatalogFacts.model_validate_json(json.dumps(entry["catalog"])),
            request_calls=None,
            settings=RuleSettings(),
        )
    )


def with_literals(node: dict[str, Any], pick: Any) -> None:
    """Add ``AND (x = <literal>)`` to every condition of the plan, in place."""
    for key in CONDITIONS:
        if key in node:
            node[key] = f"({node[key]} AND (note = {pick()}))"
    if "Output" in node:
        node["Output"].append(pick())
    for child in node.get("Plans", []):
        with_literals(child, pick)


@settings(max_examples=200, deadline=None)
@given(st.sampled_from(sorted(RECORDED)), st.data())
def test_RU_06_scrubbing_a_plan_changes_no_advice(name: str, data: st.DataObject) -> None:
    [raw] = copy.deepcopy(RECORDED[name]["plan"])
    with_literals(raw["Plan"], lambda: data.draw(literals))
    on_raw = rules_on(name, raw)
    assert rules_on(name, scrub_plan(raw)) == on_raw
    assert on_raw.failures == ()
    [untouched] = RECORDED[name]["plan"]
    assert on_raw == rules_on(name, untouched)


def test_RU_06_the_recorded_plans_do_make_the_rules_fire() -> None:
    fired = {
        s.rule_name
        for name, entry in RECORDED.items()
        for s in rules_on(name, entry["plan"][0]).suggestions
    }
    assert fired >= {
        "selective_seq_scan",
        "join_key_index",
        "sort_without_index",
        "function_in_where",
    }
