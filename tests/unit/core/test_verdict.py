"""Spec 08 sections 10.2 to 10.4: the verdict on a suggestion. Cases HY-04 (unit half), HY-06, HY-17, HY-18."""

from __future__ import annotations

from typing import Any

import pytest
from pydantic import ValidationError

from slowquery_detective.core.catalog import CatalogFacts
from slowquery_detective.core.ddl import IndexCandidate
from slowquery_detective.core.fingerprint import fingerprint
from slowquery_detective.core.rules.base import Suggestion
from slowquery_detective.core.verdict import (
    Finding,
    Probe,
    Verdict,
    VerifySettings,
    decide,
    one_index_per_table,
    selectivity_guard,
)
from tests.rule_contexts import candidate, relation


def suggestion(
    which: IndexCandidate | None, rule: str = "r", confidence: float = 0.9
) -> Suggestion:
    return Suggestion(
        kind="index" if which else "rewrite",
        rule_name=rule,
        source="rules",
        rationale="because",
        confidence=confidence,
        index=which,
    )


INDEX = suggestion(candidate("t", "a"))
PLANNED = Probe(state="planned", est_cost_before=1_000.0, est_cost_after=100.0, used=True)


@pytest.mark.parametrize(
    ("values", "ok"),
    [
        ({"status": "verified", "est_cost_before": 9.0, "est_cost_after": 1.0}, True),
        ({"status": "verified", "reason": "low_selectivity"}, False),
        ({"status": "unverified"}, False),
        ({"status": "unverified", "reason": "verification_cap"}, True),
        ({"status": "unverified", "reason": "made_up"}, False),
        ({"status": "not_applicable"}, True),
        ({"status": "not_applicable", "reason": "low_selectivity"}, False),
        ({"status": "verified", "est_cost_after": 1.0}, False),
        ({"status": "verified", "est_cost_before": -1.0}, False),
        ({"status": "verified", "extra": 1}, False),
    ],
    ids=str,
)
def test_HY_17_a_verdict_states_a_reason_exactly_when_unverified(
    values: dict[str, Any], ok: bool
) -> None:
    if ok:
        assert Verdict(**values).status == values["status"]
    else:
        with pytest.raises(ValidationError):
            Verdict(**values)


@pytest.mark.parametrize(
    ("what", "probe", "guard", "reason", "costs"),
    [
        # The order of the table in 10.2: each row also holds what every later row would report.
        (INDEX, Probe(state="disabled"), "no_statistics", "verification_disabled", False),
        (INDEX, Probe(state="extension_missing"), "no_statistics", "extension_missing", False),
        (INDEX, Probe(state="capped"), "no_statistics", "verification_cap", False),
        (INDEX, Probe(state="failed"), "no_statistics", "verification_failed", False),
        (INDEX, PLANNED, "no_statistics", "no_statistics", True),
        (INDEX, PLANNED, "low_selectivity", "low_selectivity", True),
        (INDEX, Probe("planned", 50.0, 49.0, False), None, "baseline_cost_below_minimum", True),
        (INDEX, Probe("planned", 1_000.0, 999.0, False), None, "planner_did_not_use_index", True),
        (INDEX, Probe("planned", 1_000.0, 600.0, True), None, "cost_reduction_below_margin", True),
        (INDEX, Probe("planned", 1_000.0, 500.0, True), None, None, True),
        (INDEX, PLANNED, None, None, True),
    ],
)
def test_HY_04_HY_06_the_first_matching_condition_decides(
    what: Suggestion, probe: Probe, guard: Any, reason: str | None, costs: bool
) -> None:
    verdict = decide(what, probe, guard=guard, settings=VerifySettings())
    assert verdict.status == ("verified" if reason is None else "unverified")
    assert verdict.reason == reason
    expected = (probe.est_cost_before, probe.est_cost_after) if costs else (None, None)
    assert (verdict.est_cost_before, verdict.est_cost_after) == expected


def test_a_rewrite_needs_no_verification() -> None:
    verdict = decide(
        suggestion(None), Probe(state="disabled"), guard=None, settings=VerifySettings()
    )
    assert verdict == Verdict(status="not_applicable")


def test_HY_04_the_margin_and_the_minimum_are_settings() -> None:
    probe = Probe("planned", 1_000.0, 600.0, True)
    low = VerifySettings(min_cost_reduction=0.4)
    assert decide(INDEX, probe, guard=None, settings=low).status == "verified"
    high = VerifySettings(min_cost_reduction=0.4, min_baseline_cost=1_001.0)
    assert decide(INDEX, probe, guard=None, settings=high).reason == "baseline_cost_below_minimum"
    free = VerifySettings(min_baseline_cost=0.0)
    nothing = Probe("planned", 0.0, 0.0, True)
    assert decide(INDEX, nothing, guard=None, settings=free).reason == "cost_reduction_below_margin"


@pytest.mark.parametrize(
    ("keys", "where", "facts", "expected"),
    [
        (["a"], "a = 1", {"a": 4}, "low_selectivity"),
        (["a"], "a = 1", {"a": 10}, None),  # 0.1 is the limit, not above it
        (["a"], "a = 1", {"a": -1}, None),
        (["a", "b"], "a = 1 AND b = 2", {"a": 4, "b": 4}, None),
        (["a"], "a IN (1, 2)", {"a": 4}, "low_selectivity"),
        (["a"], "a IS NULL", {"a": 4}, "low_selectivity"),
        (["a"], "a = 1", {"a": None}, "no_statistics"),
        (["a", "b"], "a = 1 AND b = 2", {"a": 5_000, "b": None}, "no_statistics"),
        # A range, a sort or an expression key: the guard does not apply.
        (["a", "b"], "a = 1 AND b > 2", {"a": 4, "b": 4}, None),
        (["a", "o desc"], "a = 1", {"a": 4, "o": 4}, None),
        (["lower(a)"], "lower(a) = 'x'", {"a": 4}, None),
        # Neither ranged over nor sorted by: ANY, a cast, a join column.
        (["a"], "a = ANY ($1)", {"a": 4}, "low_selectivity"),
        (["a"], "a::text = 'x'", {"a": 4}, "low_selectivity"),
        (["b"], "a = 1", {"a": 4, "b": 4}, "low_selectivity"),
        (["b"], "a = 1", {"a": 4, "b": 5_000}, None),
        (["o"], "a = 1", {"a": 4, "o": 4}, None),
        (["a"], "a = 1 AND a > 0", {"a": 4}, "low_selectivity"),
    ],
)
def test_the_selectivity_guard(
    keys: list[str], where: str, facts: dict[str, float | None], expected: str | None
) -> None:
    query = fingerprint(f"SELECT x FROM s.t WHERE {where} ORDER BY o DESC").query
    catalog = CatalogFacts(relations=(relation("t", **facts),))
    assert selectivity_guard(candidate("t", *keys), query, catalog, fraction=0.1) == expected


def finding(
    table: str, key: str, *, after: float | None = None, confidence: float = 0.5, rule: str = "r"
) -> Finding:
    verdict = (
        Verdict(status="unverified", reason="extension_missing")
        if after is None
        else Verdict(status="verified", est_cost_before=1_000.0, est_cost_after=after)
    )
    return Finding(suggestion(candidate(table, key), rule, confidence), verdict)


def test_HY_18_one_index_finding_per_table() -> None:
    slow, fast = finding("t", "a", after=90.0, confidence=0.9), finding("t", "b", after=10.0)
    assert one_index_per_table([slow, fast]) == (fast,)
    unverified = finding("t", "c", confidence=1.0)
    assert one_index_per_table([unverified, slow]) == (slow,)
    low, high = finding("t", "a", confidence=0.6), finding("t", "b", confidence=0.8)
    assert one_index_per_table([low, high]) == (high,)
    tie_b = finding("t", "a", confidence=0.8, rule="b_rule")
    tie_a = finding("t", "b", confidence=0.8, rule="a_rule")
    assert one_index_per_table([tie_b, tie_a]) == (tie_a,)
    elsewhere = finding("u", "a", after=500.0)
    rewrite = Finding(suggestion(None), Verdict(status="not_applicable"))
    assert one_index_per_table([slow, rewrite, elsewhere, fast]) == (rewrite, elsewhere, fast)
