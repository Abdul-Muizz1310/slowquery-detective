"""Spec 08 sections 8.4 and 8.5: the engine, the composer and the rules, on built plans.

Cases RU-07 to RU-09, RU-17 (unit half), RU-19, RU-26, RU-30, RU-33, RU-34, RU-36, PV-13
and PV-14. Every rule also
runs on a real Postgres plan in ``tests/integration/test_rules_real_plans.py`` (H1).
"""

from __future__ import annotations

from typing import Any

import pytest
import sqlglot
from pydantic import ValidationError

from slowquery_detective.core.ddl import IndexCandidate, IndexKey, render_create_index
from slowquery_detective.core.plan import PlanNode
from slowquery_detective.core.rules import default_rules, run_rules
from slowquery_detective.core.rules.base import (
    RuleContext,
    RuleFailure,
    RuleResult,
    RuleSettings,
    Suggestion,
)
from slowquery_detective.core.rules.function_in_where import FunctionInWhere
from slowquery_detective.core.rules.join_key_index import JoinKeyIndex
from slowquery_detective.core.rules.select_star_wide_table import SelectStarWideTable
from slowquery_detective.core.rules.selective_seq_scan import SelectiveSeqScan
from slowquery_detective.core.rules.sort_without_index import SortWithoutIndex
from tests.rule_contexts import candidate, context, function, index, node, relation, scan


def suggestion(name: str, which: IndexCandidate | None, confidence: float = 0.5) -> Suggestion:
    return Suggestion(
        kind="index" if which else "rewrite",
        rule_name=name,
        source="rules",
        rationale="because",
        confidence=confidence,
        index=which,
    )


class Fixed:
    """A rule that returns, or raises, what it is given."""

    def __init__(self, name: str, result: Any) -> None:
        self.name = name
        self.result = result

    def apply(self, ctx: RuleContext) -> Suggestion | None:
        if isinstance(self.result, Exception):
            raise self.result
        result: Suggestion | None = self.result
        return result


EMPTY = context("SELECT 1", node("Result"))


def run(*rules: Fixed, ctx: RuleContext = EMPTY) -> RuleResult:
    return run_rules(ctx, rules)


def indexes(result: RuleResult) -> list[IndexCandidate | None]:
    return [s.index for s in result.suggestions]


# --------------------------------------------------------------------------
# Suggestion and settings
# --------------------------------------------------------------------------


def test_a_suggestion_renders_its_own_ddl() -> None:
    which = candidate("t", "a")
    assert suggestion("r", which).sql == render_create_index(which)
    assert suggestion("r", None).sql is None


@pytest.mark.parametrize(
    "change",
    [
        {"kind": "rewrite"},
        {"index": None},
        {"rule_name": "Bad"},
        {"rule_name": None},
        {"rule_name": "x" * 49},
        {"rationale": ""},
        {"rationale": "x" * 1_001},
        {"confidence": 1.1},
        {"confidence": "0.5"},
        {"source": "guess"},
        {"sql": "CREATE INDEX i ON t (a)"},
    ],
    ids=str,
)
def test_a_suggestion_rejects_what_the_store_would(change: dict[str, Any]) -> None:
    good = suggestion("r", candidate("t", "a"))
    values = {name: getattr(good, name) for name in type(good).model_fields}
    Suggestion(**values)
    with pytest.raises(ValidationError):
        Suggestion(**(values | change))


def test_rule_settings_have_the_defaults_of_section_5() -> None:
    assert RuleSettings().model_dump() == {
        "seq_scan_min_table_rows": 1_000,
        "seq_scan_max_selectivity": 0.05,
        "low_cardinality_fraction": 0.1,
        "sort_min_cost": 1_000.0,
        "select_star_min_columns": 20,
        "n_plus_one_min_calls": 10,
    }


# --------------------------------------------------------------------------
# run_rules: RU-07 to RU-09
# --------------------------------------------------------------------------


def test_RU_07_a_raising_rule_is_a_failure_and_the_others_run() -> None:
    result = run(
        Fixed("b_rule", suggestion("b_rule", None, 0.5)),
        Fixed("broken", RuntimeError("zqsecret")),
        Fixed("a_rule", suggestion("a_rule", None, 0.5)),
        Fixed("top", suggestion("top", None, 0.9)),
        Fixed("silent", None),
    )
    assert [s.rule_name for s in result.suggestions] == ["top", "a_rule", "b_rule"]
    assert result.failures == (RuleFailure(rule_name="broken", error="RuntimeError"),)


def test_RU_08_a_rule_that_returns_text_is_a_failure() -> None:
    result = run(Fixed("texty", "CREATE INDEX"), Fixed("fine", suggestion("fine", None)))
    assert result.failures == (RuleFailure(rule_name="texty", error="TypeError"),)
    assert [s.rule_name for s in result.suggestions] == ["fine"]


def test_RU_09_identical_candidates_keep_the_more_confident_one() -> None:
    same = candidate("t", "a", "b")
    result = run(
        Fixed("low", suggestion("low", same, 0.6)), Fixed("high", suggestion("high", same, 0.8))
    )
    assert [(s.rule_name, s.index) for s in result.suggestions] == [("high", same)]


def test_RU_09_a_proper_prefix_on_the_same_table_is_dropped() -> None:
    prefix, longer = candidate("t", "a"), candidate("t", "a", "b desc")
    elsewhere, other_key = candidate("u", "a"), candidate("t", "b")
    result = run(
        Fixed("p", suggestion("p", prefix, 0.9)),
        Fixed("l", suggestion("l", longer, 0.8)),
        Fixed("e", suggestion("e", elsewhere, 0.7)),
        Fixed("k", suggestion("k", other_key, 0.6)),
    )
    assert indexes(result) == [longer, elsewhere, other_key]


@pytest.mark.parametrize(
    ("existing", "covered"),
    [
        (index("a", "b"), True),
        (index("a", "b", "c"), True),
        (index("a", "b", unique=True), True),
        (index("a"), False),
        (index("b", "a"), False),
        (index("a", "b", partial=True), False),
        (index("a", "b", valid=False), False),
        (index("a", "b", method="gin"), False),
    ],
    ids=str,
)
def test_RU_09_an_existing_index_covers_a_candidate(existing: Any, covered: bool) -> None:
    ctx = context("SELECT 1", node(), relation("t", existing, a=None, b=None))
    which = candidate("t", "a", "b desc")  # direction does not matter: a btree reads both ways
    assert indexes(run(Fixed("r", suggestion("r", which)), ctx=ctx)) == ([] if covered else [which])


@pytest.mark.parametrize(
    ("text", "key"),
    [
        ('"Order Items"', "Order Items"),
        ('"a""b"', 'a"b'),
        ("lower(a)", "lower(a)"),
        ("lower(a::text)", "lower(a)"),
        ("lower((a)::text)", "lower(a)"),
        ("lower(((a)::character varying(20))::text)", "lower(a)"),
        ("date(a::timestamp without time zone)", "date(a)"),
        ('lower("Email"::text)', "lower(Email)"),
        ('"a::int (b)"', IndexKey(column="a::int (b)")),
        ('lower("a::b"::"My Type")', "lower(a::b)"),
    ],
)
def test_RU_09_index_definitions_compare_without_casts_and_quotes(text: str, key: Any) -> None:
    ctx = context("SELECT 1", node(), relation("t", index(text)))
    assert indexes(run(Fixed("r", suggestion("r", candidate("t", key))), ctx=ctx)) == []


@pytest.mark.parametrize(
    "text",
    [
        "(a::date)",
        "a::text",
        "((a)::text)",
        "(a || 'x'::text)",
        "lower(a, b)",
        "a + 1",
        "upper(a)",
        "aa",
    ],
)
def test_RU_09_another_expression_covers_nothing(text: str) -> None:
    ctx = context("SELECT 1", node(), relation("t", index(text)))
    for which in (candidate("t", "a"), candidate("t", "lower(a)")):
        assert indexes(run(Fixed("r", suggestion("r", which)), ctx=ctx)) == [which]


@pytest.mark.parametrize("schema", ["pg_catalog", "information_schema", "pg_toast", "pg_temp_3"])
def test_RU_09_a_system_schema_gets_no_index(schema: str) -> None:
    which = candidate("t", "a", schema=schema)
    assert indexes(run(Fixed("r", suggestion("r", which)))) == []


# --------------------------------------------------------------------------
# selective_seq_scan and the composer: RU-17, RU-19
# --------------------------------------------------------------------------


def seq(ctx: RuleContext) -> IndexCandidate | None:
    found = SelectiveSeqScan().apply(ctx)
    if found is None:
        return None
    assert (found.kind, found.rule_name, found.source, found.confidence) == (
        "index",
        "selective_seq_scan",
        "rules",
        0.9,
    )
    return found.index


@pytest.mark.parametrize(
    ("where", "facts", "keys"),
    [
        # Three equality columns and a range: two equality keys, then the range.
        ("a = 1 AND b = 2 AND c = 3 AND r > 4", {"a": 5, "b": 50, "c": 500}, ["c", "b", "r"]),
        # Four equality columns: the three most selective.
        (
            "a = 1 AND b = 2 AND c = 3 AND d = 4",
            {"a": 5, "b": 50, "c": 500, "d": 9},
            ["c", "b", "d"],
        ),
        # A negative n_distinct is a fraction of the rows: -1 means unique.
        ("a = 1 AND b = 2", {"a": 5_000, "b": -1}, ["b", "a"]),
        # Unknown counts (0 or none) come last; ties keep the order of the statement.
        ("a = 1 AND b = 2 AND c = 3", {"a": None, "b": 0, "c": 2}, ["c", "a", "b"]),
        ("a IN (1, 2) AND b IS NULL", {"a": 7, "b": 7}, ["a", "b"]),
        ("a = 1 AND a = 2 AND b = 3", {"a": 7, "b": 7}, ["a", "b"]),
        ("r > 4 AND a = 1", {"a": 7}, ["a", "r"]),
        ("r > 4 AND r < 9", {}, ["r"]),
        ("a = 1 AND a > 0", {"a": 7}, ["a"]),
    ],
)
def test_RU_19_the_composer_orders_and_caps_the_keys(
    where: str, facts: dict[str, float | None], keys: list[str]
) -> None:
    columns: dict[str, Any] = dict.fromkeys("abcdr", None) | facts
    ctx = context(f"SELECT x FROM s.t WHERE {where}", scan("t"), relation("t", **columns))
    assert seq(ctx) == candidate("t", *keys)


@pytest.mark.parametrize(
    ("order", "keys"),
    [
        ("o DESC", ["a", "o desc"]),
        ("o", ["a", "o"]),
        ("o DESC, b", ["a", "o desc"]),
        ("o DESC NULLS FIRST", ["a", "o desc"]),  # the default, stated
        ("o DESC NULLS LAST", ["a"]),  # a plain btree key cannot serve it
        ("a", ["a"]),
        ("o, 1", ["a"]),
        ("lower(o)", ["a"]),
    ],
)
def test_RU_19_a_sort_key_trails_the_equality_keys(order: str, keys: list[str]) -> None:
    ctx = context(
        f"SELECT x FROM s.t WHERE a = 1 ORDER BY {order} LIMIT 5",
        scan("t"),
        relation("t", a=5, b=5, o=None),
    )
    assert seq(ctx) == candidate("t", *keys)


def test_RU_19_a_sort_over_two_tables_gives_no_sort_key() -> None:
    ctx = context(
        "SELECT 1 FROM s.t JOIN s.u ON t.id = u.id WHERE t.a = 1 ORDER BY t.o, u.o",
        node("Hash Join", scan("t"), scan("u", filter=None)),
        relation("t", a=5, o=None),
        relation("u", o=None),
    )
    assert seq(ctx) == candidate("t", "a")


@pytest.mark.parametrize(
    ("filter_text", "keys"),
    [
        ("(t.a = $1)", ["a"]),
        ("((t.a = $1) AND (t.r > $2))", ["a", "r"]),
        ('(t."b" = $1)', ["b"]),
        ("((other.b = 1) AND (t.a = $1))", ["a"]),
        ("(a = $1)", ["a"]),
        ("((NOT (hashed SubPlan 1)) AND (t.a = $1))", ["a"]),  # sqlglot cannot parse it
    ],
)
def test_RU_19_only_what_the_scan_applies_becomes_a_key(filter_text: str, keys: list[str]) -> None:
    """The statement holds all three predicates, for this table, in scopes of their own."""
    sql = "SELECT x FROM s.t WHERE a = 1 UNION ALL SELECT x FROM s.t WHERE b = 2 AND r > 3"
    facts = relation("t", a=5, b=50, r=None)
    assert seq(context(sql, scan("t", filter=filter_text), facts)) == candidate("t", *keys)


@pytest.mark.parametrize("kind", ["json", "xml", "point", "json[]", "polygon"])
def test_RU_19_a_type_without_btree_order_is_no_key(kind: str) -> None:
    plan = scan("t", filter="((t.a = $1) AND (t.d IS NULL))")
    facts = relation("t", a=5, d=(kind, None))
    assert seq(context("SELECT 1 FROM s.t WHERE a = 1 AND d IS NULL", plan, facts)) == candidate(
        "t", "a"
    )
    alone = scan("t", filter="(t.d IS NULL)")
    assert seq(context("SELECT 1 FROM s.t WHERE d IS NULL", alone, facts)) is None


def test_selective_seq_scan_needs_more_than_a_sort_key() -> None:
    facts = relation("t", a=5, o=None)
    ctx = context("SELECT x FROM s.t WHERE a <> 1 ORDER BY o LIMIT 5", scan("t"), facts)
    assert seq(ctx) is None


def test_RU_17_a_parallel_scan_counts_every_process() -> None:
    def ctx(workers: int, rows: float) -> RuleContext:
        inner = scan("t", parallel_aware=True, plan_rows=rows)
        plan = node("Limit", node("Gather", node("Sort", inner), workers_planned=workers))
        return context(
            "SELECT x FROM s.t WHERE a = 1", plan, relation("t", a=5), seq_scan_max_selectivity=0.05
        )

    # 5,000 of 100,000 rows is the limit. The divisor is w + max(0, 1 - 0.3 w).
    for workers, divisor in ((1, 1.7), (2, 2.4), (3, 3.1), (4, 4.0), (8, 8.0)):
        assert seq(ctx(workers, 4_999 / divisor)) == candidate("t", "a"), workers
        assert seq(ctx(workers, 5_010 / divisor)) is None, workers


@pytest.mark.parametrize(
    ("plan", "facts"),
    [
        (scan("t", plan_rows=5_001), {}),
        (scan("t"), {"reltuples": 999.0}),
        (scan("t"), {"reltuples": -1.0}),
        (scan("t", filter=None), {}),
        (scan("t", schema="other"), {}),
        (scan("t").model_copy(update={"node_type": "Index Scan"}), {}),
    ],
    ids=["unselective", "small", "never-analyzed", "no-filter", "other-schema", "index-scan"],
)
def test_selective_seq_scan_abstains(plan: Any, facts: dict[str, float]) -> None:
    assert seq(context("SELECT x FROM s.t WHERE a = 1", plan, relation("t", a=5, **facts))) is None


def test_selective_seq_scan_needs_a_predicate_on_the_scanned_table() -> None:
    join = "SELECT 1 FROM s.t JOIN s.u ON t.id = u.id WHERE {}"
    plan = node("Hash Join", scan("t", total_cost=9_000), scan("u", total_cost=20))
    facts = relation("t", a=5, id=-1), relation("u", b=5, id=-1)
    assert seq(context(join.format("u.b = 1"), plan, *facts)) == candidate("u", "b")
    assert seq(context(join.format("t.a = u.b"), plan, *facts)) is None
    assert seq(context(join.format("lower(t.a) = 'x'"), plan, *facts)) is None
    # Both qualify: the more expensive scan wins.
    assert seq(context(join.format("u.b = 1 AND t.a = 1"), plan, *facts)) == candidate("t", "a")


def test_selective_seq_scan_reads_the_alias_of_a_self_join() -> None:
    sql = "SELECT 1 FROM s.t AS x JOIN s.t AS y ON x.id = y.up WHERE x.a = 1 AND y.b = 2"
    plan = node(
        "Hash Join", scan("t", alias="x", total_cost=9_000), scan("t", alias="y", total_cost=10)
    )
    assert seq(context(sql, plan, relation("t", a=5, b=5, id=-1, up=5))) == candidate("t", "a")


def test_a_column_the_catalog_does_not_know_is_no_key() -> None:
    ctx = context("SELECT x FROM s.t WHERE a = 1 AND ghost = 2", scan("t"), relation("t", a=5))
    assert seq(ctx) == candidate("t", "a")


# --------------------------------------------------------------------------
# function_in_where: RU-33, RU-34
# --------------------------------------------------------------------------


def fn(ctx: RuleContext) -> IndexCandidate | None:
    found = FunctionInWhere().apply(ctx)
    if found is None:
        return None
    assert (found.kind, found.rule_name, found.confidence) == ("index", "function_in_where", 0.85)
    return found.index


LOWER = (function("lower"),)


def test_function_in_where_puts_the_expression_first() -> None:
    facts = relation("t", email=-1, a=5, b=50, c=500)
    ctx = context("SELECT 1 FROM s.t WHERE lower(email) = $1", scan("t"), facts, functions=LOWER)
    assert fn(ctx) == candidate("t", "lower(email)")
    sql = "SELECT 1 FROM s.t WHERE a = 1 AND b = 2 AND c = 3 AND lower(email) = $1"
    ctx = context(sql, scan("t"), facts, functions=LOWER)
    assert fn(ctx) == candidate("t", "lower(email)", "c", "b")


@pytest.mark.parametrize(
    ("where", "functions"),
    [
        ("email = lower($1)", LOWER),
        ("left(email, 3) = $1", (function("left"),)),
        ("lower(email) = $1", ()),
        ("lower(email) = $1", (function("lower", volatility="stable"),)),
        ("lower(email) = $1", (function("lower", volatility="volatile"),)),
        ("lower(email) = $1", (function("lower", arg_type="citext"),)),
        ("lower(email) <> $1", LOWER),
    ],
)
def test_RU_33_function_in_where_abstains(where: str, functions: tuple[Any, ...]) -> None:
    facts = relation("t", email=-1)
    ctx = context(f"SELECT 1 FROM s.t WHERE {where}", scan("t"), facts, functions=functions)
    assert fn(ctx) is None


def test_RU_33_function_in_where_needs_a_seq_scan_of_the_table() -> None:
    plan = scan("t").model_copy(update={"node_type": "Index Scan"})
    facts = relation("t", email=-1)
    ctx = context("SELECT 1 FROM s.t WHERE lower(email) = $1", plan, facts, functions=LOWER)
    assert fn(ctx) is None


def test_RU_34_the_table_comes_from_the_alias_not_from_the_first_relation() -> None:
    ctx = context(
        "SELECT 1 FROM s.first AS f JOIN s.second AS g ON f.id = g.id WHERE lower(g.email) = $1",
        node("Hash Join", scan("first", alias="f"), scan("second", alias="g")),
        relation("first", id=-1, email=-1),
        relation("second", id=-1, email=-1),
        functions=LOWER,
    )
    assert fn(ctx) == candidate("second", "lower(email)")


# --------------------------------------------------------------------------
# join_key_index: RU-26
# --------------------------------------------------------------------------


def join(ctx: RuleContext) -> IndexCandidate | None:
    found = JoinKeyIndex().apply(ctx)
    if found is None:
        return None
    assert (found.kind, found.rule_name, found.confidence) == ("index", "join_key_index", 0.85)
    return found.index


JOIN_SQL = "SELECT 1 FROM s.big AS o JOIN s.small AS c ON o.x = c.y"
BIG = relation("big", x=5, id=-1, reltuples=500_000.0)
SMALL = relation("small", y=5, id=-1, reltuples=50_000.0)


def join_plan(condition: str, *, kind: str = "Hash Join", key: str = "hash_cond") -> PlanNode:
    return node(kind, scan("big", alias="o"), scan("small", alias="c"), **{key: condition})


@pytest.mark.parametrize(
    ("kind", "key"),
    [("Hash Join", "hash_cond"), ("Merge Join", "merge_cond"), ("Nested Loop", "join_filter")],
)
@pytest.mark.parametrize(
    "condition",
    [
        "(o.x = c.y)",
        "(c.y = o.x)",
        "((o.x)::text = (c.y)::text)",
        "((o.x = c.y) AND (o.z <> c.z))",
        "((o.z > 5) AND (o.x = c.y))",
    ],
)
def test_RU_26_two_unindexed_sides_give_the_larger_table(
    kind: str, key: str, condition: str
) -> None:
    ctx = context(JOIN_SQL, join_plan(condition, kind=kind, key=key), BIG, SMALL)
    assert join(ctx) == candidate("big", "x")


@pytest.mark.parametrize(
    "condition",
    [
        "((o.x = ",
        "not sql ' at all",
        "(o.x > c.y)",
        "(o.x = 5)",
        "((o.x = c.y) OR (o.z = c.z))",
        "(lower(o.x) = c.y)",
        "(o.ghost = c.y)",
        "(o.x = o.id)",
    ],
)
def test_RU_26_a_condition_without_a_join_key_gives_nothing(condition: str) -> None:
    """The first two do not parse; none may raise."""
    small = relation("small", index("y"), y=5, reltuples=50_000.0)
    assert join(context(JOIN_SQL, join_plan(condition), BIG, small)) is None


def test_the_other_side_of_a_join_may_be_a_subquery() -> None:
    plan = node(
        "Nested Loop", node("Values Scan"), scan("big", alias="o"), join_filter="(o.x = z.y)"
    )
    assert join(context(JOIN_SQL, plan, BIG, SMALL)) == candidate("big", "x")


@pytest.mark.parametrize(
    ("big", "small", "expected"),
    [
        (index("x"), None, ("small", "y")),
        (index("x", "id"), None, ("small", "y")),
        (index("id", "x"), None, ("big", "x")),
        (index("x", valid=False), None, ("big", "x")),
        (index("x", partial=True), None, ("big", "x")),
        (index("x"), index("y", unique=True), None),
    ],
)
def test_an_indexed_join_key_does_not_qualify(big: Any, small: Any, expected: Any) -> None:
    ctx = context(
        JOIN_SQL,
        join_plan("(o.x = c.y)"),
        relation("big", big, x=5, id=-1, reltuples=500_000.0),
        relation("small", *([small] if small else []), y=5, id=-1, reltuples=50_000.0),
    )
    assert join(ctx) == (candidate(*expected) if expected else None)


def test_a_join_key_needs_a_large_table_and_a_seq_scan() -> None:
    tiny = relation("big", x=5, reltuples=999.0)
    assert join(context(JOIN_SQL, join_plan("(o.x = c.y)"), tiny, SMALL)) == candidate("small", "y")
    indexed = scan("big", alias="o").model_copy(update={"node_type": "Index Scan"})
    plan = node("Hash Join", indexed, scan("small", alias="c"), hash_cond="(o.x = c.y)")
    assert join(context(JOIN_SQL, plan, BIG, SMALL)) == candidate("small", "y")


def test_the_most_expensive_join_wins() -> None:
    inner = join_plan("(o.x = c.y)").model_copy(update={"total_cost": 500.0})
    outer = node(
        "Hash Join", inner, scan("other", alias="t"), hash_cond="(t.k = c.y)", total_cost=900.0
    )
    other = relation("other", k=5, reltuples=900_000.0)
    sql = JOIN_SQL + " JOIN s.other AS t ON t.k = c.y"
    assert join(context(sql, outer, BIG, SMALL, other)) == candidate("other", "k")


# --------------------------------------------------------------------------
# sort_without_index: RU-30
# --------------------------------------------------------------------------


def sort(ctx: RuleContext) -> IndexCandidate | None:
    found = SortWithoutIndex().apply(ctx)
    if found is None:
        return None
    assert (found.kind, found.rule_name, found.confidence) == ("index", "sort_without_index", 0.8)
    return found.index


def sort_plan(
    *keys: str, kind: str = "Sort", cost: float = 5_000.0, below: str = "Seq Scan"
) -> Any:
    under = scan("t").model_copy(update={"node_type": below})
    return node("Limit", node(kind, under, sort_key=keys, total_cost=cost))


SORTED = relation("t", a=5, o=None, label=None)


@pytest.mark.parametrize(
    ("keys", "expected"),
    [
        (("t.o",), "o"),
        (("t.o DESC",), "o desc"),
        (("t.o DESC NULLS FIRST",), "o desc"),
        (('t.o COLLATE "C"',), None),
        (("t.o DESC NULLS LAST",), None),
        (("t.o NULLS FIRST",), None),
        (("t.o", "t.a"), "o"),
        (("(lower(t.label))",), "lower(label)"),
        (("(lower(t.label)) DESC",), "lower(label) desc"),
        (("(upper(t.label))",), None),  # not known to be immutable
        (("((t.o || 'x'::text))",), None),
        (("(count(*)) DESC",), None),
        (("other.o",), None),
        (("t.ghost",), None),
        (("t.o ' broken",), None),
        ((), None),
    ],
)
def test_the_first_sort_key_decides(keys: tuple[str, ...], expected: str | None) -> None:
    ctx = context("SELECT 1 FROM s.t ORDER BY o", sort_plan(*keys), SORTED, functions=LOWER)
    assert sort(ctx) == (candidate("t", expected) if expected else None)


def test_a_sort_key_follows_the_equality_keys() -> None:
    ctx = context(
        "SELECT 1 FROM s.t WHERE a = $1 AND o > $2 ORDER BY o DESC", sort_plan("t.o DESC"), SORTED
    )
    assert sort(ctx) == candidate("t", "a", "o desc")


def test_a_recheck_condition_counts_as_applied() -> None:
    """A bitmap scan tests its index condition again: it stands in Recheck Cond, not in Filter."""
    bitmap = scan("t", filter=None, recheck_cond="(t.a = $1)")
    plan = node(
        "Sort",
        bitmap.model_copy(update={"node_type": "Bitmap Heap Scan"}),
        sort_key=("t.o",),
        total_cost=5_000.0,
    )
    ctx = context("SELECT 1 FROM s.t WHERE a = $1 ORDER BY o", plan, SORTED)
    assert sort(ctx) == candidate("t", "a", "o")


@pytest.mark.parametrize(
    ("change", "fires"),
    [
        ({}, True),
        ({"below": "Bitmap Heap Scan"}, True),
        ({"kind": "Incremental Sort"}, False),
        ({"cost": 999.0}, False),
        ({"cost": 1_000.0}, True),
        ({"below": "Index Scan"}, False),
    ],
    ids=str,
)
def test_RU_30_which_sorts_count(change: dict[str, Any], fires: bool) -> None:
    ctx = context("SELECT 1 FROM s.t ORDER BY o", sort_plan("t.o", **change), SORTED)
    assert sort(ctx) == (candidate("t", "o") if fires else None)


# --------------------------------------------------------------------------
# select_star_wide_table: RU-36
# --------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("projection", "columns", "fires"),
    [("*", 21, True), ("*", 20, False), ("t.*", 24, True), ("a, b", 24, False)],
)
def test_RU_36_select_star_counts_the_output_columns(
    projection: str, columns: int, fires: bool
) -> None:
    plan = scan("t", output=tuple(f"c{k}" for k in range(columns)))
    found = SelectStarWideTable().apply(context(f"SELECT {projection} FROM s.t", plan))
    assert (found is not None) is fires
    if found is not None:
        assert (found.kind, found.index, found.sql, found.confidence) == (
            "rewrite",
            None,
            None,
            0.7,
        )
        assert found.rule_name == "select_star_wide_table"
        assert f"puts out {columns} columns" in found.rationale


# --------------------------------------------------------------------------
# n_plus_one: a traffic rule
# --------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("sql", "calls", "fires"),
    [
        ("SELECT a FROM s.t WHERE a = 1", 10, True),
        ("SELECT a FROM s.t WHERE a = 1", 9, False),
        ("SELECT a FROM s.t WHERE a = 1", None, False),
        ("INSERT INTO s.t (a) VALUES (1)", 50, False),
    ],
)
def test_RU_37_RU_38_RU_41_repeated_selects_of_one_request(
    sql: str, calls: int | None, fires: bool
) -> None:
    result = run_rules(context(sql, None, request_calls=calls))
    assert result.failures == ()
    if not fires:
        assert result.suggestions == ()
        return
    [suggestion] = result.suggestions
    assert (suggestion.rule_name, suggestion.kind, suggestion.index, suggestion.confidence) == (
        "n_plus_one",
        "rewrite",
        None,
        0.75,
    )
    assert "10 times" in suggestion.rationale


def test_the_n_plus_one_limit_is_a_setting() -> None:
    ctx = context("SELECT a FROM s.t", None, request_calls=3, n_plus_one_min_calls=3)
    assert [s.rule_name for s in run_rules(ctx).suggestions] == ["n_plus_one"]


# --------------------------------------------------------------------------
# Every default rule
# --------------------------------------------------------------------------


def test_every_rule_abstains_without_a_plan() -> None:
    ctx = context("SELECT * FROM s.t WHERE a = 1", None, relation("t", a=5))
    assert run_rules(ctx) == RuleResult(suggestions=(), failures=())


def test_RU_10_the_six_rules_are_new_objects_each_time() -> None:
    first, second = default_rules(), default_rules()
    assert [r.name for r in first] == [
        "selective_seq_scan",
        "join_key_index",
        "sort_without_index",
        "function_in_where",
        "select_star_wide_table",
        "n_plus_one",
    ]
    assert [r.name for r in first] == [r.name for r in second]
    assert not {id(r) for r in first} & {id(r) for r in second}


def test_PV_13_sqlglot_never_sees_a_literal_of_a_plan(monkeypatch: pytest.MonkeyPatch) -> None:
    secret = "zqsecret"
    ctx = context(
        "SELECT * FROM s.t JOIN s.u ON t.id = u.id WHERE t.a = $1 AND lower(u.b) = $2 ORDER BY t.o",
        node(
            "Sort",
            node(
                "Hash Join",
                scan("t", filter=f"(t.a = '{secret}'::text)", output=(f"'{secret}'::text",)),
                scan("u", filter=f"(lower(u.b) = '{secret}'::text)"),
                hash_cond=f"((t.id = u.id) AND (t.x <> '{secret}'))",
            ),
            sort_key=(f"(t.o || '{secret}'::text)",),
        ),
        relation("t", id=-1, a=5, o=None),
        relation("u", id=-1, b=5),
        functions=LOWER,
    )
    seen: list[str] = []
    for name in ("parse_one", "parse", "tokenize"):
        real = getattr(sqlglot, name)

        def _spy(sql: str, *args: Any, _real: Any = real, **kwargs: Any) -> Any:
            seen.append(sql)
            return _real(sql, *args, **kwargs)

        monkeypatch.setattr(sqlglot, name, _spy)
    result = run_rules(ctx)
    assert result.suggestions
    assert result.failures == ()
    assert [text for text in seen if secret in text] == []
    assert secret not in repr(result)


def test_PV_14_no_rationale_quotes_a_literal() -> None:
    """Every rule fires on a plan whose expressions all hold a value."""
    value = "'zqsecret'::text"
    wide = (*(f"t.c{k}" for k in range(24)), value)
    plan = node(
        "Sort",
        node(
            "Hash Join",
            scan("t", filter=f"((a = {value}) AND (lower(b) = {value}))", output=wide),
            scan("u", filter=f"(x <> {value})"),
            hash_cond=f"((t.k = u.k) AND (t.b <> {value}))",
        ),
        sort_key=("t.o", value),
        output=wide,
    )
    ctx = context(
        "SELECT * FROM s.t JOIN s.u ON t.k = u.k WHERE t.a = $1 AND lower(t.b) = $2 ORDER BY t.o",
        plan,
        relation("t", a=-1, b=5, k=5, o=None),
        relation("u", k=5, x=5),
        functions=LOWER,
    )
    rules = [rule for rule in default_rules() if rule.name != "n_plus_one"]  # it reads no plan
    advice = [rule.apply(ctx) for rule in rules]
    assert [a.rule_name for a in advice if a is not None] == [r.name for r in rules]
    for suggestion_ in advice:
        assert suggestion_ is not None
        assert "zqsecret" not in suggestion_.rationale
