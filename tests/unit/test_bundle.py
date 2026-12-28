"""Spec 08 section 19.7: the envelope validator and the scan.

Cases P-01 to P-03, P-06, P-08 to P-10, P-14, P-22, P-24, P-26, P-28, P-35 and P-36. The oracle is
the contract's own fixtures: each broken file breaks one rule.
"""

from __future__ import annotations

import base64
import copy
import json
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from bundle_json import (
    BundleError,
    check_files,
    check_parity,
    check_sizes,
    load_strict,
    scan,
    validate_envelope,
    write_rule5,
)

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "evidence-bundle"
VALID: Any = load_strict((FIXTURES / "slowquery.valid.json").read_bytes())
CANARY = "canary-3f9a7c1e-not-a-secret"
ENV = {"SHOWCASE_CANARY": CANARY}

# The sub-rule of contract 9.2.1 that each P-28 fixture breaks.
SUB_RULES = {
    "case-order": "28a",
    "lab-label": "28b",
    "request-label": "28b",
    "n-plus-one-calls": "28c",
    "n-plus-one-has-plan": "28c",
    "not-applicable-index": "28d",
    "not-applicable-with-costs": "28d",
    "two-verified": "28d",
    "verified-with-reason": "28d",
    "finding-index-wrong": "28e",
    "hypopg-null-with-costs": "28e",
    "hypopg-without-costs": "28e",
    "ddl-without-verified": "28f",
    "plan-after-without-ddl": "28f",
    "after-median-not-lower": "28g",
    "honest-refusal-verified": "28g",
    "join-key-country-reason": "28g",
    "fingerprint-id": "28h",
    "index-null-on-index-kind": "28h",
    "parameter-not-synthetic": "28h",
    "timing-runs-29": "28h",
    "first-seen-differs": "28i",
}
BROKEN = [
    path
    for path in sorted(FIXTURES.glob("[PC]-*.slowquery.*.json"))
    if not path.name.startswith(("P-06.", "P-14."))
]


def test_P_01_the_valid_bundle_passes() -> None:
    validate_envelope(VALID)
    scan((FIXTURES / "slowquery.valid.json").read_text(encoding="utf-8"), ENV)


@pytest.mark.parametrize("path", BROKEN, ids=lambda path: path.stem)
def test_each_broken_bundle_fails_with_its_case(path: Path) -> None:
    with pytest.raises(BundleError) as caught:
        validate_envelope(load_strict(path.read_bytes()))
    case, _, what, _ = path.name.split(".")
    if case == "C-05":  # the consumer's case for a closed shape; here it is the case's own rule
        assert (caught.value.case_id, caught.value.item[:3]) == ("P-28", "28h")
        return
    assert caught.value.case_id == case
    if case == "P-28":
        assert caught.value.item.startswith(f"{SUB_RULES[what]}: "), caught.value.item


def test_the_fixtures_cover_every_sub_rule() -> None:
    names = {path.name.split(".")[2] for path in BROKEN if path.name.startswith("P-28.")}
    assert names == set(SUB_RULES)
    assert set(SUB_RULES.values()) == {f"28{letter}" for letter in "abcdefghi"}


def changed(change: Callable[[Any], object]) -> Any:
    bundle = copy.deepcopy(VALID)
    change(bundle)
    return bundle


def case(bundle: Any, name: str) -> Any:
    [found] = [c for c in bundle["payload"]["cases"] if c["id"] == name]
    return found


def expect(bundle: Any, case_id: str, item: str = "") -> None:
    with pytest.raises(BundleError) as caught:
        validate_envelope(bundle)
    assert caught.value.case_id == case_id, caught.value
    assert item in caught.value.item


# ---------------------------------------------------------------------------
# The top level (P-06, P-09, P-35, P-36)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("change", "case_id", "item"),
    [
        ({"schema": "muizz.showcase/2"}, "P-35", "schema"),
        ({"package": "feathers-cli"}, "P-35", "package"),
        ({"repository": "someone/slowquery-detective"}, "P-35", "repository"),
        ({"commit": "0123"}, "P-35", "commit"),
        ({"commit": "ABCDEF0123456789abcdef0123456789abcdef01"}, "P-35", "commit"),
        ({"ci_run_url": "https://github.com/x/y/actions/runs/1"}, "P-35", "ci_run_url"),
        ({"ci_run_url": "https://github.com/Abdul-Muizz1310/slowquery-detective/actions/runs/"},
         "P-35", "ci_run_url"),
        ({"built_at": "2026-12-06T14:03:09"}, "P-06", "built_at"),
        ({"built_at": "2026-12-06T14:03Z"}, "P-06", "built_at"),
        ({"built_at": "2026-02-30T14:03:09Z"}, "P-06", "built_at"),
        ({"tag": "0.3.0rc1"}, "P-09", "tag"),
        ({"tag": "v0.3.0"}, "P-09", "tag"),
        ({"version": "0.3"}, "P-09", "version"),
        ({"tools": {"python": "3.12.1"}}, "P-35", "tools.uv"),
        ({"tools": {"python": "3.12.1", "uv": "1", "node": "2"}}, "P-35", "tools.node"),
        ({"engine_settings": {}}, "P-35", "engine_settings."),
        ({"extra": 1}, "P-35", "extra"),
        ({"files": []}, "P-36", "files"),
    ],
)  # fmt: skip
def test_P_35_the_top_level_fields(change: dict[str, Any], case_id: str, item: str) -> None:
    expect(VALID | change, case_id, item)


@pytest.mark.parametrize(
    ("change", "case_id", "item"),
    [
        (lambda b: b["engines"].pop("asyncpg"), "P-35", "engines.asyncpg"),
        (lambda b: b["engines"].update(httpx="1"), "P-35", "engines.httpx"),
        (lambda b: b["engines"].update(sqlglot=None), "P-35", "engines.sqlglot"),
        (lambda b: b["engine_settings"].update(jit=True), "P-35", "engine_settings.jit"),
        (lambda b: b["machine"].update(cores="4"), "P-35", "machine.cores"),
        (lambda b: b["machine"].pop("label"), "P-35", "machine.label"),
        (lambda b: b.pop("tools"), "P-35", "tools"),
        (lambda b: b["payload"].update(kind="feathers"), "P-35", "payload.kind"),
        (lambda b: b["payload"].update(library_version="0.3.0"), "P-35", "library_version"),
        (lambda b: b["payload"].update(more=1), "P-35", "payload.more"),
        (lambda b: b["files"][0].update(media_type="application/x"), "P-36", "media_type"),
        (lambda b: b["files"][0].update(bytes="258"), "P-36", "bytes"),
        (lambda b: b["files"][0].update(sha256="x"), "P-36", "sha256"),
        (lambda b: b["files"][0].update(path="other.whl"), "P-36", "path"),
        (lambda b: b["files"].append(b["files"][0]), "P-36", "files"),
        (lambda b: b["files"][0].update(extra=1), "P-36", "extra"),
    ],
)
def test_P_35_P_36_the_nested_fields(
    change: Callable[[Any], object], case_id: str, item: str
) -> None:
    expect(changed(change), case_id, item)


def test_hypopg_may_be_absent_from_the_engines() -> None:
    validate_envelope(changed(lambda b: b["engines"].update(hypopg=None)))


# ---------------------------------------------------------------------------
# The cases (P-02, P-28)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "name",
    [
        "selective_seq_scan",
        "composite",
        "join_key",
        "n_plus_one",
        "function_index",
        "honest_refusal",
    ],
)
def test_P_02_each_mandatory_case(name: str) -> None:
    def drop(bundle: Any) -> None:
        bundle["payload"]["cases"].remove(case(bundle, name))

    expect(changed(drop), "P-02", name)


def test_the_optional_case_may_be_missing() -> None:
    validate_envelope(changed(lambda b: b["payload"]["cases"].pop()))


@pytest.mark.parametrize(
    ("name", "change", "item"),
    [
        ("in_list_collapse", lambda c: c.update(id="composite"), "28a"),
        ("in_list_collapse", lambda c: c.update(id="Bad-Id"), "28"),
        ("composite", lambda c: c["timings"]["method"].update(statistic="mean"), "28b"),
        ("composite", lambda c: c["timings"]["method"].update(client="psycopg 3"), "28b"),
        ("n_plus_one", lambda c: c.update(timings=None, hypopg={}), "28"),
        ("n_plus_one", lambda c: c.update(request=None), "28c"),
        ("n_plus_one", lambda c: c["catalog_facts"].update(relations=[{}]), "28"),
        ("composite", lambda c: c.update(request={"request_label": "x", "calls": 1}), "28c"),
        ("composite", lambda c: c["hypopg"].update(est_cost_before="9811.0"), "28e"),
        ("composite", lambda c: c.update(est_cost_after_real_index=None), "28f"),
        ("composite", lambda c: c.update(plan_after_create_index=None), "28f"),
        ("composite", lambda c: c["timings"].update(after_us=None), "28f"),
        ("composite", lambda c: c.update(timings=None), "28f"),
        ("in_list_collapse", lambda c: c.update(timings={}), "28"),
        ("selective_seq_scan", lambda c: c["rows"].update({"lab.customers": 10}), "28g"),
        ("selective_seq_scan", lambda c: c["plan_before"]["Plan"].update({"Plan Rows": 2}), "28g"),
        ("selective_seq_scan",
         lambda c: c["plan_after_create_index"]["Plan"].update({"Node Type": "Seq Scan"}), "28g"),
        ("selective_seq_scan", lambda c: c["rule_findings"].clear(), "28g"),
        ("composite", lambda c: c["rule_findings"][0]["index"]["keys"].pop(), "28g"),
        ("function_index",
         lambda c: c["rule_findings"][0]["index"]["keys"][0].update(function=None), "28g"),
        ("join_key", lambda c: c["rule_findings"].pop(0), "28g"),
        ("honest_refusal", lambda c: c["rule_findings"].clear(), "28g"),
        ("in_list_collapse", lambda c: c["rule_findings"].append({}), "28"),
        ("composite", lambda c: c["parameters"][0].update(position=2), "28h"),
        ("composite", lambda c: c["parameters"][0].update(value=5), "28h"),
        ("composite", lambda c: c["fingerprint"].update(scheme="2"), "28h"),
        ("composite", lambda c: c["fingerprint"].update(scheme=1), "28h"),
        ("composite", lambda c: c["fingerprint"].update(extra=1), "28h"),
        ("composite", lambda c: c["findings"][0].update(sql=None), "28h"),
        ("composite", lambda c: c["findings"][0].update(source="human"), "28h"),
        ("composite", lambda c: c["findings"][0].update(rule_name="Bad Name"), "28h"),
        ("composite", lambda c: c.update(plan_before={"plan": {}}), "28h"),
        ("composite", lambda c: c.update(plan_before=None), "28h"),
        ("composite", lambda c: c.pop("title"), "28h"),
        ("composite", lambda c: c.update(title="two\nlines"), "28h"),
        ("composite", lambda c: c["timings"]["before_us"].update(median_us=-1), "28h"),
        ("composite", lambda c: c["hypopg"].update(est_cost_before="09.0"), "28h"),
        ("composite", lambda c: c["findings"][0].update(first_seen="2026-12-06T14:03:10Z"), "28i"),
    ],
)  # fmt: skip
def test_P_28_a_case_with(name: str, change: Callable[[Any], object], item: str) -> None:
    expect(changed(lambda b: change(case(b, name))), "P-28", item)


def test_P_28_the_one_optional_case_comes_last_and_may_be_absent() -> None:
    def add(bundle: Any, name: str, at: int) -> None:
        extra = copy.deepcopy(case(bundle, "in_list_collapse"))
        extra["id"] = name
        bundle["payload"]["cases"].insert(at, extra)

    validate_envelope(changed(lambda b: b["payload"]["cases"].pop()))
    expect(changed(lambda b: add(b, "zzz_invented", 7)), "P-28", "28a")  # no case of the contract
    expect(
        changed(lambda b: b["payload"]["cases"].insert(0, b["payload"]["cases"].pop())),
        "P-28",
        "28a",
    )
    expect(changed(lambda b: add(b, "in_list_collapse", 7)), "P-28", "28a")


def _without_evidence(c: Any) -> None:
    """A verdict without the costs that HypoPG gave."""
    c["findings"][0]["verification"].update(est_cost_before=None, est_cost_after=None)
    c["hypopg"] = None


def test_P_10_a_verified_index_has_its_evidence() -> None:
    expect(
        changed(lambda b: _without_evidence(case(b, "function_index"))), "P-10", "function_index"
    )


def test_P_28_a_refusal_builds_nothing() -> None:
    """A second finding must not turn the honest refusal into a success."""

    def change(bundle: Any) -> None:
        refusal, built = case(bundle, "honest_refusal"), case(bundle, "composite")
        extra = copy.deepcopy(built["findings"][0])
        refusal["rule_findings"].append(copy.deepcopy(built["rule_findings"][0]))
        refusal["findings"].append(extra)
        refusal["hypopg"] = copy.deepcopy(built["hypopg"]) | {"finding_index": 1}
        refusal["timings"] = copy.deepcopy(built["timings"])
        for key in ("ddl_executed", "plan_after_create_index", "est_cost_after_real_index"):
            refusal[key] = copy.deepcopy(built[key])

    expect(changed(change), "P-28", "28g: honest_refusal")


def test_P_28_the_in_list_case_has_no_finding() -> None:
    def change(bundle: Any) -> None:
        source, target = case(bundle, "composite"), case(bundle, "in_list_collapse")
        for key in ("rule_findings", "findings", "hypopg", "timings", "ddl_executed",
                    "plan_after_create_index", "est_cost_after_real_index"):  # fmt: skip
            target[key] = copy.deepcopy(source[key])

    expect(changed(change), "P-28", "28g: in_list_collapse")


def test_P_28_each_finding_comes_from_a_rule_finding() -> None:
    def rename(bundle: Any) -> None:
        case(bundle, "composite")["findings"][0]["rule_name"] = "another_rule"

    expect(changed(rename), "P-28", "28h: composite: findings[0].rule_name")


def test_P_23_the_keys_are_sorted() -> None:
    """The contract's rule 7, also inside a plan."""
    expect(dict(reversed(VALID.items())), "P-23")

    def deep(bundle: Any) -> None:
        plan = case(bundle, "composite")["plan_before"]
        plan["Plan"] = dict(reversed(plan["Plan"].items()))

    expect(changed(deep), "P-23", "Plan")


@pytest.mark.parametrize(
    "dec", ["9e-1", "nine", "1", "1.", ".5", "+1.0", "01.0", "1.0 ", "NaN", "-", "", 1]
)
def test_a_dec_has_one_form(dec: object) -> None:
    expect(
        changed(lambda b: case(b, "composite")["rule_findings"][0].update(confidence=dec)),
        "P-28",
        "28h: composite: rule_findings[0].confidence",
    )


# ---------------------------------------------------------------------------
# Files, sizes, engines (P-03, P-08, P-24)
# ---------------------------------------------------------------------------


def test_P_03_each_file_is_the_one_listed() -> None:
    data = base64.b64decode((FIXTURES / "wheel.slowquery.valid.whl.b64").read_bytes())
    name = VALID["files"][0]["path"]
    check_files(VALID, {name: data})
    for files in ({name: data + b"x"}, {name: data[:-1] + b"x"}, {}, {name: data, "more": b""}):
        with pytest.raises(BundleError) as caught:
            check_files(VALID, files)
        assert caught.value.case_id == "P-03"


def test_P_08_the_ceilings() -> None:
    check_sizes(b"x" * 1_500_000, b"y" * 500_000)
    for envelope, docs in ((1_500_001, 0), (1_000_000, 1_000_001)):
        with pytest.raises(BundleError) as caught:
            check_sizes(b"x" * envelope, b"y" * docs)
        assert caught.value.case_id == "P-08"


def test_P_24_the_parity_engines_are_the_pinned_ones() -> None:
    pins: Any = load_strict((FIXTURES / "runtime-pins.slowquery.valid.json").read_bytes())
    check_parity(VALID, pins)
    for engine in ("pydantic", "sqlglot"):
        with pytest.raises(BundleError) as caught:
            check_parity(changed(lambda b, e=engine: b["engines"].update({e: "1.0.0"})), pins)  # type: ignore[misc]
        assert (caught.value.case_id, engine in caught.value.item) == ("P-24", True)


# ---------------------------------------------------------------------------
# The scan (P-14, P-26)
# ---------------------------------------------------------------------------


def test_P_14_the_canary_in_a_plan() -> None:
    text = (FIXTURES / "P-14.slowquery.s7-canary-in-plan.json").read_text(encoding="utf-8")
    validate_envelope(load_strict(text.encode()))  # its shape is right: only the scan sees it
    with pytest.raises(BundleError) as caught:
        scan(text, ENV)
    assert (caught.value.case_id, caught.value.item) == ("P-14", "S-7")


@pytest.mark.parametrize(
    ("text", "pattern"),
    [
        ("postgresql://app:hunter2@db.example.com/x", "S-1"),
        ("redis+tls://u:p@h", "S-1"),
        ("redis://:hunter2@cache.example.com", "S-1"),  # no user name
        ("postgresql://app:hun/ter2@db.example.com/x", "S-1"),  # a password that is not encoded
        ("postgresql://app:hun@ter2@db.example.com/x", "S-1"),
        ("postgresql://user:pass@h,postgresql://app:hun/ter2@h", "S-1"),
        ("eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0NSJ9.sig", "S-2"),
        ("prefix-eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0NSJ9.sig", "S-2"),
        ("1.eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0NSJ9.", "S-2"),
        ("Authorization: Bearer abcdefghij0123456789", "S-3"),
        ("-----BEGIN RSA PRIVATE KEY-----", "S-4"),
        ("-----BEGIN PRIVATE KEY-----", "S-4"),
        ("see /home/someone/x", "S-5"),
        ("see /Users/someone/x", "S-5"),
        ("in /opt/runner/work", "S-5"),
        ('"C:\\\\x"', "S-5"),
        ("at /srv/ci-home/x", "S-5"),
        ("at /mnt/work-tmp/x", "S-5"),
        ("a value-of-the-token here", "S-6"),
        ("a url-of-the-database here", "S-6"),
        (CANARY, "S-7"),
        (json.dumps({"Filter": f"(note = '{CANARY}'::text)"}), "S-7"),
    ],
)
def test_P_14_the_scan_finds(text: str, pattern: str) -> None:
    env = ENV | {
        "HOME": "/srv/ci-home",
        "RUNNER_TEMP": "/mnt/work-tmp",
        "MY_API_TOKEN": "value-of-the-token",
        "database_url": "url-of-the-database",
    }
    with pytest.raises(BundleError) as caught:
        scan(f"text {text} text", env)
    assert (caught.value.case_id, caught.value.item) == ("P-14", pattern)
    assert text not in str(caught.value)


@pytest.mark.parametrize(
    "text",
    [
        "postgresql://user:pass@host/db",  # P-26
        "postgresql://user:password@host/db",
        "https://example.com/a:b@c",
        "Bearer <token>",
        "a short one",
        "SLOWQUERY_LLM_API_KEY",
        "/homes and /user/x",
    ],
)
def test_P_26_the_scan_lets_examples_pass(text: str) -> None:
    scan(text, ENV | {"A_TOKEN": "short", "HOME": "/", "PLAIN": "a short one"})


@pytest.mark.parametrize(
    "value", ['quo"ted-value', "back\\slash-value", "two\nlines-value", "käse-value"]
)
@pytest.mark.parametrize(
    ("name", "pattern"), [("MY_TOKEN", "S-6"), ("HOME", "S-5"), ("SHOWCASE_CANARY", "S-7")]
)
@pytest.mark.parametrize("ascii_only", [True, False])
@pytest.mark.parametrize("as_key", [True, False])
def test_P_14_a_value_that_json_writes_in_another_way(
    value: str, name: str, pattern: str, ascii_only: bool, as_key: bool
) -> None:
    inside = f"a {value} b"
    document = {"cases": [{inside: 1} if as_key else {"note": inside}]}
    with pytest.raises(BundleError) as caught:
        scan(json.dumps(document, ensure_ascii=ascii_only), ENV | {name: value})
    assert (caught.value.case_id, caught.value.item) == ("P-14", pattern)


def test_P_14_a_password_that_json_writes_in_another_way() -> None:
    with pytest.raises(BundleError, match="S-1"):
        scan(json.dumps({"url": 'redis://:hun"t/er2@cache.example.com'}), ENV)


def test_P_14_the_space_around_a_secret_is_not_part_of_it() -> None:
    with pytest.raises(BundleError, match="S-6"):
        scan("a value-of-the-token here", ENV | {"MY_TOKEN": "value-of-the-token\n"})


@pytest.mark.parametrize("run", ["x", "eyJ", "a.", "Bearer ", "a://b:", "a://b:@"])
def test_P_14_the_time_of_a_scan_grows_with_the_text(run: str) -> None:
    """A megabyte of one word took minutes: each letter could start a scheme."""
    text = run * (1_000_000 // len(run))
    start = time.perf_counter()
    scan(text, ENV)
    assert time.perf_counter() - start < 2.0


def test_P_14_two_strings_are_not_one_url() -> None:
    scan(json.dumps({"home": "https://example.com", "mail": "a:b@c"}), ENV)


def test_P_14_a_scan_without_a_canary_is_no_scan() -> None:
    with pytest.raises(BundleError, match="SHOWCASE_CANARY"):
        scan("text", {})


def test_the_validator_accepts_what_the_writer_writes() -> None:
    validate_envelope(load_strict(write_rule5(VALID)))
    for value in ([], None, "text", 5):
        with pytest.raises(BundleError):
            validate_envelope(value)  # type: ignore[arg-type]
