"""Spec 08 section 19.6: the bundle encoder and the browser entry (P-37, P-38, SH-10, API-30, PK-18)."""

from __future__ import annotations

import inspect
import json
import os
import subprocess
import sys
import textwrap
from collections.abc import Callable
from datetime import datetime
from pathlib import Path
from typing import Any

import pytest

import slowquery_detective.core.entry as entry
from slowquery_detective.core import (
    BROWSER_API,
    FINGERPRINT_SCHEME,
    CatalogFacts,
    ColumnFacts,
    IndexCandidate,
    IndexKey,
    RelationFacts,
    Suggestion,
    bundle_value,
    core_json_schema,
    default_rules,
    fingerprint,
    fingerprint_v1,
    parse_plan,
    replay_json,
    run_rules,
    versions_json,
)
from slowquery_detective.core.bundle import canonical_json
from slowquery_detective.core.rules.base import RuleContext, RuleSettings
from tests.schema_files import assert_schema_file

ROOT = Path(__file__).resolve().parents[3]
FIXTURES = ROOT / "tests" / "fixtures" / "evidence-bundle"
ENTRIES = sorted(FIXTURES.glob("entry.*.json"))
SECRET = "zqsecret"


def fixture(name: str) -> Any:
    return json.loads((FIXTURES / name).read_text(encoding="utf-8"))


# ---------------------------------------------------------------------------
# P-38: the encoder
# ---------------------------------------------------------------------------

VECTORS = fixture("encoder.json")


@pytest.mark.parametrize("vector", VECTORS["floats"], ids=lambda v: v["input"])
def test_P_38_floats_become_decimal_text(vector: dict[str, str | None]) -> None:
    value = float(str(vector["input"]))
    if vector["output"] is None:
        with pytest.raises(ValueError):
            bundle_value(value)
    else:
        assert bundle_value(value) == vector["output"]
        assert float(vector["output"]) == value


@pytest.mark.parametrize("vector", VECTORS["datetimes"], ids=lambda v: v["input"])
def test_P_38_datetimes_become_utc_seconds(vector: dict[str, str | None]) -> None:
    value = datetime.fromisoformat(str(vector["input"]))
    if vector["output"] is None:
        with pytest.raises(ValueError):
            bundle_value(value)
    else:
        assert bundle_value(value) == vector["output"]


@pytest.mark.parametrize("vector", VECTORS["plans"], ids=["root", "nested"])
def test_P_38_plans_are_encoded_inside(vector: dict[str, str]) -> None:
    encoded = bundle_value(json.loads(vector["input"]))
    assert encoded == json.loads(vector["output"])
    assert canonical_json(encoded) == vector["output"]


def test_P_38_library_objects_and_everything_else() -> None:
    suggestion = Suggestion(
        kind="index",
        rule_name="r",
        source="rules",
        rationale="x",
        confidence=0.9,
        index=IndexCandidate(schema_name="s", table="t", keys=(IndexKey(column="a"),)),
    )
    assert bundle_value((suggestion, True, 3, None, "é")) == [
        {
            "kind": "index",
            "rule_name": "r",
            "source": "rules",
            "rationale": "x",
            "confidence": "0.9",
            "index": {
                "schema_name": "s",
                "table": "t",
                "keys": [{"column": "a", "function": None, "descending": False}],
            },
        },
        True,
        3,
        None,
        "é",
    ]
    for unknown in (object(), {1: 2}, {1, 2}, b"x"):
        with pytest.raises(TypeError):
            bundle_value(unknown)


# ---------------------------------------------------------------------------
# P-37: canonical JSON and the entry's envelopes
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("path", ENTRIES, ids=lambda path: path.stem)
def test_P_37_canonical_json_reproduces_each_output(path: Path) -> None:
    output = json.loads(path.read_text(encoding="utf-8"))["output"]
    assert canonical_json(json.loads(output)) == output


def test_canonical_json_is_rule_6() -> None:
    value = {"b": [1, {}, []], "a": 'q"\\\n\t\x01\x7fé\u2028', "B": None, "é": True}
    assert canonical_json(value) == (
        '{"B":null,"a":"q\\"\\\\\\n\\t\\u0001\x7fé\u2028","b":[1,{},[]],"é":true}'
    )
    for bad in (1.0, [0.5], {"a": {"b": float("nan")}}):
        with pytest.raises(ValueError):
            canonical_json(bad)  # type: ignore[arg-type]


REPLAYS = [p for p in ENTRIES if ".replay." in p.name]


@pytest.mark.parametrize("path", REPLAYS, ids=lambda path: path.stem)
def test_P_37_the_entry_answers_in_the_shape_of_the_fixture(path: Path) -> None:
    """The values in the fixtures are synthetic; the envelope and the keys are not."""
    case = json.loads(path.read_text(encoding="utf-8"))
    expected, got = json.loads(case["output"]), json.loads(replay_json(case["input"]))
    assert set(got) == set(expected)
    assert (got["api"], got["ok"]) == (1, expected["ok"])
    assert canonical_json(got) == replay_json(case["input"])
    if expected["ok"]:
        assert got["error"] is None
        assert set(got["fingerprint"]) == set(expected["fingerprint"])
        for finding in got["rule_findings"]:
            assert set(finding) == {
                "kind", "rule_name", "source", "rationale", "confidence", "index",
            }  # fmt: skip
    else:
        assert (got["fingerprint"], got["rule_findings"]) == (None, None)
        assert set(got["error"]) == {"message", "source"}
        assert got["error"]["source"] == expected["error"]["source"]
        assert "\n" not in got["error"]["message"]


PLAN = {
    "Plan": {
        "Node Type": "Seq Scan",
        "Schema": "lab",
        "Relation Name": "customers",
        "Alias": "customers",
        "Startup Cost": "0.0",
        "Total Cost": "1042.0",
        "Plan Rows": 1,
        "Plan Width": 40,
        "Filter": "(email = $1)",
    }
}
FACTS = {
    "functions": [],
    "relations": [
        {
            "schema_name": "lab",
            "name": "customers",
            "reltuples": "50000.0",
            "relpages": 417,
            "columns": [{"name": "email", "type": "text", "n_distinct": "-1.0"}],
            "indexes": [],
        }
    ],
}
SQL = "SELECT id FROM lab.customers WHERE email = $1"


def replay(**changes: Any) -> dict[str, Any]:
    given = {"sql": SQL, "plan": PLAN, "catalog_facts": FACTS, "request_calls": None} | changes
    result: dict[str, Any] = json.loads(
        replay_json(json.dumps({k: v for k, v in given.items() if v is not ...}))
    )
    assert set(result) == {"api", "ok", "error", "fingerprint", "rule_findings"}
    assert result["api"] == BROWSER_API == 1
    assert result["ok"] is (result["error"] is None)
    return result


def test_replay_equals_run_rules() -> None:
    fp = fingerprint(SQL)
    facts = CatalogFacts(
        relations=(
            RelationFacts(
                schema_name="lab",
                name="customers",
                reltuples=50_000,
                relpages=417,
                columns=(ColumnFacts(name="email", type="text", n_distinct=-1),),
                indexes=(),
            ),
        )
    )
    expected = run_rules(
        RuleContext(
            fingerprint_id=fp.id,
            canonical_sql=fp.canonical_sql,
            kind=fp.kind,
            query=fp.query,
            plan=parse_plan(PLAN),
            catalog=facts,
            request_calls=None,
            settings=RuleSettings(),
        ),
        default_rules(),
    ).suggestions
    assert [s.rule_name for s in expected] == ["selective_seq_scan"]
    result = replay()
    assert result["rule_findings"] == bundle_value(expected)
    assert result["fingerprint"] == {
        "id": fp.id,
        "scheme": FINGERPRINT_SCHEME,
        "canonical_sql": fp.canonical_sql,
    }
    assert fingerprint_v1(fp).model_dump() == result["fingerprint"]


def test_replay_without_a_plan_runs_the_traffic_rule() -> None:
    facts = {"functions": [], "relations": []}
    result = replay(plan=None, catalog_facts=facts, request_calls=25)
    [finding] = result["rule_findings"]
    assert (finding["rule_name"], finding["index"], finding["confidence"]) == (
        "n_plus_one",
        None,
        "0.75",
    )
    assert replay(plan=None, catalog_facts=facts)["rule_findings"] == []


# ---------------------------------------------------------------------------
# SH-10: errors
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("changes", "source"),
    [
        ({SECRET: 1}, SECRET),  # the one place that repeats input: the unknown key's own name
        ({"settings": {}}, "settings"),
        ({"sql": ...}, "sql"),
        ({"plan": ...}, "plan"),
        ({"catalog_facts": ...}, "catalog_facts"),
        ({"request_calls": ...}, "request_calls"),
        ({"sql": 5}, "sql"),
        ({"sql": None}, "sql"),
        ({"sql": ""}, "sql"),
        ({"sql": " \n "}, "sql"),
        ({"plan": {"Plan": {"Node Type": SECRET}}}, "plan"),
        ({"plan": {"Plan": {"Node Type": "Sort", "Total Cost": SECRET}}}, "plan"),
        ({"plan": SECRET}, "plan"),
        ({"plan": []}, "plan"),
        ({"catalog_facts": None}, "catalog_facts"),
        ({"catalog_facts": {"relations": [{"name": SECRET}]}}, "catalog_facts"),
        ({"catalog_facts": {"relations": [], SECRET: 1}}, "catalog_facts"),
        ({"request_calls": "25"}, "request_calls"),
        ({"request_calls": True}, "request_calls"),
        ({"request_calls": -1}, "request_calls"),
        ({"request_calls": 2.5}, "request_calls"),
    ],
)
def test_SH_10_a_bad_value_names_its_key(changes: dict[str, Any], source: str) -> None:
    result = replay(**changes)
    assert result["ok"] is False
    assert result["error"]["source"] == source
    assert SECRET not in result["error"]["message"]
    assert "\n" not in result["error"]["message"]


@pytest.mark.parametrize(
    "text",
    [
        "",
        "{",
        SECRET,
        f'{{"sql": "{SECRET}',
        '{"sql": NaN}',
        "[" * 100_000,
        f'"{SECRET}"',
        "[]",
        "5",
    ],
    ids=["empty", "cut", "word", "cut string", "NaN", "deep", "string", "list", "number"],
)
def test_SH_10_text_that_is_no_json_object(text: str) -> None:
    result = json.loads(replay_json(text))
    assert (result["ok"], result["error"]["source"]) == (False, None)
    assert SECRET not in result["error"]["message"]


@pytest.mark.parametrize(
    "text",
    [
        '{"\\ud800": 1}',
        '{"sql": "select 1 as \\"\\ud800\\"", "plan": null, "catalog_facts": {}, "request_calls": null}',
        '{"sql": "\\udfff", "plan": null, "catalog_facts": {}, "request_calls": null}',
    ],
)
def test_SH_10_half_a_character_is_an_error_and_the_answer_is_utf_8(text: str) -> None:
    answer = replay_json(text)
    answer.encode("utf-8")
    result = json.loads(answer)
    assert (result["ok"], result["fingerprint"], result["rule_findings"]) == (False, None, None)


@pytest.mark.parametrize("filler", ["x", "é"])
def test_SH_10_the_input_limit_counts_bytes(filler: str) -> None:
    base = json.dumps(
        {"sql": "", "plan": None, "catalog_facts": {}, "request_calls": None}, ensure_ascii=False
    )
    room = 1_000_000 - len(base)
    padding = filler * (room // len(filler.encode()))
    text = base.replace('"sql": ""', f'"sql": "{padding}"')
    assert len(text.encode()) <= 1_000_000
    assert json.loads(replay_json(text + " " * (1_000_000 - len(text.encode()))))["ok"] is True
    error = json.loads(replay_json(text + " " * (1_000_001 - len(text.encode()))))["error"]
    assert "1000000" in error["message"].replace(",", "") and error["source"] is None


def test_SH_10_a_rule_that_raises_is_an_internal_error(monkeypatch: pytest.MonkeyPatch) -> None:
    class Broken:
        name = "broken"

        def apply(self, ctx: RuleContext) -> None:
            raise KeyError(SECRET)

    monkeypatch.setattr(entry, "default_rules", lambda: (Broken(),))
    result = replay()
    assert result["error"] == {"message": "internal error: KeyError", "source": None}


def test_SH_10_nothing_else_raises_either(monkeypatch: pytest.MonkeyPatch) -> None:
    def boom(*_: object) -> None:
        raise MemoryError(SECRET)

    monkeypatch.setattr(entry, "fingerprint", boom)
    assert replay()["error"] == {"message": "internal error: MemoryError", "source": None}
    assert json.loads(replay_json("\ud800"))["ok"] is False
    assert json.loads(replay_json(5))["ok"] is False  # type: ignore[arg-type]


def test_versions_json(monkeypatch: pytest.MonkeyPatch) -> None:
    expected = json.loads(fixture("entry.versions.slowquery.json")["output"])
    got = json.loads(versions_json())
    assert set(got) == set(expected)
    assert (got["api"], got["ok"], got["error"]) == (1, True, None)
    assert got["package"]["name"] == "slowquery-detective"
    assert list(got["engines"]) == ["pydantic", "sqlglot"]
    assert canonical_json(got) == versions_json()

    def missing(name: str) -> str:
        raise entry.metadata.PackageNotFoundError(name)

    monkeypatch.setattr(entry.metadata, "version", missing)
    assert json.loads(versions_json())["ok"] is True


# ---------------------------------------------------------------------------
# API-30: the models against the contract
# ---------------------------------------------------------------------------

DEC, NULL = "number", "null"
CONTRACT_4_3: dict[str, dict[str, object]] = {
    "FingerprintV1": {"id": "string", "scheme": "integer", "canonical_sql": "string"},
    "CatalogFacts": {"relations": "array", "functions": "array"},
    "RelationFacts": {
        "schema_name": "string", "name": "string", "reltuples": DEC, "relpages": "integer",
        "columns": "array", "indexes": "array",
    },
    "ColumnFacts": {"name": "string", "type": "string", "n_distinct": {DEC, NULL}},
    "ExistingIndex": {
        "name": "string", "keys": "array", "unique": "boolean", "valid": "boolean",
        "partial": "boolean", "method": "string",
    },
    "FunctionFacts": {"name": "string", "arg_type": "string", "volatility": "string"},
    "Suggestion": {
        "kind": "string", "rule_name": "string", "source": "string", "rationale": "string",
        "confidence": DEC, "index": {"IndexCandidate", NULL},
    },
    "IndexCandidate": {"schema_name": "string", "table": "string", "keys": "array"},
    "IndexKey": {"column": "string", "function": {"string", NULL}, "descending": "boolean"},
    "SuggestionV1": {
        "rule_name": "string", "source": "string", "kind": "string", "origin": "string",
        "sql": {"string", NULL}, "rationale": "string", "confidence": DEC,
        "verification": "VerdictV1", "first_seen": "string", "last_confirmed_at": "string",
    },
    "VerdictV1": {
        "status": "string", "reason": {"string", NULL}, "est_cost_before": {DEC, NULL},
        "est_cost_after": {DEC, NULL},
    },
}  # fmt: skip


def _json_type(schema: dict[str, Any]) -> object:
    if "anyOf" in schema:
        return {str(_json_type(option)) for option in schema["anyOf"]}
    if "$ref" in schema:
        return schema["$ref"].rsplit("/", 1)[1]
    return schema["type"]


def test_API_30_the_models_are_those_of_the_contract() -> None:
    schema = core_json_schema()
    assert schema["title"] == "slowquery-detective core v1"
    models = {
        name: {field: _json_type(value) for field, value in model["properties"].items()}
        for name, model in schema["$defs"].items()
    }
    assert models == CONTRACT_4_3
    for name, model in schema["$defs"].items():
        assert set(model["required"]) == set(model["properties"]), f"{name} can miss a key"
        assert model["additionalProperties"] is False, name


def test_API_30_the_schema_file_is_current() -> None:
    assert_schema_file(ROOT / "docs/site/reference/core.schema.json", core_json_schema())


# ---------------------------------------------------------------------------
# PK-18: what the browser has
# ---------------------------------------------------------------------------

GUARD = """
import sys

class Guard:
    allowed = set(ALLOWED) | sys.stdlib_module_names

    def find_spec(self, name, path=None, target=None):
        if name.startswith("_sysconfigdata_"):  # Python's own, named after the platform
            return
        if name.partition(".")[0] not in self.allowed:
            raise ModuleNotFoundError(f"guard: {name} is outside the browser set", name=name)

sys.meta_path.insert(0, Guard())
"""


def in_a_browser_set(code: str) -> subprocess.CompletedProcess[str]:
    packages = json.loads((ROOT / "showcase" / "browser-set.json").read_text())["packages"]
    allowed = ["slowquery_detective", *(name.replace("-", "_") for name in packages)]
    script = GUARD.replace("ALLOWED", repr(allowed)) + textwrap.dedent(code)
    return subprocess.run(
        [sys.executable, "-c", script], capture_output=True, text=True, env=dict(os.environ)
    )


def test_PK_18_the_core_and_the_entry_import_with_the_browser_set_only() -> None:
    text = json.dumps({"sql": SQL, "plan": PLAN, "catalog_facts": FACTS, "request_calls": None})
    done = in_a_browser_set(
        f"""
        import slowquery_detective.core as core
        import slowquery_detective.core.entry
        print(core.replay_json({text!r}))
        print(core.versions_json())
        """
    )
    assert done.returncode == 0, done.stderr
    replayed, versions = done.stdout.splitlines()
    assert json.loads(replayed)["ok"] is json.loads(versions)["ok"] is True
    assert replayed == replay_json(text)


def test_PK_18_install_names_the_extra_there() -> None:
    done = in_a_browser_set("from slowquery_detective import install")
    assert done.returncode != 0
    assert "MissingExtraError" in done.stderr and "[fastapi]" in done.stderr


def test_the_entry_functions_take_and_give_text() -> None:
    functions: list[Callable[..., Any]] = [replay_json, versions_json]
    assert [inspect.signature(f, eval_str=True).return_annotation for f in functions] == [str, str]
