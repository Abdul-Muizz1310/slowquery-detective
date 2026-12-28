"""Spec 08 section 19.6: the producer's written form and the pins file (P-23, PK-15)."""

from __future__ import annotations

import json
import tomllib
from pathlib import Path
from typing import Any

import bundle_json
import pytest
from bundle_json import BundleError, load_strict, validate_pins, write_rule5

ROOT = Path(__file__).resolve().parents[2]
FIXTURES = ROOT / "tests" / "fixtures" / "evidence-bundle"
ENVELOPES = sorted(
    path
    for path in FIXTURES.glob("*.json")
    if (
        (".slowquery." in path.name or ".docs." in path.name or path.name.startswith("docs"))
        and not path.name.startswith("P-06.")
    )  # they hold the float tokens rule 1 forbids
    or path.name == "slowquery.valid.json"
)


@pytest.mark.parametrize("path", ENVELOPES, ids=lambda path: path.stem)
def test_P_23_the_writer_reproduces_each_envelope_and_snapshot(path: Path) -> None:
    data = path.read_bytes()
    assert write_rule5(load_strict(data)) == data


def test_P_23_covers_the_files_that_matter() -> None:
    names = {path.name for path in ENVELOPES}
    assert {"slowquery.valid.json", "docs.valid.json", "docs-header.valid.json"} <= names
    assert len(names) > 50


def test_the_written_form_is_expanded_to_depth_5() -> None:
    value: Any = {"b": [1, [], {}], "a": {"c": {"d": {"e": {"f": {"g": {"h": 1}, "i": [2, 3]}}}}}}
    assert write_rule5(value).decode() == (
        "{\n"
        '  "a": {\n'
        '    "c": {\n'
        '      "d": {\n'
        '        "e": {\n'
        '          "f": {\n'
        '            "g": {"h":1},\n'
        '            "i": [2,3]\n'
        "          }\n"
        "        }\n"
        "      }\n"
        "    }\n"
        "  },\n"
        '  "b": [\n'
        "    1,\n"
        "    [],\n"
        "    {}\n"
        "  ]\n"
        "}\n"
    )
    assert write_rule5('é"\\\x00\x1f\x7f\b\f').decode() == ('"é\\"\\\\\\u0000\\u001f\x7f\\b\\f"\n')
    assert write_rule5([]) == b"[]\n"
    with pytest.raises(ValueError):
        write_rule5(1.0)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    "data",
    [
        b"98000.0",
        b'{"a": [1e5]}',
        b"1E5",
        b"-0",
        b'{"a": -0}',
        b"9007199254740992",
        b"-9007199254740992",
        b"NaN",
        b"Infinity",
        "\ufeff{}".encode(),
        '"e\u0301"'.encode(),  # not NFC
        '{"e\u0301": 1}'.encode(),
        b'"\xff"',
        b'{"a": 1, "a": 2}',
        b"{",
        b"",
    ],
)
def test_load_strict_refuses(data: bytes) -> None:
    with pytest.raises(BundleError):
        load_strict(data)


def test_load_strict_accepts_the_limits() -> None:
    data = '{"a": [9007199254740991, -9007199254740991, 0, true, null, "é"]}'.encode()
    assert load_strict(data) == {"a": [9007199254740991, -9007199254740991, 0, True, None, "é"]}


def test_the_float_fixtures_are_refused() -> None:
    files = sorted(FIXTURES.glob("P-06.slowquery.*.json"))
    assert len(files) == 2
    for path in files:
        with pytest.raises(BundleError) as caught:
            load_strict(path.read_bytes())
        assert caught.value.case_id == "P-06"


# ---------------------------------------------------------------------------
# PK-15: the pins
# ---------------------------------------------------------------------------

PINS = ROOT / "showcase" / "runtime-pins.json"


def test_PK_15_the_lock_and_the_pins_name_the_same_engines() -> None:
    data = PINS.read_bytes()
    pins: Any = load_strict(data)
    validate_pins(pins)
    assert write_rule5(pins) == data
    lock = tomllib.loads((ROOT / "uv.lock").read_text(encoding="utf-8"))
    if "options" in lock:  # uv notes how it was resolved: the lowest and highest lanes make one
        pytest.skip("this lane resolved a lock of its own")
    locked = {package["name"]: package["version"] for package in lock["package"]}
    assert pins["engines"] == {name: locked[name] for name in ("pydantic", "sqlglot")}


def test_PK_15_the_contracts_own_pins_file_passes() -> None:
    validate_pins(load_strict((FIXTURES / "runtime-pins.slowquery.valid.json").read_bytes()))


@pytest.mark.parametrize(
    "name", ["P-24.runtime-pins.extra-engine.json", "P-24.runtime-pins.missing-engine.json"]
)
def test_P_24_a_pins_file_with_other_engines_is_refused(name: str) -> None:
    with pytest.raises(BundleError) as caught:
        validate_pins(load_strict((FIXTURES / name).read_bytes()))
    assert caught.value.case_id == "P-24"


GOOD = {"engines": {"pydantic": "2.12.5", "sqlglot": "30.38.0"}, "pyodide": "314.0.8"}


@pytest.mark.parametrize(
    ("change", "item"),
    [
        ({"engines": {"pydantic": "2.12.5"}}, "engines"),
        ({"engines": {"pydantic": "2.12.5", "sqlglot": "30.38.0", "typer": "1.0.0"}}, "engines"),
        ({"engines": {"pydantic": "2.12.5", "sqlglot": 30}}, "engines.sqlglot"),
        ({"engines": {"pydantic": "2.12.5", "sqlglot": ">=30"}}, "engines.sqlglot"),
        ({"engines": []}, "engines"),
        ({"pyodide": None}, "pyodide"),
        ({"pyodide": "latest"}, "pyodide"),
        ({"extra": 1}, "extra"),
        ({"pyodide": ...}, "pyodide"),
    ],
)
def test_validate_pins_names_the_item(change: dict[str, Any], item: str) -> None:
    pins = {key: value for key, value in (GOOD | change).items() if value is not ...}
    with pytest.raises(BundleError) as caught:
        validate_pins(pins)
    assert (caught.value.case_id, caught.value.item) == ("P-24", item)
    assert str(caught.value) == f"P-24: {item}"
    with pytest.raises(BundleError):
        validate_pins([])


def test_the_module_says_what_it_offers() -> None:
    assert set(bundle_json.__all__) == {
        "BundleError",
        "check_files",
        "check_parity",
        "check_sizes",
        "load_strict",
        "scan",
        "validate_docs_snapshot",
        "validate_envelope",
        "validate_pins",
        "write_rule5",
    }
    assert json.loads(PINS.read_bytes())["pyodide"] == "314.0.8"
