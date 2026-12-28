"""Compare a committed JSON Schema file with the models (spec 08, section 15.3).

pydantic's output can differ between releases, so the bytes are compared only under
the pinned release. Under any other one, names, required fields and types must match.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pydantic

PINNED_PYDANTIC = json.loads(
    (Path(__file__).resolve().parents[1] / "showcase" / "runtime-pins.json").read_text(
        encoding="utf-8"
    )
)["engines"]["pydantic"]


def rendered(schema: dict[str, Any]) -> str:
    return json.dumps(schema, indent=2, sort_keys=True) + "\n"


def _type(schema: dict[str, Any]) -> Any:
    """The JSON type of a property, whatever notation says it."""
    if "anyOf" in schema:
        return sorted((str(_type(option)) for option in schema["anyOf"]), key=str)
    if "$ref" in schema:
        return schema["$ref"]
    if "items" in schema:
        return ["array", _type(schema["items"])]
    values = schema.get("enum", [schema["const"]] if "const" in schema else None)
    return [schema.get("type"), values]


def structure(schema: dict[str, Any]) -> dict[str, Any]:
    return {
        name: {
            "required": sorted(model.get("required", [])),
            "properties": {k: _type(v) for k, v in model.get("properties", {}).items()},
        }
        for name, model in schema["$defs"].items()
    }


def assert_schema_file(path: Path, schema: dict[str, Any]) -> None:
    text = path.read_text(encoding="utf-8")
    assert structure(json.loads(text)) == structure(schema), f"{path.name} is out of date"
    if pydantic.VERSION == PINNED_PYDANTIC:
        assert text == rendered(schema), f"{path.name} is out of date"
