"""How library objects become evidence: the bundle's encoder and its canonical text.

The evidence bundle holds no JSON number with a point: a consumer in another
language would round it. ``bundle_value`` turns each float into its decimal text,
and ``canonical_json`` writes one text for one value, so a recorded result and a
live one compare byte for byte (contract ``muizz.showcase/1``, sections 1 and 4.1).

Internal: not part of the public API.
"""

from __future__ import annotations

import json
import math
from collections.abc import Mapping
from datetime import UTC, datetime
from decimal import Decimal

from pydantic import BaseModel, JsonValue

__all__: list[str] = []


def _dec(value: float) -> str:
    """The shortest text that reads back as ``value``, without an exponent."""
    if not math.isfinite(value):
        raise ValueError("a bundle holds no NaN and no infinity")
    text = format(Decimal(repr(value)), "f")
    if "." not in text:
        text += ".0"
    return "0.0" if text == "-0.0" else text


def _timestamp(value: datetime) -> str:
    if value.tzinfo is None:
        raise ValueError("a bundle holds no datetime without a time zone")
    return value.astimezone(UTC).replace(microsecond=0, tzinfo=None).isoformat() + "Z"


def bundle_value(value: object) -> JsonValue:
    """Encode a library object, or JSON, as JSON without a float.

    Raises:
        ValueError: a NaN, an infinity or a naive datetime.
        TypeError: anything else that is neither JSON nor a model of this library.
    """
    if value is None or isinstance(value, bool | int | str):
        return value
    if isinstance(value, float):
        return _dec(value)
    if isinstance(value, datetime):
        return _timestamp(value)
    if isinstance(value, BaseModel):
        return bundle_value(value.model_dump())
    if isinstance(value, Mapping):
        if not all(isinstance(key, str) for key in value):
            raise TypeError("a JSON object has text keys")
        return {key: bundle_value(item) for key, item in value.items()}
    if isinstance(value, list | tuple):
        return [bundle_value(item) for item in value]
    raise TypeError(f"a bundle cannot hold a {type(value).__name__}")


def refuse_floats(value: JsonValue) -> None:
    """Raise ``ValueError`` when a float is left anywhere in ``value``."""
    if isinstance(value, float):
        raise ValueError("a float in a bundle: encode it with bundle_value()")
    if isinstance(value, dict):
        value = list(value.values())
    if isinstance(value, list):
        for item in value:
            refuse_floats(item)


def canonical_json(value: JsonValue) -> str:
    """The one compact text of ``value``: sorted keys, no spaces, nothing escaped in vain."""
    refuse_floats(value)
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
