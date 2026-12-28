"""The producer's JSON: the written form, a strict reader, and the validators.

The one home of the evidence bundle's file rules (contract ``muizz.showcase/1``,
section 1), so no script carries a second copy. Not part of the wheel.
"""

from __future__ import annotations

import json
import re
import unicodedata
from typing import Final, NoReturn

from pydantic import JsonValue

from slowquery_detective.core.bundle import canonical_json, refuse_floats

__all__ = ["BundleError", "load_strict", "validate_pins", "write_rule5"]

MAX_INTEGER: Final = 2**53 - 1
EXPANDED_DEPTHS: Final = 6  # depth 0 to 5
ENGINES: Final = ("pydantic", "sqlglot")
_VERSION_RE: Final = re.compile(r"[0-9]+(\.[0-9]+)+([a-z0-9.+-]*)")


class BundleError(Exception):
    """A file breaks the contract: the producer case it fails, and the item at fault."""

    def __init__(self, case_id: str, item: str) -> None:
        super().__init__(f"{case_id}: {item}")
        self.case_id = case_id
        self.item = item


# ---------------------------------------------------------------------------
# Writing
# ---------------------------------------------------------------------------


def _written(value: JsonValue, depth: int) -> str:
    if depth >= EXPANDED_DEPTHS or not isinstance(value, dict | list) or not value:
        return canonical_json(value)
    pad = "  " * (depth + 1)
    if isinstance(value, dict):
        lines = [
            f"{pad}{canonical_json(key)}: {_written(value[key], depth + 1)}"
            for key in sorted(value)
        ]
        opening, closing = "{", "}"
    else:
        lines = [pad + _written(item, depth + 1) for item in value]
        opening, closing = "[", "]"
    return opening + "\n" + ",\n".join(lines) + "\n" + "  " * depth + closing


def write_rule5(value: JsonValue) -> bytes:
    """``value`` as the contract writes a file: expanded to depth 5, compact below, one newline."""
    refuse_floats(value)
    return (_written(value, 0) + "\n").encode()


# ---------------------------------------------------------------------------
# Reading
# ---------------------------------------------------------------------------


def _no_float(token: str) -> NoReturn:
    raise BundleError("P-06", f"the number {token}")


def _integer(token: str) -> int:
    value = int(token)
    if token == "-0" or abs(value) > MAX_INTEGER:
        raise BundleError("P-06", f"the number {token}")
    return value


def _object(pairs: list[tuple[str, JsonValue]]) -> dict[str, JsonValue]:
    found = dict(pairs)
    if len(found) < len(pairs):
        raise BundleError("P-35", "an object that holds one key twice")
    return found


def _check_text(value: JsonValue) -> None:
    if isinstance(value, str) and not unicodedata.is_normalized("NFC", value):
        raise BundleError("P-35", "text that is not NFC")
    if isinstance(value, dict):
        for key, item in value.items():
            _check_text(key)
            _check_text(item)
    elif isinstance(value, list):
        for item in value:
            _check_text(item)


def load_strict(data: bytes) -> JsonValue:
    """Parse a contract file: UTF-8 without a mark, whole numbers that a double holds, NFC text."""
    try:
        value: JsonValue = json.loads(
            data.decode("utf-8"),
            parse_float=_no_float,
            parse_int=_integer,
            parse_constant=_no_float,
            object_pairs_hook=_object,
        )
    except ValueError as exc:  # UnicodeDecodeError and JSONDecodeError are ValueErrors
        raise BundleError("P-35", f"a file that is not JSON ({type(exc).__name__})") from None
    _check_text(value)
    return value


# ---------------------------------------------------------------------------
# Validators
# ---------------------------------------------------------------------------


def _closed(
    case_id: str, value: JsonValue, keys: tuple[str, ...], where: str
) -> dict[str, JsonValue]:
    """``value`` as an object with exactly ``keys``. Names the first key at fault."""
    if not isinstance(value, dict):
        raise BundleError(case_id, where or "the file")
    prefix = f"{where}." if where else ""
    for key in sorted(value.keys() ^ set(keys)):
        raise BundleError(case_id, prefix + key)
    return value


def validate_pins(value: JsonValue) -> None:
    """Check ``showcase/runtime-pins.json`` (contract 8.3): closed, and exactly this parity set."""
    pins = _closed("P-24", value, ("engines", "pyodide"), "")
    engines = pins["engines"]
    if not isinstance(engines, dict) or set(engines) != set(ENGINES):
        raise BundleError("P-24", "engines")
    versions = {f"engines.{name}": engines[name] for name in ENGINES} | {"pyodide": pins["pyodide"]}
    for item, version in versions.items():
        if not isinstance(version, str) or _VERSION_RE.fullmatch(version) is None:
            raise BundleError("P-24", item)
