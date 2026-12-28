"""The browser entry: the rules on recorded inputs, text in and text out.

A page loads this package without a server or a database and replays a recorded
case: the same wheel, the same rules, so the same bytes. Both functions return
canonical JSON and never raise. A message never repeats the input (H4); the name
of an unknown key goes in ``source``.

Internal: not part of the public API.
"""

from __future__ import annotations

import json
from importlib import metadata
from typing import Final, NoReturn

from pydantic import JsonValue, ValidationError

from slowquery_detective.core.bundle import bundle_value, canonical_json
from slowquery_detective.core.catalog import CatalogFacts
from slowquery_detective.core.fingerprint import fingerprint
from slowquery_detective.core.plan import PlanNode, PlanParseError, parse_plan
from slowquery_detective.core.rules import default_rules, run_rules
from slowquery_detective.core.rules.base import RuleContext, RuleSettings
from slowquery_detective.core.schemas import fingerprint_v1

__all__: list[str] = []

BROWSER_API: Final[int] = 1
MAX_INPUT_BYTES: Final = 1_000_000
_KEYS: Final = ("sql", "plan", "catalog_facts", "request_calls")
_ENGINES: Final = ("pydantic", "sqlglot")


class _InputError(Exception):
    """The input is wrong: a message without any of it, and the key at fault."""

    def __init__(self, message: str, source: str | None = None) -> None:
        super().__init__(message)
        self.message = message
        self.source = source


class _RuleError(Exception):
    """A rule of this library raised. Holds the class name of its exception."""


def _no_constant(_: str) -> NoReturn:
    raise ValueError("NaN and Infinity are not JSON")


def _read(text: str) -> dict[str, object]:
    if len(text.encode()) > MAX_INPUT_BYTES:
        raise _InputError(f"the input is over {MAX_INPUT_BYTES} bytes")
    try:
        given: object = json.loads(text, parse_constant=_no_constant)
    except json.JSONDecodeError as exc:
        raise _InputError(f"the input is not valid JSON: {exc.msg} at {exc.pos}") from None
    except (ValueError, RecursionError):
        raise _InputError("the input is not valid JSON") from None
    if not isinstance(given, dict):
        raise _InputError("the input is not a JSON object")
    for key in given:
        if key not in _KEYS:
            raise _InputError("the input has an unknown key", key)
    for key in _KEYS:
        if key not in given:
            raise _InputError("the input misses a key", key)
    return given


def _plan(given: object) -> PlanNode | None:
    if given is None:
        return None
    if not isinstance(given, dict):
        raise _InputError("plan must be an object or null", "plan")
    try:
        return parse_plan(given)
    except PlanParseError as exc:  # it names the field, never a value
        raise _InputError(str(exc), "plan") from None


def _facts(given: object) -> CatalogFacts:
    try:
        return CatalogFacts.model_validate(given)
    except ValidationError as exc:
        problem = exc.errors(include_input=False, include_url=False, include_context=False)[0]
        # The location can hold an unknown key, so only pydantic's own words are repeated.
        raise _InputError(f"catalog_facts is invalid: {problem['type']}", "catalog_facts") from None


def _replay(text: str) -> dict[str, JsonValue]:
    given = _read(text)
    sql, calls = given["sql"], given["request_calls"]
    if not isinstance(sql, str):
        raise _InputError("sql must be a string", "sql")
    if calls is not None and (isinstance(calls, bool) or not isinstance(calls, int) or calls < 0):
        raise _InputError("request_calls must be a whole number or null", "request_calls")
    plan, catalog = _plan(given["plan"]), _facts(given["catalog_facts"])
    try:
        fp = fingerprint(sql)
    except ValueError:
        raise _InputError("sql holds no statement", "sql") from None
    result = run_rules(
        RuleContext(
            fingerprint_id=fp.id,
            canonical_sql=fp.canonical_sql,
            kind=fp.kind,
            query=fp.query,
            plan=plan,
            catalog=catalog,
            request_calls=calls,
            settings=RuleSettings(),
        ),
        default_rules(),
    )
    if result.failures:
        raise _RuleError(result.failures[0].error)
    return {
        "fingerprint": bundle_value(fingerprint_v1(fp)),
        "rule_findings": bundle_value(result.suggestions),
    }


def _envelope(fields: dict[str, JsonValue], error: dict[str, JsonValue] | None = None) -> str:
    return canonical_json({"api": BROWSER_API, "ok": error is None, "error": error, **fields})


def _failure(message: str, source: str | None) -> str:
    return _envelope(
        {"fingerprint": None, "rule_findings": None}, {"message": message, "source": source}
    )


def replay_json(text: str) -> str:
    """Run the rules on ``{sql, plan, catalog_facts, request_calls}``, as a bundle records them.

    Returns ``{api, ok, error, fingerprint, rule_findings}``. When ``ok`` is
    false, ``error`` holds ``message`` and ``source`` and the other two are null.
    """
    try:
        return _envelope(_replay(text))
    except _InputError as exc:
        message, source = exc.message, exc.source
    except _RuleError as exc:
        message, source = f"internal error: {exc}", None
    except Exception as exc:
        message, source = f"internal error: {type(exc).__name__}", None
    # An unknown key can hold half of a surrogate pair, which JSON can spell and UTF-8 cannot.
    readable = None if source is None else source.encode("utf-8", "replace").decode("utf-8")
    return _failure(message, readable)


def _version(name: str) -> str:
    try:
        return metadata.version(name)
    except metadata.PackageNotFoundError:
        return "0+unknown"


def versions_json() -> str:
    """The installed version of this package and of the two engines its results depend on."""
    return _envelope(
        {
            "package": {
                "name": "slowquery-detective",
                "version": _version("slowquery-detective"),
            },
            "engines": {name: _version(name) for name in _ENGINES},
        }
    )
