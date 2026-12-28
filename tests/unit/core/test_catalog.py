"""Spec 08 section 8.3: ``CatalogFacts`` as the rules read it."""

from __future__ import annotations

import pytest
from pydantic import ValidationError

from slowquery_detective.core.catalog import CatalogFacts, FunctionFacts, RelationFacts


def relation(schema: str, name: str) -> RelationFacts:
    return RelationFacts(
        schema_name=schema, name=name, reltuples=5.0, relpages=1, columns=(), indexes=()
    )


def test_relation_needs_the_schema_and_the_name() -> None:
    facts = CatalogFacts(relations=(relation("a", "t"), relation("b", "t")))
    found = facts.relation("b", "t")
    assert found is not None
    assert found.schema_name == "b"
    assert facts.relation("c", "t") is None
    assert facts.relation("a", "T") is None
    assert CatalogFacts().relation("a", "t") is None


def test_facts_reject_unknown_keys_and_values() -> None:
    with pytest.raises(ValidationError):
        CatalogFacts.model_validate({"relation": []})
    with pytest.raises(ValidationError):
        FunctionFacts.model_validate(
            {"name": "f", "arg_type": "text", "volatility": "mostly stable"}
        )
