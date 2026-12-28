"""What the rules know about tables, indexes and functions (spec 08, section 8.3).

Pure data: ``catalog_lookup`` fills it from the system catalogs, and the
browser replay fills it from recorded JSON.

Internal: not part of the public API.
"""

from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, ConfigDict

__all__: list[str] = []


class _Facts(BaseModel):
    model_config = ConfigDict(
        frozen=True, extra="forbid", json_schema_serialization_defaults_required=True
    )


class ColumnFacts(_Facts):
    name: str
    type: str
    n_distinct: float | None  # pg_stats, raw: negative means a fraction of the rows


class ExistingIndex(_Facts):
    name: str
    keys: tuple[str, ...]
    unique: bool
    valid: bool
    partial: bool
    method: str


class RelationFacts(_Facts):
    schema_name: str
    name: str
    reltuples: float
    relpages: int
    columns: tuple[ColumnFacts, ...]
    indexes: tuple[ExistingIndex, ...]


class FunctionFacts(_Facts):
    name: str
    arg_type: str
    volatility: Literal["immutable", "stable", "volatile"]


class CatalogFacts(_Facts):
    relations: tuple[RelationFacts, ...] = ()
    functions: tuple[FunctionFacts, ...] = ()

    def relation(self, schema_name: str, name: str) -> RelationFacts | None:
        """The facts of one relation, or ``None`` when the catalog was not read for it."""
        return next(
            (r for r in self.relations if (r.schema_name, r.name) == (schema_name, name)), None
        )
