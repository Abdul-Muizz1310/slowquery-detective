"""The parsed query a rule reads (spec 08, section 8.2).

Holds the one fact the fingerprint needs, ``locking``. The tables, predicates
and sort keys of section 8.2 join it with the rules that read them.
"""

from __future__ import annotations

from pydantic import BaseModel, ConfigDict
from sqlglot import exp


class ParsedQuery(BaseModel):
    """What a ``select`` statement asks for, read from its syntax tree."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    locking: bool  # FOR UPDATE, FOR NO KEY UPDATE, FOR SHARE or FOR KEY SHARE, at any depth


def parsed_query(tree: exp.Expression) -> ParsedQuery:
    """Read the parsed query of a ``select`` tree."""
    return ParsedQuery(locking=tree.find(exp.Lock) is not None)
