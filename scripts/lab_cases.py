"""The lab cases: which statement shows what, with which synthetic parameters (spec 08, 19.3).

Data only. ``lab_run.py`` runs them and ``showcase.py`` publishes the results.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Final

from bundle_json import BundleError

from slowquery_detective.core.schemas import SuggestionOrigin

Values = tuple[int | str, ...]


def driver_value(pg_type: str, value: str) -> int | str:
    """The object the driver sends for a parameter's text.

    Raises:
        BundleError: SH-11, a type that no case has.
    """
    if pg_type in ("bigint", "integer"):
        return int(value)
    if pg_type == "text":
        return value
    raise BundleError("SH-11", f"no conversion for the type {pg_type!r}")


@dataclass(frozen=True, slots=True, kw_only=True)
class LabCase:
    """One statement of the lab, and how the harness sends it."""

    id: str
    title: str
    demonstrates: str
    sql: str
    parameters: tuple[tuple[str, str], ...]  # (pg_type, value), in position order
    tables: tuple[str, ...]
    origin: SuggestionOrigin = "plan"
    more_calls: tuple[Values, ...] = ()  # further executions in the same request
    needs_index: str | None = None  # the harness builds it before the request
    waits_for: str | None = None  # a table the harness locks, so that the call is slow

    @property
    def values(self) -> Values:
        return tuple(driver_value(pg_type, value) for pg_type, value in self.parameters)

    @property
    def calls(self) -> tuple[Values, ...]:
        """The values of every execution in the case's one request."""
        return (self.values, *self.more_calls)


def _in_list(length: int) -> str:
    """What SQLAlchemy's asyncpg dialect sends for ``orders.id.in_([...])``."""
    values = ", ".join(f"${k}::INTEGER" for k in range(1, length + 1))
    return f"SELECT id FROM lab.orders WHERE id IN ({values})"


SHORT_IN_LIST: Final = _in_list(3)

CASES: Final = (
    LabCase(
        id="selective_seq_scan",
        title="Selective lookup on an unindexed column",
        demonstrates=(
            "A sequential scan that returns 1 of 50,000 rows gets an index on email. HypoPG "
            "verifies it, and the real index makes the statement an index scan."
        ),
        sql="SELECT id, email, created_at FROM lab.customers WHERE email = $1",
        parameters=(("text", "c4242@lab.test"),),
        tables=("lab.customers",),
    ),
    LabCase(
        id="composite",
        title="Two filters and a sort need one composite index",
        demonstrates=(
            "Two equality filters and a descending sort become one verified index with three "
            "keys, not an index per column."
        ),
        sql=(
            "SELECT id, total_cents, created_at FROM lab.orders WHERE customer_id = $1 "
            "AND status = $2 ORDER BY created_at DESC LIMIT 20"
        ),
        parameters=(("bigint", "4242"), ("text", "paid")),
        tables=("lab.orders",),
    ),
    LabCase(
        id="join_key",
        title="Join key without an index on the many side",
        demonstrates=(
            "The hash condition names the join key, and an index on orders.customer_id is "
            "verified. The index on country is refused: the column has too few values."
        ),
        sql=(
            "SELECT o.id, o.total_cents FROM lab.customers c "
            "JOIN lab.orders o ON o.customer_id = c.id WHERE c.country = $1"
        ),
        parameters=(("text", "NZ"),),
        tables=("lab.customers", "lab.orders"),
    ),
    LabCase(
        id="n_plus_one",
        title="One request runs the same lookup 25 times",
        demonstrates=(
            "One trusted request runs a fast, indexed lookup 25 times. No call is slow, so no "
            "plan is captured: the count alone gives the finding."
        ),
        sql="SELECT id, total_cents FROM lab.orders WHERE customer_id = $1",
        parameters=(("bigint", "1"),),
        tables=("lab.orders",),
        origin="traffic",
        more_calls=tuple((customer,) for customer in range(2, 26)),
        needs_index="CREATE INDEX lab_case_customer_id ON lab.orders (customer_id)",
    ),
    LabCase(
        id="function_index",
        title="A function in the filter needs an expression index",
        demonstrates=(
            "lower(email) hides the column from a plain index. Postgres says that lower is "
            "immutable, so an index on the expression is proposed and verified."
        ),
        sql="SELECT id FROM lab.customers WHERE lower(email) = $1",
        parameters=(("text", "c4242@lab.test"),),
        tables=("lab.customers",),
    ),
    LabCase(
        id="honest_refusal",
        title="An unselective filter gets an honest refusal",
        demonstrates=(
            "The filter keeps 4 percent of 500,000 rows. The index is refused for low "
            "selectivity, with both estimated costs shown."
        ),
        sql="SELECT id, total_cents FROM lab.orders WHERE status = $1",
        parameters=(("text", "cancelled"),),
        tables=("lab.orders",),
    ),
    LabCase(
        id="in_list_collapse",
        title="Bound IN lists collapse to one fingerprint",
        demonstrates=(
            "This list of ten ids and a list of three have the same fingerprint, so one "
            "statement stays one row however many ids it gets. No rule fires."
        ),
        sql=_in_list(10),
        parameters=tuple(("integer", str(k)) for k in range(1, 11)),
        tables=("lab.orders",),
        waits_for="lab.orders",
    ),
)

# A statement with a value that must never leave the lab (contract 9.3). Its columns differ from
# those of every case, so it has a fingerprint of its own.
CANARY_SQL: Final = "SELECT id, email FROM lab.customers WHERE email = '{}'"
