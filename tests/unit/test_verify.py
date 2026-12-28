"""Spec 08 section 10.1 without a database: the cap, the cached extension check and the switch.

Cases HY-10, HY-14 and HY-15. The rest runs on Postgres in
``tests/integration/test_verify_hypopg.py``.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any, cast

import pytest
from sqlalchemy.ext.asyncio import AsyncConnection, create_async_engine

from slowquery_detective.core.catalog import CatalogFacts
from slowquery_detective.core.fingerprint import fingerprint
from slowquery_detective.core.rules.base import Suggestion
from slowquery_detective.core.verdict import Probe, VerifySettings
from slowquery_detective.verify import Verifier, verify_suggestions
from tests.rule_contexts import candidate, node, relation

SQL = "SELECT x FROM s.t WHERE a = $1"


class Connection:
    """Answers the extension query and records every statement."""

    def __init__(self, version: str | None = "1.4.1") -> None:
        self.version = version
        self.seen: list[str] = []

    async def execute(self, statement: Any, parameters: Any = None) -> Any:
        self.seen.append(str(statement))
        version = self.version

        class _Result:
            def scalar_one_or_none(self) -> str | None:
                return version

        return _Result()


def as_connection(stub: Connection) -> AsyncConnection:
    return cast(AsyncConnection, stub)


def index(table: str, confidence: float) -> Suggestion:
    return Suggestion(
        kind="index",
        rule_name=f"rule_{table}",
        source="rules",
        rationale="because",
        confidence=confidence,
        index=candidate(table, "a"),
    )


FACTS = CatalogFacts(relations=tuple(relation(table, a=-1) for table in "abcde"))
FIVE = [index(table, 0.9 - k / 10) for k, table in enumerate("abcde")]


async def test_HY_10_the_cap_keeps_the_most_confident(monkeypatch: pytest.MonkeyPatch) -> None:
    probed: list[str] = []

    async def _probe(self: Verifier, conn: Any, which: Any, *_: Any) -> Probe:
        probed.append(which.table)
        return Probe("planned", 1_000.0, 10.0, True)

    monkeypatch.setattr(Verifier, "_probe", _probe)
    verifier, conn = Verifier(VerifySettings()), Connection()
    await verifier.prepare(as_connection(conn))
    findings = await verifier.verify(
        as_connection(conn), SQL, (1,), node(), FIVE, fingerprint(SQL).query, FACTS
    )
    assert probed == ["a", "b", "c"]
    assert [(f.verdict.status, f.verdict.reason) for f in findings] == [
        ("verified", None),
        ("verified", None),
        ("verified", None),
        ("unverified", "verification_cap"),
        ("unverified", "verification_cap"),
    ]


async def test_HY_10_the_cap_follows_confidence_not_the_callers_order(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def _probe(self: Verifier, conn: Any, which: Any, *_: Any) -> Probe:
        return Probe("planned", 1_000.0, 10.0, True)

    monkeypatch.setattr(Verifier, "_probe", _probe)
    verifier, conn = Verifier(VerifySettings(max_candidates=1)), Connection()
    await verifier.prepare(as_connection(conn))
    given = [index("a", 0.2), index("b", 0.9), index("c", 0.9)]
    findings = await verifier.verify(
        as_connection(conn), SQL, (1,), node(), given, fingerprint(SQL).query, FACTS
    )
    assert [f.suggestion for f in findings] == given  # the order given stays
    assert [f.verdict.reason for f in findings] == ["verification_cap", None, "verification_cap"]


async def test_HY_14_the_extension_is_checked_every_600_seconds() -> None:
    clock = [0.0]
    verifier, conn = Verifier(VerifySettings(), now=lambda: clock[0]), Connection()
    assert (verifier.hypopg, verifier.hypopg_version) == ("unknown", None)
    for clock[0] in (0.0, 300.0, 599.0):
        await verifier.prepare(as_connection(conn))
    checks = [s for s in conn.seen if "pg_extension" in s]
    assert len(checks) == 1
    assert (verifier.hypopg, verifier.hypopg_version) == ("available", "1.4.1")
    assert len([s for s in conn.seen if "hypopg_reset" in s]) == 3  # a clean slate for each job
    clock[0] = 600.0
    conn.version = None
    await verifier.prepare(as_connection(conn))
    assert len([s for s in conn.seen if "pg_extension" in s]) == 2
    assert (verifier.hypopg, verifier.hypopg_version) == ("missing", None)
    assert "hypopg_reset" not in conn.seen[-1]


async def test_HY_15_switched_off_it_never_asks_for_hypopg() -> None:
    verifier, conn = Verifier(VerifySettings(enabled=False)), Connection()
    await verifier.prepare(as_connection(conn))
    findings = await verifier.verify(
        as_connection(conn), SQL, (1,), node(), FIVE[:1], fingerprint(SQL).query, FACTS
    )
    assert [f.verdict.reason for f in findings] == ["verification_disabled"]
    assert conn.seen == []
    assert verifier.hypopg == "disabled"


NOW = datetime(2026, 12, 28, tzinfo=UTC)


async def test_HY_19_verify_suggestions_validates_its_arguments() -> None:
    engine = create_async_engine("postgresql+asyncpg://u:p@127.0.0.1:1/db")
    good: dict[str, Any] = {
        "sql": SQL,
        "parameters": (1,),
        "suggestions": FIVE[:1],
        "catalog": CatalogFacts(),
        "origin": "plan",
        "confirmed_at": NOW,
    }
    for change, error in (
        ({"sql": ""}, ValueError),
        ({"sql": 5}, TypeError),
        ({"parameters": "abc"}, TypeError),
        ({"suggestions": ["CREATE INDEX"]}, TypeError),
        ({"suggestions": iter(FIVE[:1])}, TypeError),
        ({"origin": "elsewhere"}, ValueError),
        ({"confirmed_at": "2026-12-28"}, TypeError),
        ({"confirmed_at": NOW.replace(tzinfo=None)}, ValueError),
        ({"sql": "UPDATE s.t SET a = $1"}, ValueError),
        ({"sql": "SELECT x FROM s.t WHERE a = $1 FOR UPDATE"}, ValueError),
    ):
        with pytest.raises(error):
            await verify_suggestions(engine, **(good | change))
    with pytest.raises(OSError):  # a connection error reaches the caller
        await verify_suggestions(engine, **good)


async def test_HY_19_no_index_suggestion_opens_no_connection() -> None:
    engine = create_async_engine("postgresql+asyncpg://u:p@127.0.0.1:1/db")  # nothing listens there
    rewrite = Suggestion(
        kind="rewrite", rule_name="r", source="rules", rationale="because", confidence=0.7
    )
    [found] = await verify_suggestions(
        engine,
        sql="UPDATE s.t SET a = $1",
        parameters=(1,),
        suggestions=[rewrite],
        catalog=CatalogFacts(),
        origin="traffic",
        confirmed_at=NOW,
    )
    assert (found.origin, found.sql, found.verification.status) == (
        "traffic",
        None,
        "not_applicable",
    )
    assert found.first_seen == found.last_confirmed_at == NOW
