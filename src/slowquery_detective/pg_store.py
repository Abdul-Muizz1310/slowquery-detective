"""The Postgres store (spec 08, section 12).

- Its **own** async engine: a small pool, pre-ping, recycle, asyncpg's statement
  cache off behind PgBouncer. The hooks never see it.
- Schema ``slowquery``, brought to the newest version at start
  (:mod:`slowquery_detective.migrations`). A newer schema is never written.
- Additive upserts in one transaction per flush, rows in key order.
- No foreign keys: plans and suggestions may arrive before a fingerprint's
  first flush.

Every value is a bound parameter. The list query is put together from the
constant pieces below.

Internal: not part of the public API.
"""

from __future__ import annotations

import asyncio
import json
import zlib
from collections.abc import Sequence
from datetime import datetime
from typing import Any, Final, Literal

from pydantic import JsonValue
from sqlalchemy import text
from sqlalchemy.engine import RowMapping, make_url
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, create_async_engine

from slowquery_detective.core.schemas import (
    PlanV1,
    QueryRowV1,
    RequestStatementV1,
    RequestTotalsV1,
    SampleV1,
    SuggestionOrigin,
    SuggestionV1,
    VerdictV1,
)
from slowquery_detective.core.verdict import Finding
from slowquery_detective.errors import StoreSchemaTooNewError
from slowquery_detective.migrations import LOCK_KEY, migrate, read_version
from slowquery_detective.recorder import Batch
from slowquery_detective.store import (
    RECENT_SAMPLES,
    ListOrder,
    ListQuery,
    QueryDetailData,
    QueryPage,
    RequestViewData,
    StoreWriter,
    page_of,
    to_datetime,
)
from slowquery_detective.store_url import normalise_store_url

__all__: list[str] = []

_Rows = list[dict[str, Any]]
StoreState = Literal["starting", "ready", "unavailable", "schema_too_new"]

# A row keeps the scheme and kind it was inserted with.
_UPSERT_FINGERPRINT = text("""
INSERT INTO slowquery.query_fingerprints AS f
    (service, id, canonical_sql, scheme, statement_kind, first_seen, last_seen, call_count,
     total_ms, max_ms, p50_ms, p95_ms, p99_ms)
VALUES (:service, :id, :sql, 2, :kind, :first_seen, :last_seen, :calls, :total_ms, :max_ms,
        :p50, :p95, :p99)
ON CONFLICT (service, id) DO UPDATE SET
    first_seen = LEAST(f.first_seen, EXCLUDED.first_seen),
    last_seen = GREATEST(f.last_seen, EXCLUDED.last_seen),
    call_count = f.call_count + EXCLUDED.call_count,
    total_ms = f.total_ms + EXCLUDED.total_ms,
    max_ms = GREATEST(f.max_ms, EXCLUDED.max_ms),
    p50_ms = COALESCE(EXCLUDED.p50_ms, f.p50_ms),
    p95_ms = COALESCE(EXCLUDED.p95_ms, f.p95_ms),
    p99_ms = COALESCE(EXCLUDED.p99_ms, f.p99_ms)
""")
_UPSERT_REQUEST = text("""
INSERT INTO slowquery.request_stats AS r
    (service, request_id, fingerprint_id, calls, total_ms, max_ms, first_seen, last_seen)
VALUES (:service, :request_id, :fid, :calls, :total_ms, :max_ms, :first_seen, :last_seen)
ON CONFLICT (service, request_id, fingerprint_id) DO UPDATE SET
    calls = r.calls + EXCLUDED.calls,
    total_ms = r.total_ms + EXCLUDED.total_ms,
    max_ms = GREATEST(r.max_ms, EXCLUDED.max_ms),
    first_seen = LEAST(r.first_seen, EXCLUDED.first_seen),
    last_seen = GREATEST(r.last_seen, EXCLUDED.last_seen)
""")
_INSERT_SAMPLE = text("""
INSERT INTO slowquery.query_samples (service, fingerprint_id, request_id, duration_ms, sampled_at)
VALUES (:service, :fid, :request_id, :duration_ms, :sampled_at)
""")
_UPSERT_PLAN = text("""
INSERT INTO slowquery.explain_plans AS p (service, fingerprint_id, plan_json, cost, captured_at)
VALUES (:service, :fid, CAST(:plan AS jsonb), :cost, :captured_at)
ON CONFLICT (service, fingerprint_id) DO UPDATE SET
    plan_json = EXCLUDED.plan_json, cost = EXCLUDED.cost, captured_at = EXCLUDED.captured_at
WHERE EXCLUDED.captured_at >= p.captured_at
""")
_LOCK_ADVICE = text(f"SELECT pg_advisory_xact_lock({LOCK_KEY}, :key)")
_CLEAR_PLAN_SUGGESTIONS = text("""
DELETE FROM slowquery.suggestions
WHERE service = :service AND fingerprint_id = :fid AND origin = 'plan'
RETURNING rule_name, sql, first_seen
""")
_INSERT_SUGGESTION: Final = """
INSERT INTO slowquery.suggestions AS s
    (service, fingerprint_id, rule_name, source, origin, kind, sql, rationale, confidence,
     verification, verification_reason, est_cost_before, est_cost_after,
     first_seen, last_confirmed_at)
VALUES (:service, :fid, :rule_name, :source, :origin, :kind, :sql, :rationale, :confidence,
        :verification, :reason, :before, :after, :first_seen, :confirmed_at)
ON CONFLICT (service, fingerprint_id, rule_name, sql) DO """
# A traffic finding with the same rule and SQL keeps its row.
_INSERT_PLAN_SUGGESTION = text(_INSERT_SUGGESTION + "NOTHING")
_UPSERT_TRAFFIC_SUGGESTION = text(
    _INSERT_SUGGESTION
    + """UPDATE SET last_confirmed_at = GREATEST(s.last_confirmed_at, EXCLUDED.last_confirmed_at),
    confidence = EXCLUDED.confidence, rationale = EXCLUDED.rationale"""
)
_HAS_SUGGESTIONS = text(
    "SELECT EXISTS (SELECT 1 FROM slowquery.suggestions"
    " WHERE service = :service AND fingerprint_id = :fid)"
)
# Fingerprints go last: a request row is never newer than its fingerprint, so none is stranded.
_SWEEPS: Final = tuple(
    text(f"DELETE FROM slowquery.{table} WHERE service = :service AND {column} < :cutoff")
    for table, column in (
        ("request_stats", "last_seen"),
        ("query_samples", "sampled_at"),
        ("suggestions", "last_confirmed_at"),
        ("explain_plans", "captured_at"),
        ("query_fingerprints", "last_seen"),
    )
)

_HAS_PLAN: Final = (
    "EXISTS (SELECT 1 FROM slowquery.explain_plans p"
    " WHERE p.service = f.service AND p.fingerprint_id = f.id)"
)
_HAS_SUGGESTION: Final = (
    "EXISTS (SELECT 1 FROM slowquery.suggestions s"
    " WHERE s.service = f.service AND s.fingerprint_id = f.id)"
)
_FINGERPRINT: Final = (
    "SELECT f.id, f.scheme, f.canonical_sql, coalesce(f.statement_kind, 'unknown') AS kind,"
    " f.first_seen, f.last_seen, f.call_count, f.total_ms, f.max_ms, f.p50_ms, f.p95_ms, f.p99_ms,"
    f" {_HAS_PLAN} AS has_plan FROM slowquery.query_fingerprints f WHERE f.service = :service"
)
_GET_FINGERPRINT = text(f"{_FINGERPRINT} AND f.id = :fid")
_ORDER_COLUMNS: Final[dict[ListOrder, str]] = {
    "total_ms": "f.total_ms",
    "calls": "f.call_count",
    "max_ms": "f.max_ms",
    "last_seen": "f.last_seen",
}
_REQUEST_ROWS = text("""
SELECT r.fingerprint_id AS id, f.scheme, f.canonical_sql,
    coalesce(f.statement_kind, 'unknown') AS kind,
    r.calls, r.total_ms, r.max_ms, r.first_seen, r.last_seen,
    count(*) OVER () AS all_rows, sum(r.calls) OVER () AS all_calls,
    sum(r.total_ms) OVER () AS all_ms
FROM slowquery.request_stats r
JOIN slowquery.query_fingerprints f ON f.service = r.service AND f.id = r.fingerprint_id
WHERE r.service = :service AND r.request_id = :request_id
ORDER BY r.first_seen, r.fingerprint_id LIMIT :limit
""")
_SUGGESTIONS = text("""
SELECT fingerprint_id, rule_name, source, origin, kind, sql, rationale, confidence, verification,
    verification_reason, est_cost_before, est_cost_after, first_seen, last_confirmed_at
FROM slowquery.suggestions WHERE service = :service AND fingerprint_id = ANY(:ids) ORDER BY id
""")
_GET_PLAN = text(
    "SELECT plan_json::text AS plan, cost, captured_at FROM slowquery.explain_plans"
    " WHERE service = :service AND fingerprint_id = :fid"
)
_RECENT_SAMPLES = text(
    "SELECT duration_ms, request_id, sampled_at FROM slowquery.query_samples"
    " WHERE service = :service AND fingerprint_id = :fid"
    " ORDER BY sampled_at DESC, id DESC LIMIT :limit"
)


CONNECT_TIMEOUT_S: Final = 10.0


def connect_args_for(url: str) -> dict[str, Any]:
    """Driver arguments for the store engine. Pure.

    A short connect timeout, because a read route waits on the store (asyncpg's
    own default is 60 s); asyncpg's statement cache off behind PgBouncer
    (Neon's ``-pooler`` hosts), where prepared statements do not survive.
    """
    parsed = make_url(url)
    if parsed.drivername == "postgresql+psycopg":
        return {"connect_timeout": int(CONNECT_TIMEOUT_S)}
    args: dict[str, Any] = {"timeout": CONNECT_TIMEOUT_S}
    if "-pooler" in (parsed.host or ""):
        args["statement_cache_size"] = 0
    return args


def _engine_for(url: str) -> AsyncEngine:
    return create_async_engine(
        url,
        pool_size=2,
        max_overflow=2,
        pool_pre_ping=True,
        pool_recycle=300,
        # The locks need it: after a wait, the next statement must see what the other one wrote.
        isolation_level="READ COMMITTED",
        connect_args=connect_args_for(url),
        hide_parameters=True,  # an error that is logged must not hold advice or a statement (H4)
    )


class PostgresStoreWriter(StoreWriter):
    """The service's own Postgres, schema ``slowquery``."""

    store_kind = "postgres"

    def __init__(self, store_url: str) -> None:
        self.url = normalise_store_url(store_url)
        self.engine = _engine_for(self.url)
        self._state: StoreState = "starting"
        self._too_new: StoreSchemaTooNewError | None = None

    @property
    def state(self) -> StoreState:
        return self._state

    # -- lifecycle -------------------------------------------------------------

    async def start(self) -> None:
        try:
            await migrate(self.engine)
        except StoreSchemaTooNewError as exc:
            self._state, self._too_new = "schema_too_new", exc
            raise
        except Exception:
            self._state = "unavailable"
            raise
        self._state, self._too_new = "ready", None

    async def close(self) -> None:
        await self.engine.dispose()

    async def schema_version(self) -> int | None:
        async with self.engine.connect() as conn:
            return await read_version(conn)

    def _writable(self) -> None:
        """Refuse to write into a schema this release does not know."""
        if self._too_new is not None:
            raise StoreSchemaTooNewError(self._too_new.found, self._too_new.supported)

    # -- writes ----------------------------------------------------------------

    async def write_batch(self, service: str, batch: Batch) -> None:
        self._writable()
        if batch.is_empty():
            return
        # Up to 20,000 rows of parameters: CPU work, so not on the host's loop (H3).
        fingerprints, requests, samples = await asyncio.to_thread(_batch_rows, service, batch)
        async with self.engine.begin() as conn:
            if fingerprints:
                await conn.execute(_UPSERT_FINGERPRINT, fingerprints)
            if requests:
                await conn.execute(_UPSERT_REQUEST, requests)
            if samples:
                await conn.execute(_INSERT_SAMPLE, samples)

    async def upsert_plan(
        self,
        service: str,
        fingerprint_id: str,
        plan_json: dict[str, JsonValue],
        est_total_cost: float | None,
        captured_at: datetime,
    ) -> None:
        self._writable()
        async with self.engine.begin() as conn:
            await conn.execute(
                _UPSERT_PLAN,
                {
                    "service": service,
                    "fid": fingerprint_id,
                    "plan": json.dumps(plan_json),
                    "cost": est_total_cost,
                    "captured_at": captured_at,
                },
            )

    async def replace_plan_suggestions(
        self,
        service: str,
        fingerprint_id: str,
        findings: Sequence[Finding],
        confirmed_at: datetime,
    ) -> None:
        self._writable()
        async with self.engine.begin() as conn:
            await _lock_advice(conn, service, fingerprint_id)
            cleared = await conn.execute(
                _CLEAR_PLAN_SUGGESTIONS, {"service": service, "fid": fingerprint_id}
            )
            first_seen = {(row.rule_name, row.sql): row.first_seen for row in cleared}
            rows = _suggestion_rows(service, fingerprint_id, findings, "plan", confirmed_at)
            for row in rows:
                row["first_seen"] = first_seen.get((row["rule_name"], row["sql"]), confirmed_at)
            if rows:
                await conn.execute(_INSERT_PLAN_SUGGESTION, rows)

    async def upsert_traffic_suggestions(
        self,
        service: str,
        fingerprint_id: str,
        findings: Sequence[Finding],
        confirmed_at: datetime,
    ) -> None:
        self._writable()
        rows = _suggestion_rows(service, fingerprint_id, findings, "traffic", confirmed_at)
        if rows:
            async with self.engine.begin() as conn:
                await _lock_advice(conn, service, fingerprint_id)
                await conn.execute(_UPSERT_TRAFFIC_SUGGESTION, rows)

    async def has_suggestions(self, service: str, fingerprint_id: str) -> bool:
        async with self.engine.connect() as conn:
            found: bool = (
                await conn.execute(_HAS_SUGGESTIONS, {"service": service, "fid": fingerprint_id})
            ).scalar_one()
        return found

    async def sweep(self, service: str, cutoff: datetime) -> None:
        self._writable()
        async with self.engine.begin() as conn:
            for statement in _SWEEPS:
                await conn.execute(statement, {"service": service, "cutoff": cutoff})

    # -- reads -----------------------------------------------------------------

    @staticmethod
    async def _suggestions(
        conn: AsyncConnection, service: str, ids: Sequence[str]
    ) -> dict[str, tuple[SuggestionV1, ...]]:
        found: dict[str, tuple[SuggestionV1, ...]] = dict.fromkeys(ids, ())
        if ids:
            rows = await conn.execute(_SUGGESTIONS, {"service": service, "ids": list(ids)})
            for row in rows.mappings():
                found[row["fingerprint_id"]] += (_suggestion(row),)
        return found

    async def list_queries(self, service: str, query: ListQuery) -> QueryPage:
        statement, values = _list_statement(query)
        async with self.engine.connect() as conn:
            rows = (await conn.execute(text(statement), values | {"service": service})).mappings()
            found = rows.all()
            advice = await self._suggestions(conn, service, [row["id"] for row in found])
        return page_of([_query_row(row, advice[row["id"]]) for row in found], query)

    async def request_view(self, service: str, request_id: str, *, limit: int) -> RequestViewData:
        values = {"service": service, "request_id": request_id, "limit": limit}
        async with self.engine.connect() as conn:
            rows = (await conn.execute(_REQUEST_ROWS, values)).mappings().all()
            advice = await self._suggestions(conn, service, [row["id"] for row in rows])
        total = rows[0]["all_rows"] if rows else 0
        return RequestViewData(
            statements=tuple(
                RequestStatementV1(
                    id=row["id"],
                    scheme=row["scheme"],
                    fingerprint=row["canonical_sql"],
                    kind=row["kind"],
                    calls=row["calls"],
                    total_ms=row["total_ms"],
                    max_ms=row["max_ms"],
                    first_seen=row["first_seen"],
                    last_seen=row["last_seen"],
                    n_plus_one=False,
                    suggestions=advice[row["id"]],
                )
                for row in rows
            ),
            totals=RequestTotalsV1(
                fingerprints=total,
                calls=int(rows[0]["all_calls"]) if rows else 0,
                total_ms=rows[0]["all_ms"] if rows else 0.0,
            ),
            truncated=total > len(rows),
        )

    async def get_query(self, service: str, fingerprint_id: str) -> QueryDetailData | None:
        one = {"service": service, "fid": fingerprint_id}
        async with self.engine.connect() as conn:
            row = (await conn.execute(_GET_FINGERPRINT, one)).mappings().one_or_none()
            if row is None:
                return None
            advice = await self._suggestions(conn, service, [fingerprint_id])
            plan = (await conn.execute(_GET_PLAN, one)).one_or_none()
            samples = (await conn.execute(_RECENT_SAMPLES, one | {"limit": RECENT_SAMPLES})).all()
        return QueryDetailData(
            query=_query_row(row, advice[fingerprint_id]),
            plan=None
            if plan is None
            else PlanV1(
                plan_json=json.loads(plan.plan),
                est_total_cost=plan.cost,
                captured_at=plan.captured_at,
            ),
            recent_samples=tuple(
                SampleV1(duration_ms=d, request_id=rid, sampled_at=at) for d, rid, at in samples
            ),
        )


async def _lock_advice(conn: AsyncConnection, service: str, fingerprint_id: str) -> None:
    """Let one transaction at a time write this fingerprint's suggestions.

    Row locks cannot do it: two workers do not see each other's new rows, so both
    sets would stay, and shared rows in another order would deadlock. The key is
    a 32-bit hash; a collision makes two fingerprints wait for each other.
    """
    key = zlib.crc32(f"{service}/{fingerprint_id}".encode()) - 2**31  # a signed int4
    await conn.execute(_LOCK_ADVICE, {"key": key})


def _batch_rows(service: str, batch: Batch) -> tuple[_Rows, _Rows, _Rows]:
    """The parameters of the three upserts, in key order so that writers never deadlock."""
    fingerprints = [
        {
            "service": service,
            "id": fid,
            "sql": d.canonical_sql,
            "kind": d.kind,
            "first_seen": to_datetime(d.first_seen),
            "last_seen": to_datetime(d.last_seen),
            "calls": d.calls,
            "total_ms": d.total_ms,
            "max_ms": d.max_ms,
            "p50": d.p50_ms,
            "p95": d.p95_ms,
            "p99": d.p99_ms,
        }
        for fid, d in sorted(batch.fingerprints.items())
    ]
    requests = [
        {
            "service": service,
            "request_id": rid,
            "fid": fid,
            "calls": d.calls,
            "total_ms": d.total_ms,
            "max_ms": d.max_ms,
            "first_seen": to_datetime(d.first_seen),
            "last_seen": to_datetime(d.last_seen),
        }
        for (rid, fid), d in sorted(batch.requests.items())
    ]
    samples = [
        {
            "service": service,
            "fid": s.fingerprint_id,
            "request_id": s.request_id,
            "duration_ms": s.duration_ms,
            "sampled_at": to_datetime(s.sampled_at),
        }
        for s in batch.samples
    ]
    return fingerprints, requests, samples


def _suggestion_rows(
    service: str,
    fingerprint_id: str,
    findings: Sequence[Finding],
    origin: SuggestionOrigin,
    confirmed_at: datetime,
) -> list[dict[str, Any]]:
    return [
        {
            "service": service,
            "fid": fingerprint_id,
            "rule_name": f.suggestion.rule_name,
            "source": f.suggestion.source,
            "origin": origin,
            "kind": f.suggestion.kind,
            "sql": f.suggestion.sql or "",
            "rationale": f.suggestion.rationale,
            "confidence": f.suggestion.confidence,
            "verification": f.verdict.status,
            "reason": f.verdict.reason,
            "before": f.verdict.est_cost_before,
            "after": f.verdict.est_cost_after,
            "first_seen": confirmed_at,
            "confirmed_at": confirmed_at,
        }
        for f in findings
    ]


def _suggestion(row: RowMapping) -> SuggestionV1:
    return SuggestionV1(
        rule_name=row["rule_name"],
        source=row["source"],
        origin=row["origin"],
        kind=row["kind"],
        sql=row["sql"] or None,
        rationale=row["rationale"],
        confidence=row["confidence"],
        verification=VerdictV1(
            status=row["verification"],
            reason=row["verification_reason"],
            est_cost_before=row["est_cost_before"],
            est_cost_after=row["est_cost_after"],
        ),
        first_seen=row["first_seen"],
        last_confirmed_at=row["last_confirmed_at"],
    )


def _query_row(row: RowMapping, suggestions: tuple[SuggestionV1, ...]) -> QueryRowV1:
    return QueryRowV1(
        id=row["id"],
        scheme=row["scheme"],
        fingerprint=row["canonical_sql"],
        kind=row["kind"],
        first_seen=row["first_seen"],
        last_seen=row["last_seen"],
        call_count=row["call_count"],
        total_ms=row["total_ms"],
        max_ms=row["max_ms"],
        mean_ms=row["total_ms"] / row["call_count"],
        p50_ms=row["p50_ms"],
        p95_ms=row["p95_ms"],
        p99_ms=row["p99_ms"],
        has_plan=row["has_plan"],
        suggestions=suggestions,
    )


def _list_statement(query: ListQuery) -> tuple[str, dict[str, Any]]:
    """The keyset query for one page: constant SQL pieces and bound values."""
    column = _ORDER_COLUMNS[query.order]
    parts, values = [_FINGERPRINT], dict[str, Any](limit=query.limit + 1)
    if query.since is not None:
        parts.append("AND f.last_seen >= :since")
        values["since"] = query.since
    if query.min_max_ms is not None:
        parts.append("AND f.max_ms >= :min_max_ms")
        values["min_max_ms"] = query.min_max_ms
    for wanted, exists in ((query.has_suggestion, _HAS_SUGGESTION), (query.has_plan, _HAS_PLAN)):
        if wanted is not None:
            parts.append(f"AND {exists}" if wanted else f"AND NOT {exists}")
    if query.kind == "unknown":
        parts.append("AND f.statement_kind IS NULL")
    elif query.kind is not None:
        parts.append("AND f.statement_kind = :kind")
        values["kind"] = query.kind
    if query.cursor is not None:
        parts.append(f"AND ({column} < :after OR ({column} = :after AND f.id > :after_id))")
        values |= {"after": query.cursor.value, "after_id": query.cursor.id}
    parts.append(f"ORDER BY {column} DESC, f.id LIMIT :limit")
    return " ".join(parts), values
