"""Every SQL statement of slowquery-detective 0.2.1's Postgres store, verbatim.

Copied from ``src/slowquery_detective/pg_store.py`` at tag ``v0.2.1``. ST-02, ST-07
and ST-21 run them against a version 2 store: a rolled-back 0.2.1, and the old
instance during a deploy overlap, must keep reading. Never edit a statement here.
"""

from __future__ import annotations

from typing import Final

SCHEMA_VERSION: Final = 1
# pg_advisory_xact_lock key: "slow" in ASCII.
_LOCK_KEY: Final = 0x736C6F77

_SQL_SCHEMA_PRESENT: Final = (
    "SELECT to_regclass('slowquery.query_fingerprints') IS NOT NULL"
    " AND to_regclass('slowquery.request_stats') IS NOT NULL"
    " AND to_regclass('slowquery.query_samples') IS NOT NULL"
    " AND to_regclass('slowquery.explain_plans') IS NOT NULL"
    " AND to_regclass('slowquery.suggestions') IS NOT NULL"
    " AND to_regclass('slowquery.schema_version') IS NOT NULL"
)
_SQL_LOCK: Final = "SELECT pg_advisory_xact_lock(:key)"

DDL: Final[tuple[str, ...]] = (
    "CREATE SCHEMA IF NOT EXISTS slowquery",
    """CREATE TABLE IF NOT EXISTS slowquery.query_fingerprints (
        service text NOT NULL,
        id text NOT NULL CHECK (id ~ '^[0-9a-f]{16}$'),
        canonical_sql text NOT NULL,
        first_seen timestamptz NOT NULL,
        last_seen timestamptz NOT NULL,
        call_count bigint NOT NULL CHECK (call_count > 0),
        total_ms double precision NOT NULL CHECK (total_ms >= 0),
        max_ms double precision NOT NULL CHECK (max_ms >= 0),
        p50_ms double precision,
        p95_ms double precision,
        p99_ms double precision,
        PRIMARY KEY (service, id)
    )""",
    "CREATE INDEX IF NOT EXISTS ix_query_fingerprints_service_last_seen"
    " ON slowquery.query_fingerprints (service, last_seen)",
    """CREATE TABLE IF NOT EXISTS slowquery.request_stats (
        service text NOT NULL,
        request_id text NOT NULL,
        fingerprint_id text NOT NULL,
        calls bigint NOT NULL CHECK (calls > 0),
        total_ms double precision NOT NULL CHECK (total_ms >= 0),
        max_ms double precision NOT NULL CHECK (max_ms >= 0),
        first_seen timestamptz NOT NULL,
        last_seen timestamptz NOT NULL,
        PRIMARY KEY (service, request_id, fingerprint_id)
    )""",
    "CREATE INDEX IF NOT EXISTS ix_request_stats_service_last_seen"
    " ON slowquery.request_stats (service, last_seen)",
    """CREATE TABLE IF NOT EXISTS slowquery.query_samples (
        id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
        service text NOT NULL,
        fingerprint_id text NOT NULL,
        request_id text,
        duration_ms double precision NOT NULL CHECK (duration_ms >= 0),
        sampled_at timestamptz NOT NULL
    )""",
    "CREATE INDEX IF NOT EXISTS ix_query_samples_service_fp_sampled_at"
    " ON slowquery.query_samples (service, fingerprint_id, sampled_at DESC)",
    "CREATE INDEX IF NOT EXISTS ix_query_samples_service_sampled_at"
    " ON slowquery.query_samples (service, sampled_at)",
    """CREATE TABLE IF NOT EXISTS slowquery.explain_plans (
        fingerprint_id text PRIMARY KEY,
        plan_json jsonb NOT NULL,
        cost double precision,
        captured_at timestamptz NOT NULL
    )""",
    """CREATE TABLE IF NOT EXISTS slowquery.suggestions (
        id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
        fingerprint_id text NOT NULL,
        kind text NOT NULL CHECK (kind IN ('index', 'rewrite', 'denormalize', 'partition')),
        source text NOT NULL CHECK (source IN ('rules', 'llm')),
        sql text NOT NULL DEFAULT '',
        rationale text NOT NULL,
        applied_at timestamptz,
        created_at timestamptz NOT NULL DEFAULT now(),
        CONSTRAINT uq_suggestions_fp_kind_sql UNIQUE (fingerprint_id, kind, sql)
    )""",
    """CREATE TABLE IF NOT EXISTS slowquery.schema_version (
        version integer PRIMARY KEY,
        applied_at timestamptz NOT NULL DEFAULT now()
    )""",
    f"INSERT INTO slowquery.schema_version (version) VALUES ({SCHEMA_VERSION})"
    " ON CONFLICT (version) DO NOTHING",
)

_SQL_UPSERT_FINGERPRINT: Final = """
INSERT INTO slowquery.query_fingerprints AS f
    (service, id, canonical_sql, first_seen, last_seen, call_count, total_ms, max_ms,
     p50_ms, p95_ms, p99_ms)
VALUES (:service, :id, :sql, :first_seen, :last_seen, :calls, :total_ms, :max_ms,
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
"""
_SQL_UPSERT_REQUEST: Final = """
INSERT INTO slowquery.request_stats AS r
    (service, request_id, fingerprint_id, calls, total_ms, max_ms, first_seen, last_seen)
VALUES (:service, :request_id, :fid, :calls, :total_ms, :max_ms, :first_seen, :last_seen)
ON CONFLICT (service, request_id, fingerprint_id) DO UPDATE SET
    calls = r.calls + EXCLUDED.calls,
    total_ms = r.total_ms + EXCLUDED.total_ms,
    max_ms = GREATEST(r.max_ms, EXCLUDED.max_ms),
    first_seen = LEAST(r.first_seen, EXCLUDED.first_seen),
    last_seen = GREATEST(r.last_seen, EXCLUDED.last_seen)
"""
_SQL_INSERT_SAMPLE: Final = """
INSERT INTO slowquery.query_samples (service, fingerprint_id, request_id, duration_ms, sampled_at)
VALUES (:service, :fid, :request_id, :duration_ms, :sampled_at)
"""
_SQL_UPSERT_PLAN: Final = """
INSERT INTO slowquery.explain_plans AS p (fingerprint_id, plan_json, cost, captured_at)
VALUES (:fid, CAST(:plan AS jsonb), :cost, :captured_at)
ON CONFLICT (fingerprint_id) DO UPDATE SET
    plan_json = EXCLUDED.plan_json, cost = EXCLUDED.cost, captured_at = EXCLUDED.captured_at
WHERE EXCLUDED.captured_at >= p.captured_at
"""
_SQL_INSERT_SUGGESTION: Final = """
INSERT INTO slowquery.suggestions (fingerprint_id, kind, source, sql, rationale)
VALUES (:fid, :kind, :source, :sql, :rationale)
ON CONFLICT (fingerprint_id, kind, sql) DO NOTHING
"""
_SQL_SWEEP_SAMPLES: Final = (
    "DELETE FROM slowquery.query_samples WHERE service = :service AND sampled_at < :cutoff"
)
_SQL_SWEEP_REQUESTS: Final = (
    "DELETE FROM slowquery.request_stats WHERE service = :service AND last_seen < :cutoff"
)

_FP_COLUMNS: Final = (
    "id, canonical_sql, first_seen, last_seen, call_count, total_ms, max_ms, p50_ms, p95_ms, p99_ms"
)
_SQL_LIST: Final = (
    f"SELECT {_FP_COLUMNS} FROM slowquery.query_fingerprints WHERE service = :service"
    " ORDER BY total_ms DESC, id LIMIT :limit"
)
_SQL_LIST_SINCE: Final = (
    f"SELECT {_FP_COLUMNS} FROM slowquery.query_fingerprints"
    " WHERE service = :service AND last_seen >= :since ORDER BY total_ms DESC, id LIMIT :limit"
)
_REQ_SELECT: Final = (
    "SELECT r.fingerprint_id, f.canonical_sql, r.first_seen, r.last_seen, r.calls,"
    " r.total_ms, r.max_ms FROM slowquery.request_stats r"
    " JOIN slowquery.query_fingerprints f ON f.service = r.service AND f.id = r.fingerprint_id"
    " WHERE r.service = :service AND r.request_id = :request_id"
)
_SQL_LIST_REQUEST: Final = f"{_REQ_SELECT} ORDER BY r.total_ms DESC, r.fingerprint_id LIMIT :limit"
_SQL_LIST_REQUEST_SINCE: Final = (
    f"{_REQ_SELECT} AND r.last_seen >= :since ORDER BY r.total_ms DESC, r.fingerprint_id"
    " LIMIT :limit"
)
_SQL_SUGGESTIONS_FOR: Final = (
    "SELECT fingerprint_id, kind, source, sql, rationale, applied_at FROM slowquery.suggestions"
    " WHERE fingerprint_id = ANY(:ids) ORDER BY id"
)
_SQL_GET_FINGERPRINT: Final = (
    f"SELECT {_FP_COLUMNS} FROM slowquery.query_fingerprints WHERE service = :service AND id = :fid"
)
_SQL_GET_PLAN: Final = (
    "SELECT plan_json::text, cost, captured_at FROM slowquery.explain_plans"
    " WHERE fingerprint_id = :fid"
)
_SQL_RECENT_SAMPLES: Final = (
    "SELECT duration_ms, request_id, sampled_at FROM slowquery.query_samples"
    " WHERE service = :service AND fingerprint_id = :fid"
    " ORDER BY sampled_at DESC, id DESC LIMIT :limit"
)
