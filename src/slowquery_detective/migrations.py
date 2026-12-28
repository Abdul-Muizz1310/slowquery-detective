"""The store's schema versions and how a database reaches the newest one (spec 08, section 12.2).

A migration is a tuple of SQL statements. The runner applies the missing ones
in one transaction under an advisory lock, so processes that start together
wait for each other, and a failure leaves the old version whole.

Version 2 keeps every column a 0.2.1 read selects, with its name and type: a
rolled-back 0.2.1, and the old instance during a deploy, keep reading.

Internal: not part of the public API.
"""

from __future__ import annotations

from typing import Final

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from slowquery_detective.errors import StoreSchemaTooNewError

__all__: list[str] = []

LATEST: Final = 2
LOCK_KEY: Final = 0x736C6F77  # "slow" in ASCII, as in 0.2

# Not to_regclass(): it may answer from the backend's catalog cache, which waiting for an
# advisory lock does not refresh. A query on the catalog itself sees every commit.
_VERSION_TABLE = text(
    "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_class c"
    " JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace"
    " WHERE n.nspname = 'slowquery' AND c.relname = 'schema_version')"
)
_VERSION = text("SELECT coalesce(max(version), 0) FROM slowquery.schema_version")
_LOCK = text("SELECT pg_advisory_xact_lock(:key)")

# 0.2.1's DDL. It creates only what is missing, so it also repairs a store whose
# version table is gone.
_VERSION_1: Final[tuple[str, ...]] = (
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
    "INSERT INTO slowquery.schema_version (version) VALUES (1) ON CONFLICT (version) DO NOTHING",
)

# Plans and suggestions gain a service and are recreated empty: version 1's hold scheme 1 ids,
# which this version never writes again.
# IF NOT EXISTS: a version 2 store whose version table is gone runs this again.
_VERSION_2: Final[tuple[str, ...]] = (
    "ALTER TABLE slowquery.query_fingerprints ADD COLUMN IF NOT EXISTS scheme smallint NOT NULL DEFAULT 1"
    " CONSTRAINT ck_query_fingerprints_scheme CHECK (scheme IN (1, 2))",
    "ALTER TABLE slowquery.query_fingerprints ADD COLUMN IF NOT EXISTS statement_kind text"
    " CONSTRAINT ck_query_fingerprints_kind"
    " CHECK (statement_kind IN ('select', 'insert', 'update', 'delete', 'merge', 'utility'))",
    "DROP TABLE slowquery.explain_plans",
    """CREATE TABLE slowquery.explain_plans (
        service text NOT NULL,
        fingerprint_id text NOT NULL CHECK (fingerprint_id ~ '^[0-9a-f]{16}$'),
        plan_json jsonb NOT NULL,
        cost double precision CHECK (cost >= 0),
        captured_at timestamptz NOT NULL,
        PRIMARY KEY (service, fingerprint_id)
    )""",
    "CREATE INDEX ix_explain_plans_service_captured_at"
    " ON slowquery.explain_plans (service, captured_at)",
    "DROP TABLE slowquery.suggestions",
    # applied_at stays for 0.2.1's reads, always null.
    """CREATE TABLE slowquery.suggestions (
        id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
        service text NOT NULL,
        fingerprint_id text NOT NULL CHECK (fingerprint_id ~ '^[0-9a-f]{16}$'),
        rule_name text NOT NULL CHECK (rule_name ~ '^[a-z][a-z0-9_]{0,47}$'),
        source text NOT NULL CHECK (source IN ('rules', 'llm')),
        origin text NOT NULL CHECK (origin IN ('plan', 'traffic')),
        kind text NOT NULL CHECK (kind IN ('index', 'rewrite', 'denormalize', 'partition')),
        sql text NOT NULL DEFAULT '',
        rationale text NOT NULL CHECK (length(rationale) BETWEEN 1 AND 1000),
        confidence double precision NOT NULL CHECK (confidence >= 0 AND confidence <= 1),
        verification text NOT NULL
            CHECK (verification IN ('verified', 'unverified', 'not_applicable')),
        verification_reason text CHECK (verification_reason IN (
            'extension_missing', 'verification_disabled', 'planner_did_not_use_index',
            'cost_reduction_below_margin', 'baseline_cost_below_minimum', 'low_selectivity',
            'no_statistics', 'verification_failed', 'verification_cap')),
        est_cost_before double precision CHECK (est_cost_before >= 0),
        est_cost_after double precision CHECK (est_cost_after >= 0),
        first_seen timestamptz NOT NULL,
        last_confirmed_at timestamptz NOT NULL,
        applied_at timestamptz CONSTRAINT ck_suggestions_applied_at CHECK (applied_at IS NULL),
        CONSTRAINT uq_suggestions_service_fp_rule_sql
            UNIQUE (service, fingerprint_id, rule_name, sql),
        CONSTRAINT ck_suggestions_index_sql CHECK ((kind = 'index') = (sql <> '')),
        CONSTRAINT ck_suggestions_index_verification
            CHECK ((kind = 'index') = (verification <> 'not_applicable')),
        CONSTRAINT ck_suggestions_reason
            CHECK ((verification = 'unverified') = (verification_reason IS NOT NULL)),
        CONSTRAINT ck_suggestions_costs
            CHECK (est_cost_after IS NULL OR est_cost_before IS NOT NULL)
    )""",
    "CREATE INDEX ix_suggestions_service_last_confirmed"
    " ON slowquery.suggestions (service, last_confirmed_at)",
    "INSERT INTO slowquery.schema_version (version) VALUES (2)",
)

MIGRATIONS: Final = (_VERSION_1, _VERSION_2)  # MIGRATIONS[k] leads to version k + 1


async def read_version(conn: AsyncConnection) -> int | None:
    """The store's version, or ``None`` when the database holds no store."""
    if not (await conn.execute(_VERSION_TABLE)).scalar_one():
        return None
    version: int = (await conn.execute(_VERSION)).scalar_one()
    return version


def _check(version: int | None) -> int:
    if version is not None and version > LATEST:
        raise StoreSchemaTooNewError(version, LATEST)
    return version or 0


async def migrate(engine: AsyncEngine) -> None:
    """Bring the store to :data:`LATEST`. Takes no lock when it is there already.

    Raises:
        StoreSchemaTooNewError: a newer release wrote the schema.
    """
    async with engine.begin() as conn:
        if _check(await read_version(conn)) == LATEST:
            return
        await conn.execute(_LOCK, {"key": LOCK_KEY})
        # Another process may have migrated while this one waited.
        for statements in MIGRATIONS[_check(await read_version(conn)) :]:
            for statement in statements:
                await conn.execute(text(statement))
