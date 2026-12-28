---
title: "Store schema"
description: "The tables of the slowquery schema in Postgres, what each version changed, and how an upgrade runs."
section: reference
order: 5
---

The Postgres store keeps its tables in the schema `slowquery`. Read them if you like, but use the
[routes](http-v1.md) in code: the tables can change in a minor release, with a migration.

## Version 2

```sql
CREATE SCHEMA IF NOT EXISTS slowquery;

CREATE TABLE slowquery.schema_version (
    version integer PRIMARY KEY,
    applied_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE slowquery.query_fingerprints (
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
    scheme smallint NOT NULL DEFAULT 1
        CONSTRAINT ck_query_fingerprints_scheme CHECK (scheme IN (1, 2)),
    statement_kind text
        CONSTRAINT ck_query_fingerprints_kind
        CHECK (statement_kind IN ('select', 'insert', 'update', 'delete', 'merge', 'utility')),
    PRIMARY KEY (service, id)
);
CREATE INDEX ix_query_fingerprints_service_last_seen
    ON slowquery.query_fingerprints (service, last_seen);

CREATE TABLE slowquery.request_stats (            -- unchanged from version 1
    service text NOT NULL,
    request_id text NOT NULL,
    fingerprint_id text NOT NULL,
    calls bigint NOT NULL CHECK (calls > 0),
    total_ms double precision NOT NULL CHECK (total_ms >= 0),
    max_ms double precision NOT NULL CHECK (max_ms >= 0),
    first_seen timestamptz NOT NULL,
    last_seen timestamptz NOT NULL,
    PRIMARY KEY (service, request_id, fingerprint_id)
);
CREATE INDEX ix_request_stats_service_last_seen ON slowquery.request_stats (service, last_seen);

CREATE TABLE slowquery.query_samples (            -- unchanged from version 1
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    service text NOT NULL,
    fingerprint_id text NOT NULL,
    request_id text,
    duration_ms double precision NOT NULL CHECK (duration_ms >= 0),
    sampled_at timestamptz NOT NULL
);
CREATE INDEX ix_query_samples_service_fp_sampled_at
    ON slowquery.query_samples (service, fingerprint_id, sampled_at DESC);
CREATE INDEX ix_query_samples_service_sampled_at ON slowquery.query_samples (service, sampled_at);

CREATE TABLE slowquery.explain_plans (
    service text NOT NULL,
    fingerprint_id text NOT NULL CHECK (fingerprint_id ~ '^[0-9a-f]{16}$'),
    plan_json jsonb NOT NULL,
    cost double precision CHECK (cost >= 0),       -- served as est_total_cost; 0.2.1 reads "cost"
    captured_at timestamptz NOT NULL,
    PRIMARY KEY (service, fingerprint_id)
);
CREATE INDEX ix_explain_plans_service_captured_at ON slowquery.explain_plans (service, captured_at);

CREATE TABLE slowquery.suggestions (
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
    applied_at timestamptz CONSTRAINT ck_suggestions_applied_at CHECK (applied_at IS NULL),  -- 0.2.1 reads it
    CONSTRAINT uq_suggestions_service_fp_rule_sql UNIQUE (service, fingerprint_id, rule_name, sql),
    CONSTRAINT ck_suggestions_index_sql CHECK ((kind = 'index') = (sql <> '')),
    CONSTRAINT ck_suggestions_index_verification
        CHECK ((kind = 'index') = (verification <> 'not_applicable')),
    CONSTRAINT ck_suggestions_reason
        CHECK ((verification = 'unverified') = (verification_reason IS NOT NULL)),
    CONSTRAINT ck_suggestions_costs CHECK (est_cost_after IS NULL OR est_cost_before IS NOT NULL)
);
CREATE INDEX ix_suggestions_service_last_confirmed
    ON slowquery.suggestions (service, last_confirmed_at);
```

There are no foreign keys. A plan can arrive before the first statistics of its statement, and old rows leave each table
by their own age.

`applied_at` is always empty, and `cost` keeps its old name. Both are there for 0.2.1, which reads them.

## How an upgrade runs

At each start the library reads `max(version)` from `schema_version`. When it is the newest version, nothing else happens
and no lock is taken. Otherwise the library takes a lock, reads the version again, and applies each missing step in one
transaction. A failure leaves the old version complete.

## History

| Version | Release | What changed |
|---|---|---|
| 1 | 0.2.0 | The first schema |
| 2 | 0.3.0 | Statistics say how their id was made and what kind of statement it is. Plans and suggestions belong to a service, and suggestions carry their rule, confidence and verdict. Both tables start empty |

## Look for yourself

This lists the statements that cost the most:

```sql
SELECT canonical_sql, call_count, round(total_ms::numeric) AS total_ms, round(max_ms::numeric) AS max_ms
FROM slowquery.query_fingerprints
WHERE service = 'shop'
ORDER BY total_ms DESC
LIMIT 10;
```

To remove everything the library stored, stop it first and drop the schema:

```sql
DROP SCHEMA slowquery CASCADE;
```
