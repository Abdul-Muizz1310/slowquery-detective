---
title: "Settings"
description: "Every SLOWQUERY environment variable: its type, its default, the values it takes and what it changes."
section: reference
order: 1
---

Each variable is a field of `SlowquerySettings` or `LlmConfig`: `SLOWQUERY_THRESHOLD_MS` is `threshold_ms`.
An argument of `install()` wins over a `settings` object, which wins over the environment. See
[configure](../guides/configure.md) for how to choose values. This page is generated from the source.

## The library

| Variable | Type | Default | Allowed | Meaning |
|---|---|---|---|---|
| `SLOWQUERY_ENABLED` | bool | `true` | `true` or `false` | Kill switch: false attaches nothing; the routes answer 503, the status 200. |
| `SLOWQUERY_THRESHOLD_MS` | int | `100` | 1 to 600,000 | Statements that take at least this long, in milliseconds, are sampled and explained. |
| `SLOWQUERY_SAMPLE_RATE` | float | `1.0` | 0 to 1 | Fraction (0.0 to 1.0) of statements recorded outside a request with a trusted id. |
| `SLOWQUERY_STORE_URL` | secret text | not set | a `postgres://`, `postgresql://`, `postgresql+asyncpg://` or `postgresql+psycopg://` URL | The Postgres that holds the `slowquery` schema; without it, the store is in memory. |
| `SLOWQUERY_RETENTION_S` | int | `604800` | 60 to 31,536,000 | Seconds that statistics, plans and suggestions are kept. |
| `SLOWQUERY_MOUNT_PATH` | text | `/_slowquery` | starts with `/`, does not end with it | Where the read routes are mounted. Who may read them is the `authorize` hook's decision. |
| `SLOWQUERY_FLUSH_INTERVAL_S` | float | `2.0` | 0.5 to 60 | Seconds between two writes to the store. |
| `SLOWQUERY_TRUST_ALL_REQUEST_IDS` | bool | `false` | `true` or `false` | true counts every valid X-Request-Id, whoever sends it. Prefer install(trust_request=...). |
| `SLOWQUERY_MAX_REQUEST_IDS_PER_FLUSH` | int | `256` | 1 to 10,000 | New request ids stored per flush; the rest are dropped and counted. |
| `SLOWQUERY_EXPLAIN_ENABLED` | bool | `true` | `true` or `false` | false: no EXPLAIN, no rules, no verification. |
| `SLOWQUERY_EXPLAIN_URL` | secret text | not set | as `SLOWQUERY_STORE_URL` | Another database to run EXPLAIN on, such as a read replica; without it, the host engine's. |
| `SLOWQUERY_EXPLAIN_STATEMENT_TIMEOUT_MS` | int | `2000` | 100 to 30,000 | Server-side limit of each statement in an EXPLAIN job, in milliseconds. |
| `SLOWQUERY_EXPLAIN_LOCK_TIMEOUT_MS` | int | `500` | 10 to 10,000 | Longest wait for a lock in an EXPLAIN job, in milliseconds. |
| `SLOWQUERY_EXPLAIN_JOB_TIMEOUT_S` | float | `10.0` | 1 to 60 | Client-side limit of one whole EXPLAIN job, in seconds. |
| `SLOWQUERY_EXPLAIN_COOLDOWN_S` | float | `60.0` | 1 to 86,400 | Seconds before the same statement is explained again. |
| `SLOWQUERY_EXPLAIN_QUEUE_SIZE` | int | `256` | 1 to 4,096 | Slow statements that can wait for EXPLAIN; more are dropped and counted. |
| `SLOWQUERY_VERIFY_ENABLED` | bool | `true` | `true` or `false` | Check each suggested index with a hypothetical one, when HypoPG is installed. |
| `SLOWQUERY_VERIFY_MIN_COST_REDUCTION` | float | `0.5` | 0.05 to 0.95 | Share of the estimated cost an index must save to count as verified. |
| `SLOWQUERY_VERIFY_MIN_BASELINE_COST` | float | `100.0` | 0 to 1,000,000,000,000 | A plan cheaper than this, in planner units, is not worth an index. |
| `SLOWQUERY_VERIFY_MAX_CANDIDATES` | int | `3` | 1 to 10 | Index candidates checked per EXPLAIN job. |
| `SLOWQUERY_SEQ_SCAN_MIN_TABLE_ROWS` | int | `1000` | 1 to 1,000,000,000,000 | Tables with fewer rows get no index advice for a sequential scan or a join. |
| `SLOWQUERY_SEQ_SCAN_MAX_SELECTIVITY` | float | `0.05` | 0.000001 to 0.5 | A sequential scan that keeps more than this share of the table gets no advice. |
| `SLOWQUERY_LOW_CARDINALITY_FRACTION` | float | `0.1` | 0.001 to 1 | An index whose key matches more than this share of the rows stays unverified. |
| `SLOWQUERY_SORT_MIN_COST` | float | `1000.0` | 0 to 1,000,000,000,000 | Sorts cheaper than this, in planner units, get no advice. |
| `SLOWQUERY_SELECT_STAR_MIN_COLUMNS` | int | `20` | 1 to 1,600 | SELECT * is reported above this many columns. |
| `SLOWQUERY_N_PLUS_ONE_MIN_CALLS` | int | `10` | 2 to 10,000 | Calls of one SELECT in one request that make an N+1. |
| `SLOWQUERY_LLM_ENABLED` | bool | `false` | `true` or `false` | true asks a model when no rule finds an index. It needs the key and the models below. |

## The LLM fallback

These are read only when `SLOWQUERY_LLM_ENABLED` is `true`. See
[the LLM fallback](../guides/llm-fallback.md).

| Variable | Type | Default | Allowed | Meaning |
|---|---|---|---|---|
| `SLOWQUERY_LLM_API_KEY` | secret text | required | not empty | The OpenRouter key. Keep it out of the repository. |
| `SLOWQUERY_LLM_MODELS` | list, with commas | required | 1 to 3 different slugs, `vendor/model` | One to three OpenRouter model slugs, separated by commas, tried in order. |
| `SLOWQUERY_LLM_BASE_URL` | text | `https://openrouter.ai/api/v1` | `https` only | The OpenRouter endpoint. https only. |
| `SLOWQUERY_LLM_CALLS_PER_HOUR` | int | `10` | 1 to 100 | Model requests allowed per hour and per install. |
| `SLOWQUERY_LLM_COOLDOWN_S` | float | `3600.0` | 60 to 86,400 | Seconds before a model is asked about the same statement again. |
| `SLOWQUERY_LLM_PER_MODEL_TIMEOUT_S` | float | `15.0` | 1 to 60 | Longest wait for one model, in seconds. |
| `SLOWQUERY_LLM_DEADLINE_S` | float | `20.0` | 1 to 120 | Longest wait for all of them together, in seconds. |
| `SLOWQUERY_LLM_TEMPERATURE` | float | `0.1` | 0 to 0.3 | Sampling temperature of the model. |
| `SLOWQUERY_LLM_MIN_CONFIDENCE` | float | `0.4` | 0 to 1 | Answers below this confidence are dropped. |
