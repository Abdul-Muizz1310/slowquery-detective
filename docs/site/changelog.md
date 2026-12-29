---
title: "Changelog"
description: "Every slowquery-detective release, newest first, with its breaking changes."
section: changelog
order: 0
---

Each release lists its breaking changes first. Versions follow [Semantic Versioning](https://semver.org/):
before 1.0, a minor release may break the public API.

## 0.3.0rc1 - 2026-12-29

A release candidate. Suggested indexes are now checked against the planner before you see them, request ids
count only when you trust the caller, and the core runs without a web framework.

### Breaking

- `install()` returns a `Detective` with `settings`, `store`, `flush()` and `status()`. It returned `None`.
- A request id counts only once it is trusted, and the default is to trust none. Pass
  `trust_request=`, call `trust_current_request()`, or set `SLOWQUERY_TRUST_ALL_REQUEST_IDS=true` for the 0.2
  behavior.
- `sample_rate` applies to every statement outside a trusted request. 0.2 recorded every statement that carried
  an id.
- `authorize` may be a plain function or an async one.
- `httpx` moved to the `llm` extra. `LlmConfig` needs `models` and `api_key`; it loses `enabled`,
  `model_primary`, `model_fast`, `model_fallback` and `per_fingerprint_cooldown_seconds`, and gains
  `calls_per_hour` and `cooldown_s`.
- `StoreWriter` has a new interface: plans and suggestions belong to a service, lists are paged, and the 0.2
  methods are gone. `slowquery_detective.testing.check_store_contract` checks an implementation.
- An engine belongs to one app. A second app that installs on it gets a `ValueError`.
- Internal modules moved: `fingerprint`, `plan_scrub`, `schemas`, `rules`, `middleware`, `router` and
  `llm_explainer` are gone. The public names are in the package root, `core`, `tagging`, `testing`, `verify`
  and `errors`.
- Loggers are named `slowquery_detective.*`, and so is every event.
- The `fastapi` extra lists `fastapi` only.
- The package is classified as Beta, for Python 3.12, 3.13 and 3.14.
- `app.state` holds the handle as `slowquery`. `slowquery_runtime`, `slowquery_store`, `slowquery_worker` and
  `slowquery_buffer` are gone.

To upgrade from 0.2:

1. Pin `slowquery-detective[fastapi,postgres]==0.3.0rc1`.
2. Pass `trust_request=`, a plain function that reads what your auth layer already verified. An async function
   raises `TypeError`. Without it, no request ids are recorded.
3. Move the values you computed in code to `SLOWQUERY_*` variables, or keep the arguments.
4. `current_request_id`, `request_scope` and `slowquery_detective.tagging.RequestIdMiddleware` keep their
   import paths.
5. Rename loggers in your logging configuration to `slowquery_detective.*`.
6. The first start migrates the store to schema version 2 in one transaction. Statistics stay; stored plans and
   suggestions are dropped and collected again. A 0.2.1 instance that still runs keeps reading, and keeps
   writing statistics; its plan and suggestion writes fail and are logged.
7. Fingerprint ids change. Old rows leave with the retention period.
8. The 0.2 routes stay, and leave out index suggestions that are not verified. The `/v1` routes show them all,
   with verdicts and costs.
9. A reader that may reach another process than the one that ran a statement waits
   `SLOWQUERY_FLUSH_INTERVAL_S` plus 1 second first.
10. Run `CREATE EXTENSION hypopg` on the database to get verified suggestions.
11. `SLOWQUERY_ENABLED=false` turns the library off without a code change.

### Added

- Index suggestions are verified with HypoPG when the extension is installed: the planner must choose the index
  and save at least half of the estimated cost. Each suggestion carries a verdict, a reason and both costs.
- `SlowquerySettings` and a `SLOWQUERY_*` variable for every option, with a kill switch.
- `GET {mount_path}/v1/queries`, `/v1/queries/{id}`, `/v1/requests/{id}` and `/v1/status`, with cursors, filters
  and a JSON Schema.
- `slowquery_detective.core`: fingerprints, plans, rules and schemas with only `sqlglot` and `pydantic`, and
  `replay_json` for a browser.
- `slowquery_detective.testing`: `drain`, `request_statements` and `check_store_contract`.
- `slowquery_detective.verify.verify_suggestions` checks suggestions in process.
- `install(rules=...)` takes rules of your own.

### Changed

- Fingerprint scheme 2: every fingerprint id changes. A tokenizer removes the literals before sqlglot reads a
  statement, lists collapse in the form SQLAlchemy emits for asyncpg and psycopg, `IS NULL` stays, quoted
  identifiers keep their case, and a utility statement keeps its keywords and object names.
- The store has schema version 2, with migrations that run under an advisory lock. The tables `explain_plans` and
  `suggestions` are dropped and made again, empty.
- Rules read real plans, the catalog and the parsed statement. `seq_scan_large_table` is
  `selective_seq_scan`, `missing_fk_index` is `join_key_index`, and `n_plus_one_suspicion` is `n_plus_one`, which
  now counts the calls of one trusted request.
- Suggested DDL is always `CREATE INDEX CONCURRENTLY IF NOT EXISTS`, quoted and with its schema.
- `EXPLAIN` runs on a private connection, in a read-only transaction with timeouts that always rolls back.
- `select_star_wide_table` can fire: plans are read with their output columns.
- The 0.2 routes list only suggestions that are verified or need no check, and `applied_at` is always `null`.
- Model suggestions have the rule name `llm_fallback`.
- `sqlglot` is `>=30.34.0,<31`.

### Removed

- The default model slugs of the LLM fallback. `minimax/minimax-m3.1-flash:free` left OpenRouter on 2026-10-26,
  and its tier then answered 404. Name the models you want.

### Fixed

- Two workers that wrote the suggestions of one statement at once could leave both sets, or deadlock.
- An index on a wrong table, an unquoted name or an expression Postgres rejects is no longer suggested.
- The store outage no longer logs a traceback every two seconds.
- In-process maps are bounded, and percentiles and batches are computed off the event loop.

### Security

- Anyone could write rows under a request id of their choice. An id is now stored only when the host trusts the
  request.
- Passwords in `ALTER ROLE`, values in `SET` and paths in `COPY` no longer reach the store or a log.
- An index proposed by a model is read, checked against the catalog and written again by the library. Its text
  never reaches the database.

## 0.2.1 - 2026-10-20

### Added

- `request_scope(request_id)`, exported from the package root: a context manager (`with` or
  `async with`) that attributes the statements run inside it to `request_id`, for work that runs
  outside the request that caused it, such as a background job processing an upload. It restores the
  previous id on exit, also on an exception, so scopes nest; tasks created inside it keep the id. The
  id must pass the `X-Request-Id` rule: an invalid id raises `ValueError`, a non-`str` raises
  `TypeError`. This replaces setting the library's private context variable.

## 0.2.0 - 2026-10-20

Fleet observability: install the library in every backend, keep what it sees in the service's own
Postgres, and ask any service which queries one request caused.

### Breaking

- `install()` requires a keyword-only `service` (`[a-z0-9][a-z0-9_-]{0,63}`), and `engine` must be
  an `AsyncEngine`. Every argument is validated before anything is wired.
- The static shared secret is gone: `SLOWQUERY_PLATFORM_TOKEN` and the `X-Platform-Token` check are
  no longer read. Access to the routes is whatever the new `authorize(request) -> bool` hook decides;
  with no hook, every route answers 403.
- `dashboard_router` is removed, and with it `GET /api/queries`, `GET /api/queries/{id}`,
  `POST /api/queries/{id}/apply` and `GET /api/stream`. `install()` now mounts two read routes itself,
  `GET {mount_path}/queries` and `GET {mount_path}/queries/{id}` (`mount_path` defaults to
  `/_slowquery`). Applying DDL over HTTP is no longer part of the library, so `DEMO_MODE` is not read
  either.
- `store_url` means "persist to this Postgres" (schema `slowquery`); it no longer defaults to the
  engine's URL. Without `store_url` or `store`, the in-memory store is used.
- `StoreWriter` is an abstract base with a new interface (`start`, `write_batch`, `upsert_plan`,
  `insert_suggestions`, `sweep`, `list_queries`, `list_request_queries`, `get_query`, `close`);
  0.1 subclasses must be rewritten.
- `ExplainJob` carries the statement, its parameters and the recent call count;
  `ExplainWorker.plan_cache_get`, `CachedPlan` and `synthesize_params` are removed. The `rules`
  callable is called with `fingerprint_id` and `recent_call_count` keywords.
- `hooks.attach(on_record=...)` passes one `Observation` instead of three positional values.
- `LlmConfig` model slots default to the free OpenRouter models (`google/gemma-4-26b-a4b-it:free`,
  `minimax/minimax-m3.1-flash:free`, `google/gemma-4-31b-it:free`) instead of empty strings.

### Added

- Request tagging: an ASGI middleware copies a valid `X-Request-Id` into a context variable. Every
  statement a tagged request runs — in the endpoint, a dependency, a `BackgroundTasks` function or an
  `asyncio` task it spawned — adds to a per-`(request_id, fingerprint)` aggregate (`calls`,
  `total_ms`, `max_ms`) regardless of `threshold_ms` and of `sample_rate`.
- `GET {mount_path}/queries?request_id=&since=&limit=` returns `QueryRow`s
  (`id, fingerprint, first_seen, last_seen, call_count, total_ms, p50_ms, p95_ms, p99_ms, max_ms,
  suggestions[kind, source, sql, rationale, applied_at]`); with `request_id`, only that request's
  fingerprints and numbers, percentiles `null`. `GET {mount_path}/queries/{id}` returns
  `{fingerprint, canonical_sql, explain_plan, suggestions, recent_samples}`.
- `PostgresStoreWriter`: its own small engine (never instrumented), tables `query_fingerprints`,
  `request_stats`, `query_samples`, `explain_plans`, `suggestions` (unique
  `(fingerprint_id, kind, sql)`) and `schema_version` in schema `slowquery`, created at startup by
  `CREATE … IF NOT EXISTS` under an advisory lock (safe on every boot and on concurrent boots),
  batched additive upserts, Neon-style URLs normalised for asyncpg.
- Retention: `retention_s` (default 7 days) for samples and request aggregates; the sweep runs at
  startup and then at most hourly, and only after a flush that wrote something.
- A `postgres` extra (`asyncpg`).
- `ExplainWorker.processed_jobs` and `queued`, beside `dropped_jobs`.
- `current_request_id()`, `QueryRow`, `QueryDetail`, `SuggestionOut`, `StoreWriter`,
  `InMemoryStoreWriter`, `PostgresStoreWriter` and `LlmConfig` are exported.

### Changed

- `EXPLAIN` runs with the statement's real parameters and **without `ANALYZE`**, so the statement is
  never executed again. Typed parameters such as `$1::UUID`, which the 0.1 synthesizer turned into
  invalid SQL, now produce plans.
- Plans are scrubbed of literal values before they are stored or sent to the LLM; driver errors are
  logged by class only, since their messages can quote a parameter.
- Statement start times live on the SQLAlchemy `ExecutionContext`; the global per-cursor map is
  gone.
- `install()` wraps the app's lifespan instead of calling `add_event_handler` (removed in
  Starlette 1.x). A later lifespan on the same app — also on a new event loop, as when a test suite
  re-enters `TestClient(app)` — re-attaches the hooks and gives the worker a fresh queue.
- A slow fingerprint that is already queued or cooling down is not queued again; submissions from
  another thread go through `call_soon_threadsafe`.
- The library's background tasks run in an empty context, so nothing they execute is attributed to a
  request.
- Requests to the library's own routes are not tagged, so a measure call carrying `X-Request-Id: R`
  never adds to R's numbers.
- The fingerprinter also replaces dollar-quoted (`$$..$$`, `$tag$..$tag$`), escape (`E'..'`), hex,
  bit, unicode and national string literals, on both of its paths, since canonical SQL is now
  stored and served. Fingerprint ids of statements with such literals change.
- A flush cancelled mid-write (shutdown, a cancelled read) keeps its batch for the next flush.
- The in-memory store is bounded in fingerprints too (10,000, least recently seen evicted), and the
  worker's cooldown map drops expired entries.
- An `authorize` hook may raise Starlette's `HTTPException` as well as FastAPI's.
- CI measures branch coverage, runs the unit and Postgres tiers together, and fails any module under
  85 %.

## 0.1.1 - 2026-10-20

The fixes made on `main` since 0.1.0, released. 0.1.0 shipped the dashboard router and the store as
stubs that raised `NotImplementedError`; 0.1.1 is the first release in which both work.

### Security

- `EXPLAIN (ANALYZE)` runs only on statements that parse as provably read-only. `INSERT`, `UPDATE`,
  `DELETE`, `MERGE`, DDL, `CALL`/`DO` and data-modifying CTEs are never sent to `EXPLAIN`, so a
  captured write is never executed again against the database.
- The DDL allowlist is anchored with `\Z` instead of `$` and statements with embedded newlines are
  rejected before it is checked, closing a newline-injection bypass of
  `POST /api/queries/{id}/apply`.
- DDL supplied in the request body must target a fingerprint that has been observed, and every table
  and column it names must appear in that fingerprint's canonical SQL. The free-form regex fallback
  that could bind an index to the wrong table of a join is removed.
- The dashboard router requires a matching `X-Platform-Token` header (constant-time comparison)
  whenever `SLOWQUERY_PLATFORM_TOKEN` is set; without it, the router answers 403 outside
  `DEMO_MODE=true`.

### Added

- `install(..., store=...)` accepts a `StoreWriter`; without one, `InMemoryStoreWriter` (a working,
  process-local store) is used instead of the abstract base.
- The dashboard router: `GET /api/queries`, `GET /api/queries/{id}`,
  `POST /api/queries/{id}/apply`, `GET /api/stream`.
- `ExplainWorker.engine`, `process_pending()` and `dropped_jobs`; a full queue is logged at WARNING.

### Fixed

- The ring buffer is a true 60-second sliding window. It used to rewrite surviving timestamps on
  every read, so the window collapsed to "since the last read".
- Background `EXPLAIN` runs only for statements at or above `threshold_ms`; faster statements are
  still fingerprinted for percentiles.
- The N+1 rule receives the fingerprint id and recent call count, so it can fire.
- Hooks work with asyncpg cursors, which have no `cursor.info`, and clean up after failed
  statements instead of leaking per-cursor state.
- The LLM cascade has a total deadline across its three models and moves to the next model on any
  non-2xx except 401 (an unknown slug or a refused `response_format` no longer ends the cascade).
- One keep-alive HTTP client is reused for LLM calls and closed with the store on shutdown.

### Changed

- `fingerprint()` is memoized with a bounded LRU cache.
- The unused `structlog` dependency is dropped.

## 0.1.0 - 2026-04-11

### Added

- First release: SQL fingerprinting, a sliding-window ring buffer, SQLAlchemy hooks, a background
  `EXPLAIN` worker, a six-rule engine, an OpenRouter fallback and `install()`.
