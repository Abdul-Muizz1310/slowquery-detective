---
title: "HTTP routes"
description: "Every route of slowquery-detective: parameters, cursors, status codes and the shape of each answer."
section: reference
order: 2
---

All routes sit under the `mount_path`, `/_slowquery` by default. Each one asks the
[`authorize`](../guides/authorize.md) hook first. The [JSON Schema](http-v1.schema.json) describes every answer of the
`/v1` routes. Times are ISO 8601 with an offset. Durations are milliseconds.

## GET /v1/queries

The statement shapes of this service, one page at a time.

| Parameter | Values | Default | Meaning |
|---|---|---|---|
| `order` | `total_ms`, `calls`, `max_ms`, `last_seen` | `total_ms` | Highest first, ties by id |
| `since` | a time with an offset | | Seen at or after it |
| `min_max_ms` | 0 or more | | The slowest call took at least this long |
| `has_suggestion` | `true`, `false` | | With or without advice |
| `has_plan` | `true`, `false` | | With or without a stored plan |
| `kind` | `select`, `insert`, `update`, `delete`, `merge`, `utility`, `unknown` | | The kind of statement |
| `limit` | 1 to 500 | 50 | Rows per page |
| `cursor` | from `next_cursor` | | The next page |

The answer:

| Field | Type |
|---|---|
| `api_version` | `"1"` |
| `service` | text |
| `items` | list of query rows |
| `next_cursor` | text, or `null` on the last page |

A cursor works only with the order and the filters it was made for.

### A query row

| Field | Type | Meaning |
|---|---|---|
| `id` | text | The fingerprint, 16 hexadecimal characters |
| `scheme` | 1 or 2 | How the id was made; 1 is from 0.2 |
| `fingerprint` | text | The canonical statement |
| `kind` | text | `unknown` for rows of 0.2 |
| `first_seen`, `last_seen` | time | |
| `call_count` | integer | |
| `total_ms`, `max_ms`, `mean_ms` | number | Since the row began |
| `p50_ms`, `p95_ms`, `p99_ms` | number or `null` | Of the last minute, in the process that wrote last |
| `percentiles_window_s` | 60 | The length of that window |
| `has_plan` | true or false | |
| `suggestions` | list of suggestions | |

### A suggestion

| Field | Type | Meaning |
|---|---|---|
| `rule_name` | text | See the [rules catalogue](rules-catalogue.md) |
| `source` | `rules` or `llm` | |
| `origin` | `plan` or `traffic` | From an `EXPLAIN`, or from the calls of a request |
| `kind` | `index`, `rewrite`, `denormalize`, `partition` | |
| `sql` | text or `null` | The DDL to run, for an index |
| `rationale` | text | Why, in one or two sentences |
| `confidence` | 0 to 1 | A fixed value per rule |
| `verification` | object | `status`, `reason`, `est_cost_before`, `est_cost_after` |
| `first_seen`, `last_confirmed_at` | time | |

[Verified suggestions](../guides/verified-suggestions.md) explains `status` and `reason`.

## GET /v1/queries/{id}

One shape in full. An unknown id answers 404.

| Field | Type | Meaning |
|---|---|---|
| `query` | query row | |
| `plan` | object or `null` | `plan_json` with values removed, `est_total_cost`, `captured_at` |
| `recent_samples` | list | At most 20 slow calls, newest first: `duration_ms`, `request_id`, `sampled_at` |

`api_version` and `service` are there too.

## GET /v1/requests/{request_id}

What one request ran, in the order the statements first ran. An unknown id answers 200 with an empty list. A text that
cannot be a request id answers 404.

| Field | Type | Meaning |
|---|---|---|
| `statements` | list, at most 500 | `id`, `scheme`, `fingerprint`, `kind`, `calls`, `total_ms`, `max_ms`, `first_seen`, `last_seen`, `n_plus_one`, `suggestions` |
| `totals` | object | `fingerprints`, `calls` and `total_ms` of the whole request |
| `truncated` | true or false | There were more than 500 statements |

`n_plus_one` is true for a `SELECT` that ran at least `SLOWQUERY_N_PLUS_ONE_MIN_CALLS` times in this request.
`api_version`, `service` and `request_id` are there too.

## GET /v1/status

The state of the library in this process. It reads memory only, so it answers when the store is down. Counters start
with the process.

| Field | Meaning |
|---|---|
| `library_version`, `fingerprint_scheme`, `service`, `enabled` | |
| `store.kind` | `memory`, `postgres` or `custom` |
| `store.state` | `starting`, `ready`, `unavailable`, `backoff`, `schema_too_new` or `disabled` |
| `store.schema_version`, `store.retention_s` | |
| `store.last_flush_at`, `store.last_sweep_at` | |
| `explain.state` | `enabled`, `disabled_setting`, `disabled_not_postgres` or `disabled` |
| `explain.hypopg`, `explain.hypopg_version` | `available`, `missing`, `unknown` or `disabled` |
| `explain.queue_depth`, `explain.processed`, `explain.dropped` | |
| `explain.outcomes` | How each `EXPLAIN` ended, counted |
| `recorder.dropped_observations`, `recorder.pending_fingerprints` | |
| `request_ids.trust` | `hook`, `manual` or `all` |
| `request_ids.untrusted_statements` | Statements that ran under an id nobody vouched for |
| `request_ids.dropped_request_ids` | Statements whose new id came after the window was full |
| `rules.names`, `rules.failures` | |
| `llm.state`, `llm.calls_this_hour`, `llm.calls_per_hour` | |
| `thresholds.threshold_ms`, `thresholds.n_plus_one_min_calls` | |

`unavailable` means that the last try failed. `backoff` means that the library waits before the next one.

## Errors

| Status | Body | When |
|---|---|---|
| 403 | `{"detail": "forbidden"}` | The hook said no, or there is none |
| 404 | `{"detail": "not found"}` | No such shape, or an id of the wrong form |
| 422 | FastAPI's validation errors | A parameter is out of range |
| 422 | `{"detail": "invalid cursor"}` | The cursor is damaged or belongs to another list |
| 503 | `{"detail": "store_unavailable"}` | The store cannot answer |
| 503 | `{"detail": "disabled"}` | `SLOWQUERY_ENABLED` is false; the status still answers 200 |

## The 0.2 routes

`GET /queries` takes `request_id`, `since` and `limit`, and answers a list. `GET /queries/{id}` answers one shape. Both
have the fields of 0.2, with two notes: they leave out indexes that are not verified, and `applied_at` is always `null`.
When the store cannot answer, the body is `{"detail": "slowquery store unavailable"}`.
