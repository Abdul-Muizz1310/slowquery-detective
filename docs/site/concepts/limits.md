---
title: "Limits"
description: "What slowquery-detective does not support or does not promise, so that you can decide before you install it."
section: concepts
order: 6
---

Know these before you rely on the library.

## What it works with

- PostgreSQL only. The tests run on 16, 17 and 18. On another database it keeps timings and gives no plans.
- FastAPI only, for `install()`. The [core](../reference/api.md) works without it.
- An async SQLAlchemy 2 engine. The tests run on asyncpg. Statements in psycopg's form are recognized, but plans on
  a psycopg engine are not tested. Statements that bypass SQLAlchemy are not seen.
- A server with `standard_conforming_strings` on, which is the default. See [privacy](privacy.md).

## What it explains

- Only statements that read and take no row lock. A slow `UPDATE` has timings and no plan.
- One statement at a time, and each shape at most once a minute.
- The plan of one run with its real values. Another value can have another plan.

## What the numbers mean

- Times are taken in your process. They include the network and the wait for the server, and not the fetching of a large
  result.
- Percentiles cover the last minute of one process. With several processes, you see those of the one that wrote last.
- Totals can count a batch twice when the process is stopped in the middle of a write. That is rare and small.

## What it keeps in memory

| What | At most |
|---|---|
| Shapes with timings of the last minute | 1,024, with 1,024 timings each |
| Shapes waiting for a write | 10,000 |
| Request rows waiting for a write | 10,000 |
| New request ids between two writes | 256 |
| Statements waiting for `EXPLAIN` | 256 |
| Shapes in the in-memory store | 10,000, with 50,000 request rows |

What waits for a write or for `EXPLAIN` and does not fit is dropped and counted in the status. The two tables of shapes make
room instead: the shape that was used longest ago leaves, and nothing counts it.

## Request ids

- A statement belongs to a request only when the caller was trusted before the statement ran.
- After a rollback to 0.2.1, two services in one database can see each other's plan for the same statement. See
  [stores](../guides/stores.md).

## Index advice

- Btree indexes on ordinary tables only. A partitioned table, a view or a foreign table gets no advice.
- An existing index with another collation or operator class counts as covering the column, although it may not serve the
  statement.
- A column of a type from an extension gets advice as if it had a normal order. Building the index fails when it has none.
- A second connection string for `EXPLAIN` needs its own TLS options in the URL.
