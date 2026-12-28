---
title: "Get verified suggestions"
description: "Install HypoPG so that the planner checks each suggested index, and read the verdicts and their reasons."
section: guides
order: 7
---

A rule can only guess that an index helps. The planner knows whether it would use it. With the HypoPG extension, the
library shows the planner an index that does not exist and reads what it decides.

## Turn it on

HypoPG must be installed on the server, and then in your database:

```sql
CREATE EXTENSION hypopg;
```

On a plain Postgres server only a superuser may do that. Many hosted services let the owner of the database do it. Afterwards the
library needs no privilege for it.

The library looks for the extension every ten minutes and never creates it. Nothing else is needed. The status route
shows `explain.hypopg` as `available` once it is found.

HypoPG keeps its indexes in the memory of one connection. It writes nothing to disk, takes no lock on your table, and
no other connection sees them.

### Hosted Postgres

Many providers offer HypoPG. On Neon it was checked on 2026-12-28: Postgres 17.12 with HypoPG 1.4.6, through the pooled
connection. The project's own role may create the extension. The library's own tests run it on Postgres 16, 17 and 18.

## Read a verdict

Each suggestion on the `/v1` routes has a `verification`:

| `status` | Meaning |
|---|---|
| `verified` | The planner chose the index and expects to save enough |
| `unverified` | It did not, or could not be asked; `reason` says why |
| `not_applicable` | The advice is not an index |

`est_cost_before` and `est_cost_after` are the planner's estimates for the whole statement, in its own units. They are
not milliseconds. They say which plan is cheaper and roughly by how much. See
[verification](../concepts/verification.md).

## The reasons

| `reason` | What happened | What you can do |
|---|---|---|
| `extension_missing` | HypoPG is not in the database | Create the extension |
| `verification_disabled` | `SLOWQUERY_VERIFY_ENABLED` is false | Turn it on |
| `planner_did_not_use_index` | The planner prefers its old plan | Leave the index out |
| `cost_reduction_below_margin` | The index saves less than the margin, half by default | Leave it out, or lower the margin |
| `baseline_cost_below_minimum` | The plan is cheap already | Look for another cause, such as a lock |
| `low_selectivity` | The key matches a large share of the rows | Consider a partial index for a rare value |
| `no_statistics` | Postgres has no statistics for the key | Run `ANALYZE` on the table |
| `verification_failed` | The check failed | See the log |
| `verification_cap` | More than three candidates in one job | Raise `SLOWQUERY_VERIFY_MAX_CANDIDATES` |

The 0.2 routes leave unverified indexes out.

## Before you build an index

A verdict is about one statement with the values it had. An index also has costs that no plan shows: each write to
the table must update it, and it takes disk space. Check the size of the table and how often it is written.

The suggested statement uses `CONCURRENTLY`, so it does not block writes. It cannot run inside a transaction block. If
it fails halfway, Postgres keeps an invalid index with that name; drop it before you try again.
