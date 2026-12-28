---
title: "Rules catalogue"
description: "Each rule with the plan that triggers it, the index it suggests, and the cases in which it stays silent."
section: reference
order: 4
---

The plans on this page are real. They come from the lab database of this project, Postgres 17 with 50,000 generated
customers and 500,000 generated orders, shortened to the parts a rule reads. Every value is already `?`. The numbers after
`cost` are planner estimates.

Each suggested index is executed on that database by the tests.

## selective_seq_scan

**Fires** when a `Seq Scan` with a filter reads a table of at least `SLOWQUERY_SEQ_SCAN_MIN_TABLE_ROWS` rows and expects to
keep at most `SLOWQUERY_SEQ_SCAN_MAX_SELECTIVITY` of them. With several such scans, the most expensive one counts.
Confidence 0.9.

```sql
SELECT id, email, created_at FROM lab.customers WHERE email = $1
```

```text
Seq Scan on lab.customers  cost 1042, rows 1
  Filter: (customers.email = ?::text)
```

```sql
CREATE INDEX CONCURRENTLY IF NOT EXISTS "ix_customers_email" ON "lab"."customers" USING btree ("email");
```

With more conditions and a sort, the index gets more columns:

```sql
SELECT id, total_cents, created_at FROM lab.orders
WHERE customer_id = $1 AND status = $2 ORDER BY created_at DESC LIMIT 20
```

```sql
CREATE INDEX CONCURRENTLY IF NOT EXISTS "ix_orders_customer_id_status_created_at_desc"
ON "lab"."orders" USING btree ("customer_id", "status", "created_at" DESC);
```

**Stays silent** when the filter keeps many rows, when no condition compares a plain column, and when an index already
starts with the column.

## join_key_index

**Fires** when a hash, merge or nested loop join matches `a.x = b.y`, one side is a large table that is read whole, and no
index of that table starts with its join column. When both sides qualify, the larger table counts. Confidence 0.85.

```sql
SELECT o.id, o.total_cents FROM lab.customers c JOIN lab.orders o ON o.customer_id = c.id WHERE c.country = $1
```

```text
Gather  cost 9092
  Hash Join  cost 7842
    Hash Cond: (o.customer_id = c.id)
    Seq Scan on lab.orders o  cost 6250
    Hash
      Seq Scan on lab.customers c  cost 1042, rows 250
        Filter: (c.country = ?::text)
```

```sql
CREATE INDEX CONCURRENTLY IF NOT EXISTS "ix_orders_customer_id" ON "lab"."orders" USING btree ("customer_id");
```

**Stays silent** when the join condition is an expression, and when the inner side of a nested loop uses an index already.

## sort_without_index

**Fires** when a `Sort` costs at least `SLOWQUERY_SORT_MIN_COST` and its first key is a column of a table that is read
whole. Confidence 0.8.

```sql
SELECT id, created_at FROM lab.orders ORDER BY created_at DESC LIMIT 20
```

```text
Limit  cost 12796
  Gather Merge  cost 61408
    Sort  cost 12315
      Sort Key: orders.created_at DESC
      Seq Scan on lab.orders  cost 6250
```

```sql
CREATE INDEX CONCURRENTLY IF NOT EXISTS "ix_orders_created_at_desc" ON "lab"."orders" USING btree ("created_at" DESC);
```

**Stays silent** for an `Incremental Sort`, for a sort by an aggregate, and for a sort by an expression that no index can
hold.

## function_in_where

**Fires** when a condition compares `function(column)` on a table that is read whole, and Postgres marks the function as
immutable for that type. Confidence 0.85.

```sql
SELECT id FROM lab.customers WHERE lower(email) = $1
```

```text
Seq Scan on lab.customers  cost 1167, rows 250
  Filter: (lower(customers.email) = ?::text)
```

```sql
CREATE INDEX CONCURRENTLY IF NOT EXISTS "ix_customers_lower_email" ON "lab"."customers" USING btree ((lower("email")));
```

**Stays silent** for a function with several arguments, for one on the side of the value, such as `email = lower($1)`, and
for one that is not immutable. `date(created_at)` on a `timestamptz` is an example: its result depends on the time zone
of the session.

## select_star_wide_table

**Fires** when the statement says `SELECT *` and its result has more than `SLOWQUERY_SELECT_STAR_MIN_COLUMNS` columns.
Confidence 0.7. The advice has no DDL: name the columns that the code reads.

```sql
SELECT * FROM products WHERE id = $1
```

**Stays silent** at 20 columns or fewer, and for an explicit list of any length.

## n_plus_one

**Fires** when one trusted request runs the same `SELECT` at least `SLOWQUERY_N_PLUS_ONE_MIN_CALLS` times between two
writes. Confidence 0.75. The advice has no DDL: fetch the rows with one query.

```sql
SELECT id, total_cents FROM lab.orders WHERE customer_id = $1
```

It needs no plan, so it works for statements that are fast on their own. The view of a request also marks a repeated
statement when a write fell in the middle of the request.

**Stays silent** when many requests run the statement once each, for writes, and for requests that are not trusted.

## llm_fallback

This is not a rule. It marks a suggestion of the [LLM fallback](../guides/llm-fallback.md), with the confidence that the
model gave.
