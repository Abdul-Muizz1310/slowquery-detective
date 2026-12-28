---
title: "Rules"
description: "Why fixed rules come before a model, what the six rules look for, and how an index gets its columns."
section: concepts
order: 2
---

Most slow statements have one of a few causes. A rule for each is fast, gives the same answer every time, and can say
why. So the rules come first, and a model is optional and last.

## The six rules

| Rule | It fires when |
|---|---|
| `selective_seq_scan` | A sequential scan reads a large table and keeps at most 5% of it |
| `join_key_index` | A join reads a large table whole because its join column leads no index |
| `sort_without_index` | An expensive sort orders by a column of a table that is read whole |
| `function_in_where` | A filter wraps a column in a function, so an index on the column cannot help |
| `select_star_wide_table` | `SELECT *` returns more than 20 columns |
| `n_plus_one` | One request runs the same `SELECT` ten times or more |

The [rules catalogue](../reference/rules-catalogue.md) shows a real plan and the exact advice for each.

## What a rule reads

- **The plan** of your statement, as Postgres made it with your real parameters.
- **The parsed statement**: which column of which table is compared, joined or sorted.
- **The catalog**: how many rows a table has, how many distinct values a column has, which indexes exist, and which
  functions can be indexed.

A rule that lacks one of these says nothing. A table that was never analyzed gets no advice, because its row count is
unknown.

## How an index gets its columns

The first rules only find the table. One shared step chooses the columns:

1. Columns compared with `=` or `IN` come first, the ones with the most distinct values in front.
2. One more column follows: a range filter, else the sort column when all sort columns are in that table.
3. An index has at most three columns.

Then the library drops an index that you have already, or that starts another suggested index. What is left goes to
[verification](verification.md).

## What the rules do not do

- They suggest plain btree indexes only: no partial, covering, unique or GIN index.
- They do not tell you to drop an index.
- They look at one statement at a time. Two statements that could share one index get two suggestions.
