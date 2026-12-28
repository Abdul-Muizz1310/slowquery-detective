---
title: "Privacy"
description: "What the library stores, logs and sends, how it removes values from SQL and plans, and what it cannot promise."
section: concepts
order: 4
---

SQL is full of personal data: emails in filters, names in inserts. The library must see your statements and must not
keep those values. This page says how it does that, and where the promise ends.

## The promise

No literal value and no parameter of a statement is stored, logged, served or sent. Table names, column names and the
structure of a statement are.

## What goes where

| Data | Store | Log | Routes | A model, if you turned it on |
|---|---|---|---|---|
| The canonical statement | yes | no | yes | yes |
| The plan with values replaced | yes | no | yes | yes |
| Timings, counts, trusted request ids | yes | no | yes | no |
| Literals and parameters | no | no | no | no |
| Connection strings and API keys | no | no | no | no |

The parameters of a slow statement wait in memory until it is explained. They go back to your own database in the
`EXPLAIN`, and nowhere else.

With the [LLM fallback](../guides/llm-fallback.md) off, which is the default, no query text leaves your process except
to your own database.

## How values are removed

- **From statements.** A tokenizer that follows Postgres's rules replaces each literal before any other code reads the
  text. That covers every kind of string, numbers, passwords in `ALTER ROLE`, paths in `COPY` and values in `SET`.
  Comments are removed whole.
- **From plans.** A plan made with real parameters prints them in its conditions. Every text in a plan is cleaned the
  same way, except names that Postgres itself writes, such as the node type.
- **From errors.** A database error can quote a value. The library logs the class of the error and its SQLSTATE, not
  its message.

## When in doubt, it cuts

A driver can send text that reads two ways. asyncpg sends `%(` as it stands; psycopg reads a placeholder there. The
library does not know which driver sent a text, so it considers four readings: asyncpg or psycopg, each with the string
rules of a default server.

When the readings disagree on where a value begins, everything from that point on becomes one `?`, and the text ends in
`/* truncated */`. You lose the end of a rare statement, and never keep a value by mistake.

## A server setting that matters

The promise needs `standard_conforming_strings` to be on. It has been the default since PostgreSQL 9.1. With it off, a
backslash can escape a quote inside a plain string. The library would then end the string too early and could keep what
follows. A server with the setting off is not supported. Check yours:

```sql
SHOW standard_conforming_strings;
```

## Who this protects against

- Someone who reads the store, a backup of it, or your logs.
- Someone who may read the routes.
- The provider of a language model.

It does not protect against someone who controls your app or your database. They can read the values where they are.

Two things can still tell a reader something. Names are kept, so a table called `patients_with_hiv` stays visible. Counts
are kept, so a reader can see how often a statement ran.

## Known edges

These are unusual inputs. In each of them the library keeps no value; what suffers is the grouping, or a part of the
text.

- `%b` and `%t` are not read as placeholders.
- `B'...'` and `X'...'` strings accept a doubled quote, as other strings do.
- A list of type modifiers has no limit on its length.
- `varchar(100)` and `varchar(255)` in DDL give the same text.
- `text('select a%s from t')` sent through asyncpg is read as having a placeholder.
- `SET TIME ZONE INTERVAL '...' HOUR TO MINUTE` in the head of a routine also removes the clauses after it.
- `$1a987654` is read as a parameter and a name.
- `%%` inside a quoted name stays as it is.
- A colon before a string with a prefix gets no special care.
- A long list of rows that is cut ends in `in((?, ?) /* truncated */`.
- A placeholder that ends after the first 65,536 characters is read as an operator and a parenthesis. Two such statements
  can get two shapes.

One edge keeps a number: in `x::from(98789)`, which is not valid SQL, a short integer stays in the text.
