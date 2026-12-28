---
title: "Choose and run a store"
description: "Keep results in memory or in Postgres: privileges, retention, migrations, rollback to 0.2.1 and outages."
section: guides
order: 3
---

The store keeps statistics, plans and suggestions. There are two, and you can write a third.

| | In memory | Postgres |
|---|---|---|
| Set up | nothing | `store_url` |
| After a restart | empty | complete |
| Several processes | each has its own | they share it |
| Good for | a trial, tests | everything else |

```python
import os

from sqlalchemy.ext.asyncio import create_async_engine

from slowquery_detective import install

store_url = os.environ["SLOWQUERY_STORE_URL"]
engine = create_async_engine(store_url.replace("postgresql:", "postgresql+asyncpg:"))
detective = install(app, engine, service="shop", store_url=store_url)
assert detective.store.store_kind == "postgres"
```

## Privileges

At its first start the library creates the schema `slowquery` and its tables. The role in `store_url` needs
`CREATE` on the database for that one start. It then owns the schema, so you can take the privilege back:

```sql
GRANT CREATE ON DATABASE shop TO app_role;
-- start the app once, then:
REVOKE CREATE ON DATABASE shop FROM app_role;
```

`EXPLAIN` runs with your engine's own role. It needs no more than your statements do.

## Retention

Rows leave after `SLOWQUERY_RETENTION_S`, seven days by default. The library sweeps when it starts and then at most
once an hour, after a write. An app without traffic never wakes its database.

## Migrations

A newer release upgrades the schema when it starts. Processes that start together take turns, and the upgrade runs
in one transaction: it happens whole or not at all.

A release never writes into a schema that is newer than itself. It keeps your app running, logs an error, and
answers 503 on its routes. The status shows `schema_too_new`.

## Go back to 0.2.1

You can return to 0.2.1 after 0.3 upgraded the schema, and an old instance can run beside a new one during a deploy.

- Reads work. Statistics, requests and samples are written as before.
- Plans and suggestions of 0.2.1 are not stored any more. Each failed write is an error in your log.
- 0.2.1 knows no verdicts, so its routes also show suggestions that 0.3 stored as unverified.
- Two services that share a database can see each other's plan for the same statement on 0.2.1's routes.

## When the store is down

Your app does not notice. The library keeps up to 10,000 statement shapes and 10,000 request rows in memory and
writes them when the store is back. What does not fit is dropped and counted.

When the store cannot start, the library tries again after 1, 2, 4, 8, 16 and 32 seconds, then every minute. It
logs one error with a traceback, one warning a minute while it lasts, and one line when it is over. The routes
answer 503 meanwhile.

## Write your own

Subclass `StoreWriter` and pass the object as `store=`. `slowquery_detective.testing.check_store_contract` runs
every rule that both built-in stores keep. See [test your app](testing.md).
