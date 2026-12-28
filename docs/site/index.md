---
title: "slowquery-detective"
description: "A Python library that finds slow Postgres queries in a FastAPI app, suggests indexes, and checks each one."
section: getting-started
order: 0
---

slowquery-detective watches the statements your FastAPI app sends to Postgres. It groups them by shape, keeps
their timings, and runs `EXPLAIN` on the slow ones in the background. When a missing index is the cause, it
writes the `CREATE INDEX` statement and asks the planner whether it would use that index.

It also answers a second question: which statements did one request run, and how long did each take?

## Install

```bash tab="pip"
pip install "slowquery-detective[fastapi,postgres]==0.3.0rc1"
```

```bash tab="uv"
uv add "slowquery-detective[fastapi,postgres]==0.3.0rc1"
```

You need Python 3.12 or later, FastAPI, and an async SQLAlchemy engine on Postgres.

## Use

```python illustrative
from slowquery_detective import install

install(
    app,
    engine,
    service="shop",
    store_url=settings.database_url,
    authorize=is_admin,
    trust_request=came_from_our_gateway,
)
```

That call attaches the library to the app and the engine. Read what it found at
`GET /_slowquery/v1/queries`.

## What it does to your app

- Each statement costs a few microseconds on the event loop. See [performance](concepts/performance.md) for the
  measured numbers.
- It never runs one of your statements again. It asks for the plan with `EXPLAIN`, in a read-only
  transaction that rolls back.
- It stores no literal value. Every literal and parameter becomes `?` first. See
  [privacy](concepts/privacy.md).
- It never raises into a request. When its database is down, your app keeps working and the library catches up
  later.
- It never creates an index. You decide what to run.

## Where to go next

- [Find a first slow query](getting-started/first-slow-query.md): a complete example, from an empty database to
  a verified index.
- [Follow a request](getting-started/follow-a-request.md): one request id across two services.
- [Install in FastAPI](guides/install-in-fastapi.md): the options that matter in production.
- [Limits](concepts/limits.md): what the library does not do.
