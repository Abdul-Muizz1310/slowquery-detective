---
title: "Install in a FastAPI app"
description: "Where to call install(), what it adds to your app and engine, and how to point it at Postgres or Neon."
section: guides
order: 0
---

`install()` is one call. This page says where to put it, what it changes, and which arguments you need in
production.

## Call it once, before the first request

```python
import os

from fastapi import FastAPI
from sqlalchemy.ext.asyncio import create_async_engine

from slowquery_detective import install

store_url = os.environ["SLOWQUERY_STORE_URL"]
app = FastAPI()
engine = create_async_engine(store_url.replace("postgresql:", "postgresql+asyncpg:"))


def is_admin(request) -> bool:
    return getattr(request.state, "role", None) == "admin"


detective = install(app, engine, service="shop", store_url=store_url, authorize=is_admin)
assert detective.settings.threshold_ms == 100
```

- Call it where you build the app, after `FastAPI()` and before the app serves a request. Later, it raises
  `RuntimeError`.
- The order of your routes does not matter.
- Call it after your own `add_middleware` calls when you can. The library then sees a request first and tags it
  before your middleware runs. The other order works too.
- A second call for the same app changes nothing. It logs a warning and returns the first handle.

`service` names this app in the store: lowercase letters, digits, `-` and `_`, at most 64 characters. Two apps can
share one store under two names.

## What it adds

| Part | What it does |
|---|---|
| Three listeners on the engine | Time each statement and record it |
| One ASGI middleware | Reads `X-Request-Id` |
| A wrapped lifespan | Starts and stops the background tasks around your own lifespan |
| Read routes under `/_slowquery` | Show results to callers your `authorize` hook accepts |
| `app.state.slowquery` | The same `Detective` that `install()` returns |

The routes do not appear in your OpenAPI document.

## The engine

Pass your `AsyncEngine`, the one your app uses. An engine reports to one app only. When a second app installs on
the same engine, `install()` raises `ValueError`, because the statements of both would be stored under the first
app's name.

The library opens connections of its own and never takes one from your pool:

- one for `EXPLAIN`, opened the way your engine opens its connections;
- up to four for the store.

## The store

`store_url` is the Postgres that holds the results, in a schema named `slowquery`. Most apps use the database they
already have. The library creates the schema when it starts. See [stores](stores.md) for the privileges it needs.

Without `store_url`, results stay in memory. They are gone after a restart, and each worker process has its own.
That is fine for a trial and for tests.

### Neon and other hosted Postgres

Paste the connection string as your provider shows it. The library accepts `postgres://` and `postgresql://`, turns
`sslmode` into what asyncpg expects, and drops `channel_binding`, which asyncpg does not know. For a pooled Neon
host, with `-pooler` in its name, it turns off prepared statement caching.

That is for `store_url` only. The engine is yours, and SQLAlchemy passes every option in its URL to asyncpg. Replace
`sslmode=require` with `ssl=require` there and leave `channel_binding` out:

```text
postgresql+asyncpg://user:pass@your-host/shop?ssl=require
```

## Deploy it off first

Set `SLOWQUERY_ENABLED=false` to ship the code without its effect. The library then attaches nothing, and only
its status route answers. Set it to `true` when you are ready. The same switch turns the library off in an
incident. See [configure](configure.md).
