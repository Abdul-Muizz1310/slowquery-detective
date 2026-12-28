---
title: "Decide who may read the results"
description: "Write the authorize hook that guards the slowquery routes, with a static token or your own login check."
section: guides
order: 1
---

The routes show your SQL and your table names. The library cannot know who may see them, so you pass a function
that decides. Without one, every route answers 403.

## The hook

`authorize` takes the Starlette `Request` and returns `True` for a caller who may read. It can be a plain function
or an async one.

| The hook | The caller gets |
|---|---|
| returns `True` | the answer |
| returns anything else, also a truthy value | 403 |
| raises an `HTTPException` | that exception |
| raises anything else | 403, and a warning in your log |

The check runs before the library looks at the query string, so a caller who may not read learns nothing about the
parameters.

## A static token

Compare in constant time, and refuse when no token is set.

```python
import os
import secrets


def has_token(request) -> bool:
    expected = os.environ.get("SLOWQUERY_READ_TOKEN_FOR_DOCS", "")
    given = request.headers.get("authorization", "").removeprefix("Bearer ")
    return bool(expected) and secrets.compare_digest(given.encode(), expected.encode())
```

Choose a name for your variable that does not start with `SLOWQUERY_`. The library reports unknown variables with
that prefix, because most of them are spelling mistakes.

## Your own login

When a middleware of yours already verified the caller, read what it left on the request.

```python
def is_platform_admin(request) -> bool:
    user = getattr(request.state, "user", None)
    return user is not None and user.role == "admin"
```

When the check needs a database or another service, make the hook async.

```python illustrative
async def may_read(request) -> bool:
    session = await sessions.find(request.cookies.get("session"))
    return session is not None and session.is_admin
```

## Pass it on

```python
from sqlalchemy.ext.asyncio import create_async_engine

from slowquery_detective import install

url = os.environ["SLOWQUERY_STORE_URL"].replace("postgresql:", "postgresql+asyncpg:")
detective = install(app, create_async_engine(url), service="shop", authorize=is_platform_admin)
```

`authorize` guards reading. Whose request ids are recorded is a separate decision, made by
[`trust_request`](trust-request-ids.md).
