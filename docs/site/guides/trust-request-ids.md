---
title: "Trust request ids"
description: "Choose which callers may name a request with X-Request-Id, because by default the library trusts none."
section: guides
order: 2
---

A request id groups the statements of one request. Anyone on the internet can send an `X-Request-Id` header, and a
new id on every request would fill your store with rows. So the library records an id only when you say that its
sender is trusted. By default it trusts nobody.

An id that is not trusted still works in your code: `current_request_id()` returns it. The library counts the
statement and leaves the id out.

## Trust by who is calling

Pass `trust_request`, a plain function that takes the request and returns `True` for a trusted caller. Read what
your auth layer already verified. This pair fits a service whose middleware puts the verified caller in
`request.state.principal`:

```python
import os

from sqlalchemy.ext.asyncio import create_async_engine

from slowquery_detective import install


async def authorize(request) -> bool:
    return getattr(request.state, "principal", None) is not None


def trust_request(request) -> bool:
    return getattr(request.state, "principal", None) == "gateway"


url = os.environ["SLOWQUERY_STORE_URL"].replace("postgresql:", "postgresql+asyncpg:")
detective = install(
    app,
    create_async_engine(url),
    service="shop",
    authorize=authorize,
    trust_request=trust_request,
)
```

- The function must not be async. It runs inside SQLAlchemy's listener, which cannot wait. `install()` raises
  `TypeError` for an async one, so keep `authorize` async if you like and write a second function for trust.
- It must not do I/O. It runs for each statement until it says yes.
- Only `True` counts. For any other value, and for an exception, the request stays untrusted and the library logs
  a warning.

## Trust from your own code

Call `trust_current_request()` where you verify the caller, in a dependency, a middleware or a handler.

```python
import secrets

from fastapi import Depends, HTTPException, Request

from slowquery_detective import trust_current_request


def verified_partner(request: Request) -> None:
    expected = os.environ.get("PARTNER_KEY", "")
    given = request.headers.get("x-partner-key", "")
    # Without a key set, nobody is a partner.
    if not expected or not secrets.compare_digest(given.encode(), expected.encode()):
        raise HTTPException(status_code=401)
    trust_current_request()


@app.get("/orders", dependencies=[Depends(verified_partner)])
async def orders() -> list[int]:
    return []
```

It returns `True` when a request with a valid id is running, and `False` otherwise.

## Trust everyone

`SLOWQUERY_TRUST_ALL_REQUEST_IDS=true` records every valid id, as 0.2 did. Use it only for a service that the
public cannot reach. It cannot be combined with `trust_request`.

## What is not attributed

Trust is read when a statement is recorded. A statement that ran before the caller was verified, such as the
session lookup of your auth layer, counts for its shape and not for the request.

Work that starts during the request keeps its id: background tasks, `asyncio` tasks and dependencies all share it.
For work that starts later, see [background work](background-work.md).

The library takes at most 256 new ids between two writes, also from callers you trust.
`SLOWQUERY_MAX_REQUEST_IDS_PER_FLUSH` changes that.
