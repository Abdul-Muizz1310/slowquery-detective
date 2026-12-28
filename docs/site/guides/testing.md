---
title: "Test your app with it"
description: "Assert in your own test suite how many statements a request runs, with the testing helpers and no server."
section: guides
order: 10
---

A test can ask the library what a request did. That catches an N+1 in the pull request that brings it in.

## Count the statements of a request

`request_statements` returns what a request ran, right after it ended. Give the test a store in memory of its own. Without
`store=`, `SLOWQUERY_STORE_URL` decides, and a test would write into that database and find what the last run left there.

```python
import os

import httpx
from fastapi import FastAPI
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from slowquery_detective import InMemoryStoreWriter, install, testing

url = os.environ["SLOWQUERY_STORE_URL"].replace("postgresql:", "postgresql+asyncpg:")
engine = create_async_engine(url)
shop = FastAPI()


@shop.get("/basket")
async def basket() -> int:
    async with engine.connect() as conn:
        for item in range(12):
            await conn.execute(text("SELECT :item AS item"), {"item": str(item)})
    return 12


detective = install(
    shop,
    engine,
    service="shop",
    store=InMemoryStoreWriter(),
    trust_request=lambda request: True,
)


async def statements_of(path: str):
    transport = httpx.ASGITransport(app=shop)
    async with shop.router.lifespan_context(shop):
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            await client.get(path, headers={"X-Request-Id": "test-1"})
        return (await testing.request_statements(detective, "test-1")).statements


[statement] = await statements_of("/basket")
assert statement.calls == 12
assert statement.n_plus_one
```

In your suite you would assert the opposite: that no statement of a page is an N+1. The library does its work inside
the app's lifespan, so the test must run it. Starlette's `TestClient` does that when you use it in a `with` block.

## Wait for plans

`EXPLAIN` runs in the background. `drain` writes what is pending and waits until every queued job is done.

```python illustrative
await testing.drain(detective)
detail = await detective.store.get_query("shop", statement.id)
assert detail.plan is not None
```

`drain(detective, explain=False)` only writes.

## Keep the library out of other tests

Set `SLOWQUERY_ENABLED=false` for a suite that does not need it. Both helpers then raise `RuntimeError`, so a test that
relies on them cannot pass by accident.

## Test a store of your own

`check_store_contract` runs every rule that the built-in stores keep. Give it a function that returns a new, empty
store:

```python
from slowquery_detective import InMemoryStoreWriter


async def new_store() -> InMemoryStoreWriter:
    return InMemoryStoreWriter()


await testing.check_store_contract(new_store)
```

A broken rule raises `AssertionError`, and the message says which rule it was. The module needs no particular test
runner.
