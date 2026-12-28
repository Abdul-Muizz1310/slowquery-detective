---
title: "Follow a request across services"
description: "Send one X-Request-Id through two FastAPI services and list every statement that the request ran in each."
section: getting-started
order: 2
---

A request often touches more than one service. Give it one id, pass the id on, and ask each service what the
request did there. Each service keeps its own records; nothing central is needed.

## Two services

The `shop` service calls the `billing` service and forwards the id it received. Both run in one process here so
that you can try the example as it is. In production each one has its own process and its own database.

```python
import os

import httpx
from fastapi import FastAPI
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from slowquery_detective import InMemoryStoreWriter, current_request_id, install, testing

url = os.environ["SLOWQUERY_STORE_URL"].replace("postgresql:", "postgresql+asyncpg:")
billing_engine, shop_engine = create_async_engine(url), create_async_engine(url)
billing, shop = FastAPI(), FastAPI()
to_billing = httpx.AsyncClient(
    transport=httpx.ASGITransport(app=billing), base_url="http://billing"
)


@billing.get("/invoice")
async def invoice() -> int:
    async with billing_engine.connect() as conn:
        return (await conn.execute(text("SELECT 42 AS total"))).scalar_one()


@shop.get("/checkout")
async def checkout() -> int:
    async with shop_engine.connect() as conn:
        await conn.execute(text("SELECT 1 AS cart"))
        await conn.execute(text("SELECT 2 AS cart"))
    request_id = current_request_id()
    headers = {"X-Request-Id": request_id} if request_id else {}
    return (await to_billing.get("/invoice", headers=headers)).json()


options = {"authorize": lambda request: True, "trust_request": lambda request: True}
shop_detective = install(
    shop, shop_engine, service="shop", store=InMemoryStoreWriter(), **options
)
billing_detective = install(
    billing, billing_engine, service="billing", store=InMemoryStoreWriter(), **options
)
```

Each app keeps its results in memory here, so you can run this again and again. A real service passes `store_url=`.

`current_request_id()` returns the id of the request that is running, or `None`. An engine reports to one app, so
each service has its own.

## One request, two answers

```python
async with shop.router.lifespan_context(shop), billing.router.lifespan_context(billing):
    transport = httpx.ASGITransport(app=shop)
    async with httpx.AsyncClient(transport=transport, base_url="http://shop") as client:
        await client.get("/checkout", headers={"X-Request-Id": "order-7"})
    in_shop = await testing.request_statements(shop_detective, "order-7")
    in_billing = await testing.request_statements(billing_detective, "order-7")

assert [(s.fingerprint, s.calls) for s in in_shop.statements] == [("select ? as cart", 2)]
assert [(s.fingerprint, s.calls) for s in in_billing.statements] == [("select ? as total", 1)]
```

Over HTTP the same question is `GET /_slowquery/v1/requests/order-7`, asked of each service.

The two `cart` statements count as one shape with two calls, because only their literal differs. When a request
repeats a `SELECT` ten times or more, the library reports it as an N+1. See
[rules](../concepts/rules.md).

## What makes an id count

An `X-Request-Id` is 1 to 128 characters: letters, digits, `.`, `_`, `:` and `-`, starting with a letter or a
digit. The library ignores any other value.

Anyone can send the header, so an id counts only when the service trusts the caller. This example trusts all of
them. [Trust request ids](../guides/trust-request-ids.md) shows how to trust your own gateway only.

A reader that may reach another process than the one that ran the statement waits a moment first. See
[read results](../guides/read-results.md).
