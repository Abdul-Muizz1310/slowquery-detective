---
title: "Attribute background work"
description: "Charge the queries of a job queue or a scheduler to the request that caused them, with request_scope."
section: guides
order: 4
---

FastAPI background tasks and `asyncio` tasks keep the id of the request that started them. A job queue does not:
the job runs later, often in another process, with no request around it. `request_scope` gives it an id.

## Wrap the job

```python
import os

from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from slowquery_detective import install, request_scope, testing

url = os.environ["SLOWQUERY_STORE_URL"].replace("postgresql:", "postgresql+asyncpg:")
engine = create_async_engine(url)
detective = install(app, engine, service="worker")


async def run_job(request_id: str) -> None:
    with request_scope(request_id):
        async with engine.connect() as conn:
            await conn.execute(text("SELECT 1 AS thumbnail"))


async with app.router.lifespan_context(app):
    await run_job("upload-42")
    view = await testing.request_statements(detective, "upload-42")

assert [s.fingerprint for s in view.statements] == ["select ? as thumbnail"]
```

`with` and `async with` both work. Tasks that start inside the block keep the id. When the block ends, the previous
id is back, so scopes can nest.

The id follows the same rule as the header: 1 to 128 characters, letters, digits, `.`, `_`, `:` and `-`, starting
with a letter or a digit. An id outside it raises `ValueError`.

## Which id to use

An id in a scope is trusted, because your code chose it. Keep that true.

Use an id of your own, such as the job's:

```python illustrative
with request_scope(f"job-{job.id}"):
    await process(job)
```

To charge the work to the request that queued it, save the request's id with the job, but only after you have
verified the caller:

```python illustrative
@app.post("/uploads")
async def upload(user: User = Depends(verified_user)) -> None:
    trust_current_request()
    await queue.put(Job(request_id=current_request_id()))
```

`current_request_id()` returns what the client sent. If an anonymous client can queue a job and you replay its id in
a scope, that client writes rows under an id of its choice.

## Outside of any scope

A statement without an id still counts for its shape, its timings and its suggestions. It only belongs to no
request.
