---
title: "Upgrade from 0.2 to 0.3"
description: "Move a service from slowquery-detective 0.2 to 0.3: trust request ids, rename loggers, migrate the store."
section: guides
order: 9
---

Most services change one dependency line and one argument. Read the first three steps before you deploy.

## 1. Pin the version

```bash
uv add "slowquery-detective[fastapi,postgres]==0.3.0rc1"
```

After the final release, use `>=0.3,<0.4`. A minor release may break the API before 1.0. See
[versioning](../reference/versioning.md).

## 2. Say whose request ids count

0.2 recorded every `X-Request-Id`. 0.3 records none until you trust the caller. Without this step your per-request
results are empty.

Pass a plain function that reads what your auth layer already verified. Keep `authorize` as it is; it may stay async.

```python
import os

from sqlalchemy.ext.asyncio import create_async_engine

from slowquery_detective import install


async def authorize(request) -> bool:
    return request.state.principal is not None


def trust_request(request) -> bool:
    return request.state.principal == "gateway"


url = os.environ["SLOWQUERY_STORE_URL"].replace("postgresql:", "postgresql+asyncpg:")
detective = install(
    app,
    create_async_engine(url),
    service="shop",
    authorize=authorize,
    trust_request=trust_request,
)
```

Do not pass `authorize` itself as `trust_request`. An async function raises `TypeError`, because SQLAlchemy's listener
cannot wait for it. More on this in [trust request ids](trust-request-ids.md).

## 3. Know what the first start does

The store moves to schema version 2 in one transaction. Statistics, requests and samples stay. Stored plans and
suggestions are dropped, because they belong to old ids; new ones come with the next slow statements.

An instance of 0.2.1 that still runs during the deploy keeps reading and keeps writing statistics. Its plan and
suggestion writes fail and are logged. You can go back to 0.2.1. See [stores](stores.md).

Fingerprint ids change. Old rows stay readable and leave with the retention period.

## 4. Update your configuration

- **Loggers** are named `slowquery_detective.*`. They were `slowquery.*`.
- **`sample_rate`** below 1 now thins out every statement that belongs to no trusted request. 0.2 kept each one that came with
  an id, trusted or not.
- **Settings** can move from code to `SLOWQUERY_*` variables. The arguments still work.
- **`httpx`** is no longer installed with the library. Add it yourself if your app uses it.
- **The LLM fallback** needs the `llm` extra, explicit models and an API key. See
  [the LLM fallback](llm-fallback.md).

## 5. Update your code

- `current_request_id`, `request_scope` and `slowquery_detective.tagging.RequestIdMiddleware` keep their import paths.
- `install()` returns a `Detective`. Use it instead of `app.state.slowquery_store` and its siblings, which are gone.
- Give each app its own engine. Two apps on one engine raise `ValueError`.
- Import from the package root, `core`, `tagging`, `testing`, `verify` and `errors` only. The modules `fingerprint`,
  `plan_scrub`, `schemas`, `rules`, `middleware`, `router` and `llm_explainer` are gone.
- A store of your own needs the new `StoreWriter` methods. `check_store_contract` tells you when it is complete.

## 6. Read more

The 0.2 routes stay and now leave out indexes that are not verified. The `/v1` routes show all suggestions with
their verdicts. Create the HypoPG extension to get verdicts. See
[verified suggestions](verified-suggestions.md).

If something goes wrong, `SLOWQUERY_ENABLED=false` turns the library off without a change of code.
