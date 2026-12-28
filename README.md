# slowquery-detective

Find slow Postgres queries in a FastAPI app, get the index that helps, and know which request ran them.

[![PyPI](https://img.shields.io/pypi/v/slowquery-detective?style=flat-square)](https://pypi.org/project/slowquery-detective/)
[![CI](https://img.shields.io/github/actions/workflow/status/Abdul-Muizz1310/slowquery-detective/ci.yml?style=flat-square&label=ci)](https://github.com/Abdul-Muizz1310/slowquery-detective/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/license-MIT-lightgrey?style=flat-square)](https://github.com/Abdul-Muizz1310/slowquery-detective/blob/main/LICENSE)

The library watches the statements that your app sends through SQLAlchemy. It groups them by shape, runs `EXPLAIN` on
the slow ones in the background, and suggests an index when one is missing. With the HypoPG extension it asks the
planner whether it would use that index before it tells you.

## Install

```bash
pip install "slowquery-detective[fastapi,postgres]==0.3.0rc1"
```

0.3 is a release candidate, so name the version. A plain install still gives 0.2, whose `install()` takes other arguments.

You need Python 3.12 or later, FastAPI, and an async SQLAlchemy 2 engine on Postgres.

## Use

```python
import os

from fastapi import FastAPI, Request
from sqlalchemy.ext.asyncio import create_async_engine

from slowquery_detective import install

app = FastAPI()
engine = create_async_engine(os.environ["DATABASE_URL"])  # postgresql+asyncpg://...


def is_admin(request: Request) -> bool:
    return request.headers.get("x-admin-key") == os.environ["ADMIN_KEY"]


install(
    app,
    engine,
    service="shop",
    store_url=os.environ["DATABASE_URL"],
    authorize=is_admin,  # who may read the results
    trust_request=is_admin,  # whose X-Request-Id is recorded
)
```

Then ask what costs the most, or what one request did:

```bash
curl -H "x-admin-key: $ADMIN_KEY" "localhost:8000/_slowquery/v1/queries?has_suggestion=true"
curl -H "x-admin-key: $ADMIN_KEY" "localhost:8000/_slowquery/v1/requests/my-request-1"
```

A suggestion looks like this, shortened:

```json
{
  "rule_name": "selective_seq_scan",
  "sql": "CREATE INDEX CONCURRENTLY IF NOT EXISTS \"ix_customers_email\" ON \"public\".\"customers\" USING btree (\"email\");",
  "rationale": "The planner reads all 200,000 rows of public.customers and expects to keep 1 (0.00%).",
  "verification": {"status": "verified", "reason": null}
}
```

[Find a first slow query](https://github.com/Abdul-Muizz1310/slowquery-detective/blob/main/docs/site/getting-started/first-slow-query.md)
walks through the whole way, from an empty database to a verified index.

## What it does to your app

- **It is quick.** Work that takes time happens in the background or in a thread. The
  [performance page](https://github.com/Abdul-Muizz1310/slowquery-detective/blob/main/docs/site/concepts/performance.md)
  has the measured numbers and how they were measured.
- **It never runs your statement twice.** It asks for the plan in a read-only transaction that rolls back. Writes are
  timed and never explained.
- **It keeps no values.** Literals and parameters become `?` before anything is stored, logged or served.
  [Privacy](https://github.com/Abdul-Muizz1310/slowquery-detective/blob/main/docs/site/concepts/privacy.md) says how, and
  where the promise ends.
- **It never breaks a request.** When its database is down, your app goes on and the library catches up.
- **It never touches your tables.** You decide which index to build. Its own data is in a schema named `slowquery`, which it
  creates and migrates.

## Documentation

- [Install in FastAPI](https://github.com/Abdul-Muizz1310/slowquery-detective/blob/main/docs/site/guides/install-in-fastapi.md)
  and [configure](https://github.com/Abdul-Muizz1310/slowquery-detective/blob/main/docs/site/guides/configure.md)
- [Trust request ids](https://github.com/Abdul-Muizz1310/slowquery-detective/blob/main/docs/site/guides/trust-request-ids.md)
  and [read the results](https://github.com/Abdul-Muizz1310/slowquery-detective/blob/main/docs/site/guides/read-results.md)
- [Get verified suggestions](https://github.com/Abdul-Muizz1310/slowquery-detective/blob/main/docs/site/guides/verified-suggestions.md)
- [Test your app with it](https://github.com/Abdul-Muizz1310/slowquery-detective/blob/main/docs/site/guides/testing.md): fail a pull
  request that adds an N+1
- [How it works](https://github.com/Abdul-Muizz1310/slowquery-detective/blob/main/docs/site/concepts/how-it-works.md), the
  [rules](https://github.com/Abdul-Muizz1310/slowquery-detective/blob/main/docs/site/reference/rules-catalogue.md) and the
  [limits](https://github.com/Abdul-Muizz1310/slowquery-detective/blob/main/docs/site/concepts/limits.md)
- [Upgrade from 0.2](https://github.com/Abdul-Muizz1310/slowquery-detective/blob/main/docs/site/guides/upgrade-to-0-3.md) and the
  [changelog](https://github.com/Abdul-Muizz1310/slowquery-detective/blob/main/CHANGELOG.md)

## Versions

Before 1.0 a minor release may break the public API, so pin `>=0.3,<0.4`. The
[versioning page](https://github.com/Abdul-Muizz1310/slowquery-detective/blob/main/docs/site/reference/versioning.md) says what
counts as public and which Pythons are supported.

## Contribute

Read the [contributing guide](https://github.com/Abdul-Muizz1310/slowquery-detective/blob/main/CONTRIBUTING.md) and the
[architecture](https://github.com/Abdul-Muizz1310/slowquery-detective/blob/main/docs/ARCHITECTURE.md). Report a security problem as
the [security policy](https://github.com/Abdul-Muizz1310/slowquery-detective/blob/main/SECURITY.md) describes.

## License

[MIT](https://github.com/Abdul-Muizz1310/slowquery-detective/blob/main/LICENSE)
