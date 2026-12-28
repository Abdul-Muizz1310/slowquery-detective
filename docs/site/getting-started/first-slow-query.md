---
title: "Find a first slow query"
description: "Build a small FastAPI app on Postgres in Docker, run a slow query, and get a verified index suggestion."
section: getting-started
order: 1
---

This page takes about ten minutes. At the end you have an app with a slow query, the index that fixes it, and
the planner's word that the index helps.

## Start Postgres with HypoPG

HypoPG is a Postgres extension that can pretend an index exists. The library uses it to check a suggestion
before you build anything. The official image does not have it, so build a small image that does.

```bash
docker build -t postgres-hypopg - <<'EOF'
FROM postgres:17-bookworm
RUN apt-get update && apt-get install -y --no-install-recommends postgresql-17-hypopg
EOF
docker run -d --name slowquery-db -p 5432:5432 \
  -e POSTGRES_USER=user -e POSTGRES_PASSWORD=pass -e POSTGRES_DB=shop postgres-hypopg
export SLOWQUERY_STORE_URL=postgresql://user:pass@localhost:5432/shop
```

## Write the app

Save this as `main.py`. The table has no index on `email`, so the lookup reads every row.

```python
import os

from fastapi import FastAPI
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from slowquery_detective import install

url = os.environ["SLOWQUERY_STORE_URL"].replace("postgresql:", "postgresql+asyncpg:")
engine = create_async_engine(url)
app = FastAPI()


@app.post("/seed")
async def seed() -> None:
    async with engine.begin() as conn:
        for statement in (
            "CREATE EXTENSION IF NOT EXISTS hypopg",
            "CREATE TABLE IF NOT EXISTS customers (id int PRIMARY KEY, email text)",
            "INSERT INTO customers SELECT g, 'user' || g || '@example.com' "
            "FROM generate_series(1, 200000) AS g ON CONFLICT DO NOTHING",
            "ANALYZE customers",
        ):
            await conn.execute(text(statement))


@app.get("/customers")
async def find_customer(email: str) -> list[int]:
    async with engine.connect() as conn:
        rows = await conn.execute(
            text("SELECT id FROM customers WHERE email = :email"), {"email": email}
        )
        return list(rows.scalars())


detective = install(
    app,
    engine,
    service="shop",
    threshold_ms=1,
    authorize=lambda request: True,
    trust_request=lambda request: True,
)
```

Three arguments are only right for a trial. `threshold_ms=1` calls a statement slow after one millisecond; the
default is 100. The two `lambda` functions let everyone read the results and let every caller name a request.
[Authorize](../guides/authorize.md) and [trust request ids](../guides/trust-request-ids.md) show what to write
instead.

## Run the slow query

```bash
pip install uvicorn
uvicorn main:app &
curl -X POST localhost:8000/seed
curl -H "X-Request-Id: first" "localhost:8000/customers?email=user7@example.com"
```

The library records the statement at once and explains it in the background, which takes a moment. Then ask what
the request with the id `first` did:

```bash
curl localhost:8000/_slowquery/v1/requests/first
```

The answer holds the statement, its timings and one suggestion. This is the suggestion, shortened:

```json
{
  "rule_name": "selective_seq_scan",
  "kind": "index",
  "sql": "CREATE INDEX CONCURRENTLY IF NOT EXISTS \"ix_customers_email\" ON \"public\".\"customers\" USING btree (\"email\");",
  "rationale": "The planner reads all 200,000 rows of public.customers and expects to keep 1 (0.00%).",
  "verification": {
    "status": "verified",
    "reason": null
  }
}
```

`verified` means that the planner, shown the index through HypoPG, chose it and expects to do less than half the
work. The full answer also has both cost estimates.

## Or ask from Python

You can do the same without a server, for example in `python -m asyncio`. `drain` waits until the background work
is done.

```python
import httpx

from slowquery_detective import testing

transport = httpx.ASGITransport(app=app)
async with app.router.lifespan_context(app):
    async with httpx.AsyncClient(transport=transport, base_url="http://shop") as client:
        await client.post("/seed")
        await client.get(
            "/customers",
            params={"email": "user7@example.com"},
            headers={"X-Request-Id": "first"},
        )
        await testing.drain(detective)
        view = await testing.request_statements(detective, "first")

suggestion = view.statements[0].suggestions[0]
assert suggestion.rule_name == "selective_seq_scan"
assert suggestion.verification.status == "verified"
print(suggestion.sql)
```

## Create the index

The library never runs DDL. Run the statement yourself:

```sql
CREATE INDEX CONCURRENTLY IF NOT EXISTS "ix_customers_email" ON "public"."customers" USING btree ("email");
```

`CONCURRENTLY` builds the index without blocking writes. It cannot run inside a transaction block. The next time
the statement is explained, at most once a minute, the plan uses the index and the suggestion goes away.

## Next

- [Follow a request](follow-a-request.md) across two services.
- [How it works](../concepts/how-it-works.md), from the statement to the suggestion.
