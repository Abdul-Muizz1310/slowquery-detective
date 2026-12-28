# Architecture

For people who change this library. If you use it, read [how it works](site/concepts/how-it-works.md) first.

The binding text is the spec: [`08-v0.3.md`](specs/08-v0.3.md) and its three parts,
[core](specs/08-v0.3-core.md), [runtime](specs/08-v0.3-runtime.md) and [release](specs/08-v0.3-release.md). Every test
names the case of the spec that it proves.

## Rules that every change keeps

1. **Real plans, real DDL.** A rule counts as done when a test runs it on a plan from a real Postgres and executes the index
   it suggests.
2. **Never raise into the host.** After `install()` returns, no failure of ours reaches a request, a query or the lifespan.
   `tests/unit/test_fault_injection.py` breaks each component in turn.
3. **Bounded time on the event loop.** Work that can take long runs in `asyncio.to_thread`. Every map in memory has a limit.
4. **No literal values.** Nothing stored, logged, served or sent holds a value of a statement.
5. **Fail closed on trust, open on observation.** An id that nobody vouched for is not recorded. A broken store degrades the
   library and never the app.

## Layers

A module imports only from its own layer or a lower one. `tests/unit/test_layering.py` checks every import.

| Layer | Modules | Third-party imports |
|---|---|---|
| L0 | `errors`, `logs`, `tagging` | none |
| L1 | `core.*` | `sqlglot`, `pydantic` |
| L2 | `settings`, `llm_config`, `buffer`, `recorder`, `hooks`, `catalog_lookup`, `explain`, `verify`, `runtime`, `detective`, `store`, `pg_store`, `migrations`, `store_url` | also `sqlalchemy`, `pydantic_settings` |
| L3 | `fastapi`, `llm`, `testing` | also `fastapi` and `starlette`, or `httpx`, each in one module |

`core` is pure: no I/O, no clock, no logging. The database, the network and the time are in L2 and L3.

## The way of a statement

```mermaid
flowchart LR
    H["hooks: time it"] --> F["core.fingerprint: its shape"]
    F --> B["buffer: last minute"]
    F --> R["recorder: totals"]
    R -- "every 2 s" --> RT["runtime: flush"]
    B --> RT
    RT --> S[("store")]
    F -- "slow read" --> Q["explain: queue"]
    Q --> E["EXPLAIN, read-only"]
    E --> C["catalog_lookup: facts"]
    C --> RU["core.rules"]
    RU --> V["verify: HypoPG"]
    V --> S
```

- `hooks` runs inside SQLAlchemy's listeners, so everything up to the queue must take microseconds.
- `recorder.take()` hands over its counters in constant time. A thread builds the batch and the percentiles.
- `runtime` keeps a batch until the store has it. A flush that fails or is cancelled loses nothing.
- `explain` runs one job at a time on a connection of its own. Each job has exactly one outcome, and the status counts
  them.
- The model fallback is asked after the job's transaction ended. Its index then goes through the same check.

## The tokenizer

`core/sqltext.py` replaces literals before any other code sees a statement. It follows the scanner of Postgres and is
tested against that scanner with generated input. The module is frozen: a change needs a new fingerprint scheme and the
owner's decision.

## The store

`StoreWriter` is the interface, and `testing.check_store_contract` is its meaning. Both built-in stores pass it.

- Migrations are numbered lists of SQL in `migrations.py`. They run in one transaction under an advisory lock. A new version
  must let a running process of the version before go on writing its statistics.
- Two workers that write the suggestions of one statement take turns, through an advisory lock per statement.

## Tests

| Tier | Command | Needs |
|---|---|---|
| Unit | `uv run pytest` | nothing |
| Integration | `uv run pytest -m integration` | Docker, for Postgres with HypoPG |
| Slow | `uv run pytest -m slow` | Docker |

The lab database of the integration tests is in `tests/lab/schema.sql`. Property tests with generated input are in
`tests/property`. The nightly workflow runs the slow tier, the newest dependencies, and Postgres 16 and 18.

## Generated files

`uv run python scripts/build_docs.py` writes the API page, the settings page, both JSON Schemas and the changelog page.
CI fails when one of them is not current. `scripts/browser_set.py` writes the list of packages a browser needs.

A release also publishes evidence: `scripts/showcase.py` installs the built wheel apart from the checkout, lets
`scripts/lab_run.py` run the cases of `scripts/lab_cases.py` on Postgres with it, and writes one JSON file with the plans,
suggestions, verdicts and timings. `scripts/bundle_json.py` refuses a file that breaks its contract or holds a secret.
