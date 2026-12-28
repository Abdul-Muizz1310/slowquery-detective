---
title: "Configure the library"
description: "Set slowquery-detective with arguments or SLOWQUERY variables, turn it off fast, and tune what it reports."
section: guides
order: 6
---

Every option has a default that suits a web app. This page says which ones people change, and why. The
[settings reference](../reference/settings.md) lists them all.

## Three ways to set an option

An option comes from the first of these that has it:

1. an argument of `install()`;
2. a `SlowquerySettings` object that you pass as `settings=`;
3. the environment variable `SLOWQUERY_<OPTION>`.

```python
import os

from sqlalchemy.ext.asyncio import create_async_engine

from slowquery_detective import SlowquerySettings, install

url = os.environ["SLOWQUERY_STORE_URL"].replace("postgresql:", "postgresql+asyncpg:")
detective = install(
    app,
    create_async_engine(url),
    service="shop",
    threshold_ms=250,
    settings=SlowquerySettings(threshold_ms=500, retention_s=86_400),
)
assert detective.settings.threshold_ms == 250
assert detective.settings.retention_s == 86_400
```

The library reads the process environment and never a `.env` file. An invalid value stops `install()` with an error
that names the variable and not the value. A variable with a spelling mistake is reported once in the log.

## Turn it off

```bash
SLOWQUERY_ENABLED=false
```

After a restart the library attaches nothing: no listeners, no middleware, no background tasks and no connections.
Its status route still answers, with `enabled` false, and the other routes answer 503. Use it in an incident when you
want to rule the library out.

## Tune what is recorded

- `SLOWQUERY_THRESHOLD_MS` decides what is slow. Slow statements are sampled and explained; the others are only
  counted. Lower it when your app is fast and you still want plans.
- `SLOWQUERY_SAMPLE_RATE` below 1 records a share of the statements outside trusted requests. Use it when
  the listener's few microseconds per statement matter to you. Totals then cover the recorded share only.
- `SLOWQUERY_FLUSH_INTERVAL_S` sets how often results are written. A longer interval means fewer writes and later
  results.

## Tune EXPLAIN

- `SLOWQUERY_EXPLAIN_COOLDOWN_S` is the pause before one statement is explained again, 60 seconds by default. One
  worker explains one statement at a time.
- `SLOWQUERY_EXPLAIN_URL` sends `EXPLAIN` to another database, such as a read replica. That URL brings its own TLS
  options; the ones of your engine do not apply to it.
- `SLOWQUERY_EXPLAIN_ENABLED=false` keeps timings and requests and drops plans and advice.

## Tune the advice

- Too many suggestions for small tables: raise `SLOWQUERY_SEQ_SCAN_MIN_TABLE_ROWS`.
- Suggestions that save too little: raise `SLOWQUERY_VERIFY_MIN_COST_REDUCTION`. At 0.5, an index must save half of the
  estimated cost.
- N+1 findings for loops you accept: raise `SLOWQUERY_N_PLUS_ONE_MIN_CALLS`.

You can also choose the rules. This keeps the library's own and adds one:

```python
from slowquery_detective import RuleContext, Suggestion, default_rules


class NoLimit:
    name = "select_without_limit"

    def apply(self, ctx: RuleContext) -> Suggestion | None:
        if ctx.plan is None or ctx.plan.node_type != "Seq Scan" or " limit " in ctx.canonical_sql:
            return None
        return Suggestion(
            kind="rewrite",
            rule_name=self.name,
            source="rules",
            rationale="The statement reads a whole table and has no LIMIT.",
            confidence=0.5,
        )


rules = (*default_rules(), NoLimit())
```

Pass it as `rules=rules`. A rule gets the parsed plan, the statement and the catalog facts, and returns one
suggestion or `None`. `ctx.plan` is `None` when the library checks the calls of a request. A rule that raises is
logged and counted, and the others still run.
