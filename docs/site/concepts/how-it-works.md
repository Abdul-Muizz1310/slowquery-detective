---
title: "How it works"
description: "Follow one statement from SQLAlchemy to a verified index, and see which parts run on your event loop."
section: concepts
order: 0
---

The library has two halves. One runs with your statements and must be fast. The other runs in the background and may
take its time.

## With your statement

1. **The tagger** reads `X-Request-Id` when a request arrives and remembers it for everything the request starts.
2. **The listeners** take the time before and after each statement on your engine.
3. **The fingerprint** turns the statement into its shape: `WHERE id = 1` and `WHERE id = 2` become one. A statement seen
   before is a lookup in a cache.
4. **The ring buffer** keeps the last minute of timings for each shape, for the percentiles.
5. **The recorder** adds up calls and times, for the shape and for the request if its id is trusted.

These steps take a few microseconds. They never wait for a network or a disk.

A statement over the threshold also goes into a queue for `EXPLAIN`, with its real parameters. The queue has a fixed
size; when it is full, the statement is counted and dropped.

## In the background

Every two seconds a task writes the totals to the store. The work of preparing a large batch happens in a thread.

Another task takes one slow statement at a time:

1. It opens a read-only transaction on a connection of its own, with short timeouts.
2. It runs `EXPLAIN (FORMAT JSON, VERBOSE)`. The statement itself does not run.
3. It looks up the tables, columns and indexes of the plan in the system catalogs.
4. It runs the [rules](rules.md).
5. It [checks each suggested index](verification.md) with HypoPG.
6. It rolls back, replaces every literal in the plan with `?`, and stores the plan and the suggestions.

When no rule has an index and you turned the [LLM fallback](../guides/llm-fallback.md) on, a model may be asked after
the transaction ended.

Only statements that read, and take no row lock, are explained. For a write, the library keeps the timings and nothing
else.

## Where things are kept

| What | Where | How long |
|---|---|---|
| The last minute of timings | memory | one minute |
| Totals, requests, samples, plans, suggestions | the store | seven days |
| Parameters of a slow statement | memory, in the `EXPLAIN` queue | until it is explained |

Everything in memory has a fixed size. See [limits](limits.md).

## The parts you can use alone

`slowquery_detective.core` holds the fingerprints, the plan parser and the rules. It needs no web framework and no
database, and it runs in a browser. See [the browser entry](../reference/browser-entry.md).
