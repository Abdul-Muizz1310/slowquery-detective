---
title: "Performance"
description: "What the library costs on your event loop, measured on a hosted runner, and how each number was measured."
section: concepts
order: 5
---

The library runs inside your process, so its cost on the event loop is your cost. This page has the measured numbers
for the five steps that run there. Each step has a limit, and the nightly tests fail when a median is above it.

`EXPLAIN` and the check with HypoPG run in the background on a connection of their own, and are not in these numbers.
They cost your database a few plans per shape, at most once a minute.

## The steps of a normal day

| | Step | Median | Limit |
|---|---|---|---|
| B1 | Record one statement whose text was seen before | 3.4 µs | 10 µs |
| B2 | Fingerprint a new statement of 620 characters | 2.0 ms | 10 ms |
| B4 | Write 500 new shapes to an in-memory store that is full | 3.2 ms | 250 ms |
| B5 | Prepare a write of 10,000 shapes and 10,000 request rows | 1.1 ms | 50 ms |

B1 is the cost of almost every statement: the library remembers the last 1,024 texts. B2 is paid once for each new text.
SQLAlchemy sends the same text for the same query, so an app pays it about once for each of its queries.
95 of 100 runs of B1 stayed under 3.6 µs, and of B2 under 2.5 ms.

B5 happens every two seconds, when there is something to write. Most of its work is done in a thread, and the number is only
what stays on the loop. B4 is for the in-memory store, which is used when you name no database.

### Method

- **Tool:** `benchmarks/bench_detective.py`, started by `tests/slow/test_bounds.py` in
  [nightly run 52298701883](https://github.com/Abdul-Muizz1310/slowquery-detective/actions/runs/52298701883), 2026-12-28.
- **Versions:** commit `9b12c82`, shortly before 0.3.0rc1; Python 3.12.16, sqlglot 30.38.0, SQLAlchemy 2.1.9.
- **Inputs:** a `SELECT` of 620 characters with ten columns, as SQLAlchemy renders it for asyncpg. B1 has it in the cache, and B2
  clears the caches before each run. B4 starts from 10,000 shapes and 50,000 request rows.
- **Runs:** 10,000 for B1 after 1,000 to warm up, 50 for B2, and 5 each for B4 and B5.
- **Statistic:** the median. B1, B2 and B4 are wall time, and B5 is the processor time of the loop's thread.
- **Hardware:** a GitHub-hosted `ubuntu-24.04` runner: AMD EPYC 7763, 4 logical CPUs.

B1 calls the two listeners directly. It leaves out what SQLAlchemy spends to call them.

## The worst statements

A very long statement costs more, so the library reads at most 65,536 characters, and sqlglot at most 8,192 of what is left.
B3 is the first fingerprint of a statement at both limits. The limit is 200 ms for each.

| B3: a statement of 65,536 characters | Median |
|---|---|
| The slowest of 72 shapes: `a:1:` again and again | 81 ms |
| `$%(` again and again | 67 ms |
| Many selects, then one long `IN` list | 35 ms |
| One long `IN` list, as asyncpg gets it | 16 ms |
| Many selects joined by `UNION ALL` | 11 ms |
| Deeply nested comments | 4 ms |
| One long string | 4 ms |

The first two are not SQL. They are here because they are the hardest text for the tokenizer. The cost grows in line with the
length: twice the text takes about twice the time, and a test on every pull request checks that.

One of the five runs of the third shape took over 108 ms. A shared runner has such pauses, which is why the limit applies to the
median.

### Method

- **Tool:** `tests/slow/test_bounds.py` in
  [nightly run 52298701883](https://github.com/Abdul-Muizz1310/slowquery-detective/actions/runs/52298701883), 2026-12-28. The run
  keeps all 72 shapes in its `bounds-report` file.
- **Versions:** the same as above.
- **Inputs:** the shapes in `tests/b3_shapes.py`: eight kinds of statement, and each punctuation character alone and between a letter
  and a digit.
- **Runs:** 5 for each shape, with the caches cleared before each.
- **Statistic:** the median of the wall time.
- **Hardware:** the same runner as above.

## Measure it yourself

Numbers from another machine tell you the order of size and no more. From a checkout:

```bash
uv sync --all-extras
SLOWQUERY_BOUNDS_REPORT=bounds.json uv run pytest -m slow tests/slow/test_bounds.py
```

The file has the median of each step, and the versions and the processor it ran on.
