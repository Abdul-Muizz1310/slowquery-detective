---
title: "Verification"
description: "How the library asks the planner about an index that does not exist, and what a verified verdict means."
section: concepts
order: 3
---

A suggestion is only worth your time when Postgres would use the index. The library finds out before it tells you.

## The check

Inside the transaction that explained your statement, and for at most three candidates:

1. HypoPG adds a hypothetical index. It exists only in the memory of this connection.
2. `EXPLAIN` runs again with the same parameters.
3. The library looks for the index in the new plan and compares the cost of the two plans.
4. HypoPG forgets the index.

The suggestion is `verified` when all of these hold:

- the first plan costs at least 100 units;
- the new plan uses the index;
- it costs at most half as much;
- the key does not match more than a tenth of the rows on average.

The last rule guards against luck. An index on a `status` column can look good for one rare value and be useless for the
others. Such a suggestion stays `unverified` with the reason `low_selectivity`.

When several candidates for one table pass, the library keeps the cheapest. The next one would often solve the same
problem again.

## What the costs are

They are the planner's estimates in its own unit, close to the cost of reading one page in order. They are not
milliseconds, and the library never presents them as such.

An estimate depends on statistics. When a table changed a lot since its last `ANALYZE`, the estimate can be wrong, and
so can the verdict.

## What a verdict does not say

- That the statement will be fast. It says that the planner expects less work.
- That the index is good for other statements, or harmless for writes.
- That it stays right. Data changes. The library explains a slow statement again after a minute, replaces old advice,
  and updates `last_confirmed_at`.

## Without HypoPG

The library still suggests indexes and marks them `unverified` with the reason `extension_missing`. The rules read your
real plan, so the advice is often right. It is not checked.
