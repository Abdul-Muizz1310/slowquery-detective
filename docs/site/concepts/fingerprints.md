---
title: "Fingerprints"
description: "How statements that differ only in their values become one shape with one id, and when that id can change."
section: concepts
order: 1
---

A fingerprint is the shape of a statement. The library removes the values, brings the rest to one spelling, and hashes
it to an id of 16 characters.

```sql
SELECT o.id FROM orders AS o WHERE o.status = 'paid' AND o.id IN (1, 2, 3)
```

becomes

```sql
select o.id from orders as o where o.status = ? and o.id in (?)
```

## The steps

1. **A tokenizer** reads the statement and replaces each literal and each driver placeholder with `?`. It also removes
   comments and lowers the case of everything outside quoted identifiers. Lists of values collapse to one, so `IN`
   with three values and with three hundred is one shape.
2. **sqlglot parses** the result when it is a `SELECT`, `INSERT`, `UPDATE`, `DELETE` or `MERGE` of at most 8,192 characters,
   and writes it back in one style. For any other statement the tokenizer's text is used as it is.
3. **SHA-256** of that text gives the id: its first 16 hexadecimal characters.

The parser never sees a literal, because the tokenizer ran first.

## Limits on size

The tokenizer reads 65,536 characters. A longer statement is cut, and its text ends in `/* truncated */`. The canonical
text is at most 16,384 characters.

A statement that the library cannot read with certainty is cut at that point too. It would rather lose the end of a
statement than store a value by mistake. See [privacy](privacy.md).

## When an id changes

The way ids are made is called the scheme. 0.3 uses scheme 2, and 0.2 used scheme 1. Each stored row says which scheme it
has.

Within one scheme, an id does not change between releases. A test compares recorded ids of about
forty statements, from asyncpg, psycopg and by hand, for the oldest and the pinned sqlglot. A change to any of them needs a new scheme and an entry in the
[changelog](../changelog.md).

The library pins `sqlglot` below 31, because a new major version may write SQL in another style.

## Use it alone

```python illustrative
from slowquery_detective.core import fingerprint

shape = fingerprint("SELECT 1 FROM orders WHERE id = $1")
shape.id  # 16 characters
shape.canonical_sql  # 'select ? from orders where id = ?'
shape.kind  # 'select'
```
