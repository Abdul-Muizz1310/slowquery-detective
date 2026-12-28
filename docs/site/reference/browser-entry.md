---
title: "Browser entry"
description: "Run the fingerprint and the rules on recorded inputs with replay_json, in a browser or in plain Python."
section: reference
order: 3
---

`slowquery_detective.core` needs only `sqlglot` and `pydantic`, so it runs under Pyodide in a web page. Two functions
make that comfortable: text goes in, text comes out, and nothing is ever raised.

## replay_json

`replay_json(text)` runs the default rules on one recorded statement. The input is a JSON object with exactly four keys:

| Key | Type | Meaning |
|---|---|---|
| `sql` | text | The statement, as the driver sent it |
| `plan` | object or `null` | The result of `EXPLAIN (FORMAT JSON, VERBOSE)` |
| `catalog_facts` | object | `relations` and `functions`, as in `CatalogFacts` |
| `request_calls` | integer or `null` | How often one request ran it, for the N+1 rule |

```python
import json

from slowquery_detective.core import replay_json

answer = json.loads(
    replay_json(
        json.dumps(
            {
                "sql": "SELECT id FROM orders WHERE customer_id = $1",
                "plan": None,
                "catalog_facts": {"relations": [], "functions": []},
                "request_calls": 25,
            }
        )
    )
)
assert answer["ok"]
assert answer["rule_findings"][0]["rule_name"] == "n_plus_one"
```

The input can be at most 1,000,000 bytes.

## The answer

Both functions answer with this envelope:

| Field | Type | Meaning |
|---|---|---|
| `api` | 1 | `BROWSER_API`, the version of this envelope |
| `ok` | true or false | |
| `error` | object or `null` | `message`, and `source`: the key at fault or `null` |

`replay_json` adds `fingerprint` (`id`, `scheme`, `canonical_sql`) and `rule_findings`. Both are `null` when `ok` is false. A
message never repeats the input.

The text is canonical: keys sorted, no spaces, and every number with a fraction written as text, such as `"0.9"`. So two
runs of one version give the same bytes, and you can compare a recorded result with a live one.

## versions_json

`versions_json()` takes nothing and adds two fields: `package`, with `name` and `version`, and `engines`, with the
versions of `pydantic` and `sqlglot`. Compare them before you compare results. Another sqlglot can write a statement in
another way.

## What a browser must load

Install the wheel without its dependencies, and add these packages: `annotated-types`, `pydantic`, `pydantic-core`,
`sqlglot`, `typing-extensions` and `typing-inspection`. Pyodide has all but `sqlglot`.

The rules see what you give them. There is no database in a browser, so nothing is verified there.

The [core schema](core.schema.json) describes the objects in both directions.
