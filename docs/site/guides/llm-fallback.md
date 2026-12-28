---
title: "Use the LLM fallback"
description: "Ask a language model about slow statements that no rule explains: how to turn it on and what leaves your app."
section: guides
order: 8
---

The rules find the common causes. For a slow statement they cannot explain, the library can ask a language model
through OpenRouter. This is off by default.

## Turn it on

Install the extra:

```bash tab="pip"
pip install "slowquery-detective[fastapi,postgres,llm]==0.3.0rc1"
```

```bash tab="uv"
uv add "slowquery-detective[fastapi,postgres,llm]==0.3.0rc1"
```

Then set three variables:

```bash
SLOWQUERY_LLM_ENABLED=true
SLOWQUERY_LLM_API_KEY=<your OpenRouter key>
SLOWQUERY_LLM_MODELS=<vendor/model>,<another vendor/model>
```

The library ships no default model, because free models come and go and paid ones cost money. Pick one to three
[from OpenRouter's list](https://openrouter.ai/models) that support JSON output. They are tried in order.

In Python the same is:

```python illustrative
from pydantic import SecretStr

from slowquery_detective import LlmConfig, install

install(
    app,
    engine,
    service="shop",
    enable_llm=True,
    llm_config=LlmConfig(api_key=SecretStr(key), models=("vendor/model",)),
)
```

## When a model is asked

All of these must hold:

- the statement was explained and no rule has an index for it;
- the store holds no suggestion for it yet;
- no model was asked about it in the last hour (`SLOWQUERY_LLM_COOLDOWN_S`);
- fewer than ten requests went out in this clock hour (`SLOWQUERY_LLM_CALLS_PER_HOUR`).

The budget counts HTTP requests, so a second model that is tried after a failure counts too. The status route shows
the count.

An answer is kept. Each later `EXPLAIN` of the statement checks a model's index again, without a new request, and
drops it once the index exists.

## What leaves your app

Two things: the statement in canonical form, and its plan. Both have `?` in place of every literal and parameter.
Table and column names are in them. If those names are secret, leave the fallback off.

With the fallback off, the library sends nothing anywhere but to your own database.

## What comes back

A model's answer is data, never a command. The library reads a proposed index, checks that its table and columns
belong to the statement, and writes the DDL itself. A `UNIQUE` index, a `WHERE` clause, a second statement or an
unknown column is thrown away. The rest is verified with HypoPG like any other suggestion.

These suggestions have `source` `llm` and `rule_name` `llm_fallback`. Read the explanation with care: a model can be
wrong in good prose.
