---
title: "Read the results"
description: "List slow statements, page through them, look at one request, and know when a new statement is visible."
section: guides
order: 5
---

Read results over HTTP, or in Python through `slowquery_detective.testing`. This page covers the routes. The
[HTTP reference](../reference/http-v1.md) has every field.

## The routes

All of them sit under `/_slowquery`, or the `mount_path` you chose, and ask your
[`authorize`](authorize.md) hook first.

| Route | Answers |
|---|---|
| `GET /v1/queries` | Which statement shapes cost the most? |
| `GET /v1/queries/{id}` | What is this one's plan, and what helps? |
| `GET /v1/requests/{request_id}` | What did this request run? |
| `GET /v1/status` | Is the library working? |

## Find the expensive statements

```bash
curl -H "Authorization: Bearer $TOKEN" \
  "https://shop.example.com/_slowquery/v1/queries?order=total_ms&kind=select&has_suggestion=true&limit=20"
```

`order` is `total_ms`, `calls`, `max_ms` or `last_seen`, the highest first. A high total often matters more than a
high maximum: a fast statement that runs a million times costs more than a slow one that runs twice.

When there are more rows, the answer has a `next_cursor`. Send it back as `cursor` with the same order and filters.
Pages are not a snapshot. A row whose numbers grow while you page can show up twice or not at all.

## Look at one request

`GET /v1/requests/{request_id}` lists the statements in the order they first ran, with the calls and times of this
request alone. A statement with `n_plus_one` set ran ten times or more. An unknown id gives an empty list, not an
error.

## When is a new statement visible?

The library writes every two seconds, so a reader can come too early. There are two cases.

- **The same process ran the statement and answers you.** You see it. Every route writes what is pending before it
  reads.
- **Another process ran it.** You see it at most `SLOWQUERY_FLUSH_INTERVAL_S` plus one second later, three seconds
  with the default.

If you run more than one worker, or several instances behind a load balancer, wait that long once and then read.

Plans and suggestions come later. They need an `EXPLAIN` first, and the library runs one at a time.

## Check the library itself

`GET /v1/status` never touches the database. Look at these first:

- `store.state` is `ready` when all is well.
- `explain.hypopg` is `available` when suggestions can be verified.
- `request_ids.untrusted_statements` grows when callers send ids that you do not trust.
- `recorder.dropped_observations` grows when more happens between two writes than the library keeps.

## The 0.2 routes

`GET /queries` and `GET /queries/{id}` answer exactly as in 0.2, with one difference: they leave out index
suggestions that are not verified. Use the `/v1` routes in new code.
