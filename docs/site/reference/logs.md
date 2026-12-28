---
title: "Log events"
description: "Every log record of slowquery-detective by its event name, with its level, its fields and what to do about it."
section: reference
order: 6
---

The library logs to `slowquery_detective` and its children. The message of each record is a fixed event name, and the
details are in `extra`, so you can filter on the name. No record holds a literal, a parameter, a URL or a key. A traceback
that comes from the database ends in the class of the error and its SQLSTATE, because its own words can quote a row.

A failure can repeat with every statement. So each event is logged once, and then at most once a minute with `suppressed`:
how many records were left out. The exceptions are the events of `install()` and the two `store` events.

## Your configuration

| Event | Level | Fields | Meaning |
|---|---|---|---|
| `slowquery_detective.install.already_installed` | WARNING | | `install()` ran twice for one app; the second call changed nothing |
| `slowquery_detective.install.request_ids_untrusted` | INFO | `enable_with` | No caller is trusted, so no request ids are recorded. See [trust request ids](../guides/trust-request-ids.md) |
| `slowquery_detective.settings.unknown_variables` | WARNING | `names` | These `SLOWQUERY_` variables set nothing; check their spelling |
| `slowquery_detective.trust.hook_failed` | WARNING | `error` | `trust_request` raised; the request is not trusted |
| `slowquery_detective.trust.not_a_bool` | WARNING | `returned` | `trust_request` returned something other than true or false |
| `slowquery_detective.router.authorize_failed` | WARNING | `error` | `authorize` raised; the caller got 403 |

## The store

| Event | Level | Fields | Meaning |
|---|---|---|---|
| `slowquery_detective.store.unavailable` | ERROR | `error`, `failures` | The store cannot start or write. The first record has a traceback; later ones are warnings, one a minute |
| `slowquery_detective.store.recovered` | INFO | `failures` | It works again; nothing within the limits was lost |
| `slowquery_detective.runtime.dropped` | WARNING | `service`, `dropped` | More happened between two writes than the library keeps |
| `slowquery_detective.runtime.read_failed` | ERROR | | A route could not read the store and answered 503 |
| `slowquery_detective.runtime.sweep_failed` | ERROR | | Old rows could not be deleted; the next sweep tries again |
| `slowquery_detective.runtime.store_traffic_suggestions_failed` | ERROR | | An N+1 finding was not stored |
| `slowquery_detective.worker.store_upsert_plan_error` | ERROR | | A plan was not stored |
| `slowquery_detective.worker.store_insert_suggestions_error` | ERROR | | Suggestions were not stored |

## EXPLAIN and the advice

| Event | Level | Fields | Meaning |
|---|---|---|---|
| `slowquery_detective.explain.summary` | INFO | `outcomes` | How `EXPLAIN` jobs ended, once in a while when there were any |
| `slowquery_detective.explain.failure` | INFO | `outcome`, `error`, `sqlstate` | The first failure of its kind since the start |
| `slowquery_detective.worker.queue_full` | WARNING | `dropped_total` | Too many slow statements at once; some are not explained |
| `slowquery_detective.worker.process_error` | ERROR | | A job failed in a way the library did not expect |
| `slowquery_detective.worker.stop_error` | DEBUG | | The worker ended with an error at shutdown |
| `slowquery_detective.rules.failure` | WARNING | `rule_name`, `error` | A rule raised; the other rules still ran |
| `slowquery_detective.verify.candidate_failed` | DEBUG | `error` | One index could not be checked |

## The LLM fallback

| Event | Level | Fields | Meaning |
|---|---|---|---|
| `slowquery_detective.llm.unauthorized` | ERROR | | OpenRouter refused the API key |
| `slowquery_detective.llm.request_failed` | WARNING | `model`, and `status` or `error` | One model failed; the next one is tried |
| `slowquery_detective.llm.no_answer` | WARNING | | No model answered, or the hour's budget ended |
| `slowquery_detective.llm.deadline_exceeded` | WARNING | | All models together took too long |
| `slowquery_detective.llm.unusable_reply` | WARNING | | The answer did not have the expected form |
| `slowquery_detective.llm.index_discarded` | WARNING | | The proposed index failed a check and was thrown away |
| `slowquery_detective.worker.model_error` | ERROR | `error` | Asking a model, or checking its index, failed |

## Failures inside the library

These should not happen. Your app is not affected. Please
[report them](https://github.com/Abdul-Muizz1310/slowquery-detective/issues) with the traceback.

| Event | Level | Fields | Meaning |
|---|---|---|---|
| `slowquery_detective.hooks.before_failed` | ERROR | | A statement was not timed |
| `slowquery_detective.hooks.after_failed` | ERROR | | A statement was not recorded |
| `slowquery_detective.hooks.on_error_failed` | ERROR | | A failed statement was not recorded |
| `slowquery_detective.hooks.fingerprint_failed` | ERROR | `error` | A statement has no fingerprint |
| `slowquery_detective.hooks.record_failed` | ERROR | | A timing was not kept |
| `slowquery_detective.hooks.on_record_failed` | ERROR | | An observation was not handed on |
| `slowquery_detective.hooks.already_attached` | WARNING | | The engine was already watched |
| `slowquery_detective.hooks.context_not_writable` | DEBUG | | An execution context took no start time |
| `slowquery_detective.hooks.remove_before_failed` | DEBUG | | A listener could not be removed at shutdown |
| `slowquery_detective.hooks.remove_after_failed` | DEBUG | | As above |
| `slowquery_detective.hooks.remove_error_failed` | DEBUG | | As above |
| `slowquery_detective.tagging.failed` | ERROR | `error` | A request was not tagged |
| `slowquery_detective.runtime.observe_failed` | ERROR | | An observation was lost |
| `slowquery_detective.runtime.prepare_failed` | ERROR | | What was recorded since the last write could not be prepared and is lost |
| `slowquery_detective.runtime.flush_failed` | ERROR | | A write before a read failed |
| `slowquery_detective.runtime.flush_loop_error` | ERROR | | One round of the write loop failed |
| `slowquery_detective.runtime.final_flush_failed` | ERROR | | The last write at shutdown failed or took too long |
| `slowquery_detective.runtime.on_start_failed` | ERROR | | A step at startup failed |
| `slowquery_detective.runtime.on_stop_failed` | ERROR | | A step at shutdown failed |
| `slowquery_detective.runtime.worker_start_failed` | ERROR | | The `EXPLAIN` worker did not start |
| `slowquery_detective.runtime.worker_stop_failed` | ERROR | | The `EXPLAIN` worker did not stop cleanly |
| `slowquery_detective.runtime.store_close_failed` | ERROR | | The store did not close cleanly |
| `slowquery_detective.detective.flush_failed` | ERROR | | `Detective.flush()` failed |
