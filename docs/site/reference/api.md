---
title: "API reference"
description: "Every public name of slowquery-detective with its signature, its fields and what it raises, generated from the source."
section: reference
order: 0
---

These names are the public API. Everything else in the package is internal and can change in any release; see [versioning](versioning.md). This page is generated from the source.

## slowquery_detective

The package itself. Each name loads on first use.

Also here, and described under `slowquery_detective.core`: `QueryDetail`, `QueryRow`, `Rule`, `RuleContext`, `Suggestion`, `SuggestionOut`, `default_rules`.

### Detective

```python
class Detective
```

What one app's `install()` set up. Safe to use from any handler of that app.

- `service: str`
- `enabled: bool`
- `settings: SlowquerySettings`: The settings in effect, arguments and environment included.
- `store: StoreWriter | None`: `None` when the library is disabled.
- `await flush() -> None`: Write what is pending now. Never raises: the store may be down.
- `await status() -> StatusV1`: The payload of `GET {mount}/v1/status`. Reads memory only, never the database.

### InMemoryStoreWriter

```python
class InMemoryStoreWriter(StoreWriter)
```

Process-local store: bounded, swept, never shared between processes.

- `InMemoryStoreWriter(*, max_fingerprints: int=10000, max_samples_per_fingerprint: int=100, max_request_rows: int=50000)`

### LlmConfig

```python
class LlmConfig(BaseSettings):
    api_key: Annotated[SecretStr, Field(min_length=1)]
    models: Annotated[tuple[str, ...], NoDecode, Field(min_length=1, max_length=3)]
    base_url: HttpUrl = HttpUrl("https://openrouter.ai/api/v1")
    calls_per_hour: Annotated[int, Field(ge=1, le=100)] = 10
    cooldown_s: Annotated[float, Field(ge=60.0, le=86_400.0)] = 3_600.0
    per_model_timeout_s: Annotated[float, Field(ge=1.0, le=60.0)] = 15.0
    deadline_s: Annotated[float, Field(ge=1.0, le=120.0)] = 20.0
    temperature: Annotated[float, Field(ge=0.0, le=0.3)] = 0.1
    min_confidence: Annotated[float, Field(ge=0.0, le=1.0)] = 0.4
```

Which models to ask, and how often.

### MissingExtraError

```python
class MissingExtraError(ImportError)
```

An optional extra is not installed. The message names the extra and the fix.

### PostgresStoreWriter

```python
class PostgresStoreWriter(StoreWriter)
```

The service's own Postgres, schema `slowquery`.

- `PostgresStoreWriter(store_url: str)`
- `state: StoreState`

### SlowquerySettings

```python
class SlowquerySettings(BaseSettings):
    enabled: bool = True
    threshold_ms: Annotated[int, Field(ge=1, le=600_000)] = 100
    sample_rate: Annotated[float, Field(ge=0.0, le=1.0)] = 1.0
    store_url: SecretStr | None = None
    retention_s: Annotated[int, Field(ge=60, le=31_536_000)] = 604_800
    mount_path: Annotated[str, Field(pattern=r"^(/[A-Za-z0-9._~-]+)+$")] = "/_slowquery"
    flush_interval_s: Annotated[float, Field(ge=0.5, le=60.0)] = 2.0
    trust_all_request_ids: bool = False
    max_request_ids_per_flush: Annotated[int, Field(ge=1, le=10_000)] = 256
    explain_enabled: bool = True
    explain_url: SecretStr | None = None
    explain_statement_timeout_ms: Annotated[int, Field(ge=100, le=30_000)] = 2_000
    explain_lock_timeout_ms: Annotated[int, Field(ge=10, le=10_000)] = 500
    explain_job_timeout_s: Annotated[float, Field(ge=1.0, le=60.0)] = 10.0
    explain_cooldown_s: Annotated[float, Field(ge=1.0, le=86_400.0)] = 60.0
    explain_queue_size: Annotated[int, Field(ge=1, le=4_096)] = 256
    verify_enabled: bool = True
    verify_min_cost_reduction: Annotated[float, Field(ge=0.05, le=0.95)] = 0.5
    verify_min_baseline_cost: Annotated[float, Field(ge=0.0, le=1e12)] = 100.0
    verify_max_candidates: Annotated[int, Field(ge=1, le=10)] = 3
    seq_scan_min_table_rows: Annotated[int, Field(ge=1, le=10**12)] = 1_000
    seq_scan_max_selectivity: Annotated[float, Field(ge=0.000001, le=0.5)] = 0.05
    low_cardinality_fraction: Annotated[float, Field(ge=0.001, le=1.0)] = 0.1
    sort_min_cost: Annotated[float, Field(ge=0.0, le=1e12)] = 1_000.0
    select_star_min_columns: Annotated[int, Field(ge=1, le=1_600)] = 20
    n_plus_one_min_calls: Annotated[int, Field(ge=2, le=10_000)] = 10
    llm_enabled: bool = False
```

- `rule_settings() -> RuleSettings`
- `verify_settings() -> VerifySettings`

### StoreWriter

```python
class StoreWriter(abc.ABC):
    store_kind: ClassVar[Literal["memory", "postgres", "custom"]] = "custom"
```

Where slowquery-detective keeps what it observes. Subclass all abstract methods.

- `await start() -> None`: Migrate or prepare the store. Idempotent; may raise.
- `await close() -> None`: Release resources. Idempotent.
- `await schema_version() -> int | None`: The version of the stored schema; `None` for a store without one.
- `await write_batch(service: str, batch: Batch) -> None`: Add one flush's aggregates. Additive: counts and totals accumulate.
- `await upsert_plan(service: str, fingerprint_id: str, plan_json: dict[str, JsonValue], est_total_cost: float | None, captured_at: datetime) -> None`: Keep the (already scrubbed) plan, unless a newer one is stored.
- `await replace_plan_suggestions(service: str, fingerprint_id: str, findings: Sequence[Finding], confirmed_at: datetime) -> None`: Replace what the last plan suggested, in one step.
- `await upsert_traffic_suggestions(service: str, fingerprint_id: str, findings: Sequence[Finding], confirmed_at: datetime) -> None`: Add what the traffic suggests, or confirm it again.
- `await has_suggestions(service: str, fingerprint_id: str) -> bool`: True when any suggestion is stored for the fingerprint.
- `await sweep(service: str, cutoff: datetime) -> None`: Delete the service's rows older than `cutoff`, each table by its own age.
- `await list_queries(service: str, query: ListQuery) -> QueryPage`: One page of the service's fingerprints.
- `await request_view(service: str, request_id: str, *, limit: int) -> RequestViewData`: The statements one request ran, with that request's numbers.
- `await get_query(service: str, fingerprint_id: str) -> QueryDetailData | None`: One fingerprint with its plan and recent samples, or `None`.

### __version__

```python
__version__: str
```

The installed version of this package.

### current_request_id

```python
def current_request_id() -> str | None
```

The request id of the request this code runs on behalf of, if any, trusted or not.

It is what the client sent. Before the host has verified the client, do not keep it for a later `request_scope`, which would trust it.

### install

```python
def install(
    app: FastAPI,
    engine: AsyncEngine,
    *,
    service: str,
    threshold_ms: int | None = None,
    sample_rate: float | None = None,
    store_url: str | None = None,
    store: StoreWriter | None = None,
    authorize: Authorize | None = None,
    mount_path: str | None = None,
    retention_s: int | None = None,
    enable_llm: bool | None = None,
    llm_config: LlmConfig | None = None,
    trust_request: TrustRequest | None = None,
    rules: Sequence[Rule] | None = None,
    settings: SlowquerySettings | None = None,
) -> Detective
```

Attach slowquery-detective to a FastAPI app and its async engine.

```python illustrative
from slowquery_detective import install
install(app, engine, service="paper-trail",
        store_url=settings.database_url, authorize=verify_platform_token,
        trust_request=lambda request: request.state.principal == "bastion")
```

An argument left out comes from `settings`, else from its `SLOWQUERY_*` variable, else from the default. Without `authorize` every route answers 403. Without `trust_request` an `X-Request-Id` header counts only after `trust_current_request`.

Raises:

- `TypeError, ValueError`: an argument or a variable is invalid, or the engine belongs to another app. The app is unchanged then.
- `RuntimeError`: the app has served a request already.

### request_scope

```python
class request_scope
```

Attribute the statements run inside the block to `request_id`.

For work that runs outside the request that caused it — a background job runner processing an upload later — so its queries are still charged to the upload's request id:

```python illustrative
with request_scope(upload.request_id):
    await process(upload)
```

Works as `with` and as `async with`. On exit, normal or by exception, the previous id is restored (nested scopes restore the outer id; inside a tagged request, the request's id). Tasks created inside the scope keep the id. `request_id` must pass the same rule as the `X-Request-Id` header: an id the middleware would ignore raises `ValueError`, a non-`str` raises `TypeError`.

The id is trusted, because the host chose it. An id that came from a client, as `current_request_id` returns it, belongs here only when the host trusted that request: otherwise anyone who can start a job can have rows written under an id of their choice.

- `request_scope(request_id: str)`

### trust_current_request

```python
def trust_current_request() -> bool
```

Let the current request's id be recorded, from here on.

Call it where the host has verified who is asking: a dependency, a middleware or a handler. Returns `False`, without effect, when no request with a valid `X-Request-Id` is running. Never raises.

## slowquery_detective.core

The part without a framework: fingerprints, plans, rules and schemas. It needs only `sqlglot` and `pydantic`.

### BROWSER_API

```python
BROWSER_API: Final[int] = 1
```

### FINGERPRINT_SCHEME

```python
FINGERPRINT_SCHEME: Final[int] = 2
```

### CatalogFacts

```python
class CatalogFacts(_Facts):
    relations: tuple[RelationFacts, ...] = ()
    functions: tuple[FunctionFacts, ...] = ()
```

- `relation(schema_name: str, name: str) -> RelationFacts | None`: The facts of one relation, or `None` when the catalog was not read for it.

### ColumnFacts

```python
class ColumnFacts(_Facts):
    name: str
    type: str
    n_distinct: float | None  # pg_stats, raw: negative means a fraction of the rows
```

### ColumnRef

```python
class ColumnRef(_Query):
    table: TableRef | None
    column: str
```

A column. `table` is `None` when the statement alone does not say whose it is.

### DdlCheckError

```python
class DdlCheckError(ValueError)
```

A statement is not the one `CREATE INDEX` its candidate asks for.

### ExistingIndex

```python
class ExistingIndex(_Facts):
    name: str
    keys: tuple[str, ...]
    unique: bool
    valid: bool
    partial: bool
    method: str
```

### ExplainPlanOut

```python
class ExplainPlanOut(BaseModel):
    plan_json: dict[str, JsonValue]
    cost: float | None
    captured_at: datetime
```

### Finding

```python
class Finding:
    suggestion: Suggestion
    verdict: Verdict
```

### Fingerprint

```python
class Fingerprint:
    id: str  # 16 lowercase hex characters
    canonical_sql: str  # literal-free, at most MAX_CANONICAL_CHARS
    kind: StatementKind
    path: FingerprintPath
    query: ParsedQuery | None  # set only when path is "ast" and kind is "select"
    truncated: bool  # the statement or its canonical text was cut
```

The identity of a statement shape.

### FingerprintPath

```python
FingerprintPath = Literal["ast", "cheap", "keyword"]
```

### FingerprintV1

```python
class FingerprintV1(BaseModel):
    id: str
    scheme: int
    canonical_sql: str
```

A fingerprint as the evidence bundle records it.

### FunctionFacts

```python
class FunctionFacts(_Facts):
    name: str
    arg_type: str
    volatility: Literal["immutable", "stable", "volatile"]
```

### IndexCandidate

```python
class IndexCandidate(BaseModel):
    schema_name: Name
    table: Name
    keys: Annotated[tuple[IndexKey, ...], Field(min_length=1, max_length=3)]
```

A btree index a rule proposes: one to three distinct keys on one table.

### IndexKey

```python
class IndexKey(BaseModel):
    column: Name
    function: Annotated[str, Field(pattern=r"^[a-z_][a-z0-9_]{0,62}$")] | None = None
    descending: bool = False
```

One index key: a column, or `function(column)`.

### OrderKey

```python
class OrderKey(_Query):
    column: ColumnRef
    function: str | None
    descending: bool
    nulls_first: bool | None
```

One `ORDER BY` key. `nulls_first` is set only when it differs from the default.

Postgres sorts nulls last in ascending order and first in descending order.

### ParsedQuery

```python
class ParsedQuery(_Query):
    tables: tuple[TableRef, ...]
    predicates: tuple[Predicate, ...]
    order_by: tuple[OrderKey, ...]  # the outermost keys; empty when one of them is no column
    select_star: bool
    locking: bool  # FOR UPDATE, FOR NO KEY UPDATE, FOR SHARE or FOR KEY SHARE, at any depth
```

What a `select` statement asks for.

### PlanNode

```python
class PlanNode(BaseModel):
    node_type: str = Field(alias="Node Type")
    parallel_aware: bool = Field(default=False, alias="Parallel Aware")
    relation_name: str | None = Field(default=None, alias="Relation Name")
    schema_name: str | None = Field(default=None, alias="Schema")
    alias: str | None = Field(default=None, alias="Alias")
    index_name: str | None = Field(default=None, alias="Index Name")
    startup_cost: NonNegative = Field(alias="Startup Cost")
    total_cost: NonNegative = Field(alias="Total Cost")
    plan_rows: NonNegative = Field(alias="Plan Rows")
    plan_width: Annotated[int, Field(ge=0)] = Field(alias="Plan Width")
    workers_planned: int | None = Field(default=None, alias="Workers Planned")
    filter: str | None = Field(default=None, alias="Filter")
    index_cond: str | None = Field(default=None, alias="Index Cond")
    recheck_cond: str | None = Field(default=None, alias="Recheck Cond")
    hash_cond: str | None = Field(default=None, alias="Hash Cond")
    merge_cond: str | None = Field(default=None, alias="Merge Cond")
    join_filter: str | None = Field(default=None, alias="Join Filter")
    join_type: str | None = Field(default=None, alias="Join Type")
    sort_key: tuple[str, ...] = Field(default=(), alias="Sort Key")
    output: tuple[str, ...] = Field(default=(), alias="Output")
    plans: tuple[PlanNode, ...] = Field(default=(), alias="Plans")
```

One node of an `EXPLAIN (FORMAT JSON)` plan. Unknown keys are ignored.

### PlanParseError

```python
class PlanParseError(ValueError)
```

The input is not a plan this library reads. The message holds no plan text.

### PlanV1

```python
class PlanV1(BaseModel):
    plan_json: dict[str, JsonValue]  # scrubbed
    est_total_cost: float | None
    captured_at: AwareDatetime
```

### Predicate

```python
class Predicate(_Query):
    column: ColumnRef
    op: PredicateOp
    function: str | None
```

`column op value`, or `function(column) op value`.

### QueryDetail

```python
class QueryDetail(BaseModel):
    fingerprint: QueryRow
    canonical_sql: str
    explain_plan: ExplainPlanOut | None
    suggestions: list[SuggestionOut]
    recent_samples: list[SampleOut]
```

### QueryDetailV1

```python
class QueryDetailV1(BaseModel):
    api_version: Literal["1"] = "1"
    service: str
    query: QueryRowV1
    plan: PlanV1 | None
    recent_samples: tuple[SampleV1, ...]  # at most 20, newest first
```

### QueryListV1

```python
class QueryListV1(BaseModel):
    api_version: Literal["1"] = "1"
    service: str
    items: tuple[QueryRowV1, ...]
    next_cursor: str | None  # None on the last page
```

### QueryRow

```python
class QueryRow(BaseModel):
    id: str
    fingerprint: str
    first_seen: datetime
    last_seen: datetime
    call_count: int
    total_ms: float
    p50_ms: float | None
    p95_ms: float | None
    p99_ms: float | None
    max_ms: float
    suggestions: list[SuggestionOut]
```

### QueryRowV1

```python
class QueryRowV1(BaseModel):
    id: str
    scheme: Literal[1, 2]
    fingerprint: str  # canonical SQL
    kind: QueryKind  # "unknown" for rows a 0.2 release wrote
    first_seen: AwareDatetime
    last_seen: AwareDatetime
    call_count: int
    total_ms: float
    max_ms: float
    mean_ms: float
    p50_ms: float | None
    p95_ms: float | None
    p99_ms: float | None
    percentiles_window_s: Literal[60] = 60  # the rolling window of the process that last flushed
    has_plan: bool
    suggestions: tuple[SuggestionV1, ...]
```

### RelationFacts

```python
class RelationFacts(_Facts):
    schema_name: str
    name: str
    reltuples: float
    relpages: int
    columns: tuple[ColumnFacts, ...]
    indexes: tuple[ExistingIndex, ...]
```

### RequestStatementV1

```python
class RequestStatementV1(BaseModel):
    id: str
    scheme: Literal[1, 2]
    fingerprint: str
    kind: QueryKind
    calls: int
    total_ms: float
    max_ms: float
    first_seen: AwareDatetime
    last_seen: AwareDatetime
    n_plus_one: bool
    suggestions: tuple[SuggestionV1, ...]
```

### RequestTotalsV1

```python
class RequestTotalsV1(BaseModel):
    fingerprints: int
    calls: int
    total_ms: float
```

### RequestViewV1

```python
class RequestViewV1(BaseModel):
    api_version: Literal["1"] = "1"
    service: str
    request_id: str
    statements: tuple[RequestStatementV1, ...]  # by first_seen, then id; at most 500
    totals: RequestTotalsV1  # of the whole request, also when the list is cut
    truncated: bool
```

### Rule

```python
class Rule(Protocol)
```

- `name: str`
- `apply(ctx: RuleContext) -> Suggestion | None`

### RuleContext

```python
class RuleContext:
    fingerprint_id: str
    canonical_sql: str
    kind: StatementKind
    query: ParsedQuery | None
    plan: PlanNode | None  # None when traffic rules run, at flush time
    catalog: CatalogFacts  # empty when traffic rules run
    request_calls: int | None  # set only when traffic rules run
    settings: RuleSettings
```

Everything a rule may read about one statement.

### RuleFailure

```python
class RuleFailure:
    rule_name: str
    error: str  # the exception's class name only
```

### RuleResult

```python
class RuleResult:
    suggestions: tuple[Suggestion, ...]
    failures: tuple[RuleFailure, ...]
```

### RuleSettings

```python
class RuleSettings(BaseModel):
    seq_scan_min_table_rows: Annotated[int, Field(ge=1, le=10**12)] = 1_000
    seq_scan_max_selectivity: Annotated[float, Field(ge=0.000001, le=0.5)] = 0.05
    low_cardinality_fraction: Annotated[float, Field(ge=0.001, le=1.0)] = 0.1
    sort_min_cost: Annotated[float, Field(ge=0.0, le=1e12)] = 1_000.0
    select_star_min_columns: Annotated[int, Field(ge=1, le=1_600)] = 20
    n_plus_one_min_calls: Annotated[int, Field(ge=2, le=10_000)] = 10
```

The thresholds of the rules.

### SampleOut

```python
class SampleOut(BaseModel):
    duration_ms: float
    request_id: str | None
    sampled_at: datetime
```

### SampleV1

```python
class SampleV1(BaseModel):
    duration_ms: float
    request_id: str | None
    sampled_at: AwareDatetime
```

### StatementKind

```python
StatementKind = Literal["select", "insert", "update", "delete", "merge", "utility"]
```

### StatusV1

```python
class StatusV1(BaseModel):
    api_version: Literal["1"] = "1"
    library_version: str
    fingerprint_scheme: int
    service: str
    enabled: bool
    store: StoreStatusV1
    explain: ExplainStatusV1
    recorder: RecorderStatusV1
    request_ids: RequestIdsStatusV1
    rules: RulesStatusV1
    llm: LlmStatusV1
    thresholds: ThresholdsV1
```

The library's health. Counters run from process start.

### Suggestion

```python
class Suggestion(BaseModel):
    kind: SuggestionKind
    rule_name: Annotated[str, Field(pattern=RULE_NAME_PATTERN)]  # "llm_fallback" for the LLM
    source: SuggestionSource
    rationale: Annotated[str, Field(min_length=1, max_length=1_000)]
    confidence: Annotated[float, Field(ge=0.0, le=1.0)]
    index: IndexCandidate | None = None
```

One piece of advice from a rule or the LLM. An index suggestion holds a candidate, never SQL.

- `sql: str | None`: The DDL to run, or `None` for advice that is no index.

### SuggestionKind

```python
SuggestionKind = Literal["index", "rewrite", "denormalize", "partition"]
```

### SuggestionOut

```python
class SuggestionOut(BaseModel):
    kind: SuggestionKind
    source: SuggestionSource
    sql: str | None
    rationale: str
    applied_at: datetime | None
```

### SuggestionSource

```python
SuggestionSource = Literal["rules", "llm"]
```

### SuggestionV1

```python
class SuggestionV1(BaseModel):
    rule_name: str
    source: SuggestionSource
    origin: SuggestionOrigin
    kind: SuggestionKind
    sql: str | None
    rationale: str
    confidence: float
    verification: VerdictV1
    first_seen: AwareDatetime
    last_confirmed_at: AwareDatetime
```

### TableRef

```python
class TableRef(_Query):
    schema_name: str | None
    name: str
    alias: str | None
```

A table as the statement names it.

### Verdict

```python
class Verdict(BaseModel):
    status: VerificationStatus
    reason: VerificationReason | None = None  # set exactly when status is "unverified"
    est_cost_before: Cost | None = None
    est_cost_after: Cost | None = None
```

Whether the planner would use an index. The costs are planner estimates, not latency.

### VerdictV1

```python
class VerdictV1(BaseModel):
    status: VerificationStatus
    reason: VerificationReason | None
    est_cost_before: float | None
    est_cost_after: float | None
```

### VerificationReason

```python
VerificationReason = Literal[
    "extension_missing",
    "verification_disabled",
    "planner_did_not_use_index",
    "cost_reduction_below_margin",
    "baseline_cost_below_minimum",
    "low_selectivity",
    "no_statistics",
    "verification_failed",
    "verification_cap",
]
```

### VerificationStatus

```python
VerificationStatus = Literal["verified", "unverified", "not_applicable"]
```

### bundle_value

```python
def bundle_value(value: object) -> JsonValue
```

Encode a library object, or JSON, as JSON without a float.

Raises:

- `ValueError`: a NaN, an infinity or a naive datetime.
- `TypeError`: anything else that is neither JSON nor a model of this library.

### check_create_index

```python
def check_create_index(sql: str, candidate: IndexCandidate) -> None
```

Raise `DdlCheckError` unless `sql` only creates an index on the candidate's table.

### core_json_schema

```python
def core_json_schema() -> dict[str, JsonValue]
```

The JSON Schema of the bundle's objects: `docs/site/reference/core.schema.json`.

### default_rules

```python
def default_rules() -> tuple[Rule, ...]
```

New instances of the library's rules, in a fixed order.

### fingerprint

```python
def fingerprint(sql: str, *, dialect: Literal["postgres"] = "postgres") -> Fingerprint
```

Return the fingerprint of one driver-level statement.

Raises:

- `TypeError`: `sql` is not a `str`.
- `ValueError`: `sql` is empty or whitespace, or `dialect` is not `"postgres"`.

### fingerprint_v1

```python
def fingerprint_v1(fp: Fingerprint) -> FingerprintV1
```

### index_name

```python
def index_name(candidate: IndexCandidate) -> str
```

The deterministic name of a candidate's index: at most 63 ASCII characters.

### json_schema

```python
def json_schema() -> dict[str, JsonValue]
```

The JSON Schema of the v1 bodies, as `docs/site/reference/http-v1.schema.json` holds it.

### parse_plan

```python
def parse_plan(raw: object) -> PlanNode
```

Parse an `EXPLAIN (FORMAT JSON)` result: its list, its object, or the JSON text of either.

Raises:

- `PlanParseError`: for anything else, a plan over the limits, a missing field, or a cost or row estimate that is negative or not a number.

### quote_ident

```python
def quote_ident(name: str) -> str
```

Quote an identifier, always. Raises `ValueError` for a name Postgres cannot hold.

### render_create_index

```python
def render_create_index(candidate: IndexCandidate) -> str
```

The statement a user runs: safe to repeat, and it does not block writes.

### render_hypothetical_index

```python
def render_hypothetical_index(candidate: IndexCandidate) -> str
```

The statement for `hypopg_create_index`, in the form HypoPG documents.

### replay_json

```python
def replay_json(text: str) -> str
```

Run the rules on `{sql, plan, catalog_facts, request_calls}`, as a bundle records them.

Returns `{api, ok, error, fingerprint, rule_findings}`. When `ok` is false, `error` holds `message` and `source` and the other two are null.

### run_rules

```python
def run_rules(ctx: RuleContext, rules: Sequence[Rule] | None = None) -> RuleResult
```

Run `rules`, or `default_rules`, on one statement. Pure; never raises for a rule.

### scrub_expression

```python
def scrub_expression(text: str) -> str
```

Replace every literal value in a plan expression with `?`.

### scrub_plan

```python
def scrub_plan(plan: Mapping[str, Any]) -> dict[str, Any]
```

Return a copy of `plan` with every literal value replaced by `?`.

### versions_json

```python
def versions_json() -> str
```

The installed version of this package and of the two engines its results depend on.

## slowquery_detective.tagging

Which request a statement belongs to.

### REQUEST_ID_PATTERN

```python
REQUEST_ID_PATTERN: Final = r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$"
```

### RequestIdMiddleware

```python
class RequestIdMiddleware
```

Pure ASGI middleware: tag each HTTP request with its `X-Request-Id`.

Requests under `exclude_prefix` (the library's own routes) are never tagged: a caller measuring request R sends `X-Request-Id: R` on the measure call too, and whatever runs during that call must not be charged to R.

`trust` decides from the ASGI scope whether a request's id counts; `trust_all` lets every valid id count. With neither, the host trusts a request with `trust_current_request`.

- `RequestIdMiddleware(app: ASGIApp, exclude_prefix: str | None=None, *, trust: Callable[[Scope], bool] | None=None, trust_all: bool=False)`

### current_request_id

```python
def current_request_id() -> str | None
```

The request id of the request this code runs on behalf of, if any, trusted or not.

It is what the client sent. Before the host has verified the client, do not keep it for a later `request_scope`, which would trust it.

### request_scope

```python
class request_scope
```

Attribute the statements run inside the block to `request_id`.

For work that runs outside the request that caused it — a background job runner processing an upload later — so its queries are still charged to the upload's request id:

```python illustrative
with request_scope(upload.request_id):
    await process(upload)
```

Works as `with` and as `async with`. On exit, normal or by exception, the previous id is restored (nested scopes restore the outer id; inside a tagged request, the request's id). Tasks created inside the scope keep the id. `request_id` must pass the same rule as the `X-Request-Id` header: an id the middleware would ignore raises `ValueError`, a non-`str` raises `TypeError`.

The id is trusted, because the host chose it. An id that came from a client, as `current_request_id` returns it, belongs here only when the host trusted that request: otherwise anyone who can start a job can have rows written under an id of their choice.

- `request_scope(request_id: str)`

### trust_current_request

```python
def trust_current_request() -> bool
```

Let the current request's id be recorded, from here on.

Call it where the host has verified who is asking: a dependency, a middleware or a handler. Returns `False`, without effect, when no request with a valid `X-Request-Id` is running. Never raises.

## slowquery_detective.testing

Helpers for your own test suite.

### check_store_contract

```python
async def check_store_contract(factory: StoreFactory) -> None
```

Run every store rule against a fresh store from `factory`.

`factory` returns a new, empty store; this function starts and closes it.

Raises:

- `AssertionError`: the store breaks a rule. The message starts with the case id.

### drain

```python
async def drain(detective: Detective, *, explain: bool = True) -> None
```

Write what is pending and, with `explain`, finish every queued EXPLAIN job.

After it, a test finds the statements, plans and suggestions of all that ran before. Without it they arrive in the background.

Raises:

- `RuntimeError`: the library is disabled.

### request_statements

```python
async def request_statements(detective: Detective, request_id: str) -> RequestViewV1
```

What the request ran: the body of `GET {mount}/v1/requests/{request_id}`.

Raises:

- `RuntimeError`: the library is disabled.

## slowquery_detective.verify

Index checks in process, without a web app.

### verify_suggestions

```python
async def verify_suggestions(
    engine: AsyncEngine,
    *,
    sql: str,
    parameters: Sequence[object],
    suggestions: Sequence[Suggestion],
    catalog: CatalogFacts,
    origin: SuggestionOrigin,
    confirmed_at: datetime,
    settings: SlowquerySettings | None = None,
) -> tuple[SuggestionV1, ...]
```

Check rule findings in process, as the EXPLAIN worker does.

`sql` is a driver statement and `parameters` its positional values. The baseline is a fresh EXPLAIN on `engine`, never the plan the rules read.

Raises:

- `TypeError, ValueError`: an argument is invalid, or an index suggestion comes with a statement EXPLAIN may not see.
- `Exception`: the database cannot be reached or refuses the baseline EXPLAIN.

## slowquery_detective.errors

Exceptions.

### MissingExtraError

```python
class MissingExtraError(ImportError)
```

An optional extra is not installed. The message names the extra and the fix.

### StoreSchemaTooNewError

```python
class StoreSchemaTooNewError(RuntimeError)
```

The store's schema comes from a newer release. This one never writes to it.

- `StoreSchemaTooNewError(found: int, supported: int)`
