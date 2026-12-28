"""Store interface and the in-memory implementation (spec 08, section 12).

``StoreWriter`` is the extension point: a custom store implements every method
below and passes ``slowquery_detective.testing.check_store_contract``.
``InMemoryStoreWriter`` keeps everything in the process: the default, for local
use and tests. ``PostgresStoreWriter`` (``pg_store``) keeps it in Postgres.

Internal: not part of the public API.
"""

from __future__ import annotations

import abc
from collections import OrderedDict, deque
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import ClassVar, Final, Literal

from pydantic import JsonValue

from slowquery_detective.core.schemas import (
    PlanV1,
    QueryKind,
    QueryRowV1,
    RequestStatementV1,
    RequestTotalsV1,
    SampleV1,
    SuggestionV1,
    suggestion_v1,
)
from slowquery_detective.core.verdict import Finding
from slowquery_detective.recorder import Batch, FingerprintDelta, RequestDelta

__all__: list[str] = []

RECENT_SAMPLES: Final = 20

ListOrder = Literal["total_ms", "calls", "max_ms", "last_seen"]


def to_datetime(epoch_seconds: float) -> datetime:
    return datetime.fromtimestamp(epoch_seconds, UTC)


@dataclass(frozen=True, slots=True)
class PageKey:
    """Where a page ends: the last row's sort value and id."""

    value: float | datetime
    id: str


@dataclass(frozen=True, slots=True)
class ListQuery:
    """What to list: the chosen order descending, then ``id`` ascending."""

    order: ListOrder = "total_ms"
    since: datetime | None = None  # last_seen at or after it
    min_max_ms: float | None = None
    has_suggestion: bool | None = None
    has_plan: bool | None = None
    kind: QueryKind | None = None
    limit: int = 50
    cursor: PageKey | None = None


@dataclass(frozen=True, slots=True)
class QueryPage:
    items: tuple[QueryRowV1, ...]
    next_key: PageKey | None  # None on the last page


@dataclass(frozen=True, slots=True)
class RequestViewData:
    """What one request ran. A store leaves ``n_plus_one`` false: its threshold is a setting."""

    statements: tuple[RequestStatementV1, ...]  # by first_seen, then id
    totals: RequestTotalsV1  # of the whole request, also when the list is cut
    truncated: bool


@dataclass(frozen=True, slots=True)
class QueryDetailData:
    query: QueryRowV1
    plan: PlanV1 | None
    recent_samples: tuple[SampleV1, ...]  # newest first


def order_value(row: QueryRowV1, order: ListOrder) -> float | datetime:
    """The value ``row`` sorts by."""
    if order == "calls":
        return row.call_count
    if order == "last_seen":
        return row.last_seen
    return row.max_ms if order == "max_ms" else row.total_ms


def page_of(rows: Sequence[QueryRowV1], query: ListQuery) -> QueryPage:
    """Cut ``rows``, read with one row more than the limit, to a page."""
    items = tuple(rows[: query.limit])
    more = len(rows) > query.limit
    last = PageKey(order_value(items[-1], query.order), items[-1].id) if more else None
    return QueryPage(items, last)


class StoreWriter(abc.ABC):
    """Where slowquery-detective keeps what it observes. Subclass all abstract methods."""

    store_kind: ClassVar[Literal["memory", "postgres", "custom"]] = "custom"

    @abc.abstractmethod
    async def start(self) -> None:
        """Migrate or prepare the store. Idempotent; may raise."""

    @abc.abstractmethod
    async def close(self) -> None:
        """Release resources. Idempotent."""

    @abc.abstractmethod
    async def schema_version(self) -> int | None:
        """The version of the stored schema; ``None`` for a store without one."""

    @abc.abstractmethod
    async def write_batch(self, service: str, batch: Batch) -> None:
        """Add one flush's aggregates. Additive: counts and totals accumulate."""

    @abc.abstractmethod
    async def upsert_plan(
        self,
        service: str,
        fingerprint_id: str,
        plan_json: dict[str, JsonValue],
        est_total_cost: float | None,
        captured_at: datetime,
    ) -> None:
        """Keep the (already scrubbed) plan, unless a newer one is stored."""

    @abc.abstractmethod
    async def replace_plan_suggestions(
        self,
        service: str,
        fingerprint_id: str,
        findings: Sequence[Finding],
        confirmed_at: datetime,
    ) -> None:
        """Replace what the last plan suggested, in one step.

        ``first_seen`` carries over for the same rule and SQL. Suggestions from
        traffic stay.
        """

    @abc.abstractmethod
    async def upsert_traffic_suggestions(
        self,
        service: str,
        fingerprint_id: str,
        findings: Sequence[Finding],
        confirmed_at: datetime,
    ) -> None:
        """Add what the traffic suggests, or confirm it again."""

    @abc.abstractmethod
    async def has_suggestions(self, service: str, fingerprint_id: str) -> bool:
        """True when any suggestion is stored for the fingerprint."""

    @abc.abstractmethod
    async def sweep(self, service: str, cutoff: datetime) -> None:
        """Delete the service's rows older than ``cutoff``, each table by its own age."""

    @abc.abstractmethod
    async def list_queries(self, service: str, query: ListQuery) -> QueryPage:
        """One page of the service's fingerprints."""

    @abc.abstractmethod
    async def request_view(self, service: str, request_id: str, *, limit: int) -> RequestViewData:
        """The statements one request ran, with that request's numbers."""

    @abc.abstractmethod
    async def get_query(self, service: str, fingerprint_id: str) -> QueryDetailData | None:
        """One fingerprint with its plan and recent samples, or ``None``."""


# ---------------------------------------------------------------------------
# In-memory implementation
# ---------------------------------------------------------------------------


@dataclass
class _Traffic:
    """Mutable call statistics (a fingerprint, or one request's use of one)."""

    first_seen: datetime
    last_seen: datetime
    calls: int
    total_ms: float
    max_ms: float

    def add(self, delta: FingerprintDelta | RequestDelta) -> None:
        self.first_seen = min(self.first_seen, to_datetime(delta.first_seen))
        self.last_seen = max(self.last_seen, to_datetime(delta.last_seen))
        self.calls += delta.calls
        self.total_ms += delta.total_ms
        self.max_ms = max(self.max_ms, delta.max_ms)

    @classmethod
    def of(cls, delta: FingerprintDelta | RequestDelta) -> _Traffic:
        return cls(
            first_seen=to_datetime(delta.first_seen),
            last_seen=to_datetime(delta.last_seen),
            calls=delta.calls,
            total_ms=delta.total_ms,
            max_ms=delta.max_ms,
        )


SuggestionKey = tuple[str, str]  # (rule_name, sql)


@dataclass
class _Fingerprint:
    canonical_sql: str
    kind: QueryKind
    traffic: _Traffic
    percentiles: tuple[float | None, float | None, float | None]


@dataclass
class _Advice:
    """The plan and the suggestions of one fingerprint. They may arrive before its first flush."""

    plan: PlanV1 | None = None
    suggestions: dict[SuggestionKey, SuggestionV1] = field(default_factory=dict)


def _key(suggestion: SuggestionV1) -> SuggestionKey:
    return suggestion.rule_name, suggestion.sql or ""


FingerprintKey = tuple[str, str]
"""``(service, fingerprint_id)``."""


class InMemoryStoreWriter(StoreWriter):
    """Process-local store: bounded, swept, never shared between processes."""

    store_kind = "memory"

    def __init__(
        self,
        *,
        max_fingerprints: int = 10_000,
        max_samples_per_fingerprint: int = 100,
        max_request_rows: int = 50_000,
    ) -> None:
        if min(max_fingerprints, max_samples_per_fingerprint, max_request_rows) <= 0:
            raise ValueError("bounds must be > 0")
        self._max_fingerprints = max_fingerprints
        self._max_samples = max_samples_per_fingerprint
        self._max_request_rows = max_request_rows
        self._fps: OrderedDict[FingerprintKey, _Fingerprint] = OrderedDict()  # by last write
        self._reqs: OrderedDict[tuple[str, str, str], _Traffic] = OrderedDict()
        self._requests_of: dict[FingerprintKey, set[str]] = {}  # the request ids in _reqs
        self._samples: dict[FingerprintKey, deque[SampleV1]] = {}
        self._advice: OrderedDict[FingerprintKey, _Advice] = OrderedDict()

    async def start(self) -> None:
        return None

    async def close(self) -> None:
        return None

    async def schema_version(self) -> int | None:
        return None

    # -- writes ----------------------------------------------------------------

    async def write_batch(self, service: str, batch: Batch) -> None:
        for fid, delta in batch.fingerprints.items():
            new = (delta.p50_ms, delta.p95_ms, delta.p99_ms)
            key = (service, fid)
            fp = self._fps.get(key)
            if fp is None:
                self._fps[key] = _Fingerprint(
                    delta.canonical_sql, delta.kind, _Traffic.of(delta), new
                )
                if len(self._fps) > self._max_fingerprints:
                    self._evict_fingerprint()
                continue
            self._fps.move_to_end(key)
            fp.traffic.add(delta)
            if delta.p50_ms is not None:
                fp.percentiles = new
        for (rid, fid), rdelta in batch.requests.items():
            if (service, fid) not in self._fps:
                continue  # its fingerprint was just evicted
            request = (service, rid, fid)
            row = self._reqs.get(request)
            if row is None:
                self._reqs[request] = _Traffic.of(rdelta)
                self._requests_of.setdefault((service, fid), set()).add(rid)
                if len(self._reqs) > self._max_request_rows:
                    self._drop_request(next(iter(self._reqs)))
            else:
                row.add(rdelta)
                self._reqs.move_to_end(request)
        for sample in batch.samples:
            key = (service, sample.fingerprint_id)
            if key not in self._fps:
                continue
            bucket = self._samples.setdefault(key, deque(maxlen=self._max_samples))
            bucket.append(
                SampleV1(
                    duration_ms=sample.duration_ms,
                    request_id=sample.request_id,
                    sampled_at=to_datetime(sample.sampled_at),
                )
            )

    def _drop_request(self, request: tuple[str, str, str]) -> None:
        service, rid, fid = request
        del self._reqs[request]
        requests = self._requests_of[(service, fid)]
        requests.remove(rid)
        if not requests:
            del self._requests_of[(service, fid)]

    def _evict_fingerprint(self) -> None:
        """Drop the fingerprint written longest ago, and everything that hangs off it."""
        key, _ = self._fps.popitem(last=False)
        self._samples.pop(key, None)
        self._advice.pop(key, None)
        service, fid = key
        for rid in self._requests_of.pop(key, ()):
            del self._reqs[(service, rid, fid)]

    def _advice_for(self, service: str, fingerprint_id: str) -> _Advice:
        """The fingerprint's advice, bounded too: a plan can outlive its fingerprint here."""
        key = (service, fingerprint_id)
        advice = self._advice.setdefault(key, _Advice())
        self._advice.move_to_end(key)
        if len(self._advice) > self._max_fingerprints:
            self._advice.popitem(last=False)
        return advice

    async def upsert_plan(
        self,
        service: str,
        fingerprint_id: str,
        plan_json: dict[str, JsonValue],
        est_total_cost: float | None,
        captured_at: datetime,
    ) -> None:
        advice = self._advice_for(service, fingerprint_id)
        if advice.plan is None or advice.plan.captured_at <= captured_at:
            advice.plan = PlanV1(
                plan_json=plan_json, est_total_cost=est_total_cost, captured_at=captured_at
            )

    async def replace_plan_suggestions(
        self,
        service: str,
        fingerprint_id: str,
        findings: Sequence[Finding],
        confirmed_at: datetime,
    ) -> None:
        advice = self._advice_for(service, fingerprint_id)
        old = advice.suggestions
        advice.suggestions = {k: s for k, s in old.items() if s.origin == "traffic"}
        for finding in findings:
            new = suggestion_v1(
                finding, origin="plan", first_seen=confirmed_at, last_confirmed_at=confirmed_at
            )
            before = old.get(_key(new))
            if before is not None:
                new = new.model_copy(update={"first_seen": before.first_seen})
            advice.suggestions.setdefault(_key(new), new)

    async def upsert_traffic_suggestions(
        self,
        service: str,
        fingerprint_id: str,
        findings: Sequence[Finding],
        confirmed_at: datetime,
    ) -> None:
        suggestions = self._advice_for(service, fingerprint_id).suggestions
        for finding in findings:
            new = suggestion_v1(
                finding, origin="traffic", first_seen=confirmed_at, last_confirmed_at=confirmed_at
            )
            before = suggestions.get(_key(new))
            if before is not None:
                new = before.model_copy(
                    update={
                        "last_confirmed_at": max(before.last_confirmed_at, confirmed_at),
                        "confidence": new.confidence,
                        "rationale": new.rationale,
                    }
                )
            suggestions[_key(new)] = new

    async def has_suggestions(self, service: str, fingerprint_id: str) -> bool:
        advice = self._advice.get((service, fingerprint_id))
        return advice is not None and bool(advice.suggestions)

    async def sweep(self, service: str, cutoff: datetime) -> None:
        for request in [
            k for k, row in self._reqs.items() if k[0] == service and row.last_seen < cutoff
        ]:
            self._drop_request(request)
        for key, bucket in self._samples.items():
            if key[0] == service:
                while bucket and bucket[0].sampled_at < cutoff:  # they came in time order
                    bucket.popleft()
        for key, advice in self._advice.items():
            if key[0] == service:
                advice.suggestions = {
                    k: s for k, s in advice.suggestions.items() if s.last_confirmed_at >= cutoff
                }
                if advice.plan is not None and advice.plan.captured_at < cutoff:
                    advice.plan = None
        for key in [
            k for k, fp in self._fps.items() if k[0] == service and fp.traffic.last_seen < cutoff
        ]:
            del self._fps[key]
        for key in [k for k, bucket in self._samples.items() if not bucket]:
            del self._samples[key]
        for key in [k for k, a in self._advice.items() if a.plan is None and not a.suggestions]:
            del self._advice[key]

    # -- reads -----------------------------------------------------------------

    def _suggestions_of(self, key: tuple[str, str]) -> tuple[SuggestionV1, ...]:
        advice = self._advice.get(key)
        return () if advice is None else tuple(advice.suggestions.values())

    def _row(self, key: tuple[str, str]) -> QueryRowV1:
        fp, advice = self._fps[key], self._advice.get(key)
        traffic = fp.traffic
        p50, p95, p99 = fp.percentiles
        return QueryRowV1(
            id=key[1],
            scheme=2,
            fingerprint=fp.canonical_sql,
            kind=fp.kind,
            first_seen=traffic.first_seen,
            last_seen=traffic.last_seen,
            call_count=traffic.calls,
            total_ms=traffic.total_ms,
            max_ms=traffic.max_ms,
            mean_ms=traffic.total_ms / traffic.calls,
            p50_ms=p50,
            p95_ms=p95,
            p99_ms=p99,
            has_plan=advice is not None and advice.plan is not None,
            suggestions=self._suggestions_of(key),
        )

    @staticmethod
    def _matches(row: QueryRowV1, query: ListQuery) -> bool:
        return (
            (query.since is None or row.last_seen >= query.since)
            and (query.min_max_ms is None or row.max_ms >= query.min_max_ms)
            and (query.has_suggestion is None or bool(row.suggestions) == query.has_suggestion)
            and (query.has_plan is None or row.has_plan == query.has_plan)
            and (query.kind is None or row.kind == query.kind)
        )

    async def list_queries(self, service: str, query: ListQuery) -> QueryPage:
        rows: Iterable[QueryRowV1] = (self._row(key) for key in self._fps if key[0] == service)
        value: Callable[[QueryRowV1], float | datetime] = lambda row: order_value(row, query.order)  # noqa: E731
        kept = sorted((r for r in rows if self._matches(r, query)), key=lambda r: r.id)
        kept.sort(key=value, reverse=True)  # stable: ties stay in id order
        cursor = query.cursor
        if cursor is not None:
            kept = [
                r
                for r in kept
                if value(r) < cursor.value or (value(r) == cursor.value and r.id > cursor.id)  # type: ignore[operator]
            ]
        return page_of(kept[: query.limit + 1], query)

    async def request_view(self, service: str, request_id: str, *, limit: int) -> RequestViewData:
        rows = [
            (fid, traffic)
            for (svc, rid, fid), traffic in self._reqs.items()
            if svc == service and rid == request_id and (service, fid) in self._fps
        ]
        rows.sort(key=lambda row: (row[1].first_seen, row[0]))
        statements = []
        for fid, traffic in rows[:limit]:
            fp = self._fps[(service, fid)]
            statements.append(
                RequestStatementV1(
                    id=fid,
                    scheme=2,
                    fingerprint=fp.canonical_sql,
                    kind=fp.kind,
                    calls=traffic.calls,
                    total_ms=traffic.total_ms,
                    max_ms=traffic.max_ms,
                    first_seen=traffic.first_seen,
                    last_seen=traffic.last_seen,
                    n_plus_one=False,
                    suggestions=self._suggestions_of((service, fid)),
                )
            )
        return RequestViewData(
            statements=tuple(statements),
            totals=RequestTotalsV1(
                fingerprints=len(rows),
                calls=sum(t.calls for _, t in rows),
                total_ms=sum(t.total_ms for _, t in rows),
            ),
            truncated=len(rows) > limit,
        )

    async def get_query(self, service: str, fingerprint_id: str) -> QueryDetailData | None:
        key = (service, fingerprint_id)
        if key not in self._fps:
            return None
        advice = self._advice.get(key)
        # Newest first; among equal timestamps, the later-inserted first.
        samples = list(reversed(self._samples.get(key, ())))
        samples.sort(key=lambda s: s.sampled_at, reverse=True)
        return QueryDetailData(
            query=self._row(key),
            plan=None if advice is None else advice.plan,
            recent_samples=tuple(samples[:RECENT_SAMPLES]),
        )
