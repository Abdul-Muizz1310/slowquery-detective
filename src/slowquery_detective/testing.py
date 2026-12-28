"""Helpers for the tests of an application or a store (spec 08, section 15.7).

:func:`drain` and :func:`request_statements` let a test ask what a request ran.
:func:`check_store_contract` runs every rule a :class:`StoreWriter` must keep: a
broken one raises ``AssertionError``, and the message starts with the id of its
case. Nothing here needs a particular test runner.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Sequence
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import Final

from slowquery_detective.core.ddl import IndexCandidate, IndexKey
from slowquery_detective.core.rules.base import Suggestion
from slowquery_detective.core.schemas import RequestViewV1
from slowquery_detective.core.verdict import Finding, Verdict
from slowquery_detective.detective import Detective
from slowquery_detective.recorder import Batch, FingerprintDelta, RequestDelta, SlowSample
from slowquery_detective.runtime import Runtime
from slowquery_detective.store import ListOrder, ListQuery, StoreWriter

__all__ = ["check_store_contract", "drain", "request_statements"]

StoreFactory = Callable[[], Awaitable[StoreWriter]]


def _runtime_of(detective: Detective) -> Runtime:
    if detective._runtime is None:
        raise RuntimeError("the library is disabled: SLOWQUERY_ENABLED is false")
    return detective._runtime


async def drain(detective: Detective, *, explain: bool = True) -> None:
    """Write what is pending and, with ``explain``, finish every queued EXPLAIN job.

    After it, a test finds the statements, plans and suggestions of all that ran
    before. Without it they arrive in the background.

    Raises:
        RuntimeError: the library is disabled.
    """
    runtime = _runtime_of(detective)
    await runtime.flush()
    if explain:
        await runtime.worker.drain()


async def request_statements(detective: Detective, request_id: str) -> RequestViewV1:
    """What the request ran: the body of ``GET {mount}/v1/requests/{request_id}``.

    Raises:
        RuntimeError: the library is disabled.
    """
    return await _runtime_of(detective).request_view(request_id)


# ---------------------------------------------------------------------------
# The store contract
# ---------------------------------------------------------------------------

_A, _B, _C, _D, _E = (letter * 16 for letter in "abcde")
_ONE, _TWO = "contract-one", "contract-two"
_T0: Final = datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)
_SECOND: Final = timedelta(seconds=1)


def _fingerprint(
    *, total: float = 1.0, calls: int = 1, last: datetime = _T0, sql: str = "select ?"
) -> FingerprintDelta:
    return FingerprintDelta(
        canonical_sql=sql,
        kind="select",
        calls=calls,
        total_ms=total,
        max_ms=total,
        first_seen=_T0.timestamp(),
        last_seen=last.timestamp(),
    )


def _request(*, first: datetime = _T0, calls: int = 1, total: float = 1.0) -> RequestDelta:
    return RequestDelta(
        calls=calls,
        total_ms=total,
        max_ms=total,
        first_seen=first.timestamp(),
        last_seen=first.timestamp(),
    )


def _finding(rule: str, column: str | None = None, *, confidence: float = 0.9) -> Finding:
    index = (
        None
        if column is None
        else IndexCandidate(schema_name="s", table="t", keys=(IndexKey(column=column),))
    )
    return Finding(
        Suggestion(
            kind="rewrite" if index is None else "index",
            rule_name=rule,
            source="rules",
            rationale=f"because of {rule}",
            confidence=confidence,
            index=index,
        ),
        Verdict(status="not_applicable")
        if index is None
        else Verdict(status="verified", est_cost_before=100.5, est_cost_after=1.25),
    )


def _require(condition: bool, case: str, rule: str) -> None:
    if not condition:
        raise AssertionError(f"{case}: {rule}")


async def _names(store: StoreWriter, service: str, fingerprint_id: str) -> list[str]:
    detail = await store.get_query(service, fingerprint_id)
    return [] if detail is None else [s.rule_name for s in detail.query.suggestions]


async def _st_08(store: StoreWriter) -> None:
    first = replace(_fingerprint(total=2.0), p50_ms=1.0, p95_ms=2.0, p99_ms=3.0)
    await store.write_batch(_ONE, Batch(fingerprints={_A: replace(first, kind="insert")}))
    later = _fingerprint(total=5.0, calls=3, last=_T0 + 9 * _SECOND)
    await store.write_batch(_ONE, Batch(fingerprints={_A: later}))
    [row] = (await store.list_queries(_ONE, ListQuery())).items
    _require((row.scheme, row.kind) == (2, "insert"), "ST-08", "a row keeps its scheme and kind")
    _require(
        (row.call_count, row.total_ms, row.max_ms, row.mean_ms) == (4, 7.0, 5.0, 1.75),
        "ST-08",
        "batches add up",
    )
    _require(
        (row.first_seen, row.last_seen) == (_T0, _T0 + 9 * _SECOND),
        "ST-08",
        "first_seen and last_seen keep the extremes",
    )
    _require(
        (row.p50_ms, row.p95_ms, row.p99_ms) == (1.0, 2.0, 3.0),
        "ST-08",
        "a batch without percentiles keeps the stored ones",
    )
    _require(await store.get_query(_TWO, _A) is None, "ST-08", "a service reads its own rows only")


async def _st_09(store: StoreWriter) -> None:
    cutoff = _T0 + 100 * _SECOND
    times = {_A: cutoff - _SECOND, _B: cutoff, _C: cutoff + _SECOND}
    for service in (_ONE, _TWO):
        await store.write_batch(
            service,
            Batch(
                fingerprints={i: _fingerprint(last=at) for i, at in times.items()},
                requests={("r", i): _request(first=at) for i, at in times.items()},
                samples=tuple(SlowSample(i, 1.0, None, at.timestamp()) for i, at in times.items()),
            ),
        )
        for i, at in times.items():
            await store.upsert_plan(service, i, {"Plan": {}}, 1.0, at)
            await store.replace_plan_suggestions(service, i, [_finding("r")], at)
    # An old plan, sample and suggestion of a fingerprint that is still in use.
    await store.write_batch(_ONE, Batch(fingerprints={_D: _fingerprint(last=cutoff)}, samples=()))
    await store.upsert_plan(_ONE, _D, {"Plan": {}}, 1.0, times[_A])
    await store.replace_plan_suggestions(_ONE, _D, [_finding("r")], times[_A])
    await store.sweep(_ONE, cutoff)

    async def alive(service: str) -> list[str]:
        return sorted(row.id for row in (await store.list_queries(service, ListQuery())).items)

    _require(await alive(_ONE) == [_B, _C, _D], "ST-09", "a row at the cutoff stays, older ones go")
    _require(await alive(_TWO) == [_A, _B, _C], "ST-09", "another service is not swept")
    view = await store.request_view(_ONE, "r", limit=10)
    _require([s.id for s in view.statements] == [_B, _C], "ST-09", "request rows are swept")
    kept = await store.get_query(_ONE, _D)
    _require(
        kept is not None and kept.plan is None and kept.query.suggestions == (),
        "ST-09",
        "plans and suggestions are swept by their own age",
    )
    at_cutoff = await store.get_query(_ONE, _B)
    _require(
        at_cutoff is not None
        and at_cutoff.plan is not None
        and len(at_cutoff.recent_samples) == len(at_cutoff.query.suggestions) == 1,
        "ST-09",
        "a plan, a sample and a suggestion at the cutoff stay",
    )
    # A fingerprint can be older than its advice: a slow EXPLAIN ends after the last call.
    await store.write_batch(_ONE, Batch(fingerprints={_E: _fingerprint(last=times[_A])}))
    await store.upsert_plan(_ONE, _E, {"Plan": {}}, 1.0, cutoff)
    await store.replace_plan_suggestions(_ONE, _E, [_finding("r")], cutoff)
    await store.sweep(_ONE, cutoff)
    gone = await store.get_query(_ONE, _E)
    await store.write_batch(_ONE, Batch(fingerprints={_E: _fingerprint(last=cutoff)}))
    back = await store.get_query(_ONE, _E)
    _require(
        gone is None
        and back is not None
        and back.plan is not None
        and len(back.query.suggestions) == 1,
        "ST-09",
        "a swept fingerprint leaves newer advice in place",
    )


async def _st_10(store: StoreWriter) -> None:
    for service, cost in ((_ONE, 1.0), (_TWO, 2.0)):
        await store.write_batch(service, Batch(fingerprints={_A: _fingerprint()}))
        await store.upsert_plan(service, _A, {"Plan": {"of": service}}, cost, _T0)
        await store.replace_plan_suggestions(service, _A, [_finding(f"rule_{int(cost)}")], _T0)
    for service, cost in ((_ONE, 1.0), (_TWO, 2.0)):
        detail = await store.get_query(service, _A)
        _require(
            detail is not None
            and detail.plan is not None
            and (detail.plan.plan_json, detail.plan.est_total_cost)
            == ({"Plan": {"of": service}}, cost)
            and [s.rule_name for s in detail.query.suggestions] == [f"rule_{int(cost)}"],
            "ST-10",
            "two services keep separate plans and suggestions for one fingerprint id",
        )
    await store.upsert_plan(_ONE, _A, {"Plan": {"of": "older"}}, 9.0, _T0 - _SECOND)
    detail = await store.get_query(_ONE, _A)
    _require(
        detail is not None and detail.plan is not None and detail.plan.est_total_cost == 1.0,
        "ST-10",
        "an older plan never replaces a newer one",
    )


async def _st_11(store: StoreWriter) -> None:
    await store.write_batch(_ONE, Batch(fingerprints={_A: _fingerprint()}))
    await store.upsert_traffic_suggestions(_ONE, _A, [_finding("n_plus_one")], _T0)
    await store.replace_plan_suggestions(_ONE, _A, [_finding("x", "a"), _finding("y", "b")], _T0)
    later = _T0 + 5 * _SECOND
    await store.replace_plan_suggestions(_ONE, _A, [_finding("y", "b"), _finding("z", "c")], later)
    detail = await store.get_query(_ONE, _A)
    seen = {} if detail is None else {s.rule_name: s for s in detail.query.suggestions}
    _require(
        sorted(seen) == ["n_plus_one", "y", "z"], "ST-11", "a new set replaces the plan rows only"
    )
    _require(
        (seen["y"].first_seen, seen["y"].last_confirmed_at) == (_T0, later),
        "ST-11",
        "first_seen carries over for the same rule and SQL",
    )
    _require(seen["z"].first_seen == later, "ST-11", "a new suggestion starts now")
    _require(seen["n_plus_one"].last_confirmed_at == _T0, "ST-11", "traffic rows stay untouched")
    await store.replace_plan_suggestions(_ONE, _A, [], later)
    _require(
        await _names(store, _ONE, _A) == ["n_plus_one"],
        "ST-11",
        "an empty set clears the plan rows",
    )


async def _st_12(store: StoreWriter) -> None:
    await store.write_batch(_ONE, Batch(fingerprints={_A: _fingerprint()}))
    later = _T0 + 60 * _SECOND
    await store.upsert_traffic_suggestions(_ONE, _A, [_finding("n", confidence=0.7)], _T0)
    await store.upsert_traffic_suggestions(_ONE, _A, [_finding("n", confidence=0.8)], later)
    detail = await store.get_query(_ONE, _A)
    rows = () if detail is None else detail.query.suggestions
    _require(len(rows) == 1, "ST-12", "a repeated traffic suggestion is one row")
    _require(
        (rows[0].first_seen, rows[0].last_confirmed_at, rows[0].confidence, rows[0].origin)
        == (_T0, later, 0.8, "traffic"),
        "ST-12",
        "a repeat moves last_confirmed_at and keeps first_seen",
    )
    await store.upsert_traffic_suggestions(_ONE, _A, [_finding("n", confidence=0.6)], _T0)
    detail = await store.get_query(_ONE, _A)
    rows = () if detail is None else detail.query.suggestions
    _require(
        [(s.last_confirmed_at, s.confidence) for s in rows] == [(later, 0.6)],
        "ST-12",
        "last_confirmed_at never moves back",
    )
    # The same rule and SQL from a plan: the row stays the plan's.
    await store.replace_plan_suggestions(_ONE, _A, [_finding("p", "a")], _T0)
    unproven = Finding(
        _finding("p", "a", confidence=0.5).suggestion,
        Verdict(status="unverified", reason="extension_missing"),
    )
    await store.upsert_traffic_suggestions(_ONE, _A, [unproven], later)
    detail = await store.get_query(_ONE, _A)
    row = {} if detail is None else {s.rule_name: s for s in detail.query.suggestions}
    _require(
        (row["p"].origin, row["p"].verification.status) == ("plan", "verified")
        and (row["p"].last_confirmed_at, row["p"].confidence) == (later, 0.5),
        "ST-12",
        "a traffic finding updates a row's time, confidence and rationale only",
    )
    await store.replace_plan_suggestions(_ONE, _A, [], later)
    _require(await _names(store, _ONE, _A) == ["n"], "ST-12", "and a plan can still clear it")


async def _st_13(store: StoreWriter) -> None:
    await store.write_batch(_ONE, Batch(fingerprints={_A: _fingerprint()}))
    verified = _finding("index_rule", "a", confidence=0.85)
    refused = Finding(
        _finding("other_rule", "b").suggestion,
        Verdict(status="unverified", reason="extension_missing"),
    )
    await store.replace_plan_suggestions(_ONE, _A, [verified, refused, _finding("words")], _T0)
    detail = await store.get_query(_ONE, _A)
    [listed] = (await store.list_queries(_ONE, ListQuery())).items
    _require(
        detail is not None and detail.query.suggestions == listed.suggestions,
        "ST-13",
        "the list and the detail serve the same suggestions",
    )
    for finding, stored in zip(
        (verified, refused, _finding("words")), listed.suggestions, strict=True
    ):
        _require(
            (stored.rule_name, stored.source, stored.origin, stored.kind, stored.sql)
            == (
                finding.suggestion.rule_name,
                finding.suggestion.source,
                "plan",
                finding.suggestion.kind,
                finding.suggestion.sql,
            )
            and (stored.rationale, stored.confidence)
            == (finding.suggestion.rationale, finding.suggestion.confidence)
            and stored.verification.model_dump() == finding.verdict.model_dump()
            and stored.first_seen == stored.last_confirmed_at == _T0,
            "ST-13",
            "every field of a suggestion comes back as it was stored",
        )


async def _st_16(store: StoreWriter) -> None:
    _require(not await store.has_suggestions(_ONE, _A), "ST-16", "false before any suggestion")
    await store.replace_plan_suggestions(_ONE, _A, [_finding("r")], _T0)
    _require(
        await store.has_suggestions(_ONE, _A), "ST-16", "true after one, with no fingerprint yet"
    )
    _require(not await store.has_suggestions(_TWO, _A), "ST-16", "false for another service")


async def _pages(store: StoreWriter, query: ListQuery) -> list[str]:
    seen: list[str] = []
    for _ in range(50):
        page = await store.list_queries(_ONE, query)
        _require(len(page.items) <= query.limit, "ST-17", "a page holds at most its limit")
        seen.extend(row.id for row in page.items)
        if page.next_key is None:
            return seen
        query = replace(query, cursor=page.next_key)
    raise AssertionError("ST-17: the pages never end")


async def _st_17(store: StoreWriter) -> None:
    ids = [f"{k:016x}" for k in range(12)]
    rows = {
        i: replace(
            _fingerprint(total=float(k % 3), calls=1 + k % 2, last=_T0 + (k % 4) * _SECOND),
            kind="select" if k % 2 else "update",
        )
        for k, i in enumerate(ids)
    }
    await store.write_batch(_ONE, Batch(fingerprints=rows))
    for i in ids[:5]:
        await store.upsert_plan(_ONE, i, {"Plan": {}}, None, _T0)
    for i in ids[3:8]:
        await store.replace_plan_suggestions(_ONE, i, [_finding("r")], _T0)
    # Another service has all of it for every id: no filter may count that.
    await store.write_batch(_TWO, Batch(fingerprints=rows))
    for i in ids:
        await store.upsert_plan(_TWO, i, {"Plan": {}}, None, _T0)
        await store.replace_plan_suggestions(_TWO, i, [_finding("r")], _T0)
    keys: dict[ListOrder, Callable[[FingerprintDelta], float]] = {
        "total_ms": lambda d: d.total_ms,
        "calls": lambda d: d.calls,
        "max_ms": lambda d: d.max_ms,
        "last_seen": lambda d: d.last_seen,
    }
    filters: Sequence[tuple[ListQuery, set[str]]] = (
        (ListQuery(), set(ids)),
        (ListQuery(since=_T0 + 2 * _SECOND), {i for k, i in enumerate(ids) if k % 4 >= 2}),
        (ListQuery(min_max_ms=1.0), {i for k, i in enumerate(ids) if k % 3 >= 1}),
        (ListQuery(has_plan=True), set(ids[:5])),
        (ListQuery(has_plan=False), set(ids[5:])),
        (ListQuery(has_suggestion=True), set(ids[3:8])),
        (ListQuery(has_suggestion=False), set(ids[:3] + ids[8:])),
        (ListQuery(kind="update"), set(ids[::2])),
        (ListQuery(kind="unknown"), set()),
        (ListQuery(has_plan=True, has_suggestion=True, kind="select"), {ids[3]}),
    )
    for order, key in keys.items():
        for query, expected in filters:
            wanted = sorted(expected, key=lambda i, key=key: (-key(rows[i]), i))  # type: ignore[misc]
            for limit in (1, 5, 50):
                _require(
                    await _pages(store, replace(query, order=order, limit=limit)) == wanted,
                    "ST-17",
                    f"pages by {order} show each matching row once, ties by id",
                )


async def _st_18(store: StoreWriter) -> None:
    firsts = {_C: _T0, _B: _T0 + _SECOND, _A: _T0 + _SECOND, _D: _T0 + 3 * _SECOND}
    await store.write_batch(
        _ONE,
        Batch(
            fingerprints={i: _fingerprint(sql=f"select {i[0]}") for i in firsts},
            requests={
                **{("r", i): _request(first=at, calls=2, total=3.0) for i, at in firsts.items()},
                ("other", _A): _request(),
            },
        ),
    )
    view = await store.request_view(_ONE, "r", limit=10)
    _require(
        [s.id for s in view.statements] == [_C, _A, _B, _D],
        "ST-18",
        "statements come by first_seen, then id",
    )
    first = view.statements[0]
    _require(
        (first.fingerprint, first.scheme, first.kind, first.calls, first.total_ms)
        == ("select c", 2, "select", 2, 3.0),
        "ST-18",
        "a statement carries its fingerprint and the request's own numbers",
    )
    totals = (view.totals.fingerprints, view.totals.calls, view.totals.total_ms)
    _require(totals == (4, 8, 12.0) and not view.truncated, "ST-18", "the totals add up")
    cut = await store.request_view(_ONE, "r", limit=3)
    _require(
        [s.id for s in cut.statements] == [_C, _A, _B] and cut.truncated,
        "ST-18",
        "the limit cuts the list and says so",
    )
    _require(cut.totals == view.totals, "ST-18", "the totals count what the limit cut")
    empty = await store.request_view(_TWO, "r", limit=10)
    _require(
        empty.statements == () and empty.totals.calls == 0 and not empty.truncated,
        "ST-18",
        "an unknown request is empty",
    )


_CASES: Final = (_st_08, _st_09, _st_10, _st_11, _st_12, _st_13, _st_16, _st_17, _st_18)


async def check_store_contract(factory: StoreFactory) -> None:
    """Run every store rule against a fresh store from ``factory``.

    ``factory`` returns a new, empty store; this function starts and closes it.

    Raises:
        AssertionError: the store breaks a rule. The message starts with the case id.
    """
    for case in _CASES:
        store = await factory()
        await store.start()
        try:
            await case(store)
        finally:
            await store.close()
