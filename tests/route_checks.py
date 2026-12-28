"""What the v1 routes must do on any store: run on the in-memory store and on Postgres.

Every v1 body goes through :func:`v1`, which parses it with the response model (API-19).
"""

from __future__ import annotations

import base64
import json
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
from fastapi import FastAPI, Request
from pydantic import BaseModel
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from slowquery_detective import Detective, install
from slowquery_detective.core.schemas import (
    QueryDetail,
    QueryDetailV1,
    QueryListV1,
    QueryRow,
    RequestViewV1,
)
from slowquery_detective.core.verdict import Finding, Verdict
from slowquery_detective.recorder import Batch, SlowSample
from slowquery_detective.testing import _finding, _fingerprint, _request

T0 = datetime(2026, 1, 2, 3, 4, 5, 123456, tzinfo=UTC)
SECOND = timedelta(seconds=1)
IDS = [f"{k:016x}" for k in range(7)]
MOUNT = "/_slowquery"


async def allow(_: Request) -> bool:
    return True


def host(engine: AsyncEngine, **options: Any) -> tuple[FastAPI, Detective]:
    """An app with ``/three``, which runs three statements."""
    app = FastAPI()

    @app.get("/three")
    async def three() -> None:
        async with engine.connect() as conn:
            for name in ("a", "b", "c"):
                await conn.execute(text(f"SELECT 1 AS {name}"))

    options = {"authorize": allow, "trust_request": lambda request: True} | options
    return app, install(app, engine, service="one", **options)


@asynccontextmanager
async def client(app: FastAPI) -> AsyncIterator[httpx.AsyncClient]:
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://t") as made:
            yield made


async def v1[M: BaseModel](c: httpx.AsyncClient, model: type[M], path: str, **params: Any) -> M:
    response = await c.get(f"{MOUNT}/v1{path}", params=params)
    assert response.status_code == 200, response.text
    return model.model_validate_json(response.content)


async def fill(detective: Detective) -> None:
    """Seven fingerprints with ties, plans, three kinds of advice and a request."""
    store = detective.store
    assert store is not None
    rows = {
        fid: replace(
            _fingerprint(total=0.1 + k % 3, calls=1 + k % 2, last=T0 + (k % 4) * SECOND),
            kind="select" if k % 2 else "update",
        )
        for k, fid in enumerate(IDS)
    }
    requests = {("R", fid): _request(first=T0 + k * SECOND) for k, fid in enumerate(IDS[:3])}
    requests[("R", IDS[1])] = _request(first=T0, calls=12, total=3.0)  # a select, so an N+1
    requests[("R", IDS[2])] = _request(first=T0, calls=12, total=5.0)  # an update
    samples = tuple(SlowSample(IDS[0], 100.0 + k, "R", T0.timestamp() + k) for k in range(25))
    await store.write_batch("one", Batch(fingerprints=rows, requests=requests, samples=samples))
    await store.write_batch("other", Batch(fingerprints=rows))
    await store.upsert_plan("one", IDS[0], {"Plan": {"Node Type": "Seq Scan"}}, 12.5, T0)
    refused = Finding(
        _finding("doubtful", "b").suggestion,
        Verdict(status="unverified", reason="low_selectivity", est_cost_before=9.0),
    )
    await store.replace_plan_suggestions(
        "one", IDS[0], [_finding("sure", "a"), refused, _finding("words")], T0
    )
    await store.replace_plan_suggestions("one", IDS[4], [refused], T0)


async def listed(c: httpx.AsyncClient, **params: Any) -> list[str]:
    """Every page of a listing, two rows at a time."""
    seen: list[str] = []
    cursor: str | None = None
    for _ in range(20):
        extra = {} if cursor is None else {"cursor": cursor}
        page = await v1(c, QueryListV1, "/queries", limit=2, **params, **extra)
        assert (page.api_version, page.service) == ("1", "one")
        assert len(page.items) <= 2
        seen += [row.id for row in page.items]
        cursor = page.next_cursor
        if cursor is None:
            return seen
        assert len(cursor) <= 512 and "=" not in cursor
    raise AssertionError("the pages never end")


def by(key: Any) -> list[str]:
    return [IDS[k] for k in sorted(range(len(IDS)), key=lambda k: (-key(k), k))]


async def check_the_list(c: httpx.AsyncClient) -> None:
    """API-13."""
    assert await listed(c) == by(lambda k: k % 3)
    for order, key in (
        ("total_ms", lambda k: k % 3),
        ("max_ms", lambda k: k % 3),
        ("calls", lambda k: k % 2),
        ("last_seen", lambda k: k % 4),
    ):
        assert await listed(c, order=order) == by(key), order
    for params, expected in (
        ({"since": (T0 + 2 * SECOND).isoformat()}, {2, 3, 6}),
        ({"min_max_ms": 1.1}, {1, 2, 4, 5}),
        ({"has_suggestion": True}, {0, 4}),
        ({"has_suggestion": "false"}, {1, 2, 3, 5, 6}),
        ({"has_plan": True}, {0}),
        ({"has_plan": False}, {1, 2, 3, 4, 5, 6}),
        ({"kind": "update"}, {0, 2, 4, 6}),
        ({"kind": "unknown"}, set()),
        ({"kind": "update", "has_plan": True, "order": "calls"}, {0}),
    ):
        assert set(await listed(c, **params)) == {IDS[k] for k in expected}, params

    page = await v1(c, QueryListV1, "/queries", limit=3, order="last_seen", min_max_ms=0.1)
    cursor = page.next_cursor
    assert cursor is not None
    decoded = json.loads(base64.urlsafe_b64decode(cursor + "=" * (-len(cursor) % 4)))
    assert set(decoded) == {"v", "o", "k", "i", "f"}
    assert (decoded["v"], decoded["o"], decoded["i"]) == (1, "last_seen", page.items[-1].id)
    assert datetime.fromisoformat(decoded["k"]) == page.items[-1].last_seen
    assert len(decoded["f"]) == 16

    def altered(**changes: Any) -> str:
        kept = {k: v for k, v in (decoded | changes).items() if v is not ...}
        raw = json.dumps(kept, separators=(",", ":"))
        return base64.urlsafe_b64encode(raw.encode()).decode().rstrip("=")

    same = {"order": "last_seen", "min_max_ms": 0.1}
    ok = await c.get(f"{MOUNT}/v1/queries", params=same | {"cursor": altered()})
    assert ok.status_code == 200
    bad = [
        (same, cursor[:-3]),
        (same, "%%%"),
        (same, "é"),
        (same, altered(v=2)),
        (same, altered(v=True)),
        (same, altered(o="calls")),
        (same, altered(k=5)),
        (same, altered(k="yesterday")),
        (same, altered(k="2026-01-02T03:04:05")),  # no offset
        (same, altered(k="0001-01-01T00:00:00+14:00")),  # before the first UTC time there is
        (same, altered(k="9999-12-31T23:59:59-14:00")),
        (same, altered(i="../x")),
        (same, altered(i=5)),
        (same, altered(f="0" * 16)),
        (same, altered(f=...)),
        (same, altered(extra=1)),
        (same, base64.urlsafe_b64encode(b"[1]").decode()),
        ({"order": "last_seen"}, cursor),  # another filter
        ({"order": "calls", "min_max_ms": 0.1}, cursor),  # another order
    ]
    for order, keys in (
        ("calls", (1.5, 1e19, 2**63, -(2**63) - 1, -1e300, "5", True, None)),
        ("total_ms", (10**309, "5", True, None)),
    ):
        end = (await v1(c, QueryListV1, "/queries", limit=3, order=order)).next_cursor
        assert end is not None
        decoded = json.loads(base64.urlsafe_b64decode(end + "=" * (-len(end) % 4)))
        assert (
            await c.get(f"{MOUNT}/v1/queries", params={"order": order, "cursor": end})
        ).is_success
        bad += [({"order": order}, altered(k=key)) for key in keys]
    for params, value in bad:
        answer = await c.get(f"{MOUNT}/v1/queries", params=params | {"cursor": value})
        assert (answer.status_code, answer.json()) == (422, {"detail": "invalid cursor"}), value
    for params in (
        {"limit": 0},
        {"limit": 501},
        {"order": "id"},
        {"kind": "SELECT"},
        {"min_max_ms": -1},
        {"min_max_ms": "nan"},
        {"since": "2026-01-02T03:04:05"},
        {"since": "0001-01-01T00:00:00+14:00"},
        {"since": "9999-12-31T23:59:59-14:00"},
        {"cursor": "a" * 513},
    ):
        answer = await c.get(f"{MOUNT}/v1/queries", params=params)
        assert answer.status_code == 422 and isinstance(answer.json()["detail"], list), params


async def check_the_detail(c: httpx.AsyncClient) -> None:
    """API-14 and ST-13: every stored field through the route."""
    detail = await v1(c, QueryDetailV1, f"/queries/{IDS[0]}")
    assert (detail.api_version, detail.service, detail.query.id) == ("1", "one", IDS[0])
    assert detail.plan is not None
    assert (detail.plan.plan_json, detail.plan.est_total_cost, detail.plan.captured_at) == (
        {"Plan": {"Node Type": "Seq Scan"}},
        12.5,
        T0,
    )
    assert [s.duration_ms for s in detail.recent_samples] == [124.0 - k for k in range(20)]
    sure, doubtful, words = detail.query.suggestions
    assert sure.model_dump(mode="json") == {
        "rule_name": "sure",
        "source": "rules",
        "origin": "plan",
        "kind": "index",
        "sql": sure.sql,
        "rationale": "because of sure",
        "confidence": 0.9,
        "verification": {
            "status": "verified",
            "reason": None,
            "est_cost_before": 100.5,
            "est_cost_after": 1.25,
        },
        "first_seen": "2026-01-02T03:04:05.123456Z",
        "last_confirmed_at": "2026-01-02T03:04:05.123456Z",
    }
    assert sure.sql is not None and sure.sql.startswith("CREATE INDEX CONCURRENTLY")
    assert (doubtful.verification.status, doubtful.verification.reason) == (
        "unverified",
        "low_selectivity",
    )
    assert (words.sql, words.verification.status) == (None, "not_applicable")
    for unknown in ("f" * 16, IDS[0].upper() + "A", "ABCDEF0123456789", "..%2Fx", "x"):
        answer = await c.get(f"{MOUNT}/v1/queries/{unknown}")
        assert answer.status_code == 404, unknown  # with a slash it is no path of ours at all
        assert answer.json()["detail"].lower() == "not found"


async def check_the_request(c: httpx.AsyncClient) -> None:
    """API-15."""
    view = await v1(c, RequestViewV1, "/requests/R")
    assert (view.api_version, view.service, view.request_id) == ("1", "one", "R")
    assert [(s.id, s.calls, s.n_plus_one) for s in view.statements] == [
        (IDS[0], 1, False),
        (IDS[1], 12, True),
        (IDS[2], 12, False),
    ]
    assert [len(s.suggestions) for s in view.statements] == [3, 0, 0]
    assert (view.totals.fingerprints, view.totals.calls, view.truncated) == (3, 25, False)
    empty = await v1(c, RequestViewV1, "/requests/nobody")
    assert (empty.statements, empty.totals.calls, empty.truncated) == ((), 0, False)
    for bad in ("-x", "a" * 129, "a%20b", "%0A"):
        answer = await c.get(f"{MOUNT}/v1/requests/{bad}")
        assert (answer.status_code, answer.json()) == (404, {"detail": "not found"}), bad


async def check_the_aliases(c: httpx.AsyncClient) -> None:
    """API-17: a client written for 0.2."""
    rows = (await c.get(f"{MOUNT}/queries")).json()
    assert [row["id"] for row in rows] == by(lambda k: k % 3)
    assert all(set(row) == set(QueryRow.model_fields) for row in rows)
    first = next(row for row in rows if row["id"] == IDS[0])
    assert [(s["kind"], s["applied_at"]) for s in first["suggestions"]] == [
        ("index", None),
        ("rewrite", None),
    ]  # the unverified index is left out
    assert set(first["suggestions"][0]) == {"kind", "source", "sql", "rationale", "applied_at"}
    assert next(row for row in rows if row["id"] == IDS[4])["suggestions"] == []

    detail = (await c.get(f"{MOUNT}/queries/{IDS[0]}")).json()
    assert set(detail) == set(QueryDetail.model_fields)
    assert set(detail["explain_plan"]) == {"plan_json", "cost", "captured_at"}
    assert detail["explain_plan"]["cost"] == 12.5
    assert len(detail["recent_samples"]) == 20

    recent = {"since": (T0 + 2 * SECOND).isoformat(), "limit": 2}
    assert [r["id"] for r in (await c.get(f"{MOUNT}/queries", params=recent)).json()] == [
        IDS[2],
        IDS[3],
    ]
    mine = (await c.get(f"{MOUNT}/queries", params={"request_id": "R"})).json()
    assert [(r["id"], r["call_count"]) for r in mine] == [
        (IDS[2], 12),
        (IDS[1], 12),
        (IDS[0], 1),
    ]  # the slowest first, as 0.2 had it
    later = {"request_id": "R", "since": (T0 + SECOND).isoformat()}
    assert (await c.get(f"{MOUNT}/queries", params=later)).json() == []
    for params in ({"limit": 0}, {"limit": 501}, {"since": "x"}, {"request_id": "a b"}):
        assert (await c.get(f"{MOUNT}/queries", params=params)).status_code == 422, params
    assert (await c.get(f"{MOUNT}/queries/{'f' * 16}")).status_code == 404


async def check_a_long_request(c: httpx.AsyncClient, detective: Detective) -> None:
    """API-17: the 0.2 route orders the whole request, not the 500 rows that v1 shows."""
    assert detective.store is not None
    ids = [f"{k:016x}" for k in range(600)]
    rows = {("LONG", fid): _request(first=T0 + k * SECOND) for k, fid in enumerate(ids)}
    rows[("LONG", ids[-1])] = _request(first=T0 + 600 * SECOND, total=9999.0)
    batch = Batch(fingerprints=dict.fromkeys(ids, _fingerprint()), requests=rows)
    await detective.store.write_batch("one", batch)
    first = await c.get(f"{MOUNT}/queries", params={"request_id": "LONG", "limit": 1})
    assert [(row["id"], row["total_ms"]) for row in first.json()] == [(ids[-1], 9999.0)]


async def check_read_after_write(c: httpx.AsyncClient) -> None:
    """API-27, R1: no explicit flush between the request and the reads."""
    await c.get("/three", headers={"X-Request-Id": "NOW"})
    view = await v1(c, RequestViewV1, "/requests/NOW")
    assert sorted(s.fingerprint for s in view.statements) == [
        "select ? as a",
        "select ? as b",
        "select ? as c",
    ]
    await c.get("/three", headers={"X-Request-Id": "NOW2"})
    rows = (await c.get(f"{MOUNT}/queries", params={"request_id": "NOW2"})).json()
    assert len(rows) == 3
    await c.get("/three", headers={"X-Request-Id": "NOW3"})
    page = await v1(c, QueryListV1, "/queries", limit=500)
    assert [r.call_count for r in page.items if r.fingerprint == "select ? as a"] == [3]


CHECKS = (
    check_the_list,
    check_the_detail,
    check_the_request,
    check_the_aliases,
    check_read_after_write,
)
