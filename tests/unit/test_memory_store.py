"""The in-memory store: the store contract (ST-15), and its own bounds."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from slowquery_detective.recorder import Batch, SlowSample
from slowquery_detective.store import InMemoryStoreWriter, ListQuery, StoreWriter
from slowquery_detective.testing import _finding, _fingerprint, _request, check_store_contract

A, B, C = "a" * 16, "b" * 16, "c" * 16
T0 = datetime(2026, 1, 2, tzinfo=UTC)
SECOND = timedelta(seconds=1)


async def test_ST_15_the_memory_store_keeps_the_store_contract() -> None:
    async def factory() -> StoreWriter:
        return InMemoryStoreWriter()

    await check_store_contract(factory)


async def test_ST_15_the_contract_names_the_case_a_store_breaks() -> None:
    class Forgetful(InMemoryStoreWriter):
        async def upsert_traffic_suggestions(self, *_: object) -> None:  # type: ignore[override]
            return None

    async def factory() -> StoreWriter:
        return Forgetful()

    with pytest.raises(AssertionError, match=r"^ST-1[12]: "):
        await check_store_contract(factory)


async def test_the_memory_store_says_what_it_is() -> None:
    store = InMemoryStoreWriter()
    assert store.store_kind == "memory"
    assert await store.schema_version() is None


async def test_samples_are_bounded_per_fingerprint() -> None:
    store = InMemoryStoreWriter(max_samples_per_fingerprint=3)
    samples = tuple(SlowSample(A, 500.0 + k, None, T0.timestamp() + k) for k in range(5))
    await store.write_batch("one", Batch(fingerprints={A: _fingerprint()}, samples=samples))
    detail = await store.get_query("one", A)
    assert detail is not None
    assert [s.duration_ms for s in detail.recent_samples] == [504.0, 503.0, 502.0]


async def test_request_rows_are_bounded_oldest_first() -> None:
    store = InMemoryStoreWriter(max_request_rows=2)
    for rid in ("R1", "R2", "R3"):
        await store.write_batch(
            "one", Batch(fingerprints={A: _fingerprint()}, requests={(rid, A): _request()})
        )
    assert (await store.request_view("one", "R1", limit=9)).statements == ()
    assert len((await store.request_view("one", "R3", limit=9)).statements) == 1


async def test_fingerprints_are_bounded_by_least_recently_seen() -> None:
    store = InMemoryStoreWriter(max_fingerprints=2)
    for k, fingerprint_id in enumerate((A, B, C)):
        await store.write_batch(
            "one",
            Batch(
                fingerprints={fingerprint_id: _fingerprint(last=T0 + k * SECOND)},
                requests={("R", fingerprint_id): _request()},
            ),
        )
        await store.upsert_plan("one", fingerprint_id, {}, None, T0)
        await store.replace_plan_suggestions("one", fingerprint_id, [_finding("r")], T0)
    page = await store.list_queries("one", ListQuery())
    assert {row.id for row in page.items} == {B, C}
    # Everything hanging off the evicted fingerprint went with it.
    assert await store.get_query("one", A) is None
    assert not await store.has_suggestions("one", A)
    view = await store.request_view("one", "R", limit=9)
    assert {s.id for s in view.statements} == {B, C}


@pytest.mark.parametrize(
    "bound", ["max_fingerprints", "max_samples_per_fingerprint", "max_request_rows"]
)
def test_bounds_must_be_positive(bound: str) -> None:
    with pytest.raises(ValueError):
        InMemoryStoreWriter(**{bound: 0})


def test_store_writer_is_abstract() -> None:
    class Partial(StoreWriter):
        async def start(self) -> None:
            return None

    with pytest.raises(TypeError):
        Partial()  # type: ignore[abstract]
    assert StoreWriter.store_kind == "custom"
