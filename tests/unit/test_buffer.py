"""Red tests for docs/specs/01-buffer.md.

25 enumerated cases covering the sliding-window ring buffer. Cases 21-22
(concurrency stress) and case 25 (memory sanity) are marked ``slow`` so CI's
default ``-m 'not slow and not integration'`` skips them.
"""

from __future__ import annotations

import math
import threading

import pytest

import slowquery_detective.buffer as buffer_module
from slowquery_detective.buffer import Percentiles, RingBuffer

# ---------------------------------------------------------------------------
# Happy path
# ---------------------------------------------------------------------------


def test_01_percentiles_of_known_distribution() -> None:
    buf = RingBuffer()
    for i in range(1, 101):
        buf.record("fp", float(i), now=0.0)
    p = buf.percentiles("fp", now=0.0)
    assert p is not None
    assert math.isclose(p.p50_ms, 50.0, abs_tol=1.0)
    assert math.isclose(p.p95_ms, 95.0, abs_tol=1.0)
    assert math.isclose(p.p99_ms, 99.0, abs_tol=1.0)
    assert p.max_ms == 100.0


def test_02_p99_within_tolerance_on_uniform_1000_samples() -> None:
    import random

    rng = random.Random(42)
    buf = RingBuffer()
    for _ in range(1000):
        buf.record("fp", rng.uniform(0, 1000), now=0.0)
    p = buf.percentiles("fp", now=0.0)
    assert p is not None
    assert 950.0 <= p.p99_ms <= 1000.0


def test_03_fingerprints_isolated() -> None:
    buf = RingBuffer()
    for i in range(1, 11):
        buf.record("a", float(i), now=0.0)
    for i in range(100, 111):
        buf.record("b", float(i), now=0.0)
    pa = buf.percentiles("a", now=0.0)
    pb = buf.percentiles("b", now=0.0)
    assert pa is not None and pb is not None
    assert pa.max_ms == 10.0
    assert pb.max_ms == 110.0


def test_04_record_then_percentiles_same_tick() -> None:
    buf = RingBuffer()
    buf.record("fp", 5.0, now=10.0)
    buf.record("fp", 7.0, now=10.0)
    p = buf.percentiles("fp", now=10.0)
    assert p is not None and p.sample_count == 2


# ---------------------------------------------------------------------------
# Edge cases
# ---------------------------------------------------------------------------


def test_05_sliding_window_just_inside() -> None:
    buf = RingBuffer(window_seconds=60.0)
    buf.record("fp", 1.0, now=0.0)
    buf.record("fp", 2.0, now=30.0)
    buf.record("fp", 3.0, now=59.0)
    p = buf.percentiles("fp", now=60.0)
    assert p is not None and p.sample_count == 3


def test_06_eviction_past_window() -> None:
    buf = RingBuffer(window_seconds=60.0)
    buf.record("fp", 1.0, now=0.0)
    buf.record("fp", 2.0, now=30.0)
    buf.record("fp", 3.0, now=60.0)
    assert buf.percentiles("fp", now=121.0) is None


def test_07_empty_buffer_returns_none() -> None:
    buf = RingBuffer()
    assert buf.percentiles("never-recorded") is None


def test_08_single_sample_all_percentiles_equal() -> None:
    buf = RingBuffer()
    buf.record("fp", 42.0, now=0.0)
    p = buf.percentiles("fp", now=0.0)
    assert p == Percentiles(sample_count=1, p50_ms=42.0, p95_ms=42.0, p99_ms=42.0, max_ms=42.0)


def test_09_reservoir_cap_bounds_memory() -> None:
    buf = RingBuffer(max_samples_per_key=128)
    for i in range(1, 10001):
        buf.record("fp", float(i), now=0.0)
    p = buf.percentiles("fp", now=0.0)
    assert p is not None
    assert p.sample_count <= 128
    # With a uniform 1..10000 distribution and a reservoir, p95 should still
    # be in the right ballpark (within 10% of the true 9500).
    assert 8550.0 <= p.p95_ms <= 10000.0


def test_10_max_samples_per_key_one() -> None:
    buf = RingBuffer(max_samples_per_key=1)
    for i in range(1, 101):
        buf.record("fp", float(i), now=0.0)
    p = buf.percentiles("fp", now=0.0)
    assert p is not None and p.sample_count == 1


def test_11_clear_specific_key() -> None:
    buf = RingBuffer()
    buf.record("a", 1.0, now=0.0)
    buf.record("b", 2.0, now=0.0)
    buf.clear("a")
    assert buf.percentiles("a", now=0.0) is None
    assert buf.percentiles("b", now=0.0) is not None


def test_12_clear_all_keys() -> None:
    buf = RingBuffer()
    buf.record("a", 1.0, now=0.0)
    buf.record("b", 2.0, now=0.0)
    buf.clear()
    assert buf.percentiles("a", now=0.0) is None
    assert buf.percentiles("b", now=0.0) is None


def test_13_keys_snapshot_is_immutable() -> None:
    buf = RingBuffer()
    buf.record("a", 1.0, now=0.0)
    snap = buf.keys()
    buf.record("b", 2.0, now=0.0)
    assert "a" in snap
    assert "b" not in snap


# ---------------------------------------------------------------------------
# Failure cases
# ---------------------------------------------------------------------------


def test_14_negative_duration_rejected() -> None:
    buf = RingBuffer()
    with pytest.raises(ValueError):
        buf.record("fp", -0.1)


def test_15_nan_duration_rejected() -> None:
    buf = RingBuffer()
    with pytest.raises(ValueError):
        buf.record("fp", float("nan"))


def test_16_inf_duration_rejected() -> None:
    buf = RingBuffer()
    with pytest.raises(ValueError):
        buf.record("fp", float("inf"))


def test_17_empty_fingerprint_rejected() -> None:
    buf = RingBuffer()
    with pytest.raises(ValueError):
        buf.record("", 1.0)


def test_18_zero_window_rejected() -> None:
    with pytest.raises(ValueError):
        RingBuffer(window_seconds=0)


def test_19_zero_reservoir_rejected() -> None:
    with pytest.raises(ValueError):
        RingBuffer(max_samples_per_key=0)


def test_20_expired_key_returns_none() -> None:
    buf = RingBuffer(window_seconds=60.0)
    buf.record("fp", 1.0, now=0.0)
    assert buf.percentiles("fp", now=121.0) is None


# ---------------------------------------------------------------------------
# Concurrency / stress
# ---------------------------------------------------------------------------


@pytest.mark.slow
def test_21_concurrent_record_no_loss() -> None:
    buf = RingBuffer(max_samples_per_key=200_000)

    def worker() -> None:
        for _ in range(10_000):
            buf.record("fp", 1.0, now=0.0)

    threads = [threading.Thread(target=worker) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    p = buf.percentiles("fp", now=0.0)
    assert p is not None
    assert p.sample_count in (80_000, 200_000)  # either full count or capped


@pytest.mark.slow
def test_22_concurrent_record_percentiles_clear_no_crash() -> None:
    buf = RingBuffer()
    stop = threading.Event()

    def writer() -> None:
        while not stop.is_set():
            buf.record("fp", 1.0, now=0.0)

    def reader() -> None:
        while not stop.is_set():
            p = buf.percentiles("fp", now=0.0)
            if p is not None:
                assert not math.isnan(p.p95_ms)
                assert not math.isinf(p.p95_ms)

    def clearer() -> None:
        while not stop.is_set():
            buf.clear("fp")

    threads = [threading.Thread(target=f) for f in (writer, reader, clearer)]
    for t in threads:
        t.start()
    import time

    time.sleep(0.5)
    stop.set()
    for t in threads:
        t.join()


def test_23_injected_clock_monotonicity_does_not_resurrect() -> None:
    buf = RingBuffer(window_seconds=10.0)
    buf.record("fp", 1.0, now=100.0)
    assert buf.percentiles("fp", now=200.0) is None
    # A later query with a backwards clock must not make the sample reappear.
    assert buf.percentiles("fp", now=105.0) is None


# ---------------------------------------------------------------------------
# Security / privacy
# ---------------------------------------------------------------------------


def test_24_repr_contains_no_sql_or_params() -> None:
    buf = RingBuffer()
    buf.record("fp_abc", 1.0, now=0.0)
    text = repr(buf)
    assert "SELECT" not in text.upper()
    assert "fp_abc" not in text or "sample" not in text  # Not load-bearing


def test_BD_03_the_least_recently_recorded_key_is_evicted() -> None:
    buf = RingBuffer()
    for i in range(1_024):
        buf.record(f"fp_{i}", 1.0, now=0.0)
    buf.record("fp_0", 1.0, now=0.0)  # now the most recently recorded
    buf.record("fp_1024", 1.0, now=0.0)
    assert len(buf.keys()) == 1_024
    assert "fp_1" not in buf
    assert {"fp_0", "fp_2", "fp_1024"} <= buf.keys()


def test_BD_03_a_key_idle_past_the_window_is_removed() -> None:
    buf = RingBuffer(window_seconds=60.0)
    buf.record("idle", 1.0, now=0.0)
    buf.record("edge", 1.0, now=40.0)
    buf.record("live", 1.0, now=10.0)
    buf.record("live", 1.0, now=99.0)
    buf.expire(now=100.0)
    assert buf.keys() == {"edge", "live"}  # the edge sample is exactly 60 seconds old
    buf.expire(now=100.1)
    assert buf.keys() == {"live"}
    buf.expire(now=1_000.0)
    assert buf.keys() == frozenset()


def test_a_sample_takes_16_bytes() -> None:
    """Two arrays of doubles, so a full buffer holds at most 16 MiB of samples (13.1)."""
    buf = RingBuffer()
    for i in range(3_000):
        buf.record("fp", float(i), now=float(i))
    (ring,) = buf._rings.values()
    assert [(a.typecode, a.itemsize, len(a)) for a in (ring.times, ring.values)] == [
        ("d", 8, 1_024),
        ("d", 8, 1_024),
    ]


def test_BD_04_recording_does_not_wait_for_a_sort(monkeypatch: pytest.MonkeyPatch) -> None:
    buf = RingBuffer()
    buf.record("fp", 1.0, now=0.0)
    sorting, finish = threading.Event(), threading.Event()
    real = buffer_module._compute_percentiles

    def blocked(samples: list[float]) -> Percentiles:
        sorting.set()
        assert finish.wait(10)
        return real(samples)

    monkeypatch.setattr(buffer_module, "_compute_percentiles", blocked)
    results: list[Percentiles | None] = []
    reader = threading.Thread(target=lambda: results.append(buf.percentiles("fp", now=0.0)))
    reader.start()
    try:
        assert sorting.wait(10)
        writer = threading.Thread(target=lambda: buf.record("fp", 9.0, now=0.0))
        writer.start()
        writer.join(5)
        assert not writer.is_alive(), "record() waited for the sort"
    finally:
        finish.set()
        reader.join(10)
    assert results[0] is not None and results[0].sample_count == 1  # as it was when read
    after = buf.percentiles("fp", now=0.0)
    assert after is not None and after.max_ms == 9.0


# ---------------------------------------------------------------------------
# Regression: sliding-window must not collapse on repeated reads (audit
# CRITICAL "RingBuffer sliding window collapses on the second percentiles()").
# ---------------------------------------------------------------------------


def test_26_repeated_percentiles_do_not_evict_live_sample() -> None:
    """A sample recorded at t=0 (window=60) must survive repeated reads.

    The old implementation re-stamped survivors with ``cutoff + 1e-9``, so
    the second percentiles() call within the window evicted them. Assert the
    sample lives across many quick successive reads, is still present at
    t=59, and only disappears at t=61.
    """
    buf = RingBuffer(window_seconds=60.0)
    buf.record("fp", 5.0, now=0.0)
    # Many rapid reads within the window must all see the sample.
    for now in (1.0, 1.0, 2.0, 2.0, 3.0):
        p = buf.percentiles("fp", now=now)
        assert p is not None and p.sample_count == 1
    # Still alive just inside the window.
    p59 = buf.percentiles("fp", now=59.0)
    assert p59 is not None and p59.sample_count == 1
    # Gone just past the window.
    assert buf.percentiles("fp", now=61.0) is None


def test_27_original_timestamps_preserved_across_reads() -> None:
    """Two samples at different times keep independent expiry after a read."""
    buf = RingBuffer(window_seconds=60.0)
    buf.record("fp", 1.0, now=0.0)
    buf.record("fp", 2.0, now=40.0)
    # Read at t=50: both live.
    assert buf.percentiles("fp", now=50.0).sample_count == 2  # type: ignore[union-attr]
    # Read at t=70: the t=0 sample expired (70-60=10 > 0), the t=40 one lives.
    p = buf.percentiles("fp", now=70.0)
    assert p is not None and p.sample_count == 1
    assert p.max_ms == 2.0


def test_28_maxlen_keeps_most_recent_samples() -> None:
    """Overflow drops the oldest sample, not a random one."""
    buf = RingBuffer(max_samples_per_key=3)
    for i in range(1, 6):
        buf.record("fp", float(i), now=0.0)
    p = buf.percentiles("fp", now=0.0)
    assert p is not None and p.sample_count == 3
    # Most-recent three are 3.0, 4.0, 5.0.
    assert p.max_ms == 5.0
    assert p.p50_ms == 4.0


def test_29_contains_and_iter_protocol() -> None:
    """The dashboard relies on ``fid in buffer`` and ``for fid in buffer``."""
    buf = RingBuffer()
    buf.record("a", 1.0, now=0.0)
    buf.record("b", 2.0, now=0.0)
    assert "a" in buf
    assert "b" in buf
    assert "missing" not in buf
    assert set(buf) == {"a", "b"}


# ---------------------------------------------------------------------------
# count() — recent calls inside the window (feeds the N+1 rule, spec 07)
# ---------------------------------------------------------------------------


def test_count_is_zero_for_an_unknown_fingerprint() -> None:
    assert RingBuffer().count("nope", now=0.0) == 0


def test_count_only_includes_samples_inside_the_window() -> None:
    buf = RingBuffer(window_seconds=60.0)
    for t in (0.0, 10.0, 59.0, 61.0):
        buf.record("fp", 1.0, now=t)
    assert buf.count("fp", now=61.0) == 3  # cutoff 1.0: t=0 is out
    assert buf.count("fp", now=70.0) == 3  # cutoff 10.0 is inclusive: t=10 stays
    assert buf.count("fp", now=70.5) == 2  # cutoff 10.5: t=10 is out
    assert buf.count("fp", now=200.0) == 0
