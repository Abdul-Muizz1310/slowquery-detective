"""Ring buffer and percentiles (``docs/specs/01-buffer.md``; bounds: spec 08, section 13.1).

A sliding 60-second window per fingerprint, for at most 1,024 fingerprints with
1,024 samples each. A full ring drops its *oldest* sample, because the newest
ones are where a p95 spike lives; a uniform sample over all history would keep
old times alive and cannot expire by time (COR-1 in the audit). The key that was
recorded longest ago goes first.

One lock guards the map and is held only to append a sample or to copy one key's
samples, never while they are filtered or sorted. Times are monotonic seconds;
tests inject ``now``.

Internal: not part of the public API.
"""

from __future__ import annotations

import math
import threading
import time
from array import array
from collections import OrderedDict
from collections.abc import Iterator
from typing import Final, NamedTuple

__all__: list[str] = []

MAX_KEYS: Final = 1_024


class Percentiles(NamedTuple):
    sample_count: int
    p50_ms: float
    p95_ms: float
    p99_ms: float
    max_ms: float


class _Ring:
    """One key's samples: two arrays of doubles, 16 bytes a sample."""

    __slots__ = ("floor", "newest", "next", "times", "values")

    def __init__(self) -> None:
        self.times = array("d")
        self.values = array("d")
        self.next = 0  # the oldest sample, once the ring is full
        self.newest = -math.inf
        self.floor = -math.inf  # samples before it expired, and never come back


class RingBuffer:
    """Sliding-window sample buffer keyed by fingerprint id."""

    def __init__(
        self,
        window_seconds: float = 60.0,
        max_samples_per_key: int = 1024,
        max_keys: int = MAX_KEYS,
    ) -> None:
        if window_seconds <= 0:
            raise ValueError("window_seconds must be > 0")
        if max_samples_per_key <= 0:
            raise ValueError("max_samples_per_key must be > 0")
        if max_keys <= 0:
            raise ValueError("max_keys must be > 0")

        self._window_seconds = float(window_seconds)
        self._max_samples_per_key = int(max_samples_per_key)
        self._max_keys = int(max_keys)
        self._lock = threading.Lock()
        self._rings: OrderedDict[str, _Ring] = OrderedDict()  # by last record, oldest first

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def record(
        self,
        fingerprint_id: str,
        duration_ms: float,
        now: float | None = None,
    ) -> None:
        if not fingerprint_id:
            raise ValueError("fingerprint_id must be non-empty")
        if not math.isfinite(duration_ms) or duration_ms < 0:
            raise ValueError("duration_ms must be a finite non-negative float")

        timestamp = self._clock(now)

        with self._lock:
            ring = self._rings.get(fingerprint_id)
            if ring is None:
                ring = self._rings[fingerprint_id] = _Ring()
                if len(self._rings) > self._max_keys:
                    self._rings.popitem(last=False)
            else:
                self._rings.move_to_end(fingerprint_id)
            ring.newest = timestamp
            if len(ring.times) < self._max_samples_per_key:
                ring.times.append(timestamp)
                ring.values.append(duration_ms)
            else:
                ring.times[ring.next] = timestamp
                ring.values[ring.next] = duration_ms
                ring.next = (ring.next + 1) % self._max_samples_per_key

    def _live(self, fingerprint_id: str, now: float | None) -> list[float]:
        """The durations inside the window. Only the copy holds the lock."""
        cutoff = self._clock(now) - self._window_seconds
        with self._lock:
            ring = self._rings.get(fingerprint_id)
            if ring is None:
                return []
            # A later call with a backwards clock must not bring a sample back.
            floor = ring.floor = max(ring.floor, cutoff)
            times, values = ring.times[:], ring.values[:]
        return [d for t, d in zip(times, values, strict=True) if t >= floor]

    def percentiles(
        self,
        fingerprint_id: str,
        now: float | None = None,
    ) -> Percentiles | None:
        live = self._live(fingerprint_id, now)
        return _compute_percentiles(live) if live else None

    def count(self, fingerprint_id: str, now: float | None = None) -> int:
        """Samples recorded for ``fingerprint_id`` inside the window (no sort)."""
        return len(self._live(fingerprint_id, now))

    def expire(self, now: float | None = None) -> None:
        """Remove each key whose newest sample is older than the window."""
        cutoff = self._clock(now) - self._window_seconds
        with self._lock:
            while self._rings:
                key = next(iter(self._rings))
                if self._rings[key].newest >= cutoff:
                    return
                del self._rings[key]

    def keys(self) -> frozenset[str]:
        with self._lock:
            return frozenset(self._rings)

    def clear(self, fingerprint_id: str | None = None) -> None:
        with self._lock:
            if fingerprint_id is None:
                self._rings.clear()
            else:
                self._rings.pop(fingerprint_id, None)

    def __contains__(self, fingerprint_id: object) -> bool:
        """Membership test used by the dashboard (``fid in buffer``)."""
        with self._lock:
            return fingerprint_id in self._rings

    def __iter__(self) -> Iterator[str]:
        """Iterate a *snapshot* of fingerprint ids (safe against mutation)."""
        return iter(self.keys())

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    @staticmethod
    def _clock(now: float | None) -> float:
        return time.monotonic() if now is None else float(now)

    def __repr__(self) -> str:
        # Deliberately terse: never include per-sample contents or keys so
        # sensitive fingerprint ids don't land in log output.
        with self._lock:
            n_keys = len(self._rings)
        return f"RingBuffer(keys={n_keys}, window_seconds={self._window_seconds})"


def _compute_percentiles(samples: list[float]) -> Percentiles:
    """Compute p50/p95/p99/max over a non-empty list of durations.

    Uses linear-interpolated percentiles (same definition as numpy's
    ``percentile`` with ``method='linear'``). The sample list is short
    (bounded by ``max_samples_per_key``, default 1024), so a plain
    ``sorted`` call is fine.
    """
    ordered = sorted(samples)
    n = len(ordered)

    def _pct(p: float) -> float:
        if n == 1:
            return ordered[0]
        rank = p * (n - 1)
        lo = math.floor(rank)
        hi = math.ceil(rank)
        if lo == hi:
            return ordered[lo]
        weight = rank - lo
        return ordered[lo] * (1 - weight) + ordered[hi] * weight

    return Percentiles(
        sample_count=n,
        p50_ms=_pct(0.50),
        p95_ms=_pct(0.95),
        p99_ms=_pct(0.99),
        max_ms=ordered[-1],
    )
