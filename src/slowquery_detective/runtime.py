"""The imperative shell between hooks, worker and store — spec 07 §Lifecycle.

``Runtime.observe`` is the hook callback: it records the statement and, for a
slow read, submits an EXPLAIN job. A background task flushes the recorder to
the store every two seconds; the read routes flush before they read. The
retention sweep runs at startup and then at most hourly, and only after a
flush that wrote something, so an idle service never wakes its database.

If the store cannot start or write (database asleep or unreachable), the runtime
keeps serving the host and holds pending data, bounded by :func:`merge_batches`.
A start is tried again on a flush that has data or on a read, at most once per
step of the back-off, and once more at shutdown. A write is tried again by the
next flush. The outage is logged as :class:`~slowquery_detective.logs.OutageLog`
says (spec 08, section 13.3).

Internal: not part of the public API.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import replace
from datetime import datetime
from typing import Final, TypeVar

from slowquery_detective.buffer import RingBuffer
from slowquery_detective.core.catalog import CatalogFacts
from slowquery_detective.core.fingerprint import is_explainable
from slowquery_detective.core.rules import run_rules
from slowquery_detective.core.rules.base import Rule, RuleContext, RuleSettings
from slowquery_detective.core.rules.n_plus_one import is_n_plus_one
from slowquery_detective.core.schemas import RequestViewV1, StoreState
from slowquery_detective.core.verdict import Finding, Verdict
from slowquery_detective.errors import StoreSchemaTooNewError
from slowquery_detective.explain import ExplainJob, ExplainWorker, log_rule_failures
from slowquery_detective.hooks import Observation
from slowquery_detective.logs import Backoff, OutageLog, RateLimitedLog
from slowquery_detective.recorder import (
    EMPTY_BATCH,
    Batch,
    Recorder,
    Taken,
    merge_batches,
    with_percentiles,
)
from slowquery_detective.store import StoreWriter, to_datetime
from slowquery_detective.tagging import spawn_untagged

__all__: list[str] = []

_LOG = logging.getLogger("slowquery_detective.runtime")

FLUSH_INTERVAL_S: Final = 2.0
SWEEP_INTERVAL_S: Final = 3_600.0
FINAL_FLUSH_TIMEOUT_S: Final = 5.0


_T = TypeVar("_T")


class StoreUnavailableError(Exception):
    """The store cannot answer now. The routes answer 503."""


class Runtime:
    """Owns the flush loop, store readiness and the retention sweep."""

    def __init__(
        self,
        *,
        service: str,
        store: StoreWriter,
        recorder: Recorder,
        buffer: RingBuffer,
        worker: ExplainWorker,
        retention_s: int,
        rules: Sequence[Rule] = (),
        rule_settings: RuleSettings | None = None,
        clock: Callable[[], float] = time.time,
        now: Callable[[], float] = time.monotonic,
        flush_interval_s: float = FLUSH_INTERVAL_S,
        sweep_interval_s: float = SWEEP_INTERVAL_S,
        on_start: Callable[[], None] | None = None,
        on_stop: Callable[[], Awaitable[None]] | None = None,
    ) -> None:
        self.service = service
        self.store = store
        self.recorder = recorder
        self.buffer = buffer
        self.worker = worker
        self._retention_s = retention_s
        self._rules = tuple(rules)
        self._rule_settings = rule_settings or RuleSettings()
        self._clock = clock
        self._now = now
        self._log = RateLimitedLog(_LOG, now=now)
        self._outage = OutageLog(_LOG, now=now)
        self._backoff = Backoff(now=now)
        self._flush_interval_s = flush_interval_s
        self._sweep_interval_s = sweep_interval_s
        self._on_start = on_start
        self._on_stop = on_stop
        self._taken: list[Taken] = []  # not in _pending yet
        self._pending: Batch = EMPTY_BATCH
        self._findings: dict[str, tuple[Finding, ...]] = {}  # traffic advice not in the store yet
        self._flush_lock = asyncio.Lock()
        self._flushes_begun = 0
        self._flush_ended = 0  # the number of the last flush that ran to its end
        self._start_lock = asyncio.Lock()
        self._ready = False
        self._last_sweep: float | None = None
        self._schema_too_new = False
        self._dropped = 0
        self.rule_failures = 0
        self.schema_version: int | None = None
        self.last_flush_at: datetime | None = None
        self._task: asyncio.Task[None] | None = None
        self._loop: asyncio.AbstractEventLoop | None = None

    # -- state, for the status ------------------------------------------------

    @property
    def ready(self) -> bool:
        return self._ready

    @property
    def store_state(self) -> StoreState:
        if self._schema_too_new:
            return "schema_too_new"
        if not self._outage.active:
            return "ready" if self._ready else "starting"
        return "backoff" if not self._ready and not self._backoff.ready() else "unavailable"

    @property
    def last_sweep_at(self) -> datetime | None:
        return None if self._last_sweep is None else to_datetime(self._last_sweep)

    @property
    def dropped_observations(self) -> int:
        """Dropped since the process started, by a bound or for a bad duration."""
        return self._dropped + sum(t.dropped for t in self._taken) + self.recorder.dropped

    @property
    def pending_fingerprints(self) -> int:
        """Distinct fingerprints that wait for a write."""
        waiting = self.recorder.fingerprint_ids().union(*(t.fingerprints for t in self._taken))
        return len(waiting | self._pending.fingerprints.keys())

    # -- hook callback (sync, hot path) ---------------------------------------

    def observe(self, obs: Observation) -> None:
        try:
            fp = obs.fingerprint
            self.recorder.observe(
                fp.id,
                fp.canonical_sql,
                obs.duration_ms,
                obs.request_id,
                fp.kind,
                untrusted=obs.untrusted,
            )
            if obs.duration_ms < self.recorder.threshold_ms or not self.worker.enabled:
                return
            if not is_explainable(fp):
                self.worker.refuse()
                return
            if obs.executemany or not self.worker.accepts(fp.id):
                return
            self.worker.submit(
                ExplainJob(
                    fingerprint=fp,
                    statement=obs.statement,
                    parameters=obs.parameters,
                    observed_ms=obs.duration_ms,
                    enqueued_at=time.monotonic(),
                )
            )
        except Exception:
            self._log.error("slowquery_detective.runtime.observe_failed", exc_info=True)

    # -- lifecycle ------------------------------------------------------------

    async def start(self) -> None:
        loop = asyncio.get_running_loop()
        if self._loop is not None and self._loop is not loop:
            # A lock stays bound to its first loop.
            self._flush_lock, self._start_lock = asyncio.Lock(), asyncio.Lock()
        self._loop = loop
        self._backoff.reset()
        if self._on_start is not None:
            await self._step("slowquery_detective.runtime.on_start_failed", self._on_start)
        if await self.ensure_ready():
            await self._sweep()
        await self._step("slowquery_detective.runtime.worker_start_failed", self.worker.start)
        if self._task is None or self._task.done():
            self._task = spawn_untagged(self._flush_loop(), name="slowquery-flush")

    async def stop(self) -> None:
        task, self._task = self._task, None
        if task is not None:
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
        self._backoff.reset()  # the last chance to write what is pending
        await self._step(
            "slowquery_detective.runtime.final_flush_failed",
            lambda: asyncio.wait_for(self.flush(), timeout=FINAL_FLUSH_TIMEOUT_S),
        )
        await self._step("slowquery_detective.runtime.worker_stop_failed", self.worker.stop)
        if self._on_stop is not None:
            await self._step("slowquery_detective.runtime.on_stop_failed", self._on_stop)
        await self._step("slowquery_detective.runtime.store_close_failed", self.store.close)
        self._ready = False

    async def _step(self, event: str, step: Callable[[], Awaitable[None] | None]) -> None:
        """One step of the host's lifespan. Its failure is ours alone (H2)."""
        try:
            running = step()
            if running is not None:
                await running
        except Exception:
            self._log.error(event, exc_info=True)

    async def ensure_ready(self) -> bool:
        """Start the store if it has not started yet; ``False`` if it cannot, or must wait."""
        if self._ready:
            return True
        async with self._start_lock:
            if not self._ready and self._backoff.ready():
                try:
                    await self.store.start()
                    self.schema_version = await self.store.schema_version()
                except Exception as exc:
                    if isinstance(exc, StoreSchemaTooNewError):
                        self._schema_too_new, self.schema_version = True, exc.found
                    self._backoff.failed()
                    self._outage.failed(exc)
                else:
                    self._ready, self._schema_too_new = True, False
                    self._backoff.reset()
                    self._outage.recovered()
            return self._ready

    async def read(self, call: Callable[[StoreWriter], Awaitable[_T]]) -> _T:
        """Flush, then read, so a caller sees what this process recorded.

        Raises:
            StoreUnavailableError: the store is down, waits for its next start attempt,
                or failed the call.
        """
        try:
            await self.flush()
        except Exception:
            self._log.error("slowquery_detective.runtime.flush_failed", exc_info=True)
        if not await self.ensure_ready():
            raise StoreUnavailableError
        try:
            return await call(self.store)
        except Exception as exc:
            self._log.error("slowquery_detective.runtime.read_failed", exc_info=True)
            raise StoreUnavailableError from exc

    async def request_view(self, request_id: str, *, limit: int = 500) -> RequestViewV1:
        """What one request ran. The marks count the whole request, not one flush of it.

        Raises:
            StoreUnavailableError: as :meth:`read`.
        """
        view = await self.read(
            lambda store: store.request_view(self.service, request_id, limit=limit)
        )
        least = self._rule_settings.n_plus_one_min_calls
        return RequestViewV1(
            service=self.service,
            request_id=request_id,
            statements=tuple(
                s.model_copy(update={"n_plus_one": is_n_plus_one(s.kind, s.calls, least)})
                for s in view.statements
            ),
            totals=view.totals,
            truncated=view.truncated,
        )

    # -- flushing -------------------------------------------------------------

    def _advise(self, batch: Batch) -> dict[str, tuple[Finding, ...]]:
        """Run the rules on each statement that one request repeated in this batch."""
        most: dict[str, int] = {}
        for (_, fingerprint_id), row in batch.requests.items():
            most[fingerprint_id] = max(row.calls, most.get(fingerprint_id, 0))
        found = {}
        for fingerprint_id, calls in most.items():
            delta = batch.fingerprints.get(fingerprint_id)
            if delta is None or calls < self._rule_settings.n_plus_one_min_calls:
                continue
            result = run_rules(
                RuleContext(
                    fingerprint_id=fingerprint_id,
                    canonical_sql=delta.canonical_sql,
                    kind=delta.kind,
                    query=None,
                    plan=None,
                    catalog=CatalogFacts(),
                    request_calls=calls,
                    settings=self._rule_settings,
                ),
                self._rules,
            )
            self.rule_failures += log_rule_failures(self._log, result)
            # No plan, so nothing to verify an index against: only other advice stays.
            findings = tuple(
                Finding(suggestion, Verdict(status="not_applicable"))
                for suggestion in result.suggestions
                if suggestion.index is None
            )
            if findings:
                found[fingerprint_id] = findings
        return found

    def _prepare(
        self, pending: Batch, taken: Sequence[Taken], now: float
    ) -> tuple[Batch, dict[str, tuple[Finding, ...]]]:
        """Build, rank and merge what was recorded. CPU work, called in a thread (H3)."""

        def lookup(fingerprint_id: str) -> tuple[float, float, float] | None:
            p = self.buffer.percentiles(fingerprint_id, now)
            return None if p is None else (p.p50_ms, p.p95_ms, p.p99_ms)

        findings: dict[str, tuple[Finding, ...]] = {}
        for part in taken:
            batch = part.batch()
            findings |= self._advise(batch)
            pending = merge_batches(pending, with_percentiles(batch, lookup))
        return pending, findings

    async def flush(self) -> None:
        """Write what the recorder holds. Touches the store only if there is data.

        Calls that come together share one flush: a flush that took all that was
        recorded before a call is that call's flush too, whether its write
        succeeds or fails.
        """
        needs = self._flushes_begun + 1
        if self._flush_lock.locked() and self.recorder.is_empty():
            needs -= 1  # the flush in flight has it all
        async with self._flush_lock:
            if self._flush_ended >= needs:
                return
            self._flushes_begun += 1
            number = self._flushes_begun
            await self._flush()
            self._flush_ended = number  # not reached by a flush that was cancelled

    async def _flush(self) -> None:
        now = self._now()
        taken = self.recorder.take()
        # Kept until written: a failure or a cancellation below loses nothing. A write that
        # committed just before its cancellation is counted twice, the safer side.
        if not taken.is_empty():
            self._taken.append(taken)
        if self._taken:
            findings: dict[str, tuple[Finding, ...]] = {}
            try:
                self._pending, findings = await asyncio.to_thread(
                    self._prepare, self._pending, tuple(self._taken), now
                )
            except Exception:
                # A fault of our own. Kept, this data would fail and grow with every flush.
                self._log.error("slowquery_detective.runtime.prepare_failed", exc_info=True)
            self._taken.clear()
            for fingerprint_id, found in findings.items():
                if fingerprint_id in self._pending.fingerprints:  # so it has the same bound
                    self._findings[fingerprint_id] = found
        if self._pending.dropped:
            self._dropped += self._pending.dropped
            self._log.warning(
                "slowquery_detective.runtime.dropped",
                extra={"service": self.service, "dropped": self._pending.dropped},
            )
            self._pending = replace(self._pending, dropped=0)
        self.buffer.expire(now)
        if self._pending.is_empty() or not await self.ensure_ready():
            return
        try:
            await self.store.write_batch(self.service, self._pending)
        except Exception as exc:
            self._outage.failed(exc)
            return
        self._pending = EMPTY_BATCH
        self._outage.recovered()
        self.last_flush_at = to_datetime(self._clock())
        await self._write_findings()
        if self._last_sweep is None or self._clock() - self._last_sweep >= self._sweep_interval_s:
            await self._sweep()

    async def _write_findings(self) -> None:
        findings, self._findings = self._findings, {}
        confirmed_at = to_datetime(self._clock())
        try:
            for fingerprint_id, found in findings.items():
                await self.store.upsert_traffic_suggestions(
                    self.service, fingerprint_id, found, confirmed_at
                )
        except Exception:  # not kept: the next request that repeats the statement finds it again
            self._log.error(
                "slowquery_detective.runtime.store_traffic_suggestions_failed", exc_info=True
            )

    async def _sweep(self) -> None:
        now = self._clock()
        try:
            await self.store.sweep(self.service, to_datetime(now - self._retention_s))
        except Exception:
            self._log.error("slowquery_detective.runtime.sweep_failed", exc_info=True)
            return
        self._last_sweep = now

    async def _flush_loop(self) -> None:
        while True:
            await asyncio.sleep(self._flush_interval_s)
            try:
                await self.flush()
            except Exception:
                self._log.error("slowquery_detective.runtime.flush_loop_error", exc_info=True)
