"""``Detective``: the handle ``install()`` returns (spec 08, sections 4.3 and 15.4)."""

from __future__ import annotations

import logging
from importlib import metadata

from slowquery_detective.core.fingerprint import FINGERPRINT_SCHEME
from slowquery_detective.core.schemas import (
    ExplainStatusV1,
    LlmStatusV1,
    RecorderStatusV1,
    RequestIdsStatusV1,
    RulesStatusV1,
    StatusV1,
    StoreStatusV1,
    ThresholdsV1,
    TrustSource,
)
from slowquery_detective.explain import OUTCOMES
from slowquery_detective.logs import RateLimitedLog
from slowquery_detective.runtime import Runtime
from slowquery_detective.settings import SlowquerySettings
from slowquery_detective.store import StoreWriter

__all__ = ["Detective"]

_LOG = logging.getLogger("slowquery_detective.detective")


def _library_version() -> str:
    try:
        return metadata.version("slowquery-detective")
    except metadata.PackageNotFoundError:
        return "0+unknown"


class Detective:
    """What one app's ``install()`` set up. Safe to use from any handler of that app."""

    def __init__(
        self,
        *,
        service: str,
        settings: SlowquerySettings,
        trust: TrustSource,
        runtime: Runtime | None,
    ) -> None:
        self._service = service
        self._settings = settings
        self._trust: TrustSource = trust
        self._runtime = runtime  # None: SLOWQUERY_ENABLED is false
        self._log = RateLimitedLog(_LOG)

    @property
    def service(self) -> str:
        return self._service

    @property
    def enabled(self) -> bool:
        return self._runtime is not None

    @property
    def settings(self) -> SlowquerySettings:
        """The settings in effect, arguments and environment included."""
        return self._settings

    @property
    def store(self) -> StoreWriter | None:
        """``None`` when the library is disabled."""
        return None if self._runtime is None else self._runtime.store

    async def flush(self) -> None:
        """Write what is pending now. Never raises: the store may be down."""
        if self._runtime is None:
            return
        try:
            await self._runtime.flush()
        except Exception:
            self._log.error("slowquery_detective.detective.flush_failed", exc_info=True)

    async def status(self) -> StatusV1:
        """The payload of ``GET {mount}/v1/status``. Reads memory only, never the database."""
        settings, runtime = self._settings, self._runtime
        return StatusV1(
            library_version=_library_version(),
            fingerprint_scheme=FINGERPRINT_SCHEME,
            service=self._service,
            enabled=self.enabled,
            store=_store_status(settings, runtime),
            explain=_explain_status(runtime),
            recorder=RecorderStatusV1(
                dropped_observations=0 if runtime is None else runtime.dropped_observations,
                pending_fingerprints=0 if runtime is None else runtime.pending_fingerprints,
            ),
            request_ids=RequestIdsStatusV1(
                trust=self._trust,
                untrusted_statements=0
                if runtime is None
                else runtime.recorder.untrusted_statements,
                dropped_request_ids=0 if runtime is None else runtime.recorder.dropped_request_ids,
            ),
            rules=RulesStatusV1(
                names=() if runtime is None else runtime.worker.rule_names,
                failures=0
                if runtime is None
                else runtime.rule_failures + runtime.worker.rule_failures,
            ),
            llm=_llm_status(runtime),
            thresholds=ThresholdsV1(
                threshold_ms=settings.threshold_ms,
                n_plus_one_min_calls=settings.n_plus_one_min_calls,
            ),
        )


def _store_status(settings: SlowquerySettings, runtime: Runtime | None) -> StoreStatusV1:
    if runtime is None:
        return StoreStatusV1(
            kind="memory" if settings.store_url is None else "postgres",
            state="disabled",
            schema_version=None,
            retention_s=settings.retention_s,
            last_flush_at=None,
            last_sweep_at=None,
        )
    return StoreStatusV1(
        kind=runtime.store.store_kind,
        state=runtime.store_state,
        schema_version=runtime.schema_version,
        retention_s=settings.retention_s,
        last_flush_at=runtime.last_flush_at,
        last_sweep_at=runtime.last_sweep_at,
    )


def _llm_status(runtime: Runtime | None) -> LlmStatusV1:
    model = None if runtime is None else runtime.worker.model
    if model is None:
        return LlmStatusV1(state="disabled", calls_this_hour=0, calls_per_hour=None)
    return LlmStatusV1(
        state="enabled",
        calls_this_hour=model.calls_this_hour,
        calls_per_hour=model.calls_per_hour,
    )


def _explain_status(runtime: Runtime | None) -> ExplainStatusV1:
    if runtime is None:
        return ExplainStatusV1(
            state="disabled",
            hypopg="disabled",
            hypopg_version=None,
            queue_depth=0,
            processed=0,
            dropped=0,
            outcomes=dict.fromkeys(OUTCOMES, 0),
        )
    worker = runtime.worker
    return ExplainStatusV1(
        state=worker.state,
        hypopg=worker.verifier.hypopg,
        hypopg_version=worker.verifier.hypopg_version,
        queue_depth=worker.queued,
        processed=worker.processed_jobs,
        dropped=worker.dropped_jobs,
        outcomes={str(outcome): count for outcome, count in worker.outcomes.items()},
    )
