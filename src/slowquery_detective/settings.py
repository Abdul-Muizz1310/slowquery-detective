"""``SlowquerySettings``: every ``SLOWQUERY_*`` variable (spec 08, section 5).

``install()`` takes an explicit argument first, then this object, then the
environment, then the default. The library never reads a ``.env`` file. No
message here holds a value: a URL carries a password.
"""

from __future__ import annotations

import os
from collections.abc import Mapping
from typing import Annotated, Final

from pydantic import Field, SecretStr, ValidationError, ValidationInfo, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from slowquery_detective.core.rules.base import RuleSettings
from slowquery_detective.core.verdict import VerifySettings
from slowquery_detective.store_url import normalise_store_url

__all__ = ["SlowquerySettings"]

PREFIX: Final = "SLOWQUERY_"


class SlowquerySettings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix=PREFIX, env_file=None, extra="forbid", frozen=True, hide_input_in_errors=True
    )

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

    @field_validator("store_url", "explain_url")
    @classmethod
    def _names_a_postgres(cls, url: SecretStr | None, info: ValidationInfo) -> SecretStr | None:
        if url is not None:
            try:
                normalise_store_url(url.get_secret_value())
            except ValueError as exc:  # its message names the scheme, never the URL
                raise ValueError(str(exc).replace("store_url", str(info.field_name))) from None
        return url

    def rule_settings(self) -> RuleSettings:
        return RuleSettings(**{name: getattr(self, name) for name in RuleSettings.model_fields})

    def verify_settings(self) -> VerifySettings:
        return VerifySettings(
            enabled=self.verify_enabled,
            min_cost_reduction=self.verify_min_cost_reduction,
            min_baseline_cost=self.verify_min_baseline_cost,
            max_candidates=self.verify_max_candidates,
            low_cardinality_fraction=self.low_cardinality_fraction,
        )


def _without_values(exc: ValidationError, prefix: str = "") -> ValueError:
    """The error in words. pydantic's own keeps each rejected value in ``errors()``."""
    problems = []
    for error in exc.errors(include_url=False, include_input=False, include_context=False):
        field = str(error["loc"][0]) if error["loc"] else "settings"
        problems.append(f"{(prefix + field).upper() if prefix else field}: {error['msg']}")
    return ValueError("; ".join(problems))


def from_environment[S: BaseSettings](model: type[S]) -> S:
    """The settings the environment gives ``model``.

    Raises:
        ValueError: a variable is missing or invalid. The message names it, never its value.
    """
    try:
        return model()
    except ValidationError as exc:
        raise _without_values(exc, str(model.model_config.get("env_prefix", ""))) from None


def load_settings() -> SlowquerySettings:
    return from_environment(SlowquerySettings)


def effective_settings(
    given: SlowquerySettings | None, explicit: Mapping[str, object]
) -> SlowquerySettings:
    """``explicit`` arguments over ``given`` over the environment. ``None`` means not passed."""
    base = load_settings() if given is None else given
    values = {name: getattr(base, name) for name in SlowquerySettings.model_fields}
    values |= {name: value for name, value in explicit.items() if value is not None}
    try:
        return SlowquerySettings.model_validate(values)
    except ValidationError as exc:
        raise _without_values(exc) from None


def unknown_variables(*others: type[BaseSettings]) -> list[str]:
    """``SLOWQUERY_*`` names that set nothing: pydantic-settings ignores a misspelled one."""
    models: tuple[type[BaseSettings], ...] = (SlowquerySettings, *others)
    known = {
        f"{model.model_config.get('env_prefix', '')}{field}".upper()
        for model in models
        for field in model.model_fields
    }
    return sorted(
        name for name in os.environ if name.upper().startswith(PREFIX) and name.upper() not in known
    )
