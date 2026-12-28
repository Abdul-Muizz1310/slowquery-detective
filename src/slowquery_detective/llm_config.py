"""``LlmConfig``: the ``SLOWQUERY_LLM_*`` variables (spec 08, section 17.1).

The switch is ``SLOWQUERY_LLM_ENABLED``, a field of ``SlowquerySettings``. No model
ships as a default: a free model of today is gone tomorrow, and a paid one costs money.
"""

from __future__ import annotations

import re
from typing import Annotated, Final

from pydantic import Field, HttpUrl, SecretStr, field_validator
from pydantic_settings import BaseSettings, NoDecode, SettingsConfigDict

__all__ = ["LlmConfig"]

_SLUG_RE: Final = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]*/[A-Za-z0-9][A-Za-z0-9._:-]*")


class LlmConfig(BaseSettings):
    """Which models to ask, and how often."""

    model_config = SettingsConfigDict(
        env_prefix="SLOWQUERY_LLM_",
        env_file=None,
        extra="forbid",
        frozen=True,
        hide_input_in_errors=True,
    )

    api_key: Annotated[SecretStr, Field(min_length=1)]
    models: Annotated[tuple[str, ...], NoDecode, Field(min_length=1, max_length=3)]
    base_url: HttpUrl = HttpUrl("https://openrouter.ai/api/v1")
    calls_per_hour: Annotated[int, Field(ge=1, le=100)] = 10
    cooldown_s: Annotated[float, Field(ge=60.0, le=86_400.0)] = 3_600.0
    per_model_timeout_s: Annotated[float, Field(ge=1.0, le=60.0)] = 15.0
    deadline_s: Annotated[float, Field(ge=1.0, le=120.0)] = 20.0
    temperature: Annotated[float, Field(ge=0.0, le=0.3)] = 0.1
    min_confidence: Annotated[float, Field(ge=0.0, le=1.0)] = 0.4

    @field_validator("models", mode="before")
    @classmethod
    def _split(cls, value: object) -> object:
        """``a/one, b/two`` in the environment."""
        if isinstance(value, str):
            return tuple(slug.strip() for slug in value.split(",") if slug.strip())
        return value

    @field_validator("models")
    @classmethod
    def _are_slugs(cls, models: tuple[str, ...]) -> tuple[str, ...]:
        if not all(_SLUG_RE.fullmatch(slug) for slug in models):
            raise ValueError("each model must be a slug such as vendor/model")
        if len(set(models)) < len(models):
            raise ValueError("a model is named twice")
        return models

    @field_validator("base_url")
    @classmethod
    def _is_https(cls, url: HttpUrl) -> HttpUrl:
        if url.scheme != "https":
            raise ValueError("the address must use https: the key travels with each request")
        return url
