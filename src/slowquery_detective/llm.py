"""The model fallback: ask OpenRouter when no rule finds an index (spec 08, section 17).

The ``[llm]`` extra, off by default, and the only module that imports httpx. The
request holds canonical SQL and a scrubbed plan, never a literal. A reply is
data: an index is read into a candidate, checked against the catalog and
rendered by this library, so no text of the model ever reaches a database.

Nothing here raises. A failure is logged by its class, once a minute, and the
API key is in no record.

Internal: not part of the public API.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from collections.abc import Callable
from importlib import resources
from typing import Annotated, Any, Final

import httpx
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from slowquery_detective.core.catalog import CatalogFacts, RelationFacts
from slowquery_detective.core.ddl import DdlCheckError, IndexCandidate, read_create_index
from slowquery_detective.core.fingerprint import Fingerprint
from slowquery_detective.core.query import ParsedQuery
from slowquery_detective.core.rules.base import Suggestion, SuggestionKind
from slowquery_detective.core.rules.compose import indexable, is_immutable
from slowquery_detective.explain import Cooldowns
from slowquery_detective.llm_config import LlmConfig
from slowquery_detective.logs import RateLimitedLog

__all__: list[str] = []

_LOG = logging.getLogger("slowquery_detective.llm")

RULE_NAME: Final = "llm_fallback"
MAX_COOLDOWNS: Final = 2_048
MAX_RATIONALE_CHARS: Final = 1_000
MAX_INDEX_CHARS: Final = 2_000  # reading it is CPU work on the event loop (H3)
_HOUR_S: Final = 3_600


class _Answer(BaseModel):
    """The JSON object a model must return."""

    model_config = ConfigDict(strict=True)

    diagnosis: Annotated[str, Field(min_length=1, max_length=4_000)]
    suggestion: str | None
    confidence: Annotated[float, Field(ge=0.0, le=1.0)]
    kind: SuggestionKind


class _Message(BaseModel):
    content: str


class _Choice(BaseModel):
    message: _Message


class _Completion(BaseModel):
    choices: Annotated[list[_Choice], Field(min_length=1)]


class _NoAnswerError(Exception):
    """The cascade ends here: another model would not do better."""


def _belongs(relation: RelationFacts, query: ParsedQuery) -> bool:
    return any(
        table.name == relation.name and table.schema_name in (None, relation.schema_name)
        for table in query.tables
    )


def read_index(text: str, query: ParsedQuery | None, catalog: CatalogFacts) -> IndexCandidate:
    """The index a model proposes, when the statement's own tables can have it.

    Raises:
        DdlCheckError: it is no plain btree index, or names a table, a column or
            a function that the statement or the catalog does not know.
    """
    for relation in catalog.relations if query is not None else ():
        if query is None or not _belongs(relation, query):
            continue
        # A table without a schema is the statement's table of that name.
        candidate = read_create_index(text, default_schema=relation.schema_name)
        if (candidate.schema_name, candidate.table) != (relation.schema_name, relation.name):
            continue
        for key in candidate.keys:
            if key.column not in indexable(relation):
                raise DdlCheckError("the index has a key that is no indexable column")
            if key.function is not None and not is_immutable(
                catalog, relation, key.column, key.function
            ):
                raise DdlCheckError("the index calls a function that is not immutable")
        return candidate
    raise DdlCheckError("the index is on no table of the statement")


class ModelFallback:
    """One install's access to its models: the client, the hourly budget and the cooldowns."""

    def __init__(
        self,
        config: LlmConfig,
        *,
        now: Callable[[], float] = time.monotonic,
        wall_clock: Callable[[], float] = time.time,
    ) -> None:
        self._config = config
        self._wall_clock = wall_clock
        self._log = RateLimitedLog(_LOG, now=now)
        self._client: httpx.AsyncClient | None = None
        self._prompt = (
            resources.files("slowquery_detective")
            .joinpath("prompts", "llm_explain.md")
            .read_text(encoding="utf-8")
        )
        self.cooldowns = Cooldowns(config.cooldown_s, MAX_COOLDOWNS, now=now)
        self.discarded = 0  # index replies that failed a check
        self._hour = 0
        self._calls = 0

    # -- the client: one per lifespan, so a cascade makes one TLS handshake ----

    @property
    def closed(self) -> bool:
        return self._client is None

    async def aclose(self) -> None:
        client, self._client = self._client, None
        if client is not None:
            await client.aclose()

    # -- the budget ------------------------------------------------------------

    @property
    def calls_per_hour(self) -> int:
        return self._config.calls_per_hour

    @property
    def calls_this_hour(self) -> int:
        """HTTP requests since the last full hour, UTC."""
        return self._calls if self._hour == int(self._wall_clock() // _HOUR_S) else 0

    def _spend(self) -> bool:
        """Count one request; ``False`` when the hour's budget is spent."""
        calls = self.calls_this_hour
        if calls >= self.calls_per_hour:
            return False
        self._hour, self._calls = int(self._wall_clock() // _HOUR_S), calls + 1
        return True

    # -- asking ----------------------------------------------------------------

    async def suggest(
        self, fp: Fingerprint, plan: dict[str, Any], catalog: CatalogFacts
    ) -> Suggestion | None:
        """Ask the models in order; ``None`` when none may be asked or has an answer."""
        if self.cooldowns.active(fp.id) or self.calls_this_hour >= self.calls_per_hour:
            return None
        self.cooldowns.start(fp.id)
        try:
            async with asyncio.timeout(self._config.deadline_s):
                content = await self._cascade(fp, plan)
        except TimeoutError:
            self._log.warning("slowquery_detective.llm.deadline_exceeded")
            return None
        except _NoAnswerError:
            return None
        return None if content is None else self._read(content, fp, catalog)

    async def _cascade(self, fp: Fingerprint, plan: dict[str, Any]) -> str | None:
        for model in self._config.models:
            if not self._spend():
                break
            content = await self._ask(model, fp, plan)
            if content is not None:
                return content
        self._log.warning("slowquery_detective.llm.no_answer")
        return None

    async def _ask(self, model: str, fp: Fingerprint, plan: dict[str, Any]) -> str | None:
        """One HTTP request. ``None`` hands over to the next model."""
        if self._client is None:
            self._client = httpx.AsyncClient()
        statement = f"Canonical SQL:\n{fp.canonical_sql}\n\nPlan JSON:\n{json.dumps(plan)}"
        try:
            response = await self._client.post(
                f"{str(self._config.base_url).rstrip('/')}/chat/completions",
                headers={"Authorization": f"Bearer {self._config.api_key.get_secret_value()}"},
                json={
                    "model": model,
                    "temperature": self._config.temperature,
                    "response_format": {"type": "json_object"},
                    "messages": [
                        {"role": "system", "content": self._prompt},
                        {"role": "user", "content": statement},
                    ],
                },
                timeout=self._config.per_model_timeout_s,
            )
        except httpx.HTTPError as exc:  # its message can quote the request
            self._log.warning(
                "slowquery_detective.llm.request_failed",
                key=model,
                extra={"model": model, "error": type(exc).__name__},
            )
            return None
        if response.status_code == 401:
            self._log.error("slowquery_detective.llm.unauthorized")
            raise _NoAnswerError
        if response.status_code != 200:
            self._log.warning(
                "slowquery_detective.llm.request_failed",
                key=model,
                extra={"model": model, "status": response.status_code},
            )
            return None
        try:
            return _Completion.model_validate_json(response.content).choices[0].message.content
        except ValidationError:
            self._log.warning("slowquery_detective.llm.unusable_reply", key=model)
            raise _NoAnswerError from None

    # -- reading ---------------------------------------------------------------

    def _read(self, content: str, fp: Fingerprint, catalog: CatalogFacts) -> Suggestion | None:
        try:
            answer = _Answer.model_validate_json(content)
        except ValidationError:
            self._log.warning("slowquery_detective.llm.unusable_reply")
            return None
        if answer.confidence < self._config.min_confidence:
            return None
        index = None
        if answer.kind == "index":
            try:
                text = answer.suggestion or ""
                if len(text) > MAX_INDEX_CHARS:
                    raise DdlCheckError("the text is too long for an index")
                index = read_index(text, fp.query, catalog)
            except DdlCheckError:
                self.discarded += 1
                self._log.warning("slowquery_detective.llm.index_discarded")
                return None
        elif answer.suggestion is None:
            return None
        rationale = answer.diagnosis.replace("\x00", "")  # Postgres keeps no NUL in a text
        if len(rationale) > MAX_RATIONALE_CHARS:
            rationale = rationale[: MAX_RATIONALE_CHARS - 3] + "..."
        return Suggestion(
            kind=answer.kind,
            rule_name=RULE_NAME,
            source="llm",
            rationale=rationale,
            confidence=answer.confidence,
            index=index,
        )
