"""slowquery-detective — catch slow Postgres queries, suggest fixes.

Public surface::

    from slowquery_detective import install

    install(app, engine, service="paper-trail",
            store_url=DATABASE_URL, authorize=verify_platform_token,
            trust_request=lambda request: request.state.principal == "bastion")

Importing this module loads only the standard library, ``errors`` and
``tagging``. Every other public name loads on first attribute access
(PEP 562), so ``import slowquery_detective`` works without FastAPI,
SQLAlchemy's engine layer or httpx. See ``docs/specs/08-v0.3.md`` section 4.1.
"""

from __future__ import annotations

import logging as _logging
from importlib import import_module as _import_module
from importlib import metadata as _metadata
from typing import TYPE_CHECKING

from slowquery_detective.errors import MissingExtraError
from slowquery_detective.tagging import current_request_id, request_scope, trust_current_request

if TYPE_CHECKING:
    from slowquery_detective.core import Rule, RuleContext, Suggestion, default_rules
    from slowquery_detective.core.schemas import QueryDetail, QueryRow, SuggestionOut
    from slowquery_detective.detective import Detective
    from slowquery_detective.fastapi import install
    from slowquery_detective.llm_explainer import LlmConfig
    from slowquery_detective.pg_store import PostgresStoreWriter
    from slowquery_detective.settings import SlowquerySettings
    from slowquery_detective.store import InMemoryStoreWriter, StoreWriter

try:
    __version__ = _metadata.version("slowquery-detective")
except _metadata.PackageNotFoundError:
    __version__ = "0+unknown"

# A library adds a NullHandler and leaves handler choice to the host.
_logging.getLogger("slowquery_detective").addHandler(_logging.NullHandler())

# name -> module that defines it (loaded on first access)
_LAZY: dict[str, str] = {
    "Detective": "slowquery_detective.detective",
    "InMemoryStoreWriter": "slowquery_detective.store",
    "LlmConfig": "slowquery_detective.llm_explainer",
    "PostgresStoreWriter": "slowquery_detective.pg_store",
    "QueryDetail": "slowquery_detective.core.schemas",
    "QueryRow": "slowquery_detective.core.schemas",
    "Rule": "slowquery_detective.core",
    "RuleContext": "slowquery_detective.core",
    "SlowquerySettings": "slowquery_detective.settings",
    "StoreWriter": "slowquery_detective.store",
    "Suggestion": "slowquery_detective.core",
    "SuggestionOut": "slowquery_detective.core.schemas",
    "default_rules": "slowquery_detective.core",
    "install": "slowquery_detective.fastapi",
}
_FASTAPI_EXTRA_MODULES = frozenset({"fastapi", "starlette", "httpx"})

__all__ = [
    "Detective",
    "InMemoryStoreWriter",
    "LlmConfig",
    "MissingExtraError",
    "PostgresStoreWriter",
    "QueryDetail",
    "QueryRow",
    "Rule",
    "RuleContext",
    "SlowquerySettings",
    "StoreWriter",
    "Suggestion",
    "SuggestionOut",
    "__version__",
    "current_request_id",
    "default_rules",
    "install",
    "request_scope",
    "trust_current_request",
]


def __getattr__(name: str) -> object:
    module_name = _LAZY.get(name)
    if module_name is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    try:
        value: object = getattr(_import_module(module_name), name)
    except ModuleNotFoundError as exc:
        if name == "install" and (exc.name or "").split(".")[0] in _FASTAPI_EXTRA_MODULES:
            raise MissingExtraError(
                "slowquery_detective.install needs the [fastapi] extra: "
                'pip install "slowquery-detective[fastapi]"'
            ) from exc
        raise
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    return sorted(set(globals()) | set(__all__))
