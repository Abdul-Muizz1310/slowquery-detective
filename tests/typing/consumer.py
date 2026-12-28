"""A typed consumer of the public API, checked with ``mypy --strict`` in CI (PK-13).

It is never executed: it fails the lint job when a public name loses its type.
"""

from __future__ import annotations

from typing import assert_type

import slowquery_detective
from slowquery_detective import current_request_id, request_scope, trust_current_request


def library_version() -> str:
    assert_type(slowquery_detective.__version__, str)
    return slowquery_detective.__version__


def charged_request() -> str | None:
    assert_type(current_request_id(), str | None)
    return current_request_id()


def trust_caller() -> bool:
    assert_type(trust_current_request(), bool)
    return trust_current_request()


def run_job(request_id: str) -> str | None:
    with request_scope(request_id) as scope:
        assert_type(scope, request_scope)
        return charged_request()


async def run_async_job(request_id: str) -> str | None:
    async with request_scope(request_id) as scope:
        assert_type(scope, request_scope)
        return charged_request()
