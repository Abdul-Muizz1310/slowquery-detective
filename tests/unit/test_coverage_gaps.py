"""Tests targeting every remaining uncovered line to reach 100% coverage.

Each section corresponds to one source file, with comments mapping each
test to the specific uncovered line(s) it exercises.
"""

from __future__ import annotations

from unittest.mock import MagicMock

import httpx
import pytest
import respx
from pydantic import SecretStr

import slowquery_detective.llm_explainer as llm_module
from slowquery_detective.llm_explainer import LlmConfig
from slowquery_detective.llm_explainer import explain as llm_explain

FID = "abcdef0123456789"


# =========================================================================
# llm_explainer.py — lines 68, 182-184, 192, 197-199
# =========================================================================


def test_llm_config_temperature_cap_validator_raises():
    """Line 68: call the validator directly to trigger the raise."""
    with pytest.raises(ValueError, match="temperature must not exceed 0.3"):
        LlmConfig._temperature_cap(0.5)


def test_llm_config_temperature_cap_validator_passes():
    """Line 69: call the validator directly when value is valid."""
    result = LlmConfig._temperature_cap(0.2)
    assert result == 0.2


@pytest.fixture(autouse=True)
def _reset_llm_cooldown():
    llm_module._COOLDOWN.clear()


@respx.mock
async def test_llm_http_error_is_retriable():
    """Lines 182-184: httpx.HTTPError triggers retry."""
    BASE = "https://openrouter.ai/api/v1"
    route = respx.post(f"{BASE}/chat/completions")

    # First call: HTTPError (generic), second call: success
    import json

    body = {
        "choices": [
            {
                "message": {
                    "content": json.dumps(
                        {
                            "diagnosis": "test",
                            "suggestion": "CREATE INDEX IF NOT EXISTS ix_t_c ON t(c);",
                            "confidence": 0.8,
                            "kind": "index",
                        }
                    )
                }
            }
        ]
    }
    route.side_effect = [
        httpx.HTTPStatusError("err", request=MagicMock(), response=MagicMock()),
        httpx.Response(200, json=body),
    ]
    cfg = LlmConfig(
        enabled=True,
        api_key=SecretStr("k"),
        model_primary="m1",
        model_fast="m2",
        model_fallback="m3",
    )
    s = await llm_explain(
        "SELECT 1",
        {"Plan": {}},
        config=cfg,
        fingerprint_id=FID,
        now=0.0,
    )
    assert s is not None
    assert route.call_count == 2


@respx.mock
async def test_llm_non_200_4xx_is_retriable_across_cascade():
    """A non-401 4xx (e.g. 403) is retriable so the cascade tries every model.

    (Audit REL-1: previously a single 4xx on the primary aborted the whole
    PRIMARY->FAST->FALLBACK cascade — this asserts the corrected behavior.)
    """
    BASE = "https://openrouter.ai/api/v1"
    route = respx.post(f"{BASE}/chat/completions").mock(return_value=httpx.Response(403))
    cfg = LlmConfig(
        enabled=True,
        api_key=SecretStr("k"),
        model_primary="m1",
        model_fast="m2",
        model_fallback="m3",
    )
    s = await llm_explain(
        "SELECT 1",
        {"Plan": {}},
        config=cfg,
        fingerprint_id=FID,
        now=0.0,
    )
    assert s is None
    # 403 is retriable, so all three models are attempted before giving up.
    assert route.call_count == 3


@respx.mock
async def test_llm_malformed_response_structure():
    """Lines 197-199: payload missing choices/message/content keys."""
    BASE = "https://openrouter.ai/api/v1"
    respx.post(f"{BASE}/chat/completions").mock(
        return_value=httpx.Response(200, json={"wrong_key": "data"})
    )
    cfg = LlmConfig(
        enabled=True,
        api_key=SecretStr("k"),
        model_primary="m1",
        model_fast="m2",
        model_fallback="m3",
    )
    s = await llm_explain(
        "SELECT 1",
        {"Plan": {}},
        config=cfg,
        fingerprint_id=FID,
        now=0.0,
    )
    assert s is None
