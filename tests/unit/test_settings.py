"""Spec 08 section 5: ``SlowquerySettings`` and ``.env.example`` (API-09, API-11, API-12)."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

import pytest
from pydantic import SecretStr, ValidationError

from slowquery_detective.explain import ExplainOptions
from slowquery_detective.llm_config import LlmConfig
from slowquery_detective.settings import SlowquerySettings, load_settings, unknown_variables

ROOT = Path(__file__).resolve().parents[2]
ROW = re.compile(
    r"^\| `(SLOWQUERY_[A-Z0-9_]+)` \| `(\w+)` \| ([^|]+(?:\\\|[^|]+)?) \| ([^|]+) \| ", re.M
)


def spec_table() -> dict[str, tuple[str, str]]:
    """``{variable: (field, default)}`` as section 5 lists them."""
    text = (ROOT / "docs" / "specs" / "08-v0.3.md").read_text(encoding="utf-8")
    section = text.split("## 5. Settings")[1].split("\n## ")[0]
    return {m[1]: (m[2], m[4].strip().strip("`")) for m in ROW.finditer(section)}


@pytest.fixture(autouse=True)
def no_variables(monkeypatch: pytest.MonkeyPatch) -> None:
    import os

    for name in list(os.environ):
        if name.upper().startswith("SLOWQUERY_"):
            monkeypatch.delenv(name)


def test_the_fields_and_defaults_are_those_of_the_spec() -> None:
    table = spec_table()
    assert len(table) == 27
    fields = SlowquerySettings.model_fields
    assert {name: f"SLOWQUERY_{name.upper()}" for name in fields} == {
        field: variable for variable, (field, _) in table.items()
    }
    settings = SlowquerySettings()
    for field, default in table.values():
        value = getattr(settings, field)
        if default == "unset":
            assert value is None, field
        elif isinstance(value, bool):
            assert value is (default == "true"), field
        else:
            assert value == type(value)(default), field


@pytest.mark.parametrize(
    ("field", "good", "bad"),
    [
        ("threshold_ms", (1, 600_000), (0, 600_001)),
        ("sample_rate", (0.0, 1.0), (-0.01, 1.01, float("nan"))),
        ("retention_s", (60, 31_536_000), (59, 31_536_001)),
        ("flush_interval_s", (0.5, 60.0), (0.4, 60.1)),
        ("max_request_ids_per_flush", (1, 10_000), (0, 10_001)),
        ("explain_statement_timeout_ms", (100, 30_000), (99, 30_001)),
        ("explain_lock_timeout_ms", (10, 10_000), (9, 10_001)),
        ("explain_job_timeout_s", (1.0, 60.0), (0.9, 60.1)),
        ("explain_cooldown_s", (1.0, 86_400.0), (0.9, 86_401.0)),
        ("explain_queue_size", (1, 4_096), (0, 4_097)),
        ("verify_min_cost_reduction", (0.05, 0.95), (0.04, 0.96)),
        ("verify_min_baseline_cost", (0.0, 1e12), (-1.0, 1.1e12)),
        ("verify_max_candidates", (1, 10), (0, 11)),
        ("seq_scan_min_table_rows", (1, 10**12), (0, 10**12 + 1)),
        ("seq_scan_max_selectivity", (0.000001, 0.5), (0.0, 0.51)),
        ("low_cardinality_fraction", (0.001, 1.0), (0.0, 1.1)),
        ("sort_min_cost", (0.0, 1e12), (-0.1, 1.1e12)),
        ("select_star_min_columns", (1, 1_600), (0, 1_601)),
        ("n_plus_one_min_calls", (2, 10_000), (1, 10_001)),
        ("mount_path", ("/x", "/a/b-c.d~e"), ("", "/", "x", "/x/", "/a//b", "/a b", "/x\n")),
        ("store_url", ("postgres://h/d", "postgresql+psycopg://h/d"), ("mysql://h/d", "", "x")),
        ("explain_url", ("postgresql://h/d", "postgresql+asyncpg://h/d"), ("sqlite://", "h/d")),
    ],
)
def test_the_bounds(field: str, good: tuple[Any, ...], bad: tuple[Any, ...]) -> None:
    for value in good:
        SlowquerySettings(**{field: value})
    for value in bad:
        with pytest.raises(ValidationError):
            SlowquerySettings(**{field: value})


def test_API_09_the_environment_sets_a_field(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SLOWQUERY_THRESHOLD_MS", "250")
    monkeypatch.setenv("SLOWQUERY_ENABLED", "false")
    settings = SlowquerySettings()
    assert (settings.threshold_ms, settings.enabled) == (250, False)
    assert SlowquerySettings(threshold_ms=5).threshold_ms == 5


@pytest.mark.parametrize(
    ("variable", "value"),
    [
        ("SLOWQUERY_THRESHOLD_MS", "zqabc"),
        ("SLOWQUERY_STORE_URL", "mysql://u:zqpass@h/d"),
        ("SLOWQUERY_STORE_URL", "postgresql://user:zqpass"),
        ("SLOWQUERY_EXPLAIN_URL", "postgresql://user:zqpass"),
        ("SLOWQUERY_MOUNT_PATH", "zqpath"),
        ("SLOWQUERY_SAMPLE_RATE", "17.25"),
    ],
)
def test_API_11_a_bad_variable_is_named_without_its_value(
    monkeypatch: pytest.MonkeyPatch, variable: str, value: str
) -> None:
    monkeypatch.setenv(variable, value)
    with pytest.raises(ValueError, match=variable) as caught:
        load_settings()
    shown = str(caught.value) + repr(caught.value)
    assert value not in shown and "zq" not in shown
    assert caught.value.__cause__ is None and caught.value.__suppress_context__
    if value.startswith("mysql"):
        assert "'mysql'" in shown  # the scheme says what is wrong


def test_API_12_unknown_variables(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SLOWQUERY_THRESHHOLD_MS", "5")
    monkeypatch.setenv("SLOWQUERY_THRESHOLD_MS", "5")
    monkeypatch.setenv("slowquery_sample_rate", "0.5")
    monkeypatch.setenv("SLOWQUERY_LLM_API_KEY", "k")
    monkeypatch.setenv("SLOWQUERY_LLM_MODELL", "m")
    monkeypatch.setenv("slowquery_retention", "60")
    monkeypatch.setenv("OTHER_THING", "1")
    assert unknown_variables(LlmConfig) == [
        "SLOWQUERY_LLM_MODELL",
        "SLOWQUERY_THRESHHOLD_MS",
        "slowquery_retention",
    ]


def test_no_dotenv_file_is_ever_read_and_nothing_changes_later() -> None:
    assert SlowquerySettings.model_config.get("env_file") is None
    with pytest.raises(ValidationError):
        SlowquerySettings().threshold_ms = 5  # type: ignore[misc]
    with pytest.raises(ValidationError):
        SlowquerySettings(threshhold_ms=5)  # type: ignore[call-arg]


def test_a_url_shows_in_no_repr() -> None:
    settings = SlowquerySettings(
        store_url=SecretStr("postgres://u:zqpass@h/d"), explain_url=SecretStr("postgres://zqhost/d")
    )
    assert "zq" not in repr(settings) + str(settings) + str(settings.model_dump())


def test_the_settings_reach_each_part() -> None:
    settings = SlowquerySettings(
        explain_enabled=False,
        explain_url=SecretStr("postgres://h/d"),
        explain_statement_timeout_ms=101,
        explain_lock_timeout_ms=102,
        explain_job_timeout_s=3.0,
        explain_cooldown_s=4.0,
        explain_queue_size=5,
        verify_enabled=False,
        verify_min_cost_reduction=0.6,
        verify_min_baseline_cost=7.0,
        verify_max_candidates=8,
        seq_scan_min_table_rows=9,
        seq_scan_max_selectivity=0.1,
        low_cardinality_fraction=0.11,
        sort_min_cost=12.0,
        select_star_min_columns=13,
        n_plus_one_min_calls=14,
    )
    assert ExplainOptions.of(settings) == ExplainOptions(
        enabled=False,
        url="postgres://h/d",
        statement_timeout_ms=101,
        lock_timeout_ms=102,
        job_timeout_s=3.0,
        cooldown_s=4.0,
        queue_size=5,
    )
    assert settings.verify_settings().model_dump() == {
        "enabled": False,
        "min_cost_reduction": 0.6,
        "min_baseline_cost": 7.0,
        "max_candidates": 8,
        "low_cardinality_fraction": 0.11,
    }
    assert settings.rule_settings().model_dump() == {
        "seq_scan_min_table_rows": 9,
        "seq_scan_max_selectivity": 0.1,
        "low_cardinality_fraction": 0.11,
        "sort_min_cost": 12.0,
        "select_star_min_columns": 13,
        "n_plus_one_min_calls": 14,
    }


def test_the_example_file_lists_every_variable_with_its_default() -> None:
    lines = (ROOT / ".env.example").read_text(encoding="utf-8").splitlines()
    listed = {
        m[1]: (m[2], lines[i - 1])
        for i, line in enumerate(lines)
        if (m := re.fullmatch(r"#?(SLOWQUERY_\w+)=(.*)", line))
    }
    assert not [line for line in lines if re.match(r"#?(LLM_|OPENROUTER_)", line)]
    llm = {f"SLOWQUERY_LLM_{name.upper()}": f for name, f in LlmConfig.model_fields.items()}
    assert set(listed) == set(spec_table()) | set(llm)
    for variable, field in llm.items():
        value, above = listed[variable]
        default = "" if field.is_required() else field.default
        assert type(default)(value) == default if value else default == "", variable
        assert above.startswith("# ") and len(above) > 10, variable
    for variable, (_, default) in spec_table().items():
        value, above = listed[variable]
        assert value == ("" if default == "unset" else default), variable
        assert above.startswith("# ") and len(above) > 10, f"{variable} has no line of meaning"
