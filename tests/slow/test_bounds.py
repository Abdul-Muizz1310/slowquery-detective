"""BD-13 and BD-14: the event-loop bounds of spec 08 section 13.2, as published.

Runs in the nightly workflow. With ``SLOWQUERY_BOUNDS_REPORT`` set, the numbers go to
that file as JSON, also when a bound is broken.
"""

from __future__ import annotations

import importlib.util
import json
import os
import statistics
import sys
import time
from collections.abc import Iterator
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest

from slowquery_detective.core.fingerprint import clear_caches, fingerprint
from tests.b3_shapes import B3_SHAPES, MAX_RAW

pytestmark = pytest.mark.slow

B3_LIMIT_MS = 200.0
B3_CALLS = 5


@pytest.fixture(scope="module")
def bench() -> ModuleType:
    path = Path(__file__).resolve().parents[2] / "benchmarks" / "bench_detective.py"
    spec = importlib.util.spec_from_file_location("bench_detective_bounds", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def report(bench: ModuleType) -> Iterator[dict[str, Any]]:
    numbers: dict[str, Any] = {"environment": bench.environment(), "bounds": [], "b3": []}
    yield numbers
    if target := os.environ.get("SLOWQUERY_BOUNDS_REPORT"):
        Path(target).write_text(json.dumps(numbers, indent=2) + "\n", encoding="utf-8")


def test_BD_13_the_other_bounds_hold(bench: ModuleType, report: dict[str, Any]) -> None:
    results = bench.measure_bounds()
    report["bounds"] = [r._asdict() for r in results]
    assert [(r.bound, r.limit_ms, r.runs) for r in results] == [
        ("B1", 0.010, 10_000),
        ("B2", 10.0, 50),
        ("B4", 250.0, 5),
        ("B5", 50.0, 5),
    ]
    assert [r for r in results if r.median_ms > r.limit_ms] == []


def test_BD_13_the_report_names_its_environment(bench: ModuleType) -> None:
    environment = bench.environment()
    assert set(environment) == {
        "python",
        "slowquery-detective",
        "sqlglot",
        "sqlalchemy",
        "cpu_model",
        "logical_cpus",
        "platform",
    }
    assert all(environment.values())
    printed = bench.format_environment(environment)
    assert all(str(value) in printed for value in environment.values())


def test_BD_14_every_shape_at_the_caps_within_200_ms(report: dict[str, Any]) -> None:
    for name, make in B3_SHAPES.items():
        statement = make(MAX_RAW)
        times = []
        for _ in range(B3_CALLS):
            clear_caches()
            start = time.perf_counter()
            fingerprint(statement)
            times.append((time.perf_counter() - start) * 1e3)
        report["b3"].append(
            {
                "shape": name,
                "median_ms": statistics.median(times),
                "p95_ms": statistics.quantiles(times, n=20, method="inclusive")[-1],
                "runs": B3_CALLS,
            }
        )
    assert [row for row in report["b3"] if row["median_ms"] > B3_LIMIT_MS] == []
