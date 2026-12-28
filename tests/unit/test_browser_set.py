"""PK-18: ``showcase/browser-set.json`` is what the wheels' metadata says (spec 08, section 19.6)."""

from __future__ import annotations

import json
from importlib import metadata
from pathlib import Path

import browser_set
import pytest

ROOT = Path(__file__).resolve().parents[2]
FILE = ROOT / "showcase" / "browser-set.json"
PINS = json.loads((ROOT / "showcase" / "runtime-pins.json").read_text(encoding="utf-8"))

pinned = pytest.mark.skipif(
    any(metadata.version(name) != version for name, version in PINS["engines"].items()),
    reason="the set is that of the pinned versions; this lane installs others",
)


@pinned
def test_PK_18_the_file_is_the_scripts_output() -> None:
    assert FILE.read_bytes() == browser_set.render()
    packages = json.loads(FILE.read_text(encoding="utf-8"))["packages"]
    assert packages == sorted(packages)
    assert {"pydantic", "pydantic-core", "sqlglot"} <= set(packages)


@pinned
def test_the_check_flag_reports_drift(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    assert browser_set.main(["--check"]) == 0
    stale = tmp_path / "browser-set.json"
    stale.write_text('{"packages": []}')
    monkeypatch.setattr(browser_set, "TARGET", stale)
    assert browser_set.main(["--check"]) == 1
    assert "browser-set.json" in capsys.readouterr().err
    assert browser_set.main([]) == 0
    assert stale.read_bytes() == FILE.read_bytes()


def test_the_closure_follows_markers_and_leaves_extras(monkeypatch: pytest.MonkeyPatch) -> None:
    tree = {
        "pydantic": [
            "Pydantic_Core==2.0",
            'email-validator>=2; extra == "email"',
            'tzdata; platform_system == "Windows"',
        ],
        "pydantic-core": ["typing.extensions>=4", 'only-native; sys_platform != "emscripten"'],
        "sqlglot": ['only-browser; sys_platform == "emscripten" and platform_machine == "wasm32"'],
        "typing-extensions": ['old; python_version < "3.13"'],
        "only-browser": ["pydantic"],  # a cycle ends
    }
    monkeypatch.setattr(browser_set.metadata, "requires", lambda name: tree[name])
    assert browser_set.closure(["pydantic", "sqlglot"]) == [
        "only-browser",
        "pydantic",
        "pydantic-core",
        "sqlglot",
        "typing-extensions",
    ]


def test_other_versions_than_the_pins_are_refused(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(browser_set.metadata, "version", lambda name: "0.0.1")
    with pytest.raises(SystemExit, match="pydantic"):
        browser_set.render()
