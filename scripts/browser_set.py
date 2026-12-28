"""Write ``showcase/browser-set.json``: every package a browser needs beside this one.

The set is ``pydantic``, ``sqlglot`` and what their wheels require, without
extras, under the markers of Pyodide. It is read from the metadata of the
installed packages, which must be the pinned versions. No network.

    uv run python scripts/browser_set.py            # write the file
    uv run python scripts/browser_set.py --check    # exit 1 when it is out of date
"""

from __future__ import annotations

import json
import sys
from collections.abc import Iterable, Sequence
from importlib import metadata
from pathlib import Path
from typing import Final

from bundle_json import validate_pins, write_rule5
from packaging.requirements import Requirement
from packaging.utils import canonicalize_name

ROOT: Final = Path(__file__).resolve().parents[1]
PINS: Final = ROOT / "showcase" / "runtime-pins.json"
TARGET = ROOT / "showcase" / "browser-set.json"

# Pyodide 314.0.8: its lock file says Python 3.14.2, emscripten 5.0.3 and wasm32.
PYODIDE_MARKERS: Final = {
    "implementation_name": "cpython",
    "implementation_version": "3.14.2",
    "os_name": "posix",
    "platform_machine": "wasm32",
    "platform_python_implementation": "CPython",
    "platform_release": "5.0.3",
    "platform_system": "Emscripten",
    "python_full_version": "3.14.2",
    "python_version": "3.14",
    "sys_platform": "emscripten",
}


def closure(roots: Iterable[str]) -> list[str]:
    """``roots`` and all they require in a browser, by normalized name, sorted."""
    found: set[str] = set()
    waiting = [str(canonicalize_name(name)) for name in roots]
    while waiting:
        name = waiting.pop()
        if name in found:
            continue
        found.add(name)
        for line in metadata.requires(name) or ():
            requirement = Requirement(line)
            marker = requirement.marker
            if marker is None or marker.evaluate({**PYODIDE_MARKERS, "extra": ""}):
                waiting.append(str(canonicalize_name(requirement.name)))
    return sorted(found)


def render() -> bytes:
    pins = json.loads(PINS.read_text(encoding="utf-8"))
    validate_pins(pins)
    engines: dict[str, str] = pins["engines"]
    for name, version in engines.items():
        if metadata.version(name) != version:
            raise SystemExit(
                f"{name} {metadata.version(name)} is installed; the pins file names {version}"
            )
    return write_rule5({"packages": [*closure(engines)]})


def main(arguments: Sequence[str] | None = None) -> int:
    given = sys.argv[1:] if arguments is None else arguments
    if list(given) not in ([], ["--check"]):
        print(__doc__, file=sys.stderr)
        return 2
    content = render()
    if not given:
        TARGET.write_bytes(content)
        return 0
    if TARGET.read_bytes() == content:
        return 0
    print(f"{TARGET.name} is out of date: run scripts/browser_set.py", file=sys.stderr)
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
