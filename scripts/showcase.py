"""Build the evidence bundle of one release: the lab cases, run by the wheel itself.

Writes ``showcase-slowquery-detective-<version>.json`` beside the docs snapshot that
``docs_snapshot.py`` left in the same folder. Nothing is written unless every check passes. It
needs Docker, ``uv`` and the package index.

    SHOWCASE_CANARY=canary-3f9a7c1e-not-a-secret uv run python scripts/showcase.py \\
        --tag v0.3.0rc1 --commit "$(git rev-parse HEAD)" --built-at 2026-12-28T12:00:00Z \\
        --ci-run-url https://github.com/Abdul-Muizz1310/slowquery-detective/actions/runs/0

Three environments take part. This process checks and writes. ``lab_run.py`` runs the cases where
only the wheel and its extras are installed. The browser's replay runs where only the wheel and the
browser set are.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import platform
import re
import subprocess
import sys
import tempfile
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import AbstractContextManager, contextmanager
from pathlib import Path
from typing import Any, Final

import asyncpg
from bundle_json import (
    CANARY_VARIABLE,
    ENVELOPE_SCHEMA,
    LAB_LABEL,
    PACKAGE,
    REPOSITORIES,
    RUN_URL_RE,
    BundleError,
    check_files,
    check_parity,
    check_sizes,
    load_strict,
    scan,
    validate_envelope,
    validate_pins,
    write_rule5,
)
from lab_run import DSN_VARIABLE
from pydantic import JsonValue
from release_inputs import Release, failed, parser, release_of
from testcontainers.community.postgres import PostgresContainer
from testcontainers.core.image import DockerImage

from slowquery_detective.core.bundle import canonical_json

ROOT: Final = Path(__file__).resolve().parents[1]
BROWSER_API: Final = 1
_PLAN_FIELDS: Final = ("plan_before", "plan_after_create_index")
_LIBRARY_FIELDS: Final = (
    *_PLAN_FIELDS,
    "fingerprint",
    "catalog_facts",
    "rule_findings",
    "findings",
    "hypopg",
)
_NUMBER_RE: Final = re.compile(r"-?[0-9]+(\.[0-9]+)?")

# Runs where only the wheel and the browser set are installed. The inputs come on stdin.
_REPLAY: Final = """
import json, sys
from slowquery_detective.core.entry import replay_json, versions_json
inputs = json.load(sys.stdin)
json.dump([versions_json(), *map(replay_json, inputs)], sys.stdout)
"""


# ---------------------------------------------------------------------------
# What the recorded cases must satisfy beside the contract's own rules
# ---------------------------------------------------------------------------


def _texts(value: JsonValue) -> Iterator[str]:
    """Every key, and every string that is not a number in the contract's form."""
    if isinstance(value, str):
        if _NUMBER_RE.fullmatch(value) is None:
            yield value
    elif isinstance(value, dict):
        for key, item in value.items():
            yield key
            yield from _texts(item)
    elif isinstance(value, list):
        for item in value:
            yield from _texts(item)


def check_no_parameters(case: Mapping[str, Any]) -> None:
    """SH-05: no parameter value in anything that the library made.

    A number below 1,000 is looked for in the plans only: "25 times" in a rationale is no leak.
    """
    for parameter in case["parameters"]:
        value: str = parameter["value"]
        fields = _PLAN_FIELDS if value.isdigit() and len(value) < 4 else _LIBRARY_FIELDS
        pattern = re.compile(rf"(?<![\w$.]){re.escape(value)}(?!\w|\.\d)")
        for name in fields:
            if any(pattern.search(text) for text in _texts(case[name])):
                raise BundleError("SH-05", f"{case['id']}: {name} holds a parameter value")


def check_same(first: Sequence[Mapping[str, Any]], second: Sequence[Mapping[str, Any]]) -> None:
    """SH-06: two passes on fresh stores agree on everything but the timings."""
    if [case["id"] for case in first] != [case["id"] for case in second]:
        raise BundleError("SH-06", "the passes ran different cases")
    for one, other in zip(first, second, strict=True):
        for name in one:
            if name != "timings" and one[name] != other[name]:
                raise BundleError("SH-06", f"{one['id']}: {name} differs between the passes")


# ---------------------------------------------------------------------------
# The replay a browser will do (P-21, P-31)
# ---------------------------------------------------------------------------


def replay_input(case: Mapping[str, Any]) -> str:
    """The text the browser entry gets for a recorded case (contract 8.2)."""
    request = case["request"]
    return canonical_json(
        {
            "sql": case["sql"],
            "plan": case["plan_before"],
            "catalog_facts": case["catalog_facts"],
            "request_calls": None if request is None else request["calls"],
        }
    )


def check_replayed(case: Mapping[str, Any], text: str) -> None:
    """P-21: the entry's answer has the recorded fingerprint and findings, byte for byte."""
    answer = json.loads(text)
    if (answer["api"], answer["ok"]) != (BROWSER_API, True):
        raise BundleError("P-21", f"{case['id']}: {answer['error']}")
    live, recorded = (
        canonical_json({name: source[name] for name in ("fingerprint", "rule_findings")})
        for source in (answer, case)
    )
    if live != recorded:
        raise BundleError("P-21", f"{case['id']}: the wheel gives another result")


def check_versions(text: str, version: str, pins: Mapping[str, Any]) -> None:
    """P-31: the entry names this wheel and exactly the pinned engines."""
    answer = json.loads(text)
    expected = {
        "api": BROWSER_API,
        "ok": True,
        "error": None,
        "package": {"name": PACKAGE, "version": version},
        "engines": pins["engines"],
    }
    if answer != expected:
        raise BundleError("P-31", f"versions_json of the wheel: {canonical_json(answer)}")


def check_replay(python: Path, envelope: Mapping[str, Any], pins: Mapping[str, Any]) -> None:
    """Give every recorded case to the wheel in the browser's environment."""
    cases = envelope["payload"]["cases"]
    done = subprocess.run(
        [str(python), "-I", "-c", _REPLAY],
        input=json.dumps([replay_input(case) for case in cases]),
        capture_output=True,
        text=True,
    )
    if done.returncode != 0:
        raise BundleError("P-21", f"the entry does not run: {done.stderr.strip()[-400:]}")
    versions, *answers = json.loads(done.stdout)
    check_versions(versions, envelope["version"], pins)
    for case, answer in zip(cases, answers, strict=True):
        check_replayed(case, answer)


# ---------------------------------------------------------------------------
# Environments that hold the wheel
# ---------------------------------------------------------------------------


def _uv(*arguments: str) -> str:
    """Run uv apart from any active environment; its error text goes to this process's stderr."""
    env = {name: value for name, value in os.environ.items() if name != "VIRTUAL_ENV"}
    done = subprocess.run(
        ["uv", *arguments], cwd=ROOT, env=env, check=True, stdout=subprocess.PIPE, text=True
    )
    return done.stdout


def _environment(folder: Path) -> Path:
    _uv("venv", "--quiet", "--python", sys.executable, str(folder / "env"))
    return folder / "env" / "bin" / "python"


def _install(python: Path, *arguments: str) -> None:
    _uv("pip", "install", "--quiet", "--python", str(python), *arguments)


def _pinned(pins: Mapping[str, Any]) -> list[str]:
    return [f"{name}=={version}" for name, version in pins["engines"].items()]


def lab_environment(wheel: Path, pins: Mapping[str, Any], folder: Path) -> Path:
    """The wheel with its extras, the pinned engines, and what the harness itself imports.

    Everything but the engines has the version of the lock file.
    """
    python = _environment(folder)
    locked = folder / "locked.txt"
    exported = ("--frozen", "--no-hashes", "--no-emit-project", "--all-extras", "--no-header")
    locked.write_text(_uv("export", "--quiet", *exported), encoding="utf-8")
    harness = ("httpx", "markdown-it-py[linkify,plugins]")
    _install(python, "--constraints", str(locked), f"{wheel}[fastapi,postgres]", *harness)
    _install(python, *_pinned(pins))
    return python


def browser_environment(wheel: Path, pins: Mapping[str, Any], folder: Path) -> Path:
    """The packages a browser has, and the wheel without its requirements."""
    python = _environment(folder)
    listed = json.loads((ROOT / "showcase" / "browser-set.json").read_text(encoding="utf-8"))
    others = [name for name in listed["packages"] if name not in pins["engines"]]
    _install(python, *_pinned(pins), *others)
    _install(python, "--no-deps", str(wheel))
    return python


# ---------------------------------------------------------------------------
# The lab database
# ---------------------------------------------------------------------------


async def _load(server: str, lab: str) -> None:
    schema = (ROOT / "tests" / "lab" / "schema.sql").read_text(encoding="utf-8")
    for dsn, script in (
        (server, "CREATE DATABASE lab"),
        (lab, "CREATE EXTENSION hypopg"),
        (lab, schema),
    ):
        conn = await asyncpg.connect(dsn)
        try:
            await conn.execute(script)
        finally:
            await conn.close()


@contextmanager
def postgres() -> Iterator[str]:
    """Postgres 17 with HypoPG and the lab data, in a container; gives the DSN."""
    image = DockerImage(
        path=ROOT / "tests" / "docker" / "postgres-hypopg",
        tag="slowquery-test-postgres:17-hypopg",
        clean_up=False,  # the next run reuses the layers
        buildargs={"PG_MAJOR": "17"},
    )
    with image, PostgresContainer(str(image)) as container:
        server = container.get_connection_url(driver=None)
        lab = server.rsplit("/", 1)[0] + "/lab"
        asyncio.run(_load(server, lab))
        yield lab


def _run_lab(python: Path, dsn: str, release: Release, folder: Path) -> dict[str, Any]:
    """The evidence of both passes, from the environment that holds the wheel."""
    # Only the harness configures the library, and only the wheel is importable.
    env = {
        name: value
        for name, value in os.environ.items()
        if not name.startswith(("SLOWQUERY_", "PYTHON")) and name != "VIRTUAL_ENV"
    }
    evidence = folder / "evidence.json"
    done = subprocess.run(
        [
            *(str(python), str(ROOT / "scripts" / "lab_run.py"), "--version", release.version),
            *("--built-at", release.built_at, "--evidence", str(evidence)),
        ],
        cwd=folder,
        env=env | {DSN_VARIABLE: dsn},
    )
    if done.returncode != 0:
        raise BundleError("SH-01", "the lab run failed: see the lines above")
    value: dict[str, Any] = json.loads(evidence.read_bytes())
    return value


# ---------------------------------------------------------------------------
# The envelope
# ---------------------------------------------------------------------------


def _cpu_model() -> str:
    info = Path("/proc/cpuinfo")
    if info.exists():
        for line in info.read_text(encoding="utf-8").splitlines():
            if line.startswith("model name"):
                return line.split(":", 1)[1].strip()
    return platform.machine()


def machine_of(env: Mapping[str, str]) -> dict[str, JsonValue]:
    """Where the timings were taken. A run that is not on a hosted runner says so."""
    hosted = env.get("RUNNER_ENVIRONMENT") == "github-hosted"
    image = f"{env['ImageOS']}-{env['ImageVersion']}" if hosted else "none"
    return {
        "label": f"github-hosted {image}" if hosted else "local run",
        "os": platform.platform(),
        "cpu_model": _cpu_model(),
        "runner_image": image,
        "cores": os.cpu_count() or 1,
        "memory_mb": os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES") // 2**20,
    }


def _envelope(release: Release, run_url: str, evidence: Mapping[str, Any]) -> dict[str, JsonValue]:
    wheel = release.wheel.read_bytes()
    return {
        "schema": ENVELOPE_SCHEMA,
        "package": PACKAGE,
        "version": release.version,
        "tag": release.tag,
        "repository": REPOSITORIES[PACKAGE],
        "commit": release.commit,
        "ci_run_url": run_url,
        "built_at": release.built_at,
        "tools": {"python": evidence["python"], "uv": _uv("--version").split()[1]},
        "engines": evidence["engines"],
        "engine_settings": evidence["engine_settings"],
        "machine": machine_of(os.environ),
        "files": [
            {
                "path": release.wheel.name,
                "bytes": len(wheel),
                "sha256": hashlib.sha256(wheel).hexdigest(),
                "media_type": "application/zip",
            }
        ],
        "payload": {
            "kind": "slowquery",
            "library_version": release.version,
            "lab_label": LAB_LABEL,
            "cases": evidence["passes"][1],
        },
    }


def _snapshot_of(release: Release) -> bytes:
    """The docs snapshot of this release, scanned.

    Raises:
        BundleError: P-15 when it is missing or of another release, P-14 when the scan hits.
    """
    path = release.out / f"docs-{PACKAGE}-{release.version}.json"
    if not path.is_file():
        raise BundleError("P-15", f"{path.name} is missing: run docs_snapshot.py first")
    data = path.read_bytes()
    header: Any = load_strict(data)
    expected = {
        "package": PACKAGE,
        "version": release.version,
        "tag": release.tag,
        "commit": release.commit,
        "built_at": release.built_at,
    }
    for name, value in expected.items():
        if header.get(name) != value:
            raise BundleError("P-15", f"{path.name}: its {name} is not this release's")
    scan(data.decode(), os.environ)
    return data


def produce(
    release: Release, run_url: str, lab: Callable[[], AbstractContextManager[str]]
) -> bytes:
    """Run the cases and return the envelope as it is published, checked."""
    if not os.environ.get(CANARY_VARIABLE):
        raise BundleError("P-14", f"{CANARY_VARIABLE} is not set")
    if RUN_URL_RE.fullmatch(run_url) is None:
        raise BundleError("P-35", "ci_run_url")
    docs = _snapshot_of(release)
    pins: Any = load_strict((ROOT / "showcase" / "runtime-pins.json").read_bytes())
    validate_pins(pins)
    with tempfile.TemporaryDirectory(prefix="showcase-") as name:
        folder = Path(name)
        for part in ("lab", "browser"):
            (folder / part).mkdir()
        python = lab_environment(release.wheel.resolve(), pins, folder / "lab")
        with lab() as dsn:
            evidence = _run_lab(python, dsn, release, folder)
        check_same(*evidence["passes"])
        written = write_rule5(_envelope(release, run_url, evidence))
        envelope: Any = load_strict(written)
        validate_envelope(envelope)
        for case in envelope["payload"]["cases"]:
            check_no_parameters(case)
        check_files(envelope, {release.wheel.name: release.wheel.read_bytes()})
        check_parity(envelope, pins)
        check_sizes(written, docs)
        scan(written.decode(), os.environ)
        browser = browser_environment(release.wheel.resolve(), pins, folder / "browser")
        check_replay(browser, envelope, pins)
    return written


def default_run_url() -> str | None:
    """The address of the workflow run this process belongs to, if any."""
    parts = [os.environ.get(f"GITHUB_{name}") for name in ("SERVER_URL", "REPOSITORY", "RUN_ID")]
    return f"{parts[0]}/{parts[1]}/actions/runs/{parts[2]}" if all(parts) else None


def main(
    arguments: Sequence[str] | None = None,
    *,
    lab: Callable[[], AbstractContextManager[str]] = postgres,
) -> int:
    """``lab`` gives the DSN of a loaded lab database; the default starts one in a container."""
    flags = parser("Build the evidence bundle of one release.")
    run_url = default_run_url()
    flags.add_argument("--ci-run-url", default=run_url, required=run_url is None, help="this run")
    given = flags.parse_args(arguments)
    try:
        release = release_of(given)
        written = produce(release, given.ci_run_url, lab)
    except BundleError as exc:
        return failed(exc)
    (release.out / f"showcase-{PACKAGE}-{release.version}.json").write_bytes(written)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
