"""What the two release scripts are told: the wheel, the tag, the commit and the time.

``docs_snapshot.py`` and ``showcase.py`` describe one release, so they read the
same flags the same way. Each flag has the workflow's variable as its default.
"""

from __future__ import annotations

import argparse
import os
import sys
import zipfile
from dataclasses import dataclass
from email.parser import HeaderParser
from pathlib import Path
from typing import Final

from bundle_json import COMMIT_RE, BundleError, is_timestamp

PACKAGE: Final = "slowquery-detective"


@dataclass(frozen=True, slots=True)
class Release:
    """One release: what both files of it must agree on."""

    wheel: Path
    out: Path
    version: str
    tag: str
    commit: str
    built_at: str


def parser(description: str) -> argparse.ArgumentParser:
    made = argparse.ArgumentParser(description=description)
    made.add_argument("--dist", type=Path, default=Path("dist"), help="folder with the wheel")
    made.add_argument("--out", type=Path, default=Path("showcase-out"), help="where to write")
    made.add_argument("--tag", required=True, help="v and the wheel's version")
    commit = os.environ.get("GITHUB_SHA")
    made.add_argument("--commit", default=commit, required=not commit, help="40 hex characters")
    made.add_argument("--built-at", required=True, help="UTC, as 2026-12-28T12:00:00Z")
    return made


def _one_wheel(dist: Path) -> Path:
    wheels = sorted(dist.glob("*.whl"))
    if len(wheels) != 1:
        raise BundleError("P-09", f"{len(wheels)} wheels in {dist.name}, not one")
    return wheels[0]


def _version(wheel: Path) -> str:
    """The ``Version`` of the wheel's METADATA."""
    with zipfile.ZipFile(wheel) as archive:
        [name] = [n for n in archive.namelist() if n.endswith(".dist-info/METADATA")]
        metadata = HeaderParser().parsestr(archive.read(name).decode())
    if metadata["Name"] != PACKAGE:
        raise BundleError("P-09", f"the wheel is {metadata['Name']}")
    return str(metadata["Version"])


def release_of(given: argparse.Namespace) -> Release:
    """Check the flags against the wheel.

    Raises:
        BundleError: P-09 for a tag that is not the wheel's, P-35 for a commit or time of
            another form.
    """
    wheel = _one_wheel(given.dist)
    version = _version(wheel)
    if given.tag != f"v{version}":
        raise BundleError("P-09", f"the tag {given.tag} for version {version}")
    if COMMIT_RE.fullmatch(given.commit) is None:
        raise BundleError("P-35", "commit")
    if not is_timestamp(given.built_at):
        raise BundleError("P-35", "built_at")
    return Release(wheel, given.out, version, given.tag, given.commit, given.built_at)


def failed(exc: BundleError) -> int:
    print(f"failed: {exc}", file=sys.stderr)
    return 1
