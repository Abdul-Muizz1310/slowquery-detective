"""The first job of a release: may this tag be published at all? (package baseline 4.4)

The tag must name the version in ``pyproject.toml``, the changelog must have an entry for it, its
commit must be on ``main``, and the newest ``ci`` run of that commit must be green. Standard library
only: nothing is installed in this job.
"""

from __future__ import annotations

import json
import os
import re
import subprocess
import sys
import tomllib
from pathlib import Path

from release_assets import AssetError, notes_of

# The forms PyPI keeps as they are. Another spelling would be published under another name.
_VERSION_RE = re.compile(r"\d+\.\d+\.\d+(rc\d+)?")


class GateError(Exception):
    """The release stops here; nothing was built or published."""


def check(repo: Path, *, tag: str, sha: str, ci_runs: str) -> None:
    """Raise unless ``sha`` may be released as ``tag``.

    ``ci_runs`` is GitHub's answer to "the ``ci`` runs of this commit on main", newest first.
    """
    project = tomllib.loads((repo / "pyproject.toml").read_text(encoding="utf-8"))["project"]
    version = project["version"]
    if _VERSION_RE.fullmatch(version) is None:
        raise GateError(f"the version {version!r} is not in the form 1.2.3 or 1.2.3rc4")
    if tag != f"v{version}":
        raise GateError(f"the tag {tag!r} does not name version {version}")
    try:  # the last job needs it, and by then the files are on PyPI
        notes_of((repo / "CHANGELOG.md").read_text(encoding="utf-8"), version)
    except AssetError as exc:
        raise GateError(str(exc)) from None
    on_main = subprocess.run(
        ["git", "merge-base", "--is-ancestor", sha, "origin/main"], cwd=repo, capture_output=True
    )
    if on_main.returncode != 0:
        raise GateError(f"the commit {sha} is not on main")
    found = json.loads(ci_runs)["workflow_runs"]
    if not found or (found[0]["status"], found[0]["conclusion"]) != ("completed", "success"):
        raise GateError(f"the newest ci run of {sha} on main is not green")


def _ci_runs(repository: str, sha: str) -> str:
    query = f"head_sha={sha}&branch=main&event=push&per_page=20"
    done = subprocess.run(
        ["gh", "api", f"repos/{repository}/actions/workflows/ci.yml/runs?{query}"],
        capture_output=True,
        text=True,
    )
    if done.returncode != 0:
        raise GateError(f"GitHub does not list the ci runs: {done.stderr.strip()}")
    return done.stdout


def main() -> int:
    tag, sha = os.environ["GITHUB_REF_NAME"], os.environ["GITHUB_SHA"]
    try:
        check(Path.cwd(), tag=tag, sha=sha, ci_runs=_ci_runs(os.environ["GITHUB_REPOSITORY"], sha))
    except GateError as exc:
        print(f"::error::{exc}")
        return 1
    print(f"{tag} at {sha} may be released")
    return 0


if __name__ == "__main__":
    sys.exit(main())
