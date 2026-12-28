"""The last job of a release: put the files of this run on the GitHub release, then publish it.

A published file never changes, since others pin it by hash. So every file that the release already
holds is compared first: the same bytes are skipped, other bytes stop the job before anything is
uploaded (contract ``muizz.showcase/1``, 2.1). A second run of the job is therefore safe.

    python3 scripts/release_assets.py assets

Standard library and the GitHub CLI only: this job may write to the repository, so nothing is
installed in it.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import subprocess
import sys
from pathlib import Path
from typing import Any, Protocol

SUMS = "SHA256SUMS"
_LISTING = (
    ".[] | {id, tag_name, draft, prerelease, assets: [.assets[] | {id, name, state}]}"  # one a line
)


class AssetError(Exception):
    """The job stops. The release is as it was, unless the message says otherwise."""


class ReleaseHost(Protocol):
    """What ``attach`` needs of GitHub."""

    def releases_of(self, tag: str) -> list[dict[str, Any]]: ...
    def read(self, asset_id: int) -> bytes: ...
    def create_draft(self, tag: str, *, prerelease: bool, notes: str) -> None: ...
    def upload(self, tag: str, files: list[Path]) -> None: ...
    def publish(self, tag: str, *, prerelease: bool) -> None: ...
    def remove(self, asset_id: int) -> None: ...


class GitHub:
    """GitHub through its CLI, which reads ``GH_TOKEN``."""

    def __init__(self, repository: str) -> None:
        self.repository = repository

    def _gh(self, *arguments: str) -> bytes:
        done = subprocess.run(["gh", *arguments], capture_output=True)
        if done.returncode != 0:
            raise AssetError(f"gh {arguments[0]}: {done.stderr.decode(errors='replace').strip()}")
        return done.stdout

    def releases_of(self, tag: str) -> list[dict[str, Any]]:
        """The releases of ``tag``, drafts included. The lookup by tag leaves drafts out."""
        path = f"repos/{self.repository}/releases?per_page=100"
        lines = self._gh("api", "--paginate", path, "--jq", _LISTING).decode().splitlines()
        return [release for line in lines if (release := json.loads(line))["tag_name"] == tag]

    def read(self, asset_id: int) -> bytes:
        accept = ("-H", "Accept: application/octet-stream")
        return self._gh("api", *accept, f"repos/{self.repository}/releases/assets/{asset_id}")

    def create_draft(self, tag: str, *, prerelease: bool, notes: str) -> None:
        flags = ["--draft", "--verify-tag", *(["--prerelease"] if prerelease else [])]
        texts = ("--title", tag, "--notes", notes)
        self._gh("release", "create", tag, *flags, *texts, "--repo", self.repository)

    def upload(self, tag: str, files: list[Path]) -> None:
        self._gh("release", "upload", tag, *map(str, files), "--repo", self.repository)

    def publish(self, tag: str, *, prerelease: bool) -> None:
        flags = ("--draft=false", f"--prerelease={str(prerelease).lower()}")
        self._gh("release", "edit", tag, *flags, "--repo", self.repository)

    def remove(self, asset_id: int) -> None:
        path = f"repos/{self.repository}/releases/assets/{asset_id}"
        self._gh("api", "-X", "DELETE", path)


def notes_of(changelog: str, version: str) -> str:
    """The changelog's text about ``version``."""
    for part in changelog.split("\n## ")[1:]:
        heading, _, body = part.partition("\n")
        if heading.split(" - ")[0] == version:
            return body.strip() + "\n"
    raise AssetError(f"CHANGELOG.md has no entry for {version}")


def _files_of(folder: Path, version: str) -> dict[str, Path]:
    """The files of this run by name, with the sums. Exactly these belong to a release.

    Each artifact has a folder of its own, so the showcase job cannot stand in for the build.
    """
    expected = {
        f"dist/slowquery_detective-{version}-py3-none-any.whl",
        f"dist/slowquery_detective-{version}.tar.gz",
        f"showcase/showcase-slowquery-detective-{version}.json",
        f"showcase/docs-slowquery-detective-{version}.json",
    }
    found = {p.relative_to(folder).as_posix() for p in folder.rglob("*") if not p.is_dir()} - {SUMS}
    if found != expected:
        raise AssetError(f"not the files of {version}: {', '.join(sorted(found ^ expected))}")
    files = {path.name: path for path in map(folder.joinpath, expected)}
    lines = [f"{hashlib.sha256(files[n].read_bytes()).hexdigest()}  {n}\n" for n in sorted(files)]
    (folder / SUMS).write_text("".join(lines), encoding="utf-8")
    return files | {SUMS: folder / SUMS}


def attach(github: ReleaseHost, tag: str, folder: Path, *, notes: str) -> None:
    """Make the release of ``tag`` hold exactly the files of this run and their sums.

    Raises:
        AssetError: a file is missing, or the release holds something else.
    """
    version = tag.removeprefix("v")
    prerelease = re.search(r"rc\d+$", version) is not None
    files = _files_of(folder, version)
    releases = github.releases_of(tag)
    if len(releases) > 1:
        raise AssetError(f"{len(releases)} releases have the tag {tag}")
    published = bool(releases) and not releases[0]["draft"]
    held = []
    cut_short = []  # an upload that failed leaves an empty asset, which GitHub says to delete
    for asset in releases[0]["assets"] if releases else []:
        name = asset["name"]
        if name not in files:
            raise AssetError(f"the release holds {name}, which this run did not build")
        if asset["state"] != "uploaded":
            if published:
                raise AssetError(f"{name} of the published release is not complete")
            cut_short.append(asset["id"])
        elif github.read(asset["id"]) != files[name].read_bytes():
            raise AssetError(f"the release holds {name} with other bytes; nothing was replaced")
        else:
            held.append(name)
    missing = sorted(files.keys() - set(held))

    if published:
        if missing:
            raise AssetError(f"the published release lacks {', '.join(missing)}")
        return
    for asset_id in cut_short:
        github.remove(asset_id)
    if not releases:
        github.create_draft(tag, prerelease=prerelease, notes=notes)
    if missing:
        github.upload(tag, [files[name] for name in missing])
    # Publishing locks the files, so what was uploaded is counted first.
    [draft] = github.releases_of(tag)
    if {asset["name"] for asset in draft["assets"]} != files.keys():
        raise AssetError("the draft does not hold every file after the upload; it stays a draft")
    github.publish(tag, prerelease=prerelease)


def main() -> int:
    tag = os.environ["GITHUB_REF_NAME"]
    try:
        notes = notes_of(Path("CHANGELOG.md").read_text(encoding="utf-8"), tag.removeprefix("v"))
        attach(GitHub(os.environ["GITHUB_REPOSITORY"]), tag, Path(sys.argv[1]), notes=notes)
    except AssetError as exc:
        print(f"::error::{exc}")
        return 1
    print(f"the release {tag} is published")
    return 0


if __name__ == "__main__":
    sys.exit(main())
