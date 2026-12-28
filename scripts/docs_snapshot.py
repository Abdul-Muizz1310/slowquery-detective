"""Build ``docs-slowquery-detective-<version>.json`` from ``docs/site`` (contract ``muizz.docs/1``).

    uv run python scripts/docs_snapshot.py --tag v0.3.0rc1 --built-at 2026-12-28T12:00:00Z \\
        --commit "$(git rev-parse HEAD)"

One file holds every page as text, with its size and its hash. A link to a file of
this repo becomes a link to that file at the tag. The result is checked as the site
that shows it would check it, and nothing is written when a check fails.
"""

from __future__ import annotations

import hashlib
import re
from collections.abc import Sequence
from pathlib import Path
from typing import Final

from bundle_json import (
    DOCS_SCHEMA,
    REPOSITORIES,
    BundleError,
    load_strict,
    validate_docs_snapshot,
    write_rule5,
)
from docs_markdown import fences, links
from pydantic import JsonValue
from release_inputs import PACKAGE, Release, failed, parser, release_of

ROOT = Path(__file__).resolve().parents[1]
MAX_TEXT_BYTES: Final = 2_000_000


def _at_tag(site: Path, path: str, text: str, tag: str) -> str:
    """Point each link that leaves ``docs/site`` to the file at the tag."""
    folder = (site / path).parent
    result = text
    for target in dict.fromkeys(links(text)):
        if re.match(r"[a-z][a-z0-9+.-]*:|/|#", target, re.IGNORECASE):
            continue
        file = (folder / target).resolve()
        if file.is_relative_to(site.resolve()):
            continue
        if not file.is_relative_to(ROOT.resolve()) or not file.exists():
            raise BundleError("P-16", f"{path}: the link {target!r} leads to no file of this repo")
        kind = "tree" if file.is_dir() else "blob"
        inside = file.relative_to(ROOT.resolve()).as_posix()
        url = f"https://github.com/{REPOSITORIES[PACKAGE]}/{kind}/{tag}/{inside}"
        escaped = re.escape(target)
        result = re.sub(rf"\]\({escaped}(?=[)\s])", f"]({url}", result)
        result = re.sub(rf"(?m)^( {{0,3}}\[[^\]]+\]: *){escaped}(?=\s|$)", rf"\g<1>{url}", result)
    if [fence.code for fence in fences(result)] != [fence.code for fence in fences(text)]:
        raise BundleError("P-16", f"{path}: a code block repeats a link that leaves the docs")
    return result


def build(site: Path, release: Release) -> bytes:
    files: list[JsonValue] = []
    for file in sorted(site.rglob("*"), key=lambda path: path.relative_to(site).as_posix()):
        if file.is_dir():
            continue
        path = file.relative_to(site).as_posix()
        if not path.endswith((".md", ".json")):
            raise BundleError("P-15", path)
        text = file.read_text(encoding="utf-8")
        if path.endswith(".md"):
            text = _at_tag(site, path, text, release.tag)
        data = text.encode()
        files.append(
            {
                "path": path,
                "bytes": len(data),
                "sha256": hashlib.sha256(data).hexdigest(),
                "content": text,
            }
        )
    written = write_rule5(
        {
            "schema": DOCS_SCHEMA,
            "package": PACKAGE,
            "version": release.version,
            "tag": release.tag,
            "commit": release.commit,
            "built_at": release.built_at,
            "files": files,
        }
    )
    if len(written) > MAX_TEXT_BYTES:
        raise BundleError("P-08", f"the snapshot is over {MAX_TEXT_BYTES} bytes")
    validate_docs_snapshot(load_strict(written))
    return written


def main(arguments: Sequence[str] | None = None) -> int:
    flags = parser("Build the docs snapshot of one release.")
    flags.add_argument("--site", type=Path, default=ROOT / "docs" / "site", help="the pages")
    given = flags.parse_args(arguments)
    try:
        release = release_of(given)
        written = build(given.site, release)
    except BundleError as exc:
        return failed(exc)
    release.out.mkdir(parents=True, exist_ok=True)
    (release.out / f"docs-{PACKAGE}-{release.version}.json").write_bytes(written)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
