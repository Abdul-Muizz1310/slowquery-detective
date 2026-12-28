"""Spec 08 section 18.3: the docs snapshot (P-02, P-03, P-09, P-15 to P-17, P-25, P-30)."""

from __future__ import annotations

import copy
import hashlib
import json
import subprocess
import sys
import zipfile
from collections.abc import Callable
from pathlib import Path
from typing import Any

import docs_snapshot
import pytest
from bundle_json import BundleError, load_strict, scan, validate_docs_snapshot, write_rule5
from docs_markdown import slugs

ROOT = Path(__file__).resolve().parents[2]
FIXTURES = ROOT / "tests" / "fixtures" / "evidence-bundle"
VALID: Any = load_strict((FIXTURES / "docs.valid.json").read_bytes())
BROKEN = sorted(FIXTURES.glob("P-*.docs.*.json"))
INPUTS = {
    "tag": "v0.3.0rc1",
    "commit": "0123456789abcdef0123456789abcdef01234567",
    "built_at": "2026-12-28T12:00:00Z",
}


@pytest.mark.parametrize(
    "path", sorted((ROOT / "docs" / "site").rglob("*.md")), ids=lambda path: path.stem
)
def test_P_14_every_page_passes_the_release_scan(path: Path) -> None:
    """The release job scans the snapshot: a page that fails there must fail here first."""
    scan(json.dumps({"text": path.read_text(encoding="utf-8")}), {"SHOWCASE_CANARY": "canary-3f9a"})


# ---------------------------------------------------------------------------
# The contract's fixtures
# ---------------------------------------------------------------------------


def test_P_01_the_valid_snapshot_passes() -> None:
    validate_docs_snapshot(VALID)


@pytest.mark.parametrize("path", BROKEN, ids=lambda path: path.stem)
def test_each_broken_snapshot_fails_with_its_case(path: Path) -> None:
    """P-02, P-03, P-15, P-16 and P-25: one broken rule each."""
    with pytest.raises(BundleError) as caught:
        validate_docs_snapshot(load_strict(path.read_bytes()))
    assert caught.value.case_id == path.name[:4]


def test_the_fixtures_cover_every_rule() -> None:
    assert len(BROKEN) >= 45
    assert {path.name[:4] for path in BROKEN} == {"P-02", "P-03", "P-15", "P-16", "P-25"}


# ---------------------------------------------------------------------------
# Negative controls: what a weaker parser would miss
# ---------------------------------------------------------------------------


def changed(path: str, change: Callable[[str], str]) -> Any:
    """The valid snapshot with one file's text changed, and its hash and size right."""
    snapshot = copy.deepcopy(VALID)
    [file] = [file for file in snapshot["files"] if file["path"] == path]
    file["content"] = change(file["content"])
    data = file["content"].encode()
    file["bytes"], file["sha256"] = len(data), hashlib.sha256(data).hexdigest()
    return snapshot


GUIDE = "guides/keep-in-sync.md"


@pytest.mark.parametrize(
    ("extra", "case"),
    [
        ("Read [the mirror][m].\n\n[m]: http://example.com/x\n", "P-16"),
        ("Read [m].\n\n[m]: nowhere.md\n", "P-16"),
        ("See <http://example.com/x>.\n", "P-16"),
        ("See www.example.com for more.\n", "P-16"),  # the parser makes it http://
        ("Text <!-- hidden --> text.\n", "P-16"),
        ("A line<br>break.\n", "P-16"),
        ("### See [this](#stale-files)\n", "P-16"),
        ("### See <https://example.com>\n", "P-16"),
        ("### ![x](y.png)\n", "P-16"),
        ("Text with ![an image](https://example.com/x.png).\n", "P-16"),
        ("> A quote with [a link](missing.md).\n", "P-16"),
        ("| a |\n|---|\n| [x](missing.md) |\n", "P-16"),
        ("- item\n\n      indented code in a list\n", "P-16"),
        ("Note[^1].\n\n[^1]: See [x](data:text/html,x).\n", "P-16"),
        ("See [x](https://BASTION-six.vercel.app/).\n", "P-16"),
        ("See [x](https://sub.bastion-six.vercel.app/).\n", "P-16"),
        ("See [x](https://github.com/Abdul-Muizz1310/feathers/tree/main/src).\n", "P-16"),
        ("See [x](https://user@example.com/).\n", "P-16"),
        ("See [x](../../src/feathers/api.py).\n", "P-16"),  # not rewritten to the tag
        ("```python illustrative illustrative\nx\n```\n", "P-16"),
        ('```bash tab="this label is too long"\nx\n```\n', "P-16"),
        ("Title\n=====\n", "P-16"),
        ("### \u201cQuoted\u201d\n", "P-25"),
    ],
)
def test_P_16_P_25_a_page_with(extra: str, case: str) -> None:
    with pytest.raises(BundleError) as caught:
        validate_docs_snapshot(changed(GUIDE, lambda text: f"{text}\n{extra}"))
    assert caught.value.case_id == case
    assert GUIDE in caught.value.item


@pytest.mark.parametrize(
    "extra",
    [
        "See [a part of this page](#run-check-in-ci) and [another](../index.md#install).\n",
        "See <https://example.com/x>, https://example.com/y and [z](https://example.com).\n",
        "See [the schema](../reference/service.schema.json).\n",
        "See [grids](/docs/inkgrid/index.md#install).\n",
        "See [code](https://github.com/Abdul-Muizz1310/feathers/blob/v0.3.0rc1/src/x.py).\n",
        "See [a release](https://github.com/Abdul-Muizz1310/feathers/releases/tag/v0.3.0rc1).\n",
        "```html\n<!-- code may hold anything --> [x](missing.md) www.example.com\n```\n",
        "Use `<div>` and `[x](missing.md)` in code.\n",
        "> [!WARNING]\n> Mind this.\n",
        "- [x] done\n- [ ] open\n\n~~old~~ text with a note[^1].\n\n[^1]: The note.\n",
        '```bash tab="a"\nx\n```\n\n```bash tab="b"\nx\n```\n\nText.\n\n```bash tab="a"\nx\n```\n',
        "#### A deep heading\n",
    ],
)
def test_P_16_what_a_page_may_hold(extra: str) -> None:
    validate_docs_snapshot(changed(GUIDE, lambda text: f"{text}\n{extra}"))


@pytest.mark.parametrize(
    ("change", "case"),
    [
        ({"schema": "muizz.docs/2"}, "P-15"),
        ({"commit": "ABC"}, "P-15"),
        ({"built_at": "2026-12-28T12:00:00+00:00"}, "P-15"),
        ({"built_at": "2026-13-28T12:00:00Z"}, "P-15"),
        ({"version": "0.3"}, "P-15"),
        ({"extra": 1}, "P-15"),
        ({"files": []}, "P-02"),
        ({"package": "unknown"}, "P-15"),
    ],
)
def test_P_15_the_top_level_fields(change: dict[str, Any], case: str) -> None:
    with pytest.raises(BundleError) as caught:
        validate_docs_snapshot(VALID | change)
    assert caught.value.case_id == case


def test_P_15_sizes_and_counts() -> None:
    with pytest.raises(BundleError, match="P-15"):
        validate_docs_snapshot(changed(GUIDE, lambda text: text + "\n" + "word " * 20_001))
    many = copy.deepcopy(VALID)
    [guide] = [file for file in many["files"] if file["path"] == GUIDE]
    for k in range(60):
        content = guide["content"].replace("order: 0", f"order: {k + 10}")
        content = content.replace("Run feathers in CI", f"Run feathers in CI step {k:02}")
        data = content.encode()
        many["files"].append(
            {
                "path": f"guides/page-{k:02}.md",
                "content": content,
                "bytes": len(data),
                "sha256": hashlib.sha256(data).hexdigest(),
            }
        )
    many["files"].sort(key=lambda file: file["path"])
    with pytest.raises(BundleError, match="P-15"):
        validate_docs_snapshot(many)


# ---------------------------------------------------------------------------
# P-30: slugs
# ---------------------------------------------------------------------------


def test_P_30_the_golden_slugs() -> None:
    golden = json.loads((FIXTURES / "slugs.json").read_text(encoding="utf-8"))
    assert slugs(golden["page"]) == [pair["slug"] for pair in golden["pairs"]]


# ---------------------------------------------------------------------------
# The producer
# ---------------------------------------------------------------------------


def wheel(folder: Path, version: str = "0.3.0rc1") -> Path:
    folder.mkdir(exist_ok=True)
    path = folder / f"slowquery_detective-{version}-py3-none-any.whl"
    with zipfile.ZipFile(path, "w") as archive:
        archive.writestr(
            f"slowquery_detective-{version}.dist-info/METADATA",
            f"Metadata-Version: 2.4\nName: slowquery-detective\nVersion: {version}\n\nText.\n",
        )
    return path


def arguments(tmp_path: Path, **changes: str | None) -> list[str]:
    values = {
        "--dist": str(tmp_path / "dist"),
        "--out": str(tmp_path / "out"),
        "--tag": INPUTS["tag"],
        "--commit": INPUTS["commit"],
        "--built-at": INPUTS["built_at"],
    } | {f"--{name.replace('_', '-')}": value for name, value in changes.items()}
    return [part for flag, value in values.items() if value is not None for part in (flag, value)]


def test_P_15_the_committed_pages_make_a_valid_snapshot(tmp_path: Path) -> None:
    wheel(tmp_path / "dist")
    assert docs_snapshot.main(arguments(tmp_path)) == 0
    data = (tmp_path / "out" / "docs-slowquery-detective-0.3.0rc1.json").read_bytes()
    snapshot: Any = load_strict(data)
    assert write_rule5(snapshot) == data
    validate_docs_snapshot(snapshot)
    assert {key: snapshot[key] for key in ("schema", "package", "version", *INPUTS)} == {
        "schema": "muizz.docs/1",
        "package": "slowquery-detective",
        "version": "0.3.0rc1",
        **INPUTS,
    }
    site = ROOT / "docs" / "site"
    paths = sorted(p.relative_to(site).as_posix() for p in site.rglob("*") if p.is_file())
    assert [file["path"] for file in snapshot["files"]] == paths
    assert docs_snapshot.main(arguments(tmp_path)) == 0  # the same input, the same bytes
    assert (tmp_path / "out" / "docs-slowquery-detective-0.3.0rc1.json").read_bytes() == data


@pytest.fixture()
def small_site(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """A repo with the fixture's pages and one source file."""
    root = tmp_path / "repo"
    (root / "src" / "pkg").mkdir(parents=True)
    (root / "src" / "pkg" / "mod.py").write_text("x = 1\n")
    monkeypatch.setattr(docs_snapshot, "ROOT", root)
    for file in VALID["files"]:
        text = file["content"].replace("feathers-cli", "slowquery-detective")
        text = text.replace("Abdul-Muizz1310/feathers/", "Abdul-Muizz1310/slowquery-detective/")
        path = root / "docs" / "site" / file["path"]
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)
    wheel(tmp_path / "dist")
    return root / "docs" / "site"


def test_repo_links_are_rewritten_to_the_tag(tmp_path: Path, small_site: Path) -> None:
    page = small_site / GUIDE
    page.write_text(
        page.read_text()
        + "\nSee [the module](../../../src/pkg/mod.py), [the folder](../../../src/pkg) and"
        ' [again](../../../src/pkg/mod.py "The module"), or [m].\n\n[m]: ../../../src/pkg/mod.py\n'
        "\n```text\n[left alone](../../../src/pkg/other.py)\n```\n"
    )
    assert docs_snapshot.main(arguments(tmp_path, site=str(small_site))) == 0
    snapshot: Any = load_strict(next((tmp_path / "out").glob("*.json")).read_bytes())
    [content] = [file["content"] for file in snapshot["files"] if file["path"] == GUIDE]
    base = "https://github.com/Abdul-Muizz1310/slowquery-detective"
    assert content.count(f"{base}/blob/v0.3.0rc1/src/pkg/mod.py") == 3
    assert content.count(f"({base}/tree/v0.3.0rc1/src/pkg)") == 1
    assert "[left alone](../../../src/pkg/other.py)" in content


@pytest.mark.parametrize("target", ["../../../src/pkg/gone.py", "../../../../outside.txt"])
def test_P_16_a_repo_link_must_exist(
    tmp_path: Path, small_site: Path, capsys: pytest.CaptureFixture[str], target: str
) -> None:
    (tmp_path / "outside.txt").write_text("not in the repo")
    page = small_site / GUIDE
    page.write_text(page.read_text() + f"\nSee [it]({target}).\n")
    assert docs_snapshot.main(arguments(tmp_path, site=str(small_site))) == 1
    assert "P-16" in capsys.readouterr().err
    assert not (tmp_path / "out").exists() or not list((tmp_path / "out").iterdir())


def test_P_15_a_stray_file_is_refused(
    tmp_path: Path, small_site: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    (small_site / "notes.txt").write_text("x")
    assert docs_snapshot.main(arguments(tmp_path, site=str(small_site))) == 1
    assert "P-15: notes.txt" in capsys.readouterr().err


@pytest.mark.parametrize(
    ("missing", "flag"),
    [("tag", "--tag"), ("built_at", "--built-at"), ("commit", "--commit")],
)
def test_a_missing_value_exits_2_and_names_the_flag(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    missing: str,
    flag: str,
) -> None:
    monkeypatch.delenv("GITHUB_SHA", raising=False)
    wheel(tmp_path / "dist")
    with pytest.raises(SystemExit) as caught:
        docs_snapshot.main(arguments(tmp_path, **{missing: None}))
    assert caught.value.code == 2
    assert flag in capsys.readouterr().err


def test_the_commit_comes_from_the_workflow(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, small_site: Path
) -> None:
    monkeypatch.setenv("GITHUB_SHA", "f" * 40)
    assert docs_snapshot.main(arguments(tmp_path, commit=None, site=str(small_site))) == 0
    assert b'"commit": "' + b"f" * 40 in next((tmp_path / "out").glob("*.json")).read_bytes()


@pytest.mark.parametrize("tag", ["v0.3.0", "0.3.0rc1", "V0.3.0rc1"])
def test_P_09_the_tag_is_v_and_the_wheels_version(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], tag: str
) -> None:
    wheel(tmp_path / "dist")
    assert docs_snapshot.main(arguments(tmp_path, tag=tag)) == 1
    assert "P-09" in capsys.readouterr().err


@pytest.mark.parametrize("wheels", [0, 2])
def test_P_09_there_must_be_one_wheel(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], wheels: int
) -> None:
    (tmp_path / "dist").mkdir()
    for k in range(wheels):
        wheel(tmp_path / "dist", f"0.3.{k}")
    assert docs_snapshot.main(arguments(tmp_path)) == 1
    assert "P-09" in capsys.readouterr().err


def test_the_script_runs_on_its_own() -> None:
    done = subprocess.run(
        [sys.executable, str(ROOT / "scripts" / "docs_snapshot.py"), "--help"],
        capture_output=True,
        text=True,
    )
    assert done.returncode == 0, done.stderr
    for flag in ("--dist", "--out", "--tag", "--commit", "--built-at", "--site"):
        assert flag in done.stdout
