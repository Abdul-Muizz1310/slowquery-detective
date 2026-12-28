"""Release cases of spec 08 section 20 and the package baseline (RB-04 to RB-30, REL-07, REL-09, P-18, P-40).

The workflows are read as data. The two scripts that decide something, ``release_gate.py`` and
``release_assets.py``, run here against a real git repository and a stand-in for the GitHub CLI.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest
import release_assets
import release_gate

from tests.unit.test_workflows import FILES, WORKFLOWS, load

ROOT = Path(__file__).resolve().parents[2]
RELEASE = "release.yml"
DIST_ID = "${{ needs.build.outputs.dist }}"
SHOWCASE_ID = "${{ needs.showcase.outputs.showcase }}"
REHEARSAL = "showcase-rehearsal.yml"
JOBS = {"gate", "build", "showcase", "publish", "release-assets"}


def steps(name: str, job: str) -> list[dict[str, Any]]:
    found: list[dict[str, Any]] = load(name)["jobs"][job]["steps"]
    return found


def runs(name: str, job: str) -> list[str]:
    return [str(step["run"]).strip() for step in steps(name, job) if "run" in step]


def uses(name: str, job: str, action: str) -> list[dict[str, Any]]:
    return [s for s in steps(name, job) if str(s.get("uses", "")).startswith(f"{action}@")]


# ---------------------------------------------------------------------------
# release.yml
# ---------------------------------------------------------------------------


def _filter(pattern: str) -> re.Pattern[str]:
    """GitHub's filter syntax as far as these patterns use it: `+` and ranges; a dot is a dot."""
    assert set(pattern) <= set("v[]0123456789-+.rc"), pattern
    return re.compile(pattern.replace(".", r"\."))


def test_RB_14_only_the_two_tag_patterns_start_a_release() -> None:
    triggers = load(RELEASE)["on"]
    assert triggers == {
        "push": {"tags": ["v[0-9]+.[0-9]+.[0-9]+", "v[0-9]+.[0-9]+.[0-9]+rc[0-9]+"]}
    }
    final, candidate = (_filter(pattern) for pattern in triggers["push"]["tags"])
    for tag, matches in {
        "v0.3.0": (True, False),
        "v0.3.0rc1": (False, True),
        "v10.20.30rc12": (False, True),
        "v0.3": (False, False),
        "v0.3.0-rc1": (False, False),
        "v0.3.0a1": (False, False),
        "testpypi-v0.3.0": (False, False),
        "v0x3x0": (False, False),
    }.items():
        assert (bool(final.fullmatch(tag)), bool(candidate.fullmatch(tag))) == matches, tag


@pytest.mark.parametrize("path", FILES, ids=lambda path: path.name)
def test_RB_12_no_workflow_runs_for_a_strangers_pull_request(path: Path) -> None:
    assert "pull_request_target" not in path.read_text(encoding="utf-8")
    assert "workflow_dispatch" not in load(RELEASE)["on"]


def test_RB_16_the_jobs_wait_for_each_other() -> None:
    jobs = load(RELEASE)["jobs"]
    assert set(jobs) == JOBS
    needs = {name: set(job.get("needs", [])) for name, job in jobs.items()}
    assert needs["gate"] == set()
    for name in JOBS - {"gate"}:
        assert "gate" in needs[name], name
    assert needs["publish"] >= {"build", "showcase"}
    assert "publish" in needs["release-assets"]


def test_a_release_run_is_never_cancelled() -> None:
    assert load(RELEASE)["concurrency"] == {
        "group": "release-${{ github.ref }}",
        "cancel-in-progress": False,
    }


def test_RB_17_only_publish_gets_an_identity_token() -> None:
    jobs = load(RELEASE)["jobs"]
    assert jobs["publish"]["permissions"] == {"id-token": "write"}
    assert jobs["publish"]["environment"]["name"] == "pypi"
    assert jobs["gate"]["permissions"] == {"contents": "read", "actions": "read"}
    assert jobs["build"]["permissions"] == {"contents": "read"}
    assert jobs["showcase"]["permissions"] == {"contents": "read"}
    assert jobs["release-assets"]["permissions"] == {"contents": "write"}
    for name in JOBS - {"publish"}:
        assert "environment" not in jobs[name], name


def test_RB_18_publish_downloads_and_uploads_and_does_nothing_else() -> None:
    download, upload = steps(RELEASE, "publish")
    assert str(download["uses"]).startswith("actions/download-artifact@")
    assert download["with"] == {"artifact-ids": DIST_ID, "path": "dist"}
    assert re.fullmatch(r"pypa/gh-action-pypi-publish@[0-9a-f]{40}", upload["uses"])
    assert "with" not in upload  # attestations stay on; duplicates fail; no other index
    text = (WORKFLOWS / RELEASE).read_text(encoding="utf-8")
    assert text.count("pypa/gh-action-pypi-publish@") == 1
    for word in ("attestations", "skip-existing", "repository-url", "password"):
        assert word not in text, word


def test_RB_19_no_workflow_reads_a_token_or_knows_testpypi() -> None:
    assert not (WORKFLOWS / "publish.yml").exists()
    for path in FILES:
        text = path.read_text(encoding="utf-8")
        for word in ("PYPI_API_TOKEN", "UV_PUBLISH_TOKEN", "testpypi", "test.pypi.org", "secrets."):
            assert word not in text, (path.name, word)


def test_P_18_a_candidate_is_built_as_a_final_is() -> None:
    jobs = load(RELEASE)["jobs"]
    for name, job in jobs.items():
        assert "if" not in job, name
        for step in job["steps"]:
            assert "if" not in step, name


# ---------------------------------------------------------------------------
# build
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("name", ["ci.yml", RELEASE, REHEARSAL])
def test_RB_30_the_files_that_are_checked_are_the_files_that_are_kept(name: str) -> None:
    """They are stored before anything but the build ran: no package that a check installs can
    change them. A check that fails still stops every job after this one."""
    [upload] = uses(name, "build", "actions/upload-artifact")
    assert (upload["with"]["name"], upload["with"]["path"]) == ("dist", "dist/")
    order = steps(name, "build")
    built = next(k for k, step in enumerate(order) if step.get("run") == "uv build")
    assert order[built + 1] == upload
    assert [step["run"] for step in order[built + 2 :]] == [
        "scripts/smoke_test.sh",
        "uv run --isolated --frozen --only-group release twine check --strict dist/*",
    ]
    assert sum("uv build" in command for command in runs(name, "build")) == 1
    # A re-run of this job meets the name that its first attempt stored.
    assert upload["with"]["overwrite"] is True


@pytest.mark.parametrize("name", [RELEASE, REHEARSAL])
def test_a_later_job_cannot_be_given_other_files(name: str) -> None:
    """An artifact can be replaced under its name by any job of the run, but not under its id."""
    jobs = load(name)["jobs"]
    for job, output in (("build", "dist"), ("showcase", "showcase")):
        [upload] = uses(name, job, "actions/upload-artifact")
        assert upload["id"] == output
        assert jobs[job]["outputs"] == {output: f"${{{{ steps.{output}.outputs.artifact-id }}}}"}
    for job in jobs:
        for download in uses(name, job, "actions/download-artifact"):
            assert set(download["with"]) == {"artifact-ids", "path"}, job
            source = re.fullmatch(
                r"\$\{\{ needs\.(\w+)\.outputs\.\w+ \}\}", download["with"]["artifact-ids"]
            )
            assert source and source[1] in jobs[job]["needs"], job


def test_RB_20_the_built_files_are_kept_30_days() -> None:
    for job in ("build", "showcase"):
        [upload] = uses(RELEASE, job, "actions/upload-artifact")
        assert upload["with"]["retention-days"] >= 30
        assert upload["with"]["if-no-files-found"] == "error"
        assert upload["with"]["overwrite"] is True


def test_RB_29_the_smoke_test_leaves_the_checkout() -> None:
    script = (ROOT / "scripts" / "smoke_test.sh").read_text(encoding="utf-8")
    lines = [line.strip() for line in script.splitlines()]
    assert "set -euo pipefail" in lines
    away = next(k for k, line in enumerate(lines) if line.startswith('cd "$(mktemp -d)"'))
    for python in ("bare/bin/python", "full/bin/python"):
        used = [k for k, line in enumerate(lines) if line.startswith(python)]
        assert used, python
        for k in used:
            assert k > away
            assert lines[k].startswith(f"{python} -I "), lines[k]
    assert os.access(ROOT / "scripts" / "smoke_test.sh", os.X_OK)


# ---------------------------------------------------------------------------
# showcase, and its rehearsal
# ---------------------------------------------------------------------------


def _script(command: str) -> str:
    found = re.search(r"scripts/(\w+)\.py", command)
    return found[1] if found else ""


def test_REL_09_the_showcase_job() -> None:
    job = load(RELEASE)["jobs"]["showcase"]
    assert job["runs-on"] == "ubuntu-24.04"
    commands = [command for command in runs(RELEASE, "showcase") if _script(command)]
    assert [_script(command) for command in commands] == ["build_docs", "docs_snapshot", "showcase"]
    assert commands[0] == "uv run python scripts/build_docs.py --check"
    for command in commands[1:]:
        assert '--tag "$TAG"' in command and '--built-at "$BUILT_AT"' in command, command
    text = "\n".join(runs(RELEASE, "showcase"))
    assert text.count("date -u +") == 1  # one clock reading serves both files
    assert job["env"]["SHOWCASE_CANARY"] == "canary-3f9a7c1e-not-a-secret"
    assert job["env"]["TAG"] == "${{ github.ref_name }}"
    [upload] = uses(RELEASE, "showcase", "actions/upload-artifact")
    assert (upload["with"]["name"], upload["with"]["path"]) == ("showcase", "showcase-out/")


def test_REL_09_the_rehearsal_runs_the_same_steps() -> None:
    release, rehearsal = (load(name)["jobs"] for name in (RELEASE, REHEARSAL))
    for job in ("build", "showcase"):
        assert rehearsal[job]["steps"] == release[job]["steps"], job
        assert rehearsal[job]["runs-on"] == release[job]["runs-on"], job
    assert rehearsal["showcase"]["env"] == release["showcase"]["env"] | {"TAG": "${{ inputs.tag }}"}


def test_RB_12a_the_rehearsal_can_only_read() -> None:
    workflow = load(REHEARSAL)
    assert set(workflow["on"]) == {"workflow_dispatch"}
    assert workflow["on"]["workflow_dispatch"]["inputs"]["tag"]["required"] is True
    assert set(workflow["jobs"]) == {"build", "showcase"}
    for name, job in workflow["jobs"].items():
        assert job["permissions"] == {"contents": "read"}, name
        assert "environment" not in job, name
        for step in uses(REHEARSAL, name, "actions/checkout"):
            assert "ref" not in step["with"], "it checks out the dispatched ref, never the tag"
    text = (WORKFLOWS / REHEARSAL).read_text(encoding="utf-8")
    for word in ("gh release", "pypi-publish", "id-token", "contents: write", "release_assets"):
        assert word not in text, word


@pytest.mark.parametrize("name", [RELEASE, REHEARSAL])
def test_no_expression_is_pasted_into_a_script(name: str) -> None:
    """A tag name or an input reaches a shell through the environment only."""
    for job in load(name)["jobs"]:
        for command in runs(name, job):
            assert "${{" not in command, command


# ---------------------------------------------------------------------------
# gate (RB-15)
# ---------------------------------------------------------------------------


def _git(repo: Path, *arguments: str) -> str:
    done = subprocess.run(
        ["git", "-c", "user.name=t", "-c", "user.email=t@example.com", *arguments],
        cwd=repo,
        check=True,
        capture_output=True,
        text=True,
    )
    return done.stdout.strip()


@pytest.fixture()
def repo(tmp_path: Path) -> Path:
    """A checkout whose ``origin/main`` is one commit ahead of the release commit."""
    path = tmp_path / "repo"
    path.mkdir()
    _git(path, "init", "-q", "-b", "main")
    (path / "pyproject.toml").write_text('[project]\nname = "x"\nversion = "0.3.0rc1"\n')
    (path / "CHANGELOG.md").write_text("# Changelog\n\n## 0.3.0rc1 - 2026-12-28\n\nNew.\n")
    _git(path, "add", ".")
    _git(path, "commit", "-q", "-m", "release")
    _git(path, "tag", "v0.3.0rc1")
    _git(path, "commit", "-q", "--allow-empty", "-m", "later")
    _git(path, "update-ref", "refs/remotes/origin/main", "HEAD")
    return path


def _runs(*conclusions: str | None) -> str:
    """The API's answer: the newest run comes first."""
    return json.dumps(
        {
            "workflow_runs": [
                {"status": "completed" if c else "in_progress", "conclusion": c}
                for c in conclusions
            ]
        }
    )


def _gate(
    repo: Path, tag: str = "v0.3.0rc1", ci: str | None = None, sha: str | None = None
) -> None:
    release_gate.check(
        repo,
        tag=tag,
        sha=sha or _git(repo, "rev-parse", "v0.3.0rc1"),
        ci_runs=_runs("success") if ci is None else ci,
    )


def test_RB_15_a_green_commit_on_main_with_its_own_tag_passes(repo: Path) -> None:
    _gate(repo)
    _gate(repo, ci=_runs("success", "failure"))  # a re-run that passed


@pytest.mark.parametrize("tag", ["v0.3.0", "v0.3.0rc2", "0.3.0rc1", "v0.3.0-rc1", "v0.3.0rc1 ", ""])
def test_RB_15_another_version_fails(repo: Path, tag: str) -> None:
    with pytest.raises(release_gate.GateError, match="tag"):
        _gate(repo, tag=tag)


@pytest.mark.parametrize("version", ["0.3.0-rc1", "0.3.0.rc1", "0.3.0RC1", "v0.3.0rc1", "0.3"])
def test_RB_15_a_version_that_pypi_would_rewrite_fails(repo: Path, version: str) -> None:
    (repo / "pyproject.toml").write_text(f'[project]\nname = "x"\nversion = "{version}"\n')
    with pytest.raises(release_gate.GateError, match="version"):
        _gate(repo, tag=f"v{version}")


def test_RB_15_a_commit_off_main_fails(repo: Path) -> None:
    _git(repo, "checkout", "-q", "-b", "side", "v0.3.0rc1")
    _git(repo, "commit", "-q", "--allow-empty", "-m", "side")
    with pytest.raises(release_gate.GateError, match="main"):
        _gate(repo, sha=_git(repo, "rev-parse", "HEAD"))


@pytest.mark.parametrize(
    "ci", [_runs(), _runs("failure"), _runs("cancelled"), _runs(None), _runs("failure", "success")]
)
def test_RB_15_a_commit_without_a_green_ci_run_fails(repo: Path, ci: str) -> None:
    with pytest.raises(release_gate.GateError, match="ci"):
        _gate(repo, ci=ci)


@pytest.mark.parametrize(
    "text", ["# Changelog\n", "# Changelog\n\n## 0.3.0rc2 - 2026-12-29\n\nNew.\n"]
)
def test_RB_15_a_version_without_a_changelog_entry_fails(repo: Path, text: str) -> None:
    """The last job needs the entry, and by then the files are on PyPI."""
    (repo / "CHANGELOG.md").write_text(text)
    with pytest.raises(release_gate.GateError, match="CHANGELOG"):
        _gate(repo)


def _stand_in_gh(folder: Path, answer: str) -> Path:
    """A ``gh`` that logs its arguments and whether it got a token, and prints ``answer``."""
    log = folder / "gh.jsonl"
    program = folder / "bin" / "gh"
    program.parent.mkdir()
    program.write_text(
        f"#!{sys.executable}\nimport json, os, sys\n"
        f"open({str(log)!r}, 'a').write(json.dumps(sys.argv[1:]) + chr(10))\n"
        f"print({answer!r})\n"
    )
    program.chmod(0o755)
    return log


@pytest.mark.parametrize(("conclusion", "code"), [("success", 0), ("failure", 1)])
def test_RB_15_the_gate_as_the_job_runs_it(
    repo: Path, tmp_path: Path, conclusion: str, code: int
) -> None:
    log = _stand_in_gh(tmp_path, _runs(conclusion))
    sha = _git(repo, "rev-parse", "v0.3.0rc1")
    env = {
        "PATH": f"{tmp_path / 'bin'}{os.pathsep}{os.environ['PATH']}",
        "GITHUB_REF_NAME": "v0.3.0rc1",
        "GITHUB_SHA": sha,
        "GITHUB_REPOSITORY": "o/r",
    }
    done = subprocess.run(
        [sys.executable, str(ROOT / "scripts" / "release_gate.py")],
        cwd=repo,
        env=env,
        capture_output=True,
        text=True,
    )
    assert done.returncode == code, done.stderr
    assert ("::error::" in done.stdout) is (code == 1)
    [call] = [json.loads(line) for line in log.read_text().splitlines()]
    path, _, query = call[1].partition("?")
    assert path == "repos/o/r/actions/workflows/ci.yml/runs"
    assert {f"head_sha={sha}", "branch=main", "event=push"} <= set(query.split("&"))


@pytest.mark.parametrize("job", ["gate", "release-assets"])
def test_the_jobs_that_ask_github_have_a_token(job: str) -> None:
    [step] = [step for step in steps(RELEASE, job) if "run" in step]
    assert step["env"] == {"GH_TOKEN": "${{ github.token }}"}


def test_RB_15_the_gate_job_asks_for_this_commit(repo: Path) -> None:
    [checkout] = uses(RELEASE, "gate", "actions/checkout")
    assert checkout["with"]["fetch-depth"] == 0  # main's history, to look for the commit in
    assert runs(RELEASE, "gate") == ["python3 scripts/release_gate.py"]


# ---------------------------------------------------------------------------
# release-assets (RB-20, RB-22, P-40)
# ---------------------------------------------------------------------------


class Releases:
    """A stand-in for GitHub: what a repository's releases hold, and what was asked of them."""

    def __init__(self) -> None:
        self.releases: list[dict[str, Any]] = []
        self.contents: dict[int, bytes] = {}
        self.writes: list[str] = []
        self.lost: set[str] = set()  # files whose upload leaves nothing

    def add(
        self, tag: str, *, draft: bool, assets: dict[str, bytes], prerelease: bool = True
    ) -> None:
        self.releases.append(
            {"id": 1, "tag_name": tag, "draft": draft, "prerelease": prerelease, "assets": []}
        )
        for name, data in assets.items():
            self._attach(self.releases[-1], name, data)

    def _attach(self, release: dict[str, Any], name: str, data: bytes) -> None:
        key = len(self.contents) + 1
        self.contents[key] = data
        release["assets"].append({"id": key, "name": name, "state": "uploaded"})

    # -- the interface of release_assets.GitHub --

    def releases_of(self, tag: str) -> list[dict[str, Any]]:
        return [release for release in self.releases if release["tag_name"] == tag]

    def read(self, asset_id: int) -> bytes:
        return self.contents[asset_id]

    def create_draft(self, tag: str, *, prerelease: bool, notes: str) -> None:
        self.writes.append(f"create {tag}")
        self.add(tag, draft=True, assets={}, prerelease=prerelease)
        self.notes = notes

    def remove(self, asset_id: int) -> None:
        self.writes.append(f"remove {asset_id}")
        for release in self.releases:
            release["assets"] = [a for a in release["assets"] if a["id"] != asset_id]

    def upload(self, tag: str, files: list[Path]) -> None:
        self.writes.append("upload " + " ".join(file.name for file in files))
        for file in files:
            if file.name in self.lost:
                continue
            self._attach(self.releases_of(tag)[0], file.name, file.read_bytes())

    def publish(self, tag: str, *, prerelease: bool) -> None:
        self.writes.append(f"publish {tag}")
        self.releases_of(tag)[0].update(draft=False, prerelease=prerelease)


TAG = "v0.3.0rc1"
NAMES = (
    "dist/slowquery_detective-0.3.0rc1-py3-none-any.whl",
    "dist/slowquery_detective-0.3.0rc1.tar.gz",
    "showcase/showcase-slowquery-detective-0.3.0rc1.json",
    "showcase/docs-slowquery-detective-0.3.0rc1.json",
)


def _folder(parent: Path, version: str = "0.3.0rc1") -> Path:
    """What the job downloads: each artifact in its own folder."""
    folder = parent / "assets"
    for name in NAMES:
        path = folder / name.replace("0.3.0rc1", version)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(f"bytes of {name}".encode())
    return folder


@pytest.fixture()
def assets(tmp_path: Path) -> Path:
    return _folder(tmp_path)


def _all(folder: Path) -> dict[str, bytes]:
    files = {Path(name).name: (folder / name).read_bytes() for name in NAMES}
    sums = [f"{hashlib.sha256(files[name]).hexdigest()}  {name}\n" for name in sorted(files)]
    return files | {"SHA256SUMS": "".join(sums).encode()}


def _held(github: Releases) -> dict[str, bytes]:
    [release] = github.releases
    return {asset["name"]: github.contents[asset["id"]] for asset in release["assets"]}


def test_RB_20_a_new_release_gets_every_file_before_it_is_published(assets: Path) -> None:
    github = Releases()
    release_assets.attach(github, TAG, assets, notes="the notes")
    assert _held(github) == _all(assets)
    assert [write.split()[0] for write in github.writes] == ["create", "upload", "publish"]
    assert (github.releases[0]["draft"], github.notes) == (False, "the notes")


@pytest.mark.parametrize(("tag", "prerelease"), [("v0.3.0rc1", True), ("v0.3.0", False)])
def test_RB_22_a_candidate_is_a_pre_release(tmp_path: Path, tag: str, prerelease: bool) -> None:
    github = Releases()
    release_assets.attach(github, tag, _folder(tmp_path, tag[1:]), notes="n")
    assert github.releases[0]["prerelease"] is prerelease


def test_P_40_the_same_bytes_are_skipped(assets: Path) -> None:
    github = Releases()
    first = dict(list(_all(assets).items())[:2])
    github.add(TAG, draft=True, assets=first)
    release_assets.attach(github, TAG, assets, notes="n")
    [upload] = [write for write in github.writes if write.startswith("upload")]
    assert set(upload.split()[1:]) == set(_all(assets)) - set(first)
    assert _held(github) == _all(assets)


def test_P_40_a_second_run_changes_nothing(assets: Path) -> None:
    github = Releases()
    release_assets.attach(github, TAG, assets, notes="n")
    github.writes.clear()
    release_assets.attach(github, TAG, assets, notes="n")
    assert github.writes == []


@pytest.mark.parametrize("draft", [True, False])
@pytest.mark.parametrize("name", [*(Path(name).name for name in NAMES), "SHA256SUMS"])
def test_P_40_other_bytes_fail_before_any_upload(assets: Path, name: str, draft: bool) -> None:
    github = Releases()
    github.add(TAG, draft=draft, assets={name: b"other"})
    with pytest.raises(release_assets.AssetError, match=re.escape(name)):
        release_assets.attach(github, TAG, assets, notes="n")
    assert github.writes == []
    assert _held(github) == {name: b"other"}


def test_P_40_an_upload_that_was_cut_short_is_done_again(assets: Path) -> None:
    """GitHub keeps an empty asset in state ``starter``, and says that it can be deleted."""
    github = Releases()
    github.add(TAG, draft=True, assets={"SHA256SUMS": b""})
    github.releases[0]["assets"][0]["state"] = "starter"
    release_assets.attach(github, TAG, assets, notes="n")
    assert [write.split()[0] for write in github.writes] == ["remove", "upload", "publish"]
    assert _held(github) == _all(assets)


def test_P_40_a_published_release_is_never_cleaned_up(assets: Path) -> None:
    github = Releases()
    github.add(TAG, draft=False, assets=_all(assets))
    github.releases[0]["assets"][0]["state"] = "starter"
    with pytest.raises(release_assets.AssetError, match="not complete"):
        release_assets.attach(github, TAG, assets, notes="n")
    assert github.writes == []


def test_RB_20_a_draft_without_every_file_is_not_published(assets: Path) -> None:
    github = Releases()
    github.lost = {"SHA256SUMS"}
    with pytest.raises(release_assets.AssetError, match="stays a draft"):
        release_assets.attach(github, TAG, assets, notes="n")
    assert github.releases[0]["draft"] is True


@pytest.mark.parametrize(("extra", "code"), [(None, 0), ("notes.txt", 1)])
def test_RB_20_the_script_as_the_job_runs_it(
    assets: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    extra: str | None,
    code: int,
) -> None:
    github = Releases()
    monkeypatch.setattr(release_assets, "GitHub", lambda repository: github)
    monkeypatch.setenv("GITHUB_REF_NAME", TAG)
    monkeypatch.setenv("GITHUB_REPOSITORY", "o/r")
    monkeypatch.setattr("sys.argv", ["release_assets.py", str(assets)])
    monkeypatch.chdir(ROOT)
    if extra is not None:
        (assets / extra).write_bytes(b"?")
    assert release_assets.main() == code
    assert ("::error::" in capsys.readouterr().out) is (code == 1)
    assert [release["draft"] for release in github.releases] == ([False] if code == 0 else [])


def test_P_40_a_file_that_this_run_did_not_build_fails(assets: Path) -> None:
    github = Releases()
    github.add(TAG, draft=True, assets={"extra.exe": b"?"})
    with pytest.raises(release_assets.AssetError, match=r"extra\.exe"):
        release_assets.attach(github, TAG, assets, notes="n")
    assert github.writes == []


def test_P_40_a_published_release_that_lacks_a_file_fails(assets: Path) -> None:
    """Its assets are locked: a new file could not be added."""
    github = Releases()
    github.add(TAG, draft=False, assets=dict(list(_all(assets).items())[:2]))
    with pytest.raises(release_assets.AssetError, match="published"):
        release_assets.attach(github, TAG, assets, notes="n")
    assert github.writes == []


def test_P_40_two_releases_of_one_tag_fail(assets: Path) -> None:
    github = Releases()
    github.add(TAG, draft=True, assets={})
    github.add(TAG, draft=True, assets={})
    with pytest.raises(release_assets.AssetError, match="2 releases"):
        release_assets.attach(github, TAG, assets, notes="n")
    assert github.writes == []


@pytest.mark.parametrize("missing", NAMES)
def test_RB_20_a_run_without_every_file_attaches_none(assets: Path, missing: str) -> None:
    (assets / missing).unlink()
    github = Releases()
    with pytest.raises(release_assets.AssetError, match=re.escape(Path(missing).name)):
        release_assets.attach(github, TAG, assets, notes="n")
    assert github.writes == []


@pytest.mark.parametrize(
    "name",
    [
        "dist/slowquery_detective-0.2.1.tar.gz",
        "showcase/slowquery_detective-0.3.0rc1-py3-none-any.whl",  # another job's "wheel"
        "dist/docs-slowquery-detective-0.3.0rc1.json",
        "other/notes.txt",
        "notes.txt",
    ],
)
def test_RB_20_a_run_with_another_file_attaches_none(assets: Path, name: str) -> None:
    path = assets / name
    path.parent.mkdir(exist_ok=True)
    path.write_bytes(b"?")
    github = Releases()
    with pytest.raises(release_assets.AssetError, match=re.escape(path.name)):
        release_assets.attach(github, TAG, assets, notes="n")
    assert github.writes == []


def test_the_notes_are_the_releases_part_of_the_changelog() -> None:
    text = "# Changelog\n\nWords.\n\n## 0.3.0rc1 - 2026-12-28\n\nNew.\n\n### Added\n\n- A.\n\n## 0.2.1 - 2026-10-20\n\nOld.\n"
    assert release_assets.notes_of(text, "0.3.0rc1") == "New.\n\n### Added\n\n- A.\n"
    assert release_assets.notes_of(text, "0.2.1") == "Old.\n"
    with pytest.raises(release_assets.AssetError, match=r"0\.3\.0"):
        release_assets.notes_of(text, "0.3.0")


def test_RB_20_the_job_downloads_and_never_builds() -> None:
    downloads = uses(RELEASE, "release-assets", "actions/download-artifact")
    assert [step["with"] for step in downloads] == [
        {"artifact-ids": DIST_ID, "path": "assets/dist"},
        {"artifact-ids": SHOWCASE_ID, "path": "assets/showcase"},
    ]
    assert runs(RELEASE, "release-assets") == ["python3 scripts/release_assets.py assets"]
    text = json.dumps(steps(RELEASE, "release-assets"))
    for word in ("uv build", "uv sync", "setup-uv"):
        assert word not in text, word


@pytest.mark.parametrize("name", ["release_gate.py", "release_assets.py"])
def test_the_release_scripts_need_the_standard_library_only(name: str) -> None:
    """Their jobs hold the write permission, or decide on it: nothing is installed there."""
    done = subprocess.run(
        [
            sys.executable,
            "-I",
            "-S",
            "-c",
            f"import runpy; runpy.run_path({str(ROOT / 'scripts' / name)!r})",
        ],
        capture_output=True,
        text=True,
    )
    assert done.returncode == 0, done.stderr


def test_the_github_client_calls_the_cli(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Every call as the CLI gets it, against a stand-in ``gh`` on the path."""
    log = tmp_path / "calls.jsonl"
    gh = tmp_path / "bin" / "gh"
    gh.parent.mkdir()
    listing = "\n".join(json.dumps({"tag_name": t, "id": k}) for k, t in ((7, TAG), (6, "v0.2.1")))
    gh.write_text(
        f"#!{sys.executable}\nimport json, sys\n"
        f"open({str(log)!r}, 'a').write(json.dumps(sys.argv[1:]) + chr(10))\n"
        f"if '--jq' in sys.argv: print({listing!r})\n"
        "elif 'Accept: application/octet-stream' in sys.argv: sys.stdout.buffer.write(b'\\x00\\xff')\n"
    )
    gh.chmod(0o755)
    monkeypatch.setenv("PATH", f"{gh.parent}{os.pathsep}{os.environ['PATH']}")
    github = release_assets.GitHub("o/r")
    assert [release["id"] for release in github.releases_of(TAG)] == [7]
    assert github.read(9) == b"\x00\xff"
    github.create_draft(TAG, prerelease=True, notes="the notes")
    github.upload(TAG, [tmp_path / "a b.whl"])
    github.publish(TAG, prerelease=False)
    github.remove(9)
    calls = [json.loads(line) for line in log.read_text().splitlines()]
    assert calls[0][:3] == ["api", "--paginate", "repos/o/r/releases?per_page=100"]
    assert calls[1][-1] == "repos/o/r/releases/assets/9"
    assert calls[5] == ["api", "-X", "DELETE", "repos/o/r/releases/assets/9"]
    assert calls[2][:3] == ["release", "create", TAG]
    assert {"--draft", "--verify-tag", "--prerelease"} <= set(calls[2])
    assert calls[3] == ["release", "upload", TAG, str(tmp_path / "a b.whl"), "--repo", "o/r"]
    assert calls[4] == [
        "release",
        "edit",
        TAG,
        "--draft=false",
        "--prerelease=false",
        "--repo",
        "o/r",
    ]


def test_a_failing_cli_fails_the_job(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    gh = tmp_path / "gh"
    gh.write_text("#!/bin/sh\necho 'HTTP 403' >&2\nexit 1\n")
    gh.chmod(0o755)
    monkeypatch.setenv("PATH", f"{tmp_path}{os.pathsep}{os.environ['PATH']}")
    with pytest.raises(release_assets.AssetError, match="403"):
        release_assets.GitHub("o/r").releases_of(TAG)
