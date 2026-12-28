# Contributing to slowquery-detective

Thank you for your help. This page covers the setup, how a change is made here, and what a pull request needs.

## Set up

You need Python 3.12 or later, [uv](https://docs.astral.sh/uv/), and Docker for the integration tests.

```bash
git clone https://github.com/Abdul-Muizz1310/slowquery-detective
cd slowquery-detective
uv sync --all-extras
uv run pytest
```

## How the code is built

[`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) has the layers, the way of a statement through the modules, and five rules that
every change keeps. Three of them decide most reviews:

- Nothing stored, logged, served or sent holds a value of a statement.
- No failure of the library reaches the host app.
- A rule is tested on a real plan, and the index it suggests is executed.

## Make a change

This project writes the spec first and the tests second.

1. **Spec.** Describe the behavior in [`docs/specs/`](docs/specs/) and list the cases, the failing ones too. Give each an id.
2. **Tests.** Write a test for each case, with its id in the name. Run them and see them fail.
3. **Code.** Write what makes them pass, and nothing more.

For a bug, start with a test that shows it.

### Add a rule

1. Add its cases to section 8 of [`08-v0.3-core.md`](docs/specs/08-v0.3-core.md): when it fires, what it says, and when it stays
   silent.
2. Write a class with a `name` and an `apply(ctx)` method in `src/slowquery_detective/core/rules/`. It gets a `RuleContext`
   and returns a `Suggestion` or `None`. It must be pure: no database, no network, no clock.
3. For an index, return an `IndexCandidate`. The library writes the DDL and quotes the names. A rule never builds SQL.
4. Add it to `default_rules()`, to the real-plan tests in `tests/integration/test_rules_real_plans.py`, and to the
   [rules catalogue](docs/site/reference/rules-catalogue.md).

### Change a fingerprint

An id is stored by every user, so it changes only together with `FINGERPRINT_SCHEME`. The tokenizer in `core/sqltext.py` is
frozen. Open an issue before you touch either.

### Change the docs

The pages in `docs/site/` follow a fixed form, and `tests/unit/test_docs.py` checks it. Python examples in the guides run in
CI unless they are marked `illustrative`. After a change to a docstring, a setting or the changelog, run:

```bash
uv run python scripts/build_docs.py
```

## Before you open a pull request

```bash
uv run ruff check . && uv run ruff format --check .
uv run mypy src/ && uv run mypy scripts/
uv run pytest --cov=slowquery_detective
uv run pytest -m integration
```

CI runs the same on Python 3.12, 3.13 and 3.14, and once more with the oldest supported dependencies. Unit tests must cover 90%
of the package, both tiers together 95%, and each module 85%, with branches.

- Keep a pull request to one concern.
- Use [Conventional Commits](https://www.conventionalcommits.org/): `fix(store): ...`, at most 72 characters.
- Add an entry to [`CHANGELOG.md`](CHANGELOG.md) when a user can notice the change.

## Release

For maintainers. A tag publishes, and nothing else does.

1. Merge a pull request that sets `version` in `pyproject.toml` and the date of the entry in `CHANGELOG.md`.
2. Start the `showcase-rehearsal` workflow on `main` with the tag you are about to push, such as `v0.3.0rc1`. It builds the
   wheel, runs the lab cases with it on Postgres, and keeps the evidence bundle as an artifact. It publishes nothing.
3. Push the tag. `release.yml` checks that it names the version, that its commit is on `main` and that `ci` is green there.
   Then it builds once and waits for the approval of the `pypi` environment.
4. After the approval it uploads to PyPI with attestations, and attaches the same files, the bundle, the docs snapshot and
   `SHA256SUMS` to the GitHub release.

A version is spent once a file of it is on PyPI. A fix after that is a new version.

## Report a security problem

Do not open an issue. Follow [`SECURITY.md`](SECURITY.md).
