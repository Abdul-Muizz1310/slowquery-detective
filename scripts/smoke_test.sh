#!/usr/bin/env bash
# Install the wheel in dist/ into new environments, away from this checkout, and import it.
# ci.yml, release.yml and showcase-rehearsal.yml run this on the files they keep.
set -euo pipefail

wheel=$(ls "$PWD"/dist/*.whl)
sdist=$(ls "$PWD"/dist/*.tar.gz)
cd "$(mktemp -d)"

# Without extras: the root and core import, and a core function runs.
uv venv --python 3.12 bare
uv pip install --python bare/bin/python "$wheel"
bare/bin/python -I -c "import slowquery_detective, slowquery_detective.core as c; assert c.fingerprint('select 1')"

# With [fastapi,postgres]: install is importable.
uv venv --python 3.12 full
uv pip install --python full/bin/python "$wheel[fastapi,postgres]"
full/bin/python -I -c "from slowquery_detective import install; assert callable(install)"

# The wheel lists the license under .dist-info/licenses, and the sdist holds LICENSE.
bare/bin/python -I - "$wheel" "$sdist" <<'PY'
import sys, tarfile, zipfile
names = zipfile.ZipFile(sys.argv[1]).namelist()
assert any(n.endswith(".dist-info/licenses/LICENSE") for n in names), names
assert "slowquery_detective/py.typed" in names, names
assert "slowquery_detective/prompts/llm_explain.md" in names, names
assert any(n.endswith("/LICENSE") for n in tarfile.open(sys.argv[2]).getnames())
PY
echo "the wheel works outside the checkout"
