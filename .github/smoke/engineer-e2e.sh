#!/usr/bin/env bash
# TEMPORARY smoke test (not for merge): drives bot-test the way the engine does.
#   engineer-e2e.sh full     with a test server: red/green on a real integration test
#   engineer-e2e.sh no-keys  no server: unit tests only, checks toolchains and the test user
set -euo pipefail
mode=${1:?full or no-keys}
cd "$REPO_ROOT"
out="$RUNNER_TEMP/smoke-out.txt"

# expect RC CMD...: run, show the end of the output, require the exit status.
expect() {
  local want=$1 rc=0; shift
  echo "::group::$* (expect exit $want)"
  "$@" > "$out" 2>&1 || rc=$?
  tail -n 25 "$out"
  echo "::endgroup::"
  [[ $rc == "$want" ]] || { echo "::error::'$*' exited $rc, expected $want"; exit 1; }
  echo "ok: '$*' exited $rc"
}
has() { grep -qE "$1" "$out" || { echo "::error::output lacks: $1"; exit 1; }; echo "ok: output has: $1"; }

echo "BOT_TEST_USER=${BOT_TEST_USER:-<unset>}"
expect 0 bot-test git-status
expect 0 bot-test git-diff --stat
expect 0 bot-test git-log
expect 2 bot-test git-diff --output=/tmp/smoke-should-not-exist
[[ ! -e /tmp/smoke-should-not-exist ]]
expect 2 env BOT_TEST_USER= bot-test python-lint

if [[ $mode == full ]]; then
  cat > python/delta_sharing/tests/test_smoke_e2e.py <<'PY'
import pytest

from delta_sharing.delta_sharing import load_as_pandas
from delta_sharing.tests.conftest import ENABLE_INTEGRATION, SKIP_MESSAGE


@pytest.mark.skipif(not ENABLE_INTEGRATION, reason=SKIP_MESSAGE)
def test_table1_has_two_rows(profile_path):
    pdf = load_as_pandas(f"{profile_path}#share1.default.table1", use_delta_format=False)
    assert len(pdf) == 2
PY
  # Red: a simulated client bug (load_as_pandas drops its last row).
  python3 -I - <<'PY'
from pathlib import Path
path = Path("python/delta_sharing/reader.py")
text = path.read_text()
anchor = "        col_map = {}\n        for col in merged.columns:\n"
at = text.index(anchor, text.index("    def to_pandas(self)"))
path.write_text(text[:at] + "        merged = merged.iloc[:-1]  # simulated regression\n" + text[at:])
PY
  expect 1 bot-test python-test delta_sharing/tests/test_smoke_e2e.py
  has "assert 1 == 2"
  has "1 failed"
  # Green: the bug is gone.
  git checkout -- python/delta_sharing/reader.py
  expect 0 bot-test python-test delta_sharing/tests/test_smoke_e2e.py
  has "1 passed"
  # Nothing a test wrote came back into the checkout.
  [[ "$(git status --short)" == "?? python/delta_sharing/tests/test_smoke_e2e.py" ]] \
    || { git status --short; echo "::error::unexpected changes in the checkout"; exit 1; }
  echo "ok: the checkout only has the new test file"
  # A Scala client suite with integration tests, as the test user with only the profile.
  expect 0 bot-test scala-client-test '*DeltaSharingRestClientSuite'
  grep -E "Tests: succeeded" "$out" || true
  has "Tests: succeeded [1-9][0-9]*, failed 0"
else
  expect 0 bot-test scala-client-test '*DeltaSharingFileProfileProviderSuite'
  has "Tests: succeeded [1-9][0-9]*, failed 0"
  if command -v cc > /dev/null; then
    expect 0 bot-test python-test delta_sharing/tests/test_protocol.py
    has "passed"
  else
    # No C compiler on this runner: bot-test must say so instead of failing in the build.
    expect 3 bot-test python-test delta_sharing/tests/test_protocol.py
    has "no C compiler"
  fi
fi
echo "SMOKE PASSED ($mode)"
