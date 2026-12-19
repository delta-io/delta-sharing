#!/usr/bin/env bash
# Installed as `bot-test` in the bot venv from the DEFAULT-BRANCH control checkout.
# It is the only command the engineer agent may run, and it accepts only the
# shapes below.
#
# Tests and lint execute code from the checkout, so they never run as the job
# user. Each run copies the checkout (without .git) into the home of the
# unprivileged user $BOT_TEST_USER and runs there, as that user, with only the
# environment listed in agent_env. Nothing is copied back. When the workflow
# started the E2E test server, tests also get its recipient profile.
#
# The git-* modes read the checkout as the job user with fixed arguments.
set -euo pipefail
: "${REPO_ROOT:?REPO_ROOT is required}"
: "${BOT_RUNTIME:?BOT_RUNTIME is required}"

die() { printf '%s\n' "$*" >&2; exit 2; }

# git on the checkout, as the job user: nothing from the caller's environment or the
# user/system git configuration, and no hooks or external helpers.
checkout_git() {
  /usr/bin/env -i PATH="$PATH" HOME="${HOME:-/}" LANG="${LANG:-C.UTF-8}" \
    GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_NOSYSTEM=1 GIT_TERMINAL_PROMPT=0 GIT_OPTIONAL_LOCKS=0 \
    git -C "$REPO_ROOT" --no-pager -c core.fsmonitor=false -c core.hooksPath=/dev/null "$@"
}

agent=${BOT_TEST_USER:-}
agent_home=
work=
agent_env=()

# Fail closed: without a separate test user nothing runs.
require_agent() {
  [[ $agent =~ ^[a-z_][a-z0-9_-]*$ ]] || die "BOT_TEST_USER names no test user: refusing to run tests as the job user"
  [[ $agent != root && $agent != "$(id -un)" ]] || die "BOT_TEST_USER must be a separate unprivileged user"
  agent_home=$(sudo -n -u "$agent" -H -- /usr/bin/printenv HOME) \
    || die "The test user $agent is unavailable: refusing to run tests as the job user"
  [[ $agent_home == /* && $agent_home != / ]] || die "Unexpected home directory for $agent"
  work="$agent_home/work"
}

# as_agent DIR CMD...: run CMD in DIR as the test user with exactly agent_env.
as_agent() {
  local dir=$1; shift
  sudo -n -u "$agent" -H -- /usr/bin/env -i "${agent_env[@]}" \
    /bin/bash -c 'cd "$1" && shift && exec "$@"' bash "$dir" "$@" 9>&-
}

build_agent_env() {
  local java_home=$1 uv_bin cargo_bin path=/usr/local/bin:/usr/bin:/bin
  # Toolchains are resolved here, on the job side, and passed as plain directories.
  if uv_bin=$(command -v uv 2>/dev/null); then path="$(dirname "$uv_bin"):$path"; fi
  if cargo_bin=$(rustup which cargo 2>/dev/null); then path="$(dirname "$cargo_bin"):$path"; fi
  agent_env=(CI=true HOME="$agent_home" USER="$agent" LOGNAME="$agent" LANG="${LANG:-C.UTF-8}"
    GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_NOSYSTEM=1 GIT_TERMINAL_PROMPT=0 SPARK_LOCAL_IP=127.0.0.1)
  if [[ -n $java_home ]]; then
    agent_env+=(JAVA_HOME="$java_home"); path="$java_home/bin:$path"
  fi
  agent_env+=(PATH="$path")
}

# One-way copy of the checkout into the test user's home. Build output there is kept
# between runs; files deleted from the checkout are deleted there too.
sync_checkout() {
  local state="$BOT_RUNTIME/agent-sync" f
  as_agent "$agent_home" mkdir -p "$work"
  ( cd "$REPO_ROOT"
    checkout_git ls-files -z --cached --others --exclude-standard \
      | while IFS= read -r -d '' f; do
          if [[ -e $f || -L $f ]]; then printf '%s\0' "$f"; fi
        done | LC_ALL=C sort -zu ) > "$state/files.new"
  if [[ -f $state/files ]]; then
    LC_ALL=C comm -z -23 "$state/files" "$state/files.new" | as_agent "$work" xargs -0 -r rm -f --
  fi
  tar -C "$REPO_ROOT" --null --no-recursion -T "$state/files.new" -cf - | as_agent "$work" tar -xf -
  mv "$state/files.new" "$state/files"
}

# The recipient profile of the E2E test server, when the workflow started one.
stage_profile() {
  local profile="$BOT_RUNTIME/e2e/profile.share"
  [[ -s $profile ]] || return 0
  as_agent "$agent_home" /bin/sh -c 'umask 077 && cat > "$HOME/e2e-profile.share"' < "$profile"
  agent_env+=(DELTA_SHARING_TEST_PROFILE="$agent_home/e2e-profile.share")
}

# Nothing of the test user may still be running when a run starts.
stop_leftovers() {
  local i
  for i in 1 2 3 4 5 6 7 8 9 10; do
    sudo -n pkill -KILL -u "$agent" || true   # exits 1 when there is nothing to kill
    pgrep -u "$agent" > /dev/null 2>&1 || return 0
    sleep 0.5
  done
  die "Processes of the test user from an earlier run are still running: not starting another run"
}

# run_as_agent JAVA_HOME SUBDIR CMD... (JAVA_HOME is empty for the Python modes)
run_as_agent() {
  local java_home=$1 subdir=$2 rc=0; shift 2
  require_agent
  mkdir -p "$BOT_RUNTIME/agent-sync"
  # One run at a time, and nothing left over from an earlier run.
  exec 9> "$BOT_RUNTIME/agent-sync/lock"
  flock 9
  stop_leftovers
  build_agent_env "$java_home"
  # Python runs build the native wrapper first, which needs a C compiler on the runner.
  if [[ -z $java_home ]] && ! as_agent "$agent_home" /bin/sh -c 'command -v cc' > /dev/null 2>&1; then
    printf '%s\n' 'This runner has no C compiler (cc), so the native Python wrapper cannot be built' \
      'and Python tests and lint cannot run here. Report this as blocked; do not retry.' >&2
    exit 3
  fi
  sync_checkout
  stage_profile
  as_agent "$work/$subdir" "$@" || rc=$?
  exit "$rc"
}

mode=${1:?Select python-test, python-lint, scala-<module>-test, git-status, git-diff or git-log}
shift
case "$mode" in
  python-test)
    # No all-tests default: select a test file and optional -k expression.
    [ "$#" -ge 1 ] && [ "$#" -le 3 ] || die 'Select one Python test file, optionally -k EXPRESSION'
    case "$1" in delta_sharing/tests/test_*.py) ;; *) exit 2 ;; esac
    [[ "$1" != *..* ]] || exit 2
    if [ "$#" -ne 1 ]; then [ "$#" -eq 3 ] && [ "$2" = '-k' ] || exit 2; fi
    run_as_agent "" python uv run --frozen --python 3.11 dev/pytest "$@"
    ;;
  python-lint)
    [ "$#" -eq 0 ] || exit 2
    run_as_agent "" python uv run --frozen --python 3.11 dev/lint-python
    ;;
  scala-client-test|scala-client212-test|scala-spark-test|scala-server-test)
    [ "$#" -eq 1 ] && [[ "$1" =~ ^[A-Za-z0-9_.*]+$ ]] && [[ "$1" =~ [A-Za-z0-9_] ]] || die 'Select a targeted test suite pattern'
    module=${mode#scala-}; module=${module%-test}
    if [ "$module" = server ]; then
      java_home="${JAVA_HOME_8_X64:?Java 8 must be provisioned for server tests}"
    else
      java_home="${JAVA_HOME_17_X64:?Java 17 must be provisioned for client/Spark tests}"
    fi
    if [ "$module" = client212 ]; then
      run_as_agent "$java_home" . ./build/sbt ++2.12.18 "client/testOnly $1"
    fi
    run_as_agent "$java_home" . ./build/sbt "$module/testOnly $1"
    ;;
  git-status)
    [ "$#" -eq 0 ] || die 'git-status takes no arguments'
    checkout_git status --short --branch
    ;;
  git-diff)
    # bot-test git-diff [--stat] [REPO_RELATIVE_PATH]
    args=(diff --no-ext-diff --no-textconv HEAD)
    if [ "${1:-}" = --stat ]; then args+=(--stat); shift; fi
    if [ "$#" -eq 1 ]; then
      [[ "$1" =~ ^[A-Za-z0-9_][A-Za-z0-9_./-]*$ && "$1" != *..* ]] || die 'Select one repository-relative path'
      args+=(-- "$1"); shift
    fi
    [ "$#" -eq 0 ] || die 'Usage: bot-test git-diff [--stat] [PATH]'
    checkout_git "${args[@]}"
    ;;
  git-log)
    [ "$#" -eq 0 ] || die 'git-log takes no arguments'
    checkout_git log -n 20 --no-ext-diff --date=short --format='%h %ad %s'
    ;;
  *) die "Unsupported bot-test mode: $mode" ;;
esac
