#!/usr/bin/env bash
# End-to-end test support for the engineer jobs. Run only from the default-branch
# control checkout, as the job user.
#
#   start-server  Start the OpenSharing test server. The only step that receives the
#                 cloud test secrets; they stay in the server process.
#   create-agent  Create the unprivileged user that bot-test runs tests as, and check
#                 that it can use the test toolchains but not the job user's files.
#   cleanup       Remove that user and stop the server. Safe to run more than once;
#                 fails if the user, its processes or the server remain.
set -euo pipefail

# One user per run, so jobs that share a host never touch each other's user.
AGENT="dsbot-${GITHUB_RUN_ID:?GITHUB_RUN_ID is required}-${GITHUB_RUN_ATTEMPT:?GITHUB_RUN_ATTEMPT is required}"
STALE_SECONDS=21600   # six hours: far longer than a job can run
READY=DELTA_SHARING_TEST_SERVER_READY
PRIVATE="${BOT_RUNTIME:-}/e2e"   # under BOT_RUNTIME, which only the job user can enter

fail() { printf '::error::%s\n' "$*"; exit 1; }
# Root is needed only for useradd, userdel and pkill; everything else runs as the test user.
as_user() { local user=$1; shift; sudo -n -u "$user" -H -- "$@"; }
as_agent() { as_user "$AGENT" "$@"; }

start_server() {
  if [[ -z ${AWS_ACCESS_KEY_ID:-} ]]; then
    echo "::notice::Cloud test secrets are not configured: no test server, integration tests will skip."
    return 0
  fi
  [[ $PRIVATE != *[[:space:]]* ]] || fail "BOT_RUNTIME must not contain whitespace"
  umask 077
  mkdir -p "$PRIVATE/tmp"
  # Everything the server writes, including its temporary files, stays in the private
  # directory, which cleanup removes.
  export JAVA_TOOL_OPTIONS="-Djava.io.tmpdir=$PRIVATE/tmp"
  # The server writes this credential file itself; keep it in the private directory.
  export GOOGLE_APPLICATION_CREDENTIALS="$PRIVATE/gcp-key.json"
  export AWS_REGION="${AWS_REGION:-us-west-2}" AWS_DEFAULT_REGION="${AWS_DEFAULT_REGION:-us-west-2}"
  export JAVA_HOME="${JAVA_HOME_17_X64:?Java 17 must be provisioned before the test server}"
  export PATH="$JAVA_HOME/bin:$PATH"
  cd "${GITHUB_WORKSPACE:?}/bot-control"
  setsid nohup ./build/sbt \
    "opensharingTestServer/runMain io.delta.sharing.server.TestDeltaSharingServer $PRIVATE/server.pid $PRIVATE/profile.share" \
    > "$PRIVATE/server.log" 2>&1 < /dev/null &
  local launcher=$! waited=0 limit=${E2E_SERVER_START_TIMEOUT:-900}
  echo "$launcher" > "$PRIVATE/launcher.pid"
  until grep -q "$READY" "$PRIVATE/server.log" 2>/dev/null; do
    if ! kill -0 "$launcher" 2>/dev/null || (( waited >= limit )); then
      tail -n 30 "$PRIVATE/server.log" || true
      fail "The test server did not become ready (waited ${waited}s)"
    fi
    sleep 2; waited=$((waited + 2))
  done
  [[ -s $PRIVATE/profile.share ]] || fail "The test server wrote no recipient profile"
  echo "Test server is ready after ${waited}s"
}

kill_user_processes() {
  local user=$1 i
  for i in 1 2 3 4 5 6 7 8 9 10; do
    sudo -n pkill -KILL -u "$user" || true   # exits 1 when there is nothing to kill
    sleep 0.5
    pgrep -u "$user" >/dev/null 2>&1 || return 0
  done
}

# remove_user USER: kill its processes and delete it. Returns 1 if either remains.
remove_user() {
  local user=$1
  id -u "$user" >/dev/null 2>&1 || return 0
  kill_user_processes "$user"
  # Its leftovers in the shared temporary directories, deleted as that user. Running a
  # command as a user can start a session manager for it, so stop its processes again.
  as_user "$user" find /tmp /var/tmp -xdev -user "$user" -delete > /dev/null 2>&1 || true
  kill_user_processes "$user"
  sudo -n userdel --remove "$user" || true
  if id -u "$user" >/dev/null 2>&1 || pgrep -u "$user" >/dev/null 2>&1; then
    echo "::error::Could not remove the test user $user or its processes; remove them on the runner."
    return 1
  fi
}

# What jobs that never reached cleanup left behind (for example a runner that was stopped).
# A user's age comes from the creation time create_agent records in the account's comment
# field, which the test user cannot change.
remove_stale_leftovers() {
  # Toolchain directories of such jobs (see setup-bot-tests); they belong to the job user.
  find /tmp -maxdepth 1 -name 'delta-sharing-bot-tools.*' -user "$(id -un)" \
    -mmin "+$((STALE_SECONDS / 60))" -exec rm -rf {} + 2>/dev/null || true
  local user comment now; now=$(date +%s)
  while IFS=: read -r user _ _ _ comment _; do
    [[ $user =~ ^dsbot-[0-9]+-[0-9]+$ && $user != "$AGENT" ]] || continue
    [[ $comment =~ created=([0-9]+)$ ]] || continue
    if (( now - BASH_REMATCH[1] > STALE_SECONDS )); then
      echo "Removing stale test user $user"
      remove_user "$user" || true
    fi
  done < <(getent passwd)
}

# Every probe runs as the test user. A probe that should be denied but succeeds stops the job.
denied() { local what=$1; shift; if as_agent "$@" >/dev/null 2>&1; then fail "Test user isolation check failed: $what"; fi; echo "ok: $what is denied"; }
# closed WHAT DIR: the test user can neither list nor enter DIR (so not reach files in it by name).
closed() { denied "listing or entering $1" /bin/sh -c 'test -r "$1" || test -x "$1"' sh "$2"; }
allowed() { local what=$1; shift; as_agent "$@" >/dev/null 2>&1 || fail "The test user cannot $what"; echo "ok: can $what"; }

create_agent() {
  : "${BOT_RUNTIME:?BOT_RUNTIME is required}"
  remove_stale_leftovers
  remove_user "$AGENT" || fail "A test user named $AGENT already exists and could not be removed"
  sudo -n useradd --create-home --user-group --shell /bin/bash \
    --comment "delta-sharing bot test user created=$(date +%s)" "$AGENT"
  local home; home=$(getent passwd "$AGENT" | cut -d: -f6)
  [[ $home == /* && $home != / ]] || fail "Unexpected home directory for $AGENT"
  as_agent chmod 700 "$home"

  # The job's temporary directory holds step outputs and other per-job files.
  chmod 700 "${RUNNER_TEMP:?RUNNER_TEMP is required}"
  local job_home; job_home=$(getent passwd "$(id -un)" | cut -d: -f6)
  [[ $job_home == /* ]] || fail "Cannot find the job user's home directory"

  denied "sudo" sudo -n true
  closed "the job's temporary directory" "$RUNNER_TEMP"
  closed "the job user's home directory" "$job_home"
  closed "the bot runtime" "$BOT_RUNTIME"
  closed "the test server's files" "$PRIVATE"
  if [[ -n ${RUNNER_WORKSPACE:-} ]]; then
    # The runner's registration key sits two levels above its work folder.
    denied "reading the runner's registration key" test -r "$(dirname "$(dirname "$RUNNER_WORKSPACE")")/.credentials_rsaparams"
  fi
  if [[ -s $PRIVATE/server.pid ]]; then
    local pid; pid=$(<"$PRIVATE/server.pid")
    [[ $pid =~ ^[0-9]+$ ]] || fail "Unexpected test server pid"
    denied "reading the test server's environment" cat "/proc/$pid/environ"
    denied "signalling the test server" kill -0 "$pid"
  fi
  allowed "run Java 17" "${JAVA_HOME_17_X64:?}/bin/java" -version
  allowed "run Java 8" "${JAVA_HOME_8_X64:?}/bin/java" -version
  allowed "run uv" "$(command -v uv)" --version
  allowed "run cargo" "$(rustup which cargo)" --version
  # Scala tests don't need it, so this is a warning; bot-test reports it for Python runs.
  if ! as_agent /bin/sh -c 'PATH=/usr/local/bin:/usr/bin:/bin command -v cc' >/dev/null 2>&1; then
    echo "::warning::No C compiler (cc) on this runner: Python tests cannot build the native wrapper."
  fi

  printf 'BOT_TEST_USER=%s\n' "$AGENT" >> "$GITHUB_ENV"
}

# True while PID is still this job's test server (pids can be reused; zombies don't count).
is_server() {
  grep -qa TestDeltaSharingServer "/proc/$1/cmdline" 2>/dev/null
}

# Returns 1 if a server process is still running afterwards.
stop_server() {
  [[ -d $PRIVATE ]] || return 0
  local name pid i left=0 pids=()
  for name in launcher server; do
    [[ -s $PRIVATE/$name.pid ]] || continue
    pid=$(<"$PRIVATE/$name.pid")
    [[ $pid =~ ^[0-9]+$ ]] && is_server "$pid" || continue
    if [[ $name == launcher ]]; then kill -KILL -- "-$pid" 2>/dev/null || true; fi
    kill -KILL "$pid" 2>/dev/null || true
    pids+=("$pid")
  done
  for pid in ${pids[@]+"${pids[@]}"}; do
    for i in 1 2 3 4 5 6 7 8 9 10; do is_server "$pid" || break; sleep 0.5; done
    if is_server "$pid"; then left=1; fi
  done
  rm -rf "$PRIVATE"
  if (( left )); then
    echo "::error::The test server is still running; stop it on the runner."
    return 1
  fi
}

cleanup() {
  local rc=0
  remove_user "$AGENT" || rc=1
  if [[ -n ${BOT_RUNTIME:-} ]]; then stop_server || rc=1; fi
  if [[ ${BOT_TOOLS:-} == /tmp/delta-sharing-bot-tools.* ]]; then rm -rf "$BOT_TOOLS"; fi
  return "$rc"
}

case "${1:-}" in
  start-server) : "${BOT_RUNTIME:?BOT_RUNTIME is required}"; start_server ;;
  create-agent) create_agent ;;
  cleanup) cleanup ;;
  *) echo "Usage: bot-e2e.sh start-server|create-agent|cleanup" >&2; exit 2 ;;
esac
