#!/usr/bin/env bash
# Two-user E2E smoke (temporary, not for merge). Steps, each run from the workflow:
#   start-server   runner user, cloud keys in env: start the OpenSharing test server
#   make-agent     create an unprivileged user and give it a copy of the checkout
#   probe          as the agent: confirm the isolation from the server user
#   red | green    as the agent: run the #745 reproduction (green applies the fix first)
set -euo pipefail

E2E=/tmp/e2e                     # world-readable: profile only
PRIV="$RUNNER_TEMP/e2e-private"  # runner-only server files
AGENT=dsagent
AGENT_HOME=/home/$AGENT
WORK=$AGENT_HOME/work
VENV=/opt/e2e-venv
PROFILE=$E2E/profile.share

as_agent() {
  # Start in the agent's own copy: it can't enter the runner's workspace.
  sudo -u "$AGENT" -H env -i -C "$WORK" PATH="$VENV/bin:/usr/bin:/bin" HOME="$AGENT_HOME" LANG=C.UTF-8 \
    DELTA_SHARING_TEST_PROFILE="$PROFILE" PYTHONPATH="$WORK/python" "$@"
}

case "${1:?step}" in
  start-server)
    umask 077
    mkdir -p "$PRIV"
    export GOOGLE_APPLICATION_CREDENTIALS="$PRIV/gcp-key.json"  # keep credential files private
    export AWS_REGION=us-west-2 AWS_DEFAULT_REGION=us-west-2
    sudo install -d -m 0755 "$E2E"
    sudo chown "$(id -un)" "$E2E"
    setsid nohup ./build/sbt \
      "opensharingTestServer/runMain io.delta.sharing.server.TestDeltaSharingServer $PRIV/server.pid $PRIV/profile.share" \
      > "$PRIV/server.log" 2>&1 < /dev/null &
    for _ in $(seq 1 120); do
      grep -q DELTA_SHARING_TEST_SERVER_READY "$PRIV/server.log" && break
      sleep 3
    done
    grep -q DELTA_SHARING_TEST_SERVER_READY "$PRIV/server.log" || { tail -40 "$PRIV/server.log"; exit 1; }
    install -m 0644 "$PRIV/profile.share" "$PROFILE"
    echo "server pid $(cat "$PRIV/server.pid"); profile at $PROFILE"
    ls -l "$PRIV" ;;

  make-agent)
    sudo useradd -m -s /bin/bash "$AGENT"
    sudo install -d -o "$(id -un)" -m 0755 "$VENV"
    # System python, so the agent never needs anything under the runner user's home.
    ( cd python && UV_PROJECT_ENVIRONMENT="$VENV" UV_PYTHON=/usr/bin/python3 \
        UV_PYTHON_PREFERENCE=only-system uv sync --frozen )
    chmod -R a+rX "$VENV"
    sudo cp -r "$GITHUB_WORKSPACE" "$WORK"
    sudo chown -R "$AGENT:$AGENT" "$WORK"
    id "$AGENT" ;;

  probe)
    pid=$(cat "$PRIV/server.pid")
    fail=0
    must_fail() {  # description, command...
      local what=$1; shift
      if as_agent "$@" >/dev/null 2>&1; then echo "LEAK: $what succeeded"; fail=1; else echo "ok: $what denied"; fi
    }
    must_work() {
      local what=$1; shift
      if as_agent "$@" >/dev/null 2>&1; then echo "ok: $what works"; else echo "BROKEN: $what failed"; fail=1; fi
    }
    must_fail "read the server's environment" cat "/proc/$pid/environ"
    must_fail "read the server's memory map" cat "/proc/$pid/maps"
    must_fail "signal the server" kill -0 "$pid"
    must_fail "read the private dir" ls "$PRIV"
    must_fail "read a private server file" cat "$PRIV/gcp-key.json"
    must_fail "read the server log" cat "$PRIV/server.log"
    must_fail "sudo" sudo -n true
    must_fail "docker" docker ps
    must_fail "find credentials in another process environment" \
      bash -c 'grep -lsa AWS_SECRET_ACCESS_KEY /proc/[0-9]*/environ | grep -q .'
    must_fail "find a readable credential file under /tmp" \
      bash -c 'grep -rlsa "\"private_key\"" /tmp | grep -q .'
    must_work "read the profile" cat "$PROFILE"
    must_work "reach the test server" python -c \
      "import json,requests; p=json.load(open('$PROFILE')); r=requests.get(p['endpoint'].rstrip('/')+'/shares', headers={'Authorization':'Bearer '+p['bearerToken']}, verify=False, timeout=30); r.raise_for_status()"
    exit "$fail" ;;

  red|green)
    [[ $1 == green ]] && as_agent python "$WORK/.github/smoke/fix_745.py" "$WORK"
    set +e
    as_agent python -m pytest -p no:cacheprovider -q -rA "$WORK/.github/smoke/test_ntz_parquet.py" \
      | tee "$RUNNER_TEMP/$1.txt"
    rc=${PIPESTATUS[0]}
    set -e
    if [[ $1 == red ]]; then
      (( rc == 1 )) || { echo "::error::expected the reproduction to FAIL without the fix (pytest exit $rc)"; exit 1; }
      grep -q "Could not parse datatype: timestamp_ntz" "$RUNNER_TEMP/red.txt" \
        && echo "RED: reproduced #745 (Could not parse datatype: timestamp_ntz)" \
        || { echo "::error::failed, but not with the #745 error; see the output above"; exit 1; }
    else
      (( rc == 0 )) || { echo "::error::expected the reproduction to PASS with the fix (pytest exit $rc)"; exit 1; }
      echo "GREEN: passes with the fix"
    fi ;;

  stop)
    [[ -f $PRIV/server.pid ]] && kill "$(cat "$PRIV/server.pid")" 2>/dev/null || true ;;
esac
