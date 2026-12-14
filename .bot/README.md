# Delta Sharing bot engine onboarding

## Status and scope

This integration prepares reviewer + reviewer follow-up, engineer author + engineer
follow-up, and daily journal/distilled learning. Every bot job targets the existing
`[self-hosted, Linux, X64, delta-sharing-linux]` runner. The integration is staged
OFF: no privileged job runs until a maintainer sets the activation variables below.
Learning auto-merge is explicitly disabled. There is no fixed repository-name
allowlist: API routes and consumer App-token scope derive from GitHub's current
repository context. Same-repository PR/fork and maintainer checks still apply.

The engine repository is internal and IP-restricted. A consumer-owned composite
fetches a reviewed immutable engine commit using a read-only, engine-scoped App
token, then installs it in a separate step without that token. It never calls an
internal cross-repo action/reusable workflow. The single engine pin is in
`.github/actions/setup-bot-engine/action.yml`; its built wheel supplies matching
runtime/SDK/npm locks. All third-party Actions are pinned to full commits.

These are newly authored consumer workflows, not an assertion that the engine's
historical templates work unchanged. Until the checks below run with approved
credentials on this exact worker, the integration is NOT end-to-end verified.

## Maintainer prerequisites (do not paste secret values into chat or PRs)

1. Install the existing `oss-reviewer-bot` and `oss-engineer-bot` GitHub Apps on
   `delta-io/delta-sharing`. An org owner may need to approve the installations.
   Give reviewer contents write + pull-requests write (the follow-up resolves
   fixed review threads, which needs contents write; the review token itself
   asks only for contents read); engineer contents, issues and pull-requests
   write + Actions read (learning downloads author-run logs).
   Each App used to download the engine must also be installed on
   `databricks/databricks-bot-engine` with contents read.
   The engine currently recognizes a fixed reviewer login, so a differently named
   reviewer App is NOT a drop-in replacement. No App needs workflow-edit rights.
2. Add these repository secrets, using the values through GitHub Settings or your
   approved secret-management process, never through an agent conversation:

   | Secret | Purpose |
   | --- | --- |
   | `REVIEW_BOT_APP_ID` | Existing reviewer App ID |
   | `REVIEW_BOT_APP_PRIVATE_KEY` | Reviewer App private key |
   | `ENGINEER_BOT_APP_ID` | Existing engineer App ID |
   | `ENGINEER_BOT_APP_PRIVATE_KEY` | Engineer App private key |
   | `BOT_DATABRICKS_TOKEN` | Least-privilege model token for the selected workspace |

   Add repository variable `BOT_DATABRICKS_HOST`: the bare, direct workspace host,
   no scheme or path. The workflow validates it and builds a full Model Serving
   endpoint. It must pair with the token and serve the pinned engine's configured
   review/second-review/judge models. Check actual cross-review completion, not
   just the workflow's green status. Engineer jobs give the cloud test secrets used
   by Build and Test to one step only; see [Testing and limits](#testing-and-limits).
3. Confirm the worker's access policy **before allowing any workflow to use it**,
   not merely before enabling the bot flags. Registration to a public repository
   makes runner access relevant to other workflows too; the bot flags and labels
   are not runner access controls. Require fork-workflow approval for **all
   external contributors**, not only first-time contributors, and have an org
   administrator verify runner-group repository/workflow restrictions.
   A persistent worker sharing a host/account with other services is not isolated:
   separate runner folders and job-local configuration prevent accidental clashes,
   NOT credential access by arbitrary code. Engineer tests/native builds execute
   code and should use an ephemeral isolated worker. Keep engineer activation off
   until its isolation and the write-token exposure below have explicit approval.
4. Worker prerequisites: Python 3.11 with venv, Git, `gh`, curl, tar and native
   C/C++ build prerequisites (a `cc` on the default system path; Python tests
   build a native wrapper), plus approved access to the engine, GitHub Actions
   downloads, model endpoints and dependency registries. The workflows provision
   Node 22; engineer jobs also provision Java 8/17, uv and a job-local Rust
   toolchain for the native Python wrapper. Set optional variable
   `BOT_RUST_TOOLCHAIN` to a reviewed exact Rust version to pin it; otherwise the
   setup action installs stable. Bot jobs install no system packages. Engineer
   jobs need passwordless `sudo` for `useradd`, `userdel`, `pkill -KILL -u` and
   running commands as the test user they create, plus `flock`, `tar` and `xargs`.
   Grant the job user only those rights, preferably through a root-owned helper
   that fixes the arguments and the `dsbot-<run>-<attempt>` user names.
   The job user's home directory must not be listable or enterable by other
   users (mode 0700 or 0750); the job stops otherwise.
   Dependency access must follow the approved registry policy. If egress requires
   a mirror, have maintainers adapt the job-local registry configuration without
   putting mirror credentials in agent-visible environments.
5. Create the `engineer-bot` issue/PR label. Protect workflow,
   bot policy and release paths through code-owner review. Do not grant bots the
   ability to edit their own workflows. Maintainer authorization is checked via
   the live collaborator permission API (write/maintain/admin), not the broad
   `CONTRIBUTOR` association. Only the two exact existing App identities get the
   bot exception for review/follow-up events.

## Activation and supervised verification

Issues, schedules and manual-dispatch workflows register from the default branch.
Review and merge this onboarding before attempting privileged runs. A checkout of
main protects the control files; it does not protect against an already-trusted
writer changing the workflow definition itself. Keep branch/runner protections.

1. Verify the offline **Bot configuration checks** job. It runs on a standard
   hosted runner with read-only permissions, no secrets or private-engine access,
   and is safe to run on fork PRs. Existing product CI is unchanged.
2. For the first dry review, pick a trusted, non-draft, same-repo PR while
   `BOT_ENGINE_ENABLED=false`. Then enable the master flag and dispatch
   **Reviewer Bot** from main with that PR number and `dry_run=true`. This does not post, but generated review text can appear in
   public Actions logs. Verify the engine revision, SDK/CLI, model endpoint and
   the completion of both review passes/judge when findings exist. Then perform
   a supervised posting run and a maintainer reply to verify follow-up separately.
   With the master on, every non-draft, same-repo PR is reviewed when it is
   opened, reopened or marked ready, and re-reviewed on each push. Fork PRs are
   skipped. No extra reviewer flag
   is needed; the engineer and learning flags remain unchanged.
3. Only after approving test execution/isolation, set `BOT_ENGINEER_ENABLED=true`.
   A maintainer labels a small non-sensitive issue `engineer-bot`, or dispatches
   **Engineer Bot** from main for an already-labelled issue. Label-event runs use
   the issue body snapshot from the label event, not later author edits. Issue
   Types map Bug to bug-fix and Task/Feature to task; absent type defaults bug-fix.
   Check exact red/green evidence, DCO sign-off and a proposed PR. Nothing auto-merges.
4. Set `BOT_LEARNING_ENABLED=true`. First dispatch **Engineer Bot - Learning**
   with the default `dry_run=true`: this checks selection and Actions-log access
   without model calls or git/PR writes. Then supervise a real extraction with
   `dry_run=false`. The daily schedule is 08:37 UTC. Review the public learning
   PR for sensitive content; no auto-merge is enabled. For a bounded recovery,
   supply the optional ISO `since` input. `.bot/knowledge/journal` is created on
   the first real learning; lessons are injected automatically by the engine.
5. Disable engineer/learning with their variables. Master `BOT_ENGINE_ENABLED=false` disables all five. Existing running jobs must be
   cancelled separately if necessary; a variable change doesn't stop them.

## Testing and limits

`bot-test`, a default-branch copy of `.github/scripts/bot-test.sh` installed into
the engine's venv, is the only command the engineer can run. It accepts targeted
test and lint shapes and three read-only `git-*` views of the checkout.

Tests and lint run code from the checkout, so they never run as the job user:

- `bot-e2e.sh create-agent` creates an unprivileged user named after the run,
  closes the job's temporary directory to other users, checks that the new user
  has no `sudo` and can neither list nor enter that directory, the job user's
  home, the bot runtime or the test server's files, cannot read the server's
  process or the runner's registration key, and checks that it can run the
  toolchains. The workspace holds only public checkouts without credentials.
  `cleanup` removes it and fails the job if the user, its processes or the test
  server remain. In the author workflow that failure is reported at the end of the
  job, so it does not block publishing. Users and toolchain directories left by
  jobs that never reached cleanup are removed by a later job once they are six
  hours old; a user's age is the creation time recorded in the account's comment
  field.
- Each `bot-test` run copies the checkout, without `.git`, into that user's home
  and runs there as that user with a fixed environment (`env -i`). Nothing is
  copied back. Model, GitHub and cloud credentials and caller variables are not
  passed. Without that user, `bot-test` refuses to run tests.
- Runs are serialized. Processes left by an earlier run are killed first, and a
  run does not start while any remain.

Integration (E2E) tests: `bot-e2e.sh start-server` starts the OpenSharing test
server from the control checkout as the job user. It is the only step that gets
the cloud test secrets, the same ones Build and Test uses, and they stay in that
process and its private directory. Tests get only the server's recipient profile
through `DELTA_SHARING_TEST_PROFILE`, so they read the shared test tables through
short-lived signed URLs. Without the secrets no server starts and integration
tests skip. The server uses fixed local ports, so a second engineer job on the
same host fails at this step until the first has finished. The server runs as
the job user, like the engine: the user boundary separates the secrets from test
code, while the engine's own file tools are kept away from them by its path rules
and by `bot-test` being the only command it can run. Suites of the deprecated reference server (`server/`) read cloud
storage directly and still cannot run in a bot job. `.github/tests` pins which
step gets the secrets and the launcher's behavior.

The launcher selects Java 8 for server and Java 17 for client/Spark. Python uses
`uv run --frozen`; the repository lock is not changed. Scala client work needs
both 2.12 and 2.13 verification. The test user starts each job with empty caches,
so the first run downloads and builds dependencies. A bot run covers the tests
the bot selected, not the full CI matrix; review new or changed tests in bot PRs.

The reviewer runs the installed engine using Python isolated imports from a
trusted control checkout, while reading a separately checked-out PR SHA through
`REVIEW_CONTENT_ROOT`. Engineer configuration/prompts also come from control,
not the PR head. `.github`, `.bot`, `.claude`, licensing, release/version files
and the uv lock are write-denied to engineer tools. Those path rules and the
engine's credential scrubbing are defense in depth; the separate test user is
what isolates test code.

Consumer read/write tokens are scoped to Delta Sharing and minted after bootstrap
installation. The author uses a read-only token; after it finishes, a fresh token
can report the issue outcome. That token gets contents/PR write only when the
author succeeded and publishing is attempted. Follow-up/learning need write access during their respective
operations. Git push auth is per-process via `gh`, never a token in a remote URL.
No workflow enables `secrets: inherit`, a privileged fork trigger, learning
PR auto-merge, or automatic issue closure.

### Engineer follow-up write access — activation blocker

The pinned engine's `--phase followup` applies changes, tests, commits, pushes and
posts replies inside one invocation. It exposes no apply-only/separate-publisher
contract, so giving that invocation a read-only token would break its push/reply
operations. The current workflow therefore has a repo-scoped write token during
the whole follow-up command. Contents write also permits more than updating the
PR branch; it is not a branch-limited credential.

Test code runs as the separate test user (see above), so it cannot read that
token, the model token or the job user's files. The engine process itself still
holds the token for the whole follow-up, and the test user shares the host and
network with the job. Keep `BOT_ENGINEER_ENABLED` unset/false until maintainers
approve this arrangement and record any residual risk acceptance in the
deployment review. **Merging this integration does not record that acceptance or
enable engineer.**
A true read-only-agent/fresh-publisher split needs an engine API change and is not
claimed by this consumer integration. Reviewer and learning activation do not
constitute approval of engineer test execution.

Local checks (no network/model credentials):

```bash
python -I -m unittest discover -s .github/tests -v
for script in .github/scripts/*bot*.sh; do bash -n "$script"; done
```

The test runner needs PyYAML 6.0.3. Report static checks, product tests, runner
bootstrap, model review, follow-up and learning verification separately.
