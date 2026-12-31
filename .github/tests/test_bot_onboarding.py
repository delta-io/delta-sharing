"""Offline checks for the consumer-owned bot integration. No model or GitHub calls."""
from __future__ import annotations

import importlib.util
import json
import os
from pathlib import Path
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

import yaml

ROOT = Path(__file__).resolve().parents[2]
SCRIPTS = ROOT / ".github/scripts"
spec = importlib.util.spec_from_file_location("bot_context", SCRIPTS / "bot-context.py")
context = importlib.util.module_from_spec(spec)
spec.loader.exec_module(context)
REPO = "example-owner/example-repo"
CLOUD_SECRETS = ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AZURE_TEST_ACCOUNT_KEY", "GOOGLE_SERVICE_ACCOUNT_KEY")
PR = {"state": "open", "draft": False,
      "head": {"sha": "a" * 40, "ref": "bot/test", "repo": {"full_name": REPO}},
      "base": {"sha": "b" * 40}, "labels": [{"name": "engineer-bot"}, {"name": "review-bot"}]}


class EventTests(unittest.TestCase):
    def setUp(self):
        scope = patch.dict(os.environ, {"GITHUB_REPOSITORY": REPO})
        scope.start()
        self.addCleanup(scope.stop)

    def event(self):
        return {"repository": {"full_name": REPO}, "sender": {"login": "maintainer", "type": "User"},
                "pull_request": {"number": 42}, "comment": {"id": 123}}

    def call(self, mode="review", event=None, actor="maintainer", pr=None, permission="write"):
        event = event or self.event()
        def api(route):
            if route.endswith("/permission"):
                return {"permission": permission}
            if "/pulls/" in route:
                return pr or PR
            raise AssertionError(route)
        with patch.object(context, "api", side_effect=api):
            return context.prepare(mode, "pull_request", event, actor)

    def test_maintainer_review_has_live_validated_shas(self):
        out, env = self.call()
        self.assertEqual(out["eligible"], "true")
        self.assertEqual(out["head"], "a" * 40)
        self.assertEqual(env["PR_NUMBER"], 42)

    def test_contributor_without_write_is_not_authorized(self):
        out, env = self.call(permission="read")
        self.assertEqual(out, {"eligible": "false"})
        self.assertFalse(env)

    def test_private_org_membership_does_not_require_association_member(self):
        event = self.event()
        event["comment"]["author_association"] = "CONTRIBUTOR"
        self.assertEqual(self.call(event=event)[0]["eligible"], "true")

    def test_same_repository_is_checked_live_not_just_in_event(self):
        pr = {**PR, "head": {**PR["head"], "repo": {"full_name": "outside/fork"}}}
        self.assertEqual(self.call(pr=pr)[0]["eligible"], "false")

    def test_draft_and_closed_prs_skip(self):
        for update in ({"draft": True}, {"state": "closed"}):
            with self.subTest(update=update):
                self.assertEqual(self.call(pr={**PR, **update})[0]["eligible"], "false")

    def test_deleted_head_repo_skips(self):
        pr = {**PR, "head": {**PR["head"], "repo": None}}
        self.assertEqual(self.call(pr=pr)[0]["eligible"], "false")

    def test_manual_dispatch_cannot_bypass_fork_floor(self):
        pr = {**PR, "head": {**PR["head"], "repo": {"full_name": "outside/fork"}}}
        def api(route):
            return {"permission": "admin"} if route.endswith("/permission") else pr
        with patch.object(context, "api", side_effect=api):
            out, env = context.prepare("review", "workflow_dispatch", self.event(), "maintainer", "42")
        self.assertEqual(out["eligible"], "false")
        self.assertFalse(env)

    def test_review_and_followup_need_no_label(self):
        for mode in ("review", "review-followup"):
            for labels in ([], [{"name": "engineer-bot"}], [{"name": "engineer-bot-learning"}]):
                with self.subTest(mode=mode, labels=labels):
                    out, _ = self.call(mode, pr={**PR, "labels": labels})
                    self.assertEqual(out["eligible"], "true")

    def test_engineer_followup_requires_label(self):
        self.assertEqual(self.call("engineer-followup", pr={**PR, "labels": []})[0]["eligible"], "false")

    def test_bot_exception_requires_real_bot_sender(self):
        event = self.event()
        actor = "oss-reviewer-bot[bot]"
        with patch.object(context, "api", return_value={"permission": "read"}):
            self.assertFalse(context.is_maintainer(actor, event, allow_bot=True))
            event["sender"] = {"login": actor, "type": "Bot"}
            self.assertTrue(context.is_maintainer(actor, event, allow_bot=True))
            self.assertFalse(context.is_maintainer(actor, event, allow_bot=False))

    def test_wrong_repo_and_invalid_numbers_fail(self):
        event = self.event()
        event["repository"]["full_name"] = "outside/fork"
        with self.assertRaises(ValueError):
            self.call(event=event)
        for value in ("0", "1; id", "-1", "42\nBAD=1"):
            with self.subTest(value=value), self.assertRaises(ValueError):
                context.number(value)

    def test_api_and_head_checks_use_current_repository_without_a_fixed_name(self):
        repo = "another-owner/another-project"
        event = {**self.event(), "repository": {"full_name": repo}}
        pr = {**PR, "head": {**PR["head"], "repo": {"full_name": repo}}}
        routes = []
        def api(route):
            routes.append(route)
            return {"permission": "write"} if route.endswith("/permission") else pr
        with patch.dict(os.environ, {"GITHUB_REPOSITORY": repo}), patch.object(context, "api", side_effect=api):
            out, _ = context.prepare("review", "pull_request", event, "maintainer")
        self.assertEqual(out["eligible"], "true")
        self.assertEqual(routes, [f"repos/{repo}/collaborators/maintainer/permission", f"repos/{repo}/pulls/42"])

    def test_missing_repository_context_fails_before_any_api(self):
        with patch.dict(os.environ, {}, clear=True), patch.object(context, "api") as api:
            with self.assertRaises(KeyError):
                context.prepare("review", "pull_request", self.event(), "maintainer")
            api.assert_not_called()

    def test_invalid_head_sha_fails(self):
        with self.assertRaises(ValueError):
            self.call(pr={**PR, "head": {**PR["head"], "sha": "main"}})

    def test_issue_body_comes_from_label_event_not_later_edit(self):
        event = self.event()
        event["issue"] = {"number": 7, "title": "Approved title\nUNTRUSTED=1", "body": "Approved snapshot", "type": {"name": "Bug"}}
        current = {"state": "open", "body": "Later edit", "html_url": f"https://github.com/{REPO}/issues/7", "labels": [{"name": "engineer-bot"}]}
        def api(route):
            return {"permission": "write"} if route.endswith("/permission") else current
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, {"RUNNER_TEMP": tmp}), patch.object(context, "api", side_effect=api):
            out, env = context.prepare("engineer", "issues", event, "maintainer")
            self.assertEqual(out["flow"], "bug-fix")
            self.assertEqual(Path(tmp, "issue_body.txt").read_text(), "Approved snapshot")
            context.write_values(str(Path(tmp, "env")), env)
            text = Path(tmp, "env").read_text()
            self.assertIn("ISSUE_TITLE<<BOT_", text)
            self.assertIn("Approved title\nUNTRUSTED=1", text)


    def test_engineer_rejects_closed_pr_and_unlabelled_issues_without_writing_body(self):
        event = self.event()
        event["issue"] = {"number": 7, "body": "Approved snapshot"}
        for change in ({"state": "closed"}, {"pull_request": {"url": "a-pr"}}, {"labels": []}):
            current = {"state": "open", "labels": [{"name": "engineer-bot"}], **change}
            def api(route):
                return {"permission": "write"} if route.endswith("/permission") else current
            with self.subTest(change=change), tempfile.TemporaryDirectory() as tmp, \
                    patch.dict(os.environ, {"RUNNER_TEMP": tmp}), patch.object(context, "api", side_effect=api):
                out, env = context.prepare("engineer", "issues", event, "maintainer")
                self.assertEqual(out, {"eligible": "false"})
                self.assertFalse(env)
                self.assertFalse(Path(tmp, "issue_body.txt").exists())

    def test_engineer_dispatch_uses_current_issue_and_maps_issue_types(self):
        for issue_type, expected in (("Bug", "bug-fix"), ("Task", "task"), ("Feature", "task"), ("Other", "bug-fix")):
            current = {"state": "open", "labels": [{"name": "engineer-bot"}],
                       "body": "Current dispatch body", "title": "Current title",
                       "html_url": f"https://github.com/{REPO}/issues/7",
                       "type": {"name": issue_type}}
            def api(route):
                return {"permission": "write"} if route.endswith("/permission") else current
            with self.subTest(issue_type=issue_type), tempfile.TemporaryDirectory() as tmp, \
                    patch.dict(os.environ, {"RUNNER_TEMP": tmp}), patch.object(context, "api", side_effect=api):
                out, env = context.prepare("engineer", "workflow_dispatch", self.event(), "maintainer", "7")
                self.assertEqual(out, {"eligible": "true", "flow": expected})
                self.assertEqual(env["ISSUE_TITLE"], "Current title")
                self.assertEqual(Path(tmp, "issue_body.txt").read_text(), "Current dispatch body")


class MainTests(unittest.TestCase):
    def invoke(self, mode, event_name, event, repo=REPO, permission="read"):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            payload, output = root / "event.json", root / "output"
            payload.write_text(json.dumps(event))
            env = {"GITHUB_EVENT_PATH": str(payload), "GITHUB_EVENT_NAME": event_name,
                   "GITHUB_REPOSITORY": repo, "GITHUB_ACTOR": "maintainer",
                   "GITHUB_OUTPUT": str(output), "GITHUB_ENV": str(root / "env")}
            with patch.dict(os.environ, env), patch.object(sys, "argv", ["bot-context.py", mode]), \
                    patch.object(context, "api", return_value={"permission": permission}) as api:
                rc = context.main()
                return rc, output.read_text(), api.call_args_list

    def test_scheduled_learning_accepts_minimal_payload_without_api_calls(self):
        rc, output, calls = self.invoke("learning", "schedule", {"schedule": "37 8 * * *"})
        self.assertEqual(rc, 0)
        self.assertRegex(output, r"eligible<<BOT_[0-9a-f]+\ntrue\n")
        self.assertFalse(calls)

    def test_scheduled_learning_uses_current_repository_for_app_token_scope(self):
        rc, output, calls = self.invoke("learning", "schedule", {"schedule": "37 8 * * *"},
                                        repo="another-owner/another-project")
        self.assertEqual(rc, 0)
        self.assertRegex(output, r"repository_name<<BOT_[0-9a-f]+\nanother-project\n")
        self.assertFalse(calls)

    def test_schedule_exception_does_not_apply_to_other_modes(self):
        event = {"repository": {"full_name": REPO}, "schedule": "37 8 * * *"}
        rc, output, calls = self.invoke("review", "schedule", event)
        self.assertEqual(rc, 0)
        self.assertRegex(output, r"eligible<<BOT_[0-9a-f]+\nfalse\n")
        self.assertEqual(len(calls), 1)
        self.assertTrue(calls[0].args[0].endswith("/permission"))

    def test_scheduled_learning_rejects_wrong_runner_repository(self):
        # A claimed payload repository must not override the runner context.
        with self.assertRaisesRegex(ValueError, "Wrong repository"):
            self.invoke("learning", "schedule", {"repository": {"full_name": REPO}}, repo="outside/fork")

    def test_unsupported_trigger_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "Unsupported trigger"):
            self.invoke("learning", "issue_comment", {})

    def test_manual_learning_still_requires_maintainer(self):
        rc, output, calls = self.invoke("learning", "workflow_dispatch", {"repository": {"full_name": REPO}})
        self.assertEqual(rc, 0)
        self.assertRegex(output, r"eligible<<BOT_[0-9a-f]+\nfalse\n")
        self.assertEqual(len(calls), 1)


class WorkflowTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        # BaseLoader preserves the Actions `on` key instead of YAML 1.1's boolean.
        cls.workflows = {p.name: yaml.load(p.read_text(), Loader=yaml.BaseLoader)
                         for p in (ROOT / ".github/workflows").glob("*bot*.yml")
                         if p.name != "bot-config-checks.yml"}

    def test_bot_policy_has_the_same_codeowners_as_github_configuration(self):
        rules = {}
        for line in (ROOT / ".github/CODEOWNERS").read_text().splitlines():
            fields = line.split("#", 1)[0].split()
            if len(fields) > 1:
                rules[fields[0]] = fields[1:]
        self.assertTrue(rules["/.bot/"])
        self.assertEqual(rules["/.bot/"], rules["/.github/"])

    def test_reviewer_followup_does_not_duplicate_push_reviews(self):
        triggers = self.workflows["reviewer-bot-followup.yml"]["on"]
        self.assertEqual(triggers, {"pull_request_review_comment": {"types": ["created"]}})

    def test_all_new_workflows_use_one_checkout_revision(self):
        workflows = list(self.workflows.values()) + [yaml.load(
            (ROOT / ".github/workflows/bot-config-checks.yml").read_text(), Loader=yaml.BaseLoader)]
        uses = {step["uses"] for workflow in workflows for job in workflow["jobs"].values()
                for step in job["steps"] if step.get("uses", "").startswith("actions/checkout@")}
        self.assertEqual(uses, {"actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1"})

    def test_model_host_guard_accepts_only_bare_databricks_hosts(self):
        action = yaml.load((ROOT / ".github/actions/setup-bot-engine/action.yml").read_text(), Loader=yaml.BaseLoader)
        command = action["runs"]["steps"][0]["run"]
        script = re.search(r"python3\.11 -I - <<'PY'\n(.*?)\nPY", command, re.S).group(1)
        valid = ("adb-1.2.azuredatabricks.net", "foo.cloud.databricks.com")
        invalid = ("evil.com", "x.databricks.com.evil.com", "https://foo.databricks.com",
                   "foo.databricks.com/path", "", "foo.databricks.com\nBAD=1")
        for host in valid + invalid:
            with self.subTest(host=host):
                result = subprocess.run([sys.executable, "-I", "-"], input=script,
                                        env={"BOT_DATABRICKS_HOST": host}, capture_output=True, text=True)
                self.assertEqual(result.returncode == 0, host in valid, result.stderr)

    def test_composite_actions_do_not_read_unsupported_workflow_contexts(self):
        # Regression for the live runner's "Unrecognized named-value: vars".
        # Contexts must be resolved by the caller, not inside a composite.
        for path in (ROOT / ".github/actions").glob("setup-bot-*/action.yml"):
            document = yaml.load(path.read_text(), Loader=yaml.BaseLoader)
            content = json.dumps(document["runs"])
            with self.subTest(action=path.parent.name):
                self.assertNotRegex(content, r"\b(?:vars|secrets)\.")
                for key in re.findall(r"\binputs\.([A-Za-z0-9_-]+)", content):
                    self.assertIn(key, document["inputs"])
        action = yaml.load((ROOT / ".github/actions/setup-bot-engine/action.yml").read_text(), Loader=yaml.BaseLoader)
        self.assertEqual(action["inputs"]["model-host"]["required"], "true")
        self.assertEqual(action["runs"]["steps"][0]["env"]["BOT_DATABRICKS_HOST"], "${{ inputs.model-host }}")
        tests = yaml.load((ROOT / ".github/actions/setup-bot-tests/action.yml").read_text(), Loader=yaml.BaseLoader)
        self.assertEqual(tests["inputs"]["rust-toolchain"]["default"], "stable")
        rust = next(s for s in tests["runs"]["steps"] if s.get("uses", "").startswith("dtolnay/rust-toolchain@"))
        self.assertEqual(rust["with"]["toolchain"], "${{ inputs.rust-toolchain }}")

    def test_workflows_pass_model_and_toolchain_settings_through_inputs(self):
        host = "${{ vars.BOT_DATABRICKS_HOST }}"
        token = "${{ secrets.BOT_DATABRICKS_TOKEN }}"
        for name, workflow in self.workflows.items():
            for step in workflow["jobs"]["bot"]["steps"]:
                with self.subTest(workflow=name, step=step.get("name")):
                    if step.get("uses", "").endswith("/setup-bot-engine"):
                        self.assertEqual(step["with"]["model-host"], host)
                    if step.get("uses", "").endswith("/setup-bot-tests"):
                        self.assertEqual(step["with"]["rust-toolchain"], "${{ vars.BOT_RUST_TOOLCHAIN || 'stable' }}")
                    if "DATABRICKS_TOKEN" in step.get("env", {}):
                        self.assertEqual(step["env"]["DATABRICKS_TOKEN"], token)

    def test_reviewer_runs_by_default_under_master_flag(self):
        workflow = self.workflows["reviewer-bot.yml"]
        # No label trigger: adding unrelated labels must not start duplicate reviews.
        self.assertEqual(workflow["on"]["pull_request"]["types"],
                         ["opened", "synchronize", "reopened", "ready_for_review"])
        for name in ("reviewer-bot.yml", "reviewer-bot-followup.yml"):
            condition = self.workflows[name]["jobs"]["bot"]["if"]
            self.assertIn("vars.BOT_ENGINE_ENABLED == 'true'", condition)
            self.assertNotIn("BOT_REVIEWER_ENABLED", json.dumps(self.workflows[name]))
            self.assertIn("github.event.pull_request.head.repo.fork == false", condition)
            self.assertNotIn("labels", condition)

    def test_reviewer_followup_token_can_resolve_threads_and_review_stays_read_only(self):
        def token(name):
            steps = self.workflows[name]["jobs"]["bot"]["steps"]
            return next(s for s in steps if s.get("id") == "app-token")["with"]
        self.assertEqual(token("reviewer-bot-followup.yml")["permission-contents"], "write")
        self.assertEqual(token("reviewer-bot-followup.yml")["permission-pull-requests"], "write")
        self.assertEqual(token("reviewer-bot.yml")["permission-contents"], "read")

    def test_configuration_check_is_hosted_and_unprivileged(self):
        workflow = yaml.load((ROOT / ".github/workflows/bot-config-checks.yml").read_text(), Loader=yaml.BaseLoader)
        self.assertEqual(workflow["permissions"], {"contents": "read"})
        self.assertEqual(workflow["jobs"]["configuration"]["runs-on"], "ubuntu-24.04")
        self.assertNotIn("secrets.", json.dumps(workflow))
        self.assertNotIn("setup-bot-engine", json.dumps(workflow))

    def test_five_bot_workflows_target_only_registered_runner_and_start_disabled(self):
        self.assertEqual(len(self.workflows), 5)
        for name, workflow in self.workflows.items():
            with self.subTest(name=name):
                job = workflow["jobs"]["bot"]
                self.assertEqual(job["runs-on"], ["self-hosted", "Linux", "X64", "delta-sharing-linux"])
                self.assertIn("vars.BOT_ENGINE_ENABLED == 'true'", job["if"])
                self.assertNotIn("github.repository ==", job["if"])
                self.assertNotIn("id-token", job["permissions"])
                self.assertNotIn("write", job["permissions"].values())

    def test_control_checkout_is_default_branch_and_actor_check_precedes_secrets(self):
        for name, workflow in self.workflows.items():
            with self.subTest(name=name):
                steps = workflow["jobs"]["bot"]["steps"]
                self.assertEqual(steps[0]["with"]["ref"], "${{ github.event.repository.default_branch || 'main' }}")
                self.assertEqual(steps[0]["with"]["persist-credentials"], "false")
                self.assertEqual(steps[1]["id"], "context")
                self.assertIn("bot-control/.github/scripts/bot-context.py", steps[1]["run"])
                self.assertNotIn("secrets.", json.dumps(steps[:2]))
                for step in steps[2:]:
                    self.assertIn("if", step)

    def test_pr_workflows_have_fork_floor(self):
        for workflow in self.workflows.values():
            if any(k in workflow["on"] for k in ("pull_request", "pull_request_review_comment")):
                self.assertIn("github.event.pull_request.head.repo.fork == false", workflow["jobs"]["bot"]["if"])

    def test_external_actions_are_pinned_and_no_private_cross_repo_uses(self):
        documents = list(self.workflows.values())
        documents += [yaml.load(p.read_text(), Loader=yaml.BaseLoader) for p in (ROOT / ".github/actions").glob("*/action.yml")]
        for document in documents:
            lists = [job["steps"] for job in document.get("jobs", {}).values()]
            if "runs" in document:
                lists.append(document["runs"]["steps"])
            for steps in lists:
                for step in steps:
                    uses = step.get("uses", "")
                    if uses and not uses.startswith("./"):
                        self.assertRegex(uses, r"^[A-Za-z0-9_.-]+/[A-Za-z0-9_./-]+@[0-9a-f]{40}$")
                    self.assertNotIn("databricks/databricks-bot-engine/", uses)

    def test_consumer_app_tokens_never_default_to_all_installation_repos(self):
        for workflow in self.workflows.values():
            for step in workflow["jobs"]["bot"]["steps"]:
                if step.get("uses", "").startswith("actions/create-github-app-token@"):
                    self.assertEqual(step["with"]["repositories"], "${{ steps.context.outputs.repository_name }}")
                    self.assertEqual(step["with"]["owner"], "${{ github.repository_owner }}")

    def test_setup_separates_engine_fetch_from_build_and_pins_one_revision(self):
        action = yaml.load((ROOT / ".github/actions/setup-bot-engine/action.yml").read_text(), Loader=yaml.BaseLoader)
        steps = action["runs"]["steps"]
        self.assertRegex(steps[0]["env"]["ENGINE_REF"], r"^[0-9a-f]{40}$")
        fetch = next(s for s in steps if s.get("id") == "engine-source")
        install = steps[-1]
        self.assertIn("ENGINE_TOKEN", fetch["env"])
        self.assertNotIn("ENGINE_TOKEN", install["env"])
        self.assertNotIn("GH_TOKEN", install["env"])
        self.assertIn("databricks_bot_engine.install_runtime", (SCRIPTS / "install-bot-engine.sh").read_text())

    def test_engineer_and_learning_have_separate_activation_gates(self):
        for name in ("engineer-bot.yml", "engineer-bot-followup.yml"):
            self.assertIn("BOT_ENGINEER_ENABLED", self.workflows[name]["jobs"]["bot"]["if"])
        self.assertIn("BOT_LEARNING_ENABLED", self.workflows["engineer-bot-learning.yml"]["jobs"]["bot"]["if"])
        self.assertFalse(yaml.safe_load((ROOT / ".bot/config.yaml").read_text())["retrospective"]["auto_merge_learning_pr"])

    def test_cloud_test_secrets_reach_only_the_test_server_step(self):
        agent_steps = {"engineer-bot.yml": "Implement approved issue",
                       "engineer-bot-followup.yml": "Address review feedback"}
        for name, workflow in self.workflows.items():
            steps = workflow["jobs"]["bot"]["steps"]
            holders = [s["name"] for s in steps if any("secrets." + c in json.dumps(s) for c in CLOUD_SECRETS)]
            with self.subTest(workflow=name):
                if name not in agent_steps:
                    self.assertEqual(holders, [])
                    continue
                self.assertEqual(holders, ["Start the E2E test server"])
                names = [s["name"] for s in steps]
                server, user, agent = (names.index(n) for n in (
                    "Start the E2E test server", "Create the unprivileged test user", agent_steps[name]))
                step = steps[server]
                self.assertEqual(set(step["env"]), set(CLOUD_SECRETS))
                self.assertEqual(step["run"], "bash bot-control/.github/scripts/bot-e2e.sh start-server")
                self.assertNotIn("uses", step)
                self.assertEqual(steps[user]["run"], "bash bot-control/.github/scripts/bot-e2e.sh create-agent")
                self.assertNotIn("env", steps[user])
                # Toolchains first, then server, then the test user, then anything holding a token.
                self.assertLess(names.index("Provision test toolchains"), server)
                self.assertEqual(user, server + 1)
                tokens = [i for i, s in enumerate(steps)
                          if s.get("uses", "").startswith("actions/create-github-app-token@")]
                self.assertLess(user, min(tokens))
                self.assertLess(user, agent)
                cleanup = steps[agent + 1]
                self.assertEqual(cleanup["name"], "Stop the E2E test server and remove the test user")
                self.assertEqual(cleanup["run"], "bash bot-control/.github/scripts/bot-e2e.sh cleanup")
                self.assertEqual(cleanup["if"], "always() && steps.context.outputs.eligible == 'true'")
                if name == "engineer-bot.yml":
                    # A cleanup failure must not block publishing, but must still fail the job.
                    self.assertEqual((cleanup["id"], cleanup["continue-on-error"]), ("cleanup", "true"))
                    self.assertEqual(steps[-1]["if"], "always() && steps.cleanup.outcome == 'failure'")
                    self.assertIn("exit 1", steps[-1]["run"])
                else:
                    self.assertNotIn("continue-on-error", cleanup)
                    self.assertIs(cleanup, steps[-1])

    def test_engineer_can_only_run_the_trusted_launcher(self):
        config = yaml.safe_load((ROOT / ".bot/config.yaml").read_text())
        self.assertEqual(config["bash_allowlist"], [["bot-test"]])
        self.assertIn(".git", config["denied_subpaths"])
        action = (ROOT / ".github/actions/setup-bot-tests/action.yml").read_text()
        self.assertIn('install -m 700 "$SCRIPT_ROOT/bot-test.sh" "$BOT_RUNTIME/venv/bin/bot-test"', action)
        # The Rust toolchain must be readable by the test user, so not under BOT_RUNTIME.
        self.assertIn("printf 'CARGO_HOME=%s/cargo\\n' \"$tools\"", action)
        self.assertNotIn('"$BOT_RUNTIME" >> "$GITHUB_ENV"', action)

    def test_all_bot_python_entrypoints_use_isolated_imports(self):
        for workflow in self.workflows.values():
            for step in workflow["jobs"]["bot"]["steps"]:
                for line in step.get("run", "").splitlines():
                    if "-m databricks_bot_engine." in line:
                        self.assertIn("python -I -m ", line)


class InstallBoundaryTests(unittest.TestCase):
    def test_fetch_rejects_multiline_ref_before_auth_or_git(self):
        with tempfile.TemporaryDirectory() as tmp:
            env = {"PATH": os.defpath, "ENGINE_REF": "a" * 40 + "\nmain", "ENGINE_TOKEN": "dummy",
                   "RUNNER_TEMP": tmp, "GITHUB_OUTPUT": str(Path(tmp, "output"))}
            result = subprocess.run(["bash", str(SCRIPTS / "fetch-bot-engine.sh")], env=env, capture_output=True, text=True)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("40-character", result.stderr)
            self.assertEqual(list(Path(tmp).iterdir()), [])

    def test_install_refuses_ambient_credentials(self):
        with tempfile.TemporaryDirectory() as tmp:
            for key in ("ENGINE_TOKEN", "GH_TOKEN"):
                env = {"PATH": os.defpath, "ENGINE_REF": "a" * 40, "ENGINE_SOURCE": tmp,
                       "RUNNER_TEMP": tmp, "BOT_RUNTIME": tmp, key: "dummy"}
                with self.subTest(key=key):
                    result = subprocess.run(["bash", str(SCRIPTS / "install-bot-engine.sh")], env=env, capture_output=True, text=True)
                    self.assertNotEqual(result.returncode, 0)
                    self.assertIn("Do not pass", result.stderr)


SUDO_STUB = r"""#!/bin/bash
# Stand-in for sudo: records the call and runs "-u USER" commands as the current user.
# useradd/userdel keep a list of "existing" users in $STUB_USERS for the stand-in id.
printf '%s\n' "$*" >> "$STUB_LOG"
if [ "$1" = -n ] && [ "$2" = -u ]; then
  [ "$4" = -H ] && [ "$5" = -- ] || exit 97
  [ -z "${STUB_NO_USER:-}" ] || exit 1
  shift 5
  if [ -n "${STUB_DENY:-}" ] && [[ "$*" =~ $STUB_DENY ]]; then exit 1; fi
  HOME="$STUB_AGENT_HOME" exec "$@"
fi
case "$2" in
  pkill) exit 1 ;;
  useradd) echo "${@: -1}" >> "$STUB_USERS" ;;
  userdel)
    [ -z "${STUB_USERDEL_FAILS:-}" ] || exit 1
    grep -vx "${@: -1}" "$STUB_USERS" > "$STUB_USERS.new" || true
    mv "$STUB_USERS.new" "$STUB_USERS" ;;
esac
exit 0
"""
ID_STUB = r"""#!/bin/bash
# Stand-in for id: "id -u NAME" succeeds for the users listed in $STUB_USERS.
if [ "$1" = -u ] && [ -n "${2:-}" ]; then grep -qx "$2" "$STUB_USERS" 2>/dev/null && echo 1500; exit $?; fi
exec /usr/bin/id "$@"
"""
ALLOWED_CHILD_ENV = {"CI", "HOME", "USER", "LOGNAME", "LANG", "GIT_CONFIG_GLOBAL", "GIT_CONFIG_NOSYSTEM",
                     "GIT_TERMINAL_PROMPT", "SPARK_LOCAL_IP", "PATH", "JAVA_HOME", "DELTA_SHARING_TEST_PROFILE",
                     "PWD", "OLDPWD", "SHLVL", "_"}
NOT_FORWARDED = ["DATABRICKS_TOKEN", "BOT_MODEL_TOKEN", "GH_TOKEN", "GITHUB_TOKEN", "MODEL_ENDPOINT",
                 "BOT_MODEL_HOST", "BOT_DATABRICKS_HOST", "ACTIONS_ID_TOKEN_REQUEST_TOKEN", "AWS_ACCESS_KEY_ID",
                 "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN", "AZURE_TEST_ACCOUNT_KEY",
                 "GOOGLE_SERVICE_ACCOUNT_KEY", "GOOGLE_APPLICATION_CREDENTIALS", "PIP_INDEX_URL",
                 "UNEXPECTED_CALLER_VARIABLE", "GIT_CONFIG_COUNT", "GIT_CONFIG_VALUE_1"]


def running(pid: int) -> bool:
    """True while the process exists and is not a zombie waiting to be reaped."""
    try:
        return Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()[0] != "Z"
    except (FileNotFoundError, ProcessLookupError):
        return False


def write_script(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)
    path.chmod(0o755)


class TestLauncherTests(unittest.TestCase):
    """bot-test.sh with a stand-in sudo: the "test user" is the current user with another HOME."""

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.repo, self.runtime, self.home = self.root / "repo", self.root / "runtime", self.root / "agent-home"
        for d in (self.repo / "python", self.runtime, self.home, self.root / "rust"):
            d.mkdir(parents=True)
        record = ('#!/bin/bash\nprintf "%s\\n" "$PWD" "$*" > ' + shlex.quote(str(self.root / "args"))
                  + "\n/usr/bin/env > " + shlex.quote(str(self.root / "env")) + "\n")
        write_script(self.root / "bin/uv", record)
        write_script(self.root / "bin/cc", "#!/bin/sh\nexit 0\n")
        write_script(self.repo / "build/sbt", record)
        write_script(self.root / "bin/sudo", SUDO_STUB)
        write_script(self.root / "bin/rustup", f'#!/bin/sh\necho {shlex.quote(str(self.root / "rust/cargo"))}\n')
        (self.repo / ".gitignore").write_text("target/\n")
        (self.repo / "python/tracked.py").write_text("v1\n")
        git = ["git", "-C", str(self.repo), "-c", "user.email=t@example.com", "-c", "user.name=t"]
        subprocess.run([*git, "init", "-q"], check=True)
        subprocess.run([*git, "add", "-A"], check=True)
        subprocess.run([*git, "commit", "-q", "-m", "base"], check=True, capture_output=True)
        self.env = {"PATH": f"{self.root / 'bin'}:{os.defpath}", "HOME": str(self.root / "job-home"),
                    "REPO_ROOT": str(self.repo), "BOT_RUNTIME": str(self.runtime), "BOT_TEST_USER": "dsbot-test",
                    "JAVA_HOME_8_X64": str(self.root / "jdk8"), "JAVA_HOME_17_X64": str(self.root / "jdk17"),
                    "CARGO_HOME": str(self.root / "cargo"), "RUSTUP_HOME": str(self.root / "rustup"),
                    "STUB_LOG": str(self.root / "sudo.log"), "STUB_AGENT_HOME": str(self.home),
                    **{name: "not-forwarded" for name in NOT_FORWARDED}}

    def run_launcher(self, *args, **env):
        return subprocess.run(["bash", str(SCRIPTS / "bot-test.sh"), *args], env={**self.env, **env},
                              capture_output=True, text=True)

    def child_env(self):
        return dict(line.split("=", 1) for line in (self.root / "env").read_text().splitlines())

    def test_tests_run_as_the_test_user_on_a_copy_with_a_fixed_environment(self):
        work = self.home / "work"
        cases = [
            (["python-test", "delta_sharing/tests/test_protocol.py", "-k", "test_name"], work / "python",
             "run --frozen --python 3.11 dev/pytest delta_sharing/tests/test_protocol.py -k test_name", None),
            (["python-lint"], work / "python", "run --frozen --python 3.11 dev/lint-python", None),
            (["scala-client-test", "SomeSuite"], work, "client/testOnly SomeSuite", "17"),
            (["scala-client212-test", "SomeSuite"], work, "++2.12.18 client/testOnly SomeSuite", "17"),
            (["scala-spark-test", "SomeSuite"], work, "spark/testOnly SomeSuite", "17"),
            (["scala-server-test", "SomeSuite"], work, "server/testOnly SomeSuite", "8"),
        ]
        for args, cwd, expected_args, java in cases:
            with self.subTest(mode=args[0]):
                (self.root / "sudo.log").unlink(missing_ok=True)
                result = self.run_launcher(*args)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual((self.root / "args").read_text().splitlines(), [str(cwd), expected_args])
                child = self.child_env()
                self.assertLessEqual(set(child), ALLOWED_CHILD_ENV)
                self.assertEqual(child["HOME"], str(self.home))
                self.assertEqual(child["USER"], "dsbot-test")
                self.assertEqual(child["GIT_CONFIG_GLOBAL"], "/dev/null")
                self.assertEqual(child["SPARK_LOCAL_IP"], "127.0.0.1")
                path = child["PATH"].split(":")
                self.assertIn(str(self.root / "bin"), path)       # where uv was found
                self.assertIn(str(self.root / "rust"), path)      # the resolved Rust toolchain
                self.assertNotIn(str(self.runtime), child["PATH"])
                if java:
                    self.assertEqual(child["JAVA_HOME"], str(self.root / ("jdk" + java)))
                    self.assertEqual(path[0], str(self.root / ("jdk" + java) / "bin"))
                else:
                    self.assertNotIn("JAVA_HOME", child)
                calls = (self.root / "sudo.log").read_text().splitlines()
                self.assertEqual(calls[1], "-n pkill -KILL -u dsbot-test")
                self.assertTrue(all(c.startswith("-n -u dsbot-test -H -- ") for c in calls if "pkill" not in c))

    def test_copy_leaves_out_git_and_ignored_files_and_follows_deletions(self):
        work = self.home / "work"
        (self.repo / "new.py").write_text("untracked\n")
        (self.repo / "target").mkdir()
        (self.repo / "target/ignored").write_text("x\n")
        self.assertEqual(self.run_launcher("python-lint").returncode, 0)
        self.assertEqual((work / "python/tracked.py").read_text(), "v1\n")
        self.assertEqual((work / "new.py").read_text(), "untracked\n")
        self.assertTrue(os.access(work / "build/sbt", os.X_OK))
        self.assertFalse((work / ".git").exists())
        self.assertFalse((work / "target").exists())
        # A build output in the copy survives; an edit and a deletion in the checkout follow.
        (work / "target").mkdir()
        (work / "target/built").write_text("kept\n")
        (work / "python/tracked.py").write_text("changed by a test\n")
        (self.repo / "python/tracked.py").write_text("v2\n")
        (self.repo / "new.py").unlink()
        self.assertEqual(self.run_launcher("python-lint").returncode, 0)
        self.assertEqual((work / "python/tracked.py").read_text(), "v2\n")
        self.assertFalse((work / "new.py").exists())
        self.assertEqual((work / "target/built").read_text(), "kept\n")
        # Nothing comes back into the checkout.
        self.assertFalse((self.repo / "target/built").exists())

    def test_profile_reaches_tests_only_when_the_server_started(self):
        self.assertEqual(self.run_launcher("python-lint").returncode, 0)
        self.assertNotIn("DELTA_SHARING_TEST_PROFILE", self.child_env())
        (self.runtime / "e2e").mkdir()
        (self.runtime / "e2e/profile.share").write_text('{"endpoint": "https://localhost:12345/"}')
        self.assertEqual(self.run_launcher("python-lint").returncode, 0)
        staged = self.home / "e2e-profile.share"
        self.assertEqual(self.child_env()["DELTA_SHARING_TEST_PROFILE"], str(staged))
        self.assertEqual(staged.read_text(), '{"endpoint": "https://localhost:12345/"}')
        self.assertEqual(staged.stat().st_mode & 0o777, 0o600)

    def test_a_run_does_not_start_while_earlier_processes_remain(self):
        write_script(self.root / "bin/pgrep", "#!/bin/sh\nexit 0\n")   # "still running"
        result = self.run_launcher("scala-client-test", "SomeSuite")
        self.assertEqual(result.returncode, 2)
        self.assertIn("still running", result.stderr)
        self.assertFalse((self.root / "args").exists())
        kills = [c for c in (self.root / "sudo.log").read_text().splitlines() if "pkill" in c]
        self.assertEqual(kills, ["-n pkill -KILL -u dsbot-test"] * 10)

    def test_python_runs_report_a_missing_c_compiler(self):
        result = self.run_launcher("python-lint", STUB_DENY="command -v cc")
        self.assertEqual(result.returncode, 3)
        self.assertIn("no C compiler", result.stderr)
        self.assertFalse((self.root / "args").exists())
        # Scala runs don't need one.
        self.assertEqual(self.run_launcher("scala-client-test", "SomeSuite", STUB_DENY="command -v cc").returncode, 0)

    def test_refuses_to_run_tests_without_a_separate_user(self):
        import getpass
        current = re.sub(r"[^a-z0-9_-]", "", getpass.getuser().lower()) or "x"
        write_script(self.root / "bin/id", f"#!/bin/sh\necho {current}\n")
        for env in ({"BOT_TEST_USER": ""}, {"BOT_TEST_USER": current}, {"BOT_TEST_USER": "root"},
                    {"BOT_TEST_USER": "bad name"}, {"STUB_NO_USER": "1"}):
            with self.subTest(env=env):
                result = self.run_launcher("python-test", "delta_sharing/tests/test_protocol.py", **env)
                self.assertEqual(result.returncode, 2)
                self.assertRegex(result.stderr, "refusing to run tests as the job user|separate unprivileged user")
                self.assertFalse((self.root / "args").exists())
                self.assertFalse((self.home / "work").exists())

    def test_git_views_use_fixed_arguments(self):
        write_script(self.root / "bin/git", '#!/bin/bash\nprintf "%s\\n" "$*" > '
                     + shlex.quote(str(self.root / "git-args")) + "\n/usr/bin/env > "
                     + shlex.quote(str(self.root / "env")) + "\n")
        prefix = f"-C {self.repo} --no-pager -c core.fsmonitor=false -c core.hooksPath=/dev/null "
        cases = [(["git-status"], "status --short --branch"),
                 (["git-diff"], "diff --no-ext-diff --no-textconv HEAD"),
                 (["git-diff", "--stat"], "diff --no-ext-diff --no-textconv HEAD --stat"),
                 (["git-diff", "--stat", "python/delta_sharing/reader.py"],
                  "diff --no-ext-diff --no-textconv HEAD --stat -- python/delta_sharing/reader.py"),
                 (["git-log"], "log -n 20 --no-ext-diff --date=short --format=%h %ad %s")]
        for args, expected in cases:
            with self.subTest(args=args):
                result = self.run_launcher(*args, BOT_TEST_USER="")
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual((self.root / "git-args").read_text().strip(), prefix + expected)
                child = self.child_env()
                self.assertEqual(child["GIT_CONFIG_GLOBAL"], "/dev/null")
                self.assertEqual(child["GIT_CONFIG_NOSYSTEM"], "1")
                for name in NOT_FORWARDED:
                    self.assertNotIn(name, child)
        (self.root / "git-args").unlink()
        for args in (["git-status", "--short"], ["git-log", "-p"], ["git-diff", "--output=/tmp/x"],
                     ["git-diff", "-c"], ["git-diff", "../outside"], ["git-diff", "/etc/passwd"],
                     ["git-diff", "a", "b"], ["git-diff", "--stat", "--stat"], ["git", "status"]):
            with self.subTest(rejected=args):
                self.assertEqual(self.run_launcher(*args).returncode, 2)
                self.assertFalse((self.root / "git-args").exists())

    def test_rejects_unrecognized_commands_and_path_escape(self):
        for args in (["shell"], ["python-test", "../../outside.py"], ["python-test", "delta_sharing/tests/test_a.py", "-x"],
                     ["python-lint", "extra"], ["scala-client-test", "Suite;id"], ["scala-client-test", "A", "B"]):
            with self.subTest(args=args):
                self.assertNotEqual(self.run_launcher(*args).returncode, 0)
                self.assertFalse((self.root / "args").exists())
                self.assertFalse((self.root / "sudo.log").exists())


SBT_STUB = r"""#!/bin/bash
# Stand-in test server: "opensharingTestServer/runMain <class> PIDFILE PROFILE".
read -r _ _ pidfile profile <<< "$1"
[ -z "${STUB_SERVER_FAILS:-}" ] || { echo "boom"; exit 1; }
echo $$ > "$pidfile"
echo '{"endpoint": "https://localhost:12345/"}' > "$profile"
printf '%s' "$GOOGLE_SERVICE_ACCOUNT_KEY" > "$GOOGLE_APPLICATION_CREDENTIALS"
echo "java=$JAVA_HOME region=$AWS_REGION options=$JAVA_TOOL_OPTIONS"
echo DELTA_SHARING_TEST_SERVER_READY
sleep 300 &
wait
"""


class E2eSupportTests(unittest.TestCase):
    """bot-e2e.sh with stand-ins for sbt, sudo and getent."""

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.runtime, self.home = self.root / "runtime", self.root / "agent-home"
        self.runtime.mkdir(mode=0o700)
        self.home.mkdir()
        write_script(self.root / "ws/bot-control/build/sbt", SBT_STUB)
        write_script(self.root / "bin/sudo", SUDO_STUB)
        self.agent = "dsbot-123-1"
        self.passwd = self.root / "passwd"
        import getpass
        self.job_home, self.temp = self.root / "job-home", self.root / "runner-temp"
        self.temp.mkdir(mode=0o755)
        self.job_home.mkdir()
        self.passwd.write_text(
            f"{self.agent}:x:1500:1500:delta-sharing bot test user created=1:{self.home}:/bin/bash\n"
            f"{getpass.getuser()}:x:1000:1000::{self.job_home}:/bin/bash\n")
        (self.root / "users").write_text("")
        write_script(self.root / "bin/id", ID_STUB)
        write_script(self.root / "bin/getent", "#!/bin/sh\n"
                     f'if [ -n "$2" ]; then grep "^$2:" {shlex.quote(str(self.passwd))}; '
                     f"else cat {shlex.quote(str(self.passwd))}; fi\n")
        for tool in ("uv", "cargo", "jdk8/bin/java", "jdk17/bin/java"):
            write_script(self.root / "tools" / tool, "#!/bin/sh\nexit 0\n")
        write_script(self.root / "bin/uv", "#!/bin/sh\nexit 0\n")
        write_script(self.root / "bin/rustup", f'#!/bin/sh\necho {shlex.quote(str(self.root / "tools/cargo"))}\n')
        self.env = {"PATH": f"{self.root / 'bin'}:{os.defpath}", "HOME": str(self.root),
                    "BOT_RUNTIME": str(self.runtime), "GITHUB_WORKSPACE": str(self.root / "ws"),
                    "GITHUB_ENV": str(self.root / "github-env"), "E2E_SERVER_START_TIMEOUT": "20",
                    "GITHUB_RUN_ID": "123", "GITHUB_RUN_ATTEMPT": "1", "STUB_USERS": str(self.root / "users"),
                    "RUNNER_TEMP": str(self.temp), "RUNNER_WORKSPACE": str(self.root / "runner/_work/repo"),
                    "JAVA_HOME_8_X64": str(self.root / "tools/jdk8"), "JAVA_HOME_17_X64": str(self.root / "tools/jdk17"),
                    "STUB_LOG": str(self.root / "sudo.log"), "STUB_AGENT_HOME": str(self.home)}
        self.secrets = {"AWS_ACCESS_KEY_ID": "id", "AWS_SECRET_ACCESS_KEY": "secret",
                        "AZURE_TEST_ACCOUNT_KEY": "azure", "GOOGLE_SERVICE_ACCOUNT_KEY": '{"private_key": "k"}'}

    def run_step(self, step, **env):
        return subprocess.run(["bash", str(SCRIPTS / "bot-e2e.sh"), step], env={**self.env, **env},
                              capture_output=True, text=True)

    def test_without_secrets_no_server_starts(self):
        result = self.run_step("start-server")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("integration tests will skip", result.stdout)
        self.assertFalse((self.runtime / "e2e").exists())

    def test_server_files_are_private_and_cleanup_stops_it(self):
        tools = Path(tempfile.mkdtemp(prefix="delta-sharing-bot-tools.", dir="/tmp"))
        self.addCleanup(shutil.rmtree, tools, True)
        result = self.run_step("start-server", **self.secrets)
        private = self.runtime / "e2e"
        pid = int((private / "server.pid").read_text())
        self.addCleanup(lambda: subprocess.run(["pkill", "-KILL", "-g", str(pid)], capture_output=True))
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(private.stat().st_mode & 0o777, 0o700)
        for name in ("server.log", "server.pid", "launcher.pid", "profile.share", "gcp-key.json"):
            self.assertEqual((private / name).stat().st_mode & 0o777, 0o600, name)
        self.assertEqual((private / "gcp-key.json").read_text(), self.secrets["GOOGLE_SERVICE_ACCOUNT_KEY"])
        self.assertIn(f"java={self.root / 'tools/jdk17'} region=us-west-2 options=-Djava.io.tmpdir={private / 'tmp'}\n",
                      (private / "server.log").read_text())
        self.assertEqual((private / "tmp").stat().st_mode & 0o777, 0o700)
        self.assertFalse((self.root / "github-env").exists())
        for secret in self.secrets.values():
            self.assertNotIn(secret, result.stdout + result.stderr)
        self.assertTrue(running(pid))
        result = self.run_step("cleanup", BOT_TOOLS=str(tools))
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertFalse(private.exists())
        self.assertFalse(tools.exists())
        for _ in range(20):
            if not running(pid):
                break
            time.sleep(0.1)
        self.assertFalse(running(pid))
        # Safe to repeat, and never removes a tools path it didn't create.
        self.assertEqual(self.run_step("cleanup", BOT_TOOLS=str(self.root / "ws")).returncode, 0)
        self.assertTrue((self.root / "ws").exists())
        self.assertEqual(self.run_step("cleanup", BOT_RUNTIME="").returncode, 0)

    def test_failed_server_start_fails_the_step(self):
        result = self.run_step("start-server", STUB_SERVER_FAILS="1", **self.secrets)
        self.assertEqual(result.returncode, 1)
        self.assertIn("did not become ready", result.stdout)

    def test_test_user_is_announced_only_after_every_check_passes(self):
        (self.runtime / "e2e").mkdir()
        (self.runtime / "e2e/server.pid").write_text("4242\n")
        (self.root / "runner").mkdir()
        (self.root / "runner/.credentials_rsaparams").write_text("{}")
        closed = lambda d: f'/bin/sh -c test -r "$1" || test -x "$1" sh {d}'
        must_deny = "^(sudo -n true|/bin/sh -c test |test -r |cat /proc/4242/environ|kill -0 4242)"
        result = self.run_step("create-agent", STUB_DENY=must_deny)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual((self.root / "github-env").read_text(), f"BOT_TEST_USER={self.agent}\n")
        self.assertEqual(self.temp.stat().st_mode & 0o777, 0o700)
        calls = (self.root / "sudo.log").read_text().splitlines()
        self.assertRegex(calls[0], "^-n useradd --create-home --user-group --shell /bin/bash --comment "
                         rf"delta-sharing bot test user created=\d{{10}} {self.agent}$")
        self.assertLess(abs(int(re.search(r"created=(\d+)", calls[0]).group(1)) - time.time()), 300)
        # Only useradd ran as root; everything else ran as the test user.
        prefix = f"-n -u {self.agent} -H -- "
        self.assertTrue(all(c.startswith(prefix) for c in calls[1:]))
        self.assertEqual([c.removeprefix(prefix) for c in calls[1:]], [
            f"chmod 700 {self.home}", "sudo -n true", closed(self.temp), closed(self.job_home),
            closed(self.runtime), closed(self.runtime / "e2e"),
            f"test -r {self.root / 'runner/.credentials_rsaparams'}",
            "cat /proc/4242/environ", "kill -0 4242",
            f"{self.root / 'tools/jdk17/bin/java'} -version", f"{self.root / 'tools/jdk8/bin/java'} -version",
            f"{self.root / 'bin/uv'} --version", f"{self.root / 'tools/cargo'} --version",
            "/bin/sh -c PATH=/usr/local/bin:/usr/bin:/bin command -v cc"])
        # Any check that should be denied but succeeds, or a missing toolchain, stops the job.
        rest = "cat /proc|kill -0"
        for deny, message in (
                (f"^(/bin/sh -c test |{rest})", "isolation check failed: sudo"),
                (f"^(sudo -n true|{rest})", "listing or entering the job's temporary directory"),
                (f"^(sudo -n true|.* sh {self.temp}$|{rest})", "listing or entering the job user's home directory"),
                (f"^(sudo -n true|.* sh ({self.temp}|{self.job_home})$|{rest})", "listing or entering the bot runtime"),
                (f"^(sudo -n true|.* sh ({self.temp}|{self.job_home}|{self.runtime}|{self.runtime}/e2e)$|{rest})",
                 "reading the runner's registration key"),
                (must_deny + "|cargo", "cannot run cargo")):
            with self.subTest(deny=deny):
                (self.root / "github-env").unlink(missing_ok=True)
                (self.root / "users").write_text("")
                result = self.run_step("create-agent", STUB_DENY=deny)
                self.assertEqual(result.returncode, 1)
                self.assertIn(message, result.stdout)
                self.assertFalse((self.root / "github-env").exists())

    def test_only_stale_users_of_other_runs_are_removed(self):
        old, fresh = int(time.time()) - 7 * 3600, int(time.time()) - 600
        others = {"dsbot-77-1": f"delta-sharing bot test user created={old}",      # stale: removed
                  "dsbot-88-2": f"delta-sharing bot test user created={fresh}",    # another live job
                  "dsbot-99-1": "no creation record",                               # not created by this script
                  "dsbot-agent": f"created={old}", "postgres": f"created={old}"}   # not this script's names
        self.passwd.write_text(self.passwd.read_text() + "".join(
            f"{name}:x:1600:1600:{comment}:/home/{name}:/bin/bash\n" for name, comment in others.items()))
        (self.root / "users").write_text("".join(f"{name}\n" for name in others))
        tools = [Path(tempfile.mkdtemp(prefix="delta-sharing-bot-tools.", dir="/tmp")) for _ in range(2)]
        for d in tools:
            self.addCleanup(shutil.rmtree, d, True)
        (tools[0] / "cargo").mkdir()
        os.utime(tools[0], (old, old))                                              # stale: removed
        result = self.run_step("create-agent", STUB_DENY="^(sudo -n true|/bin/sh -c test |test -r |cat |kill )")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("Removing stale test user dsbot-77-1", result.stdout)
        removed = [c.split()[-1] for c in (self.root / "sudo.log").read_text().splitlines() if " userdel " in c]
        self.assertEqual(removed, ["dsbot-77-1"])
        self.assertEqual((self.root / "users").read_text().split(),
                         ["dsbot-88-2", "dsbot-99-1", "dsbot-agent", "postgres", self.agent])
        self.assertEqual([d.exists() for d in tools], [False, True])

    def test_cleanup_fails_when_the_test_user_cannot_be_removed(self):
        (self.runtime / "e2e").mkdir()
        (self.root / "users").write_text(f"{self.agent}\n")
        result = self.run_step("cleanup", STUB_USERDEL_FAILS="1")
        self.assertEqual(result.returncode, 1)
        self.assertIn(f"Could not remove the test user {self.agent}", result.stdout)
        self.assertFalse((self.runtime / "e2e").exists())   # the rest of cleanup still ran
        calls = (self.root / "sudo.log").read_text().splitlines()
        # Running a command as the user can start new processes for it, so they are
        # killed again before the account is deleted.
        self.assertEqual(calls[:4], [
            f"-n pkill -KILL -u {self.agent}",
            f"-n -u {self.agent} -H -- find /tmp /var/tmp -xdev -user {self.agent} -delete",
            f"-n pkill -KILL -u {self.agent}",
            f"-n userdel --remove {self.agent}"])
        # Once it can be removed, cleanup succeeds, and again when there is nothing left.
        self.assertEqual(self.run_step("cleanup").returncode, 0)
        self.assertEqual(self.run_step("cleanup").returncode, 0)

    def test_a_leftover_user_of_this_run_blocks_creating_a_new_one(self):
        (self.root / "users").write_text(f"{self.agent}\n")
        result = self.run_step("create-agent", STUB_USERDEL_FAILS="1")
        self.assertEqual(result.returncode, 1)
        self.assertIn("could not be removed", result.stdout)
        self.assertNotIn("useradd", (self.root / "sudo.log").read_text())


if __name__ == "__main__":
    unittest.main()
