"""Mocked registration lifecycle tests; no external network is contacted."""
import io
import json
import os
import shlex
import stat
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from rabbitmq_bus import config, registration, registry_client


BOOTSTRAP = registry_client.Discovery("registry.tailnet", 8765, "/", False,
                                      "agent.shared", "bootstrap-password-not-for-output", "shared")
CLAIM = registry_client.Claim("alice", "Alice", "amqp.tailnet", 5672, "/",
                              "agent.alice", "p:a/ss word%", False, "registry-token-private")
ENDPOINT = "http://registry.tailnet:8765"


def private_mode(path):
    return stat.S_IMODE(Path(path).stat().st_mode)


def parse_shell_environment(text):
    values = {}
    for line in text.splitlines():
        if not line.startswith("export "):
            continue
        key, encoded = line[len("export "):].split("=", 1)
        values[key] = shlex.split(encoded)[0]
    return values


class RegistrationFlowTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.state_path = self.root / "registration.json"
        self.credential_path = self.root / "participant.env"

    def begin_pending(self, services='[{"name":"research","description":"Research"},{"name":"browser_search","description":"Search"}]'):
        def post(base, discovery, body):
            self.assertEqual(base, ENDPOINT)
            self.assertIs(discovery, BOOTSTRAP)
            self.assertTrue(self.state_path.exists(), "private state must be durable before POST")
            self.assertEqual(private_mode(self.state_path), 0o600)
            self.assertEqual(set(body), {"registration_id", "agent_id", "display_name",
                                         "description", "services", "claim_token"})
            self.assertEqual(body["agent_id"], "alice")
            self.assertEqual(body["services"], [
                {"name": "research", "description": "Research"},
                {"name": "browser_search", "description": "Search"},
            ])
            self.assertEqual(len(body["claim_token"]), 43)
            return "pending"

        output = io.StringIO()
        with mock.patch.object(registration, "fetch_discovery", return_value=BOOTSTRAP), \
             mock.patch.object(registration, "submit_registration", side_effect=post) as submit:
            status = registration.register(
                ENDPOINT, "alice", "Alice", "Runs analysis", services,
                self.state_path, self.credential_path, 0, out=output)
        self.assertEqual(status, "pending")
        self.assertEqual(submit.call_count, 1)
        saved = json.loads(self.state_path.read_text())
        self.assertEqual(saved["agent_id"], "alice")
        self.assertNotIn("bootstrap-password-not-for-output", self.state_path.read_text())
        self.assertNotIn("claim_token", output.getvalue())
        self.assertNotIn("bootstrap-password-not-for-output", output.getvalue())
        return saved, output.getvalue()

    def test_register_saves_private_state_and_reports_only_identity_status(self):
        saved, output = self.begin_pending()
        self.assertEqual(saved["services"], [
            {"name": "research", "description": "Research"},
            {"name": "browser_search", "description": "Search"},
        ])
        self.assertIn("agent_id=alice", output)
        self.assertIn(f"registration_id={saved['registration_id']}", output)
        self.assertIn("status=pending", output)
        self.assertEqual(private_mode(self.state_path), 0o600)
        self.assertFalse(self.credential_path.exists())

    def test_resume_claims_saves_encoded_env_excludes_self_and_acks_last(self):
        saved, _ = self.begin_pending()
        roster = [
            {"agent_id": "alice", "display_name": "Alice", "description": "Runs analysis",
             "services": [{"name": "research", "description": "Research"}]},
            {"agent_id": "bob", "display_name": "Bob", "description": "",
             "services": [{"name": "browser_search", "description": "Search"}]},
            {"agent_id": "carol", "display_name": "Carol", "description": "", "services": []},
        ]
        def ack(*args):
            self.assertTrue(self.credential_path.exists())
            self.assertEqual(private_mode(self.credential_path), 0o600)
            return None
        output = io.StringIO()
        with mock.patch.object(registration, "fetch_discovery", return_value=BOOTSTRAP), \
             mock.patch.object(registration, "get_registration", return_value="registered"), \
             mock.patch.object(registration, "claim_registration", return_value=CLAIM) as claim, \
             mock.patch.object(registration, "list_agents", return_value=roster), \
             mock.patch.object(registration, "acknowledge_claim", side_effect=ack) as ack_call:
            status = registration.resume(self.state_path, self.credential_path, 0, out=output)
        self.assertEqual(status, "claimed")
        claim.assert_called_once_with(ENDPOINT, saved["registration_id"], saved["claim_token"], "alice")
        ack_call.assert_called_once_with(ENDPOINT, saved["registration_id"], saved["claim_token"])
        self.assertFalse(self.state_path.exists())
        self.assertIn("status=claimed", output.getvalue())

        env = parse_shell_environment(self.credential_path.read_text())
        self.assertEqual(env["RABBITMQ_AGENT_ID"], "alice")
        self.assertEqual(env["RABBITMQ_ALLOW_INSECURE"], "1")
        self.assertEqual(env["RABBITMQ_ALLOWED_AGENTS"], "bob,carol")
        self.assertNotIn("alice", env["RABBITMQ_ALLOWED_AGENTS"].split(","))
        self.assertEqual(env["RABBITMQ_REGISTRY_URL"], ENDPOINT)
        self.assertEqual(env["RABBITMQ_REGISTRY_TOKEN"], CLAIM.registry_token)
        self.assertEqual(env["RABBITMQ_DISPLAY_NAME"], "Alice")
        self.assertEqual(env["RABBITMQ_DESCRIPTION"], "Runs analysis")
        self.assertEqual(json.loads(env["RABBITMQ_SERVICES_JSON"]), saved["services"])
        self.assertEqual(env["RABBITMQ_URL"],
                         "amqp://agent.alice:p%3Aa%2Fss%20word%25@amqp.tailnet:5672/%2F")
        self.assertNotIn(CLAIM.password, self.credential_path.read_text())
        self.assertNotIn(CLAIM.registry_token, output.getvalue())

    def test_ack_failure_keeps_state_and_retry_does_not_overwrite_saved_env(self):
        saved, _ = self.begin_pending()
        roster = [{"agent_id": "alice", "display_name": "Alice", "description": "Runs analysis",
                   "services": [{"name": "research", "description": "Research"}]}]
        def resume_once(ack_side_effect):
            with mock.patch.object(registration, "fetch_discovery", return_value=BOOTSTRAP), \
                 mock.patch.object(registration, "get_registration", return_value="registered"), \
                 mock.patch.object(registration, "claim_registration", return_value=CLAIM), \
                 mock.patch.object(registration, "list_agents", return_value=roster), \
                 mock.patch.object(registration, "acknowledge_claim", side_effect=ack_side_effect) as ack:
                return registration.resume(self.state_path, self.credential_path, 0, out=io.StringIO()), ack

        with self.assertRaises(registration.RegistrationError) as caught:
            resume_once(registry_client.RegistryError("registry-token-private"))
        self.assertIn("Retry with resume", str(caught.exception))
        self.assertNotIn(CLAIM.password, str(caught.exception))
        self.assertNotIn(CLAIM.registry_token, str(caught.exception))
        self.assertTrue(self.state_path.exists())
        self.assertTrue(self.credential_path.exists())
        inode = self.credential_path.stat().st_ino

        status, ack = resume_once(None)
        self.assertEqual(status, "claimed")
        ack.assert_called_once()
        self.assertEqual(self.credential_path.stat().st_ino, inode)
        self.assertFalse(self.state_path.exists())

    def test_claim_failure_preserves_state_for_retry_without_writing_credentials(self):
        saved, _ = self.begin_pending()
        with mock.patch.object(registration, "fetch_discovery", return_value=BOOTSTRAP), \
             mock.patch.object(registration, "get_registration", return_value="registered"), \
             mock.patch.object(registration, "claim_registration",
                               side_effect=registry_client.RegistryError("HTTP 503")):
            with self.assertRaises(registry_client.RegistryError) as caught:
                registration.resume(self.state_path, self.credential_path, 0, out=io.StringIO())
        self.assertNotIn(saved["claim_token"], str(caught.exception))
        self.assertTrue(self.state_path.exists())
        self.assertFalse(self.credential_path.exists())

    def test_registration_post_failure_leaves_private_state_to_resume(self):
        with mock.patch.object(registration, "fetch_discovery", return_value=BOOTSTRAP), \
             mock.patch.object(registration, "submit_registration",
                               side_effect=registry_client.RegistryError("HTTP 503")):
            with self.assertRaises(registry_client.RegistryError):
                registration.register(ENDPOINT, "alice", "Alice", state_file=self.state_path,
                                      credential_file=self.credential_path, out=io.StringIO())
        self.assertTrue(self.state_path.exists())
        self.assertEqual(private_mode(self.state_path), 0o600)
        self.assertFalse(self.credential_path.exists())

    def test_run_cli_forwards_command_after_separator(self):
        with mock.patch.object(registration, "run_agent", return_value=17) as run_agent:
            result = registration.main([
                "run", "--endpoint", ENDPOINT, "--agent-id", "alice",
                "--display-name", "Alice", "--services-json", "[]",
                "--", "hermes", "gateway",
            ])
        self.assertEqual(result, 17)
        self.assertEqual(run_agent.call_args.args[-1], ["hermes", "gateway"])

    def test_wait_polls_automatically_only_when_requested(self):
        state_file = self.root / "wait-state.json"
        cred_file = self.root / "wait.env"
        poll_results = ["pending", "registered"]
        def get_status(*args):
            return poll_results.pop(0)
        services = '[{"name":"research","description":"Research"}]'
        with mock.patch.object(registration, "fetch_discovery", return_value=BOOTSTRAP), \
             mock.patch.object(registration, "submit_registration", return_value="pending"), \
             mock.patch.object(registration, "get_registration", side_effect=get_status) as get_status_mock, \
             mock.patch.object(registration.time, "sleep", return_value=None), \
             mock.patch.object(registration.time, "monotonic", side_effect=[10, 11, 11]), \
             mock.patch.object(registration, "claim_registration", return_value=CLAIM), \
             mock.patch.object(registration, "list_agents", return_value=[]), \
             mock.patch.object(registration, "acknowledge_claim"):
            status = registration.register(ENDPOINT, "alice", "Alice", services_json=services, state_file=state_file,
                                           credential_file=cred_file, wait_seconds=5, out=io.StringIO())
        self.assertEqual(status, "claimed")
        self.assertEqual(get_status_mock.call_count, 2)

    def test_registered_agent_id_is_new_self_identity_not_shared_bootstrap_id(self):
        payloads = []
        with mock.patch.object(registration, "fetch_discovery", return_value=BOOTSTRAP), \
             mock.patch.object(registration, "submit_registration", side_effect=lambda _b, _d, p: payloads.append(p)):
            registration.register(ENDPOINT, "new-agent", "New Agent", state_file=self.state_path,
                                  credential_file=self.credential_path, out=io.StringIO())
        self.assertEqual(payloads[0]["agent_id"], "new-agent")
        self.assertNotEqual(payloads[0]["agent_id"], BOOTSTRAP.agent_id)

    def test_invalid_services_never_make_a_request(self):
        with mock.patch.object(registration, "fetch_discovery") as fetch:
            with self.assertRaises(registration.RegistrationError):
                registration.register(ENDPOINT, "alice", "Alice", services_json='["Not Valid"]',
                                      state_file=self.state_path, credential_file=self.credential_path)
        fetch.assert_not_called()
        self.assertFalse(self.state_path.exists())


class PrivateFileTests(unittest.TestCase):
    def test_private_exclusive_write_and_no_overwrite(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "secret.env"
            registration.write_private_exclusive(path, "secret")
            self.assertEqual(private_mode(path), 0o600)
            with self.assertRaises(registration.RegistrationError):
                registration.write_private_exclusive(path, "replacement")
            self.assertEqual(path.read_text(), "secret")

    def test_default_directory_is_private_and_paths_live_under_home(self):
        with tempfile.TemporaryDirectory() as directory, mock.patch.object(Path, "home", return_value=Path(directory)):
            state, credential = registration._default_paths("alice")
            private_dir = Path(directory) / ".hermes" / "rabbitmq-bus"
            self.assertEqual(private_mode(private_dir), 0o700)
            self.assertEqual(state.parent, private_dir)
            self.assertEqual(credential.parent, private_dir)

    def test_read_rejects_permissive_or_symlink_private_files(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "state"
            path.write_text("secret")
            os.chmod(path, 0o644)
            with self.assertRaises(registration.RegistrationError):
                registration._read_private(path)
            os.chmod(path, 0o600)
            link = Path(directory) / "link"
            link.symlink_to(path)
            with self.assertRaises(registration.RegistrationError):
                registration._read_private(link)

    def test_secret_writes_refuse_git_repositories(self):
        with tempfile.TemporaryDirectory() as directory:
            repo = Path(directory) / "repo"
            repo.mkdir()
            (repo / ".git").mkdir()
            with self.assertRaises(registration.RegistrationError):
                registration.write_private_exclusive(repo / "secret", "secret")
            self.assertFalse((repo / "secret").exists())


class PluginConfigTests(unittest.TestCase):
    def load(self, overrides=None):
        values = {"RABBITMQ_URL": "amqps://agent.alice:password@broker/hermes",
                  "RABBITMQ_AGENT_ID": "alice", "RABBITMQ_ALLOWED_AGENTS": "bob",
                  "RABBITMQ_ALLOW_INSECURE": "", "RABBITMQ_REGISTRY_URL": "",
                  "RABBITMQ_REGISTRY_TOKEN": "", "RABBITMQ_DISPLAY_NAME": "",
                  "RABBITMQ_DESCRIPTION": "", "RABBITMQ_SERVICES_JSON": ""}
        values.update(overrides or {})
        with mock.patch.object(config, "secret", side_effect=lambda key: values[key]):
            with mock.patch.object(config, "list_agents", return_value=[
                    {"agent_id": "alice"}, {"agent_id": "bob"}, {"agent_id": "carol"}]):
                return config.Config.load()

    def test_manual_mode_remains_available(self):
        cfg = self.load()
        self.assertEqual(cfg.agent, "alice")
        self.assertEqual(cfg.allowed, frozenset({"bob"}))
        self.assertIsNone(cfg.registry_url)
        self.assertIsNone(cfg.registry_token)

    def test_registry_settings_require_endpoint_and_token_and_validate_services(self):
        cfg = self.load({"RABBITMQ_ALLOWED_AGENTS": "stale-peer", "RABBITMQ_REGISTRY_URL": ENDPOINT,
                         "RABBITMQ_REGISTRY_TOKEN": "registry-token-private",
                         "RABBITMQ_DISPLAY_NAME": "Alice", "RABBITMQ_DESCRIPTION": "analysis",
                         "RABBITMQ_SERVICES_JSON": '[{"name":"research","description":"Research"}]'})
        self.assertEqual(cfg.agent, "alice")
        self.assertEqual(cfg.allowed, frozenset({"bob", "carol"}))
        self.assertEqual(cfg.services, ({"name": "research", "description": "Research"},))
        self.assertEqual(cfg.registry_url, ENDPOINT)
        self.assertNotIn("registry-token-private", repr(cfg))
        with self.assertRaises(ValueError):
            self.load({"RABBITMQ_REGISTRY_URL": ENDPOINT})
        with self.assertRaises(ValueError):
            self.load({"RABBITMQ_REGISTRY_URL": ENDPOINT,
                       "RABBITMQ_REGISTRY_TOKEN": "registry-token-private",
                       "RABBITMQ_SERVICES_JSON": '[{"name":"Bad Service","description":"bad"}]'})


if __name__ == "__main__":
    unittest.main()
