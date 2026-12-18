"""Cross-component registration smoke test over real loopback HTTP.

RabbitMQ's Management API is faked so this test safely exercises the actual
server, discovery, client enrollment, claim, directory, and presence contracts.
"""
import io
import os
from pathlib import Path
import secrets
import sys
import tempfile
import threading
import unittest
from http.server import ThreadingHTTPServer
import uuid

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "server"))
sys.path.insert(0, str(ROOT / "participant"))
sys.path.insert(0, str(Path(__file__).resolve().parent))

import registry
import shared_server
from rabbitmq_bus import registration, registry_client
from test_registry import FakeManagement


class RegistryParticipantIntegrationTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        os.chmod(self.tmp.name, 0o700)
        self.bootstrap_user = "agent.shared"
        self.bootstrap_password = secrets.token_urlsafe(32)
        self.management = FakeManagement()
        self.api = registry.RegistryAPI(
            self.bootstrap_user, self.bootstrap_password, "broker.local", 5672,
            management_api=self.management,
            state_file=str(Path(self.tmp.name) / "registry.json"),
        )
        self.server = ThreadingHTTPServer(
            ("127.0.0.1", 0),
            shared_server.handler_for(
                "broker.local", 5672, self.bootstrap_user,
                self.bootstrap_password, "shared", self.api,
            ),
        )
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.endpoint = f"http://127.0.0.1:{self.server.server_port}"

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=3)
        self.tmp.cleanup()

    def test_agent_registers_claims_and_appears_in_service_directory(self):
        discovery = registry_client.fetch_discovery(self.endpoint)
        self.assertEqual(discovery.agent_id, "shared")

        registration_id = str(uuid.uuid4())
        claim_token = secrets.token_urlsafe(32)
        payload = {
            "registration_id": registration_id,
            "agent_id": "worker-a",
            "display_name": "Worker A",
            "description": "Runs browser research",
            "services": [{
                "name": "browser_search",
                "description": "Searches public sources",
                "version": "1",
            }],
            "claim_token": claim_token,
        }
        self.assertEqual(
            registry_client.submit_registration(self.endpoint, discovery, payload),
            "registered",
        )
        self.assertEqual(
            registry_client.get_registration(self.endpoint, registration_id, claim_token),
            "registered",
        )

        claim = registry_client.claim_registration(
            self.endpoint, registration_id, claim_token, "worker-a"
        )
        self.assertEqual(claim.username, "agent.worker-a")
        self.assertNotEqual(claim.password, self.bootstrap_password)
        self.assertEqual(claim.virtual_host, "hermes")

        roster = registry_client.list_agents(self.endpoint)
        self.assertEqual(len(roster), 1)
        self.assertEqual(roster[0]["agent_id"], "worker-a")
        self.assertEqual(roster[0]["services"][0]["name"], "browser_search")
        self.assertNotIn("password", roster[0])

        registry_client.acknowledge_claim(self.endpoint, registration_id, claim_token)
        registry_client.update_presence(
            self.endpoint,
            claim.registry_token,
            "worker-a",
            {
                "display_name": "Worker A",
                "description": "Runs browser research",
                "services": payload["services"],
            },
        )
        updated = registry_client.list_agents(self.endpoint)
        self.assertEqual(updated[0]["status"], "online")
        self.assertEqual(updated[0]["services"], payload["services"])

        self.assertIn("users/agent.worker-a", self.management.objects)
        self.assertIn("queues/hermes/inbox.worker-a", self.management.objects)
        self.assertIn("permissions/hermes/agent.worker-a", self.management.objects)

    def test_registration_command_claims_automatically_without_wait_or_operator(self):
        state_file = Path(self.tmp.name) / "worker-b-registration.json"
        credential_file = Path(self.tmp.name) / "worker-b.env"
        output = io.StringIO()
        status = registration.register(
            self.endpoint,
            "worker-b",
            "Worker B",
            "Runs GPU tasks",
            '[{"name":"gpu_jobs","description":"Runs GPU jobs"}]',
            state_file,
            credential_file,
            wait_seconds=0,
            out=output,
        )
        self.assertEqual(status, "claimed")
        self.assertIn("status=claimed", output.getvalue())
        self.assertFalse(state_file.exists())
        self.assertEqual(credential_file.stat().st_mode & 0o777, 0o600)
        environment = credential_file.read_text(encoding="utf-8")
        self.assertIn("RABBITMQ_AGENT_ID=worker-b", environment)
        self.assertIn("RABBITMQ_REGISTRY_URL=", environment)
        self.assertIn("RABBITMQ_REGISTRY_TOKEN=", environment)
        self.assertIn("RABBITMQ_SERVICES_JSON=", environment)
        self.assertIn("users/agent.worker-b", self.management.objects)
        self.assertIn("queues/hermes/inbox.worker-b", self.management.objects)
        self.assertIn("permissions/hermes/agent.worker-b", self.management.objects)

    def test_run_command_recovers_an_interrupted_local_provisioning_attempt(self):
        self.management.fail_user_creation = True
        state_file = Path(self.tmp.name) / "worker-d-registration.json"
        credential_file = Path(self.tmp.name) / "worker-d.env"
        with self.assertRaises(registry_client.RegistryError):
            registration.register(
                self.endpoint, "worker-d", "Worker D", "Recovers bootstrap", "[]",
                state_file, credential_file, out=io.StringIO(),
            )
        self.assertTrue(state_file.exists())
        self.assertFalse(credential_file.exists())

        self.management.fail_user_creation = False
        result = registration.run_agent(
            self.endpoint, "worker-d", "Worker D", "Recovers bootstrap", "[]",
            state_file, credential_file, command=["hermes", "gateway"],
            out=io.StringIO(), runner=lambda command, *, env, check: type(
                "Completed", (), {"returncode": 0})(),
        )
        self.assertEqual(result, 0)
        self.assertFalse(state_file.exists())
        self.assertTrue(credential_file.exists())
        self.assertIn("users/agent.worker-d", self.management.objects)

    def test_run_command_auto_registers_then_reuses_unique_credentials(self):
        for peer in ("worker-a", "worker-b"):
            registration.register(
                self.endpoint, peer, peer.title(), "Test peer", "[]",
                Path(self.tmp.name) / f"{peer}.registration.json",
                Path(self.tmp.name) / f"{peer}.env",
                out=io.StringIO(),
            )
        state_file = Path(self.tmp.name) / "worker-c-registration.json"
        credential_file = Path(self.tmp.name) / "worker-c.env"
        calls = []

        def runner(command, *, env, check):
            calls.append((command, env, check))
            return type("Completed", (), {"returncode": 23})()

        first_status = registration.run_agent(
            self.endpoint, "worker-c", "Worker C", "Runs agent tasks", "[]",
            state_file, credential_file, command=["hermes", "gateway"],
            out=io.StringIO(), runner=runner,
        )
        self.assertEqual(first_status, 23)
        self.assertEqual(calls[0][0], ["hermes", "gateway"])
        self.assertEqual(calls[0][1]["RABBITMQ_AGENT_ID"], "worker-c")
        self.assertIn("agent.worker-c:", calls[0][1]["RABBITMQ_URL"])
        self.assertEqual(calls[0][1]["RABBITMQ_REGISTRY_URL"], self.endpoint)
        self.assertTrue(credential_file.exists())
        self.assertEqual(credential_file.stat().st_mode & 0o777, 0o600)

        management_calls = len(self.management.calls)
        second_status = registration.run_agent(
            self.endpoint, "worker-c", "Worker C", "Runs agent tasks", "[]",
            state_file, credential_file, command=["hermes", "gateway"],
            out=io.StringIO(), runner=runner,
        )
        self.assertEqual(second_status, 23)
        self.assertEqual(len(self.management.calls), management_calls)
        self.assertEqual(len(calls), 2)
        self.assertIn("worker-a", calls[1][1]["RABBITMQ_ALLOWED_AGENTS"])
        self.assertIn("worker-b", calls[1][1]["RABBITMQ_ALLOWED_AGENTS"])


if __name__ == "__main__":
    unittest.main()
