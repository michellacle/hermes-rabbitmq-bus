"""Agent-facing discovery tool exposes roster metadata, not credentials."""
import json
import types
import unittest
from unittest import mock

from rabbitmq_bus import tools


class DiscoveryToolTests(unittest.TestCase):
    def test_returns_live_roster_and_advertised_services(self):
        roster = [{
            "agent_id": "compute",
            "display_name": "Compute Department",
            "description": "Runs compute jobs",
            "services": [{"name": "gpu_jobs", "description": "Runs GPU jobs"}],
            "status": "online",
            "registered_at": "2026-12-17T20:00:00Z",
            "last_seen": "2026-12-17T20:01:00Z",
        }]
        config = types.SimpleNamespace(registry_url="https://registry.tailnet",
                                       url="amqps://agent.worker@broker/hermes",
                                       agent="worker", allowed={"compute"})
        with mock.patch.object(tools.Config, "load", return_value=config), \
             mock.patch.object(tools, "list_agents", return_value=roster):
            result = json.loads(tools.rabbitmq_discover_agents({}))
        self.assertTrue(result["success"])
        self.assertEqual(result["agents"], roster)
        self.assertNotIn("password", json.dumps(result))
        self.assertNotIn("registry_token", json.dumps(result))

    def test_manual_mode_reports_registry_not_configured(self):
        config = types.SimpleNamespace(registry_url=None,
                                       url="amqps://agent.worker@broker/hermes",
                                       agent="worker", allowed={"compute"})
        with mock.patch.object(tools.Config, "load", return_value=config), \
             mock.patch.object(tools, "list_agents") as list_agents:
            result = json.loads(tools.rabbitmq_discover_agents({}))
        self.assertEqual(result, {"success": False, "error": "Agent registry is not configured"})
        list_agents.assert_not_called()

    def test_registry_failure_does_not_echo_private_values(self):
        config = types.SimpleNamespace(registry_url="https://registry.tailnet",
                                       url="amqps://agent.worker@broker/hermes",
                                       agent="worker", allowed={"compute"})
        with mock.patch.object(tools.Config, "load", return_value=config), \
             mock.patch.object(tools, "list_agents", side_effect=RuntimeError("private-password")):
            result = json.loads(tools.rabbitmq_discover_agents({}))
        self.assertEqual(result, {"success": False, "error": "Agent discovery failed (RuntimeError)"})
        self.assertNotIn("private-password", str(result))


if __name__ == "__main__":
    unittest.main()
