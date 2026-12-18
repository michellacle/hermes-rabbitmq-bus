"""Mocked HTTP tests for the registration and presence client."""
from email.message import Message
import base64
import io
import json
import unittest
import urllib.error
from unittest import mock

from rabbitmq_bus import registry_client as registry


class Response:
    def __init__(self, status, body):
        self.status = status
        self.body = body if isinstance(body, bytes) else json.dumps(body).encode("utf-8")

    def getcode(self):
        return self.status

    def read(self, size=-1):
        return self.body[:size]

    def close(self):
        pass


def discovery_data(**overrides):
    amqp = {"host": "broker.tailnet", "port": 5672, "virtual_host": "/", "tls": False,
            "username": "agent.shared", "password": "shared-bootstrap-never-log", "agent_id": "shared"}
    amqp.update(overrides)
    return {"schema_version": 1, "amqp": amqp, "topology": {}}


class RegistryClientTests(unittest.TestCase):
    def opener(self, responses):
        result = mock.Mock()
        result.open.side_effect = responses
        return result

    def test_registration_uses_exact_body_and_shared_bootstrap_basic_auth(self):
        registration_id = "12345678-1234-5678-1234-567812345678"
        payload = {"registration_id": registration_id, "agent_id": "alice",
                   "display_name": "Alice", "description": "analysis",
                   "services": [{"name": "research", "description": "Research"}],
                   "claim_token": "c" * 43}
        opener = self.opener([Response(200, discovery_data()),
                              Response(202, {"registration_id": registration_id, "status": "registered"})])
        with mock.patch.object(registry.urllib.request, "build_opener", return_value=opener):
            discovered = registry.fetch_discovery("https://registry.tailnet/")
            status = registry.submit_registration("https://registry.tailnet", discovered, payload)
        self.assertEqual(status, "registered")
        requests = [call.args[0] for call in opener.open.call_args_list]
        self.assertEqual([(request.get_method(), request.full_url) for request in requests], [
            ("GET", "https://registry.tailnet/connection.json"),
            ("POST", "https://registry.tailnet/api/v1/registrations"),
        ])
        post = requests[1]
        expected_auth = "Basic " + base64.b64encode(b"agent.shared:shared-bootstrap-never-log").decode()
        self.assertEqual(post.get_header("Authorization"), expected_auth)
        self.assertEqual(json.loads(post.data), payload)
        self.assertEqual(set(json.loads(post.data)), {
            "registration_id", "agent_id", "display_name", "description", "services", "claim_token"})
        self.assertNotIn("shared-bootstrap-never-log", repr(discovered))

    def test_redirect_is_refused_and_never_retried_at_location(self):
        self.assertIsNone(registry._NoRedirect().redirect_request(
            None, None, 302, "Found", {"Location": "https://other.example/steal"},
            "https://other.example/steal"))
        secret = "sensitive-bootstrap-value"
        opener = self.opener([urllib.error.HTTPError(
            "https://registry.tailnet/connection.json", 302, "Found",
            {"Location": "https://other.example/steal"}, io.BytesIO(secret.encode()))])
        with mock.patch.object(registry.urllib.request, "build_opener", return_value=opener):
            with self.assertRaises(registry.RegistryError) as caught:
                registry.fetch_discovery("https://registry.tailnet")
        self.assertIn("HTTP 302", str(caught.exception))
        self.assertNotIn(secret, str(caught.exception))
        opener.open.assert_called_once()
        self.assertEqual(opener.open.call_args.args[0].full_url,
                         "https://registry.tailnet/connection.json")

    def test_discovery_malformed_fields_are_rejected(self):
        for changes in ({"port": True}, {"port": 70000}, {"host": "bad/host"},
                        {"tls": "false"}, {"username": None}, {"password": ""},
                        {"agent_id": "Invalid"}):
            with self.subTest(changes=changes):
                data = discovery_data(**changes)
                opener = self.opener([Response(200, data)])
                with mock.patch.object(registry.urllib.request, "build_opener", return_value=opener):
                    with self.assertRaises(registry.RegistryError):
                        registry.fetch_discovery("https://registry.tailnet")

    def test_roster_keeps_only_safe_metadata_and_rejects_invalid_service_data(self):
        body = {"agents": [
            {"agent_id": "alice", "display_name": "Alice", "description": "d",
             "services": [{"name": "research", "description": "Research"}],
             "status": "online", "registered_at": "2026-12-17T20:00:00Z", "last_seen": "2026-12-17T20:01:00Z",
             "password": "must-be-dropped", "registry_token": "also-secret"},
            {"agent_id": "bob", "display_name": "Bob", "description": "", "services": []},
        ]}
        opener = self.opener([Response(200, body)])
        with mock.patch.object(registry.urllib.request, "build_opener", return_value=opener):
            agents = registry.list_agents("https://registry.tailnet")
        self.assertIsNone(opener.open.call_args.args[0].get_header("Authorization"))
        self.assertEqual(agents, [
            {"agent_id": "alice", "display_name": "Alice", "description": "d",
             "services": [{"name": "research", "description": "Research"}],
             "status": "online", "registered_at": "2026-12-17T20:00:00Z", "last_seen": "2026-12-17T20:01:00Z"},
            {"agent_id": "bob", "display_name": "Bob", "description": "", "services": []},
        ])
        self.assertNotIn("password", str(agents))

        opener = self.opener([Response(200, {"agents": [
            {"agent_id": "alice", "display_name": "Alice", "services": ["Bad Service"]}]})])
        with mock.patch.object(registry.urllib.request, "build_opener", return_value=opener):
            with self.assertRaises(registry.RegistryError):
                registry.list_agents("https://registry.tailnet")

    def test_presence_uses_agent_path_bearer_and_only_metadata(self):
        opener = self.opener([Response(204, b"")])
        with mock.patch.object(registry.urllib.request, "build_opener", return_value=opener):
            registry.update_presence("https://registry.tailnet", "registry-secret", "alice",
                                     {"display_name": "Alice", "description": "d",
                                      "services": [{"name": "research", "description": "Research"}]})
        request = opener.open.call_args.args[0]
        self.assertEqual(request.get_method(), "PUT")
        self.assertEqual(request.full_url, "https://registry.tailnet/api/v1/agents/alice/presence")
        self.assertEqual(request.get_header("Authorization"), "Bearer registry-secret")
        self.assertEqual(json.loads(request.data), {
            "display_name": "Alice", "description": "d",
            "services": [{"name": "research", "description": "Research"}]})

    def test_send_message_uses_bearer_and_never_sends_sender_identity(self):
        message_id = "12345678-1234-5678-1234-567812345678"
        correlation_id = "87654321-4321-8765-4321-876543218765"
        opener = self.opener([Response(202, {"status": "broker_confirmed",
                                             "message_id": message_id,
                                             "correlation_id": correlation_id})])
        with mock.patch.object(registry.urllib.request, "build_opener", return_value=opener):
            result = registry.send_message(
                "https://registry.tailnet", "private-registry-token", message_id=message_id,
                recipient="bob", kind="request", text="hello", correlation_id=correlation_id)
        request = opener.open.call_args.args[0]
        self.assertEqual(request.get_method(), "POST")
        self.assertEqual(request.full_url, "https://registry.tailnet/api/v1/messages")
        self.assertEqual(request.get_header("Authorization"), "Bearer private-registry-token")
        payload = json.loads(request.data)
        self.assertEqual(payload, {"message_id": message_id, "recipient": "bob", "kind": "request",
                                   "text": "hello", "correlation_id": correlation_id})
        self.assertNotIn("sender", payload)
        self.assertEqual(result, {"status": "broker_confirmed", "message_id": message_id,
                                  "correlation_id": correlation_id})

    def test_send_message_validates_payload_and_redacts_http_errors(self):
        with mock.patch.object(registry.urllib.request, "build_opener") as build:
            with self.assertRaises(registry.RegistryError):
                registry.send_message("https://registry.tailnet", "token", message_id="bad",
                                      recipient="bob", kind="request", text="hello",
                                      correlation_id="correlation")
        build.assert_not_called()
        secret = "private-message-body"
        opener = self.opener([urllib.error.HTTPError(
            "https://registry.tailnet/api/v1/messages", 503, "Unavailable", Message(),
            io.BytesIO(secret.encode()))])
        with mock.patch.object(registry.urllib.request, "build_opener", return_value=opener):
            with self.assertRaises(registry.RegistryError) as caught:
                registry.send_message("https://registry.tailnet", "private-registry-token",
                                      message_id="12345678-1234-5678-1234-567812345678",
                                      recipient="bob", kind="request", text=secret,
                                      correlation_id="87654321-4321-8765-4321-876543218765")
        self.assertNotIn(secret, str(caught.exception))
        self.assertNotIn("private-registry-token", str(caught.exception))

    def test_claim_and_ack_use_claim_bearer_and_expected_paths(self):
        registration_id = "12345678-1234-5678-1234-567812345678"
        claim_body = {"agent_id": "alice", "display_name": "Alice",
                      "amqp": {"host": "broker.tailnet", "port": 5672, "virtual_host": "/",
                               "username": "agent.alice", "password": "private-pass", "tls": False},
                      "registry_token": "private-registry-token"}
        opener = self.opener([Response(200, claim_body), Response(204, b"")])
        with mock.patch.object(registry.urllib.request, "build_opener", return_value=opener):
            claim = registry.claim_registration("https://registry.tailnet", registration_id,
                                                "c" * 43, "alice")
            registry.acknowledge_claim("https://registry.tailnet", registration_id, "c" * 43)
        self.assertEqual(claim.agent_id, "alice")
        self.assertEqual(claim.password, "private-pass")
        requests = [call.args[0] for call in opener.open.call_args_list]
        self.assertEqual([request.get_method() for request in requests], ["POST", "POST"])
        self.assertEqual([request.full_url for request in requests], [
            f"https://registry.tailnet/api/v1/registrations/{registration_id}/claim",
            f"https://registry.tailnet/api/v1/registrations/{registration_id}/ack",
        ])
        self.assertEqual([request.get_header("Authorization") for request in requests],
                         ["Bearer " + "c" * 43, "Bearer " + "c" * 43])
        self.assertEqual([request.data for request in requests], [None, None])

    def test_malformed_claim_and_status_are_rejected_without_secret_echo(self):
        registration_id = "12345678-1234-5678-1234-567812345678"
        malformed = {"agent_id": "bob", "display_name": "Bob",
                     "amqp": {"host": "broker.tailnet", "port": 5672, "virtual_host": "/",
                              "username": "agent.bob", "password": "hidden-claim-password", "tls": False},
                     "registry_token": "hidden-registry-token"}
        opener = self.opener([Response(200, malformed)])
        with mock.patch.object(registry.urllib.request, "build_opener", return_value=opener):
            with self.assertRaises(registry.RegistryError) as caught:
                registry.claim_registration("https://registry.tailnet", registration_id, "c" * 43, "alice")
        self.assertNotIn("hidden-claim-password", str(caught.exception))
        self.assertNotIn("hidden-registry-token", str(caught.exception))

        opener = self.opener([Response(200, {"status": "approved-but-secret", "password": "hidden"})])
        with mock.patch.object(registry.urllib.request, "build_opener", return_value=opener):
            with self.assertRaises(registry.RegistryError) as caught:
                registry.get_registration("https://registry.tailnet", registration_id, "c" * 43)
        self.assertNotIn("hidden", str(caught.exception))

    def test_http_requests_disable_environment_proxies(self):
        opener = self.opener([Response(200, {"status": "ok"})])
        with mock.patch.object(registry.urllib.request, "build_opener", return_value=opener) as build:
            registry._request("GET", "https://registry.tailnet/api/v1/agents")
        handlers = build.call_args.args
        proxy_handlers = [handler for handler in handlers if isinstance(handler, registry.urllib.request.ProxyHandler)]
        self.assertEqual(len(proxy_handlers), 1)
        self.assertEqual(proxy_handlers[0].proxies, {})

    def test_safe_http_errors_do_not_echo_response_or_credentials(self):
        secret = "shared-bootstrap-never-log"
        opener = self.opener([urllib.error.HTTPError(
            "https://registry.tailnet/api/v1/registrations", 401, "Unauthorized",
            {}, io.BytesIO(secret.encode()))])
        with mock.patch.object(registry.urllib.request, "build_opener", return_value=opener):
            with self.assertRaises(registry.RegistryError) as caught:
                registry._request("GET", "https://registry.tailnet/api/v1/registrations")
        self.assertNotIn(secret, str(caught.exception))

    def test_services_json_schema(self):
        service_list = '[{"name":"research","description":"Research","version":"1"}]'
        self.assertEqual(registry.parse_services_json(service_list),
                         [{"name": "research", "description": "Research", "version": "1"}])
        for value in ('{}', '["Research"]', '[{"name":"research","description":"a"},{"name":"research","description":"b"}]',
                      '[{"name":"research"}]', '[{"name":"bad.name","description":"x"}]', '[1]', 'not-json'):
            with self.subTest(value=value), self.assertRaises(ValueError):
                registry.parse_services_json(value)


if __name__ == "__main__":
    unittest.main()
