from email.message import Message
import http.client
import json
import os
from pathlib import Path
import stat
import sys
import tempfile
import threading
import unittest
from http.server import ThreadingHTTPServer
from unittest.mock import patch
from urllib.parse import unquote

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import bus
import discovery
import shared_server


class FakeManagement:
    def __init__(self):
        self.objects = {}
        self.bindings = {}
        self.calls = []

    def request(self, method, path, data=None, missing_ok=False):
        self.calls.append((method, path, data))
        if path.startswith('bindings/'):
            if method == 'GET':
                return self.bindings.get(path, [])
            if method == 'POST':
                assert data is not None
                self.bindings.setdefault(path, []).append(dict(data))
                return None
        if method == 'GET':
            if path not in self.objects and not missing_ok:
                raise AssertionError('unexpected GET: ' + path)
            return self.objects.get(path)
        if method == 'PUT':
            assert data is not None
            self.objects[path] = dict(data)
            return None
        raise AssertionError((method, path))


class ProvisioningTests(unittest.TestCase):
    def setUp(self):
        self.api = FakeManagement()

    def test_setup_is_repeatable_and_audit_is_bound_to_lifecycle(self):
        bus.setup(self.api)
        self.api.calls.clear()
        bus.setup(self.api)
        self.assertTrue(all(method == 'GET' for method, _, _ in self.api.calls))
        self.assertEqual(self.api.bindings['bindings/hermes/e/agents.lifecycle/q/audit.log'],
                         [{'routing_key': '#', 'arguments': {}}])
        self.assertNotIn('bindings/hermes/e/agents.messages/q/audit.log', self.api.bindings)
        self.assertEqual(self.api.objects['exchanges/hermes/agents.messages']['type'], 'direct')
        self.assertEqual(self.api.objects['exchanges/hermes/agents.lifecycle']['type'], 'topic')
        self.assertTrue(self.api.objects['queues/hermes/audit.log']['durable'])

    def test_existing_incompatible_resources_are_not_overwritten(self):
        bus.setup(self.api)
        self.api.objects['queues/hermes/audit.log']['durable'] = False
        self.api.calls.clear()
        with self.assertRaises(bus.BrokerError):
            bus.setup(self.api)
        self.assertFalse(any(method in ('PUT', 'POST') for method, _, _ in self.api.calls))

    def test_existing_topic_exchange_is_not_replaced(self):
        bus.setup(self.api)
        self.api.objects['exchanges/hermes/agents.messages']['type'] = 'topic'
        self.api.calls.clear()
        with self.assertRaises(bus.BrokerError):
            bus.setup(self.api)
        self.assertEqual(self.api.objects['exchanges/hermes/agents.messages']['type'], 'topic')
        self.assertFalse(any(method in ('PUT', 'POST') for method, _, _ in self.api.calls))

    def test_multiple_agents_have_distinct_direct_audit_bindings(self):
        bus.setup(self.api)
        bus.enroll(self.api, 'alice', 'a')
        bus.enroll(self.api, 'bob', 'b')
        path = 'bindings/hermes/e/agents.messages/q/audit.log'
        self.assertEqual(self.api.bindings[path], [
            {'routing_key': 'agent.alice', 'arguments': {}},
            {'routing_key': 'agent.bob', 'arguments': {}}])
        for name in ('alice', 'bob'):
            self.assertEqual(self.api.bindings[f'bindings/hermes/e/agents.messages/q/inbox.{name}'],
                             [{'routing_key': f'agent.{name}', 'arguments': {}}])
        self.api.calls.clear()
        bus.ensure_binding(self.api, bus.MESSAGES, bus.AUDIT, 'agent.alice')
        self.assertTrue(all(method == 'GET' for method, _, _ in self.api.calls))

    def test_failed_audit_binding_does_not_create_inbox_binding_or_user(self):
        bus.setup(self.api)
        original = self.api.request
        def fail_audit(method, path, data=None, missing_ok=False):
            if method == 'POST' and path == 'bindings/hermes/e/agents.messages/q/audit.log':
                raise bus.BrokerError('binding failed')
            return original(method, path, data, missing_ok)
        with patch.object(self.api, 'request', side_effect=fail_audit):
            with self.assertRaises(bus.BrokerError):
                bus.enroll(self.api, 'alice', 'private')
        self.assertNotIn('bindings/hermes/e/agents.messages/q/inbox.alice', self.api.bindings)
        self.assertNotIn('users/agent.alice', self.api.objects)

    def test_agent_topology_permissions_and_repeat_refusal(self):
        bus.setup(self.api)
        self.assertEqual(bus.enroll(self.api, 'alice', 'private'), ('agent.alice', 'inbox.alice'))
        self.assertEqual(self.api.bindings['bindings/hermes/e/agents.messages/q/inbox.alice'],
                         [{'routing_key': 'agent.alice', 'arguments': {}}])
        self.assertEqual(self.api.bindings['bindings/hermes/e/agents.messages/q/audit.log'],
                         [{'routing_key': 'agent.alice', 'arguments': {}}])
        perms = self.api.objects['permissions/hermes/agent.alice']
        import re
        self.assertTrue(re.fullmatch(perms['read'], 'inbox.alice'))
        self.assertFalse(re.fullmatch(perms['read'], 'inbox.bob'))
        self.assertFalse(re.fullmatch(perms['read'], 'audit.log'))
        self.assertTrue(re.fullmatch(perms['write'], 'agents.messages'))
        self.assertFalse(re.fullmatch(perms['write'], 'agents.lifecycle'))
        self.assertFalse(re.fullmatch(perms['write'], 'agentsXmessages'))
        self.assertFalse(re.fullmatch(perms['configure'], 'inbox.alice'))
        before = dict(self.api.objects)
        self.api.calls.clear()
        with self.assertRaises(bus.BrokerError):
            bus.enroll(self.api, 'alice', 'different')
        self.assertEqual(before, self.api.objects)
        self.assertTrue(all(method == 'GET' for method, _, _ in self.api.calls))

    def test_registry_agents_are_read_only_publishers_and_gateway_is_exchange_limited(self):
        bus.setup(self.api)
        bus.enroll(self.api, 'alice', 'private', allow_direct_publish=False)
        self.assertEqual(self.api.objects['permissions/hermes/agent.alice'], {
            'configure': '^$', 'write': '^$', 'read': r'^inbox\.alice$'})

        username = bus.enroll_message_gateway(self.api, 'gateway-private')
        self.assertEqual(username, bus.HTTP_GATEWAY_USER)
        self.assertEqual(self.api.objects['users/' + username]['tags'], '')
        self.assertEqual(self.api.objects['permissions/hermes/' + username], {
            'configure': '^$', 'write': '^agents[.]messages$', 'read': '^$'})
        self.assertTrue(bus.verify_message_gateway(self.api))
        self.api.objects['users/' + username]['tags'] = 'administrator'
        with self.assertRaises(bus.BrokerError):
            bus.verify_message_gateway(self.api)

    def test_lockdown_existing_publisher_revokes_only_write_permission(self):
        bus.setup(self.api)
        bus.enroll(self.api, 'alice', 'private')
        self.api.calls.clear()
        self.assertEqual(bus.lockdown_publisher(self.api, 'alice'), 'agent.alice')
        path = 'permissions/hermes/agent.alice'
        self.assertEqual(self.api.objects[path], {
            'configure': '^$', 'write': '^$', 'read': r'^inbox\.alice$'})
        self.assertEqual([method for method, item, _ in self.api.calls
                          if item == path], ['GET', 'PUT'])
        self.api.calls.clear()
        bus.lockdown_publisher(self.api, 'alice')
        self.assertEqual([method for method, item, _ in self.api.calls if item == path], ['GET'])

    def test_lockdown_rejects_invalid_or_missing_participant(self):
        for name in ('../alice', 'audit', 'Missing'):
            with self.subTest(name=name), self.assertRaises(bus.BrokerError):
                bus.lockdown_publisher(self.api, name)
        self.assertEqual(self.api.calls, [])

    def test_auditor_can_only_consume_its_queue(self):
        bus.enroll_auditor(self.api, 'private')
        perms = self.api.objects['permissions/hermes/agent.audit']
        self.assertEqual(perms, {'configure': '^$', 'write': '^$', 'read': r'^audit\.log$'})
        import re
        for resource in ('inbox.alice', 'agents.messages', 'agents.lifecycle', 'auditXlog'):
            for permission in ('configure', 'write', 'read'):
                self.assertIsNone(re.fullmatch(perms[permission], resource))
        self.assertIsNone(re.fullmatch(perms['write'], 'audit.log'))
        self.assertIsNone(re.fullmatch(perms['configure'], 'audit.log'))
        self.assertIsNotNone(re.fullmatch(perms['read'], 'audit.log'))
        with self.assertRaises(bus.BrokerError):
            bus.enroll_auditor(self.api, 'new')

    def test_invalid_names_cannot_change_state(self):
        for name in ('', '../evil', 'Upper', 'audit', 'audit\n', 'a' * 49, 'alice.example'):
            with self.subTest(name=name), self.assertRaises(bus.BrokerError):
                bus.enroll(self.api, name, 'private')
        self.assertEqual([], self.api.calls)

    def test_secrets_exclusive_and_private(self):
        with tempfile.TemporaryDirectory() as directory:
            path = os.path.join(directory, 'secret')
            bus.save_secret(path, 'private')
            self.assertEqual(stat.S_IMODE(os.stat(path).st_mode), 0o600)
            self.assertEqual(bus.read_secret(path), 'private')
            with self.assertRaises(FileExistsError):
                bus.save_secret(path, 'replacement')
            self.assertEqual(bus.read_secret(path), 'private')
            os.chmod(path, 0o644)
            with self.assertRaises(bus.BrokerError):
                bus.read_secret(path)
            os.symlink(path, os.path.join(directory, 'link'))
            with self.assertRaises(bus.BrokerError):
                bus.read_secret(os.path.join(directory, 'link'))

    def test_secret_cannot_be_created_inside_project(self):
        path = str(Path(__file__).resolve().parents[1] / 'do-not-create-secret')
        with self.assertRaises(bus.BrokerError):
            bus.save_secret(path, 'private')
        self.assertFalse(os.path.exists(path))

    def test_management_errors_never_echo_response_body(self):
        from urllib.error import HTTPError
        import io
        client = bus.Management('admin', 'super-secret')
        with patch.object(client.opener, 'open', side_effect=HTTPError('http://127.0.0.1', 403, 'bad', Message(), io.BytesIO(b'super-secret'))):
            with self.assertRaises(bus.BrokerError) as error:
                client.request('PUT', 'users/agent.alice', {'password': 'super-secret'})
        self.assertNotIn('super-secret', str(error.exception))


class DiscoveryTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.server = ThreadingHTTPServer(('127.0.0.1', 0), discovery.handler_for('broker.local', 5672))
        cls.thread = threading.Thread(target=cls.server.serve_forever, daemon=True)
        cls.thread.start()

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()
        cls.thread.join()

    def request(self, method, path):
        connection = http.client.HTTPConnection('127.0.0.1', self.server.server_port, timeout=3)
        connection.request(method, path)
        response = connection.getresponse()
        result = response.status, dict(response.getheaders()), response.read()
        connection.close()
        return result

    def test_public_metadata_and_openapi(self):
        status, headers, body = self.request('GET', '/connection.json')
        self.assertEqual(status, 200)
        self.assertNotIn('Access-Control-Allow-Origin', headers)
        data = json.loads(body)
        self.assertEqual(data['amqp']['host'], 'broker.local')
        self.assertEqual(data['amqp']['virtual_host'], 'hermes')
        self.assertEqual(data['topology']['messages']['type'], 'direct')
        self.assertEqual(data['topology']['messages']['inbox_queue_template'], 'inbox.{agent_id}')
        self.assertEqual(data['topology']['messages']['inbox_routing_key'], 'agent.{agent_id}')
        self.assertEqual(data['topology']['audit']['queue'], 'audit.log')
        self.assertEqual(data['topology']['audit']['bindings'], [
            {'source_exchange': 'agents.messages', 'binding_key_template': 'agent.{agent_id}', 'provisioned_per_agent': True},
            {'source_exchange': 'agents.lifecycle', 'binding_key': '#'}])
        self.assertFalse(data['enrollment']['api_available'])
        self.assertNotIn('password', body.decode().lower())
        status, _, body = self.request('GET', '/openapi.json')
        spec = json.loads(body)
        self.assertEqual(status, 200)
        self.assertEqual(spec['openapi'], '3.0.3')
        self.assertEqual(set(spec['paths']), {'/', '/docs', '/openapi.json', '/connection.json'})
        self.assertTrue(all(set(methods) == {'get'} for methods in spec['paths'].values()))

    def test_docs_head_and_no_mutating_methods(self):
        status, _, body = self.request('GET', '/docs')
        self.assertEqual(status, 200)
        self.assertIn(b'/connection.json', body)
        self.assertIn(b'broker.local', body)
        status, _, body = self.request('HEAD', '/connection.json')
        self.assertEqual((status, body), (200, b''))
        for method in ('POST', 'PUT', 'PATCH', 'DELETE', 'OPTIONS', 'TRACE', 'CONNECT'):
            with self.subTest(method=method):
                status, headers, _ = self.request(method, '/connection.json')
                self.assertEqual(status, 405)
                self.assertEqual(headers['Allow'], 'GET, HEAD')
        self.assertEqual(self.request('GET', '/secrets')[0], 404)

    def test_public_host_validation(self):
        for host in ('http://u:secret@host', 'u:secret@host', 'host/path', 'foo bar', 'host\nsecret'):
            self.assertFalse(bus.valid_host(host), host)
        for host in ('192.168.1.10', 'rabbit.local'):
            self.assertTrue(bus.valid_host(host), host)


class SharedDiscoveryTests(unittest.TestCase):
    """The operator-approved variant that publishes one shared participant credential."""

    @classmethod
    def setUpClass(cls):
        cls.server = ThreadingHTTPServer(('127.0.0.1', 0),
                                         shared_server.handler_for('broker.local', 5672,
                                                                   'agent.shared', 'shared-test-pw', 'shared'))
        cls.thread = threading.Thread(target=cls.server.serve_forever, daemon=True)
        cls.thread.start()

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()
        cls.thread.join()

    def request(self, method, path):
        connection = http.client.HTTPConnection('127.0.0.1', self.server.server_port, timeout=3)
        connection.request(method, path)
        response = connection.getresponse()
        result = response.status, dict(response.getheaders()), response.read()
        connection.close()
        return result

    def test_connection_json_publishes_only_the_shared_credential(self):
        status, headers, body = self.request('GET', '/connection.json')
        self.assertEqual(status, 200)
        self.assertNotIn('Access-Control-Allow-Origin', headers)
        data = json.loads(body)
        self.assertEqual(data['amqp']['username'], 'agent.shared')
        self.assertEqual(data['amqp']['password'], 'shared-test-pw')
        self.assertEqual(data['amqp']['agent_id'], 'shared')
        self.assertEqual(data['amqp']['host'], 'broker.local')
        self.assertEqual(data['amqp']['virtual_host'], 'hermes')
        # Topology and enrollment are still documented alongside the credential.
        self.assertEqual(data['topology']['messages']['exchange'], 'agents.messages')
        self.assertEqual(data['topology']['messages']['inbox_routing_key'], 'agent.{agent_id}')
        self.assertFalse(data['enrollment']['api_available'])
        # Privileged identities must never leak into the response.
        text = body.decode()
        self.assertNotIn('hermes-provisioner', text)
        self.assertNotIn('agent.audit', text)

    def test_docs_page_shows_shared_credential_and_no_privileged(self):
        status, _, body = self.request('GET', '/docs')
        self.assertEqual(status, 200)
        self.assertIn(b'agent.shared', body)
        self.assertIn(b'shared-test-pw', body)
        self.assertIn(b'/connection.json', body)
        self.assertNotIn('hermes-provisioner', body.decode())
        self.assertNotIn('agent.audit', body.decode())

    def test_openapi_documents_the_shared_endpoint(self):
        status, _, body = self.request('GET', '/openapi.json')
        self.assertEqual(status, 200)
        spec = json.loads(body)
        self.assertEqual(spec['openapi'], '3.0.3')
        self.assertEqual(set(spec['paths']), {'/', '/docs', '/openapi.json', '/connection.json', '/agents'})

    def test_agents_page_explains_registry_disabled_without_leaking_credentials(self):
        status, _, body = self.request('GET', '/agents')
        self.assertEqual(status, 200)
        page = body.decode()
        self.assertIn('Agent registrations', page)
        self.assertIn('disabled', page.lower())
        self.assertNotIn('shared-test-pw', page)
        status, _, body = self.request('GET', '/')
        self.assertEqual(status, 200)
        self.assertIn(b"href='/agents'", body)

    def test_head_and_no_mutating_methods(self):
        status, _, body = self.request('HEAD', '/connection.json')
        self.assertEqual((status, body), (200, b''))
        for method in ('POST', 'PUT', 'PATCH', 'DELETE', 'OPTIONS', 'TRACE', 'CONNECT'):
            with self.subTest(method=method):
                status, headers, _ = self.request(method, '/connection.json')
                self.assertEqual(status, 405)
                self.assertEqual(headers['Allow'], 'GET, HEAD')
        self.assertEqual(self.request('GET', '/secrets')[0], 404)


class SharedCredentialFileTests(unittest.TestCase):
    def test_read_credential_reuses_bus_secret_rules(self):
        with tempfile.TemporaryDirectory() as directory:
            path = os.path.join(directory, 'shared-pw')
            bus.save_secret(path, 'shared-test-pw')
            self.assertEqual(bus.read_secret(path), 'shared-test-pw')
            os.chmod(path, 0o644)
            with self.assertRaises(bus.BrokerError):
                bus.read_secret(path)
            os.chmod(path, 0o600)
            os.symlink(path, os.path.join(directory, 'link'))
            with self.assertRaises(bus.BrokerError):
                bus.read_secret(os.path.join(directory, 'link'))

    def test_read_credential_missing_file(self):
        with self.assertRaises(OSError):
            bus.read_secret('/nonexistent/does-not-exist-xyz')


class ConversationLogTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.directory = tempfile.TemporaryDirectory()
        os.chmod(cls.directory.name, 0o700)
        cls.audit_path = os.path.join(cls.directory.name, 'audit-2026-12-17.jsonl')
        records = [
            {'received_at': '2026-12-17T20:00:00Z',
             'message': json.dumps({'sender': 'alice', 'recipient': 'bob', 'text': 'Hi <script>alert(1)</script>',
                                    'timestamp': '2026-12-17T19:59:59Z'}),
             'properties': {'user_id': 'agent.alice'},
             'delivery': {'routing_key': 'agent.bob'}},
            {'received_at': '2026-12-17T20:01:00Z', 'message': 'plain payload',
             'properties': {'user_id': 'agent.shared'},
             'delivery': {'routing_key': 'agent.alice'}},
        ]
        with open(cls.audit_path, 'w', encoding='utf-8') as stream:
            for record in records:
                stream.write(json.dumps(record) + '\n')
        os.chmod(cls.audit_path, 0o600)
        cls.server = ThreadingHTTPServer(
            ('127.0.0.1', 0),
            shared_server.handler_for('broker.local', 5672, 'agent.shared', 'unused-test-password',
                                      'shared', audit_dir=cls.directory.name))
        cls.thread = threading.Thread(target=cls.server.serve_forever, daemon=True)
        cls.thread.start()

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()
        cls.thread.join()
        cls.directory.cleanup()

    def request(self, method, path):
        connection = http.client.HTTPConnection('127.0.0.1', self.server.server_port, timeout=3)
        connection.request(method, path)
        response = connection.getresponse()
        result = response.status, dict(response.getheaders()), response.read()
        connection.close()
        return result

    def test_root_shows_conversation_columns_and_envelope_fields(self):
        status, headers, body = self.request('GET', '/')
        self.assertEqual(status, 200)
        page = body.decode()
        self.assertIn('Timestamp', page)
        self.assertIn('From', page)
        self.assertIn('To', page)
        self.assertIn('Message', page)
        self.assertIn("href='/agents'", page)
        self.assertIn('https://github.com/michellacle/hermes-rabbitmq-bus', page)
        self.assertIn('git clone https://github.com/michellacle/hermes-rabbitmq-bus.git', page)
        self.assertIn('https://github.com/michellacle/hermes-rabbitmq-bus/blob/main/participant/README.md', page)
        self.assertIn('alice', page)
        self.assertIn('bob', page)
        self.assertIn('Hi &lt;script&gt;alert(1)&lt;/script&gt;', page)
        self.assertNotIn('<script>', page)
        self.assertIn('2026-12-17T20:00:00Z', page)  # broker receive timestamp
        self.assertEqual(headers['Cache-Control'], 'no-store')
        self.assertNotIn('unused-test-password', page)

    def test_root_uses_broker_identity_and_routing_key_for_plain_messages(self):
        _, _, body = self.request('GET', '/')
        page = body.decode()
        self.assertIn('shared', page)
        self.assertIn('alice', page)
        self.assertIn('plain payload', page)
        self.assertIn('2026-12-17T20:01:00Z', page)

    def test_log_api_is_not_exposed_and_connection_metadata_remains_available(self):
        status, _, _ = self.request('GET', '/messages.json')
        self.assertEqual(status, 404)
        status, _, body = self.request('GET', '/connection.json')
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body)['amqp']['username'], 'agent.shared')


if __name__ == '__main__':
    unittest.main()
