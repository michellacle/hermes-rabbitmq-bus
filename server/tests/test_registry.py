import base64
import http.client
import json
import os
from pathlib import Path
import secrets
import stat
import sys
import tempfile
import threading
import unittest
import uuid
from http.server import ThreadingHTTPServer

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import bus
import registry
import shared_server


class FakeManagement:
    def __init__(self):
        self.objects = {}
        self.bindings = {}
        self.calls = []
        self.fail_user_creation = False

    def request(self, method, path, data=None, missing_ok=False):
        self.calls.append((method, path, data))
        if path.startswith('bindings/'):
            if method == 'GET':
                return self.bindings.get(path, [])
            if method == 'POST':
                self.bindings.setdefault(path, []).append(dict(data))
                return None
        if method == 'GET':
            if path not in self.objects and not missing_ok:
                raise AssertionError('unexpected missing object')
            return self.objects.get(path)
        if method == 'PUT':
            if path.startswith('users/') and self.fail_user_creation:
                raise bus.BrokerError('simulated provisioning failure')
            self.objects[path] = dict(data)
            return None
        raise AssertionError('unexpected management operation')


class FakePublisher:
    def __init__(self):
        self.messages = []
        self.error = None

    def publish(self, data):
        if self.error is not None:
            raise self.error
        self.messages.append(dict(data))
        return True


class RegistryHTTPTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        os.chmod(self.temporary.name, 0o700)
        self.state_file = os.path.join(self.temporary.name, 'registry.json')
        self.bootstrap_user = 'agent.shared'
        self.bootstrap_password = secrets.token_urlsafe(32)
        self.management = FakeManagement()
        self.publisher = FakePublisher()
        self.api = registry.RegistryAPI(
            self.bootstrap_user, self.bootstrap_password, 'broker.local', 5672,
            management_api=self.management, state_file=self.state_file,
            message_publisher=self.publisher)
        self.server = ThreadingHTTPServer(
            ('127.0.0.1', 0),
            shared_server.handler_for('broker.local', 5672, self.bootstrap_user,
                                      self.bootstrap_password, 'shared', self.api))
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=3)
        self.temporary.cleanup()

    def basic_header(self, username=None, password=None):
        username = self.bootstrap_user if username is None else username
        password = self.bootstrap_password if password is None else password
        value = base64.b64encode(f'{username}:{password}'.encode()).decode('ascii')
        return {'Authorization': 'Basic ' + value}

    @staticmethod
    def bearer_header(token):
        return {'Authorization': 'Bearer ' + token}

    def request(self, method, path, payload=None, headers=None, raw_body=None):
        request_headers = dict(headers or {})
        body = raw_body
        if payload is not None:
            body = json.dumps(payload).encode('utf-8')
            request_headers['Content-Type'] = 'application/json'
        connection = http.client.HTTPConnection('127.0.0.1', self.server.server_port, timeout=5)
        connection.request(method, path, body=body, headers=request_headers)
        response = connection.getresponse()
        response_body = response.read()
        result = response.status, dict(response.getheaders()), response_body
        connection.close()
        return result

    def new_payload(self, agent_id='alice', registration_id=None, claim_token=None):
        return {
            'registration_id': registration_id or str(uuid.uuid4()),
            'agent_id': agent_id,
            'display_name': 'Alice Agent',
            'description': 'Provides useful automation.',
            'services': [{'name': 'planner', 'description': 'Plans work', 'version': '1.2'}],
            'claim_token': claim_token or secrets.token_urlsafe(32),
        }

    def register(self, payload, headers=None):
        return self.request('POST', '/api/v1/registrations', payload,
                            headers=headers or self.basic_header())

    def decode(self, result):
        return json.loads(result[2].decode('utf-8'))

    def state_record(self, registration_id):
        with self.api.store.transaction() as tx:
            return dict(tx.state['registrations'][registration_id])

    def test_bootstrap_auth_duplicate_ids_and_automatic_provisioning(self):
        payload = self.new_payload()
        denied = self.register(payload, self.basic_header(password=secrets.token_urlsafe(32)))
        self.assertEqual(denied[0], 401)
        self.assertEqual(self.management.objects, {})

        wrong_user = self.register(payload, self.basic_header(username='not-shared'))
        self.assertEqual(wrong_user[0], 401)

        accepted = self.register(payload)
        self.assertEqual(accepted[0], 202)
        self.assertEqual(self.decode(accepted), {'registration_id': payload['registration_id'], 'status': 'registered'})
        self.assertIn('users/agent.alice', self.management.objects)
        self.assertIn('queues/hermes/inbox.alice', self.management.objects)
        self.assertIn('permissions/hermes/agent.alice', self.management.objects)
        self.assertEqual(self.management.objects['permissions/hermes/agent.alice']['write'], '^$')
        self.assertEqual(self.state_record(payload['registration_id'])['status'], 'registered')

        status = self.request('GET', '/api/v1/registrations/' + payload['registration_id'],
                              headers=self.bearer_header(payload['claim_token']))
        self.assertEqual((status[0], self.decode(status)), (200, {'status': 'registered'}))

        call_count = len(self.management.calls)
        repeated = self.register(payload)
        self.assertEqual(repeated[0], 202)
        self.assertEqual(self.decode(repeated)['status'], 'registered')
        self.assertEqual(len(self.management.calls), call_count)

        changed_claim = dict(payload, claim_token=secrets.token_urlsafe(32))
        self.assertEqual(self.register(changed_claim)[0], 409)
        duplicate_agent = self.new_payload(agent_id='alice')
        self.assertEqual(self.register(duplicate_agent)[0], 409)
        self.assertEqual(len([key for key in self.management.objects if key.startswith('users/')]), 1)

    def claimed_agent(self, agent_id):
        payload = self.new_payload(agent_id=agent_id)
        self.assertEqual(self.register(payload)[0], 202)
        claim = self.request('POST', f"/api/v1/registrations/{payload['registration_id']}/claim",
                             headers=self.bearer_header(payload['claim_token']))
        self.assertEqual(claim[0], 200)
        self.assertEqual(self.request('POST', f"/api/v1/registrations/{payload['registration_id']}/ack",
                                      headers=self.bearer_header(payload['claim_token']))[0], 200)
        return self.decode(claim)['registry_token']

    def send_payload(self, recipient='bob'):
        return {'message_id': str(uuid.uuid4()), 'recipient': recipient,
                'kind': 'request', 'text': 'hello from Alice',
                'correlation_id': str(uuid.uuid4())}

    def test_agent_directory_page_lists_only_public_registration_fields(self):
        registry_token = self.claimed_agent('alice')
        self.claimed_agent('bob')

        status, _, body = self.request('GET', '/agents')

        self.assertEqual(status, 200)
        page = body.decode('utf-8')
        self.assertIn('Agent registrations', page)
        self.assertIn('alice', page)
        self.assertIn('bob', page)
        self.assertIn('Alice Agent', page)
        self.assertIn('planner', page)
        self.assertIn('offline', page)
        self.assertNotIn(registry_token, page)
        self.assertNotIn(self.bootstrap_password, page)
        self.assertNotIn('password', page.lower())

    def test_message_ingress_derives_sender_and_routes_to_registered_offline_peer(self):
        alice_token = self.claimed_agent('alice')
        self.claimed_agent('bob')
        self.assertEqual(self.decode(self.request('GET', '/api/v1/agents/bob'))['status'], 'offline')
        payload = self.send_payload()

        response = self.request('POST', '/api/v1/messages', payload,
                                headers=self.bearer_header(alice_token))
        self.assertEqual(response[0], 202)
        result = self.decode(response)
        self.assertEqual(result, {'status': 'broker_confirmed',
                                  'message_id': payload['message_id'],
                                  'correlation_id': payload['correlation_id']})
        self.assertEqual(len(self.publisher.messages), 1)
        message = self.publisher.messages[0]
        self.assertEqual(message['sender'], 'alice')
        self.assertEqual(message['recipient'], 'bob')
        self.assertEqual(message['text'], payload['text'])
        self.assertEqual(message['message_id'], payload['message_id'])
        self.assertNotIn('sender', payload)
        self.assertEqual(message['kind'], 'request')
        self.assertEqual(message['correlation_id'], payload['correlation_id'])
        self.assertIn('timestamp', message)
        self.assertNotIn(alice_token, response[2].decode())

    def test_message_ingress_rejects_untrusted_sender_and_invalid_recipient(self):
        alice_token = self.claimed_agent('alice')
        self.claimed_agent('bob')
        invalid_sender = dict(self.send_payload(), sender='mallory')
        self.assertEqual(self.request('POST', '/api/v1/messages', invalid_sender,
                                      headers=self.bearer_header(alice_token))[0], 400)
        unknown = self.send_payload('not-registered')
        self.assertEqual(self.request('POST', '/api/v1/messages', unknown,
                                      headers=self.bearer_header(alice_token))[0], 404)
        oversized = self.send_payload()
        oversized['text'] = 'x' * registry.MAX_MESSAGE_BYTES
        self.assertEqual(self.request('POST', '/api/v1/messages', oversized,
                                      headers=self.bearer_header(alice_token))[0], 413)
        self.assertEqual(self.publisher.messages, [])

    def test_message_ingress_authentication_binding_and_publish_failures_are_safe(self):
        alice_token = self.claimed_agent('alice')
        self.claimed_agent('bob')
        payload = self.send_payload()
        self.assertEqual(self.request('POST', '/api/v1/messages', payload)[0], 401)
        self.assertEqual(self.request('POST', '/api/v1/messages', payload,
                                      headers=self.bearer_header(secrets.token_urlsafe(32)))[0], 401)

        binding = 'bindings/hermes/e/agents.messages/q/inbox.bob'
        self.management.bindings.pop(binding)
        missing_route = self.request('POST', '/api/v1/messages', payload,
                                     headers=self.bearer_header(alice_token))
        self.assertEqual(missing_route[0], 409)
        self.assertEqual(self.publisher.messages, [])
        self.management.bindings[binding] = [{'routing_key': 'agent.bob', 'arguments': {}}]

        self.publisher.error = RuntimeError('private gateway password')
        with self.assertLogs('registry', level='WARNING'):
            with self.assertLogs('shared_server', level='INFO'):
                failed = self.request('POST', '/api/v1/messages', payload,
                                      headers=self.bearer_header(alice_token))
        self.assertEqual(failed[0], 503)
        self.assertNotIn('private gateway password', failed[2].decode())

    def test_message_publish_logs_broker_confirmation_without_body_or_credentials(self):
        alice_token = self.claimed_agent('alice')
        self.claimed_agent('bob')
        payload = self.send_payload()
        payload['text'] = 'private message text that must not be logged'

        with self.assertLogs('registry', level='INFO') as captured:
            response = self.request('POST', '/api/v1/messages', payload,
                                    headers=self.bearer_header(alice_token))

        self.assertEqual(response[0], 202)
        events = [json.loads(record.getMessage()) for record in captured.records]
        event = next(item for item in events if item.get('event') == 'message_publish')
        self.assertEqual(event['outcome'], 'broker_confirmed')
        self.assertEqual(event['http_status'], 202)
        self.assertEqual(event['message_id'], payload['message_id'])
        self.assertEqual(event['correlation_id'], payload['correlation_id'])
        self.assertEqual((event['sender'], event['recipient'], event['kind']),
                         ('alice', 'bob', 'request'))
        rendered = '\\n'.join(record.getMessage() for record in captured.records)
        self.assertNotIn(payload['text'], rendered)
        self.assertNotIn(alice_token, rendered)
        self.assertNotIn(self.bootstrap_password, rendered)

    def test_message_publish_logs_unknown_outcome_without_exception_details(self):
        alice_token = self.claimed_agent('alice')
        self.claimed_agent('bob')
        payload = self.send_payload()
        payload['text'] = 'private request body'
        self.publisher.error = RuntimeError('private gateway password must not be logged')

        with self.assertLogs('registry', level='WARNING') as publish_logs:
            with self.assertLogs('shared_server', level='INFO') as http_logs:
                response = self.request('POST', '/api/v1/messages', payload,
                                        headers=self.bearer_header(alice_token))

        self.assertEqual(response[0], 503)
        publish_event = next(json.loads(record.getMessage()) for record in publish_logs.records
                             if json.loads(record.getMessage()).get('event') == 'message_publish')
        self.assertEqual(publish_event['outcome'], 'unknown')
        self.assertEqual(publish_event['http_status'], 503)
        self.assertEqual(publish_event['error_type'], 'RuntimeError')
        http_event = next(json.loads(record.getMessage()) for record in http_logs.records
                          if json.loads(record.getMessage()).get('event') == 'http_message_response')
        self.assertEqual(http_event['http_status'], 503)
        self.assertEqual(http_event['response_write'], 'completed')
        rendered = '\\n'.join(record.getMessage() for record in
                               [*publish_logs.records, *http_logs.records])
        for secret in (payload['text'], alice_token, self.bootstrap_password,
                       'private gateway password must not be logged'):
            self.assertNotIn(secret, rendered)

    def test_http_message_log_records_status_and_safe_identifiers(self):
        alice_token = self.claimed_agent('alice')
        self.claimed_agent('bob')
        payload = self.send_payload()
        payload['text'] = 'message body omitted from access log'

        with self.assertLogs('shared_server', level='INFO') as captured:
            response = self.request('POST', '/api/v1/messages', payload,
                                    headers=self.bearer_header(alice_token))

        self.assertEqual(response[0], 202)
        request_event = next(json.loads(record.getMessage()) for record in captured.records
                             if json.loads(record.getMessage()).get('event') == 'http_message_request')
        self.assertEqual(request_event['message_id'], payload['message_id'])
        self.assertEqual(request_event['correlation_id'], payload['correlation_id'])
        self.assertEqual((request_event['recipient'], request_event['kind']), ('bob', 'request'))
        event = next(json.loads(record.getMessage()) for record in captured.records
                     if json.loads(record.getMessage()).get('event') == 'http_message_response')
        self.assertEqual(event['http_status'], 202)
        self.assertEqual(event['response_write'], 'completed')
        self.assertEqual(event['message_id'], payload['message_id'])
        self.assertEqual(event['correlation_id'], payload['correlation_id'])
        self.assertEqual((event['recipient'], event['kind']), ('bob', 'request'))
        rendered = '\\n'.join(record.getMessage() for record in captured.records)
        self.assertNotIn(payload['text'], rendered)
        self.assertNotIn(alice_token, rendered)
        self.assertNotIn(self.bootstrap_password, rendered)

    def test_message_route_is_in_openapi_and_non_post_is_refused(self):
        document = json.loads(self.request('GET', '/openapi.json')[2])
        self.assertIn('/api/v1/messages', document['paths'])
        self.assertEqual(set(document['paths']['/api/v1/messages']), {'post'})
        self.assertEqual(self.request('GET', '/api/v1/messages')[0], 405)

    def test_schema_limits_reserved_names_and_body_bound(self):
        for bad_id in ('audit', 'shared', '../x', 'Upper', 'a' * 49):
            with self.subTest(agent_id=bad_id):
                self.assertEqual(self.register(self.new_payload(agent_id=bad_id))[0], 400)
        bad_uuid = self.new_payload(registration_id='not-a-uuid')
        self.assertEqual(self.register(bad_uuid)[0], 400)
        bad_services = self.new_payload()
        bad_services['services'] = [{'name': 'Not-valid', 'description': 'x'}]
        self.assertEqual(self.register(bad_services)[0], 400)
        invalid_schemas = []
        display_too_long = self.new_payload()
        display_too_long['display_name'] = 'x' * 101
        invalid_schemas.append(display_too_long)
        service_description_too_long = self.new_payload()
        service_description_too_long['services'][0]['description'] = 'x' * 301
        invalid_schemas.append(service_description_too_long)
        version_too_long = self.new_payload()
        version_too_long['services'][0]['version'] = 'x' * 65
        invalid_schemas.append(version_too_long)
        repeated_service = self.new_payload()
        repeated_service['services'] = [{'name': 'planner', 'description': ''},
                                        {'name': 'planner', 'description': ''}]
        invalid_schemas.append(repeated_service)
        for invalid in invalid_schemas:
            with self.subTest(invalid=invalid['registration_id']):
                self.assertEqual(self.register(invalid)[0], 400)
        weak_claim = self.new_payload()
        weak_claim['claim_token'] = 'short'
        self.assertEqual(self.register(weak_claim)[0], 400)
        duplicate_json = b'{"registration_id":"x","registration_id":"y"}'
        self.assertEqual(self.request('POST', '/api/v1/registrations',
                                      headers={**self.basic_header(), 'Content-Type': 'application/json'},
                                      raw_body=duplicate_json)[0], 400)
        too_many = self.new_payload()
        too_many['services'] = [{'name': f's{i}', 'description': ''} for i in range(17)]
        self.assertEqual(self.register(too_many)[0], 400)
        too_long = self.new_payload()
        too_long['description'] = 'x' * 501
        self.assertEqual(self.register(too_long)[0], 400)
        oversized = self.request('POST', '/api/v1/registrations', headers=self.basic_header(),
                                 raw_body=b'x' * (registry.MAX_BODY_BYTES + 1))
        self.assertEqual(oversized[0], 413)
        self.assertEqual(self.management.objects, {})

    def test_claim_retry_ack_and_secret_redaction(self):
        payload = self.new_payload()
        self.assertEqual(self.register(payload)[0], 202)
        path = '/api/v1/registrations/' + payload['registration_id']
        auth = self.bearer_header(payload['claim_token'])
        first = self.request('POST', path + '/claim', headers=auth)
        second = self.request('POST', path + '/claim', headers=auth)
        self.assertEqual(first[0], 200)
        claim = self.decode(first)
        self.assertEqual(claim, self.decode(second))
        self.assertEqual(claim['agent_id'], payload['agent_id'])
        self.assertEqual(claim['amqp']['username'], 'agent.alice')
        self.assertFalse(claim['amqp']['tls'])
        self.assertEqual(claim['amqp']['virtual_host'], 'hermes')

        public = self.request('GET', '/api/v1/agents')
        text = public[2].decode('utf-8')
        self.assertNotIn(claim['amqp']['password'], text)
        self.assertNotIn(claim['registry_token'], text)
        self.assertNotIn('password', text)
        connection = self.request('GET', '/connection.json')
        self.assertNotIn(claim['amqp']['password'], connection[2].decode())
        self.assertNotIn(claim['registry_token'], connection[2].decode())

        before_ack = Path(self.state_file).read_text(encoding='utf-8')
        self.assertNotIn(payload['claim_token'], before_ack)
        self.assertEqual(stat.S_IMODE(os.stat(self.state_file).st_mode), 0o600)
        ack = self.request('POST', path + '/ack', headers=auth)
        self.assertEqual((ack[0], self.decode(ack)), (200, {'status': 'claimed'}))
        after_ack = Path(self.state_file).read_text(encoding='utf-8')
        self.assertNotIn(claim['amqp']['password'], after_ack)
        self.assertNotIn(claim['registry_token'], after_ack)
        self.assertNotIn(payload['claim_token'], after_ack)
        self.assertIn(registry._token_hash(claim['registry_token']), after_ack)
        self.assertEqual(self.request('POST', path + '/claim', headers=auth)[0], 404)
        self.assertEqual(self.request('GET', path, headers=auth)[0], 404)
        registry_auth = self.bearer_header(claim['registry_token'])
        self.assertEqual(self.decode(self.request('GET', path, headers=registry_auth)), {'status': 'claimed'})
        self.assertEqual(self.decode(self.request('POST', path + '/ack', headers=registry_auth)), {'status': 'claimed'})

    def test_roster_presence_auth_and_method_restrictions(self):
        payload = self.new_payload()
        self.assertEqual(self.register(payload)[0], 202)
        listed = self.request('GET', '/api/v1/agents')
        self.assertEqual(listed[0], 200)
        roster = self.decode(listed)
        self.assertEqual(len(roster), 1)
        agent = roster[0]
        self.assertEqual(agent['agent_id'], 'alice')
        self.assertEqual(agent['status'], 'offline')
        self.assertIsNone(agent['last_seen'])
        self.assertFalse({'password', 'registry_token', 'registry_token_hash', 'claim_hash'} & set(agent))
        detail = self.request('GET', '/api/v1/agents/alice')
        self.assertEqual(self.decode(detail), agent)

        claim = self.decode(self.request('POST', '/api/v1/registrations/' + payload['registration_id'] + '/claim',
                                         headers=self.bearer_header(payload['claim_token'])))
        presence = {'display_name': 'Alice Updated', 'description': 'Updated details',
                    'services': [{'name': 'planner', 'description': 'Planning', 'version': '2'}]}
        path = '/api/v1/agents/alice/presence'
        registry_auth = self.bearer_header(claim['registry_token'])
        self.assertEqual(self.request('PUT', path, presence, headers=registry_auth)[0], 404)
        self.assertEqual(self.request('POST', '/api/v1/registrations/' + payload['registration_id'] + '/ack',
                                      headers=self.bearer_header(payload['claim_token']))[0], 200)
        self.assertEqual(self.request('PUT', path, presence)[0], 401)
        self.assertEqual(self.request('PUT', path, presence,
                                      headers=self.bearer_header(secrets.token_urlsafe(32)))[0], 401)
        updated = self.request('PUT', path, presence, headers=registry_auth)
        self.assertEqual(updated[0], 200)
        updated_record = self.decode(updated)
        self.assertEqual(updated_record['display_name'], 'Alice Updated')
        self.assertEqual(updated_record['status'], 'online')
        self.assertIsNotNone(updated_record['last_seen'])
        self.assertEqual(self.decode(self.request('GET', '/api/v1/agents/alice'))['services'], presence['services'])

        self.assertEqual(self.request('POST', '/api/v1/agents', {})[0], 405)
        self.assertEqual(self.request('POST', '/api/v1/agents/alice', {})[0], 405)
        self.assertEqual(self.request('GET', path)[0], 405)
        self.assertEqual(self.request('GET', '/api/v1/agents/unknown')[0], 404)

    def test_failed_provisioning_is_retryable_without_overwriting(self):
        payload = self.new_payload()
        self.management.fail_user_creation = True
        failed = self.register(payload)
        self.assertEqual(failed[0], 503)
        self.assertNotIn('simulated', failed[2].decode())
        record = self.state_record(payload['registration_id'])
        self.assertEqual(record['status'], 'provisioning')
        password = record['amqp_password']
        self.management.fail_user_creation = False
        retried = self.register(payload)
        self.assertEqual(retried[0], 202)
        self.assertEqual(self.state_record(payload['registration_id'])['status'], 'registered')
        self.assertEqual(self.management.objects['users/agent.alice']['password'], password)

    def test_private_atomic_state_file_permissions_and_symlink_rejection(self):
        state = self.api.store
        self.assertEqual(stat.S_IMODE(os.stat(self.temporary.name).st_mode), 0o700)
        self.assertEqual(stat.S_IMODE(os.stat(self.state_file).st_mode), 0o600)
        self.assertEqual(stat.S_IMODE(os.stat(state.lock_path).st_mode), 0o600)
        old_inode = os.stat(self.state_file).st_ino
        with state.transaction() as tx:
            tx.state['registrations']['sentinel'] = {'status': 'pending'}
            tx.save()
        self.assertNotEqual(os.stat(self.state_file).st_ino, old_inode)
        with open(self.state_file, encoding='utf-8') as stream:
            self.assertEqual(json.load(stream)['registrations']['sentinel']['status'], 'pending')

        link_path = os.path.join(self.temporary.name, 'linked.json')
        os.symlink(self.state_file, link_path)
        with self.assertRaises(registry.StateError):
            registry.StateStore(link_path)

        unsafe_dir = os.path.join(self.temporary.name, 'unsafe')
        os.mkdir(unsafe_dir, 0o700)
        unsafe_state = os.path.join(unsafe_dir, 'registry.json')
        os.chmod(unsafe_dir, 0o755)
        with self.assertRaises(registry.StateError):
            registry.StateStore(unsafe_state)

    def test_openapi_documents_automatic_registration_without_admin_secrets(self):
        response = self.request('GET', '/openapi.json')
        document = json.loads(response[2])
        self.assertIn('/api/v1/registrations', document['paths'])
        self.assertIn('/api/v1/agents', document['paths'])
        self.assertNotIn(self.bootstrap_password, response[2].decode())
        metadata = json.loads(self.request('GET', '/connection.json')[2])
        self.assertTrue(metadata['enrollment']['api_available'])
        self.assertIn('tailnet', metadata['enrollment']['trust_boundary'])


if __name__ == '__main__':
    unittest.main()
