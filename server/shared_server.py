#!/usr/bin/env python3
"""Private-network discovery with optional automatic agent registration."""
import argparse
import html
import ipaddress
import json
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit

import bus
from discovery import metadata as base_metadata
from registry import DEFAULT_STATE_FILE, MAX_BODY_BYTES, MAX_MESSAGE_REQUEST_BYTES, RegistryAPI, StateError
from message_publisher import PikaMessagePublisher


def shared_metadata(host, port, username, password, agent_id='shared', registry_enabled=False):
    """Connection metadata for the shared bootstrap participant."""
    data = base_metadata(host, port)
    data['amqp']['username'] = username
    data['amqp']['password'] = password
    data['amqp']['agent_id'] = agent_id
    data['amqp']['credentials'] = 'Shared bootstrap credential; visible to private-network clients'
    if registry_enabled:
        data['enrollment'] = {
            'api_available': True,
            'procedure': ('POST /api/v1/registrations with HTTP Basic using this shared bootstrap account. '
                          'Registration automatically provisions a unique identity; it is not an operator approval.'),
            'identity_template': 'agent.{agent_id}',
            'agent_id_pattern': '^[a-z][a-z0-9_-]{0,47}$',
            'reserved_agent_ids': ['audit', 'shared'],
            'trust_boundary': ('Anyone who can reach this private endpoint can read the shared bootstrap credential '
                               'and request an unused agent_id; keep it tailnet-only.'),
        }
        data['registry_api'] = {
            'base_path': '/api/v1',
            'registration_auth': 'HTTP Basic shared bootstrap credential (not a per-agent identity)',
            'claim_auth': 'Client-generated high-entropy Bearer claim_token',
            'registration_mode': 'automatic after successful local RabbitMQ provisioning',
            'presence_auth': 'Bearer registry_token issued in the private claim response',
            'message_auth': 'Bearer per-agent registry_token; sender is derived from the authenticated token',
            'message_endpoint': 'POST /api/v1/messages; bridge publishes over local AMQP',
        }
    else:
        data['enrollment']['procedure'] = f'Use the shared participant account {username}; no self-enrollment API'
    return data


def shared_openapi(registry_enabled=False):
    paths = {
        '/': {'get': {'summary': 'Discovery service index',
                      'responses': {'200': {'description': 'Human-readable index'}}}},
        '/docs': {'get': {'summary': 'Human-readable API documentation',
                          'responses': {'200': {'description': 'HTML documentation'}}}},
        '/openapi.json': {'get': {'summary': 'OpenAPI document',
                                  'responses': {'200': {'description': 'OpenAPI JSON'}}}},
        '/connection.json': {'get': {'summary': 'Get connection and shared bootstrap metadata',
                                     'responses': {'200': {'description': 'Private-network connection metadata'}}}},
    }
    if registry_enabled:
        paths.update({
            '/api/v1/registrations': {
                'post': {'summary': 'Automatically register and provision a unique agent identity',
                         'security': [{'BasicBootstrap': []}],
                         'responses': {'202': {'description': 'Registration accepted'},
                                       '400': {'description': 'Invalid metadata'},
                                       '409': {'description': 'Duplicate identity or registration'}}}},
            '/api/v1/registrations/{registration_id}': {
                'get': {'summary': 'Get registration status only',
                        'security': [{'ClaimBearer': []}, {'RegistryBearer': []}],
                        'responses': {'200': {'description': 'registered, pending, or claimed'}}}},
            '/api/v1/registrations/{registration_id}/claim': {
                'post': {'summary': 'Retryable private credential claim until acknowledged',
                         'security': [{'ClaimBearer': []}],
                         'responses': {'200': {'description': 'Unique AMQP and registry credentials'}}}},
            '/api/v1/registrations/{registration_id}/ack': {
                'post': {'summary': 'Acknowledge receipt and remove transient claim secrets',
                         'security': [{'ClaimBearer': []}, {'RegistryBearer': []}],
                         'responses': {'200': {'description': 'Claim acknowledged'}}}},
            '/api/v1/agents': {
                'get': {'summary': 'List registered agent metadata',
                        'responses': {'200': {'description': 'Registered agents only; no credentials'}}}},
            '/api/v1/agents/{agent_id}': {
                'get': {'summary': 'Get one registered agent metadata record',
                        'responses': {'200': {'description': 'Agent metadata; no credentials'}}}},
            '/api/v1/agents/{agent_id}/presence': {
                'put': {'summary': 'Update registered agent metadata and heartbeat',
                        'security': [{'RegistryBearer': []}],
                        'responses': {'200': {'description': 'Updated public metadata'}}}},
            '/api/v1/messages': {
                'post': {'summary': 'Validate and publish an agent message through RabbitMQ',
                         'security': [{'RegistryBearer': []}],
                         'responses': {'202': {'description': 'Broker confirmed publish; not proof of recipient processing'},
                                       '400': {'description': 'Invalid message envelope'},
                                       '401': {'description': 'Invalid agent token'},
                                       '404': {'description': 'Recipient is not registered'},
                                       '409': {'description': 'Recipient inbox is unavailable'},
                                       '503': {'description': 'Broker publish unavailable or outcome unknown'}}}},
        })
    document = {
        'openapi': '3.0.3',
        'info': {'title': 'Hermes RabbitMQ Bus Shared Discovery', 'version': '1.0.0',
                 'description': ('Private-network bootstrap. The shared credential is not a per-agent identity. '
                                 'When enabled, the API automatically provisions unique users through a local-only '
                                 'RabbitMQ management connection; management credentials never traverse HTTP.')},
        'paths': paths,
    }
    if registry_enabled:
        document['components'] = {'securitySchemes': {
            'BasicBootstrap': {'type': 'http', 'scheme': 'basic'},
            'ClaimBearer': {'type': 'http', 'scheme': 'bearer'},
            'RegistryBearer': {'type': 'http', 'scheme': 'bearer'},
        }}
    return document


def handler_for(host, port, username, password, agent_id='shared', registry_api=None):
    public = shared_metadata(host, port, username, password, agent_id, registry_api is not None)
    credential = {key: public['amqp'][key] for key in
                  ('host', 'port', 'virtual_host', 'username', 'password', 'agent_id')}

    class Handler(BaseHTTPRequestHandler):
        server_version = 'HermesSharedDiscovery/2'
        sys_version = ''

        def log_message(self, format, *args):
            # Never log attacker-controlled paths, queries, request headers, or bodies.
            pass

        def reply(self, status, body, content_type, head=False, extra=None):
            if isinstance(body, str):
                body = body.encode('utf-8')
            self.send_response(status)
            self.send_header('Content-Type', content_type)
            self.send_header('Content-Length', str(len(body)))
            self.send_header('Cache-Control', 'no-store')
            self.send_header('X-Content-Type-Options', 'nosniff')
            self.send_header('Content-Security-Policy', "default-src 'none'; style-src 'unsafe-inline'")
            if extra:
                for key, value in extra.items():
                    self.send_header(key, value)
            self.end_headers()
            if not head:
                self.wfile.write(body)

        def send_error(self, code, message=None, explain=None):
            # BaseHTTPRequestHandler's default error page can echo request details.
            self.reply(code, b'Bad request\n', 'text/plain; charset=utf-8')

        def do_GET(self):
            self.route(False)

        def do_HEAD(self):
            self.route(True)

        def route(self, head):
            path = urlsplit(self.path).path
            if path.startswith('/api/v1/') and registry_api is not None:
                self.registry_route(path)
                return
            if path in ('/', '/docs'):
                creds = html.escape(json.dumps(credential, indent=2))
                registry_docs = ''
                if registry_api is not None:
                    registry_docs = (
                        '<h2>Automatic registration and discovery</h2>'
                        '<p>POST /api/v1/registrations uses HTTP Basic with the published shared bootstrap account. '
                        'That account is shared and is not strong per-agent authentication: anyone who can reach this '
                        'private endpoint can register an unused ID. A successful request automatically provisions '
                        'a unique RabbitMQ identity through the local management API; no operator approval is performed. '
                        'Keep this endpoint tailnet-only.</p>'
                        '<p>Supply a client-generated registration UUID and high-entropy claim_token. Claim credentials '
                        'with Authorization: Bearer &lt;claim_token&gt;; retry /claim until /ack is sent. The claim response '
                        'contains unique AMQP credentials and a registry token. The roster endpoints expose metadata only.</p>'
                        '<ul><li>POST /api/v1/registrations</li>'
                        '<li>GET /api/v1/registrations/{registration_id}</li>'
                        '<li>POST /api/v1/registrations/{registration_id}/claim</li>'
                        '<li>POST /api/v1/registrations/{registration_id}/ack</li>'
                        '<li>GET /api/v1/agents and /api/v1/agents/{agent_id}</li>'
                        '<li>PUT /api/v1/agents/{agent_id}/presence with Bearer registry_token</li>'
                        '<li>POST /api/v1/messages with Bearer registry_token (sender derived from token)</li></ul>'
                        '<p>Message HTTP 202 means RabbitMQ confirmed publish, not that the recipient consumed or processed it. '
                        'The bridge publishes over local AMQP using its private restricted service account.</p>')
                body = ("<!doctype html><html lang='en'><meta charset='utf-8'><title>Shared Hermes Bus</title>"
                        "<style>body{font:16px system-ui;max-width:70em;margin:2em auto;padding:0 1em}"
                        "code,pre{background:#eee;padding:.2em}pre{overflow:auto;padding:1em}</style>"
                        "<h1>Hermes Bus Discovery</h1><p>Private-network only. This page exposes ONE "
                        "<strong>shared participant bootstrap credential</strong> (not an administrator or auditor credential). "
                        "The shared password is public to clients that can reach this endpoint; do not expose it outside a trusted tailnet.</p>"
                        "<h2>Shared bootstrap credential</h2><pre>" + creds + "</pre>" + registry_docs +
                        "<h2>GET endpoints</h2><ul><li><a href='/connection.json'>/connection.json</a> — connection metadata</li>"
                        "<li><a href='/openapi.json'>/openapi.json</a> — OpenAPI 3 document</li>"
                        "<li><a href='/docs'>/docs</a> — this documentation</li></ul></html>").encode()
                self.reply(200, body, 'text/html; charset=utf-8', head)
            elif path == '/connection.json':
                self.reply(200, json.dumps(public, indent=2) + '\n', 'application/json; charset=utf-8', head)
            elif path == '/openapi.json':
                self.reply(200, json.dumps(shared_openapi(registry_api is not None), indent=2) + '\n',
                           'application/json; charset=utf-8', head)
            else:
                self.reply(404, b'Not found\n', 'text/plain; charset=utf-8', head)

        def registry_route(self, path):
            body = b''
            if self.command in ('POST', 'PUT', 'PATCH'):
                encodings = self.headers.get_all('Transfer-Encoding', [])
                lengths = self.headers.get_all('Content-Length', [])
                if encodings or len(lengths) > 1:
                    self.close_connection = True
                    self.reply(400, json.dumps({'error': 'Invalid request framing'}), 'application/json')
                    return
                raw_length = lengths[0] if lengths else '0'
                if not raw_length.isdigit() or len(raw_length) > 10:
                    self.close_connection = True
                    self.reply(400, json.dumps({'error': 'Invalid request framing'}), 'application/json')
                    return
                length = int(raw_length)
                body_limit = MAX_MESSAGE_REQUEST_BYTES if path == '/api/v1/messages' else MAX_BODY_BYTES
                if length > body_limit:
                    self.close_connection = True
                    self.reply(413, json.dumps({'error': 'Request body too large'}), 'application/json')
                    return
                if length and self.headers.get_content_type() != 'application/json':
                    self.reply(415, json.dumps({'error': 'Content-Type must be application/json'}), 'application/json')
                    return
                body = self.rfile.read(length) if length else b''
                if len(body) != length:
                    self.close_connection = True
                    self.reply(400, json.dumps({'error': 'Incomplete request body'}), 'application/json')
                    return
            try:
                api = registry_api
                if api is None:
                    status, payload, extra = 404, {'error': 'Not found'}, {}
                else:
                    status, payload, extra = api.handle(self.command, path, self.headers, body)
            except Exception:
                # Do not include exceptions or request data in logs or responses.
                status, payload, extra = 503, {'error': 'Registry temporarily unavailable'}, {}
            encoded = (json.dumps(payload, ensure_ascii=False, separators=(',', ':')) + '\n').encode('utf-8')
            self.reply(status, encoded, 'application/json; charset=utf-8', extra=extra)

        def reject(self):
            self.reply(405, b'Method not allowed\n', 'text/plain; charset=utf-8',
                       extra={'Allow': 'GET, HEAD'})

        def dispatch_api_method(self):
            path = urlsplit(self.path).path
            if path.startswith('/api/v1/') and registry_api is not None:
                self.registry_route(path)
            else:
                self.reject()

        do_POST = do_PUT = do_PATCH = do_DELETE = do_OPTIONS = do_TRACE = do_CONNECT = dispatch_api_method

    return Handler


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--host', required=True, help='Public network DNS name or IPv4 address; never a URI')
    parser.add_argument('--amqp-port', type=int, default=5672)
    parser.add_argument('--bind', default='127.0.0.1',
                        help='Interface to listen on (default loopback; forward via a private tailnet service)')
    parser.add_argument('--port', type=int, default=8765)
    parser.add_argument('--credential-file', required=True,
                        help='Mode 0600 file containing the shared bootstrap participant password')
    parser.add_argument('--username', default='agent.shared', help='Shared bootstrap username to publish')
    parser.add_argument('--agent-id', default='shared', help='Shared bootstrap agent_id to publish')
    parser.add_argument('--no-registry', action='store_true', help='Disable automatic registration and discovery API')
    parser.add_argument('--registry-state-file', default=DEFAULT_STATE_FILE,
                        help='Owner-only registry JSON state file')
    parser.add_argument('--admin-user', help='Local RabbitMQ management administrator username')
    parser.add_argument('--admin-password-file',
                        help='Mode 0600 local file containing the RabbitMQ management password')
    parser.add_argument('--gateway-credential-file',
                        help='Mode 0600 local file for the restricted HTTP message publisher account')
    parser.add_argument('--management-port', type=int, default=15672)
    args = parser.parse_args()
    if not bus.valid_host(args.host):
        parser.error('host must be a bare IPv4 address or DNS name, not a URL')
    try:
        loopback_bind = args.bind.lower() == 'localhost' or ipaddress.ip_address(args.bind).is_loopback
    except ValueError:
        loopback_bind = False
    if not loopback_bind:
        parser.error('bind must be loopback-only; expose the service through a private tailnet proxy')
    if not (1 <= args.amqp_port <= 65535 and 1 <= args.port <= 65535 and 1 <= args.management_port <= 65535):
        parser.error('ports must be in 1..65535')
    try:
        password = bus.read_secret(args.credential_file)
        registry_api = None
        if not args.no_registry:
            if not args.admin_user or not args.admin_password_file or not args.gateway_credential_file:
                parser.error('automatic registration and messages require local admin and gateway credential files')
            admin_password = bus.read_secret(args.admin_password_file)
            gateway_password = bus.read_secret(args.gateway_credential_file)
            management_api = bus.Management(args.admin_user, admin_password, args.management_port)
            bus.verify_message_gateway(management_api)
            publisher = PikaMessagePublisher(gateway_password, port=args.amqp_port)
            registry_api = RegistryAPI(args.username, password, args.host, args.amqp_port,
                                       management_api=management_api, state_file=args.registry_state_file,
                                       message_publisher=publisher)
    except (bus.BrokerError, StateError, OSError, ImportError) as error:
        parser.error(str(error))
    try:
        with ThreadingHTTPServer((args.bind, args.port),
                                 handler_for(args.host, args.amqp_port, args.username, password,
                                             args.agent_id, registry_api)) as server:
            print(f'Shared discovery listening on {args.bind}:{args.port}', flush=True)
            server.serve_forever()
    except KeyboardInterrupt:
        pass
    return 0


if __name__ == '__main__':
    sys.exit(main())
