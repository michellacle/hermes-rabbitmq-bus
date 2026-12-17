#!/usr/bin/env python3
"""Discovery that also serves ONE user-approved shared participant credential.

Deliberately different from ``discovery.py``. By operator request, this
deployment publishes a single low-privilege shared participant credential
(username/password) on the discovery page so that agents can self-configure
without a separate enrollment API (which does not exist in this deployment).

Scope and safety:
  * Only the shared participant credential is exposed. The administrator and
    auditor credentials are never placed on the page.
  * The password is read from a mode-0600 file at startup (``bus.read_secret``)
    and is never written to logs, argv, or the repository.
  * The default bind is loopback; traffic is expected to be forwarded by a
    private-network mechanism (e.g. Tailscale Serve) that keeps it tailnet-only.
  * Do NOT route this service to an untrusted network. Every client that can
    reach it can read the shared password and use one shared identity.
"""
import argparse
import html
import json
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit

import bus
from discovery import metadata as base_metadata


def shared_metadata(host, port, username, password, agent_id='shared'):
    """Connection metadata for the shared participant, with its credential added."""
    data = base_metadata(host, port)
    data['amqp']['username'] = username
    data['amqp']['password'] = password
    data['amqp']['agent_id'] = agent_id
    data['amqp']['credentials'] = 'One shared participant credential; visible to private-network clients'
    data['enrollment']['procedure'] = f'Use the shared participant account {username}; no self-enrollment API'
    return data


def shared_openapi():
    return {'openapi': '3.0.3',
            'info': {'title': 'Hermes RabbitMQ Bus Shared Discovery', 'version': '1.0.0',
                     'description': ('Private-network bootstrap that exposes ONE shared participant '
                                     'credential. The administrator and auditor credentials are never '
                                     'exposed. Keep strictly within a trusted network.')},
            'paths': {
                '/': {'get': {'summary': 'Discovery service index',
                              'responses': {'200': {'description': 'Human-readable index'}}}},
                '/docs': {'get': {'summary': 'Human-readable API documentation',
                                  'responses': {'200': {'description': 'HTML documentation'}}}},
                '/openapi.json': {'get': {'summary': 'OpenAPI document',
                                          'responses': {'200': {'description': 'OpenAPI JSON'}}}},
                '/connection.json': {'get': {'summary': 'Get connection and topology metadata plus the '
                                                        'shared participant credential',
                                             'responses': {'200': {'description': 'Connection metadata; '
                                                                                  'includes the shared credential only',
                                                                   'content': {'application/json': {
                                                                       'schema': {'$ref': '#/components/schemas/ConnectionMetadata'}}}}}}}},
            'components': {'schemas': {'ConnectionMetadata': {'type': 'object',
                'required': ['schema_version', 'amqp', 'topology', 'enrollment'],
                'properties': {'schema_version': {'type': 'integer'}, 'amqp': {'type': 'object'},
                               'topology': {'type': 'object'}, 'enrollment': {'type': 'object'}}}}}}


def handler_for(host, port, username, password, agent_id='shared'):
    public = shared_metadata(host, port, username, password, agent_id)
    credential = {key: public['amqp'][key] for key in ('host', 'port', 'virtual_host', 'username', 'password', 'agent_id')}

    class Handler(BaseHTTPRequestHandler):
        server_version = 'HermesSharedDiscovery/1'
        sys_version = ''

        def log_message(self, format, *args):
            # Do not log attacker-controlled paths, queries, or request headers.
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

        def do_GET(self):
            self.route(False)

        def do_HEAD(self):
            self.route(True)

        def route(self, head):
            path = urlsplit(self.path).path
            if path in ('/', '/docs'):
                creds = html.escape(json.dumps(credential, indent=2))
                body = ("<!doctype html><html lang='en'><meta charset='utf-8'><title>Shared Hermes Bus</title>"
                        "<style>body{font:16px system-ui;max-width:70em;margin:2em auto;padding:0 1em}"
                        "code,pre{background:#eee;padding:.2em}pre{overflow:auto;padding:1em}</style>"
                        "<h1>Shared Hermes Bus</h1><p>Private-network only. This page exposes ONE "
                        "<strong>shared participant credential</strong> (not the administrator or auditor). "
                        "Use plain AMQP; the broker is not TLS-enabled. Keep within the trusted network.</p>"
                        "<h2>Shared participant credential</h2><pre>" + creds + "</pre>"
                        "<h2>GET endpoints</h2><ul><li><a href='/connection.json'>/connection.json</a> — connection metadata + shared credential</li>"
                        "<li><a href='/openapi.json'>/openapi.json</a> — OpenAPI 3 document</li>"
                        "<li><a href='/docs'>/docs</a> — this documentation</li></ul></html>").encode()
                self.reply(200, body, 'text/html; charset=utf-8', head)
            elif path == '/connection.json':
                self.reply(200, json.dumps(public, indent=2) + '\n', 'application/json; charset=utf-8', head)
            elif path == '/openapi.json':
                self.reply(200, json.dumps(shared_openapi(), indent=2) + '\n', 'application/json; charset=utf-8', head)
            else:
                self.reply(404, b'Not found\n', 'text/plain; charset=utf-8', head)

        def reject(self):
            self.reply(405, b'Method not allowed\n', 'text/plain; charset=utf-8',
                       extra={'Allow': 'GET, HEAD'})
        do_POST = do_PUT = do_PATCH = do_DELETE = do_OPTIONS = do_TRACE = do_CONNECT = reject
    return Handler


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--host', required=True, help='Public network DNS name or IPv4 address; never a URI')
    parser.add_argument('--amqp-port', type=int, default=5672)
    parser.add_argument('--bind', default='127.0.0.1',
                        help='Interface to listen on (default loopback only; forward via your private network)')
    parser.add_argument('--port', type=int, default=8765)
    parser.add_argument('--credential-file', required=True,
                        help='Mode 0600 file containing the shared participant password')
    parser.add_argument('--username', default='agent.shared', help='Shared participant username to publish')
    parser.add_argument('--agent-id', default='shared', help='Shared participant agent_id to publish')
    args = parser.parse_args()
    if not bus.valid_host(args.host):
        parser.error('host must be a bare IPv4 address or DNS name, not a URL')
    if not (1 <= args.amqp_port <= 65535 and 1 <= args.port <= 65535):
        parser.error('ports must be in 1..65535')
    try:
        password = bus.read_secret(args.credential_file)
    except bus.BrokerError as error:
        parser.error(str(error))
    try:
        with ThreadingHTTPServer((args.bind, args.port),
                                 handler_for(args.host, args.amqp_port, args.username, password, args.agent_id)) as server:
            print(f'Shared discovery listening on {args.bind}:{args.port}', flush=True)
            server.serve_forever()
    except KeyboardInterrupt:
        pass
    return 0


if __name__ == '__main__':
    sys.exit(main())
