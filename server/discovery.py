#!/usr/bin/env python3
"""Unauthenticated, strictly read-only LAN discovery; no broker credentials."""
import argparse
import html
import json
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit

from bus import AUDIT, LIFECYCLE, MESSAGES, VHOST, valid_host


def metadata(host, port):
    return {
        'schema_version': 1,
        'amqp': {'protocol': 'AMQP 0-9-1', 'host': host, 'port': port,
                 'virtual_host': VHOST, 'tls': False, 'credentials': 'Obtain privately from the provisioner'},
        'topology': {
            'messages': {'exchange': MESSAGES, 'type': 'direct', 'durable': True,
                         'inbox_queue_template': 'inbox.{agent_id}', 'inbox_routing_key': 'agent.{agent_id}'},
            'lifecycle': {'exchange': LIFECYCLE, 'type': 'topic', 'durable': True,
                          'routing_key': 'application-defined'},
            'audit': {'queue': AUDIT, 'bindings': [
                {'source_exchange': MESSAGES, 'binding_key_template': 'agent.{agent_id}', 'provisioned_per_agent': True},
                {'source_exchange': LIFECYCLE, 'binding_key': '#'}]},
        },
        'enrollment': {'api_available': False, 'procedure': 'Contact the designated provisioner for individual credentials',
                       'identity_template': 'agent.{agent_id}', 'agent_id_pattern': '^[a-z][a-z0-9_-]{0,47}$',
                       'reserved_agent_ids': ['audit']},
    }


def openapi():
    return {'openapi': '3.0.3', 'info': {'title': 'Hermes RabbitMQ Bus Discovery', 'version': '1.0.0',
            'description': 'Unauthenticated read-only bootstrap metadata. Enrollment is performed privately by the operator.'},
            'paths': {
                '/': {'get': {'summary': 'Discovery service index', 'responses': {'200': {'description': 'Human-readable index'}}}},
                '/docs': {'get': {'summary': 'Human-readable API documentation', 'responses': {'200': {'description': 'HTML documentation'}}}},
                '/openapi.json': {'get': {'summary': 'OpenAPI document', 'responses': {'200': {'description': 'OpenAPI JSON'}}}},
                '/connection.json': {'get': {'summary': 'Get sanitized connection and topology metadata',
                  'responses': {'200': {'description': 'Connection metadata; never credentials',
                                       'content': {'application/json': {'schema': {'$ref': '#/components/schemas/ConnectionMetadata'}}}}}}}},
            'components': {'schemas': {'ConnectionMetadata': {'type': 'object',
                'required': ['schema_version', 'amqp', 'topology', 'enrollment'],
                'properties': {'schema_version': {'type': 'integer'}, 'amqp': {'type': 'object'},
                               'topology': {'type': 'object'}, 'enrollment': {'type': 'object'}}}}}}


def handler_for(host, port):
    public = metadata(host, port)
    class Handler(BaseHTTPRequestHandler):
        server_version = 'HermesDiscovery/1'
        sys_version = ''

        def log_message(self, format, *args):
            # Do not log attacker-controlled paths, queries, or request headers.
            pass

        def reply(self, status, body, content_type, head=False, extra=None):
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
                example = html.escape(json.dumps(public, indent=2))
                body = ("<!doctype html><html lang='en'><meta charset='utf-8'><title>Hermes Bus API</title>"
                        "<style>body{font:16px system-ui;max-width:70em;margin:2em auto;padding:0 1em}"
                        "code,pre{background:#eee;padding:.2em}pre{overflow:auto;padding:1em}</style>"
                        "<h1>Hermes Bus Discovery API</h1><p>Read-only, unauthenticated LAN bootstrap. "
                        "Credentials are distributed privately; enrollment is not exposed over HTTP.</p>"
                        "<h2>GET endpoints</h2><ul><li><a href='/connection.json'>/connection.json</a> — connection metadata</li>"
                        "<li><a href='/openapi.json'>/openapi.json</a> — OpenAPI 3 document</li>"
                        "<li><a href='/docs'>/docs</a> — this documentation</li></ul>"
                        "<h2>Connection metadata example</h2><pre>" + example + "</pre></html>").encode()
                self.reply(200, body, 'text/html; charset=utf-8', head)
            elif path in ('/connection.json', '/openapi.json'):
                body = json.dumps(public if path == '/connection.json' else openapi(), indent=2).encode() + b'\n'
                self.reply(200, body, 'application/json; charset=utf-8', head)
            else:
                self.reply(404, b'Not found\n', 'text/plain; charset=utf-8', head)

        def reject(self):
            self.reply(405, b'Method not allowed\n', 'text/plain; charset=utf-8', extra={'Allow': 'GET, HEAD'})
        do_POST = do_PUT = do_PATCH = do_DELETE = do_OPTIONS = do_TRACE = do_CONNECT = reject
    return Handler


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--host', required=True, help='Public LAN DNS name or IPv4 address; never a URI')
    parser.add_argument('--amqp-port', type=int, default=5672)
    parser.add_argument('--bind', default='0.0.0.0', help='Interface to listen on (default all IPv4 interfaces)')
    parser.add_argument('--port', type=int, default=8765)
    args = parser.parse_args()
    if not valid_host(args.host):
        parser.error('host must be a bare IPv4 address or DNS name, not a URL')
    if not (1 <= args.amqp_port <= 65535 and 1 <= args.port <= 65535):
        parser.error('ports must be in 1..65535')
    try:
        with ThreadingHTTPServer((args.bind, args.port), handler_for(args.host, args.amqp_port)) as server:
            print(f'Discovery listening on {args.bind}:{args.port}', flush=True)
            server.serve_forever()
    except KeyboardInterrupt:
        pass
    return 0


if __name__ == '__main__':
    sys.exit(main())
