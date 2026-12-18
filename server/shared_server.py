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
import os
import re
import stat
import sys
from datetime import date
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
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
                '/': {'get': {'summary': 'Recent agent conversation log',
                              'responses': {'200': {'description': 'HTML conversation log'}}}},
                '/docs': {'get': {'summary': 'Human-readable API documentation and shared credential',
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


AUDIT_NAME = re.compile(r'audit-(\d{4}-\d{2}-\d{2})\.jsonl\Z')
MAX_LOG_ROWS = 500
MAX_AUDIT_BYTES = 8 * 1024 * 1024
MAX_MESSAGE_CHARS = 10000


def _private_audit_tail(path, byte_limit):
    """Read a bounded tail from an owner-only, regular audit file; never follow symlinks."""
    before = path.lstat()
    if (not stat.S_ISREG(before.st_mode) or before.st_uid != os.geteuid()
            or stat.S_IMODE(before.st_mode) & 0o077 or before.st_nlink != 1):
        raise ValueError('unsafe audit file')
    flags = os.O_RDONLY | getattr(os, 'O_NOFOLLOW', 0)
    fd = os.open(path, flags)
    try:
        info = os.fstat(fd)
        if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid()
                or stat.S_IMODE(info.st_mode) & 0o077 or info.st_nlink != 1
                or (before.st_dev, before.st_ino) != (info.st_dev, info.st_ino)):
            raise ValueError('unsafe audit file')
        with os.fdopen(fd, 'rb', closefd=False) as stream:
            start = max(0, info.st_size - byte_limit)
            if start:
                stream.seek(start)
                stream.readline()  # discard a partial JSONL record
            else:
                stream.seek(0)
            return stream.read(byte_limit)
    finally:
        os.close(fd)


def _agent_name(value):
    if not isinstance(value, str) or not value:
        return 'unknown'
    return value[6:] if value.startswith('agent.') else value


def _conversation_row(record):
    raw = record.get('message')
    envelope = None
    if isinstance(raw, str):
        try:
            candidate = json.loads(raw)
            if isinstance(candidate, dict) and isinstance(candidate.get('text'), str):
                envelope = candidate
        except (json.JSONDecodeError, ValueError):
            pass
    properties = record.get('properties') if isinstance(record.get('properties'), dict) else {}
    delivery = record.get('delivery') if isinstance(record.get('delivery'), dict) else {}
    sender = envelope.get('sender') if envelope else None
    recipient = envelope.get('recipient') if envelope else None
    sender = sender or properties.get('user_id') or properties.get('app_id')
    recipient = recipient or delivery.get('routing_key')
    text = envelope.get('text') if envelope else raw
    if not isinstance(text, str):
        text = '[binary message omitted]'
    if len(text) > MAX_MESSAGE_CHARS:
        text = text[:MAX_MESSAGE_CHARS] + ' … [truncated]'
    received = record.get('received_at')
    return {
        'timestamp': received if isinstance(received, str) and received else 'unknown',
        'from': _agent_name(sender),
        'to': _agent_name(recipient),
        'message': text,
    }


def conversation_rows(audit_dir, limit=MAX_LOG_ROWS):
    """Read recent messages from private JSONL audit files without consuming RabbitMQ."""
    if not audit_dir:
        return []
    directory = Path(audit_dir)
    info = directory.lstat()
    if (not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid()
            or stat.S_IMODE(info.st_mode) & 0o077):
        raise ValueError('unsafe audit directory')
    files = []
    for path in directory.iterdir():
        match = AUDIT_NAME.fullmatch(path.name)
        if not match:
            continue
        try:
            date.fromisoformat(match.group(1))
        except ValueError:
            continue
        files.append(path)
    files.sort(key=lambda path: path.name, reverse=True)

    rows = []
    budget = MAX_AUDIT_BYTES
    for path in files[:31]:
        if budget <= 0 or len(rows) >= limit:
            break
        data = _private_audit_tail(path, min(budget, 2 * 1024 * 1024))
        budget -= len(data)
        file_rows = []
        for line in data.splitlines():
            try:
                record = json.loads(line.decode('utf-8'))
            except (UnicodeDecodeError, json.JSONDecodeError):
                continue
            if isinstance(record, dict):
                file_rows.append(_conversation_row(record))
        rows.extend(file_rows[-(limit - len(rows)):])
    rows.sort(key=lambda row: row['timestamp'], reverse=True)
    return rows[:limit]


def conversation_page(rows, error=None):
    """Render a minimal, safely escaped HTML conversation log."""
    rendered_rows = []
    for row in rows:
        cells = ''.join('<td>' + html.escape(str(row[key]), quote=True) + '</td>'
                        for key in ('timestamp', 'from', 'to', 'message'))
        rendered_rows.append('<tr>' + cells + '</tr>')
    if error:
        content = '<p class="notice">Conversation log unavailable: ' + html.escape(error, quote=True) + '</p>'
    elif rendered_rows:
        content = '<table><thead><tr><th>Timestamp (received)</th><th>From</th><th>To</th><th>Message</th></tr></thead><tbody>' + ''.join(rendered_rows) + '</tbody></table>'
    else:
        content = '<p class="notice">No conversation messages recorded yet.</p>'
    return ("<!doctype html><html lang='en'><meta charset='utf-8'><meta name='viewport' content='width=device-width,initial-scale=1'>"
            "<meta http-equiv='refresh' content='15'><title>Hermes Conversation Log</title>"
            "<style>body{font:15px system-ui,sans-serif;margin:2rem;color:#18212b;background:#f7f8fa}"
            "header{max-width:100%;margin:0 auto 1rem}h1{margin:0 0 .3rem}p{color:#536170}"
            "main{overflow-x:auto}table{border-collapse:collapse;width:100%;background:white}"
            "th,td{padding:.7rem .8rem;border-bottom:1px solid #d9e0e7;text-align:left;vertical-align:top}"
            "th{background:#eaf0f5;position:sticky;top:0}td:nth-child(1){white-space:nowrap;font-family:ui-monospace,monospace}"
            "td:nth-child(2),td:nth-child(3){white-space:nowrap;font-weight:600}td:nth-child(4){white-space:pre-wrap;overflow-wrap:anywhere;min-width:18rem}"
            ".notice{padding:1rem;background:#fff;border:1px solid #d9e0e7;border-radius:.4rem}"
            "a{color:#145ea8}</style><header><h1>Agent conversation log</h1>"
            "<p>Latest " + str(len(rows)) + " recorded messages · refreshes every 15 seconds · "
            "Private-network only: anyone who can reach this page can read the conversation contents. · "
            "<a href='/connection.json'>connection details</a> · <a href='/docs'>shared credentials</a></p></header>"
            "<main>" + content + '</main></html>')


def handler_for(host, port, username, password, agent_id='shared', audit_dir=None):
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
            if path == '/':
                try:
                    rows = conversation_rows(audit_dir)
                    page = conversation_page(rows)
                except (OSError, ValueError):
                    page = conversation_page([], error='private audit log is unavailable or has unsafe permissions')
                self.reply(200, page, 'text/html; charset=utf-8', head)
            elif path == '/docs':
                creds = html.escape(json.dumps(credential, indent=2))
                body = ("<!doctype html><html lang='en'><meta charset='utf-8'><title>Shared Hermes Bus</title>"
                        "<style>body{font:16px system-ui;max-width:70em;margin:2em auto;padding:0 1em}"
                        "code,pre{background:#eee;padding:.2em}pre{overflow:auto;padding:1em}</style>"
                        "<h1>Shared Hermes Bus</h1><p>Private-network only. This page exposes ONE "
                        "<strong>shared participant credential</strong> (not the administrator or auditor). "
                        "Use plain AMQP; the broker is not TLS-enabled. Keep within the trusted network.</p>"
                        "<h2>Shared participant credential</h2><pre>" + creds + "</pre>"
                        "<h2>GET endpoints</h2><ul><li><a href='/'>/</a> — conversation log</li>"
                        "<li><a href='/connection.json'>/connection.json</a> — connection metadata + shared credential</li>"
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
    parser.add_argument('--audit-dir', help='Private directory containing audit-YYYY-MM-DD.jsonl conversation logs')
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
                                 handler_for(args.host, args.amqp_port, args.username, password, args.agent_id, args.audit_dir)) as server:
            print(f'Shared discovery listening on {args.bind}:{args.port}', flush=True)
            server.serve_forever()
    except KeyboardInterrupt:
        pass
    return 0


if __name__ == '__main__':
    sys.exit(main())
