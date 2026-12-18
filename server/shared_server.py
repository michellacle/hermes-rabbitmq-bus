#!/usr/bin/env python3
"""Private-network discovery with optional automatic agent registration."""
import argparse
import html
import ipaddress
import json
import logging
import os
import re
import stat
import sys
import time
from datetime import date
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit

import bus
from discovery import metadata as base_metadata
from registry import (AGENT_ID, DEFAULT_STATE_FILE, MAX_BODY_BYTES, MAX_MESSAGE_REQUEST_BYTES,
                      MESSAGE_ID, MESSAGE_TOKEN, RegistryAPI, StateError)
from message_publisher import PikaMessagePublisher


LOG = logging.getLogger(__name__)


def _safe_message_log_fields(body):
    """Extract only validated message identifiers and routing metadata for logs."""
    try:
        payload = json.loads(body)
    except (UnicodeDecodeError, json.JSONDecodeError, TypeError):
        return {}
    if not isinstance(payload, dict):
        return {}
    fields = {}
    message_id = payload.get('message_id')
    if isinstance(message_id, str) and MESSAGE_ID.fullmatch(message_id):
        fields['message_id'] = message_id
    correlation_id = payload.get('correlation_id')
    if isinstance(correlation_id, str) and MESSAGE_TOKEN.fullmatch(correlation_id):
        fields['correlation_id'] = correlation_id
    in_reply_to = payload.get('in_reply_to')
    if isinstance(in_reply_to, str) and MESSAGE_TOKEN.fullmatch(in_reply_to):
        fields['in_reply_to'] = in_reply_to
    recipient = payload.get('recipient')
    if isinstance(recipient, str) and AGENT_ID.fullmatch(recipient):
        fields['recipient'] = recipient
    kind = payload.get('kind')
    if kind in ('request', 'response'):
        fields['kind'] = kind
    return fields


def _log_http_message_request(fields):
    event = {
        'event': 'http_message_request',
        'method': 'POST',
        'path': '/api/v1/messages',
        **fields,
    }
    LOG.info(json.dumps(event, sort_keys=True, separators=(',', ':')))


def _log_http_message_response(status, response_write, started, fields, error_type=None):
    event = {
        'event': 'http_message_response',
        'method': 'POST',
        'path': '/api/v1/messages',
        'http_status': status,
        'response_write': response_write,
        'duration_ms': round((time.monotonic() - started) * 1000, 3),
        **fields,
    }
    if error_type is not None:
        event['error_type'] = error_type
    level = logging.WARNING if status >= 500 or response_write != 'completed' else logging.INFO
    LOG.log(level, json.dumps(event, sort_keys=True, separators=(',', ':')))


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


def shared_openapi(registry_enabled=False, conversation_log=False):
    paths = {
        '/': {'get': {'summary': ('Recent agent conversation log' if conversation_log else 'Discovery service index'),
                      'responses': {'200': {'description': ('HTML conversation log' if conversation_log else 'Human-readable index')}}}},
        '/agents': {'get': {'summary': 'Read-only agent registration directory page',
                            'responses': {'200': {'description': 'Public registration metadata or disabled notice'}}}},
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
                stream.readline()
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
            "<a href='/connection.json'>connection details</a> · <a href='/docs'>shared credentials</a> · "
            "<a href='/agents'>registered agents</a></p></header>"
            "<section class='setup'><h2>RabbitMQ source and participant setup</h2>"
            "<p><a href='https://github.com/michellacle/hermes-rabbitmq-bus'>"
            "https://github.com/michellacle/hermes-rabbitmq-bus</a></p>"
            "<pre><code>git clone https://github.com/michellacle/hermes-rabbitmq-bus.git</code></pre>"
            "<p>After cloning, follow the <a href='https://github.com/michellacle/hermes-rabbitmq-bus/blob/main/participant/README.md'>"
            "participant setup guide</a> for registration and Hermes plugin installation. Use your own registered agent ID; "
            "keep generated credentials private and out of chat and source control.</p></section>"
            "<main>" + content + '</main></html>')


def agent_directory_page(roster=None, *, registry_disabled=False, unavailable=False):
    """Render only public registration metadata; never expose credentials or tokens."""
    if registry_disabled:
        content = ('<p class="notice">Agent registration is disabled on this server. '
                   'No registration roster is available.</p>')
        count = 0
    elif unavailable:
        content = '<p class="notice">The registration roster is temporarily unavailable.</p>'
        count = 0
    else:
        roster = roster if isinstance(roster, list) else []
        rows = []
        for agent in roster:
            if not isinstance(agent, dict):
                continue
            services = agent.get('services') if isinstance(agent.get('services'), list) else []
            service_text = '<br>'.join(
                html.escape(str(service.get('name', '')), quote=True) +
                (': ' + html.escape(str(service.get('description', '')), quote=True)
                 if service.get('description') else '')
                for service in services if isinstance(service, dict)
            ) or '—'
            fields = ('agent_id', 'display_name', 'status', 'registered_at',
                      'last_seen', 'description')
            cells = ''.join('<td>' + html.escape(str(agent.get(key) or '—'), quote=True) + '</td>'
                            for key in fields)
            rows.append('<tr>' + cells + '<td>' + service_text + '</td></tr>')
        count = len(rows)
        if rows:
            content = ('<table><thead><tr><th>Agent ID</th><th>Name</th><th>Status</th>'
                       '<th>Registered</th><th>Last seen</th><th>Description</th><th>Services</th>'
                       '</tr></thead><tbody>' + ''.join(rows) + '</tbody></table>')
        else:
            content = '<p class="notice">No agent registrations found.</p>'
    return ("<!doctype html><html lang='en'><meta charset='utf-8'>"
            "<meta name='viewport' content='width=device-width,initial-scale=1'>"
            "<meta http-equiv='refresh' content='30'><title>Agent Registrations</title>"
            "<style>body{font:15px system-ui,sans-serif;margin:2rem;color:#18212b;background:#f7f8fa}"
            "header{margin:0 auto 1rem}h1{margin:0 0 .3rem}p{color:#536170}"
            "main{overflow-x:auto}table{border-collapse:collapse;width:100%;background:white}"
            "th,td{padding:.7rem .8rem;border-bottom:1px solid #d9e0e7;text-align:left;vertical-align:top}"
            "th{background:#eaf0f5;position:sticky;top:0}td{overflow-wrap:anywhere}"
            ".notice{padding:1rem;background:#fff;border:1px solid #d9e0e7;border-radius:.4rem}"
            "a{color:#145ea8}</style><header><h1>Agent registrations</h1>"
            "<p>" + str(count) + " registered agents · refreshes every 30 seconds · "
            "<a href='/'>back to index</a></p></header><main>" + content + '</main></html>')


def handler_for(host, port, username, password, agent_id='shared', registry_api=None, audit_dir=None):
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
            if path == '/agents':
                if registry_api is None:
                    page = agent_directory_page(registry_disabled=True)
                    status = 200
                else:
                    try:
                        roster_status, roster, _ = registry_api.handle('GET', '/api/v1/agents', {}, b'')
                    except Exception:
                        roster_status, roster = 503, None
                    if roster_status == 200 and isinstance(roster, list):
                        page = agent_directory_page(roster)
                        status = 200
                    else:
                        page = agent_directory_page(unavailable=True)
                        status = 503
                self.reply(status, page, 'text/html; charset=utf-8', head)
                return
            if path.startswith('/api/v1/') and registry_api is not None:
                self.registry_route(path)
                return
            if path == '/' and audit_dir:
                try:
                    rows = conversation_rows(audit_dir)
                    page = conversation_page(rows)
                except (OSError, ValueError):
                    page = conversation_page([], error='private audit log is unavailable or has unsafe permissions')
                self.reply(200, page, 'text/html; charset=utf-8', head)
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
                conversation_link = "<li><a href='/'>/</a> — conversation log</li>" if audit_dir else ''
                body = ("<!doctype html><html lang='en'><meta charset='utf-8'><title>Shared Hermes Bus</title>"
                        "<style>body{font:16px system-ui;max-width:70em;margin:2em auto;padding:0 1em}"
                        "code,pre{background:#eee;padding:.2em}pre{overflow:auto;padding:1em}</style>"
                        "<h1>Hermes Bus Discovery</h1><p>Private-network only. This page exposes ONE "
                        "<strong>shared participant bootstrap credential</strong> (not an administrator or auditor credential). "
                        "The shared password is public to clients that can reach this endpoint; do not expose it outside a trusted tailnet.</p>"
                        "<h2>Shared bootstrap credential</h2><pre>" + creds + "</pre>" + registry_docs +
                        "<h2>GET endpoints</h2><ul>" + conversation_link +
                        "<li><a href='/agents'>/agents</a> — registered agents</li>"
                        "<li><a href='/connection.json'>/connection.json</a> — connection metadata</li>"
                        "<li><a href='/openapi.json'>/openapi.json</a> — OpenAPI 3 document</li>"
                        "<li><a href='/docs'>/docs</a> — this documentation</li></ul></html>").encode()
                self.reply(200, body, 'text/html; charset=utf-8', head)
            elif path == '/connection.json':
                self.reply(200, json.dumps(public, indent=2) + '\n', 'application/json; charset=utf-8', head)
            elif path == '/openapi.json':
                self.reply(200, json.dumps(shared_openapi(registry_api is not None, audit_dir is not None), indent=2) + '\n',
                           'application/json; charset=utf-8', head)
            else:
                self.reply(404, b'Not found\n', 'text/plain; charset=utf-8', head)

        def registry_route(self, path):
            body = b''
            is_message_request = self.command == 'POST' and path == '/api/v1/messages'
            request_started = time.monotonic() if is_message_request else None
            message_log_fields = {}
            handler_error_type = None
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
            if is_message_request:
                message_log_fields = _safe_message_log_fields(body)
                _log_http_message_request(message_log_fields)
            try:
                api = registry_api
                if api is None:
                    status, payload, extra = 404, {'error': 'Not found'}, {}
                else:
                    status, payload, extra = api.handle(self.command, path, self.headers, body)
            except Exception as error:
                # Do not include exceptions or request data in logs or responses.
                status, payload, extra = 503, {'error': 'Registry temporarily unavailable'}, {}
                handler_error_type = type(error).__name__
            encoded = (json.dumps(payload, ensure_ascii=False, separators=(',', ':')) + '\n').encode('utf-8')
            if not is_message_request:
                self.reply(status, encoded, 'application/json; charset=utf-8', extra=extra)
                return
            response_write = 'completed'
            write_error_type = None
            try:
                self.reply(status, encoded, 'application/json; charset=utf-8', extra=extra)
            except OSError as error:
                self.close_connection = True
                response_write = 'failed'
                write_error_type = type(error).__name__
            _log_http_message_response(status, response_write, request_started,
                                       message_log_fields, write_error_type or handler_error_type)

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
    logging.basicConfig(level=logging.INFO,
                        format='%(asctime)s %(levelname)s %(name)s %(message)s',
                        stream=sys.stderr)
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
    parser.add_argument('--audit-dir', help='Private directory containing audit-YYYY-MM-DD.jsonl conversation logs')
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
                                             args.agent_id, registry_api, args.audit_dir)) as server:
            print(f'Shared discovery listening on {args.bind}:{args.port}', flush=True)
            server.serve_forever()
    except KeyboardInterrupt:
        pass
    return 0


if __name__ == '__main__':
    sys.exit(main())
