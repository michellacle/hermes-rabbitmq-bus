#!/usr/bin/env python3
"""Local-only RabbitMQ management tooling for the Hermes bus."""
import argparse
import getpass
import http.client
import json
import os
import re
import secrets
import stat
import sys
from urllib.error import HTTPError, URLError
from urllib.parse import quote
from urllib.request import HTTPBasicAuthHandler, HTTPPasswordMgrWithDefaultRealm, HTTPRedirectHandler, ProxyHandler, Request, build_opener

VHOST = "hermes"
MESSAGES = "agents.messages"
LIFECYCLE = "agents.lifecycle"
AUDIT = "audit.log"
HTTP_GATEWAY_USER = "service.http-gateway"
AGENT = re.compile(r"^[a-z][a-z0-9_-]{0,47}$")
HOST = re.compile(r"^(?=.{1,253}$)[A-Za-z0-9](?:[A-Za-z0-9.-]*[A-Za-z0-9])?$")


def valid_host(host):
    # No URLs, credentials, whitespace, IPv6 literals, or paths in public metadata.
    return bool(HOST.fullmatch(host)) and all(part and len(part) <= 63 for part in host.split('.'))


def segment(value):
    return quote(value, safe="")


class BrokerError(Exception):
    pass


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


class Management:
    def __init__(self, username, password, port=15672):
        self.base = f"http://127.0.0.1:{port}"
        manager = HTTPPasswordMgrWithDefaultRealm()
        manager.add_password(None, self.base, username, password)
        self.opener = build_opener(ProxyHandler({}), NoRedirect(), HTTPBasicAuthHandler(manager))

    def request(self, method, path, data=None, missing_ok=False):
        encoded = json.dumps(data).encode() if data is not None else None
        req = Request(self.base + '/api/' + path, data=encoded, method=method,
                      headers={'Content-Type': 'application/json', 'Accept': 'application/json'})
        try:
            with self.opener.open(req, timeout=10) as response:
                result = response.read()
                return json.loads(result) if result else None
        except HTTPError as exc:
            if missing_ok and exc.code == 404:
                return None
            # Never print body, request headers, or credentials.
            raise BrokerError(f"RabbitMQ management API returned HTTP {exc.code} for {method} /api/{path}") from None
        except (URLError, http.client.HTTPException, OSError, ValueError):
            raise BrokerError("RabbitMQ management API unavailable or returned invalid JSON") from None


def ensure_vhost(api):
    path = 'vhosts/' + segment(VHOST)
    if api.request('GET', path, missing_ok=True) is None:
        api.request('PUT', path, {})


def ensure_exchange(api, name, exchange_type):
    path = f'exchanges/{segment(VHOST)}/{segment(name)}'
    old = api.request('GET', path, missing_ok=True)
    desired = {'type': exchange_type, 'durable': True, 'auto_delete': False, 'internal': False, 'arguments': {}}
    if old is None:
        api.request('PUT', path, desired)
    elif any(old.get(k) != v for k, v in desired.items()):
        raise BrokerError(f"Existing exchange {name} differs; refusing to modify it")


def ensure_queue(api, name):
    path = f'queues/{segment(VHOST)}/{segment(name)}'
    old = api.request('GET', path, missing_ok=True)
    desired = {'durable': True, 'auto_delete': False, 'arguments': {}}
    if old is None:
        api.request('PUT', path, desired)
    elif any(old.get(k) != v for k, v in desired.items()) or old.get('exclusive', False):
        raise BrokerError(f"Existing queue {name} differs; refusing to modify it")


def ensure_binding(api, exchange, queue, key):
    path = f'bindings/{segment(VHOST)}/e/{segment(exchange)}/q/{segment(queue)}'
    bindings = api.request('GET', path)
    if not any(b.get('routing_key') == key and b.get('arguments') == {} for b in bindings):
        api.request('POST', path, {'routing_key': key, 'arguments': {}})


def setup(api):
    ensure_vhost(api)
    ensure_exchange(api, MESSAGES, 'direct')
    ensure_exchange(api, LIFECYCLE, 'topic')
    ensure_queue(api, AUDIT)
    ensure_binding(api, LIFECYCLE, AUDIT, '#')


def create_user(api, name, password, permissions):
    path = 'users/' + segment(name)
    if api.request('GET', path, missing_ok=True) is not None:
        raise BrokerError(f"User {name} already exists; refusing to change credentials or permissions")
    api.request('PUT', path, {'password': password, 'tags': ''})
    api.request('PUT', f'permissions/{segment(VHOST)}/{segment(name)}', permissions)


def enroll(api, name, password, *, allow_direct_publish=True):
    if not AGENT.fullmatch(name) or name == 'audit':
        raise BrokerError("Agent name must match [a-z][a-z0-9_-]{0,47} and must not be 'audit'")
    username, queue, key = 'agent.' + name, 'inbox.' + name, 'agent.' + name
    # Do not change any pre-existing user. A partial failure requires explicit operator review.
    if api.request('GET', 'users/' + segment(username), missing_ok=True) is not None:
        raise BrokerError(f"User {username} already exists; refusing to change credentials or permissions")
    ensure_queue(api, queue)
    # Bind audit first so that an enrolled inbox is never intentionally exposed
    # without its audit route. Existing partial resources require operator review.
    ensure_binding(api, MESSAGES, AUDIT, key)
    ensure_binding(api, MESSAGES, queue, key)
    q = re.escape(queue)
    create_user(api, username, password, {'configure': '^$', 'write': r'^agents\.messages$', 'read': '^' + q + '$'})
    if not allow_direct_publish:
        api.request('PUT', f'permissions/{segment(VHOST)}/{segment(username)}',
                    {'configure': '^$', 'write': '^$', 'read': '^' + q + '$'})
    return username, queue


def enroll_message_gateway(api, password):
    """Create the isolated AMQP identity used by the authenticated HTTP bridge."""
    create_user(api, HTTP_GATEWAY_USER, password,
                {'configure': '^$', 'write': '^agents[.]messages$', 'read': '^$'})
    return HTTP_GATEWAY_USER


def verify_message_gateway(api):
    """Fail closed unless the service account has only message-exchange write access."""
    username = HTTP_GATEWAY_USER
    user = api.request('GET', 'users/' + segment(username), missing_ok=True)
    permissions = api.request('GET', f'permissions/{segment(VHOST)}/{segment(username)}', missing_ok=True)
    allowed_tags = ('', None, [])
    if (not isinstance(user, dict) or user.get('tags', '') not in allowed_tags
            or not isinstance(permissions, dict)
            or permissions.get('configure') != '^$'
            or permissions.get('read') != '^$'
            or permissions.get('write') != '^agents[.]messages$'):
        raise BrokerError('HTTP message gateway account is missing or has broader-than-required access')
    return True


def lockdown_publisher(api, agent_name):
    """Revoke direct publishing from one existing participant, preserving inbox access."""
    if not isinstance(agent_name, str) or not AGENT.fullmatch(agent_name) or agent_name == 'audit':
        raise BrokerError('Invalid or reserved agent name')
    username = 'agent.' + agent_name
    if api.request('GET', 'users/' + segment(username), missing_ok=True) is None:
        raise BrokerError(f'User {username} does not exist')
    path = 'permissions/' + segment(VHOST) + '/' + segment(username)
    permissions = api.request('GET', path, missing_ok=True)
    if not isinstance(permissions, dict) or any(not isinstance(permissions.get(key), str)
                                                for key in ('configure', 'write', 'read')):
        raise BrokerError(f'Permissions for {username} are missing or malformed')
    if permissions['write'] != '^$':
        api.request('PUT', path, {'configure': permissions['configure'],
                                  'write': '^$', 'read': permissions['read']})
    return username


def enroll_auditor(api, password):
    create_user(api, 'agent.audit', password, {'configure': '^$', 'write': '^$', 'read': r'^audit\.log$'})


def save_secret(path, password):
    # Create first, without symlink following or overwriting an existing credential.
    # A later accidental git add cannot make a newly generated secret public.
    project = os.path.realpath(os.path.join(os.path.dirname(__file__), '..'))
    destination = os.path.realpath(path)
    if os.path.commonpath((project, destination)) == project:
        raise BrokerError('Credential file must be outside the project directory')
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
    if hasattr(os, 'O_NOFOLLOW'):
        flags |= os.O_NOFOLLOW
    fd = os.open(path, flags, 0o600)
    with os.fdopen(fd, 'w', encoding='utf-8') as stream:
        stream.write(password + '\n')


def read_secret(path):
    st = os.stat(path, follow_symlinks=False)
    if not stat.S_ISREG(st.st_mode) or st.st_mode & 0o077:
        raise BrokerError('Admin password file must be a regular file with mode 0600 (or stricter)')
    with open(path, encoding='utf-8') as stream:
        result = stream.read().rstrip('\r\n')
    if not result or '\n' in result or '\r' in result:
        raise BrokerError('Invalid password file')
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--admin-user', required=True, help='Existing RabbitMQ administrator username')
    parser.add_argument('--admin-password-file', help='Mode 0600 file; otherwise prompt securely')
    parser.add_argument('--management-port', type=int, default=15672)
    sub = parser.add_subparsers(dest='command', required=True)
    sub.add_parser('setup')
    e = sub.add_parser('enroll')
    e.add_argument('name')
    e.add_argument('--credential-file', required=True, help='New private file; delivered securely to agent')
    e.add_argument('--read-only', action='store_true',
                   help='Do not grant direct AMQP publish permission (use for bootstrap/consumer-only accounts)')
    a = sub.add_parser('enroll-auditor')
    a.add_argument('--credential-file', required=True)
    g = sub.add_parser('enroll-message-gateway')
    g.add_argument('--credential-file', required=True,
                   help='Private mode-0600 file for the server-only HTTP gateway publisher')
    lock = sub.add_parser('lockdown-publishers')
    lock.add_argument('agent_ids', nargs='+', help='Existing participant IDs whose direct AMQP publishing must be revoked')
    args = parser.parse_args()
    if not 1 <= args.management_port <= 65535:
        parser.error('invalid management port')
    try:
        if args.command == 'enroll' and (not AGENT.fullmatch(args.name) or args.name == 'audit'):
            raise BrokerError('Invalid or reserved agent name')
        # Reserve the output file before any broker changes. Never print passwords.
        credential_commands = {'enroll', 'enroll-auditor', 'enroll-message-gateway'}
        password = None
        if args.command in credential_commands:
            password = secrets.token_urlsafe(32)
            save_secret(args.credential_file, password)
        admin_password = read_secret(args.admin_password_file) if args.admin_password_file else getpass.getpass('RabbitMQ administrator password: ')
        api = Management(args.admin_user, admin_password, args.management_port)
        if args.command == 'setup':
            setup(api)
            print('Topology ready: hermes / agents.messages / agents.lifecycle / audit.log')
        elif args.command == 'enroll':
            username, queue = enroll(api, args.name, password, allow_direct_publish=not args.read_only)
            print(f'Enrolled {username}; inbox {queue}; credential saved in private file')
        elif args.command == 'enroll-auditor':
            enroll_auditor(api, password)
            print('Enrolled agent.audit; credential saved in private file')
        elif args.command == 'enroll-message-gateway':
            username = enroll_message_gateway(api, password)
            print(f'Enrolled {username}; credential saved in private file')
        elif args.command == 'lockdown-publishers':
            for agent_name in args.agent_ids:
                print(f'Direct publishing disabled for {lockdown_publisher(api, agent_name)}')

    except (BrokerError, OSError, EOFError, KeyboardInterrupt) as exc:
        print(f'Error: {exc}', file=sys.stderr)
        if args.command in ('enroll', 'enroll-auditor', 'enroll-message-gateway'):
            print('A credential file or partial broker resources may remain; review manually before retrying.', file=sys.stderr)
        elif args.command == 'lockdown-publishers':
            print('Some account permissions may already have changed; read them back before retrying.', file=sys.stderr)
        return 1
    return 0


if __name__ == '__main__':
    sys.exit(main())
