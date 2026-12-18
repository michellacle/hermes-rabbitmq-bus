#!/usr/bin/env python3
"""Private, automatically provisioned agent registration and discovery."""
import base64
import binascii
from contextlib import contextmanager
from datetime import datetime, timezone
import fcntl
import hashlib
import hmac
import json
import logging
import os
from pathlib import Path
import re
import secrets
import stat
import time
import unicodedata
import uuid

import bus
from bus import VHOST, valid_host

DEFAULT_STATE_FILE = str(Path.home() / '.hermes' / 'rabbitmq-bus' / 'registry.json')
AGENT_ID = re.compile(r'^[a-z][a-z0-9_-]{0,47}$')
SERVICE_NAME = re.compile(r'^[a-z][a-z0-9_-]{0,47}$')
REGISTRATION_ID = re.compile(r'^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$')
BEARER_TOKEN = re.compile(r'^[A-Za-z0-9_-]+$')
MAX_BODY_BYTES = 32 * 1024
MAX_MESSAGE_REQUEST_BYTES = 300 * 1024
MAX_MESSAGE_BYTES = 256 * 1024
MESSAGE_ID = re.compile(r'^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$')
MESSAGE_TOKEN = re.compile(r'^[!-~]{1,128}$')
MAX_PENDING = 128
PENDING_TTL_SECONDS = 7 * 24 * 60 * 60
PRESENCE_ONLINE_SECONDS = 120
RESERVED_AGENT_IDS = {'audit', 'shared'}
LOG = logging.getLogger(__name__)


def _log_message_publish(message, outcome, http_status, started, error_type=None):
    """Log safe publish metadata only; message text and credentials stay private."""
    event = {
        'event': 'message_publish',
        'outcome': outcome,
        'http_status': http_status,
        'message_id': message['message_id'],
        'correlation_id': message['correlation_id'],
        'sender': message['sender'],
        'recipient': message['recipient'],
        'kind': message['kind'],
        'duration_ms': round((time.monotonic() - started) * 1000, 3),
    }
    if message.get('in_reply_to') is not None:
        event['in_reply_to'] = message['in_reply_to']
    if error_type is not None:
        event['error_type'] = error_type
    level = logging.INFO if outcome == 'broker_confirmed' else logging.WARNING
    LOG.log(level, json.dumps(event, sort_keys=True, separators=(',', ':')))


class RegistryError(Exception):
    """Expected registry failure with a safe HTTP status and message."""

    def __init__(self, status, message, headers=None):
        super().__init__(message)
        self.status = status
        self.message = message
        self.headers = headers or {}


class StateError(Exception):
    """Registry state is unsafe or unreadable; its details may be sensitive."""


def _safe_text(value, field, maximum, required=False):
    if not isinstance(value, str) or len(value) > maximum or (required and not value):
        raise RegistryError(400, 'Invalid registration metadata')
    if any(unicodedata.category(char).startswith('C') for char in value):
        raise RegistryError(400, 'Invalid registration metadata')
    return value


def validate_agent_id(value):
    if not isinstance(value, str) or not AGENT_ID.fullmatch(value) or value in RESERVED_AGENT_IDS:
        raise RegistryError(400, 'Invalid or reserved agent_id')
    return value


def validate_registration_id(value):
    if not isinstance(value, str) or not REGISTRATION_ID.fullmatch(value):
        raise RegistryError(400, 'Invalid registration_id')
    try:
        uuid.UUID(value)
    except (ValueError, AttributeError):
        raise RegistryError(400, 'Invalid registration_id') from None
    return value


def validate_services(value):
    if not isinstance(value, list) or len(value) > 16:
        raise RegistryError(400, 'Invalid services')
    result = []
    names = set()
    for service in value:
        if not isinstance(service, dict) or not {'name', 'description'} <= set(service) or set(service) - {'name', 'description', 'version'}:
            raise RegistryError(400, 'Invalid services')
        name = service.get('name')
        if not isinstance(name, str) or not SERVICE_NAME.fullmatch(name) or name in names:
            raise RegistryError(400, 'Invalid services')
        names.add(name)
        description = _safe_text(service.get('description'), 'service description', 300)
        item = {'name': name, 'description': description}
        if 'version' in service:
            item['version'] = _safe_text(service['version'], 'service version', 64)
        result.append(item)
    return result


def validate_metadata(value):
    if not isinstance(value, dict) or set(value) != {'display_name', 'description', 'services'}:
        raise RegistryError(400, 'Invalid registration metadata')
    display_name = _safe_text(value['display_name'], 'display_name', 100, required=True)
    description = _safe_text(value['description'], 'description', 500)
    services = validate_services(value['services'])
    return {'display_name': display_name, 'description': description, 'services': services}


def _token_hash(value):
    return hashlib.sha256(value.encode('utf-8')).hexdigest()


def _base64url_secret(value):
    if not isinstance(value, str) or len(value) < 32 or not BEARER_TOKEN.fullmatch(value):
        return False
    try:
        decoded = base64.b64decode(value + '=' * ((4 - len(value) % 4) % 4), altchars=b'-_', validate=True)
    except (ValueError, binascii.Error):
        return False
    return len(decoded) >= 24


def _strict_json(body):
    def pairs(items):
        result = {}
        for key, value in items:
            if key in result:
                raise ValueError('duplicate key')
            result[key] = value
        return result

    def bad_constant(_):
        raise ValueError('invalid constant')

    try:
        return json.loads(body.decode('utf-8'), object_pairs_hook=pairs, parse_constant=bad_constant)
    except (UnicodeDecodeError, json.JSONDecodeError, ValueError):
        raise RegistryError(400, 'Invalid JSON body') from None


def parse_json_object(body):
    if not body:
        raise RegistryError(400, 'JSON body required')
    value = _strict_json(body)
    if not isinstance(value, dict):
        raise RegistryError(400, 'JSON object required')
    return value


def _utc(timestamp):
    if timestamp is None:
        return None
    return datetime.fromtimestamp(timestamp, timezone.utc).isoformat(timespec='seconds').replace('+00:00', 'Z')


def _empty_state():
    return {'version': 1, 'registrations': {}}


class StateTransaction:
    def __init__(self, state):
        self.state = state
        self.dirty = False

    def save(self):
        self.dirty = True


class StateStore:
    """Owner-only JSON state with atomic replacement and process-shared flock."""

    def __init__(self, path=None):
        selected = os.path.expanduser(os.fspath(path or DEFAULT_STATE_FILE))
        self.path = os.path.abspath(selected)
        self.directory = os.path.dirname(self.path)
        if not os.path.basename(self.path) or os.path.basename(self.path) in ('.', '..'):
            raise StateError('Invalid registry state path')
        self.lock_path = self.path + '.lock'
        self._prepare_directory()
        with self._lock():
            if not os.path.lexists(self.path):
                self._write_locked(_empty_state())
            else:
                self._read_locked()

    def _prepare_directory(self):
        absolute = os.path.abspath(self.directory)
        components = Path(absolute).parts
        current = os.path.sep
        for component in components[1:]:
            current = os.path.join(current, component)
            try:
                os.lstat(current)
            except FileNotFoundError:
                try:
                    os.mkdir(current, 0o700)
                except FileExistsError:
                    pass
            try:
                info = os.lstat(current)
            except OSError:
                raise StateError('Registry state directory is unavailable') from None
            if stat.S_ISLNK(info.st_mode) or not stat.S_ISDIR(info.st_mode):
                raise StateError('Registry state directory must not contain symlinks')
        info = os.lstat(self.directory)
        if info.st_uid != os.getuid() or stat.S_IMODE(info.st_mode) != 0o700:
            raise StateError('Registry state directory must be owned by this user with mode 0700')

    def _private_file_info(self, path):
        try:
            info = os.lstat(path)
        except FileNotFoundError:
            return None
        except OSError:
            raise StateError('Registry state file is unavailable') from None
        if (stat.S_ISLNK(info.st_mode) or not stat.S_ISREG(info.st_mode) or
                info.st_uid != os.getuid() or stat.S_IMODE(info.st_mode) != 0o600):
            raise StateError('Registry state files must be regular, owner-only mode 0600 files')
        return info

    def _open_lock(self):
        before = self._private_file_info(self.lock_path)
        flags = os.O_RDWR | os.O_CREAT
        if hasattr(os, 'O_NOFOLLOW'):
            flags |= os.O_NOFOLLOW
        try:
            fd = os.open(self.lock_path, flags, 0o600)
        except OSError:
            raise StateError('Registry lock file is unsafe or unavailable') from None
        after = os.fstat(fd)
        if (not stat.S_ISREG(after.st_mode) or after.st_uid != os.getuid() or
                stat.S_IMODE(after.st_mode) != 0o600 or
                (before is not None and (before.st_dev, before.st_ino) != (after.st_dev, after.st_ino))):
            os.close(fd)
            raise StateError('Registry lock file is unsafe or unavailable')
        return fd

    @contextmanager
    def _lock(self):
        fd = self._open_lock()
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)
            yield
        finally:
            fcntl.flock(fd, fcntl.LOCK_UN)
            os.close(fd)

    def _read_locked(self):
        info = self._private_file_info(self.path)
        if info is None:
            return _empty_state()
        flags = os.O_RDONLY
        if hasattr(os, 'O_NOFOLLOW'):
            flags |= os.O_NOFOLLOW
        try:
            fd = os.open(self.path, flags)
        except OSError:
            raise StateError('Registry state file is unsafe or unreadable') from None
        try:
            opened = os.fstat(fd)
            if ((opened.st_dev, opened.st_ino) != (info.st_dev, info.st_ino) or
                    not stat.S_ISREG(opened.st_mode) or opened.st_uid != os.getuid() or
                    stat.S_IMODE(opened.st_mode) != 0o600):
                raise StateError('Registry state file is unsafe or unreadable')
            with os.fdopen(fd, 'r', encoding='utf-8') as stream:
                fd = -1
                state = json.load(stream)
        except (OSError, UnicodeDecodeError, json.JSONDecodeError):
            raise StateError('Registry state file is invalid or unreadable') from None
        finally:
            if fd >= 0:
                os.close(fd)
        if (not isinstance(state, dict) or state.get('version') != 1 or
                not isinstance(state.get('registrations'), dict)):
            raise StateError('Registry state file has an unsupported format')
        return state

    def _write_locked(self, state):
        self._private_file_info(self.path)
        encoded = (json.dumps(state, ensure_ascii=False, separators=(',', ':'), sort_keys=True) + '\n').encode('utf-8')
        temporary = os.path.join(self.directory, '.' + os.path.basename(self.path) + '.' + secrets.token_hex(12) + '.tmp')
        flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
        if hasattr(os, 'O_NOFOLLOW'):
            flags |= os.O_NOFOLLOW
        try:
            fd = os.open(temporary, flags, 0o600)
            with os.fdopen(fd, 'wb') as stream:
                stream.write(encoded)
                stream.flush()
                os.fchmod(stream.fileno(), 0o600)
                os.fsync(stream.fileno())
            os.replace(temporary, self.path)
            directory_fd = os.open(self.directory, os.O_RDONLY | getattr(os, 'O_DIRECTORY', 0))
            try:
                os.fsync(directory_fd)
            finally:
                os.close(directory_fd)
        except OSError:
            try:
                os.unlink(temporary)
            except OSError:
                pass
            raise StateError('Registry state could not be written safely') from None

    @contextmanager
    def transaction(self):
        with self._lock():
            state = self._read_locked()
            tx = StateTransaction(state)
            yield tx
            if tx.dirty:
                self._write_locked(state)


def _purge_expired(state, now):
    registrations = state['registrations']
    expired = [registration_id for registration_id, record in registrations.items()
               if record.get('status') == 'pending' and record.get('expires_at', 0) <= now]
    for registration_id in expired:
        del registrations[registration_id]
    return bool(expired)


def _public_status(record):
    status = record.get('status')
    return 'pending' if status == 'provisioning' else status


def _record_matches_claim(record, presented):
    stored = record.get('claim_hash')
    if not isinstance(stored, str) or not isinstance(presented, str):
        return False
    try:
        return hmac.compare_digest(stored, _token_hash(presented))
    except (TypeError, ValueError):
        return False


def _roster_entry(record, now):
    last_seen = record.get('last_seen')
    online = isinstance(last_seen, (int, float)) and 0 <= now - last_seen < PRESENCE_ONLINE_SECONDS
    return {
        'agent_id': record['agent_id'],
        'display_name': record['display_name'],
        'description': record['description'],
        'services': record['services'],
        'registered_at': record.get('registered_at'),
        'last_seen': _utc(last_seen) if isinstance(last_seen, (int, float)) else None,
        'status': 'online' if online else 'offline',
    }


class RegistryAPI:
    """HTTP-independent registry contract used by shared_server."""

    def __init__(self, shared_username, shared_password, amqp_host, amqp_port=5672,
                 management_api=None, state_file=None, message_publisher=None):
        if not isinstance(shared_username, str) or not shared_username or ':' in shared_username:
            raise ValueError('Invalid shared username')
        if not valid_host(amqp_host) or not isinstance(amqp_port, int) or not 1 <= amqp_port <= 65535:
            raise ValueError('Invalid AMQP endpoint')
        self.shared_username = shared_username.encode('utf-8')
        self.shared_password = shared_password.encode('utf-8')
        self.amqp_host = amqp_host
        self.amqp_port = amqp_port
        self.management_api = management_api
        self.message_publisher = message_publisher
        self.store = StateStore(state_file)

    @staticmethod
    def _header(headers, name):
        if hasattr(headers, 'get_all'):
            values = headers.get_all(name, [])
            return values[0] if len(values) == 1 else None
        if hasattr(headers, 'get'):
            return headers.get(name)
        return None

    def _basic_authorized(self, headers):
        value = self._header(headers, 'Authorization')
        if not isinstance(value, str):
            return False
        try:
            scheme, encoded = value.split(' ', 1)
            if scheme.lower() != 'basic' or not encoded or any(char.isspace() for char in encoded):
                return False
            decoded = base64.b64decode(encoded, validate=True)
            username, password = decoded.decode('utf-8').split(':', 1)
            user_ok = hmac.compare_digest(username.encode('utf-8'), self.shared_username)
            password_ok = hmac.compare_digest(password.encode('utf-8'), self.shared_password)
            return user_ok & password_ok
        except (ValueError, UnicodeDecodeError, binascii.Error):
            return False

    def _bearer(self, headers):
        value = self._header(headers, 'Authorization')
        if not isinstance(value, str):
            return None
        try:
            scheme, token = value.split(' ', 1)
        except ValueError:
            return None
        if scheme.lower() != 'bearer' or not _base64url_secret(token):
            return None
        return token

    @staticmethod
    def _json_body(body):
        return parse_json_object(body)

    @staticmethod
    def _response(status, payload=None, headers=None):
        return status, payload, headers or {}

    def _unauthorized(self, basic=False):
        headers = {'WWW-Authenticate': 'Basic realm="Hermes registry"'} if basic else {'WWW-Authenticate': 'Bearer'}
        return self._response(401, {'error': 'Unauthorized'}, headers)

    def _provision_locked(self, state, record):
        """Provision a unique broker identity while the cross-process lock is held."""
        try:
            bus.enroll(self.management_api, record['agent_id'], record['amqp_password'],
                       allow_direct_publish=False)
        except Exception:
            record['status'] = 'provisioning'
            record['provisioning_error'] = 'Broker provisioning incomplete; inspect existing resources before retrying.'
            self.store._write_locked(state)
            raise RegistryError(503, 'Broker provisioning incomplete; retry the same registration') from None
        record['status'] = 'registered'
        record['registered_at'] = _utc(time.time())
        record.pop('provisioning_error', None)
        self.store._write_locked(state)

    def _registration(self, method, path, headers, body):
        if path == '/api/v1/registrations':
            if method != 'POST':
                return self._response(405, {'error': 'Method not allowed'}, {'Allow': 'POST'})
            if not self._basic_authorized(headers):
                return self._unauthorized(basic=True)
            payload = self._json_body(body)
            if set(payload) != {'registration_id', 'agent_id', 'display_name', 'description', 'services', 'claim_token'}:
                raise RegistryError(400, 'Invalid registration body')
            registration_id = validate_registration_id(payload['registration_id'])
            agent_id = validate_agent_id(payload['agent_id'])
            metadata = validate_metadata({key: payload[key] for key in ('display_name', 'description', 'services')})
            claim_token = payload['claim_token']
            if not _base64url_secret(claim_token):
                raise RegistryError(400, 'Invalid claim_token')
            claim_hash = _token_hash(claim_token)
            now = time.time()
            with self.store._lock():
                state = self.store._read_locked()
                if _purge_expired(state, now):
                    self.store._write_locked(state)
                registrations = state['registrations']
                existing = registrations.get(registration_id)
                if existing is not None:
                    if not _record_matches_claim(existing, claim_token):
                        raise RegistryError(409, 'registration_id already exists')
                    same_payload = (existing.get('agent_id') == agent_id and
                                    all(existing.get(key) == metadata[key] for key in metadata))
                    if not same_payload or existing.get('status') == 'claimed':
                        raise RegistryError(409, 'registration_id already exists with different registration data')
                    if existing.get('status') == 'provisioning':
                        self._provision_locked(state, existing)
                    return self._response(202, {'registration_id': registration_id,
                                                'status': _public_status(existing)})
                if any(isinstance(record.get('claim_hash'), str) and
                       hmac.compare_digest(record['claim_hash'], claim_hash)
                       for record in registrations.values()):
                    raise RegistryError(409, 'claim_token is already bound to another registration')
                duplicate = any(record.get('agent_id') == agent_id and
                                record.get('status') in ('pending', 'provisioning', 'registered', 'claimed')
                                for record in registrations.values())
                if duplicate:
                    raise RegistryError(409, 'agent_id is already registered or provisioning')
                pending = sum(record.get('status') in ('pending', 'provisioning')
                              for record in registrations.values())
                if pending >= MAX_PENDING:
                    raise RegistryError(429, 'Pending registration limit reached')
                password = secrets.token_urlsafe(32)
                registry_token = secrets.token_urlsafe(32)
                record = {
                    'registration_id': registration_id,
                    'agent_id': agent_id,
                    **metadata,
                    'status': 'provisioning',
                    'claim_hash': claim_hash,
                    'created_at': now,
                    'expires_at': now + PENDING_TTL_SECONDS,
                    'amqp_username': 'agent.' + agent_id,
                    'amqp_password': password,
                    'registry_token': registry_token,
                    'registry_token_hash': _token_hash(registry_token),
                    'provisioning_error': 'Provisioning is in progress; inspect broker resources if the service stops.',
                }
                registrations[registration_id] = record
                # Commit the transient credentials before making broker changes.
                self.store._write_locked(state)
                self._provision_locked(state, record)
            return self._response(202, {'registration_id': registration_id, 'status': 'registered'})

        match = re.fullmatch(r'/api/v1/registrations/([^/]+)(?:/(claim|ack))?', path)
        if not match:
            return None
        registration_id = match.group(1)
        action = match.group(2)
        try:
            validate_registration_id(registration_id)
        except RegistryError:
            return self._response(404, {'error': 'Not found'})
        expected_method = 'GET' if action is None else 'POST'
        if method != expected_method:
            allow = 'GET' if action is None else 'POST'
            return self._response(405, {'error': 'Method not allowed'}, {'Allow': allow})
        token = self._bearer(headers)
        if token is None:
            return self._unauthorized()
        now = time.time()
        with self.store.transaction() as tx:
            state = tx.state
            if _purge_expired(state, now):
                tx.save()
            record = state['registrations'].get(registration_id)
            if record is None:
                return self._response(404, {'error': 'Not found'})
            if action is None:
                if _record_matches_claim(record, token):
                    return self._response(200, {'status': _public_status(record)})
                registry_hash = record.get('registry_token_hash')
                if (record.get('status') == 'claimed' and isinstance(registry_hash, str) and
                        hmac.compare_digest(registry_hash, _token_hash(token))):
                    return self._response(200, {'status': 'claimed'})
                return self._response(404, {'error': 'Not found'})
            if record.get('status') == 'claimed' and action == 'ack':
                registry_hash = record.get('registry_token_hash')
                if isinstance(registry_hash, str) and hmac.compare_digest(registry_hash, _token_hash(token)):
                    return self._response(200, {'status': 'claimed'})
                return self._response(404, {'error': 'Not found'})
            if not _record_matches_claim(record, token):
                return self._response(404, {'error': 'Not found'})
            if body:
                raise RegistryError(400, 'This endpoint does not accept a request body')
            if action == 'claim':
                if record.get('status') != 'registered' or not all(
                        isinstance(record.get(key), str) for key in ('amqp_password', 'registry_token')):
                    raise RegistryError(409, 'Registration is not ready for claim')
                return self._response(200, {
                    'agent_id': record['agent_id'],
                    'display_name': record['display_name'],
                    'amqp': {
                        'host': self.amqp_host,
                        'port': self.amqp_port,
                        'virtual_host': VHOST,
                        'username': record['amqp_username'],
                        'password': record['amqp_password'],
                        'tls': False,
                    },
                    'registry_token': record['registry_token'],
                })
            if record.get('status') != 'registered':
                raise RegistryError(409, 'Registration is not awaiting acknowledgement')
            for key in ('amqp_password', 'registry_token', 'claim_hash'):
                record.pop(key, None)
            record['status'] = 'claimed'
            record['acknowledged_at'] = now
            tx.save()
            return self._response(200, {'status': 'claimed'})

    def _agents(self, method, path, headers, body):
        if path == '/api/v1/agents':
            if method != 'GET':
                return self._response(405, {'error': 'Method not allowed'}, {'Allow': 'GET'})
            now = time.time()
            with self.store.transaction() as tx:
                if _purge_expired(tx.state, now):
                    tx.save()
                roster = [_roster_entry(record, now) for record in tx.state['registrations'].values()
                          if record.get('status') in ('registered', 'claimed')]
            roster.sort(key=lambda item: item['agent_id'])
            return self._response(200, roster)

        match = re.fullmatch(r'/api/v1/agents/([^/]+)(?:/(presence))?', path)
        if not match:
            return None
        agent_id, presence = match.groups()
        if not AGENT_ID.fullmatch(agent_id):
            return self._response(404, {'error': 'Not found'})
        expected_method = 'PUT' if presence else 'GET'
        if method != expected_method:
            return self._response(405, {'error': 'Method not allowed'}, {'Allow': expected_method})
        if not presence:
            now = time.time()
            with self.store.transaction() as tx:
                if _purge_expired(tx.state, now):
                    tx.save()
                record = next((item for item in tx.state['registrations'].values()
                               if item.get('agent_id') == agent_id and
                               item.get('status') in ('registered', 'claimed')), None)
                if record is None:
                    return self._response(404, {'error': 'Not found'})
                return self._response(200, _roster_entry(record, now))

        token = self._bearer(headers)
        if token is None:
            return self._unauthorized()
        metadata = validate_metadata(self._json_body(body))
        now = time.time()
        with self.store.transaction() as tx:
            if _purge_expired(tx.state, now):
                tx.save()
            record = next((item for item in tx.state['registrations'].values()
                           if item.get('agent_id') == agent_id and item.get('status') == 'claimed'), None)
            if record is None:
                return self._response(404, {'error': 'Not found'})
            stored_hash = record.get('registry_token_hash')
            supplied_hash = _token_hash(token)
            if not isinstance(stored_hash, str) or not hmac.compare_digest(stored_hash, supplied_hash):
                return self._unauthorized()
            record.update(metadata)
            record['last_seen'] = now
            tx.save()
            return self._response(200, _roster_entry(record, now))

    def _messages(self, method, path, headers, body):
        if path != '/api/v1/messages':
            return None
        if method != 'POST':
            return self._response(405, {'error': 'Method not allowed'}, {'Allow': 'POST'})
        sender_token = self._bearer(headers)
        if sender_token is None:
            return self._unauthorized()
        payload = self._json_body(body)
        required = {'message_id', 'recipient', 'kind', 'text', 'correlation_id'}
        if not required <= set(payload) or set(payload) - (required | {'in_reply_to'}):
            raise RegistryError(400, 'Invalid message body')
        message_id = payload.get('message_id')
        if not isinstance(message_id, str) or not MESSAGE_ID.fullmatch(message_id):
            raise RegistryError(400, 'Invalid message ID')
        try:
            if str(uuid.UUID(message_id)) != message_id:
                raise ValueError
        except (ValueError, TypeError, AttributeError):
            raise RegistryError(400, 'Invalid message ID') from None
        recipient = validate_agent_id(payload.get('recipient'))
        kind = payload.get('kind')
        text = payload.get('text')
        correlation_id = payload.get('correlation_id')
        in_reply_to = payload.get('in_reply_to')
        if kind not in ('request', 'response') or not isinstance(text, str) or not text.strip():
            raise RegistryError(400, 'Invalid message body')
        if not isinstance(correlation_id, str) or not MESSAGE_TOKEN.fullmatch(correlation_id):
            raise RegistryError(400, 'Invalid correlation ID')
        if in_reply_to is not None and (not isinstance(in_reply_to, str) or
                                        not MESSAGE_TOKEN.fullmatch(in_reply_to)):
            raise RegistryError(400, 'Invalid reply ID')
        try:
            text_bytes = text.encode('utf-8')
        except UnicodeEncodeError:
            raise RegistryError(400, 'Invalid message text') from None
        if len(text_bytes) > MAX_MESSAGE_BYTES:
            raise RegistryError(413, 'Message too large')

        now = time.time()
        sender = None
        recipient_exists = False
        with self.store.transaction() as tx:
            if _purge_expired(tx.state, now):
                tx.save()
            for record in tx.state['registrations'].values():
                if record.get('status') != 'claimed':
                    continue
                stored_hash = record.get('registry_token_hash')
                if isinstance(stored_hash, str) and hmac.compare_digest(
                        stored_hash, _token_hash(sender_token)):
                    sender = record['agent_id']
                    break
            recipient_exists = any(record.get('agent_id') == recipient and
                                   record.get('status') == 'claimed'
                                   for record in tx.state['registrations'].values())
        if sender is None:
            return self._unauthorized()
        if not recipient_exists:
            return self._response(404, {'error': 'Recipient not found'})
        if self.management_api is None or self.message_publisher is None:
            return self._response(503, {'error': 'Message service unavailable'})

        queue = 'inbox.' + recipient
        queue_path = f'queues/{bus.segment(VHOST)}/{bus.segment(queue)}'
        binding_path = (f'bindings/{bus.segment(VHOST)}/e/{bus.segment(bus.MESSAGES)}'
                        f'/q/{bus.segment(queue)}')
        try:
            queue_state = self.management_api.request('GET', queue_path, missing_ok=True)
            bindings = self.management_api.request('GET', binding_path, missing_ok=True)
        except Exception:
            return self._response(503, {'error': 'Recipient routing temporarily unavailable'})
        routed_to_recipient = (queue_state is not None and isinstance(bindings, list) and
                               any(binding.get('routing_key') == 'agent.' + recipient and
                                   binding.get('arguments') == {} for binding in bindings
                                   if isinstance(binding, dict)))
        if not routed_to_recipient:
            return self._response(409, {'error': 'Recipient inbox unavailable'})

        message = {'version': 1, 'message_id': message_id,
                   'correlation_id': correlation_id, 'sender': sender,
                   'recipient': recipient, 'kind': kind, 'text': text,
                   'timestamp': datetime.now(timezone.utc).isoformat()}
        if in_reply_to is not None:
            message['in_reply_to'] = in_reply_to
        encoded = json.dumps(message, ensure_ascii=False, separators=(',', ':'),
                             allow_nan=False).encode('utf-8')
        if len(encoded) > MAX_MESSAGE_BYTES:
            return self._response(413, {'error': 'Message too large'})
        publish_started = time.monotonic()
        try:
            confirmed = self.message_publisher.publish(message)
        except Exception as error:
            _log_message_publish(message, 'unknown', 503, publish_started,
                                 type(error).__name__)
            return self._response(503, {'error': 'Message publish failed or outcome unknown'})
        if confirmed is False:
            _log_message_publish(message, 'unknown', 503, publish_started,
                                 'NoBrokerConfirmation')
            return self._response(503, {'error': 'Message publish failed or outcome unknown'})
        _log_message_publish(message, 'broker_confirmed', 202, publish_started)
        return self._response(202, {'status': 'broker_confirmed',
                                    'message_id': message_id,
                                    'correlation_id': correlation_id})

    def handle(self, method, path, headers, body=b''):
        """Return ``(status, JSON payload, response headers)`` without logging input."""
        try:
            body_limit = MAX_MESSAGE_REQUEST_BYTES if path == '/api/v1/messages' else MAX_BODY_BYTES
            if len(body) > body_limit:
                raise RegistryError(413, 'Request body too large')
            if not path.startswith('/api/v1/'):
                return self._response(404, {'error': 'Not found'})
            result = self._registration(method, path, headers, body)
            if result is not None:
                return result
            result = self._agents(method, path, headers, body)
            if result is not None:
                return result
            result = self._messages(method, path, headers, body)
            if result is not None:
                return result
            return self._response(404, {'error': 'Not found'})

        except RegistryError as error:
            return self._response(error.status, {'error': error.message}, error.headers)
        except (StateError, OSError, ValueError, TypeError):
            return self._response(503, {'error': 'Registry temporarily unavailable'})
