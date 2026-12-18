"""Safe, redirect-free HTTP client for the participant registration API."""
from __future__ import annotations

import base64
import ipaddress
import json
import re
import urllib.error
import urllib.parse
import urllib.request
import unicodedata
import uuid
from dataclasses import dataclass

from .protocol import agent_id as validate_agent_id

MAX_RESPONSE_BYTES = 1_048_576
SERVICE_RE = re.compile(r"[a-z][a-z0-9_-]{0,47}\Z")
HOST_LABEL_RE = re.compile(r"[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?\Z")


class RegistryError(RuntimeError):
    """An API error whose message never includes response bodies or credentials."""


@dataclass(frozen=True, repr=False)
class Discovery:
    host: str
    port: int
    virtual_host: str
    tls: bool
    username: str
    password: str
    agent_id: str


@dataclass(frozen=True, repr=False)
class Claim:
    agent_id: str
    display_name: str
    host: str
    port: int
    virtual_host: str
    username: str
    password: str
    tls: bool
    registry_token: str


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    """Do not forward credentials, bearer tokens, or payloads to redirects."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def validate_base_url(base: str) -> str:
    if not isinstance(base, str) or not base or len(base) > 2048:
        raise ValueError("registry endpoint must be an absolute HTTP(S) URL")
    try:
        parsed = urllib.parse.urlsplit(base)
        hostname = parsed.hostname
        _ = parsed.port
    except ValueError:
        raise ValueError("registry endpoint must be an absolute HTTP(S) URL") from None
    if (parsed.scheme not in ("http", "https") or not hostname or parsed.username is not None
            or parsed.password is not None or parsed.query or parsed.fragment):
        raise ValueError("registry endpoint must be an absolute HTTP(S) URL without credentials, query, or fragment")
    if any(ord(char) < 33 or ord(char) == 127 for char in base):
        raise ValueError("registry endpoint contains invalid characters")
    return urllib.parse.urlunsplit((parsed.scheme, parsed.netloc, parsed.path.rstrip("/"), "", ""))


def _validate_amqp_host(value: object) -> str:
    if (not isinstance(value, str) or not value or len(value) > 253
            or any(ord(char) < 33 or ord(char) == 127 for char in value)
            or any(char in value for char in "/@?#[]%\\")):
        raise ValueError("invalid AMQP host")
    try:
        ipaddress.ip_address(value)
        return value
    except ValueError:
        if ":" in value:
            raise ValueError("invalid AMQP host") from None
    domain = value[:-1] if value.endswith(".") else value
    labels = domain.split(".")
    if not domain or any(not HOST_LABEL_RE.fullmatch(label) for label in labels):
        raise ValueError("invalid AMQP host")
    return value


def validate_display_name(value: object) -> str:
    if (not isinstance(value, str) or not value or len(value) > 100
            or any(unicodedata.category(char).startswith("C") for char in value)):
        raise ValueError("display_name must be a nonempty string of at most 100 safe characters")
    return value


def validate_description(value: object) -> str:
    if (not isinstance(value, str) or len(value) > 500
            or any(unicodedata.category(char).startswith("C") for char in value)):
        raise ValueError("description must be a string of at most 500 safe characters")
    return value


def validate_services(value: object) -> list[dict[str, str]]:
    """Match the registry schema for service names, descriptions and versions."""
    if not isinstance(value, list) or len(value) > 16:
        raise ValueError("services must be a JSON array of at most 16 service records")
    services = []
    seen = set()
    for service in value:
        if (not isinstance(service, dict) or not {"name", "description"} <= set(service)
                or set(service) - {"name", "description", "version"}):
            raise ValueError("each service must contain name and description, with optional version")
        name = service.get("name")
        description = service.get("description")
        version = service.get("version")
        if not isinstance(name, str) or not SERVICE_RE.fullmatch(name):
            raise ValueError("service name must match [a-z][a-z0-9_-]{0,47}")
        if not isinstance(description, str) or len(description) > 300 or any(
                unicodedata.category(char).startswith("C") for char in description):
            raise ValueError("service description must be at most 300 safe characters")
        if "version" in service and (not isinstance(version, str) or len(version) > 64 or any(
                unicodedata.category(char).startswith("C") for char in version)):
            raise ValueError("service version must be at most 64 safe characters")
        if name in seen:
            raise ValueError("services must not contain duplicates")
        seen.add(name)
        record = {"name": name, "description": description}
        if "version" in service:
            record["version"] = version
        services.append(record)
    return services


def parse_services_json(value: str) -> list[dict[str, str]]:
    if not isinstance(value, str) or len(value) > 16_384:
        raise ValueError("services JSON is too large")
    try:
        parsed = _strict_json(value.encode("utf-8"))
    except (json.JSONDecodeError, ValueError, TypeError):
        raise ValueError("services JSON must be a valid JSON array of service records") from None
    return validate_services(parsed)


def _strict_json(raw: bytes):
    def unique_object(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError("duplicate JSON key")
            result[key] = value
        return result

    return json.loads(raw.decode("utf-8"), object_pairs_hook=unique_object,
                      parse_constant=lambda _: (_ for _ in ()).throw(ValueError()))


def _api_url(base: str, path: str) -> str:
    return validate_base_url(base) + path


def _request(method: str, url: str, *, payload=None, headers=None,
             expected=(200,), allow_empty=False):
    data = None
    request_headers = {"Accept": "application/json"}
    if headers:
        request_headers.update(headers)
    if payload is not None:
        try:
            data = json.dumps(payload, ensure_ascii=False, separators=(",", ":"),
                              allow_nan=False).encode("utf-8")
        except (TypeError, ValueError):
            raise RegistryError("invalid JSON request") from None
        request_headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=request_headers, method=method)
    try:
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), _NoRedirect())
        response = opener.open(req, timeout=10)
        try:
            status = response.getcode()
            raw = response.read(MAX_RESPONSE_BYTES + 1)
        finally:
            response.close()
    except urllib.error.HTTPError as exc:
        status = exc.code
        try:
            exc.close()
        except Exception:
            pass
        raise RegistryError(f"registry request failed (HTTP {status})") from None
    except (urllib.error.URLError, TimeoutError, OSError, ValueError) as exc:
        # Never surface exception text: URL errors can include request details.
        raise RegistryError(f"registry request failed ({type(exc).__name__})") from None
    if status not in expected:
        raise RegistryError(f"registry request failed (HTTP {status})")
    if len(raw) > MAX_RESPONSE_BYTES:
        raise RegistryError("registry response exceeded the size limit")
    if not raw and allow_empty:
        return None
    try:
        return _strict_json(raw)
    except (UnicodeDecodeError, json.JSONDecodeError, ValueError, TypeError):
        raise RegistryError("registry returned invalid JSON") from None


def _bearer(token: str) -> str:
    if (not isinstance(token, str) or not token or len(token) > 2048
            or any(ord(ch) < 33 or ord(ch) > 126 for ch in token)):
        raise RegistryError("invalid registry token")
    return "Bearer " + token


def _basic_auth(username: str, password: str) -> str:
    if (not isinstance(username, str) or not username or ":" in username
            or not isinstance(password, str) or not password
            or any(ord(ch) < 32 or ord(ch) == 127 for ch in username + password)):
        raise RegistryError("discovery contains invalid bootstrap credentials")
    value = base64.b64encode((username + ":" + password).encode("utf-8")).decode("ascii")
    return "Basic " + value


def fetch_discovery(base: str) -> Discovery:
    base = validate_base_url(base)
    data = _request("GET", _api_url(base, "/connection.json"))
    if not isinstance(data, dict) or not isinstance(data.get("amqp"), dict):
        raise RegistryError("discovery metadata is malformed")
    amqp = data["amqp"]
    host = amqp.get("host")
    port = amqp.get("port")
    virtual_host = amqp.get("virtual_host")
    tls = amqp.get("tls")
    username = amqp.get("username")
    password = amqp.get("password")
    discovered_agent = amqp.get("agent_id")

    try:
        host = _validate_amqp_host(host)
    except ValueError:
        raise RegistryError("discovery metadata is malformed")
    if not isinstance(port, int) or isinstance(port, bool) or not 1 <= port <= 65535:
        raise RegistryError("discovery metadata is malformed")
    if not isinstance(virtual_host, str) or not virtual_host or any(ord(ch) < 32 for ch in virtual_host):
        raise RegistryError("discovery metadata is malformed")
    if not isinstance(tls, bool):
        raise RegistryError("discovery metadata is malformed")
    try:
        validate_agent_id(discovered_agent)
        _basic_auth(username, password)
    except (ValueError, RegistryError):
        raise RegistryError("discovery metadata is malformed") from None
    return Discovery(host, port, virtual_host, tls, username, password, discovered_agent)


def _validate_registration_payload(payload: object) -> dict:
    required = {"registration_id", "agent_id", "display_name", "description", "services", "claim_token"}
    if not isinstance(payload, dict) or set(payload) != required:
        raise RegistryError("registration request is malformed")
    try:
        registration_id = str(uuid.UUID(payload["registration_id"]))
        if registration_id != payload["registration_id"]:
            raise ValueError
        validate_agent_id(payload["agent_id"])
        validate_display_name(payload["display_name"])
        validate_description(payload["description"])
        validate_services(payload["services"])
        token = payload["claim_token"]
        if (not isinstance(token, str) or len(token) < 32 or len(token) > 512
                or any(ord(ch) < 33 or ord(ch) > 126 for ch in token)):
            raise ValueError
    except (ValueError, TypeError, KeyError):
        raise RegistryError("registration request is malformed") from None
    return payload


def submit_registration(base: str, discovery: Discovery, payload: dict) -> str:
    payload = _validate_registration_payload(payload)
    authorization = _basic_auth(discovery.username, discovery.password)
    registration_id = payload["registration_id"]
    data = _request("POST", _api_url(base, "/api/v1/registrations"), payload=payload,
                    headers={"Authorization": authorization}, expected=(202,))
    if (not isinstance(data, dict) or data.get("registration_id") != registration_id
            or data.get("status") not in ("pending", "registered")):
        raise RegistryError("registry returned an unexpected registration response")
    return data["status"]


def _registration_path(registration_id: str, suffix="") -> str:
    try:
        normalized = str(uuid.UUID(registration_id))
        if normalized != registration_id:
            raise ValueError
    except (ValueError, TypeError, AttributeError):
        raise RegistryError("invalid registration ID") from None
    return "/api/v1/registrations/" + normalized + suffix


def get_registration(base: str, registration_id: str, claim_token: str) -> str:
    data = _request("GET", _api_url(base, _registration_path(registration_id)),
                    headers={"Authorization": _bearer(claim_token)})
    if not isinstance(data, dict) or data.get("status") not in ("pending", "registered", "claimed"):
        raise RegistryError("registry returned an invalid registration status")
    return data["status"]


def _validate_claim(data: object, expected_agent: str) -> Claim:
    if not isinstance(data, dict) or not isinstance(data.get("amqp"), dict):
        raise RegistryError("registry returned a malformed claim")
    amqp = data["amqp"]
    try:
        result_agent = validate_agent_id(data.get("agent_id"))
        if result_agent != expected_agent:
            raise ValueError
        display_name = validate_display_name(data.get("display_name"))
    except ValueError:
        raise RegistryError("registry returned a malformed claim") from None
    host = amqp.get("host")
    port = amqp.get("port")
    virtual_host = amqp.get("virtual_host")
    username = amqp.get("username")
    password = amqp.get("password")
    tls = amqp.get("tls")
    registry_token = data.get("registry_token")
    try:
        host = _validate_amqp_host(host)
    except ValueError:
        raise RegistryError("registry returned a malformed claim") from None
    if (not isinstance(port, int) or isinstance(port, bool) or not 1 <= port <= 65535
            or not isinstance(virtual_host, str) or not virtual_host
            or not isinstance(username, str) or username != "agent." + result_agent
            or not isinstance(password, str) or not password
            or any(ord(ch) < 32 or ord(ch) == 127 for ch in username + password)
            or tls is not False
            or not isinstance(registry_token, str) or not registry_token
            or len(registry_token) > 2048
            or any(ord(ch) < 33 or ord(ch) > 126 for ch in registry_token)):
        raise RegistryError("registry returned a malformed claim")
    return Claim(result_agent, display_name, host, port, virtual_host, username,
                 password, tls, registry_token)


def claim_registration(base: str, registration_id: str, claim_token: str,
                       expected_agent: str) -> Claim:
    data = _request("POST", _api_url(base, _registration_path(registration_id, "/claim")),
                    headers={"Authorization": _bearer(claim_token)})
    return _validate_claim(data, expected_agent)


def acknowledge_claim(base: str, registration_id: str, claim_token: str) -> None:
    _request("POST", _api_url(base, _registration_path(registration_id, "/ack")),
             headers={"Authorization": _bearer(claim_token)},
             expected=(200, 204), allow_empty=True)


def _validate_roster_entry(entry: object) -> dict:
    if not isinstance(entry, dict):
        raise RegistryError("registry returned malformed agent metadata")
    try:
        identity = validate_agent_id(entry.get("agent_id"))
        display_name = validate_display_name(entry.get("display_name"))
        description = validate_description(entry.get("description", ""))
        services = validate_services(entry.get("services", []))
    except ValueError:
        raise RegistryError("registry returned malformed agent metadata") from None
    result = {"agent_id": identity, "display_name": display_name,
              "description": description, "services": services}
    status = entry.get("status")
    if status is not None:
        if status not in ("online", "offline"):
            raise RegistryError("registry returned malformed agent metadata")
        result["status"] = status
    for field in ("registered_at", "last_seen"):
        value = entry.get(field)
        if value is not None:
            if not isinstance(value, str) or len(value) > 32 or not re.fullmatch(
                    r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z", value):
                raise RegistryError("registry returned malformed agent metadata")
            result[field] = value
    # Drop unknown fields so secrets can never be propagated.
    return result


def list_agents(base: str) -> list[dict]:
    data = _request("GET", _api_url(base, "/api/v1/agents"))
    if isinstance(data, dict) and set(data) == {"agents"}:
        entries = data["agents"]
    else:
        entries = data
    if not isinstance(entries, list) or len(entries) > 10_000:
        raise RegistryError("registry returned malformed agent metadata")
    roster = [_validate_roster_entry(entry) for entry in entries]
    identities = [entry["agent_id"] for entry in roster]
    if len(set(identities)) != len(identities):
        raise RegistryError("registry returned duplicate agent IDs")
    return roster


def update_presence(base: str, token: str, agent: str, metadata: dict) -> None:
    try:
        identity = validate_agent_id(agent)
        if not isinstance(metadata, dict) or set(metadata) != {"display_name", "description", "services"}:
            raise ValueError
        body = {"display_name": validate_display_name(metadata["display_name"]),
                "description": validate_description(metadata["description"]),
                "services": validate_services(metadata["services"])}
    except (ValueError, TypeError, KeyError):
        raise RegistryError("presence metadata is malformed") from None
    path = "/api/v1/agents/" + urllib.parse.quote(identity, safe="") + "/presence"
    data = _request("PUT", _api_url(base, path), payload=body,
                    headers={"Authorization": _bearer(token)},
                    expected=(200, 204), allow_empty=True)
    if data is not None and not isinstance(data, dict):
        raise RegistryError("registry returned an unexpected presence response")


def send_message(base: str, token: str, *, message_id: str, recipient: str, kind: str,
                 text: str, correlation_id: str, in_reply_to: str | None = None) -> dict:
    """Ask the private gateway to authenticate sender and publish a message.

    Sender identity is intentionally absent from the JSON body; the server
    derives it from the per-agent bearer token.
    """
    try:
        normalized_id = str(uuid.UUID(message_id))
        if normalized_id != message_id:
            raise ValueError
        validate_agent_id(recipient)
        if kind not in ("request", "response") or not isinstance(text, str) or not text.strip():
            raise ValueError
        for value in (correlation_id, in_reply_to):
            if value is not None and (not isinstance(value, str) or len(value) > 128
                                      or any(ord(ch) < 33 or ord(ch) > 126 for ch in value)):
                raise ValueError
        if not isinstance(correlation_id, str) or not correlation_id:
            raise ValueError
        payload = {"message_id": message_id, "recipient": recipient, "kind": kind,
                   "text": text, "correlation_id": correlation_id}
        if in_reply_to is not None:
            payload["in_reply_to"] = in_reply_to
    except (ValueError, TypeError, AttributeError):
        raise RegistryError("invalid message request") from None
    data = _request("POST", _api_url(base, "/api/v1/messages"), payload=payload,
                    headers={"Authorization": _bearer(token)}, expected=(202,))
    if (not isinstance(data, dict) or data.get("status") != "broker_confirmed"
            or data.get("message_id") != message_id
            or data.get("correlation_id") != correlation_id):
        raise RegistryError("registry returned an unexpected message response")
    return data