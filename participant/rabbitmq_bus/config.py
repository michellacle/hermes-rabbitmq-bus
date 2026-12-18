"""Profile-scoped secrets; never log or return connection URLs or tokens."""
from __future__ import annotations

from dataclasses import dataclass
from urllib.parse import unquote, urlsplit

from .protocol import agent_id, principal
from .registry_client import (list_agents, parse_services_json, validate_base_url,
                              validate_description, validate_display_name)


def secret(name):
    from gateway.platforms._shared import get_scoped_secret
    return (get_scoped_secret(name) or "").strip()


@dataclass(frozen=True, repr=False)
class Config:
    url: str
    agent: str
    allowed: frozenset[str]
    registry_url: str | None = None
    registry_token: str | None = None
    display_name: str = ""
    description: str = ""
    services: tuple[dict[str, str], ...] = ()

    @classmethod
    def load(cls):
        url = secret("RABBITMQ_URL")
        parsed = urlsplit(url)
        if parsed.scheme not in ("amqps", "amqp") or not parsed.hostname or not parsed.username or not parsed.password:
            raise ValueError("RABBITMQ_URL must be an amqps URL with host, username, and password")
        if parsed.scheme != "amqps" and secret("RABBITMQ_ALLOW_INSECURE") != "1":
            raise ValueError("amqp is disabled; use amqps or explicitly set RABBITMQ_ALLOW_INSECURE=1 for development")
        local = agent_id(secret("RABBITMQ_AGENT_ID"))
        if unquote(parsed.username) != principal(local):
            raise ValueError("RABBITMQ_URL username must be agent.<RABBITMQ_AGENT_ID>")

        registry_url_value = secret("RABBITMQ_REGISTRY_URL")
        registry_token_value = secret("RABBITMQ_REGISTRY_TOKEN")
        display_value = secret("RABBITMQ_DISPLAY_NAME")
        description_value = secret("RABBITMQ_DESCRIPTION")
        services_value = secret("RABBITMQ_SERVICES_JSON")
        registry_metadata_set = bool(display_value or description_value or services_value)
        if bool(registry_url_value) != bool(registry_token_value):
            raise ValueError("RABBITMQ_REGISTRY_URL and RABBITMQ_REGISTRY_TOKEN must be configured together")
        if not registry_url_value and registry_metadata_set:
            raise ValueError("registry metadata requires RABBITMQ_REGISTRY_URL and RABBITMQ_REGISTRY_TOKEN")

        registry_url = None
        registry_token = None
        display_name = ""
        description = ""
        services = ()
        registry_enabled = bool(registry_url_value and registry_token_value)
        if registry_enabled:
            registry_url = validate_base_url(registry_url_value)
            if (len(registry_token_value) > 2048
                    or any(ord(ch) < 33 or ord(ch) > 126 for ch in registry_token_value)):
                raise ValueError("RABBITMQ_REGISTRY_TOKEN is malformed")
            registry_token = registry_token_value
            display_name = validate_display_name(display_value or local)
            description = validate_description(description_value)
            services = tuple(parse_services_json(services_value or "[]"))

        allowed = frozenset(agent_id(x.strip()) for x in secret("RABBITMQ_ALLOWED_AGENTS").split(",") if x.strip())
        if registry_enabled:
            assert registry_url is not None
            # The live registry is the source of truth, so agents that join later
            # become discoverable without a static allowlist edit or restart.
            allowed = frozenset(entry["agent_id"] for entry in list_agents(registry_url)
                                if entry["agent_id"] != local)
        elif not allowed:
            raise ValueError("RABBITMQ_ALLOWED_AGENTS must name at least one trusted peer")
        return cls(url, local, allowed, registry_url, registry_token,
                   display_name, description, services)
