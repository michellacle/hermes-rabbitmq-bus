"""Profile-scoped secrets; never log or return connection URLs."""
from __future__ import annotations

from dataclasses import dataclass
from urllib.parse import unquote, urlsplit
from .protocol import agent_id, principal


def secret(name):
    from gateway.platforms._shared import get_scoped_secret
    return (get_scoped_secret(name) or "").strip()


@dataclass(frozen=True, repr=False)
class Config:
    url: str
    agent: str
    allowed: frozenset[str]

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
        allowed = frozenset(agent_id(x.strip()) for x in secret("RABBITMQ_ALLOWED_AGENTS").split(",") if x.strip())
        if not allowed:
            raise ValueError("RABBITMQ_ALLOWED_AGENTS must name at least one trusted peer")
        return cls(url, local, allowed)
