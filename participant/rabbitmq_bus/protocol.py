"""Versioned JSON protocol with a RabbitMQ-validated publisher identity."""
from __future__ import annotations

import datetime as dt
import json
import re
import uuid

AGENT_RE = re.compile(r"[a-z][a-z0-9_-]{0,47}\Z")
MAX_BODY = 262144
HTTP_GATEWAY_USER = "service.http-gateway"


def agent_id(value):
    if not isinstance(value, str) or not AGENT_RE.fullmatch(value):
        raise ValueError("agent ID must match [a-z][a-z0-9_-]{0,47}")
    return value


def principal(value):
    """RabbitMQ username reserved for this agent ID."""
    return "agent." + agent_id(value)


def token(value, label):
    if not isinstance(value, str) or not value or len(value) > 128 or any(ord(c) < 33 or ord(c) > 126 for c in value):
        raise ValueError(f"invalid {label}")
    return value


def envelope(sender, recipient, text, *, kind="request", correlation_id=None, in_reply_to=None):
    agent_id(sender)
    agent_id(recipient)
    if kind not in ("request", "response") or not isinstance(text, str) or not text.strip():
        raise ValueError("invalid message kind or empty text")
    message_id = str(uuid.uuid4())
    data = {"version": 1, "message_id": message_id,
            "correlation_id": token(correlation_id, "correlation ID") if correlation_id else message_id,
            "sender": sender, "recipient": recipient, "kind": kind, "text": text,
            "timestamp": dt.datetime.now(dt.timezone.utc).isoformat()}
    if in_reply_to:
        data["in_reply_to"] = token(in_reply_to, "reply ID")
    encode(data)
    return data


def encode(data):
    body = json.dumps(data, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode("utf-8")
    if len(body) > MAX_BODY:
        raise ValueError("message exceeds 256 KiB")
    return body


def decode(body, recipient, allowed, *, user_id, gateway_mode=False):
    if len(body) > MAX_BODY:
        raise ValueError("message exceeds 256 KiB")
    data = json.loads(body.decode("utf-8"))
    if not isinstance(data, dict) or data.get("version") != 1 or isinstance(data.get("version"), bool):
        raise ValueError("invalid envelope version")
    sender = agent_id(data.get("sender"))
    # In registry mode the HTTP gateway is the sole RabbitMQ publisher. It
    # derives sender from a per-agent bearer token; participants may not write
    # directly. Manual mode keeps the per-agent broker-validated user_id path.
    expected_user = HTTP_GATEWAY_USER if gateway_mode else principal(sender)
    if not isinstance(user_id, str) or user_id != expected_user:
        raise ValueError("missing or mismatched publisher identity")
    if sender not in allowed or data.get("recipient") != recipient:
        raise ValueError("unauthorized sender or wrong recipient")
    token(data.get("message_id"), "message ID")
    token(data.get("correlation_id"), "correlation ID")
    if data.get("in_reply_to") is not None:
        token(data["in_reply_to"], "reply ID")
    if data.get("kind") not in ("request", "response") or not isinstance(data.get("text"), str) or not data["text"].strip():
        raise ValueError("invalid kind or text")
    if not isinstance(data.get("timestamp"), str) or len(data["timestamp"]) > 64:
        raise ValueError("invalid timestamp")
    return data
