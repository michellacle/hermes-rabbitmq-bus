"""AMQP publisher reserved for validated HTTP-originated agent messages."""
from __future__ import annotations

import json

import bus

MAX_MESSAGE_BYTES = 256 * 1024


class MessagePublishError(RuntimeError):
    """A local serialization or size check prevents publishing the message."""


class PikaMessagePublisher:
    """Open one broker connection per HTTP request to avoid sharing Pika channels across threads."""

    def __init__(self, password: str, *, port: int = 5672):
        if not isinstance(password, str) or not password or not 1 <= port <= 65535:
            raise ValueError("invalid HTTP gateway publisher configuration")
        self._password = password
        self._port = port
        self._pika_module = self._pika()

    @staticmethod
    def _pika():
        import pika
        return pika

    def publish(self, message: dict) -> bool:
        """Publish a registry-validated envelope and wait for a broker confirm."""
        try:
            body = json.dumps(message, ensure_ascii=False, separators=(",", ":"),
                              allow_nan=False).encode("utf-8")
        except (TypeError, ValueError):
            raise MessagePublishError("message serialization failed") from None
        if len(body) > MAX_MESSAGE_BYTES:
            raise MessagePublishError("message exceeds the broker size limit")

        pika = self._pika_module
        params = pika.ConnectionParameters(
            host="127.0.0.1",
            port=self._port,
            virtual_host=bus.VHOST,
            credentials=pika.PlainCredentials(bus.HTTP_GATEWAY_USER, self._password),
            heartbeat=30,
            blocked_connection_timeout=15,
            socket_timeout=10,
            connection_attempts=1,
        )
        connection = pika.BlockingConnection(params)
        try:
            channel = connection.channel()
            channel.confirm_delivery()
            channel.basic_publish(
                exchange=bus.MESSAGES,
                routing_key="agent." + message["recipient"],
                body=body,
                mandatory=True,
                properties=pika.BasicProperties(
                    content_type="application/json",
                    delivery_mode=2,
                    message_id=message["message_id"],
                    correlation_id=message["correlation_id"],
                    type=message["kind"],
                    app_id=message["sender"],
                    user_id=bus.HTTP_GATEWAY_USER,
                ),
            )
            # Pika's BlockingChannel.basic_publish returns None on success;
            # NackError and UnroutableError are raised when confirmation fails.
            return True
        finally:
            if connection.is_open:
                connection.close()
