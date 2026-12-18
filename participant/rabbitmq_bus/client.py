"""Pika transport; each connection is used by exactly one thread.

Topology is provisioned by the broker administrator. No configure permission is
needed by a participant. Consumer dispositions are returned to its owner thread.
"""
from __future__ import annotations

import logging
import threading
import time

from . import registry_client
from .protocol import agent_id, decode, encode, principal

LOG = logging.getLogger(__name__)
MESSAGES = "agents.messages"
LIFECYCLE = "agents.lifecycle"


def _pika():
    import pika
    return pika


def _params(url):
    params = _pika().URLParameters(url)
    params.heartbeat = 30
    params.blocked_connection_timeout = 15
    params.socket_timeout = 10
    params.connection_attempts = 1
    return params


def publish_once(config, data):
    pika = _pika()
    sender = agent_id(data.get("sender"))
    if sender != config.agent:
        raise ValueError("message sender does not match configured agent")
    user_id = principal(sender)
    params = _params(config.url)
    if getattr(params.credentials, "username", None) != user_id:
        raise ValueError("RabbitMQ username does not match configured agent")
    conn = pika.BlockingConnection(params)
    try:
        channel = conn.channel()
        channel.confirm_delivery()
        channel.basic_publish(exchange=MESSAGES, routing_key="agent." + data["recipient"],
                              body=encode(data), mandatory=True,
                              properties=pika.BasicProperties(content_type="application/json", delivery_mode=2,
                                  message_id=data["message_id"], correlation_id=data["correlation_id"],
                                  type=data["kind"], app_id=config.agent, user_id=user_id))
    finally:
        if conn.is_open:
            conn.close()


def publish_message(config, data):
    """Route registry-backed sends through HTTP; retain AMQP for manual mode."""
    sender = agent_id(data.get("sender"))
    if sender != config.agent:
        raise ValueError("message sender does not match configured agent")
    if getattr(config, "registry_url", None):
        registry_token = getattr(config, "registry_token", None)
        if not registry_token:
            raise ValueError("registry token is required for HTTP message delivery")
        result = registry_client.send_message(
            config.registry_url, registry_token,
            message_id=data["message_id"], recipient=data["recipient"],
            kind=data["kind"], text=data["text"],
            correlation_id=data["correlation_id"],
            in_reply_to=data.get("in_reply_to"),
        )
        return result
    publish_once(config, data)
    return {"status": "broker_confirmed", "message_id": data["message_id"],
            "correlation_id": data["correlation_id"]}


class Consumer:
    def __init__(self, config, loop, deliver, *, queue_name=None):
        self.config, self.loop, self.deliver = config, loop, deliver
        self.queue_name = queue_name or "inbox." + config.agent
        self._stop = threading.Event()
        self._thread = None
        self._lock = threading.Lock()
        self._connection = None
        self._ready = threading.Event()
        self._failed = threading.Event()

    def start(self):
        self._thread = threading.Thread(target=self._run, name="rabbitmq-consumer", daemon=True)
        self._thread.start()
        deadline = time.monotonic() + 15
        while not self._ready.is_set() and not self._failed.is_set() and time.monotonic() < deadline:
            self._ready.wait(.1)
        return self._ready.is_set()

    def stop(self):
        self._stop.set()
        with self._lock:
            connection = self._connection
        if connection and connection.is_open:
            try:
                connection.add_callback_threadsafe(lambda: None)
            except Exception:
                pass
        if self._thread:
            self._thread.join(timeout=12)

    def _run(self):
        while not self._stop.is_set():
            connection = None
            try:
                pika = _pika()
                connection = pika.BlockingConnection(_params(self.config.url))
                with self._lock:
                    self._connection = connection
                channel = connection.channel()
                channel.basic_qos(prefetch_count=1)
                channel.basic_consume(queue=self.queue_name, auto_ack=False,
                                      on_message_callback=self._on_delivery)
                self._ready.set()
                while not self._stop.is_set() and connection.is_open:
                    connection.process_data_events(time_limit=1)
                    if channel.is_closed:
                        raise RuntimeError("consumer channel closed")
            except Exception as exc:
                self._failed.set()
                # Exception strings may contain the secret URL. Class only.
                LOG.error("RabbitMQ consumer disconnected (%s); retrying", type(exc).__name__)
            finally:
                with self._lock:
                    self._connection = None
                if connection is not None and connection.is_open:
                    try:
                        connection.close()
                    except Exception:
                        pass
            self._stop.wait(5)

    def _on_delivery(self, channel, method, properties, body):
        try:
            data = decode(body, self.config.agent, self.config.allowed,
                          user_id=getattr(properties, "user_id", None),
                          gateway_mode=bool(getattr(self.config, "registry_url", None)))
        except (ValueError, UnicodeError, TypeError):
            LOG.warning("Rejecting invalid or unauthorized message; no requeue")
            channel.basic_reject(method.delivery_tag, requeue=False)
            return
        connection = channel.connection
        tag = method.delivery_tag

        def settle(ok):
            def on_owner_thread():
                if not channel.is_open:
                    return
                if ok:
                    channel.basic_ack(tag)
                else:
                    # Avoid a hot loop: close connection, causing requeue, and retry later.
                    connection.close()
            try:
                connection.add_callback_threadsafe(on_owner_thread)
            except Exception:
                pass  # closed connection requeues outstanding delivery

        try:
            self.loop.call_soon_threadsafe(self.deliver, data, settle)
        except RuntimeError:
            connection.close()
