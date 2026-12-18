"""Unit and opt-in scratch-broker tests without touching a Hermes profile."""
import asyncio
import json
import os
import threading
import time
import types
import unittest
import uuid
from unittest import mock

from rabbitmq_bus import client, config, protocol, tools


class ProtocolTests(unittest.TestCase):
    def test_roundtrip_and_correlation(self):
        msg = protocol.envelope("alice", "bob", "hello")
        self.assertEqual(protocol.decode(protocol.encode(msg), "bob", {"alice"}, user_id="agent.alice"), msg)
        response = protocol.envelope("bob", "alice", "hi", kind="response", correlation_id=msg["correlation_id"], in_reply_to=msg["message_id"])
        self.assertEqual(response["correlation_id"], msg["message_id"])
        self.assertEqual(response["in_reply_to"], msg["message_id"])
        self.assertEqual(protocol.decode(protocol.encode(response), "alice", {"bob"}, user_id="agent.bob"), response)

    def test_rejects_missing_malformed_or_forged_identity(self):
        body = protocol.encode(protocol.envelope("alice", "bob", "hello"))
        for user_id in (None, "", "alice", "agent.bob", "Agent.alice", "agent.alice ", b"agent.alice", 42):
            with self.subTest(user_id=user_id), self.assertRaises(ValueError):
                protocol.decode(body, "bob", {"alice", "bob"}, user_id=user_id)
        with self.assertRaises(TypeError):  # callers cannot accidentally omit validation
            protocol.decode(body, "bob", {"alice"})

    def test_registry_mode_accepts_only_the_authenticated_gateway_principal(self):
        message = protocol.envelope("alice", "bob", "via HTTP")
        accepted = protocol.decode(protocol.encode(message), "bob", {"alice"},
                                   user_id=protocol.HTTP_GATEWAY_USER, gateway_mode=True)
        self.assertEqual(accepted, message)
        for user_id in (None, "agent.alice", "service.other"):
            with self.subTest(user_id=user_id), self.assertRaises(ValueError):
                protocol.decode(protocol.encode(message), "bob", {"alice"},
                                user_id=user_id, gateway_mode=True)

    def test_rejects_wrong_peer_and_oversize(self):
        msg = protocol.envelope("alice", "bob", "hello")
        with self.assertRaises(ValueError):
            protocol.decode(protocol.encode(msg), "bob", {"mallory"}, user_id="agent.alice")
        with self.assertRaises(ValueError):
            protocol.envelope("alice", "bob", "x" * 300000)
        # A message addressed to a different recipient is rejected even when the sender is allowed.
        with self.assertRaises(ValueError):
            protocol.decode(protocol.encode(msg), "carol", {"alice"}, user_id="agent.alice")

    def test_allows_self_send(self):
        # Shared-identity deployments rely on sender == recipient being permitted.
        msg = protocol.envelope("shared", "shared", "loopback")
        decoded = protocol.decode(protocol.encode(msg), "shared", {"shared"}, user_id="agent.shared")
        self.assertEqual((decoded["sender"], decoded["recipient"]), ("shared", "shared"))

    def test_tool_registered_and_returns_publish_failure(self):
        registrations = []
        tools.register_tools(types.SimpleNamespace(register_tool=lambda **kw: registrations.append(kw)))
        self.assertEqual([entry["name"] for entry in registrations],
                         ["rabbitmq_send", "rabbitmq_discover_agents"])
        self.assertEqual(registrations[0]["schema"]["parameters"]["required"], ["recipient", "text"])
        self.assertEqual(registrations[1]["schema"]["parameters"]["properties"], {})
        with mock.patch.object(tools.Config, "load", return_value=types.SimpleNamespace(
                url="amqps://agent.alice@broker/hermes", agent="alice", allowed={"bob"}, registry_url=None)), \
             mock.patch.object(client, "publish_once", side_effect=RuntimeError("secret")):
            result = json.loads(tools.rabbitmq_send({"recipient": "bob", "text": "hi", "wait_seconds": 0}))
        self.assertFalse(result["success"])
        self.assertNotIn("secret", str(result))


class RegistryAllowlistTests(unittest.TestCase):
    def test_dynamic_directory_refreshes_live_consumer_and_reply_router(self):
        router = tools._ReplyRouter()
        initial = config.Config("amqps://agent.alice@broker/hermes", "alice", frozenset({"bob"}))
        consumer = types.SimpleNamespace(config=initial)
        owner = types.SimpleNamespace(bus_config=initial, consumer=consumer)
        self.assertTrue(router.attach(initial, owner))
        self.assertTrue(router.activate(initial, owner))

        refreshed = config.Config("amqps://agent.alice@broker/hermes", "alice",
                                  frozenset({"bob", "carol"}))
        self.assertTrue(router.refresh_config(refreshed))
        key = tools._key(refreshed)
        self.assertEqual(router.allowed[key], frozenset({"bob", "carol"}))
        self.assertEqual(owner.bus_config.allowed, frozenset({"bob", "carol"}))
        self.assertEqual(consumer.config.allowed, frozenset({"bob", "carol"}))
        router.detach(refreshed, owner)


class ConfigTests(unittest.TestCase):
    def load(self, url, agent="alice", allow_insecure=""):
        values = {"RABBITMQ_URL": url, "RABBITMQ_AGENT_ID": agent,
                  "RABBITMQ_ALLOWED_AGENTS": "bob", "RABBITMQ_ALLOW_INSECURE": allow_insecure,
                  "RABBITMQ_REGISTRY_URL": "", "RABBITMQ_REGISTRY_TOKEN": "",
                  "RABBITMQ_DISPLAY_NAME": "", "RABBITMQ_DESCRIPTION": "",
                  "RABBITMQ_SERVICES_JSON": ""}
        with mock.patch.object(config, "secret", side_effect=lambda key: values[key]):
            return config.Config.load()

    def test_username_matches_after_url_decoding(self):
        cfg = self.load("amqps://agent%2Ealice:secret@broker/hermes")
        self.assertEqual(cfg.agent, "alice")
        self.assertEqual(cfg.allowed, frozenset({"bob"}))
        self.assertNotIn("secret", repr(cfg))

    def test_wrong_or_missing_username_and_insecure_url_rejected(self):
        for url in ("amqps://agent.bob:secret@broker/hermes", "amqps://guest:secret@broker/hermes",
                    "amqps://broker/hermes", "amqps://Agent.alice:secret@broker/hermes"):
            with self.subTest(url=url), self.assertRaises(ValueError):
                self.load(url)
        with self.assertRaises(ValueError):
            self.load("amqp://agent.alice:secret@broker/hermes")
        self.assertEqual(self.load("amqp://agent.alice:secret@broker/hermes", allow_insecure="1").agent, "alice")


class PublisherTests(unittest.TestCase):
    def setUp(self):
        self.cfg = types.SimpleNamespace(url="redacted", agent="alice")
        self.msg = protocol.envelope("alice", "bob", "hello")
        self.channel = mock.Mock()
        self.conn = mock.Mock(is_open=True)
        self.conn.channel.return_value = self.channel
        self.pika = types.SimpleNamespace(BlockingConnection=mock.Mock(return_value=self.conn),
                                          BasicProperties=lambda **kw: types.SimpleNamespace(**kw))
        self.params = types.SimpleNamespace(credentials=types.SimpleNamespace(username="agent.alice"))

    def test_publishes_validated_user_id_and_retains_topology(self):
        with mock.patch.object(client, "_pika", return_value=self.pika), mock.patch.object(client, "_params", return_value=self.params):
            client.publish_once(self.cfg, self.msg)
        self.channel.confirm_delivery.assert_called_once_with()
        kw = self.channel.basic_publish.call_args.kwargs
        self.assertEqual((kw["exchange"], kw["routing_key"], kw["mandatory"]), ("agents.messages", "agent.bob", True))
        self.assertEqual(kw["properties"].user_id, "agent.alice")
        self.assertEqual(kw["properties"].app_id, "alice")
        self.assertEqual(kw["properties"].delivery_mode, 2)
        self.assertEqual(kw["body"], protocol.encode(self.msg))
        self.conn.close.assert_called_once_with()

    def test_registry_publish_uses_http_without_forwarding_sender(self):
        cfg = types.SimpleNamespace(url="amqps://agent.alice@broker/hermes", agent="alice",
                                    registry_url="https://registry.tailnet", registry_token="per-agent-token")
        message = protocol.envelope("alice", "bob", "hello")
        result = {"status": "broker_confirmed", "message_id": message["message_id"],
                  "correlation_id": message["correlation_id"]}
        with mock.patch.object(client.registry_client, "send_message", return_value=result) as http_send, \
             mock.patch.object(client, "publish_once") as direct_publish:
            published = client.publish_message(cfg, message)
        http_send.assert_called_once_with(
            cfg.registry_url, cfg.registry_token, message_id=message["message_id"],
            recipient="bob", kind="request", text="hello",
            correlation_id=message["correlation_id"], in_reply_to=None)
        direct_publish.assert_not_called()
        self.assertEqual(published, result)

    def test_manual_publish_keeps_unique_amqp_identity(self):
        cfg = types.SimpleNamespace(url="amqps://agent.alice@broker/hermes", agent="alice",
                                    registry_url=None, registry_token=None)
        message = protocol.envelope("alice", "bob", "hello")
        with mock.patch.object(client, "publish_once") as direct_publish, \
             mock.patch.object(client.registry_client, "send_message") as http_send:
            client.publish_message(cfg, message)
        direct_publish.assert_called_once_with(cfg, message)
        http_send.assert_not_called()

    def test_rejects_sender_or_auth_account_mismatch_before_connection(self):
        with mock.patch.object(client, "_pika", return_value=self.pika), mock.patch.object(client, "_params", return_value=self.params):
            with self.assertRaises(ValueError):
                client.publish_once(self.cfg, dict(self.msg, sender="bob"))
            self.params.credentials.username = "agent.bob"
            with self.assertRaises(ValueError):
                client.publish_once(self.cfg, self.msg)
        self.pika.BlockingConnection.assert_not_called()


class ConsumerTests(unittest.TestCase):
    def setUp(self):
        self.loop = mock.Mock()
        self.deliver = mock.Mock()
        self.consumer = client.Consumer(types.SimpleNamespace(agent="bob", allowed={"alice"}), self.loop, self.deliver)
        self.channel = mock.Mock()
        self.method = types.SimpleNamespace(delivery_tag=42)
        self.body = protocol.encode(protocol.envelope("alice", "bob", "hello"))

    def test_bad_envelope_rejected(self):
        self.consumer._on_delivery(self.channel, self.method, None, b"bad")
        self.channel.basic_reject.assert_called_once_with(42, requeue=False)

    def test_missing_and_spoofed_identity_rejected_without_delivery(self):
        for properties in (None, types.SimpleNamespace(user_id=None), types.SimpleNamespace(user_id=""),
                           types.SimpleNamespace(user_id="agent.bob")):
            with self.subTest(properties=properties):
                self.channel.reset_mock()
                self.consumer._on_delivery(self.channel, self.method, properties, self.body)
                self.channel.basic_reject.assert_called_once_with(42, requeue=False)
                self.loop.call_soon_threadsafe.assert_not_called()

    def test_registered_consumer_accepts_gateway_identity_only(self):
        cfg = types.SimpleNamespace(agent="bob", allowed={"alice"}, registry_url="https://registry.tailnet")
        consumer = client.Consumer(cfg, self.loop, self.deliver)
        properties = types.SimpleNamespace(user_id=protocol.HTTP_GATEWAY_USER)
        consumer._on_delivery(self.channel, self.method, properties, self.body)
        self.loop.call_soon_threadsafe.assert_called_once()
        self.assertEqual(self.loop.call_soon_threadsafe.call_args.args[1]["sender"], "alice")

        self.channel.reset_mock()
        self.loop.reset_mock()
        properties = types.SimpleNamespace(user_id="agent.alice")
        consumer._on_delivery(self.channel, self.method, properties, self.body)
        self.channel.basic_reject.assert_called_once_with(42, requeue=False)
        self.loop.call_soon_threadsafe.assert_not_called()

    def test_registered_consumer_rejects_unlisted_peer_before_dispatch(self):
        cfg = types.SimpleNamespace(agent="bob", allowed={"alice"}, registry_url="https://registry.tailnet")
        consumer = client.Consumer(cfg, self.loop, self.deliver)
        body = protocol.encode(protocol.envelope("mallory", "bob", "hello"))
        properties = types.SimpleNamespace(user_id=protocol.HTTP_GATEWAY_USER)
        consumer._on_delivery(self.channel, self.method, properties, body)
        self.channel.basic_reject.assert_called_once_with(42, requeue=False)
        self.loop.call_soon_threadsafe.assert_not_called()

    def test_valid_identity_admitted_and_ack_on_completion(self):
        self.consumer._on_delivery(self.channel, self.method, types.SimpleNamespace(user_id="agent.alice"), self.body)
        callback, message, settle = self.loop.call_soon_threadsafe.call_args.args
        self.assertIs(callback, self.deliver)
        self.assertEqual(message["sender"], "alice")
        self.channel.basic_ack.assert_not_called()
        settle(True)
        self.channel.connection.add_callback_threadsafe.call_args.args[0]()
        self.channel.basic_ack.assert_called_once_with(42)


LIVE = all(os.environ.get(name) for name in ("RABBITMQ_TEST_URL", "RABBITMQ_TEST_ALICE_URL", "RABBITMQ_TEST_BOB_URL"))


@unittest.skipUnless(LIVE, "supply all three RABBITMQ_TEST_* URLs for a disposable broker")
class LiveBrokerTests(unittest.TestCase):
    """Use existing exchange and unique expiring queues, never existing inboxes."""
    def setUp(self):
        import pika
        self.pika = pika
        self.admin_url = os.environ["RABBITMQ_TEST_URL"]
        self.alice_url = os.environ["RABBITMQ_TEST_ALICE_URL"]
        self.bob_url = os.environ["RABBITMQ_TEST_BOB_URL"]
        params = [pika.URLParameters(url) for url in (self.admin_url, self.alice_url, self.bob_url)]
        self.assertEqual([(p.host, p.port, p.virtual_host) for p in params], [(params[0].host, params[0].port, params[0].virtual_host)] * 3)
        self.assertEqual([p.credentials.username for p in params[1:]], ["agent.alice", "agent.bob"])
        self.conn = pika.BlockingConnection(params[0])
        self.addCleanup(lambda: self.conn.close() if self.conn.is_open else None)
        self.channel = self.conn.channel()
        # Server-named queue will expire even if an assertion or process fails.
        self.queue = self.channel.queue_declare(queue="", durable=False, exclusive=False, auto_delete=False,
                                                arguments={"x-expires": 120000}).method.queue
        self.destination = "t" + uuid.uuid4().hex
        self.channel.queue_bind(queue=self.queue, exchange=client.MESSAGES, routing_key="agent." + self.destination)

    def test_real_consumer_admission_and_ack(self):
        loop = asyncio.new_event_loop()
        loop_thread = threading.Thread(target=loop.run_forever, daemon=True)
        loop_thread.start()
        received = threading.Event()
        got, settles = [], []
        def deliver(data, settle):
            got.append(data)
            settles.append(settle)
            received.set()
        cfg = types.SimpleNamespace(url=self.admin_url, agent=self.destination, allowed={"alice"})
        consumer = client.Consumer(cfg, loop, deliver, queue_name=self.queue)
        try:
            self.assertTrue(consumer.start())
            msg = protocol.envelope("alice", self.destination, "delivered")
            client.publish_once(types.SimpleNamespace(url=self.alice_url, agent="alice"), msg)
            self.assertTrue(received.wait(10))
            self.assertEqual(got, [msg])
            received.clear()
            settles[0](False)
            self.assertTrue(received.wait(15), "message was not redelivered")
            self.assertEqual(got, [msg, msg])
            settles[1](True)
            time.sleep(1.2)
            consumer.stop()
            method, _, _ = self.channel.basic_get(queue=self.queue, auto_ack=False)
            self.assertIsNone(method)
        finally:
            consumer.stop()
            loop.call_soon_threadsafe(loop.stop)
            loop_thread.join(5)
            loop.close()

    def test_confirmed_publish_and_unroutable(self):
        cfg = types.SimpleNamespace(url=self.alice_url, agent="alice")
        msg = protocol.envelope("alice", self.destination, "live")
        client.publish_once(cfg, msg)
        method, props, body = self.channel.basic_get(queue=self.queue, auto_ack=False)
        self.assertIsNotNone(method)
        self.assertEqual(protocol.decode(body, self.destination, {"alice"}, user_id=props.user_id), msg)
        self.assertEqual(props.user_id, "agent.alice")
        self.assertEqual(props.delivery_mode, 2)
        self.assertEqual(props.correlation_id, msg["correlation_id"])
        self.channel.basic_ack(method.delivery_tag)
        missing = protocol.envelope("alice", "n" + uuid.uuid4().hex, "live")
        with self.assertRaises(self.pika.exceptions.UnroutableError):
            client.publish_once(cfg, missing)

    def test_broker_refuses_forged_user_id(self):
        bob = self.pika.BlockingConnection(self.pika.URLParameters(self.bob_url))
        try:
            ch = bob.channel()
            ch.confirm_delivery()
            msg = protocol.envelope("alice", self.destination, "forged")
            with self.assertRaises(self.pika.exceptions.ChannelClosedByBroker) as caught:
                ch.basic_publish(exchange=client.MESSAGES, routing_key="agent." + self.destination,
                                 body=protocol.encode(msg), mandatory=True,
                                 properties=self.pika.BasicProperties(user_id="agent.alice"))
            self.assertEqual(caught.exception.reply_code, 406)
            method, _, _ = self.channel.basic_get(queue=self.queue, auto_ack=False)
            self.assertIsNone(method)
        finally:
            if bob.is_open:
                bob.close()

    def test_consumer_rejects_broker_accepted_missing_or_wrong_identity(self):
        bob = self.pika.BlockingConnection(self.pika.URLParameters(self.bob_url))
        try:
            ch = bob.channel()
            ch.confirm_delivery()
            msg = protocol.envelope("alice", self.destination, "spoof")
            loop = mock.Mock()
            consumer = client.Consumer(types.SimpleNamespace(agent=self.destination, allowed={"alice"}), loop, mock.Mock())
            for user_id in (None, "agent.bob"):
                with self.subTest(user_id=user_id):
                    ch.basic_publish(exchange=client.MESSAGES, routing_key="agent." + self.destination,
                                     body=protocol.encode(msg), mandatory=True,
                                     properties=self.pika.BasicProperties(user_id=user_id))
                    method, props, body = self.channel.basic_get(queue=self.queue, auto_ack=False)
                    self.assertIsNotNone(method)
                    self.assertEqual(props.user_id, user_id)
                    consumer._on_delivery(self.channel, method, props, body)
                    loop.call_soon_threadsafe.assert_not_called()
                    method, _, _ = self.channel.basic_get(queue=self.queue, auto_ack=False)
                    self.assertIsNone(method)
        finally:
            if bob.is_open:
                bob.close()

    def test_running_consumer_rejects_spoofs_and_admits_real_alice(self):
        loop = asyncio.new_event_loop()
        loop_thread = threading.Thread(target=loop.run_forever, daemon=True)
        loop_thread.start()
        received = threading.Event()
        got, settles = [], []
        def deliver(data, settle):
            got.append(data)
            settles.append(settle)
            received.set()
        cfg = types.SimpleNamespace(url=self.admin_url, agent=self.destination, allowed={"alice"})
        consumer = client.Consumer(cfg, loop, deliver, queue_name=self.queue)
        bob = None
        try:
            self.assertTrue(consumer.start())
            bob = self.pika.BlockingConnection(self.pika.URLParameters(self.bob_url))
            channel = bob.channel()
            channel.confirm_delivery()
            forged = protocol.envelope("alice", self.destination, "spoof")
            for user_id in (None, "agent.bob"):
                channel.basic_publish(exchange=client.MESSAGES, routing_key="agent." + self.destination,
                                      body=protocol.encode(forged), mandatory=True,
                                      properties=self.pika.BasicProperties(user_id=user_id))
            valid = protocol.envelope("alice", self.destination, "real")
            client.publish_once(types.SimpleNamespace(url=self.alice_url, agent="alice"), valid)
            self.assertTrue(received.wait(10))
            self.assertEqual(got, [valid])
            settles[0](True)
            time.sleep(1.2)
            consumer.stop()
            method, _, _ = self.channel.basic_get(queue=self.queue, auto_ack=False)
            self.assertIsNone(method)
        finally:
            if bob is not None and bob.is_open:
                bob.close()
            consumer.stop()
            loop.call_soon_threadsafe(loop.stop)
            loop_thread.join(5)
            loop.close()


if __name__ == "__main__":
    unittest.main()
