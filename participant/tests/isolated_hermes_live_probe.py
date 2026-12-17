"""Verify a manually copied plugin via Hermes discovery and a disposable broker.

Run only in a disposable HOME/HERMES_HOME and against a scratch broker. Requires
Hermes' interpreter, TEST_PIKA_SITE, RABBITMQ_TEST_URL (admin),
RABBITMQ_TEST_ALICE_URL (agent.testalice), and RABBITMQ_URL (agent.testbob).
The test users need write access to test.hermes.* exchanges, and testbob needs
read access to test.hermes.* queues. All URLs must name the same broker/vhost.
This exercises a simulated handler, not a model or an actual gateway runner.
"""
import asyncio
import importlib
import os
import sys
import uuid

sys.path.insert(0, os.environ["TEST_PIKA_SITE"])
import pika
from hermes_cli.plugins import get_plugin_manager
from tools.registry import registry
from gateway.platform_registry import platform_registry
from gateway.config import load_gateway_config, Platform

manager = get_plugin_manager()
manager.discover_and_load()
plugin = next(v for k, v in manager._plugins.items() if "rabbitmq" in k)
assert plugin.enabled and not plugin.error
assert registry.get_entry("rabbitmq_send")
entry = platform_registry.get("rabbitmq_bus")
assert entry and entry.check_fn()
pconfig = load_gateway_config().platforms[Platform("rabbitmq_bus")]
assert pconfig.enabled
print("DISCOVERY_OK tool=registered platform=rabbitmq_bus env_enabled=True", flush=True)
module = plugin.module
proto = importlib.import_module(module.__name__ + ".protocol")
transport = importlib.import_module(module.__name__ + ".client")
name = "test.hermes." + uuid.uuid4().hex
alice, bob = "testalice", "testbob"
exchange = name
qa, qb = name + ".alice", name + ".bob"
params = [pika.URLParameters(os.environ[key]) for key in
          ("RABBITMQ_TEST_URL", "RABBITMQ_TEST_ALICE_URL", "RABBITMQ_URL")]
assert len({(p.host, p.port, p.virtual_host) for p in params}) == 1
assert [p.credentials.username for p in params[1:]] == ["agent.testalice", "agent.testbob"]
conn = pika.BlockingConnection(params[0])
ch = conn.channel()
ch.exchange_declare(exchange=exchange, exchange_type="direct", durable=False, auto_delete=True)
for q, agent in ((qa, alice), (qb, bob)):
    ch.queue_declare(queue=q, durable=False, arguments={"x-expires": 120000})
    ch.queue_bind(queue=q, exchange=exchange, routing_key="agent." + agent)
transport.MESSAGES = exchange


async def main():
    a = entry.adapter_factory(pconfig)
    original_consumer = transport.Consumer
    adapter_mod = importlib.import_module(module.__name__ + ".adapter")
    # Override only this plugin's queue in this test to avoid touching the
    # production inbox namespace. No Hermes core functions are replaced.
    adapter_mod.Consumer = lambda cfg, loop, cb: original_consumer(cfg, loop, cb, queue_name=qb)
    seen = []

    async def handler(event):
        seen.append(event)
        print("GATEWAY_HANDLER", event.message_id, event.source.thread_id, event.source.chat_id, flush=True)
        return "simulated gateway answer"

    a.set_message_handler(handler)
    try:
        assert await a.connect(), "connect failed"
        msg = proto.envelope(alice, bob, "test request")
        transport.publish_once(type("C", (), {"url": os.environ["RABBITMQ_TEST_ALICE_URL"], "agent": alice})(), msg)
        got = None
        for _ in range(200):
            method, props, body = ch.basic_get(qa, auto_ack=False)
            if method:
                got = proto.decode(body, alice, {bob}, user_id=props.user_id)
                ch.basic_ack(method.delivery_tag)
                break
            await asyncio.sleep(.1)
        print("REQUEST_HANDLER_SEEN", len(seen), flush=True)
        print("BROKER_RESPONSE", got, flush=True)
        assert got is not None, "no broker response"
        assert got["in_reply_to"] == msg["message_id"] and got["correlation_id"] == msg["correlation_id"]
        await asyncio.sleep(.5)
    finally:
        await a.disconnect()
        await a.cancel_background_tasks()


try:
    asyncio.run(main())
finally:
    conn.close()
