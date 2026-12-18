"""Isolated Hermes discovery + in-memory two-peer transport probe.

Run only with a disposable HERMES_HOME containing a copied enabled plugin.
Uses the installed plugin loader, tool registry and BasePlatformAdapter. The
transport and destination model are simulated; this is not a model test.
"""
import asyncio
import importlib
import json
import types
from unittest import mock

from hermes_cli.plugins import get_plugin_manager
from gateway.config import PlatformConfig
from gateway.platform_registry import platform_registry
from tools.registry import registry

manager = get_plugin_manager()
manager.discover_and_load()
tool_entry = registry.get_entry("rabbitmq_send")
assert tool_entry is not None, "tool not discovered"
platform_entry = platform_registry.get("rabbitmq_bus")
assert platform_entry is not None, "platform not discovered"
package = tool_entry.handler.__module__.rsplit(".", 1)[0]
plugin_tools = importlib.import_module(package + ".tools")
plugin_adapter = importlib.import_module(package + ".adapter")
plugin_client = importlib.import_module(package + ".client")
protocol = importlib.import_module(package + ".protocol")
assert plugin_adapter._router is plugin_tools._router
assert tool_entry.handler is plugin_tools.rabbitmq_send


async def main():
    loop = asyncio.get_running_loop()
    listeners = {}
    audit = []
    settlements = []
    alice_cfg = types.SimpleNamespace(agent="alice", allowed={"bob"}, url="alice-test")
    bob_cfg = types.SimpleNamespace(agent="bob", allowed={"alice"}, url="bob-test")
    configs = {"alice": alice_cfg, "bob": bob_cfg}

    class MemoryConsumer:
        def __init__(self, config, event_loop, deliver):
            self.config, self.deliver = config, deliver
        def start(self):
            listeners[self.config.agent] = self.deliver
            return True
        def stop(self):
            listeners.pop(self.config.agent, None)

    def publish(config, data):
        wire = protocol.encode(data)
        audit.append(wire)  # simulated copy of the complete wire record, not the logger
        target = configs[data["recipient"]]
        validated = protocol.decode(wire, target.agent, target.allowed, user_id=protocol.principal(config.agent))
        loop.call_soon_threadsafe(listeners[target.agent], validated,
                                  lambda ok: settlements.append((validated["kind"], ok)))

    def configure(config):
        with mock.patch.object(plugin_tools.Config, "load", return_value=config):
            return platform_entry.adapter_factory(PlatformConfig())

    alice, bob = configure(alice_cfg), configure(bob_cfg)
    seen = []
    full_reply = "From Bob: line one\nline two ☃\n" + "complete! " * 3000 + "END"
    async def simulated_gateway_handler(event):
        seen.append(event)
        return full_reply
    bob.set_message_handler(simulated_gateway_handler)
    try:
        with mock.patch.object(plugin_adapter, "Consumer", MemoryConsumer), \
             mock.patch.object(plugin_adapter, "publish_message", side_effect=publish), \
             mock.patch.object(plugin_client, "publish_once", side_effect=publish), \
             mock.patch.object(plugin_tools.Config, "load", return_value=alice_cfg):
            assert await alice.connect()
            assert await bob.connect()
            raw = await asyncio.wait_for(asyncio.to_thread(registry.dispatch, "rabbitmq_send",
                {"recipient": "bob", "text": "full request", "wait_seconds": 10}), 15)
            result = json.loads(raw)
            assert result["success"] and result["status"] == "reply_received", result
            assert result["response"]["text"] == full_reply, (
                len(result["response"]["text"]), len(full_reply), repr(result["response"]["text"][-80:]))
            assert result["response"]["in_reply_to"] == result["message_id"]
            assert len(seen) == 1 and "full request" in seen[0].text
            assert len(audit) == 2
            assert json.loads(audit[1])["text"] == full_reply
            for _ in range(100):
                if len(settlements) == 2:
                    break
                await asyncio.sleep(0.01)
            assert sorted(settlements) == [("request", True), ("response", True)], settlements
            print("ISOLATED_DISCOVERY_REGISTRY_TWO_PEER_SIMULATION_OK full_reply_preserved=True")
    finally:
        await alice.disconnect()
        await bob.disconnect()
        await alice.cancel_background_tasks()
        await bob.cancel_background_tasks()


asyncio.run(main())
