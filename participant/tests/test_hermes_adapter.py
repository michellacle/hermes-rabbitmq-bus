"""Exercise the adapter against the installed Hermes API without loading a profile."""
import asyncio
import os
import sys
import types
import unittest
from unittest import mock

HERMES = os.environ.get("HERMES_SOURCE")
if HERMES and HERMES not in sys.path:
    sys.path.insert(0, HERMES)
try:
    import hermes_bootstrap  # noqa: F401
    from gateway.config import PlatformConfig
    from gateway.platforms.event import ProcessingOutcome
    from rabbitmq_bus import adapter, protocol
    HERMES_AVAILABLE = True
except ImportError:
    HERMES_AVAILABLE = False


@unittest.skipUnless(HERMES_AVAILABLE, "set HERMES_SOURCE and use the Hermes runtime")
class HermesAdapterTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        from gateway.platform_registry import PlatformEntry, platform_registry
        platform_registry.register(PlatformEntry(name="rabbitmq_bus", label="RabbitMQ Bus", adapter_factory=adapter.RabbitMQAdapter, check_fn=lambda: True))
        self.addCleanup(platform_registry.unregister, "rabbitmq_bus")
        cfg = types.SimpleNamespace(agent="bob", allowed={"alice"}, url="redacted")
        with mock.patch.object(adapter.Config, "load", return_value=cfg):
            self.bus = adapter.RabbitMQAdapter(PlatformConfig())

    async def test_dispatch_request_and_confirm_reply(self):
        incoming = protocol.envelope("alice", "bob", "hello")
        admissions = []
        settled = []
        async def handle(event):
            admissions.append(event)
            event._gateway_accepted = True
        self.bus.handle_message = handle
        await self.bus._dispatch(incoming, settled.append)
        event = admissions[0]
        self.assertEqual(event.source.user_id, "alice")
        self.assertFalse(event.allow_gateway_control)
        published = []
        with mock.patch.object(adapter, "publish_once", side_effect=lambda cfg, data: published.append(data)):
            result = await self.bus.send("alice", "answer", reply_to=incoming["message_id"])
        self.assertTrue(result.success)
        self.assertEqual(published[0]["kind"], "response")
        self.assertEqual(published[0]["in_reply_to"], incoming["message_id"])
        self.assertEqual(published[0]["correlation_id"], incoming["correlation_id"])
        await self.bus.on_processing_complete(event, ProcessingOutcome.SUCCESS)
        self.assertEqual(settled, [True])

    async def test_failed_admission_requeues_and_response_cannot_loop(self):
        settled = []
        async def handle(event):
            event._gateway_accepted = False
        self.bus.handle_message = handle
        msg = protocol.envelope("alice", "bob", "hello")
        await self.bus._dispatch(msg, settled.append)
        self.assertEqual(settled, [False])
        response = protocol.envelope("alice", "bob", "done", kind="response")
        async def accept(event):
            event._gateway_accepted = True
        self.bus.handle_message = accept
        await self.bus._dispatch(response, settled.append)
        self.assertEqual(settled, [False, True])
        result = await self.bus.send("alice", "do not send", reply_to=response["message_id"])
        self.assertFalse(result.success)

    def test_platform_registration_matches_installed_signature(self):
        import inspect
        from hermes_cli.plugins import PluginContext
        captured = []
        adapter.register(types.SimpleNamespace(register_platform=lambda **kw: captured.append(kw)))
        inspect.signature(PluginContext.register_platform).bind(None, **captured[0])
        self.assertEqual(captured[0]["name"], "rabbitmq_bus")


if __name__ == "__main__":
    unittest.main()
