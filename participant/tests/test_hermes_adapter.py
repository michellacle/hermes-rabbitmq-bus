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
        from dataclasses import replace
        from gateway.platform_registry import PlatformEntry, platform_registry
        metadata = {}
        adapter.register(types.SimpleNamespace(register_platform=lambda **kw: metadata.update(kw)))
        self.platform_entry = PlatformEntry(**metadata)
        self.policy_entry = replace(self.platform_entry, trusted_inbound=False)
        platform_registry.register(self.platform_entry)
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
        with mock.patch.object(adapter, "publish_message", side_effect=lambda cfg, data: published.append(data)):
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
        self.assertTrue(captured[0]["trusted_inbound"])

    def _gateway_authz_harness(self):
        from gateway.authz_mixin import GatewayAuthorizationMixin

        class AuthzHarness(GatewayAuthorizationMixin):
            def __init__(self, adapter):
                class PolicyOnlyAdapter:
                    def __init__(self, wrapped):
                        self.wrapped = wrapped
                        self.authorization_is_upstream = False

                    def __getattr__(self, name):
                        return getattr(self.wrapped, name)

                self.adapters = {adapter.platform: PolicyOnlyAdapter(adapter)}
                self.config = types.SimpleNamespace(platforms={})
                self.pairing_store = None
                self.pairing_stores = {}

            def _adapter_profile_for_source(self, source):
                return None

            def _chat_scoped_grant(self, source, adapter_profile, is_group, allow_adapter_delegation):
                return False

        return AuthzHarness(self.bus)

    def test_registry_mode_authorizes_current_roster_peer_through_gateway(self):
        self.bus.bus_config = types.SimpleNamespace(
            agent="compute-department", allowed={"super-intelligence-dev"}, url="redacted",
            registry_url="https://registry.tailnet", registry_token="test-only",
            display_name="Compute Department", description="", services=(),
        )
        source = self.bus.build_source(
            chat_id="super-intelligence-dev", chat_name="super-intelligence-dev", chat_type="dm",
            user_id="super-intelligence-dev", user_name="super-intelligence-dev",
        )
        runner = self._gateway_authz_harness()
        self.assertFalse(self.platform_entry.allowed_users_env)
        with mock.patch("gateway.authz_mixin._registry_entry", return_value=self.policy_entry), \
             mock.patch("gateway.authz_mixin._auth_env",
                        side_effect=lambda name: "hermes" if name == "RABBITMQ_ALLOWED_AGENTS" else ""):
            self.assertTrue(runner._is_user_authorized(source))

    def test_registry_mode_denies_peer_missing_from_live_roster(self):
        self.bus.bus_config = types.SimpleNamespace(
            agent="compute-department", allowed={"super-intelligence-dev"}, url="redacted",
            registry_url="https://registry.tailnet", registry_token="test-only",
            display_name="Compute Department", description="", services=(),
        )
        source = self.bus.build_source(
            chat_id="unregistered-peer", chat_name="unregistered-peer", chat_type="dm",
            user_id="unregistered-peer", user_name="unregistered-peer",
        )
        runner = self._gateway_authz_harness()
        with mock.patch("gateway.authz_mixin._registry_entry", return_value=self.policy_entry), \
             mock.patch("gateway.authz_mixin._auth_env",
                        side_effect=lambda name: "hermes" if name == "RABBITMQ_ALLOWED_AGENTS" else ""):
            self.assertFalse(runner._is_user_authorized(source))

    def test_manual_mode_uses_static_configured_allowlist_for_gateway_authz(self):
        self.bus.bus_config = types.SimpleNamespace(
            agent="compute-department", allowed={"manual-peer"}, url="redacted",
            registry_url=None, registry_token=None,
            display_name="Compute Department", description="", services=(),
        )
        allowed = self.bus.build_source(
            chat_id="manual-peer", chat_name="manual-peer", chat_type="dm",
            user_id="manual-peer", user_name="manual-peer",
        )
        denied = self.bus.build_source(
            chat_id="not-listed", chat_name="not-listed", chat_type="dm",
            user_id="not-listed", user_name="not-listed",
        )
        runner = self._gateway_authz_harness()
        self.assertFalse(self.bus.bus_config.registry_url)
        with mock.patch("gateway.authz_mixin._registry_entry", return_value=self.policy_entry), \
             mock.patch("gateway.authz_mixin._auth_env",
                        side_effect=lambda name: "manual-peer" if name == "RABBITMQ_ALLOWED_AGENTS" else ""):
            self.assertTrue(runner._is_user_authorized(allowed))
            self.assertFalse(runner._is_user_authorized(denied))

    async def test_gateway_authz_tracks_registry_refresh(self):
        old_config = types.SimpleNamespace(
            agent="compute-department", allowed={"old-peer"}, url="redacted",
            registry_url="https://registry.tailnet", registry_token="test-only",
            display_name="Compute Department", description="", services=(),
        )
        refreshed_config = types.SimpleNamespace(
            agent="compute-department", allowed={"super-intelligence-dev"}, url="redacted",
            registry_url="https://registry.tailnet", registry_token="test-only",
            display_name="Compute Department", description="", services=(),
        )
        self.bus.bus_config = old_config
        source = self.bus.build_source(
            chat_id="super-intelligence-dev", chat_name="super-intelligence-dev", chat_type="dm",
            user_id="super-intelligence-dev", user_name="super-intelligence-dev",
        )
        runner = self._gateway_authz_harness()

        def refresh(config):
            self.bus.bus_config = config
            return True

        with mock.patch("gateway.authz_mixin._registry_entry", return_value=self.policy_entry), \
             mock.patch("gateway.authz_mixin._auth_env",
                        side_effect=lambda name: "hermes" if name == "RABBITMQ_ALLOWED_AGENTS" else ""):
            self.assertFalse(runner._is_user_authorized(source))
            with mock.patch.object(adapter, "update_presence"), \
                 mock.patch.object(adapter.Config, "load", return_value=refreshed_config), \
                 mock.patch.object(adapter._router, "refresh_config", side_effect=refresh):
                await self.bus._send_presence()
            self.assertTrue(runner._is_user_authorized(source))

    async def test_registry_authorized_peer_passes_native_admission_recheck(self):
        from pathlib import Path
        from tempfile import TemporaryDirectory
        from gateway.config import GatewayConfig, Platform
        from gateway.platforms.event import MessageEvent, MessageType
        from gateway.run import GatewayRunner
        from gateway.session_envelope import snapshot_native
        from persistence.core.errors import AuthorityRefusal

        self.bus.bus_config = types.SimpleNamespace(
            agent="compute-department", allowed={"super-intelligence-dev"}, url="redacted",
            registry_url="https://registry.tailnet", registry_token="",
            display_name="Compute Department", description="", services=(),
        )
        incoming = protocol.envelope("super-intelligence-dev", "compute-department", "test-only")
        loop = asyncio.get_running_loop()

        class FakeConnection:
            def add_callback_threadsafe(self, callback):
                callback()

            def close(self):
                pass

        class FakeChannel:
            def __init__(self):
                self.connection = FakeConnection()
                self.is_open = True
                self.acked = []
                self.rejected = []

            def basic_ack(self, tag):
                self.acked.append(tag)

            def basic_reject(self, tag, requeue=False):
                self.rejected.append((tag, requeue))

        with TemporaryDirectory() as temporary:
            runner = GatewayRunner(GatewayConfig(sessions_dir=Path(temporary) / "sessions"))
            runner.adapters = {Platform("rabbitmq_bus"): self.bus}
            snapshots = []
            processed = asyncio.Event()

            async def handle(event):
                snapshots.append(snapshot_native(runner, event))
                event._gateway_accepted = True
                await self.bus.on_processing_complete(event, ProcessingOutcome.SUCCESS)
                processed.set()

            self.bus.handle_message = handle
            consumer = adapter.Consumer(self.bus.bus_config, loop, self.bus._receive)
            good_channel = FakeChannel()
            with mock.patch("gateway.authz_mixin._registry_entry", return_value=self.platform_entry), \
                 mock.patch("gateway.authz_mixin._auth_env",
                            side_effect=lambda name: "hermes" if name == "RABBITMQ_ALLOWED_AGENTS" else ""):
                consumer._on_delivery(
                    good_channel, types.SimpleNamespace(delivery_tag=41),
                    types.SimpleNamespace(user_id=protocol.HTTP_GATEWAY_USER), protocol.encode(incoming),
                )
                await asyncio.wait_for(processed.wait(), 1)
                self.assertEqual(good_channel.acked, [41])
                self.assertEqual(good_channel.rejected, [])
                self.assertEqual(snapshots[0]["native_text_v1"]["source"]["user_id"], "super-intelligence-dev")

                bad_channel = FakeChannel()
                unlisted = protocol.envelope("mallory", "compute-department", "unlisted")
                consumer._on_delivery(
                    bad_channel, types.SimpleNamespace(delivery_tag=42),
                    types.SimpleNamespace(user_id=protocol.HTTP_GATEWAY_USER), protocol.encode(unlisted),
                )
                self.assertEqual(bad_channel.rejected, [(42, False)])
                await asyncio.sleep(0)
                self.assertEqual(len(snapshots), 1)

                invalid_identity_channel = FakeChannel()
                consumer._on_delivery(
                    invalid_identity_channel, types.SimpleNamespace(delivery_tag=43),
                    types.SimpleNamespace(user_id="agent.super-intelligence-dev"), protocol.encode(incoming),
                )
                self.assertEqual(invalid_identity_channel.rejected, [(43, False)])
                await asyncio.sleep(0)
                self.assertEqual(len(snapshots), 1)

                denied_source = self.bus.build_source(
                    chat_id="super-intelligence-dev", chat_name="super-intelligence-dev", chat_type="dm",
                    user_id="super-intelligence-dev", user_name="super-intelligence-dev",
                )
                denied_event = MessageEvent(
                    text="fail-closed", message_type=MessageType.TEXT, source=denied_source,
                    message_id="native-authz-fail-closed", allow_gateway_control=False,
                )
                with mock.patch("gateway.authz_mixin._registry_entry", return_value=self.policy_entry):
                    with self.assertRaises(AuthorityRefusal):
                        snapshot_native(runner, denied_event)

    def test_registry_mode_rejects_unlisted_peer_before_gateway_admission(self):
        message = protocol.envelope("unregistered-peer", "compute-department", "test-only")
        with self.assertRaises(ValueError):
            protocol.decode(
                protocol.encode(message), "compute-department", {"super-intelligence-dev"},
                user_id=protocol.HTTP_GATEWAY_USER, gateway_mode=True,
            )

    async def test_registry_presence_precedes_consumer_and_heartbeats_cancel(self):
        loop = asyncio.get_running_loop()
        heartbeat_seen = asyncio.Event()
        order = []

        class FakeConsumer:
            def start(self):
                order.append("consumer-start")
                return True

            def stop(self):
                order.append("consumer-stop")

        self.bus.bus_config = types.SimpleNamespace(
            agent="alice", allowed={"bob"}, url="redacted", registry_url="https://registry.tailnet",
            registry_token="registry-token", display_name="Alice", description="analysis",
            services=({"name": "research", "description": "Research"},))

        def presence(*args):
            order.append("presence")
            if order.count("presence") >= 2:
                loop.call_soon_threadsafe(heartbeat_seen.set)

        with mock.patch.object(adapter._router, "attach", return_value=True), \
             mock.patch.object(adapter._router, "activate", return_value=True), \
             mock.patch.object(adapter._router, "deactivate"), \
             mock.patch.object(adapter._router, "detach"), \
             mock.patch.object(adapter, "PRESENCE_INTERVAL", 0.01), \
             mock.patch.object(adapter, "update_presence", side_effect=presence), \
             mock.patch.object(adapter.Config, "load", return_value=self.bus.bus_config), \
             mock.patch.object(adapter, "Consumer", side_effect=lambda *a, **kw: FakeConsumer()):
            self.assertTrue(await self.bus.connect())
            self.assertEqual(order[:2], ["presence", "consumer-start"])
            heartbeat = self.bus._presence_task
            self.assertIsNotNone(heartbeat)
            await asyncio.wait_for(heartbeat_seen.wait(), 1)
            await self.bus.disconnect()
            self.assertTrue(heartbeat.done())
            self.assertEqual(order[-1], "consumer-stop")

    async def test_initial_presence_failure_fails_closed(self):
        self.bus.bus_config = types.SimpleNamespace(
            agent="alice", allowed={"bob"}, url="redacted", registry_url="https://registry.tailnet",
            registry_token="registry-token", display_name="Alice", description="analysis",
            services=({"name": "research", "description": "Research"},))
        with mock.patch.object(adapter._router, "attach", return_value=True), \
             mock.patch.object(adapter._router, "detach") as detach, \
             mock.patch.object(adapter, "update_presence", side_effect=RuntimeError("private value")), \
             mock.patch.object(adapter, "Consumer") as consumer:
            self.assertFalse(await self.bus.connect())
        consumer.assert_not_called()
        detach.assert_called_once_with(self.bus.bus_config, self.bus)


if __name__ == "__main__":
    unittest.main()
