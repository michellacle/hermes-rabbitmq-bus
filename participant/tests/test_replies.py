"""Reply routing with the installed Hermes adapter API and simulated transport.

No live gateway runner, model, broker, or user profile is used by these tests.
"""
import asyncio
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import threading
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
    from rabbitmq_bus import adapter, client, protocol, tools
    HERMES_AVAILABLE = True
except ImportError:
    HERMES_AVAILABLE = False


class FakeConsumer:
    def __init__(self, config, loop, callback):
        self.stopped = False

    def start(self):
        return True

    def stop(self):
        self.stopped = True


@unittest.skipUnless(HERMES_AVAILABLE, "set HERMES_SOURCE and use the Hermes runtime")
class DiscoveryReplyTests(unittest.TestCase):
    def test_namespaced_plugin_registry_and_two_peer_simulation(self):
        # A subprocess with a throwaway home exercises real plugin discovery;
        # no current user or Hermes profile is modified.
        root = Path(__file__).resolve().parents[1]
        with tempfile.TemporaryDirectory(prefix="rabbit-reply-discovery-") as directory:
            home = Path(directory)
            plugin_dir = home / "hermes" / "plugins" / "rabbitmq-bus"
            plugin_dir.parent.mkdir(parents=True)
            shutil.copytree(root / "rabbitmq_bus", plugin_dir,
                            ignore=shutil.ignore_patterns("__pycache__", "*.pyc"))
            (home / "hermes" / "config.yaml").write_text(
                "plugins:\n  enabled:\n    - rabbitmq_bus-platform\n", encoding="utf-8")
            env = os.environ.copy()
            env.update(HOME=str(home), HERMES_HOME=str(home / "hermes"),
                       XDG_CACHE_HOME=str(home / "cache"), TMPDIR=str(home),
                       PYTHONDONTWRITEBYTECODE="1", HERMES_DISABLE_LAZY_INSTALLS="1")
            for key in list(env):
                if key.startswith("RABBITMQ_"):
                    env.pop(key)
            process = subprocess.run([sys.executable, str(root / "tests" / "isolated_reply_probe.py")],
                                     env=env, capture_output=True, text=True, timeout=60)
            self.assertEqual(process.returncode, 0, process.stdout + process.stderr)
            self.assertIn("ISOLATED_DISCOVERY_REGISTRY_TWO_PEER_SIMULATION_OK", process.stdout)


@unittest.skipUnless(HERMES_AVAILABLE, "set HERMES_SOURCE and use the Hermes runtime")
class ReplyTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        from gateway.platform_registry import PlatformEntry, platform_registry
        platform_registry.register(PlatformEntry(name="rabbitmq_bus", label="RabbitMQ Bus",
            adapter_factory=adapter.RabbitMQAdapter, check_fn=lambda: True))
        self.addCleanup(platform_registry.unregister, "rabbitmq_bus")
        self.cfg = types.SimpleNamespace(agent="alice", allowed={"bob", "carol"}, url="test-only")
        self.patches = [mock.patch.object(tools.Config, "load", return_value=self.cfg),
                        mock.patch.object(adapter, "Consumer", FakeConsumer)]
        for patch in self.patches:
            patch.start()
            self.addCleanup(patch.stop)
        self.bus = adapter.RabbitMQAdapter(PlatformConfig())
        self.assertTrue(await self.bus.connect())
        self.addAsyncCleanup(self.bus.disconnect)
        self.events = []
        async def fallback(event):
            self.events.append(event)
            event._gateway_accepted = True
        self.bus.handle_message = fallback
        self.loop = asyncio.get_running_loop()
        self.published = asyncio.Queue()
        def publish(config, data):
            self.loop.call_soon_threadsafe(self.published.put_nowait, data)
        patch = mock.patch.object(client, "publish_message", side_effect=publish)
        self.publisher = patch.start()
        self.addCleanup(patch.stop)

    def response(self, req, text="answer", sender=None):
        return protocol.envelope(sender or req["recipient"], "alice", text, kind="response",
                                 correlation_id=req["correlation_id"], in_reply_to=req["message_id"])

    async def call(self, **args):
        return json.loads(await asyncio.to_thread(tools.rabbitmq_send, args))

    async def test_reply_goes_to_call_without_new_gateway_turn_full_text(self):
        task = asyncio.create_task(self.call(recipient="bob", text="question", wait_seconds=5))
        request = await asyncio.wait_for(self.published.get(), 2)
        text = "entire peer reply\nsecond line ☃\n" + "x" * 20000
        reply = self.response(request, text)
        settled = []
        await self.bus._dispatch(reply, settled.append)
        result = await asyncio.wait_for(task, 2)
        self.assertEqual(result["status"], "reply_received")
        self.assertEqual(result["response"], reply)
        self.assertEqual(settled, [True])
        self.assertEqual(self.events, [])

    async def test_fast_reply_while_publish_is_still_running(self):
        settled = []
        def publish_immediately(config, request):
            reply = self.response(request)
            future = asyncio.run_coroutine_threadsafe(self.bus._dispatch(reply, settled.append), self.loop)
            future.result(timeout=2)
        self.publisher.side_effect = publish_immediately
        result = await asyncio.wait_for(self.call(recipient="bob", text="x", wait_seconds=5), 3)
        self.assertEqual(result["status"], "reply_received")
        self.assertEqual(settled, [True])
        self.assertEqual(self.events, [])

    async def test_concurrent_calls_are_matched_by_request_peer_and_correlation(self):
        one = asyncio.create_task(self.call(recipient="bob", text="one", correlation_id="shared", wait_seconds=5))
        two = asyncio.create_task(self.call(recipient="carol", text="two", correlation_id="shared", wait_seconds=5))
        requests = [await asyncio.wait_for(self.published.get(), 2) for _ in range(2)]
        by_peer = {r["recipient"]: r for r in requests}
        bob = by_peer["bob"]
        wrong_peer = self.response(bob, "not bob", sender="carol")
        wrong_corr = self.response(bob, "wrong correlation")
        wrong_corr["correlation_id"] = "different"
        wrong_id = self.response(bob, "wrong request")
        wrong_id["in_reply_to"] = "other"
        for invalid in (wrong_peer, wrong_corr, wrong_id):
            self.assertFalse(tools._router.accept(self.cfg, self.bus, invalid))
        self.assertFalse(one.done())
        self.assertFalse(two.done())
        settles = []
        await self.bus._dispatch(self.response(by_peer["carol"], "second"), settles.append)
        await self.bus._dispatch(self.response(bob, "first"), settles.append)
        a, b = await asyncio.wait_for(asyncio.gather(one, two), 2)
        self.assertEqual((a["response"]["text"], b["response"]["text"]), ("first", "second"))
        self.assertEqual(settles, [True, True])
        self.assertEqual(self.events, [])

    async def test_timeout_and_late_reply_fall_back_to_separate_session(self):
        task = asyncio.create_task(self.call(recipient="bob", text="x", wait_seconds=1))
        request = await asyncio.wait_for(self.published.get(), 2)
        result = await asyncio.wait_for(task, 3)
        self.assertEqual(result["status"], "reply_timeout")
        self.assertEqual(result["message_id"], request["message_id"])
        settles = []
        await self.bus._dispatch(self.response(request, "late"), settles.append)
        self.assertEqual(settles, [True])
        self.assertEqual(len(self.events), 1)
        self.assertIn("late", self.events[0].text)
        self.assertFalse((await self.bus.send("bob", "do not loop", reply_to=self.events[0].message_id)).success)

    async def test_disconnect_wakes_waiter_and_prevents_new_publish(self):
        task = asyncio.create_task(self.call(recipient="bob", text="x", wait_seconds=20))
        await asyncio.wait_for(self.published.get(), 2)
        await self.bus.disconnect()
        result = await asyncio.wait_for(task, 2)
        self.assertEqual(result["status"], "listener_disconnected")
        self.publisher.reset_mock()
        missing = await self.call(recipient="bob", text="never sent")
        self.assertFalse(missing["success"])
        self.assertIn("not sent", missing["error"])
        self.publisher.assert_not_called()
        # Explicit fire-and-forget remains available without a gateway listener.
        async_result = await self.call(recipient="bob", text="async", wait_seconds=0)
        self.assertEqual(async_result["status"], "broker_confirmed")
        self.publisher.assert_called_once()

    async def test_inbound_processing_rejects_nested_wait_until_completion(self):
        incoming = protocol.envelope("bob", "alice", "incoming")
        settled = []
        await self.bus._dispatch(incoming, settled.append)
        self.publisher.reset_mock()
        result = await self.call(recipient="carol", text="nested", wait_seconds=1)
        self.assertIn("deadlock", result["error"])
        self.publisher.assert_not_called()
        await self.bus.on_processing_complete(self.events[0], ProcessingOutcome.SUCCESS)
        self.assertEqual(settled, [True])
        task = asyncio.create_task(self.call(recipient="bob", text="now allowed", wait_seconds=5))
        request = await asyncio.wait_for(self.published.get(), 2)
        await self.bus._dispatch(self.response(request), lambda ok: None)
        self.assertTrue((await asyncio.wait_for(task, 2))["success"])

    async def test_reply_before_publish_error_is_not_lost(self):
        settled = []
        def publish_then_fail(config, request):
            future = asyncio.run_coroutine_threadsafe(
                self.bus._dispatch(self.response(request, "received before confirm error"), settled.append), self.loop)
            future.result(timeout=2)
            raise ValueError("credential should not appear")
        self.publisher.side_effect = publish_then_fail
        result = await asyncio.wait_for(self.call(recipient="bob", text="x", wait_seconds=5), 3)
        self.assertEqual(result["status"], "reply_received")
        self.assertEqual(result["publish_confirmation"], "unknown")
        self.assertEqual(result["response"]["text"], "received before confirm error")
        self.assertNotIn("credential", json.dumps(result))
        self.assertEqual(settled, [True])

    async def test_invalid_wait_and_publish_error_do_not_leak(self):
        for value in (True, -1, 121, 0.5, "1"):
            result = await self.call(recipient="bob", text="x", wait_seconds=value)
            self.assertFalse(result["success"])
        self.publisher.assert_not_called()
        self.publisher.side_effect = RuntimeError("amqp://secret")
        result = await self.call(recipient="bob", text="x", wait_seconds=1)
        self.assertFalse(result["success"])
        self.assertNotIn("secret", json.dumps(result))
        self.assertEqual(len(tools._router.waiters), 0)

    async def test_connect_cancellation_releases_listener_reservation(self):
        await self.bus.disconnect()
        started, stopped = threading.Event(), threading.Event()
        class SlowConsumer(FakeConsumer):
            def start(self):
                started.set()
                stopped.wait(4)
                return False
            def stop(self):
                stopped.set()
        with mock.patch.object(adapter, "Consumer", SlowConsumer):
            task = asyncio.create_task(self.bus.connect())
            self.assertTrue(await asyncio.to_thread(started.wait, 2))
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
            self.assertTrue(stopped.is_set())
        self.assertTrue(await self.bus.connect())

    async def test_stopping_listener_blocks_second_local_consumer(self):
        entered, release = threading.Event(), threading.Event()
        def slow_stop():
            entered.set()
            release.wait(3)
        self.bus.consumer.stop = slow_stop
        stopping = asyncio.create_task(self.bus.disconnect())
        self.assertTrue(await asyncio.to_thread(entered.wait, 2))
        second = adapter.RabbitMQAdapter(PlatformConfig())
        try:
            self.assertFalse(await second.connect())
        finally:
            release.set()
            await asyncio.wait_for(stopping, 2)
        self.assertTrue(await second.connect())
        await second.disconnect()

    async def test_changed_allowlist_cannot_attach_or_send_through_stale_listener(self):
        changed = types.SimpleNamespace(agent="alice", allowed={"bob"}, url="test-only")
        with mock.patch.object(tools.Config, "load", return_value=changed):
            second = adapter.RabbitMQAdapter(PlatformConfig())
            self.assertFalse(await second.connect())
            result = await self.call(recipient="carol", text="x", wait_seconds=1)
        self.assertFalse(result["success"])
        self.assertIn("recipient is not in RABBITMQ_ALLOWED_AGENTS", result["error"])
        self.publisher.assert_not_called()

    async def test_duplicate_listener_is_refused(self):
        second = adapter.RabbitMQAdapter(PlatformConfig())
        self.assertFalse(await second.connect())
        self.assertIsNone(second.consumer)
        await second.disconnect()
        task = asyncio.create_task(self.call(recipient="bob", text="x", wait_seconds=5))
        request = await asyncio.wait_for(self.published.get(), 2)
        await self.bus._dispatch(self.response(request), lambda ok: None)
        self.assertTrue((await asyncio.wait_for(task, 2))["success"])

    async def test_exact_duplicate_only_while_waiter_exists(self):
        request = protocol.envelope("alice", "bob", "x")
        waiter = tools._router.prepare(self.cfg, request)
        reply = self.response(request)
        self.assertTrue(tools._router.accept(self.cfg, self.bus, reply))
        self.assertTrue(tools._router.accept(self.cfg, self.bus, reply.copy()))
        self.assertFalse(tools._router.accept(self.cfg, self.bus, self.response(request, "different")))
        self.assertEqual(tools._router.finish(self.cfg, waiter)[0], reply)
        self.assertFalse(tools._router.accept(self.cfg, self.bus, reply))


if __name__ == "__main__":
    unittest.main()
