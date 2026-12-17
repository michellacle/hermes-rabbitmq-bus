import base64
import datetime as dt
import decimal
import errno
import io
import json
import logging
import os
from pathlib import Path
import stat
import sys
import tempfile
import types
import unittest
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import audit_logger as a


class AuditTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.logs = self.root / "logs"
        self.writer = a.AuditWriter(self.logs)
        self.addCleanup(self.tmp.cleanup)
        self.addCleanup(self.writer.close)
        self.now = dt.datetime(2026, 12, 17, 12, 30, tzinfo=dt.timezone.utc)
        self.path = self.logs / "audit-2026-12-17.jsonl"

    def test_full_utf8_properties_and_modes(self):
        props = types.SimpleNamespace(message_id="unique-1", correlation_id="corr", headers={"number": decimal.Decimal("1.20"), "bytes": b"\xff", "nested": [True, "é"]}, timestamp=123)
        method = types.SimpleNamespace(exchange="bus", routing_key="a.b", redelivered=False, delivery_tag=44)
        body = 'Hello 🌍\n{"secret":"full"}'.encode()
        self.writer.append(body, props, method, self.now)
        record = json.loads(self.path.read_text())
        self.assertEqual(record["message"], body.decode())
        self.assertEqual(record["properties"]["message_id"], "unique-1")
        self.assertEqual(record["properties"]["headers"]["number"]["value"], "1.20")
        self.assertEqual(record["properties"]["headers"]["bytes"]["base64"], "/w==")
        self.assertEqual(record["delivery"]["routing_key"], "a.b")
        self.assertEqual(stat.S_IMODE(self.logs.stat().st_mode), 0o700)
        self.assertEqual(stat.S_IMODE(self.path.stat().st_mode), 0o600)

    def test_non_utf8_preserved(self):
        self.writer.append(b"hello\xff", now=self.now)
        item = json.loads(self.path.read_text())
        self.assertIsNone(item["message"])
        self.assertEqual(base64.b64decode(item["body_base64"]), b"hello\xff")

    def test_acknowledged_full_line_is_kept_when_ack_fails(self):
        channel = mock.Mock()
        channel.basic_ack.side_effect = OSError("connection lost")
        method = types.SimpleNamespace(delivery_tag=1)
        with self.assertRaises(OSError):
            a.on_message(self.writer, channel, method, None, b"same")
        a.on_message(self.writer, mock.Mock(), method, None, b"same")
        path = next(self.logs.iterdir())
        self.assertEqual([json.loads(line)["message"] for line in path.read_text().splitlines()], ["same", "same"])

    def test_ack_only_after_file_and_directory_sync(self):
        events = []
        real_fsync = os.fsync
        def fsync(fd):
            events.append("dir" if fd == self.writer.dir_fd else "file")
            return real_fsync(fd)
        channel = mock.Mock()
        channel.basic_ack.side_effect = lambda **kwargs: events.append("ack")
        method = types.SimpleNamespace(delivery_tag=123)
        with mock.patch.object(a.sys, "platform", "linux"), mock.patch.object(a.os, "fsync", side_effect=fsync):
            a.on_message(self.writer, channel, method, None, b"payload")
        self.assertEqual(events, ["file", "dir", "ack"])
        channel.basic_ack.assert_called_once_with(delivery_tag=123)

    def test_fsync_error_never_acknowledges(self):
        channel = mock.Mock()
        with mock.patch.object(a.os, "fsync", side_effect=OSError("disk failure")):
            with self.assertLogs("audit_logger", level="ERROR"):
                with self.assertRaises(OSError):
                    a.on_message(self.writer, channel, types.SimpleNamespace(delivery_tag=1), None, b"payload")
        channel.basic_ack.assert_not_called()
        self.assertEqual(json.loads(next(self.logs.iterdir()).read_text())["message"], "payload")

    def test_partial_write_error_recovers_on_retry(self):
        self.writer.append(b"old", now=self.now)
        before = self.path.read_bytes()
        real_write = os.write
        calls = []
        def write(fd, payload):
            calls.append(1)
            if len(calls) == 1:
                return real_write(fd, payload[:3])
            raise OSError("out of space")
        with mock.patch.object(a.os, "write", side_effect=write):
            with self.assertRaises(OSError):
                self.writer.append(b"new", now=self.now)
        self.assertTrue(self.path.read_bytes().startswith(before))
        self.writer.append(b"new", now=self.now)
        self.assertEqual([json.loads(line)["message"] for line in self.path.read_text().splitlines()], ["old", "new"])

    def test_recovers_crash_torn_tail(self):
        self.writer.append(b"first", now=self.now)
        with self.path.open("ab") as out:
            out.write(b'{"truncated":')
        self.writer.append(b"second", now=self.now)
        records = [json.loads(line) for line in self.path.read_text().splitlines()]
        self.assertEqual([v["message"] for v in records], ["first", "second"])

    def test_retention_and_symlinks(self):
        for name in ("audit-2026-11-16.jsonl", "audit-2026-11-17.jsonl", "audit-2026-11-18.jsonl", "audit-2026-12-17.jsonl", "audit-2026-11-01.jsonl.extra", "audit-2026-02-30.jsonl"):
            (self.logs / name).write_text("test")
        target = self.root / "target"
        target.write_text("safe")
        (self.logs / "audit-2026-01-01.jsonl").symlink_to(target)
        self.writer.prune(self.now.date())
        self.assertFalse((self.logs / "audit-2026-11-16.jsonl").exists())
        self.assertTrue((self.logs / "audit-2026-11-17.jsonl").exists())
        self.assertTrue((self.logs / "audit-2026-11-18.jsonl").exists())
        self.assertTrue((self.logs / "audit-2026-12-17.jsonl").exists())
        self.assertTrue((self.logs / "audit-2026-11-01.jsonl.extra").exists())
        self.assertTrue((self.logs / "audit-2026-02-30.jsonl").exists())
        self.assertTrue((self.logs / "audit-2026-01-01.jsonl").is_symlink())
        self.assertEqual(target.read_text(), "safe")

    def test_retention_boundary_moves_at_midnight_utc(self):
        dated_file = self.logs / "audit-2026-11-17.jsonl"
        dated_file.write_text("test")
        before_midnight = dt.datetime(2026, 12, 17, 23, 59, 59, tzinfo=a.UTC)
        at_midnight = dt.datetime(2026, 12, 18, 0, 0, tzinfo=a.UTC)
        clock = mock.Mock(wraps=dt.datetime)
        with mock.patch.object(a.dt, "datetime", clock):
            clock.now.return_value = before_midnight
            self.writer.prune()
            self.assertTrue(dated_file.exists())
            clock.now.return_value = at_midnight
            self.writer.prune()
            self.assertFalse(dated_file.exists())

    def test_retention_rechecks_cutoff_after_clock_rollback(self):
        dated_file = self.logs / "audit-2026-11-17.jsonl"
        dated_file.write_text("test")
        clock = mock.Mock(wraps=dt.datetime)
        clock.now.side_effect = [
            dt.datetime(2026, 12, 18, 0, 0, tzinfo=a.UTC),
            dt.datetime(2026, 12, 17, 23, 59, tzinfo=a.UTC),
        ]
        with mock.patch.object(a.dt, "datetime", clock):
            self.writer.prune()
        self.assertTrue(dated_file.exists())

    def test_rejects_insecure_file_symlink_and_hardlink(self):
        self.path.write_text("insecure")
        self.path.chmod(0o644)
        with self.assertRaises(PermissionError):
            self.writer.append(b"x", now=self.now)
        self.path.unlink()
        target = self.root / "target"
        target.write_text("safe")
        self.path.symlink_to(target)
        with self.assertRaises(OSError):
            self.writer.append(b"x", now=self.now)
        self.path.unlink()
        os.link(target, self.path)
        self.path.chmod(0o600)
        with self.assertRaises(PermissionError):
            self.writer.append(b"x", now=self.now)
        self.assertEqual(target.read_text(), "safe")

    def test_parent_sync_failure_refuses_startup(self):
        for code in (errno.EINVAL, errno.EPERM):
            with self.subTest(errno=code), self.assertLogs("audit_logger", level="ERROR"):
                with mock.patch.object(a.os, "fsync", side_effect=OSError(code, "parent fsync failed")):
                    with self.assertRaises(OSError):
                        a.AuditWriter(self.root / ("new-logs-" + str(code)))

    def test_directory_lock_and_insecure_directory(self):
        with self.assertRaises(BlockingIOError):
            a.AuditWriter(self.logs)
        unsafe = self.root / "unsafe"
        unsafe.mkdir(mode=0o755)
        with self.assertRaises(PermissionError):
            a.AuditWriter(unsafe)

    def test_existing_unsafe_directory_symlink_rejected(self):
        alias = self.root / "link"
        alias.symlink_to(self.logs, target_is_directory=True)
        with self.assertRaises(OSError):
            a.AuditWriter(alias)

    def test_cleanup_cannot_unlink_multilink_or_future_files(self):
        old = self.logs / "audit-2026-01-01.jsonl"
        old.write_text("important")
        os.link(old, self.root / "linked")
        future = self.logs / "audit-2027-01-01.jsonl"
        future.write_text("future")
        self.writer.prune(self.now.date())
        self.assertTrue(old.exists())
        self.assertTrue(future.exists())

    def test_nonfinite_headers_tagged(self):
        props = types.SimpleNamespace(headers={"val": float("inf")})
        self.writer.append(b"body", props, now=self.now)
        self.assertEqual(json.loads(self.path.read_text())["properties"]["headers"]["val"], {"$amqp_type": "float", "value": "inf"})

    def test_unknown_property_fails_without_ack(self):
        channel = mock.Mock()
        props = types.SimpleNamespace(headers={"bad": object()})
        with self.assertLogs("audit_logger", level="ERROR"):
            with self.assertRaises(TypeError):
                a.on_message(self.writer, channel, types.SimpleNamespace(delivery_tag=1), props, b"x")
        channel.basic_ack.assert_not_called()

    def test_date_rotation(self):
        self.writer.append(b"one", now=self.now)
        self.writer.append(b"two", now=self.now + dt.timedelta(days=1))
        self.assertEqual(json.loads(self.path.read_text())["message"], "one")
        self.assertEqual(json.loads((self.logs / "audit-2026-12-18.jsonl").read_text())["message"], "two")

    def test_config_validation(self):
        for settings in ({"AUDIT_RETRY_SECONDS": "nan"}, {"AUDIT_LOG_DIR": ""},
                         {"AUDIT_DURABILITY": "fallback"}):
            with self.subTest(settings=settings):
                with mock.patch.dict(os.environ, {"RABBITMQ_URL": "amqp://example", **settings}, clear=True):
                    with self.assertRaises(ValueError):
                        a.Config.from_env()

    def test_close_failure_exits_instead_of_reconnecting(self):
        channel = mock.Mock()
        channel.is_open = True
        conn = mock.Mock(is_open=True)
        conn.channel.return_value = channel
        conn.process_data_events.side_effect = OSError("consumer failure")
        conn.close.side_effect = OSError("close failure")
        pika = types.SimpleNamespace(BlockingConnection=mock.Mock(return_value=conn), URLParameters=lambda url: url)
        with mock.patch.dict(sys.modules, {"pika": pika}):
            with self.assertLogs("audit_logger", level="ERROR"):
                with self.assertRaisesRegex(RuntimeError, "could not close"):
                    a.run(a.Config("amqp://example", self.root / "other", 1))
        pika.BlockingConnection.assert_called_once()

    def test_consumer_uses_preprovisioned_queue_and_closes_on_write_failure(self):
        channel = mock.Mock()
        channel.is_open = True
        conn = mock.Mock()
        conn.is_open = True
        conn.channel.return_value = channel
        def process(**kwargs):
            callback = channel.basic_consume.call_args.kwargs["on_message_callback"]
            callback(channel, types.SimpleNamespace(delivery_tag=4), None, b"x")
        conn.process_data_events.side_effect = process
        pika = types.SimpleNamespace(BlockingConnection=mock.Mock(return_value=conn), URLParameters=lambda url: url)
        config = a.Config("amqp://example", self.logs, 0.01)
        # Release lock held by the fixture before run acquires it.
        self.writer.close()
        self.writer = a.AuditWriter(self.root / "other")
        with mock.patch.dict(sys.modules, {"pika": pika}), mock.patch.object(a.AuditWriter, "append", side_effect=OSError("disk full")), mock.patch.object(a.time, "sleep", side_effect=KeyboardInterrupt):
            with self.assertLogs("audit_logger", level="ERROR"):
                with self.assertRaises(KeyboardInterrupt):
                    a.run(config)
        channel.queue_declare.assert_not_called()
        self.assertEqual(channel.basic_consume.call_args.kwargs["queue"], "audit.log")
        channel.basic_qos.assert_called_once_with(prefetch_count=1)
        self.assertFalse(channel.basic_consume.call_args.kwargs["auto_ack"])
        channel.basic_ack.assert_not_called()
        conn.close.assert_called_once()

    def test_url_is_required_and_hidden_from_repr(self):
        with mock.patch.dict(os.environ, {}, clear=True):
            with self.assertRaises(ValueError):
                a.Config.from_env()
        secret_url = "amqps://name:secret@example.test/%2F"
        with mock.patch.dict(os.environ, {"RABBITMQ_URL": secret_url}, clear=True):
            config = a.Config.from_env()
        self.assertEqual(config.url, secret_url)
        self.assertEqual(config.durability, "strict")
        self.assertNotIn(secret_url, repr(config))
        self.assertNotIn("secret", repr(config))
        with mock.patch.dict(os.environ, {"RABBITMQ_URL": secret_url, "AUDIT_DURABILITY": "file-only"}, clear=True):
            self.assertEqual(a.Config.from_env().durability, "file-only")

    def test_strict_directory_sync_error_never_acknowledges(self):
        real_fsync = os.fsync
        for code in (errno.EINVAL, errno.EPERM, errno.EIO):
            channel = mock.Mock()
            def fsync(fd):
                if fd == self.writer.dir_fd:
                    raise OSError(code, "directory unsupported")
                return real_fsync(fd)
            with self.subTest(errno=code), self.assertLogs("audit_logger", level="ERROR"):
                with mock.patch.object(a.os, "fsync", side_effect=fsync):
                    with self.assertRaises(OSError):
                        a.on_message(self.writer, channel, types.SimpleNamespace(delivery_tag=1), None, b"record")
            channel.basic_ack.assert_not_called()

    def test_file_only_is_explicit_warned_and_file_sync_before_ack(self):
        events = []
        real_fsync = os.fsync
        def fsync(fd):
            events.append("directory" if stat.S_ISDIR(os.fstat(fd).st_mode) else "file")
            return real_fsync(fd)
        with self.assertLogs("audit_logger", level="WARNING") as logs:
            with mock.patch.object(a.sys, "platform", "linux"), mock.patch.object(a.os, "fsync", side_effect=fsync):
                writer = a.AuditWriter(self.root / "file-only", "file-only")
                self.addCleanup(writer.close)
                channel = mock.Mock()
                channel.basic_ack.side_effect = lambda **kwargs: events.append("ack")
                a.on_message(writer, channel, types.SimpleNamespace(delivery_tag=1), None, b"record")
        self.assertEqual(events, ["file", "ack"])
        self.assertIn("acknowledged records may be lost", " ".join(logs.output))

    def test_file_only_sync_failure_never_acknowledges(self):
        with self.assertLogs("audit_logger", level="WARNING"):
            writer = a.AuditWriter(self.root / "file-only-failure", "file-only")
        self.addCleanup(writer.close)
        channel = mock.Mock()
        with self.assertLogs("audit_logger", level="ERROR"):
            with mock.patch.object(a, "sync_file", side_effect=OSError(errno.EIO, "failed")):
                with self.assertRaises(OSError):
                    a.on_message(writer, channel, types.SimpleNamespace(delivery_tag=1), None, b"record")
        channel.basic_ack.assert_not_called()

    def test_darwin_directory_sync_and_fullfsync_precede_ack(self):
        events = []
        channel = mock.Mock()
        channel.basic_ack.side_effect = lambda **kwargs: events.append("ack")
        def fsync(fd):
            self.assertEqual(fd, self.writer.dir_fd)
            events.append("directory")
        def fullsync(fd, command):
            self.assertNotEqual(fd, self.writer.dir_fd)
            self.assertEqual(command, 51)
            events.append("fullfsync")
        with mock.patch.object(a.sys, "platform", "darwin"), \
             mock.patch.object(a.fcntl, "F_FULLFSYNC", 51, create=True), \
             mock.patch.object(a.fcntl, "fcntl", side_effect=fullsync), \
             mock.patch.object(a.os, "fsync", side_effect=fsync):
            a.on_message(self.writer, channel, types.SimpleNamespace(delivery_tag=7), None, b"mac")
        self.assertEqual(events, ["directory", "fullfsync", "ack"])

    def test_darwin_fullfsync_error_no_ack_or_fallback(self):
        channel = mock.Mock()
        with mock.patch.object(a.sys, "platform", "darwin"), \
             mock.patch.object(a.fcntl, "F_FULLFSYNC", 51, create=True), \
             mock.patch.object(a.fcntl, "fcntl", side_effect=OSError(errno.EIO, "failure")), \
             mock.patch.object(a.os, "fsync") as fsync, \
             self.assertLogs("audit_logger", level="ERROR"):
            with self.assertRaises(OSError):
                a.on_message(self.writer, channel, types.SimpleNamespace(delivery_tag=1), None, b"mac")
        fsync.assert_called_once_with(self.writer.dir_fd)
        channel.basic_ack.assert_not_called()

    def test_darwin_file_only_fullfsync_required_before_ack(self):
        events = []
        with mock.patch.object(a.sys, "platform", "darwin"), \
             mock.patch.object(a.fcntl, "F_FULLFSYNC", 51, create=True), \
             mock.patch.object(a.fcntl, "fcntl", side_effect=lambda fd, cmd: events.append("fullfsync")) as fullsync, \
             mock.patch.object(a.os, "fsync", side_effect=AssertionError("directory sync used")), \
             self.assertLogs("audit_logger", level="WARNING"):
            writer = a.AuditWriter(self.root / "mac-file-only", "file-only")
            self.addCleanup(writer.close)
            channel = mock.Mock()
            channel.basic_ack.side_effect = lambda **kwargs: events.append("ack")
            a.on_message(writer, channel, types.SimpleNamespace(delivery_tag=1), None, b"mac")
            self.assertEqual(events, ["fullfsync", "ack"])
            channel.reset_mock()
            fullsync.side_effect = OSError(errno.ENOTSUP, "unsupported")
            with self.assertRaises(OSError):
                a.on_message(writer, channel, types.SimpleNamespace(delivery_tag=2), None, b"mac")
            channel.basic_ack.assert_not_called()

    def test_darwin_missing_fullfsync_refuses_both_policies(self):
        with mock.patch.object(a.sys, "platform", "darwin"), \
             mock.patch.dict(a.fcntl.__dict__), self.assertLogs("audit_logger", level="ERROR"):
            a.fcntl.__dict__.pop("F_FULLFSYNC", None)
            for policy in ("strict", "file-only"):
                with self.subTest(policy=policy), self.assertRaises(OSError) as caught:
                    a.AuditWriter(self.root / ("missing-" + policy), policy)
                self.assertEqual(caught.exception.errno, errno.ENOTSUP)

    def test_exceptions_and_pika_logs_do_not_disclose_url(self):
        secret = "name:pa%24ss%40word"
        url = "amqps://" + secret + "@example.test/%2F?token=also-secret"
        stream = io.StringIO()
        handler = logging.StreamHandler(stream)
        root = logging.getLogger()
        root.addHandler(handler)
        self.addCleanup(root.removeHandler, handler)
        pika_log = logging.getLogger("pika")
        original_handlers, original_propagate = pika_log.handlers[:], pika_log.propagate
        self.addCleanup(lambda: setattr(pika_log, "handlers", original_handlers))
        self.addCleanup(lambda: setattr(pika_log, "propagate", original_propagate))
        def bad_url(value):
            logging.getLogger("pika.connection").error("pika diagnostic %s", value)
            raise ValueError("bad URL: " + value + " decoded password pa$ss@word")
        pika = types.SimpleNamespace(URLParameters=bad_url, BlockingConnection=mock.Mock())
        with mock.patch.dict(sys.modules, {"pika": pika}), \
             mock.patch.object(a.time, "sleep", side_effect=KeyboardInterrupt):
            with self.assertRaises(KeyboardInterrupt):
                a.run(a.Config(url, self.root / "leak-test", 1))
        text = stream.getvalue()
        self.assertIn("consumer stopped", text)
        for sensitive in (url, secret, "pa$ss@word", "also-secret"):
            self.assertNotIn(sensitive, text)
        self.assertNotIn("Traceback", text)

    def test_main_does_not_log_exception_contents(self):
        with mock.patch.object(a, "run", side_effect=ValueError("url and secret")), \
             mock.patch.object(a.Config, "from_env", return_value=mock.Mock()):
            with self.assertLogs("audit_logger", level="ERROR") as logs:
                self.assertEqual(a.main(), 1)
        self.assertNotIn("secret", " ".join(logs.output))
        self.assertNotIn("Traceback", " ".join(logs.output))

    def test_write_failure_does_not_log_exception_contents(self):
        writer = mock.Mock()
        writer.append.side_effect = ValueError("sensitive message or credentials")
        channel = mock.Mock()
        with self.assertLogs("audit_logger", level="ERROR") as logs:
            with self.assertRaises(ValueError):
                a.on_message(writer, channel, types.SimpleNamespace(delivery_tag=1), None, b"private")
        self.assertNotIn("sensitive", " ".join(logs.output))
        self.assertNotIn("Traceback", " ".join(logs.output))
        channel.basic_ack.assert_not_called()


if __name__ == "__main__":
    unittest.main()
