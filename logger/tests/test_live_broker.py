"""Optional integration test using a uniquely prefixed scratch queue."""
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest
import uuid

URL = os.environ.get("AUDIT_TEST_RABBITMQ_URL")
PIKA_AVAILABLE = importlib.util.find_spec("pika") is not None


@unittest.skipUnless(URL and PIKA_AVAILABLE, "requires AUDIT_TEST_RABBITMQ_URL and pika")
class LiveRabbitMQTest(unittest.TestCase):
    def test_delivery_persisted_and_acknowledged(self):
        import pika
        assert URL is not None
        connection = pika.BlockingConnection(pika.URLParameters(URL))
        channel = connection.channel()
        queue = "hermes-audit-test-" + uuid.uuid4().hex
        channel.queue_declare(queue=queue, durable=True)
        identity = str(uuid.uuid4())
        body = "Full live audit message: café\nsecond line"
        with tempfile.TemporaryDirectory() as directory:
            env = dict(os.environ, RABBITMQ_URL=URL, AUDIT_LOG_DIR=directory, AUDIT_DURABILITY="strict",
                       PYTHONDONTWRITEBYTECODE="1")
            script_dir = str(Path(__file__).resolve().parents[1])
            script = ("import sys; from pathlib import Path; "
                      "sys.path.insert(0, sys.argv[1]); import audit_logger as a; "
                      "a.run(a.Config.from_env(), queue_name=sys.argv[2])")
            daemon = subprocess.Popen([sys.executable, "-c", script, script_dir, queue], env=env, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
            assert daemon.stderr is not None
            try:
                channel.confirm_delivery()
                channel.basic_publish(exchange="", routing_key=queue, body=body.encode(), properties=pika.BasicProperties(delivery_mode=2, message_id=identity, headers={"purpose": "live-test"}), mandatory=True)
                deadline = time.monotonic() + 15
                result = None
                while time.monotonic() < deadline:
                    files = list(Path(directory).glob("audit-*.jsonl"))
                    if files:
                        try:
                            lines = files[0].read_text().splitlines()
                            records = [json.loads(line) for line in lines]
                            result = next((record for record in records if record["properties"]["message_id"] == identity), None)
                        except (json.JSONDecodeError, UnicodeDecodeError):
                            pass
                    status = channel.queue_declare(queue=queue, durable=True, passive=True)
                    if result and status.method.message_count == 0:
                        break
                    if daemon.poll() is not None:
                        self.fail("daemon exited early: " + daemon.stderr.read().decode(errors="replace"))
                    time.sleep(0.1)
                self.assertIsNotNone(result, "message was not written")
                assert result is not None
                self.assertEqual(result["message"], body)
                self.assertEqual(result["properties"]["headers"]["purpose"], "live-test")
                # A ready count of zero alone does not prove ack. Stop the consumer;
                # an unacked message would be requeued and become ready again.
                # Give the daemon time to transmit the ack before terminating it.
                time.sleep(0.5)
                daemon.terminate()
                daemon.wait(timeout=5)
                deadline = time.monotonic() + 5
                while time.monotonic() < deadline:
                    method, _, _ = channel.basic_get(queue, auto_ack=False)
                    if method:
                        channel.basic_nack(method.delivery_tag, requeue=True)
                        self.fail("message was requeued after daemon stopped")
                    time.sleep(0.1)
            finally:
                if daemon.poll() is None:
                    daemon.kill()
                    daemon.wait(timeout=5)
                daemon.stderr.close()
                channel.queue_delete(queue=queue)
                connection.close()


if __name__ == "__main__":
    unittest.main()
