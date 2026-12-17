import importlib.util
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

SOURCE = Path(__file__).resolve().parents[1] / "audit_view.py"
spec = importlib.util.spec_from_file_location("audit_view", SOURCE)
assert spec is not None and spec.loader is not None
view = importlib.util.module_from_spec(spec)
spec.loader.exec_module(view)


def audit(message):
    return {"received_at": "2026-01-01T00:00:00Z", "message": json.dumps(message), "properties": {}, "delivery": {}}


class AuditViewTests(unittest.TestCase):
    def test_filter_and_safe_pretty_display(self):
        record = audit({"sender": "alice", "recipient": "bob", "correlation_id": "case-1", "text": "hello\u001b[31m"})
        self.assertTrue(view.record_matches(record, "case-1", "bob"))
        self.assertFalse(view.record_matches(record, "case-2", "bob"))
        self.assertFalse(view.record_matches(record, "case-1", "eve"))
        rendered = view.display(record)
        self.assertIn("hello\\u001b[31m", rendered)
        self.assertEqual(json.loads(rendered)["message"]["sender"], "alice")

    def test_incremental_scan_holds_partial_line(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            path = directory / "audit-2026-01-01.jsonl"
            path.write_bytes(b'{"message":"one"}\n{"message":')
            offsets = {}
            self.assertEqual(len(list(view.read_new_files(directory, offsets))), 1)
            self.assertEqual(len(list(view.read_new_files(directory, offsets))), 0)
            with path.open("ab") as stream:
                stream.write(b'"two"}\n')
            lines = list(view.read_new_files(directory, offsets))
            self.assertEqual(json.loads(lines[0])["message"], "two")
            (directory / "audit-2026-01-02.jsonl").write_text('{"message":"three"}\n')
            self.assertEqual(len(list(view.read_new_files(directory, offsets))), 1)

    def test_cli_reads_private_files_and_filters(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "audit-2026-01-01.jsonl"
            path.write_text(json.dumps(audit({"sender": "alice", "recipient": "bob", "text": "whole text", "correlation_id": "case-1"})) + "\n" + json.dumps(audit({"sender": "bob", "recipient": "eve", "text": "other"})) + "\n")
            result = subprocess.run([sys.executable, str(SOURCE), tmp, "--agent", "alice"], capture_output=True, text=True, check=True)
            self.assertIn("whole text", result.stdout)
            self.assertNotIn("other", result.stdout)

    def test_symlink_not_followed(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            (directory / "other.txt").write_text("not a log")
            (directory / "audit-2026-01-01.jsonl").symlink_to(directory / "other.txt")
            with self.assertRaises(OSError):
                list(view.read_new_files(directory, {}))


if __name__ == "__main__":
    unittest.main()
