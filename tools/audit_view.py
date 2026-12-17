#!/usr/bin/env python3
"""Read local audit JSONL without consuming RabbitMQ messages."""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import sys
import time


def record_matches(record, conversation=None, agent=None):
    message = record.get("message")
    try:
        envelope = json.loads(message) if isinstance(message, str) else {}
    except (json.JSONDecodeError, TypeError):
        envelope = {}
    if not isinstance(envelope, dict):
        envelope = {}
    if conversation and conversation not in (envelope.get("correlation_id"), envelope.get("conversation_id")):
        return False
    if agent and agent not in (envelope.get("sender"), envelope.get("recipient")):
        return False
    return True


def display(record):
    """Expand JSON message bodies while escaping terminal control characters."""
    message = record.get("message")
    try:
        message = json.loads(message) if isinstance(message, str) else message
    except json.JSONDecodeError:
        pass
    output = dict(record)
    output["message"] = message
    return json.dumps(output, ensure_ascii=True, indent=2)


def read_new_files(directory, offsets):
    """Yield complete lines; keep partial trailing writes for the next scan."""
    for path in sorted(directory.glob("audit-????-??-??.jsonl")):
        try:
            flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
            fd = os.open(path, flags)
            with os.fdopen(fd, "rb") as stream:
                st = os.fstat(stream.fileno())
                key = (st.st_dev, st.st_ino)
                previous_key, offset = offsets.get(path, (None, 0))
                if previous_key != key or offset > st.st_size:
                    offset = 0
                stream.seek(offset)
                while True:
                    start = stream.tell()
                    line = stream.readline()
                    if not line or not line.endswith(b"\n"):
                        offsets[path] = (key, start)
                        break
                    offsets[path] = (key, stream.tell())
                    yield line
        except (FileNotFoundError, OSError) as exc:
            if isinstance(exc, FileNotFoundError):
                continue  # Retention can remove a file while we scan.
            raise


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path, help="private directory containing audit-YYYY-MM-DD.jsonl")
    parser.add_argument("--conversation", help="match conversation or correlation ID")
    parser.add_argument("--agent", help="match sender or recipient agent ID")
    parser.add_argument("--follow", action="store_true", help="keep watching after replaying history")
    args = parser.parse_args()
    if not args.directory.is_dir():
        parser.error("audit directory does not exist or is not a directory")
    offsets = {}
    try:
        while True:
            for line in read_new_files(args.directory, offsets):
                try:
                    record = json.loads(line)
                    if not isinstance(record, dict):
                        raise ValueError("record is not an object")
                    if record_matches(record, args.conversation, args.agent):
                        print(display(record), flush=True)
                except (ValueError, UnicodeDecodeError) as exc:
                    print(f"Skipping malformed audit line ({type(exc).__name__})", file=sys.stderr)
            if not args.follow:
                return 0
            time.sleep(1)
    except KeyboardInterrupt:
        return 0
    except OSError as exc:
        print(f"Cannot read audit files: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
