#!/usr/bin/env python3
"""Record RabbitMQ audit deliveries under an explicit sync policy."""
from __future__ import annotations

import base64
import datetime as dt
import decimal
import errno
import json
import logging
import os
import math
import fcntl
import re
import stat
import sys
import time
from dataclasses import dataclass, field
from pathlib import Path

LOG = logging.getLogger("audit_logger")
UTC = dt.timezone.utc
NAME = re.compile(r"audit-(\d{4}-\d{2}-\d{2})\.jsonl\Z")


PROPERTY_NAMES = ("content_type", "content_encoding", "headers", "delivery_mode", "priority",
                  "correlation_id", "reply_to", "expiration", "message_id", "timestamp",
                  "type", "user_id", "app_id", "cluster_id")


def json_value(value):
    """Preserve AMQP field table values that are not native JSON types."""
    if value is None or isinstance(value, (str, bool, int)):
        return value
    if isinstance(value, float):
        if math.isfinite(value):
            return value
        return {"$amqp_type": "float", "value": repr(value)}
    if isinstance(value, bytes):
        return {"$amqp_type": "bytes", "base64": base64.b64encode(value).decode("ascii")}
    if isinstance(value, dt.datetime):
        return {"$amqp_type": "datetime", "value": value.isoformat()}
    if isinstance(value, decimal.Decimal):
        return {"$amqp_type": "decimal", "value": str(value)}
    if isinstance(value, (list, tuple)):
        return [json_value(v) for v in value]
    if isinstance(value, dict):
        if any(not isinstance(k, str) for k in value):
            raise TypeError("AMQP field table keys must be strings")
        return {k: json_value(v) for k, v in value.items()}
    raise TypeError(f"unsupported AMQP property type: {type(value).__name__}")


@dataclass(frozen=True)
class Config:
    url: str = field(repr=False)
    directory: Path
    retry_seconds: float
    durability: str = "strict"

    @classmethod
    def from_env(cls):
        url = os.environ.get("RABBITMQ_URL")
        raw_directory = os.environ.get("AUDIT_LOG_DIR", "./audit-logs")
        directory = Path(raw_directory)
        retry = float(os.environ.get("AUDIT_RETRY_SECONDS", "5"))
        durability = os.environ.get("AUDIT_DURABILITY", "strict")
        if (not url or not raw_directory or not math.isfinite(retry)
                or not (0 < retry <= 3600) or durability not in ("strict", "file-only")):
            raise ValueError("invalid logger configuration")
        return cls(url, directory, retry, durability)


def error_kind(exc: Exception) -> str:
    """Return diagnostic metadata only, never exception text or traceback."""
    code = getattr(exc, "errno", None)
    if type(code) is int:
        return f"{type(exc).__name__}, {errno.errorcode.get(code, 'unknown errno')}"
    return type(exc).__name__


def sync_file(fd: int):
    if sys.platform == "darwin":
        # Do not silently fall back to the weaker macOS fsync.
        command = getattr(fcntl, "F_FULLFSYNC", None)
        if command is None:
            LOG.error("macOS F_FULLFSYNC unavailable; refusing to acknowledge")
            raise OSError(errno.ENOTSUP, "F_FULLFSYNC unavailable")
        fcntl.fcntl(fd, command)
    else:
        os.fsync(fd)


def sync_directory(fd: int):
    try:
        os.fsync(fd)
    except OSError as exc:
        LOG.error("directory fsync failed (%s); strict policy cannot continue", error_kind(exc))
        raise


class AuditWriter:
    """Use directory-relative, no-follow opens; directory must be service-private."""

    def __init__(self, directory: Path, durability: str = "strict"):
        if durability not in ("strict", "file-only"):
            raise ValueError("invalid durability policy")
        if sys.platform == "darwin" and not hasattr(fcntl, "F_FULLFSYNC"):
            LOG.error("macOS F_FULLFSYNC unavailable; refusing to start")
            raise OSError(errno.ENOTSUP, "F_FULLFSYNC unavailable")
        self.durability = durability
        if durability == "file-only":
            LOG.warning("file-only policy: directory entries are not synced; acknowledged records may be lost after a crash")
        directory.mkdir(mode=0o700, parents=False, exist_ok=True)
        info = os.stat(directory, follow_symlinks=False)
        if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) & 0o077:
            raise PermissionError("audit directory must be owned by the service user and inaccessible to group/others")
        # A newly created log directory also needs its parent entry synced;
        # otherwise a power loss could lose the directory after messages were acked.
        if durability == "strict":
            parent_fd = os.open(directory.parent, os.O_RDONLY | os.O_DIRECTORY)
            try:
                sync_directory(parent_fd)
            finally:
                os.close(parent_fd)
        self.dir_fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            info = os.fstat(self.dir_fd)
            if info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) & 0o077:
                raise PermissionError("audit directory must be owned by the service user and inaccessible to group/others")
            fcntl.flock(self.dir_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BaseException:
            os.close(self.dir_fd)
            raise

    def close(self):
        os.close(self.dir_fd)

    def append(self, body: bytes, properties=None, method=None, now: dt.datetime | None = None):
        now = now or dt.datetime.now(UTC)
        if now.tzinfo is None:
            raise ValueError("timestamp must be timezone-aware")
        now = now.astimezone(UTC)
        # Preserve non-UTF-8 payloads as well; do not drop a poison message.
        try:
            message = body.decode("utf-8")
            binary = None
        except UnicodeDecodeError:
            message = None
            binary = base64.b64encode(body).decode("ascii")
        record = {"received_at": now.isoformat().replace("+00:00", "Z"),
                  "message": message,
                  "properties": {name: json_value(getattr(properties, name, None))
                                 for name in PROPERTY_NAMES},
                  "delivery": {name: json_value(getattr(method, name, None))
                               for name in ("exchange", "routing_key", "redelivered")}}
        if binary is not None:
            record["body_base64"] = binary
        payload = (json.dumps(record, ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8")
        name = f"audit-{now.date().isoformat()}.jsonl"
        flags = os.O_RDWR | os.O_APPEND | os.O_CREAT | os.O_NOFOLLOW | os.O_NONBLOCK
        try:
            existing = os.stat(name, dir_fd=self.dir_fd, follow_symlinks=False)
        except FileNotFoundError:
            existing = None
        if existing is not None and not stat.S_ISREG(existing.st_mode):
            raise PermissionError("audit path is not a regular file")
        fd = os.open(name, flags, 0o600, dir_fd=self.dir_fd)
        try:
            info = os.fstat(fd)
            if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid()
                    or stat.S_IMODE(info.st_mode) & 0o077 or info.st_nlink != 1):
                raise PermissionError("audit file must be a private, singly linked regular file owned by the service user")
            # Discard only an incomplete tail; a torn acknowledged record is
            # possible if the storage did not provide the expected guarantees.
            start = info.st_size
            if start and os.pread(fd, 1, start - 1) != b"\n":
                pos = start
                while pos:
                    chunk_start = max(0, pos - 65536)
                    chunk = os.pread(fd, pos - chunk_start, chunk_start)
                    if not chunk:
                        raise OSError("failed to read incomplete audit tail")
                    index = chunk.rfind(b"\n")
                    if index >= 0:
                        start = chunk_start + index + 1
                        break
                    pos = chunk_start
                else:
                    start = 0
                os.ftruncate(fd, start)
                sync_file(fd)
            view = memoryview(payload)
            while view:
                written = os.write(fd, view)
                if written <= 0:
                    raise OSError("audit file write made no progress")
                view = view[written:]
            # Never roll back after a failed sync: a complete or partially durable
            # record may already exist. A later retry repairs torn tails.
            if self.durability == "strict" and sys.platform == "darwin":
                # Flush directory metadata before F_FULLFSYNC asks the device
                # to flush previously synced writes on the same volume.
                sync_directory(self.dir_fd)
                sync_file(fd)
            else:
                sync_file(fd)
                if self.durability == "strict":
                    sync_directory(self.dir_fd)
        finally:
            os.close(fd)

    def prune(self, today: dt.date | None = None):
        """Keep today and the previous 30 UTC dates; never follow links."""
        cutoff = (today or dt.datetime.now(UTC).date()) - dt.timedelta(days=30)
        for name in os.listdir(self.dir_fd):
            match = NAME.fullmatch(name)
            if not match:
                continue
            try:
                day = dt.date.fromisoformat(match.group(1))
            except ValueError:
                continue
            if day >= cutoff:
                continue
            try:
                info = os.stat(name, dir_fd=self.dir_fd, follow_symlinks=False)
                if today is None and day >= dt.datetime.now(UTC).date() - dt.timedelta(days=30):
                    # Re-check against clock rollback before deleting.
                    continue
                if stat.S_ISREG(info.st_mode) and info.st_uid == os.geteuid() and info.st_nlink == 1:
                    # This daemon closes every file before pruning and holds an
                    # exclusive directory lock. Other writers must honor that lock.
                    os.unlink(name, dir_fd=self.dir_fd)
            except FileNotFoundError:
                continue


def on_message(writer, channel, method, properties, body):
    try:
        writer.append(body, properties, method)
    except Exception as exc:
        LOG.error("audit write failed (%s); stopping consumer without acknowledging", error_kind(exc))
        # Let connection teardown requeue the unacknowledged delivery. Avoid an
        # immediate requeue loop while disk or permissions remain broken.
        raise
    channel.basic_ack(delivery_tag=method.delivery_tag)


def run(config: Config, *, queue_name="audit.log"):
    # Pika's diagnostics may contain URL parameters or server-supplied text.
    # The standalone daemon logs its own bounded diagnostics instead.
    pika_log = logging.getLogger("pika")
    if not any(isinstance(handler, logging.NullHandler) for handler in pika_log.handlers):
        pika_log.addHandler(logging.NullHandler())
    pika_log.propagate = False
    import pika

    writer = AuditWriter(config.directory, config.durability)
    try:
        while True:
            connection = None
            try:
                try:
                    writer.prune()
                except OSError as exc:
                    LOG.error("audit retention cleanup failed (%s)", error_kind(exc))
                connection = pika.BlockingConnection(pika.URLParameters(config.url))
                channel = connection.channel()
                channel.basic_qos(prefetch_count=1)
                channel.basic_consume(queue=queue_name, on_message_callback=lambda ch, method, props, body: on_message(writer, ch, method, props, body), auto_ack=False)
                LOG.info("consuming %s", queue_name)
                next_prune = time.monotonic() + 3600
                while channel.is_open:
                    connection.process_data_events(time_limit=1)
                    if time.monotonic() >= next_prune:
                        try:
                            writer.prune()
                        except OSError as exc:
                            LOG.error("audit retention cleanup failed (%s)", error_kind(exc))
                        next_prune = time.monotonic() + 3600
            except KeyboardInterrupt:
                return
            except Exception as exc:
                LOG.error("consumer stopped (%s); retrying in %s seconds", error_kind(exc), config.retry_seconds)
            finally:
                if connection is not None and connection.is_open:
                    try:
                        connection.close()
                    except Exception as exc:
                        LOG.error("connection close failed (%s); exiting to force socket teardown", error_kind(exc))
                        raise RuntimeError("could not close consumer connection") from None
            time.sleep(config.retry_seconds)
    finally:
        writer.close()


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:
        config = Config.from_env()
    except ValueError:
        LOG.error("invalid configuration; set RABBITMQ_URL and check AUDIT_* settings")
        return 1
    try:
        run(config)
    except Exception as exc:
        LOG.error("logger stopped (%s)", error_kind(exc))
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
