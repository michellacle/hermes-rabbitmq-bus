# RabbitMQ audit logger

Small foreground Python daemon consuming the preprovisioned durable, non-exclusive `audit.log` queue. The logger does not declare, bind, or verify the queue, so it can run with read-only RabbitMQ permissions on `audit.log` and no configure/write permission. Provision its durable queue, exchange and bindings externally; configure publisher confirms and persistent messages separately. A durable queue does not make transient publications durable. If the queue is absent or permissions are wrong, the logger reports errors and retries. Use one audit logger per directory; it takes an exclusive advisory directory lock. Other programs must not write to or modify that directory.

Use the Pika 1.x dependency from the project's shared root requirements (or install `pika>=1.3,<2` separately when running the logger alone). Python 3.10+ on Linux or macOS is intended; the required directory-descriptor, no-follow and locking operations must be supported by Python and the filesystem. macOS has **not** been tested on a real Mac. From the repository root, first supply `RABBITMQ_URL` securely through your service manager or a secret store, then:

```sh
export RABBITMQ_URL
export AUDIT_LOG_DIR='/path/to/private/audit-logs'
python3 logger/audit_logger.py
```

| Variable | Default | Meaning |
| --- | --- | --- |
| `RABBITMQ_URL` | Required; no default | Pika AMQP/AMQPS URL, including credentials, vhost and TLS options. Use TLS for remote brokers. |
| `AUDIT_LOG_DIR` | `./audit-logs` | Log directory; created with mode 0700. An existing directory must be owned by the service user and have no group/other permissions. Its parent must already exist and be trusted. |
| `AUDIT_RETRY_SECONDS` | `5` | Retry delay after connection or write failure, >0 and <=3600. |
| `AUDIT_DURABILITY` | `strict` | `strict` requires directory syncing; `file-only` explicitly accepts weaker crash durability. See below. |

Do not put credentials in source control, shell history, command-line arguments or support tickets. Environment variables remain accessible to the service and potentially to privileged users or process-inspection tools; restrict access to the service environment and its logs. Percent-encode URL components as required by Pika. The standalone daemon does not log exception messages or tracebacks and suppresses ordinary Pika logger output, because either can include credentials or other sensitive data. It logs error class and, for OS errors, symbolic errno instead; this limits diagnostics. When embedding `run()` in another application, it changes the `pika` logger's propagation and adds a null handler; pre-existing handlers or other application logging may still disclose secrets. Message bodies and AMQP properties are intentionally stored in full and may themselves contain secrets.

## Format and durability

Files are `audit-YYYY-MM-DD.jsonl`, with the date determined by receipt in UTC. Each line contains `received_at`, the **entire decoded UTF-8** body in `message`, AMQP `properties` (including publisher-supplied `message_id`, `correlation_id`, and headers), and `delivery` metadata. No message ID is invented; deduplication is the operator's responsibility. Non-UTF-8 bodies have `message: null` and the exact bytes in `body_base64`. Binary, datetime, decimal and non-finite floating-point header values use tagged JSON objects. Unexpected property types stop the consumer without acknowledgment rather than discarding data. Newlines and control characters in the message are JSON-escaped.

The daemon opens each file only for a single append, with mode 0600 and no symlink following; it rejects insecure, non-regular or multiply linked existing files. No database is used. Each delivery is acknowledged only after the complete unbuffered write and all sync calls required by the selected policy succeed:

* **`strict` (default):** fsync the log directory's parent at startup, and sync both the file and containing directory for each record. On Linux the file is fsynced before the directory; on macOS the directory is fsynced before issuing `fcntl(F_FULLFSYNC)` on the file. There is no automatic fallback if a sync fails. A parent sync failure prevents startup; an append sync failure closes the consumer without acknowledging and triggers retry. In particular, directory fsync may fail with `EINVAL` or `EPERM` on some macOS filesystems. A successful call does not establish an independently verified crash guarantee.
* **`file-only` (explicit opt-in):** sync only the file, without syncing either directory. The daemon warns on startup. **Acknowledged records can be lost after a crash or power failure**, especially if a newly created log file or its parent directory entry is not persisted. This policy is not equivalent to `strict`; use only if that risk is acceptable.

On macOS both policies require Python's `fcntl.F_FULLFSYNC` and a successful `F_FULLFSYNC` on each file; they never silently downgrade to plain `fsync`. Apple's [fsync manual](https://developer.apple.com/library/archive/documentation/System/Conceptual/ManPages_iPhoneOS/man2/fsync.2.html) explains that plain macOS `fsync` may leave writes in a device cache, whereas `F_FULLFSYNC` asks the device to flush. `F_FULLFSYNC` can fail or be ignored by some hardware, and directory metadata and parent entries, particularly across mount points or on network filesystems, have not been validated here. Even `strict` is **not a verified power-loss durability guarantee on macOS**. Before deployment, test the exact macOS/Python version, filesystem, mount layout, directory locking and storage hardware, and perform appropriate crash/power-loss recovery tests. The macOS-specific unit tests mock the platform and sync calls; the verification so far ran only on Linux and cannot prove these guarantees. All platforms depend on the filesystem and hardware honoring their sync operations.

A write, serialization, or required sync error closes the consumer connection without acknowledging that delivery and retries after the configured delay. If connection close itself fails, the process exits instead of leaving a stuck consumer. A crash after syncing but before broker acknowledgment can produce duplicate lines. A partial trailing line is discarded when that day's file is next appended; redelivery is expected only if the corresponding delivery was not acknowledged. Do not edit these files while the logger runs.

Retention keeps today's UTC file and the previous 30 UTC dates. A daily file is eligible for removal only after 30 complete days have passed since its UTC day ended. Cleanup runs at startup and hourly even if idle, only removes matching regular, singly linked files owned by the service user, and never follows symlinks. Cleanup errors are logged and retried; they do not block logging. Deletions are not immediately directory-synced and may reappear after a crash until the next cleanup. The daemon closes files before cleanup; the advisory lock does not protect against uncooperative writers or external readers. Retention bounds age, not size: provision and monitor disk space. Directory contents may include sensitive full messages and properties; limit access, protect backups and use an encrypted volume where appropriate.

## Tests

```sh
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s logger/tests -v
```

The unit suite uses mocks and local temporary files. A broker integration test is optional and requires Pika. Set `AUDIT_TEST_RABBITMQ_URL` to its AMQP URL and run the same test command. It creates and deletes a uniquely named `hermes-audit-test-...` durable queue, never the production `audit.log` queue. It checks publication, receipt, properties and broker acknowledgment but does not simulate broker power failure.
