# Provisioner/server operations

Only the designated administrator runs these commands on the local Mac. Nothing here runs automatically. Do not commit private files. Scripts never reset the broker, delete queues, alter an existing user, change passwords, or overwrite existing files. Setup may create a vhost and topology; enrollment may create a queue, binding, user and permissions. A failure can leave partial resources; review manually, never blindly delete them. Existing resources with incompatible properties cause an error. Use a dedicated `hermes` vhost, not an existing production broker without operator review.

## Network and security

Discovery is unauthenticated read-only HTTP on the LAN; AMQP is unencrypted and password-authenticated. Use a trusted local network only and firewall ports as appropriate. Anyone on the LAN can read discovery and potentially observe traffic; passwords and message contents must not be sent over untrusted networks. Management API tooling connects to `127.0.0.1` only; RabbitMQ management itself must be bound to loopback. Choose a stable LAN IPv4 address or DNS hostname accessible to participants. The Homebrew service is not an Internet-facing deployment.

## 1. Install/start on the Mac (explicit opt-in)

Install Homebrew yourself first. After reviewing this guide, run from the project root:

```sh
sh server/setup-mac.sh --apply
```

The helper installs `rabbitmq` only when absent, enables the management plugin offline and asks Homebrew to start the service. It does not create an administrator or write/replace broker config. Enabling an offline plugin on an already-running node may require a **planned restart**; do not restart a shared service without approval. Add `$(brew --prefix)/sbin` to your PATH as needed. Check `rabbitmq-diagnostics ping` and `rabbitmq-plugins list -e`. Homebrew and RabbitMQ behavior depends on local installation and permissions.

## 2. Configure logging and admin access deliberately

Review the existing RabbitMQ configuration and environment (including `RABBITMQ_LOGS`) first. Never replace a pre-existing config file. For a dedicated installation, merge the following settings into the active `rabbitmq.conf`, preserving other settings and resolving conflicts manually. A typical Homebrew location is `$(brew --prefix)/etc/rabbitmq/rabbitmq.conf`; verify the active path with `rabbitmq-diagnostics status` and consult [RabbitMQ configuration](https://www.rabbitmq.com/docs/configure). An administrator must create/write the log directory and ensure the service user can write it. Substitute an absolute path suitable for the service account:

```ini
management.tcp.ip = 127.0.0.1
management.tcp.port = 15672
log.file = /absolute/path/to/writable/rabbitmq.log
log.file.level = info
log.file.rotation.date = $D0
log.file.rotation.count = 30
log.file.rotation.compress = true
```

This requests daily rotation and keeps 30 archived daily files plus the active file (approximately 30 days, subject to successful rotation and sufficient disk). Do not also enable size-based rotation if the goal is 30 days of daily archives. `RABBITMQ_LOGS=-` overrides file logging and defeats this; verify actual service environment, `rabbitmq-diagnostics status`, effective logs, and rotation after restart. See [RabbitMQ logging](https://www.rabbitmq.com/docs/logging). These are broker diagnostic logs, **not message audit logs**. The audit consumer is a separate component, and it must implement its own 30-day message-log retention; the durable queue alone is not retention.

Apply changes with a planned service restart only after operator approval. Create or use an existing **named administrator** explicitly: use RabbitMQ's documented administrative procedures, with a unique strong secret, and assign the `administrator` tag; do not expose credentials in shell history, process arguments, public files, discovery, or chat. RabbitMQ's default `guest` is local-only; do not rely on it as the distributed identity. Store an admin password in a private mode-0600 file outside the repo or enter it at the secure prompt. Provisioner commands require the administrator tag for the local management HTTP API. See [access control](https://www.rabbitmq.com/docs/access-control).

## 3. Create shared topology

With your own admin username, omit `--admin-password-file` for a secure prompt, or pass a mode-0600 file outside this repository:

```sh
python3 server/bus.py --admin-user ADMIN setup
```

This creates vhost `hermes`, durable direct exchange `agents.messages`, durable topic exchange `agents.lifecycle`, durable queue `audit.log`, and a lifecycle binding `agents.lifecycle` → `audit.log` with `#`. Direct exchange routes are bound individually during enrollment. Rerunning verifies declared properties and is non-destructive; an incompatible existing resource stops the run. In particular, a previously created **topic** `agents.messages` cannot be converted in place: the operator must plan migration separately; these scripts will not delete, replace, or migrate it or its messages. No agent or audit credentials are created by setup. Management port defaults to 15672 and can be set with `--management-port` before the subcommand. API calls are localhost-only.

## 4. Enroll each participant privately

Use a unique lowercase ID matching `^[a-z][a-z0-9_-]{0,47}$`; `audit` is reserved for the auditor. The designated provisioner alone executes:

```sh
python3 server/bus.py --admin-user ADMIN enroll alice --credential-file "$HOME/.private-hermes-alice"
python3 server/bus.py --admin-user ADMIN enroll-auditor --credential-file "$HOME/.private-hermes-audit"
```

Each new file must be outside the project directory; it is created exclusively with mode 0600 and contains only a generated password, never printed. Transfer that secret through an approved private channel, together with the username `agent.alice` (or `agent.audit`), then securely handle/delete local copies under your policy. The participant and logger require a credential-bearing AMQP URL; construct and store it privately in the target environment. Do not put the password or URL in command-line arguments, shell history, repositories, logs, HTTP responses, or public chat. If the named user exists, the command refuses to change it or its permissions; this protects credentials and makes repeat enrollment safe, but it returns an error rather than silently resetting. A failed run may leave the credential file, queue, binding, user, or incomplete permissions: inspect broker state and reconcile manually before retrying. Never reuse a credential file for another enrollment.

For `alice`, enrollment declares durable inbox `inbox.alice` and binds **both** it and `audit.log` to the direct exchange `agents.messages` with routing key `agent.alice`. Setup must run before enrollment. Every enrolled destination has its own audit binding; a direct exchange does **not** treat `#` as a wildcard. Messages published under unenrolled or otherwise unbound keys are not audited. Audit binding is created before inbox binding; if enrollment fails, inspect and reconcile partial state before use. Existing bindings (including stale bindings) are never removed. An audit binding alone can cause a mandatory publish to appear routed even when the destination inbox is absent: publisher confirmation does not prove inbox presence or delivery.

Participant `agent.alice` can read only `inbox.alice`, publish only to `agents.messages`, and cannot configure or bind resources. It uses the pre-provisioned topology. It cannot publish lifecycle events: the current participant implementation does not do so; provision a separate appropriately scoped publisher if needed. The auditor `agent.audit` can read only `audit.log`; it cannot configure, publish, or bind resources. The logger consumes the pre-provisioned queue and does not declare it. Neither role has admin/management tags. The lifecycle topic exchange is bound to `audit.log` with `#`, so publications with any lifecycle key are audited when a separately authorized publisher exists. Participant permissions allow publishing any routing key on `agents.messages` and do not by themselves bind the JSON sender claim to a principal. The participant receiver requires a matching broker-validated AMQP `user_id`; see the participant guide for broker trust assumptions and other security limits.

## 5. Start read-only discovery

Run explicitly on the Mac; substitute the reachable LAN hostname or IPv4 address:

```sh
python3 server/discovery.py --host 192.168.1.10 --bind 0.0.0.0 --port 8765
```

`--host` must be a bare DNS name or IPv4 address, not a URI or secret. Default AMQP port is 5672 (`--amqp-port` overrides). The server does not inspect the broker or advertise readiness: it serves static, operator-supplied metadata, so verify it matches the actual broker. It offers only GET and HEAD: `/docs` (human-readable API), `/openapi.json` (OpenAPI 3), `/connection.json` (sanitized protocol, address, vhost, identity patterns, topology, and private enrollment instructions); `/` is the documentation index. It has no enrollment or write API, no credentials, no CORS headers, and no access to admin secret files. Restrict the listening interface/firewall if the LAN is not trusted. The server runs in the foreground; configure any persistent service separately after review.

## 6. Start shared discovery (optional, operator-approved)

`server/discovery.py` is deliberately credential-free. Some isolated deployments have **no enrollment API**, so an operator may instead run `server/shared_server.py`, which publishes **one** low-privilege shared participant credential on the discovery page so agents can self-configure without a separate enrollment step. This is a **deliberate, operator-approved deviation** and must never be enabled without explicit review.

```sh
# Enroll the shared participant once (operator), creating a mode-0600 credential file.
python3 server/bus.py --admin-user ADMIN enroll shared --credential-file "$HOME/.private-hermes-shared"
# Then run shared discovery, bound to loopback and forwarded over a trusted private network.
python3 server/shared_server.py --host 192.168.1.10 --bind 127.0.0.1 --port 8765 \
    --credential-file "$HOME/.private-hermes-shared" --username agent.shared --agent-id shared
```

Hard limits:
- Only the shared participant credential is published. The administrator and auditor credentials are **never** exposed, and the password never reaches argv, logs, or the repository (it is read from the mode-0600 file at startup via `bus.read_secret`).
- The default bind is loopback. Forward it only through a trusted private network (e.g. Tailscale Serve); **do not** route it to an untrusted network or enable any public/Funnel-style exposure.
- Anyone who can reach the page can read the shared password and use one shared identity, so its traffic is not attributable per agent. Use it only where that is acceptable.
- Prefer per-agent enrollment (section 4) plus the credential-free `discovery.py` wherever feasible; treat shared discovery as a stopgap for isolated networks.

When `--audit-dir` points at the private JSONL audit directory, `/` renders the latest 500 messages as a simple conversation log (timestamp received by the broker, from, to, message) and refreshes every 15 seconds. It reads existing audit files only; it does not connect to or consume from RabbitMQ. The reader accepts only owner-only private audit files, bounds the scan, skips malformed lines, labels non-text/binary records without rendering their base64 payload, and HTML-escapes message content. **Every network client able to reach this page can see the logged conversation contents.** Use only on the trusted private network.

```sh
python3 server/shared_server.py --host 192.168.1.10 --bind 127.0.0.1 --port 8765 --credential-file "$HOME/.private-hermes-shared" --audit-dir "$HOME/.local/share/hermes-rabbitmq/audit"
```

## Verification

```sh
python3 -m unittest discover -s server/tests -v
curl http://127.0.0.1:8765/
curl http://127.0.0.1:8765/connection.json
curl http://127.0.0.1:8765/openapi.json
```

Broker integration requires a disposable RabbitMQ installation with management enabled and an administrator; unit tests use a fake management API and an actual loopback HTTP discovery server. Verify actual topology, permissions, private credentials, persistence and broker log rotation on the target Mac before onboarding agents. Never run integration experiments against a shared or production broker.
