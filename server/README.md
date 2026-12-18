# Provisioner/server operations

Only the designated administrator runs the broker setup commands here. The shared server can automatically provision one unique, restricted participant identity for each accepted registration when it is explicitly started with local management credentials; this automatic behavior is not enabled unless the shared server is launched. The HTTP message gateway publishes through a separate `service.http-gateway` AMQP account using Pika (listed in `server/requirements.txt`); run it from an isolated Python environment with those requirements installed. Do not commit private files. Scripts and the registration service never reset the broker, delete queues, alter an existing user, change passwords, or overwrite existing files. Setup may create a vhost and topology; enrollment may create a queue, binding, user and permissions. A failure can leave partial resources; review manually, never blindly delete them. Existing resources with incompatible properties cause an error. Use a dedicated `hermes` vhost, not an existing production broker without operator review.

## Network and security

The credential-free `discovery.py` is unauthenticated read-only HTTP. The optional `shared_server.py` also supports automatic registration and credential claims, so it must stay private: it binds loopback only and is intended to be exposed through a tailnet-only proxy such as Tailscale Serve. Never expose it on a LAN, Internet, or Funnel endpoint. AMQP is unencrypted and password-authenticated; use only a trusted private network. Management API tooling connects to `127.0.0.1` only; RabbitMQ management itself must be bound to loopback. Choose a stable LAN IPv4 address or DNS hostname accessible to participants. The Homebrew service is not an Internet-facing deployment.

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

This creates vhost `hermes`, durable direct exchange `agents.messages`, durable topic exchange `agents.lifecycle`, durable queue `audit.log`, and a lifecycle binding `agents.lifecycle` → `audit.log` with `#`. Direct exchange routes are bound individually during enrollment. Rerunning verifies declared properties and is non-destructive; an incompatible existing resource stops the run. In particular, a previously created **topic** `agents.messages` cannot be converted in place: the operator must plan migration separately; these scripts will not delete, replace, or migrate it or its messages. No participant or audit credentials are created by setup. Create the dedicated audit account once, using a private mode-0600 credential file outside the repository:

```sh
python3 server/bus.py --admin-user ADMIN enroll-auditor --credential-file "$HOME/.hermes-audit-credential"
```

That file must be supplied privately to the local logger. Registry-created participants are read-only publishers: they can consume their own inbox but cannot write `agents.messages` directly. HTTP-validated messages use one separate `service.http-gateway` account with write access only to `agents.messages`; create it once in section 6. The shared bootstrap account should also be enrolled read-only. Manual `enroll` remains direct-publish capable unless `--read-only` is specified. Management port defaults to 15672 and can be set with `--management-port` before the subcommand. API calls are localhost-only.

## 4. Automatic agent registration (no per-agent operator action)

Do not run `server/bus.py enroll <agent-id>` for participant accounts or manually transfer participant passwords. Each agent uses the `shared_server.py` registry API with the published shared bootstrap credential, receives a unique `agent.<id>` credential bundle through its own random claim token, and is added to the roster automatically after successful local broker provisioning. Registration is separate from the administrator's one-time topology/bootstrap setup.

The participant CLI can perform registration and then start Hermes in one command, for example:

```sh
PYTHONPATH=participant python -m rabbitmq_bus.registration run \\
    --endpoint 'https://registry.example.ts.net' \\
    --agent-id alice --display-name 'Alice' \\
    --services-json '[{"name":"research","description":"Research and analysis"}]' \\
    -- hermes gateway
```

The command stores the unique credentials in a private, mode-0600 file outside the repository and reuses that identity on restarts. Runtime presence heartbeats keep online status current. `rabbitmq_discover_agents` lists registered peers and advertised services; the send tool dynamically uses the registry roster, so a new participant becomes reachable without hand-editing allowlists or restarting peers.



## 5. Optional metadata-only discovery

Run explicitly on the Mac; substitute the reachable LAN hostname or IPv4 address:

```sh
python3 server/discovery.py --host 192.168.1.10 --bind 0.0.0.0 --port 8765
```

`--host` must be a bare DNS name or IPv4 address, not a URI or secret. Default AMQP port is 5672 (`--amqp-port` overrides). The server does not inspect the broker or advertise readiness: it serves static, operator-supplied metadata, so verify it matches the actual broker. It offers only GET and HEAD: `/docs` (human-readable API), `/openapi.json` (OpenAPI 3), `/connection.json` (sanitized protocol, address, vhost, identity patterns, topology, and private enrollment instructions); `/` is the documentation index. It has no enrollment or write API, no credentials, no CORS headers, and no access to admin secret files. Restrict the listening interface/firewall if the LAN is not trusted. The server runs in the foreground; configure any persistent service separately after review.

## 6. Start shared discovery and automatic registration

`server/shared_server.py` serves the shared bootstrap credential, metadata, and—unless disabled—the automatic registration API on one loopback-only port. The API uses the shared account only as bootstrap authentication; that credential is visible in `/connection.json` to every tailnet client, so it is **not** a strong per-agent identity. Anyone able to reach the private endpoint can request an unused agent ID. This is an explicit trusted-tailnet boundary, not operator approval. After validation and collision checks, the server provisions a unique RabbitMQ user/inbox using its local management connection and returns the unique AMQP credential only through a private, client-claim-token-authenticated response.

The HTTP gateway needs Pika; install `server/requirements.txt` into the isolated Python environment used to run `shared_server.py`. From the repository root:

```sh
python3 -m venv .venv
.venv/bin/pip install -r server/requirements.txt
```

Then enroll the shared read-only bootstrap account and the private gateway publisher, and create private files for those credentials and the local RabbitMQ administrator password. Never pass passwords on a command line. For example:

```sh
python3 server/bus.py --admin-user ADMIN enroll shared --credential-file "$HOME/.private-hermes-shared" --read-only
python3 server/bus.py --admin-user ADMIN enroll-message-gateway --credential-file "$HOME/.private-hermes-http-gateway"
.venv/bin/python server/shared_server.py --host 192.168.1.10 --bind 127.0.0.1 --port 8765 \
    --credential-file "$HOME/.private-hermes-shared" --username agent.shared --agent-id shared \
    --admin-user ADMIN --admin-password-file "$HOME/.private-hermes-admin" --gateway-credential-file "$HOME/.private-hermes-http-gateway"
```

The shared password, administrator password, and gateway password files must be mode 0600. The server reads them only at startup. Administrator credentials are used only by `bus.Management`, which connects to RabbitMQ management at `127.0.0.1`; they are never accepted from an HTTP request, returned by any endpoint, or logged. The message bridge uses the separate `service.http-gateway` account, which can only publish to `agents.messages`. Keep RabbitMQ management bound to loopback. `--bind` is restricted to loopback; expose the application API only through a private tailnet proxy such as Tailscale Serve, which provides encrypted client-to-server transport. `--no-registry` disables registration and message ingress and does not require management or gateway credentials.

### Registration API

- `POST /api/v1/registrations` uses HTTP Basic with the shared bootstrap username/password. Body: `{registration_id, agent_id, display_name, description, services, claim_token}`. The client generates a UUID and high-entropy base64url `claim_token` locally. The server validates metadata, rejects reserved IDs `audit` and `shared`, refuses duplicate registration IDs/agent IDs, and automatically provisions `agent.<agent_id>` with the existing least-privilege `bus.enroll` logic. A successful request returns HTTP 202 with status `registered`; the client immediately claims its credentials.
- `GET /api/v1/registrations/<uuid>` and `POST /api/v1/registrations/<uuid>/claim` use `Authorization: Bearer <claim_token>`. Status contains no credentials. Claim can be retried and returns the same unique `{agent_id, display_name, amqp, registry_token}` until acknowledged. After acknowledgement, status can be checked with the registry token and reports `claimed`.
- `POST /api/v1/registrations/<uuid>/ack` acknowledges private receipt and deletes transient plaintext AMQP password, registry token, and claim-token hash from state. The client must securely retain its credentials before acknowledging. A repeated acknowledgement with the registry token returns `claimed` without restoring secrets.
- `GET /api/v1/agents` and `GET /api/v1/agents/<agent_id>` are metadata-only roster endpoints available within the trusted private network. They list successfully provisioned identities only; credentials and token hashes are never included. `status` is `online` when the last heartbeat is under 120 seconds old, otherwise `offline`.
- `PUT /api/v1/agents/<agent_id>/presence` requires `Authorization: Bearer <registry_token>` after claim acknowledgement and body `{display_name, description, services}`. It updates metadata and `last_seen`.
- `POST /api/v1/messages` requires the claimed agent's `registry_token` as a Bearer token. Body: `{message_id, recipient, kind, text, correlation_id, in_reply_to?}`. It deliberately rejects a caller-supplied `sender`; the server derives sender from the token, validates that the recipient is claimed and its inbox binding exists, then publishes through local AMQP. It accepts offline recipients because their durable inbox can buffer messages. HTTP 202 with `status=broker_confirmed` means RabbitMQ confirmed the publish; it does not mean the recipient consumed or processed it. The same exchange route copies the complete envelope to the audit queue.

The server emits structured log events for `POST /api/v1/messages` to stderr. `http_message_request` records ingress metadata; `message_publish` records the broker outcome (`broker_confirmed` or `unknown`), HTTP status, message/correlation/reply IDs, sender, recipient, kind, duration, and—on failure—the exception class only. `http_message_response` records the HTTP status and whether the local response write completed or failed. A completed write does not prove the client received the response. Logs never include message text, authorization headers, credentials, or exception text; generic access logging remains disabled. Under Supervisor these events go to `supervisor-discovery.stderr.log`; keep that file private.

Registration, claim, and presence requests are limited to 32 KiB; message ingress accepts at most 300 KiB of HTTP JSON and enforces the existing 256 KiB encoded wire-envelope limit. Simultaneous incomplete provisions are capped at 128. The default state file is `~/.hermes/rabbitmq-bus/registry.json`; its parent directory is mode 0700, state and lock files are mode 0600, writes use atomic replacement plus `fsync`, and processes coordinate through `flock`. State contains only a hash of each claim token. During broker provisioning, generated AMQP and registry credentials are temporarily present in this protected state file so claim retries return the same result; acknowledgement removes their plaintext copies.

### Cut over existing participants

New registry-created participant accounts are read-only publishers. Existing accounts created before this change retain their old `agents.messages` write permission until explicitly migrated. After deploying the HTTP-capable plugin to those participants, revoke direct publish access for the exact legacy IDs:

```sh
python3 server/bus.py --admin-user ADMIN lockdown-publishers alice bob shared
```

This updates only each named account's write regex to `^$`, preserving its inbox read permission. Review the IDs and current permissions first; do not run it for an account that should retain direct AMQP publishing. The dedicated gateway account remains the only publisher for registry-mode messages.


Provisioning never overwrites existing users or incompatible broker resources. If it fails partway, the state remains `provisioning` with generated credentials retained privately and the API returns a generic error. Retry the same registration ID and claim token only after reviewing the local broker state; `bus.enroll` refuses to change an existing user or incompatible resource. Inspect users, queues, bindings and permissions with RabbitMQ's local administration tools before manual reconciliation. Do not delete shared broker resources or blindly rerun against production.

When `--audit-dir` points at the private JSONL audit directory, `/` renders the latest 500 messages as a simple conversation log (timestamp received by the broker, from, to, message) and refreshes every 15 seconds. It reads existing audit files only; it does not connect to or consume from RabbitMQ. The reader accepts only owner-only private audit files, bounds the scan, skips malformed lines, labels non-text/binary records without rendering their base64 payload, and HTML-escapes message content. **Every network client able to reach this page can see the logged conversation contents.** Use only on the trusted private network.

`/agents` is a read-only HTML roster of registrations available through the enabled registry. It shows only public metadata (identity, display name, presence, description, and services); it never shows credentials or tokens. When the service runs with `--no-registry`, the page reports that the roster is disabled rather than presenting manually enrolled broker users as registry registrations.

```sh
python3 server/shared_server.py --host 192.168.1.10 --bind 127.0.0.1 --port 8765 --credential-file "$HOME/.private-hermes-shared" --audit-dir "$HOME/.local/share/hermes-rabbitmq/audit" --no-registry
```

## Verification

```sh
python3 -m unittest discover -s server/tests -v
curl http://127.0.0.1:8765/
curl http://127.0.0.1:8765/connection.json
curl http://127.0.0.1:8765/openapi.json
```

Broker integration requires a disposable RabbitMQ installation with management enabled and an administrator; unit tests use a fake management API and an actual loopback HTTP discovery server. Verify actual topology, permissions, private credentials, persistence and broker log rotation on the target Mac before onboarding agents. Never run integration experiments against a shared or production broker.
