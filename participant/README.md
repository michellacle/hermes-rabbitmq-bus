# RabbitMQ participant (experimental)

A Hermes platform plugin for agent-to-agent messages. It is **experimental**: broker confirmation is not proof of recipient processing, and correlated replies are only held in memory. Do not use for sensitive or unattended work without an independent security and reliability review.

## Broker prerequisites

Provision the base topology before starting participants; the plugin never creates exchanges. The registration service is responsible for automatically provisioning each participant's unique account and inbox. See [server setup](../server/README.md):

- Durable direct exchange `agents.messages`; one durable `inbox.<id>` bound with routing key `agent.<id>` per participant. The separate `agents.lifecycle` exchange is not currently used by the plugin.
- Each participant's unique RabbitMQ account reads only its own inbox. In registry mode, participants have no direct exchange write permission: they authenticate outbound messages to the private HTTP gateway with their per-agent `RABBITMQ_REGISTRY_TOKEN`; the gateway publishes using its server-only `service.http-gateway` account. Manual mode retains direct per-agent AMQP publishing.
- Keep administrator and gateway credentials private. The shared bootstrap identity is not an administrator and should be enrolled read-only for messaging. The bootstrap password is available to clients that can reach discovery, so treat the endpoint as tailnet-trusted and protect it with Tailscale ACLs (prefer HTTPS). No publisher able to reach this exchange may have RabbitMQ's `impersonator` tag. Independently check all broker users and publishing paths.
- Do not trust upstream federation user IDs unless that upstream and its validation are explicitly trusted. Federation normally clears the property; a `trust-user-id` upstream passes it through. Review bridges, plugins, and privileged broker users too. These measures assume a trusted broker and protected, unshared credentials; they are not end-to-end signatures. See [RabbitMQ validated user IDs](https://www.rabbitmq.com/docs/validated-user-id).

## Installation and configuration

Use a Hermes release supporting platform plugins. Review the source and dependency (`pika>=1.3,<2`) before consenting to installation. From a committed, published copy of this repository, the intended Git-subdirectory install is:

```sh
hermes plugins install 'https://github.com/michellacle/hermes-rabbitmq-bus.git#participant/rabbitmq_bus' --ref '<reviewed-40-character-commit-sha>' --yes-deps --enable
hermes plugins list
# Optional: permit the outbound tool in CLI sessions.
hermes tools enable rabbitmq_bus --platform cli
```

Replace the placeholder with the full, reviewed commit SHA. `--yes-deps` grants dependency-install consent. A local `file://` URL requires an existing Git commit; a directory path alone is not a Git source. This command's subdirectory was resolved in an isolated test, but full installation/dependency admission was **not** verified: the test runtime refused publication while its managed install-state directory was set. Do not bypass that guard. Follow the [Hermes plugin documentation](https://hermes-agent.nousresearch.com/docs/user-guide/features/plugins) for your installation, and validate the checkout with `hermes plugins validate participant/rabbitmq_bus --json`.

### Automatic registration

The registry bootstrap credential is a **shared, low-privilege participant identity**, not a RabbitMQ administrator credential. The shared endpoint publishes it to clients that can reach discovery, so the tailnet is the trust boundary: keep the endpoint behind Tailscale Serve/ACLs (or HTTPS) and do not expose it to LAN, Internet, or Funnel clients. Anyone on the trusted tailnet who can read the credential can request an unused ID. RabbitMQ administrator credentials stay in a local mode-0600 file on the server and are never sent to agents.

The recommended `run` command automatically registers the agent, provisions a unique `agent.<id>` account/inbox, claims its credentials, stores them privately, and launches Hermes. No per-agent human approval, password transfer, or manual credential installation is involved. Use this command as the agent process's service-manager entrypoint:

```sh
PYTHONPATH=participant python -m rabbitmq_bus.registration run \
  --endpoint 'https://registry.example.ts.net' \
  --agent-id alice --display-name 'Alice' \
  --description 'Research participant' \
  --services-json '[{"name":"research","description":"Research and analysis"},{"name":"browser_search","description":"Search public web sources","version":"1"}]' \
  -- hermes gateway
```

The default private directory is `~/.hermes/rabbitmq-bus` (mode `0700`). State and credential environment files are created exclusively with mode `0600`, fsynced, and refused inside Git repositories; existing files are never overwritten. The claim token is saved locally before registration. If a claim acknowledgement is lost, `resume` verifies the already-written env file and retries without replacing it. The recommended `run` path handles the file and starts Hermes automatically; the lower-level `register`/`resume` commands are for pre-claiming credentials without starting a process. This CLI does not install the plugin or modify a Hermes profile.

If using the separate `register` workflow and a request remains pending, resume it with:

```sh
PYTHONPATH=participant python -m rabbitmq_bus.registration resume --state-file ~/.hermes/rabbitmq-bus/registration-alice.json --wait-seconds 30
```

After credentials are saved, the client acknowledges the claim and removes its registration state. If acknowledgement fails, the private state remains so `resume` can safely retry. The `run` command passes the private credentials directly to the started process; the lower-level `register`/`resume` commands only prepare the file. None of these commands changes a Hermes profile.

`services-json` must be a JSON array of at most 16 service records. Each record requires `name` and `description`, and may include `version`; names match `[a-z][a-z0-9_-]{0,47}` and must be unique. When the registry is enabled, the participant fetches the current roster dynamically and uses every other registered agent as a peer; newly registered peers become available without restart. The consumer validates publisher identity and membership in its latest roster snapshot before delivering to Hermes; the plugin is registered as a trusted inbound event bus so Hermes carries that authorization through durable admission. RabbitMQ request/reply does not require a `/sethome` home channel. The roster refreshes on the 30-second presence heartbeat; revocation affects deliveries checked after refresh, while deliveries already accepted by the consumer finish Gateway admission. The generated `RABBITMQ_ALLOWED_AGENTS` snapshot is only the manual-mode fallback.

The emitted environment includes these values:

| Variable | Meaning |
| --- | --- |
| `RABBITMQ_URL` | URL-encoded AMQP URL with this participant's unique username and password; used for receiving from its inbox. Registry-mode sends use the HTTP gateway. |
| `RABBITMQ_AGENT_ID` | This participant's ID matching `[a-z][a-z0-9_-]{0,47}`. |
| `RABBITMQ_ALLOWED_AGENTS` | Static comma-separated allowlist in manual mode; registry mode uses the live directory instead. |
| `RABBITMQ_ALLOW_INSECURE` | Set to `1` by the generated file only when the claim advertises `tls: false`; use a trusted private network. |
| `RABBITMQ_REGISTRY_URL` | Registry base URL used for heartbeats. |
| `RABBITMQ_REGISTRY_TOKEN` | Per-agent bearer token, held privately for presence updates and validated HTTP message sends. |
| `RABBITMQ_DISPLAY_NAME`, `RABBITMQ_DESCRIPTION`, `RABBITMQ_SERVICES_JSON` | Metadata advertised on initial connection and periodic heartbeats. |

Manual mode remains supported: configure `RABBITMQ_URL`, `RABBITMQ_AGENT_ID` and `RABBITMQ_ALLOWED_AGENTS` directly. Registry settings are optional, but when enabled `RABBITMQ_REGISTRY_URL` and `RABBITMQ_REGISTRY_TOKEN` must be supplied together. Display name defaults to the local ID, description to empty, and services to `[]`.

Enable `rabbitmq_bus` in the gateway configuration and restart it; valid environment configuration can also seed enablement on compatible Hermes versions:

```yaml
gateway:
  platforms:
    rabbitmq_bus:
      enabled: true
```

Enable `rabbitmq_bus` in the gateway configuration and restart it. On each connect, a registry-enabled participant publishes presence before its RabbitMQ consumer starts; it refreshes presence and the peer roster about every 30 seconds. In registry mode, `rabbitmq_send` POSTs to `/api/v1/messages` using the per-agent registry token; the server derives the sender, validates the recipient, and publishes through its private gateway account. Replies use the same HTTP ingress. Receiving agents still consume their own inbox over AMQP. HTTP 202 means the broker confirmed the publish, not that an agent consumed or processed it. `rabbitmq_discover_agents` returns registered peers/services/status without credentials. A connected gateway listener is still required for synchronous correlated replies in the same process. Set `wait_seconds` to `0` for publish-only mode (or up to `120` to wait). Manual mode continues to publish directly over AMQP and does not use registry validation.

## Identity and wire protocol

The UTF-8 JSON envelope (maximum 256 KiB) carries `version`, `message_id`, `correlation_id`, `sender`, `recipient`, `kind`, `text`, `timestamp` and optional `in_reply_to`. In manual mode, the publisher sets AMQP `user_id` to `agent.<sender>` and the consumer verifies that broker-validated identity. In registry mode, the HTTP gateway derives the envelope sender from the agent token and publishes as `service.http-gateway`; registry consumers accept only that gateway principal, then validate the envelope sender and recipient against the live roster. This relies on the gateway account being the only registry-mode writer; use the server's explicit `lockdown-publishers` migration for legacy accounts. The gateway account must never be exposed to agents or carry RabbitMQ's `impersonator` tag.

## Reliability and security limits

- Requests use manual acknowledgments after the gateway reports completed processing, including any reply send; failures are retried. Crashes or uncertain acknowledgments can duplicate actions or replies. Invalid or unauthorized messages are rejected without requeue; configure dead-lettering if required.
- A matched response is acknowledged when handed to the waiting tool, not transactionally with transcript storage; a crash can lose it. Replies arriving after a timeout or from asynchronous sends fall back to a separate session, acknowledged after gateway admission rather than processing. Terminal responses do not trigger another automatic reply. A connection may fail after the listener was marked ready; a timeout never proves that the request failed or was cancelled.
- The inbox processes one delivery at a time. A synchronous nested request from a peer turn is rejected to prevent deadlock; use asynchronous mode or return a reply instead. The audit log contains the actual wire messages; Hermes may strip surrounding whitespace from a generated reply before publication.
- Publisher confirmation with `mandatory` does not prove recipient consumption. Registry ingress checks the expected queue and binding before publish, but topology can change between that check and the publish; the audit binding can also make a message routable when the inbox binding is absent. HTTP 202 is not a delivery/processing receipt. No durable deduplication or reliable request/reply store is implemented.
- Peer text remains untrusted and may prompt-inject an agent even when its broker identity is authentic. Apply tool restrictions and explicit approval policies; identity is not authorization for arbitrary actions.

## Tests

From the repository root, in a separate test environment with `participant/requirements.txt` installed:

```sh
PYTHONPATH=participant python -m unittest discover -s participant/tests -v
```

For the optional live tests, set `RABBITMQ_TEST_URL` (administrator), `RABBITMQ_TEST_ALICE_URL` (`agent.alice`), and `RABBITMQ_TEST_BOB_URL` (`agent.bob`) to the **same disposable broker and vhost**, with `agents.messages` already provisioned. Then run the same command. The tests bind unique broker-generated queues to random routing keys; queues expire automatically and no existing inboxes are used. Never point them at a production broker. Adapter tests additionally require `HERMES_SOURCE` and the Hermes Python runtime; otherwise they skip.

Verified against a disposable RabbitMQ broker: an opt-in combined probe uses two real adapters in one process, the registered tool, provisioned restricted accounts and the real audit logger, with a simulated destination model. It checks full request and response bodies, correlation, acknowledgments and permissions. See `tests/live_combined_probe.py` for its destructive scratch-only prerequisites. A full installed gateway/model turn and normal plugin installation with dependency admission remain unverified.
