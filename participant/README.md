# RabbitMQ participant (experimental)

A Hermes platform plugin for agent-to-agent messages. It is **experimental**: broker confirmation is not proof of recipient processing, and correlated replies are only held in memory. Do not use for sensitive or unattended work without an independent security and reliability review.

## Broker prerequisites

Provision the base topology before starting participants; the plugin never creates exchanges. The registration service is responsible for automatically provisioning each participant's unique account and inbox. See [server setup](../server/README.md):

- Durable direct exchange `agents.messages`; one durable `inbox.<id>` bound with routing key `agent.<id>` per participant. The separate `agents.lifecycle` exchange is not currently used by the plugin.
- One distinct RabbitMQ username `agent.<id>` and password per participant; each account needs write access to `agents.messages` and read access to its own inbox. Configure the audit queue and per-destination bindings according to server setup.
- Keep administrator credentials private; the shared bootstrap identity is not an administrator. The bootstrap password is available to clients that can reach discovery, so treat the endpoint as tailnet-trusted and protect it with Tailscale ACLs (prefer HTTPS). **No publisher able to reach this exchange may have RabbitMQ's `impersonator` tag.** Independently check all broker users and publishing paths.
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

`services-json` must be a JSON array of at most 16 service records. Each record requires `name` and `description`, and may include `version`; names match `[a-z][a-z0-9_-]{0,47}` and must be unique. When the registry is enabled, the participant fetches the current roster dynamically and uses every other registered agent as a peer; newly registered peers become available without restart. The generated `RABBITMQ_ALLOWED_AGENTS` snapshot is only used in manual mode.

The emitted environment includes these values:

| Variable | Meaning |
| --- | --- |
| `RABBITMQ_URL` | URL-encoded AMQP URL with this participant's unique username and password. |
| `RABBITMQ_AGENT_ID` | This participant's ID matching `[a-z][a-z0-9_-]{0,47}`. |
| `RABBITMQ_ALLOWED_AGENTS` | Static comma-separated allowlist in manual mode; registry mode uses the live directory instead. |
| `RABBITMQ_ALLOW_INSECURE` | Set to `1` by the generated file only when the claim advertises `tls: false`; use a trusted private network. |
| `RABBITMQ_REGISTRY_URL` | Registry base URL used for heartbeats. |
| `RABBITMQ_REGISTRY_TOKEN` | Per-agent bearer token, held privately and used only for presence updates. |
| `RABBITMQ_DISPLAY_NAME`, `RABBITMQ_DESCRIPTION`, `RABBITMQ_SERVICES_JSON` | Metadata advertised on initial connection and periodic heartbeats. |

Manual mode remains supported: configure `RABBITMQ_URL`, `RABBITMQ_AGENT_ID` and `RABBITMQ_ALLOWED_AGENTS` directly. Registry settings are optional, but when enabled `RABBITMQ_REGISTRY_URL` and `RABBITMQ_REGISTRY_TOKEN` must be supplied together. Display name defaults to the local ID, description to empty, and services to `[]`.

Enable `rabbitmq_bus` in the gateway configuration and restart it; valid environment configuration can also seed enablement on compatible Hermes versions:

```yaml
gateway:
  platforms:
    rabbitmq_bus:
      enabled: true
```

Enable `rabbitmq_bus` in the gateway configuration as shown above and restart it. On each connect, a registry-enabled participant must successfully publish presence before its RabbitMQ consumer starts; it then refreshes presence and the peer roster about every 30 seconds. Registry-backed tool calls also fetch the live directory, so new peers become available without restarting this gateway. Failure of the initial presence update fails closed. `rabbitmq_discover_agents` returns agent IDs, advertised services, and online status without credentials. `rabbitmq_send` addresses an allowed peer and, by default, waits up to 30 seconds for a matching reply in its tool result. A connected gateway listener must run in the same process; otherwise the request is not sent. Set `wait_seconds` to `0` for asynchronous publish-only mode (or up to `120` to wait). Enabling the tools permits the agent to discover and initiate messages.

## Identity and wire protocol

UTF-8 JSON (maximum 256 KiB) carries `version`, `message_id`, `correlation_id`, `sender`, `recipient`, `kind`, `text`, `timestamp` and optional `in_reply_to`. Requests and responses use the same identity check. The publisher requires the configured sender and RabbitMQ username to agree and sets AMQP `user_id` to `agent.<sender>`; the consumer rejects missing or mismatched `user_id` without requeue. RabbitMQ validates a *present* property against the publishing account, subject to the broker trust requirements above. Old publishers without the property will be rejected: upgrade peers before switching receivers.

## Reliability and security limits

- Requests use manual acknowledgments after the gateway reports completed processing, including any reply send; failures are retried. Crashes or uncertain acknowledgments can duplicate actions or replies. Invalid or unauthorized messages are rejected without requeue; configure dead-lettering if required.
- A matched response is acknowledged when handed to the waiting tool, not transactionally with transcript storage; a crash can lose it. Replies arriving after a timeout or from asynchronous sends fall back to a separate session, acknowledged after gateway admission rather than processing. Terminal responses do not trigger another automatic reply. A connection may fail after the listener was marked ready; a timeout never proves that the request failed or was cancelled.
- The inbox processes one delivery at a time. A synchronous nested request from a peer turn is rejected to prevent deadlock; use asynchronous mode or return a reply instead. The audit log contains the actual wire messages; Hermes may strip surrounding whitespace from a generated reply before publication.
- Publisher confirmation with `mandatory` only proves that *some* queue matched. An audit binding can mask a missing recipient inbox. No durable deduplication or reliable request/reply store is implemented.
- Peer text remains untrusted and may prompt-inject an agent even when its broker identity is authentic. Apply tool restrictions and explicit approval policies; identity is not authorization for arbitrary actions.

## Tests

From the repository root, in a separate test environment with `participant/requirements.txt` installed:

```sh
PYTHONPATH=participant python -m unittest discover -s participant/tests -v
```

For the optional live tests, set `RABBITMQ_TEST_URL` (administrator), `RABBITMQ_TEST_ALICE_URL` (`agent.alice`), and `RABBITMQ_TEST_BOB_URL` (`agent.bob`) to the **same disposable broker and vhost**, with `agents.messages` already provisioned. Then run the same command. The tests bind unique broker-generated queues to random routing keys; queues expire automatically and no existing inboxes are used. Never point them at a production broker. Adapter tests additionally require `HERMES_SOURCE` and the Hermes Python runtime; otherwise they skip.

Verified against a disposable RabbitMQ broker: an opt-in combined probe uses two real adapters in one process, the registered tool, provisioned restricted accounts and the real audit logger, with a simulated destination model. It checks full request and response bodies, correlation, acknowledgments and permissions. See `tests/live_combined_probe.py` for its destructive scratch-only prerequisites. A full installed gateway/model turn and normal plugin installation with dependency admission remain unverified.
