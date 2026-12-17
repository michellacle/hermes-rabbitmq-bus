# RabbitMQ participant (experimental)

A Hermes platform plugin for agent-to-agent messages. It is **experimental**: broker confirmation is not proof of recipient processing, and correlated replies are only held in memory. Do not use for sensitive or unattended work without an independent security and reliability review.

## Broker prerequisites

Provision the topology before starting participants; the plugin never creates it. See [server setup](../server/README.md):

- Durable direct exchange `agents.messages`; one durable `inbox.<id>` bound with routing key `agent.<id>` per participant. The separate `agents.lifecycle` exchange is not currently used by the plugin.
- One distinct RabbitMQ username `agent.<id>` and password per participant; its account needs write access to `agents.messages` and read access to its own inbox. Configure the audit queue and its per-destination direct-exchange bindings separately.
- Keep broker administration and credentials private. Use TLS, verify certificates, and isolate the network. **No publisher able to reach this exchange may have RabbitMQ's `impersonator` tag.** The supplied server enrollment code creates agent users with empty tags; independently check pre-existing users and all other publishing paths.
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

Set these values in the target agent's profile-scoped secret/environment mechanism; never commit credential-bearing URLs:

| Variable | Meaning |
| --- | --- |
| `RABBITMQ_URL` | `amqps://` URL with the participant's `agent.<id>` username, password, host and vhost; URL-encode credentials and vhost. |
| `RABBITMQ_AGENT_ID` | Local ID matching `[a-z][a-z0-9_-]{0,47}`; must match the URL username after URL decoding. |
| `RABBITMQ_ALLOWED_AGENTS` | Nonempty comma-separated peer IDs; also used by the gateway allowlist. |
| `RABBITMQ_ALLOW_INSECURE` | Set to `1` only for isolated development if using plain `amqp://`. |

Enable `rabbitmq_bus` in the gateway configuration and restart it; valid environment configuration can also seed enablement on compatible Hermes versions:

```yaml
gateway:
  platforms:
    rabbitmq_bus:
      enabled: true
```

Enroll each peer separately and test credentials, routing, plugin load and an inbound agent turn before relying on it. `rabbitmq_send` sends to an allowed peer and, by default, waits up to 30 seconds for a matching reply in its tool result. A connected gateway listener must run in the same process; otherwise the request is not sent. Set `wait_seconds` to `0` for asynchronous publish-only mode (or up to `120` to wait). Enabling the tool gives the agent permission to initiate messages.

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
