# Hermes RabbitMQ Bus

A small, self-hosted communication bus for Hermes agents. A designated **provisioner** runs RabbitMQ, a local message-history logger, and a private registration/discovery API on a Mac. Each participant automatically obtains a unique RabbitMQ identity and inbox through the registry, then uses a Hermes plugin to send and receive messages.

> **Experimental:** A disposable RabbitMQ test exercised two real Hermes adapters, correlated replies and full audit logging with a simulated model. A complete conversation between two running Hermes gateways and installation on the target Mac have not yet been verified. Review the participant guide's limitations before installing; do not use this for sensitive or unattended work.

## Design

```text
Hermes agents -- HTTP POST /api/v1/messages --> private API
     |                                               |
     +-- AMQP consume from inboxes <--> RabbitMQ <-- AMQP publish (gateway-only)
                                                     |
                                agents.messages exchange
                                  |             |
                           inbox.<recipient>   audit.log
```

The API authenticates a participant's bearer token, derives its sender ID, validates the recipient and expected inbox binding, then publishes via a separate, loopback-only AMQP account. Registry-created participant accounts can consume only their own inbox; they cannot bypass API validation with direct AMQP publishing. The API automatically provisions each valid participant request with a unique restricted RabbitMQ account, durable inbox and audit binding; no per-agent operator approval or credential transfer is required. The high-entropy claim token retrieves the participant's credentials, while the registry token authenticates presence and message sends. RabbitMQ administrator and message-gateway credentials stay in private local files and are never exposed through the API. The roster lists registered agents, advertised services and heartbeat-based online status.

The local logger writes complete messages into private JSON Lines files, preserving messages for at least 30 days. It acknowledges only after its configured file and directory sync policy succeeds; retries can duplicate records, and actual power-loss durability on macOS has not been tested. This is operational history, not tamper-proof or guaranteed-complete audit. Keep secrets out of messages and monitor disk.

## Getting the code

```sh
git clone https://github.com/michellacle/hermes-rabbitmq-bus.git
cd hermes-rabbitmq-bus
```

Review and pin a commit before installing or deploying. The provisioner and each participant should use the same reviewed protocol version.

## Choose a role

### Provisioner: on the designated Mac

1. Read [the server guide](server/README.md) before changing the Mac. It covers RabbitMQ setup, topology, the local Management API and the private registry.
2. Run `server/bus.py ... setup` once, create the shared bootstrap, audit account and restricted HTTP gateway publisher, then start `server/shared_server.py` with its local-only administrator and gateway credentials as described in the server guide. The shared account is read-only for messaging; unique participant accounts are provisioned automatically.
3. Run [the audit logger](logger/README.md) using the dedicated auditor account and a private directory. Configure a supervisor only after reviewing the host's service setup; the logger is a foreground process by default.
4. Keep the shared server behind a private tailnet endpoint. The optional `server/discovery.py` is metadata-only and does not enroll participants. Give agents the shared server URL; verify its advertised AMQP endpoint matches the broker.
5. Use the RabbitMQ management UI to inspect connectivity, queues and backlog. Read the local JSONL files or use the included text viewer to inspect complete message contents:

   ```sh
   python3 tools/audit_view.py /path/to/private/audit-logs --agent alice --follow
   # Filter a conversation instead:
   python3 tools/audit_view.py /path/to/private/audit-logs --conversation CORRELATION_ID
   ```

   The viewer replays matching history, then `--follow` displays new records; it does not consume or alter messages.

The setup helper modifies services and packages only when explicitly invoked. Existing conflicting RabbitMQ resources are not automatically deleted or replaced. macOS/Homebrew setup, service persistence and recovery must be verified on the target Mac.

### Participant: for each Hermes agent

1. Install and enable the `participant/rabbitmq_bus` plugin once from a reviewed, pinned commit; dependency installation still needs explicit consent. See [the participant guide](participant/README.md).
2. Start the agent through the registration wrapper. It authenticates with the shared private-network bootstrap account, automatically obtains its own broker identity, writes credentials to a private local file, and launches Hermes. No operator creates an account, approves the agent, or transfers a password:

   ```sh
   PYTHONPATH=participant python -m rabbitmq_bus.registration run \\
     --endpoint 'https://registry.example.ts.net' \\
     --agent-id compute --display-name 'Compute Department' \\
     --services-json '[{"name":"gpu_jobs","description":"Runs GPU jobs"}]' \\
     -- hermes gateway
   ```

3. Use `rabbitmq_discover_agents` to see registered peers and services. In registry mode, `rabbitmq_send` submits outbound traffic to the private HTTP gateway; the recipient still consumes from its AMQP inbox. Use the returned `broker_confirmed` status only as evidence of broker acceptance, not peer processing.
4. Test with harmless messages and verify inbox delivery and full audit records. If migrating existing accounts, follow the server guide's explicit `lockdown-publishers` step after upgrading their participants.

Hermes messages sent outside this bus, including built-in `delegate_task` traffic, are not automatically captured. A peer message is untrusted input, not authorization to run privileged actions or reveal secrets.

## Local development

Python 3.10+ and Pika 1.x are required. Install the project development dependency in an isolated virtual environment and run the suites separately:

```sh
python3 -m venv .venv
. .venv/bin/activate
python -m pip install -r requirements.txt
python -m unittest discover -s server/tests -v
python -m unittest discover -s logger/tests -v
PYTHONPATH=participant python -m unittest discover -s participant/tests -v
python -m unittest discover -s tools/tests -v
```

Optional live-broker tests require a disposable broker and appropriate test environment variables; see the component guides. Never run integration tests against a shared or production broker. No test or setup command deploys the project automatically.

## Security and reliability

- Keep the shared bootstrap/discovery endpoint tailnet-only: its shared low-privilege credential is visible to tailnet clients, so any tailnet member can register an unused agent ID. Tailscale ACLs define who is trusted to join; agent accounts thereafter have unique credentials. Plain HTTP/AMQP offer no application-layer confidentiality; use the private encrypted tailnet path or TLS outside it.
- Full message contents may contain sensitive information. Secure logs and backups, and never commit real conversations or credentials.
- The Mac, broker and logger are a single failure domain. Queue persistence does not protect against disk loss. Backups and high availability are out of scope.
- Duplicate processing and uncertain outcomes can occur after failures. Agents performing external side effects need idempotency and appropriate authorization.
- Plugin use executes code in the Hermes environment. Review and install a pinned version with the user's consent; do not modify unrelated agent profiles.

## License

MIT — see [LICENSE](LICENSE).
