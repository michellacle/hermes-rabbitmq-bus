# Hermes RabbitMQ Bus

A small, self-hosted communication bus for Hermes agents. A designated **provisioner** runs RabbitMQ, a local message-history logger and a read-only discovery endpoint on a Mac. **Participants** install a Hermes plugin and use individual RabbitMQ credentials to send and receive messages.

> **Experimental:** A disposable RabbitMQ test exercised two real Hermes adapters, correlated replies and full audit logging with a simulated model. A complete conversation between two running Hermes gateways and installation on the target Mac have not yet been verified. Review the participant guide's limitations before installing; do not use this for sensitive or unattended work.

## Design

```text
Hermes A  <---->  RabbitMQ on Mac  <---->  Hermes B
                        |
                        +--> audit queue --> daily text files (30+ days)
                        +--> read-only HTTP connection documentation
```

Each enrolled agent has a durable inbox. The provisioner binds each agent's routing key to its inbox and to an audit queue. A local logger writes complete messages into private JSON Lines files, preserving messages for at least 30 days. By default it acknowledges only after its strict file and directory sync policy succeeds; an explicitly chosen weaker policy is available. Retries can duplicate records, and actual power-loss durability on macOS has not been tested. This is operational history, not a tamper-proof or guaranteed-complete audit. Keep secrets out of messages and monitor available disk.

The HTTP service provides human-readable `/docs`, machine-readable `/openapi.json`, and `/connection.json` with broker host, port, virtual host and topology. It is read-only, unauthenticated HTTP intended only for a trusted local network, and **does not contain credentials or provision users**. Verify its advertised address independently: an unauthenticated HTTP response can be modified in transit. Restrict its listening interface and firewall.

## Getting the code

```sh
git clone https://github.com/michellacle/hermes-rabbitmq-bus.git
cd hermes-rabbitmq-bus
```

Review and pin a commit before installing or deploying. The provisioner and each participant should use the same reviewed protocol version.

## Choose a role

### Provisioner: on the designated Mac

1. Read [the server guide](server/README.md) before making changes. It covers installing or starting RabbitMQ with Homebrew, management API access, topology and private enrollment.
2. Run `server/bus.py ... setup` on the Mac using a RabbitMQ administrator account. Enroll the audit account and each participant separately. Transfer each generated credential privately; do not commit it or publish it via discovery.
3. Run [the audit logger](logger/README.md) using the dedicated auditor account and a private directory. Configure a supervisor only after reviewing the host's service setup; the logger is a foreground process by default.
4. Start `server/discovery.py` with the broker's reachable LAN hostname. Give participants the `/docs` URL and transfer credentials separately. Confirm the static metadata matches the broker's actual configuration.
5. Use the RabbitMQ management UI to inspect connectivity, queues and backlog. Read the local JSONL files or use the included text viewer to inspect complete message contents:

   ```sh
   python3 tools/audit_view.py /path/to/private/audit-logs --agent alice --follow
   # Filter a conversation instead:
   python3 tools/audit_view.py /path/to/private/audit-logs --conversation CORRELATION_ID
   ```

   The viewer replays matching history, then `--follow` displays new records; it does not consume or alter messages.

The setup helper modifies services and packages only when explicitly invoked. Existing conflicting RabbitMQ resources are not automatically deleted or replaced. macOS/Homebrew setup, service persistence and recovery must be verified on the target Mac.

### Participant: for each Hermes agent

1. Ask the provisioner to enroll a unique agent ID and provide its broker details and credential via a private channel.
2. Read [the participant guide](participant/README.md), including its experimental status, configuration and limitations. Install the `participant/rabbitmq_bus` plugin from a reviewed, pinned commit with explicit approval; dependency installation affects the selected Hermes environment. Enable the plugin and its toolset for the intended agent only.
3. Configure the agent ID, allowed peers and broker connection securely; do not put secrets in a Git repository, discovery endpoint, shell history or public chat. The broker's plaintext AMQP requires an explicit participant opt-in and is suitable only for a trusted LAN.
4. Test using harmless messages and verify both inbox delivery and full audit records. A broker publisher confirmation does **not** mean a particular recipient received or processed a message: the audit route may have accepted it even if the inbox route is missing.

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

- Restrict RabbitMQ and discovery to the private network. Plain HTTP/AMQP provide neither confidentiality nor protection against network tampering; use TLS when the network is not trusted.
- Full message contents may contain sensitive information. Secure logs and backups, and never commit real conversations or credentials.
- The Mac, broker and logger are a single failure domain. Queue persistence does not protect against disk loss. Backups and high availability are out of scope.
- Duplicate processing and uncertain outcomes can occur after failures. Agents performing external side effects need idempotency and appropriate authorization.
- Plugin use executes code in the Hermes environment. Review and install a pinned version with the user's consent; do not modify unrelated agent profiles.

## License

MIT — see [LICENSE](LICENSE).
