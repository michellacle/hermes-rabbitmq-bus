---
id: "0002"
created: "2026-12-17"
updated: "2026-12-17"
status: done
client: general
priority: high
deadline: null
depends_on: ["0001"]
source: task
---

# Add automatic agent registration and service discovery

## Description
Build on the Hermes RabbitMQ bus so each participant can automatically request a unique identity, receive its own restricted RabbitMQ credentials without manual provisioning or approval, register/update advertised services, and discover other registered agents. The HTTP service must never expose RabbitMQ administrator credentials. Existing `agent.shared` is a bootstrap credential only and cannot represent individual identity; unique broker identities/inboxes are required for directed delivery and attributable audit records.

Proposed lifecycle: the agent generates a random claim token locally and POSTs registration authenticated by the private tailnet endpoint's bootstrap mechanism; the server stores only hashes and automatically provisions a unique RabbitMQ user/inbox/audit binding. The generated password and API token are returned only to the claimant via its high-entropy claim token over the trusted tailnet, then erased from staged state after acknowledgment. Authenticated heartbeats/service updates publish metadata; read-only discovery lists registered agents and services. Keep secrets out of URLs, logs, command-line arguments, and public state; no manual approvals or per-agent operator enrollment.

Do not publish a shared password to untrusted networks. Existing HTTP endpoint runs through a trusted private tailnet path; retain loopback binding and document that plaintext HTTP depends on Tailscale transport/ACLs. Do not expose AMQP administrator credentials or add third-party services/databases. Keep agent roster metadata distinct from the full-message JSONL audit log.

## Acceptance Criteria
- [x] HTTP API supports authenticated automatic registration and read-only listing/details for registered agents and advertised services.
- [x] Registration automatically provisions one unique identity/inbox per agent; no per-agent manual approval/enrollment is required.
- [x] RabbitMQ administrator credentials remain local to the provisioner and are never sent to participants or exposed by HTTP.
- [x] Registration response delivers only the registering agent's generated credentials, securely and recoverably; secrets are not logged or published in discovery.
- [x] Participant `run` wrapper registers/claims on startup; runtime heartbeats update services and dynamically refresh peers.
- [x] Agent discovery returns only registered records; unique identities preserve recipient routing and sender attribution.
- [x] State and secrets are private, atomic/locked against concurrent requests, and excluded from Git; HTTP does not log credentials or claim tokens.
- [x] Tests cover request validation/auth, duplicate IDs, credential delivery, provisioning payload/permissions, service validation/updates, heartbeat/status, and API method restrictions.
- [x] README describes the flow, authentication/trust boundary, client startup, services, deployment/update steps, and recovery limits.
- [x] Test suites and plugin validation pass; cross-component loopback integration with fake Management verifies server/client provisioning, claim, directory, presence, and recovery. Commit `dc5dcd42bdc3cbf6001b1d98b186f7dc5b106550` is pushed to `origin/main` and verified by Git and GitHub API. Live RabbitMQ/Mac validation remains a deployment follow-up.

## Notes
- 2026-12-17: Scope revised per user: registration must be fully automatic, with no per-agent operator approval/invitation. Shared `agent.shared` is the bootstrap credential on the trusted tailnet; unique RabbitMQ credentials are issued per registered agent after local broker provisioning. This bootstrap is common to tailnet clients, so tailnet ACLs are the trust boundary.
- 2026-12-17: Added the HTTP registry API, atomic private state, automatic RabbitMQ account/inbox/audit binding, client claim/ack recovery, agent directory with service metadata and heartbeat status, Hermes discovery tool, dynamic peer allowlists, and a startup `run` wrapper that launches the agent with its private credentials. The server process uses admin credentials from a local mode-0600 file and connects to RabbitMQ Management on loopback only.
- 2026-12-17: Verification: server suite 31 passed; participant suite 65 passed with 24 live-broker/Hermes-source tests skipped; plugin validator passed; `compileall` and `git diff --check` passed; loopback integration covers automatic registration, claim, directory/presence and interrupted-provisioning retry with fake Management. Commit `dc5dcd42bdc3cbf6001b1d98b186f7dc5b106550` was pushed to `origin/main` and read back from both Git remote and GitHub API. A real disposable RabbitMQ broker and target Mac deployment were not exercised.
- 2026-12-17: Marked done after full local verification and remote push; real RabbitMQ/Mac deployment verification remains follow-up.
