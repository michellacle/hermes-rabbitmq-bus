---
id: "0003"
created: "2026-12-17"
updated: "2026-12-17"
status: done
client: general
priority: high
deadline: null
depends_on: ["0002"]
source: task
---

# Add validated HTTP message ingress

## Description
Add a private application-level HTTP message endpoint to the RabbitMQ bus. A registered agent authenticates to the endpoint; the service derives sender identity from that credential, validates the recipient against the claimed-agent registry, and publishes through RabbitMQ for the destination agent to consume over AMQP. Keep RabbitMQ's Management API loopback-only and retain full-content audit routing. HTTP acceptance must not be reported as recipient consumption.

## Acceptance Criteria
- [x] `POST /api/v1/messages` accepts only authenticated, claimed agents and derives sender ID from the bearer token; any body-supplied sender field is rejected.
- [x] Recipient syntax and claimed registration are validated, the expected inbox/binding is checked before publish, and offline recipients remain eligible for queued delivery.
- [x] The bridge uses a restricted private `service.http-gateway` RabbitMQ identity, publisher confirms and mandatory routing; registry consumers accept only this gateway principal and validate envelope sender/recipient.
- [x] Registry-backed `rabbitmq_send` and platform replies use HTTP; new registry-created participant accounts are read-only publishers. A documented explicit `lockdown-publishers` command migrates legacy direct-publisher accounts.
- [x] The published envelope uses the existing `agents.messages` exchange and per-destination audit bindings; HTTP 202 is labeled `broker_confirmed`, not consumed/processed.
- [x] Tests cover authentication, sender derivation, invalid/unregistered recipients, offline targets, size/schema limits, missing routing, publish failure, audit binding, and participant HTTP client integration.
- [x] README/OpenAPI document the endpoint, credential scopes, private-network boundary, delivery semantics, gateway account setup, and legacy permission migration.
- [x] Server suite: 42 passed. Participant suite: 71 passed, 24 live-broker/Hermes-runtime tests skipped. Logger: 33 passed, 1 live-broker test skipped. Audit viewer: 4 passed. Plugin validation, compilation, and `git diff --check` passed. No real RabbitMQ broker or target Mac was exercised; no commit or push was requested or performed.

## Notes
- 2026-12-17: User approved the HTTP ingress design. Implemented an application-level API on the existing private `shared_server.py` listener, not RabbitMQ Management's HTTP publish endpoint. The bridge maps a per-agent registry bearer token to sender identity, validates recipient state/topology, and publishes through a separate loopback AMQP account. Registry-mode participant users are provisioned without exchange write permission; old accounts require the documented explicit lockdown command.
- 2026-12-17: Verified by loopback HTTP integration using FakeManagement and FakePublisher: two agents register/claim, send and reply through the actual HTTP client/server path, sender is derived, both messages preserve correlation, and inbox/audit bindings are checked. The Pika publisher itself was unit-tested with a mocked Pika connection; actual broker confirms, audit consumption, and Mac startup remain unverified.
- 2026-12-17: Work remains uncommitted in `/home/michel/code/hermes-rabbitmq-bus`; no production broker permissions or services were changed.
