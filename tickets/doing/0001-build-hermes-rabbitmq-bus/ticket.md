---
id: "0001"
created: "2026-12-17"
updated: "2026-12-17"
status: doing
client: general
priority: medium
deadline: null
depends_on: []
source: task
---

# Build Hermes RabbitMQ communication bus

## Description
Build and publish a public open-source repository with two distinct roles: RabbitMQ Mac provisioner and Hermes participant. Include a local-network HTTP discovery/documentation endpoint with no credentials, full-content text audit history retained 30 days, instructions for agents, and tests. Do not install on the Mac or change Hermes profiles without explicit scope. Protect private details and logs from publication.

## Acceptance Criteria
- [ ] Provisioner configures RabbitMQ and discovery service without destructive resets or leaking credentials.
- [ ] Participant can send and receive through Hermes; both paths exercised where environment permits.
- [ ] Logger writes full messages in local text files and safely manages 30-day retention.
- [ ] README explains both bootstrap roles, discovery and failure/security limitations.
- [ ] Appropriate automated and end-to-end tests run and results documented.
- [ ] Public GitHub repository exists with tested code and README, verified by remote read-back.

## Notes
- 2026-12-17: Work started; parallel participant, server and logger development. No system RabbitMQ or Docker is installed. Created isolated scratch RabbitMQ 3.12.1 from Ubuntu packages, bound to loopback only, for integration tests. No system installation performed.
- 2026-12-17: An `AGENTS.md` agent-instruction-file creation was refused when approval timed out; do not retry. README will serve as bootstrap documentation.
- 2026-12-17: Public GitHub repository `michellacle/hermes-rabbitmq-bus` created, verified public and currently empty. MIT license selected as a conventional permissive default. Local code is a standalone Git repository. Parent collection uses submodules; initial submodule registration requires a first commit, so defer registration until the initial push.
- 2026-12-17: On isolated RabbitMQ 3.12.1 management API, setup repeated successfully; enrolled alice, bob, and read-only auditor; participant AMQP publish reached bob's inbox and the running audit logger recorded the full message. Hermes adapter method tests passed against installed API; a real two-agent model conversation and macOS provisioning remain unverified.
- 2026-12-17: Plugin validation and isolated discovery pass, but normal Git-based install is not verified. Final review found sender impersonation and replies missing the originating session. Separate implementation work is addressing those defects before recommending deployment. Daily text logs retain each record at least 30 days; tickets and operational logs are gitignored.
- 2026-12-17: Added `tools/audit_view.py` for readable, filterable local log replay and follow; four unit tests passed and it displayed real scratch-broker records. Project README created. Open-source repo remains empty until review and publication.
- 2026-12-17: Logger now supports strict file/directory sync by default and explicit weaker opt-in, with macOS F_FULLFSYNC handling mocked only and secret-safe error logging. All 33 logger tests passed, including live RabbitMQ, on Linux. Actual Mac durability remains untested.
- 2026-12-17: Participant now validates broker-authenticated sender user_id and has an in-process correlated reply handoff. All 33 participant tests passed, including five real-broker tests and an isolated two-peer simulated-transport Hermes test; 14 server and 4 viewer tests also passed. A combined real-broker/two-adapter/logger test is running. Real model, Git plugin installation, and Mac provisioning remain unverified.
- 2026-12-17: Combined disposable-broker probe passed twice: two real Hermes adapters, real tool registry and audit logger, synthetic handler, full request/reply logging, restricted account permissions and broker acknowledgment checks. Probe-created resources were independently confirmed removed. Published experimental public main commit `00be21874cbe0a61c76de711bc0dc109b046c8a6` and verified GitHub remote/readme. Isolated broker, logger, and epmd stopped. Ticket remains open: standard plugin installation/dependency admission and actual Mac plus real model/gateway conversation have not been verified; do not recommend unattended installation yet.
- 2026-12-17: Pulled and verified compute department's shared discovery change (`ebb86ba`), updated shared self-send support and pushed commit `2cb5cc8`. Live remote shared loopback message succeeded after endpoint recovered. Follow-up per-agent registration/discovery work is tracked in `../0002-agent-registration-service-discovery/`.

