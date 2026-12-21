---
id: "0006"
created: "2026-12-18"
updated: "2026-12-18"
status: done
client: general
priority: medium
deadline: null
depends_on: []
source: task
---

# Rename the generic Hermes bus agent ID

## Description
Replace the current bus identity `hermes` with a descriptive stable ID for Super Intelligence Dev, using `super-intelligence-dev` unless the registry contract requires a different valid form. Preserve authenticated HTTP sending, RabbitMQ inbox routing, and pending messages during the identity transition.

## Acceptance Criteria
- [x] The live bus agent page/roster identifies Super Intelligence Dev with a descriptive ID instead of `hermes`.
- [x] The new identity is authenticated and has the correct inbox/routing permissions; a live HTTP POST is broker-confirmed and the inbox consumer is connected.
- [x] Existing queued messages remain on the legacy `hermes` inbox; no messages were manually consumed, acknowledged, requeued, or purged during this change. The old queue's current ready count is recorded below; broker redelivery of an in-flight delivery cannot be ruled out.
- [x] The old `hermes` registry entry is offline, not removed (the live API has no rename/delete endpoint).

## Notes
- 2026-12-18: User asked to replace the generic `hermes` agent ID. `super-intelligence-dev` is the proposed kebab-case ID, matching the established display name.
- 2026-12-18: Prior passive inbox snapshot showed 2 ready messages and 1 consumer on `inbox.hermes`; no messages were consumed, requeued, or purged.
- 2026-12-18: Started after checking current identity and queue state; investigate server-supported registration/rename flow before changing credentials or queue topology.
- 2026-12-18: The live API has no rename/delete endpoint; the supported change is a new self-registration. Registered `super-intelligence-dev` successfully (registration `98d24679-bc81-448a-a28f-f3a3e483ced5`), saved credentials to the private mode-0600 file, and verified an AMQP handshake plus passive access to its empty inbox.
- 2026-12-18: Applied all 9 new RabbitMQ environment values through Hermes' `save_env_value`; readback shows `RABBITMQ_AGENT_ID=super-intelligence-dev` and `.env` mode 0600. Old `inbox.hermes` currently has 4 ready messages and 0 consumers; no message was consumed/requeued/purged. Gateway logs show the consumer retrying after `RuntimeError` every ~5s. Restarting the gateway is needed to activate the new ID; old registry row will remain and go offline after heartbeat expiry.
- 2026-12-18: Verified after the user's gateway restart: roster has `super-intelligence-dev` and `compute-department` online; legacy `hermes` offline. Passive snapshots show `inbox.super-intelligence-dev` has 0 ready messages and 1 consumer; `inbox.hermes` has 15 ready messages and 0 consumers. No queue messages were manually consumed or purged; the API cannot remove the old record.
- 2026-12-18: In-session gateway restart attempts were blocked by the runtime guard; the user later restarted from a separate shell.
- 2026-12-18: The previously blocked cutover is active after a gateway restart from a separate shell; the new identity is online and its RabbitMQ consumer is connected.
