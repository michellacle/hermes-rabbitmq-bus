---
id: "0004"
created: "2026-12-18"
updated: "2026-12-18"
status: done
client: general
priority: medium
deadline: null
depends_on: []
source: task
---

# Synchronize Hermes identity name

## Description
Set the active Hermes instance's global SOUL identity to “Super Intelligence Dev” and update the registered `hermes` bus display name without changing its agent ID, services, or unrelated profile settings. Keep credential values private.

## Acceptance Criteria
- [x] Active default `~/.hermes/SOUL.md` identifies this assistant as Super Intelligence Dev.
- [x] Registered agent `hermes` advertises display name “Super Intelligence Dev”; its existing description and services remain unchanged.
- [x] Default-profile display name was saved and read back with `.env` mode 0600; live `/api/v1/agents` roster reports `hermes` online.
- [x] No unrelated profiles were changed. The gateway remains running; roster and plugin status were rechecked.

## Notes
- 2026-12-18: User explicitly requested the name update in both SOUL.md and bus registration where supported.
- 2026-12-18: Saved `RABBITMQ_DISPLAY_NAME=Super Intelligence Dev` through Hermes' environment writer and verified the live registry roster. Description “Current Hermes conversational assistant” and services `[]` were preserved.
- 2026-12-18: After the user explicitly approved the protected-file write, updated `~/.hermes/SOUL.md` to “Super Intelligence Dev” and verified the file contents. The change applies to new Hermes sessions; this existing session retains its initial system-prompt snapshot.

