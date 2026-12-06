# ADR-0025: Agent authority levels on every MCP tool and A2A skill (AS-1)

Status: Accepted (2026-12-06)

Adopts Agentic Standard v2 rule AS-1 (warehouse-docs
`docs/architecture/agentic-standard.md`, fleet rule
`agents/fleet/agent-authority.md`) for the A2A agent of this context, following
the reference rollout in product-master (PR #87). No wire change beyond one
extra tag per skill on the Agent Card; no migration, no new event type, no
change to what the agent can do.

## Context

The fleet agent capability graph (warehouse-docs
`docs/architecture/agent-capability-graph.json`) is generated from the
authority declarations on each context's MCP tools and A2A skills. It listed
both A2A skills of this context as `unclassified` (`authority: null`), so the
supervising agent (warehouse-ops-agent) could not tell from the catalogue what
gating a call needs.

The levels (AS-1):

| Level | Meaning |
| --- | --- |
| L1 inform | reads facts, changes nothing |
| L2 recommend | returns a proposal or ranking, changes nothing, raises no event |
| L3 act on approval | changes state (idempotency key); a human confirmation sits between proposal and call |
| L4 act within an envelope | changes state without per-call approval; only where an ADR of the owning context grants it |

## Decision

Every skill on the Agent Card (`internal/adapters/inbound/a2a/server.go`)
carries exactly one `authority:L<n>` tag:

| Surface | Name | Level | Why |
| --- | --- | --- | --- |
| A2A | `transfer_status` | L1 | Reads one transfer and its audit trail through `GetTransfer`; returns facts only, no recommendation, no write. |
| A2A | `find_stuck_transfers` | L1 | Lists non-terminal transfers older than a threshold through `FindStuckTransfers`; a filtered read of facts, not a proposal. |

No skill is L2 or L3: the agent is read-only (ADR-0020's write gate — `Deps`
carries only the two read use cases, `cmd/a2a` writes no outbox row), and
neither skill ranks, proposes or recommends. The level documents the gating
the caller applies; this context adds no authentication.

The MCP tools (`get_transfer`, `list_transfers`, `find_stuck_transfers`,
`simulate_transfer_options`) are out of scope of this change: all four are
read-only (`readOnlyHint: true`, ADR-0008) and are left exactly as they are.

### Enforcement

`internal/adapters/inbound/a2a/authority_test.go`:

- `TestEveryAgentSkillDeclaresAuthority` builds the real card and asserts each
  skill carries exactly one valid level (a `write`-tagged skill must be L3, a
  read skill L1 or L2) and pins the level of each skill above.
- `TestSkillAuthoritySensorFailsOnBadSkills` proves the sensor fails on a
  missing, duplicated, unknown or mismatched level.

Removing the tag from one skill turns the first test red (mutation-checked).

## Consequences

- The next capability-graph refresh lists both skills as L1 with
  `confirmation: none` instead of `unclassified`.
- A future skill must declare its level in the same change; a write skill can
  only appear through an ADR that amends ADR-0020's read-only charter, and is
  then L3.
