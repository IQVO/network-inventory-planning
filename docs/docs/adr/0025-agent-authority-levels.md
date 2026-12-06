# ADR-0025: Agent authority levels on every MCP tool and A2A skill (AS-1)

Status: Accepted (2026-12-06)

Adopts Agentic Standard v2 rule AS-1 (warehouse-docs
`docs/architecture/agentic-standard.md`, fleet rule
`agents/fleet/agent-authority.md`) for both agent surfaces of this context —
the MCP server (`cmd/mcp`, ADR-0008) and the A2A agent (`cmd/a2a`, ADR-0020) —
following the reference rollout in product-master (PR #87). The only wire
change is one `_meta` entry per MCP tool and one tag per A2A skill. No
migration, no new event type, and neither surface gains or loses a capability.

## Context

The fleet agent capability graph (warehouse-docs
`docs/architecture/agent-capability-graph.json`) is generated from the
authority declarations on each context's MCP tools and A2A skills. It listed
both A2A skills of this context as `unclassified` (`authority: null`), and the
four MCP tools declared no level at all (only `readOnlyHint: true`), so the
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

Every MCP tool declares its level in `_meta` under `com.warehouse/authority`
(`internal/adapters/inbound/mcp/authority.go`, set on each `mcp.Tool` in
`tools.go`), and every A2A skill on the Agent Card
(`internal/adapters/inbound/a2a/server.go`) carries exactly one
`authority:L<n>` tag:

| Surface | Name | ReadOnlyHint | Level | Why |
| --- | --- | --- | --- | --- |
| MCP | `get_transfer` | true | L1 | One transfer and its audit trail through `GetTransfer`; facts only. |
| MCP | `list_transfers` | true | L1 | A filtered, paged list of transfers through `ListTransfers`, newest first; facts only. |
| MCP | `find_stuck_transfers` | true | L1 | Non-terminal transfers older than a threshold through `FindStuckTransfers`, stalest first; a filtered read, not a proposal. |
| MCP | `simulate_transfer_options` | true | L1 | A per-site projection of read-model facts, not a ranked proposal (see below). |
| A2A | `transfer_status` | — | L1 | Same read as `get_transfer`; no recommendation, no write. |
| A2A | `find_stuck_transfers` | — | L1 | Same read as the MCP tool of that name. |

### Why `simulate_transfer_options` is L1, not L2

L2 is for a tool that returns a proposal or a ranking: a "do this" answer.
`SimulateTransferOptions.Execute`
(`internal/application/usecases/simulate_transfer_options.go`) does not do
that. It builds the fail-closed planning snapshot and returns, for each
participating site, read-model facts and simple arithmetic over them: origin
and destination enabled flags, total in-window demand, capacity over the
published window, and headroom (capacity minus demand). The sites are sorted
by **site id**, not by any score. The tool proposes no transfer: no
origin/destination pair, no quantity, no "best" option. The planner that does
propose transfers (`POST /v1/transfer-proposal-runs`, the scheduled rebalance)
is not exposed on any agent surface. The name says "options", but the
handler returns a view of the network state, so the tool is L1. If a later
change makes it return ranked or proposed transfers, that change must move it
to L2 under its own ADR.

No tool or skill is L2 or L3: both surfaces stay read-only (ADR-0008, and
ADR-0020's write gate). Every MCP tool already declared `readOnlyHint: true`, so
no hint changed. The level documents the gating the caller applies; this
context adds no authentication.

### Enforcement

- `internal/adapters/inbound/mcp/authority_fitness_test.go`:
  `TestEveryAgentToolDeclaresAuthority` lists the tools over the real
  Streamable HTTP handler (`inboundmcp.Handler`, every port wired) and asserts
  exactly one valid level per tool (`readOnlyHint: false` ⇒ L3, read-only ⇒ L1
  or L2) and the level in the table above;
  `TestToolAuthoritySensorFailsOnBadTools` proves the sensor can fail.
- `internal/adapters/inbound/mcp/registry_golden_test.go`:
  `TestEval_ToolRegistryMatchesGolden` pins `testdata/tool_registry.golden`
  (TSV: name, readOnly, destructive, authority) over the same handler;
  `-update` regenerates it. The JSON golden `tool_registry.golden.json` now
  carries the `_meta` too.
- `internal/adapters/inbound/a2a/authority_test.go`:
  `TestEveryAgentSkillDeclaresAuthority` (exactly one valid level per skill, a
  `write`-tagged skill must be L3, level pinned) and
  `TestSkillAuthoritySensorFailsOnBadSkills`.

Removing the declaration from one tool or skill turns these tests red (both
halves were mutation-checked).

## Consequences

- The next capability-graph refresh lists the four MCP tools and the two A2A
  skills as L1 with `confirmation: none` instead of `unclassified`/absent.
- A new tool or skill must declare its level in the same change and update the
  golden. A write can only appear through an ADR that amends the read-only
  charters of ADR-0008/ADR-0020, and it is then L3.
