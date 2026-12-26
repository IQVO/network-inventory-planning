---
id: use-cases
title: Use cases
sidebar_label: Use cases
description: Every application use case of network-inventory-planning - trigger, inputs, invariants checked and events raised.
---

# Use cases

Every use case lives in `internal/application/usecases`. Each takes its clock
as a function (`Now`) and its stores and publishers as ports; the composition
roots in `cmd/` wire them. "Outbox" means the event is written as an
`outbox_events` row in the same transaction as the state change and reaches
Kafka through the relay.

## Planning (advisory)

| Use case | Trigger | Inputs | Invariants checked | Events raised |
| --- | --- | --- | --- | --- |
| `GenerateTransferProposals` | `POST /v1/transfer-proposal-runs` | `asOf`, `positions[]`, `policies[]`, `lanes[]` (request body) | `asOf` required; every position's `AsOf` equals `asOf` (no mixed snapshot); the planner then only uses enabled directed lanes, keeps the origin's safety stock (`usable − safetyStock`), never exceeds the destination deficit (`target − (usable + confirmedInbound)`), requires origin and destination positions with the same `AsOf`, and keeps a proposal only if its score (`quantity × unitPriority − quantity × unitHandlingCost − leadTimeDays`) is positive. Output is sorted by score, then SKU, origin, destination. | none |
| `SimulateTransferOptions` | `GET /v1/transfer-simulations`; MCP `simulate_transfer_options` | none (loads the three read models) | `planning.BuildSnapshot`: no empty table, a site participates only with capability + demand + capacity plan, all within `PLANNING_MAX_STALENESS` (a stale or missing fact excludes that site; the snapshot is refused only when no site survives, ADR-0018), a site disabled for one direction still participates and is gated per direction where used, demand counts only when `due_at` is in the plan window `[start, end)` | none |

## The transfer saga

| Use case | Trigger | Inputs | Invariants checked | Events raised |
| --- | --- | --- | --- | --- |
| `ApproveTransfer` | `POST /v1/transfer-approvals` | `Idempotency-Key` header; `originSiteId`, `destinationSiteId`, `sku`, `quantity`, `policyVersion`, `operatorReason`, `proposalAsOf` | pick-leg release configured (else 503); key and `proposalAsOf` present; the **current** snapshot builds; `transfer.ValidateApproval` (both sites participate, origin origin-enabled, destination destination-enabled, destination has in-window demand for the SKU, origin capacity ≥ its in-window demand + quantity); `ProposeTransfer` field checks (ids, sites differ, quantity > 0, policy version); expiry = approval + 24h; idempotency key unique (same body → replay, different body → 409) | outbox: `TransferPlanApproved`, `TransferAllocationRequested`, and four `TransferStateAdvanced` (`→DRAFT`, `→PROPOSED`, `→APPROVED`, `→ALLOCATING`) |
| `ApplyTransferAllocation` | `TransferStockAllocated` on `warehouse.inventory.events` | transfer id, line id, origin, SKU, reservation id, allocations, reservation expiry, CE time | state is `ALLOCATING`; reply is for line `<id>:1`, same origin and SKU, has a reservation id, at least one allocation with stock unit, bin and positive quantity, allocations total the requested quantity, has an expiry | outbox: `TransferStateAdvanced` (`ALLOCATING→ALLOCATED`), pick `WorkDemandReleased` (`<id>:pick`, `TRANSFER_PICK`, origin site, CPT = reply time + pick offset, allocated quantity) |
| `ApplyTransferRejection` | `TransferStockAllocationRejected` | transfer id, line id, reason | state is `ALLOCATING`; reason in the closed set; line id matches | outbox: `TransferStateAdvanced` (`ALLOCATING→UNFULFILLABLE`) |
| `ApplyTransferPick` | `TransferPicked` on `warehouse.fulfillment.events` | `transfer_ref`, picked `quantity` | state is `ALLOCATED`; `0 < picked ≤ quantity` (a short pick is recorded) | outbox: `TransferStateAdvanced` (`ALLOCATED→PICKED`), dispatch `WorkDemandReleased` (`<id>:dispatch`, `TRANSFER_DISPATCH`, picked quantity) unless the dispatch leg is not configured, in which case the transfer is marked dispatch-withheld (ADR 0026) |
| `ApplyTransferDispatched` | `TransferDispatched` | `transfer_ref` | state is `PICKED` | outbox: `TransferStateAdvanced` (`PICKED→IN_TRANSIT`) |
| `ApplyTransferArrival` | `TransferArrived` | `transfer_ref` | state is `IN_TRANSIT` | outbox: `TransferStateAdvanced` (`IN_TRANSIT→ARRIVED`) |
| `ApplyTransferReceiptStaged` | `TransferReceiptStaged` on `warehouse.inventory.events` | transfer id, line id | state is `IN_TRANSIT` | outbox: `TransferStateAdvanced` (`IN_TRANSIT→ARRIVED`) |
| `ApplyTransferStow` | `TransferStockStowed` | transfer id, line id, destination, SKU, quantities, stow allocations | state is `ARRIVED`; same line, destination and SKU; stowed quantity > 0; at least one stow allocation | outbox: `TransferStateAdvanced` (`ARRIVED→RECEIVED`) |
| `CancelTransfer` | `POST /v1/transfers/{id}/cancellation` (ADR 0022) | `reason` (required, else 422 `invalid-cancel`) | unknown id → 404; `PICKED` onwards and `UNFULFILLABLE` → 409 `cancel-refused` (the stock is physically in motion or the saga already closed); `DRAFT`/`PROPOSED`/`APPROVED`/`ALLOCATING` cancel synchronously; `ALLOCATED` moves to `RELEASING`; `RELEASING`/`CANCELLED` are idempotent replays answered with the current state | outbox, same transaction as the transition: `TransferStateAdvanced` (`→CANCELLED`, or `ALLOCATED→RELEASING`) and, for an `ALLOCATED` cancel, `TransferAllocationReleaseRequested`; the `TransferStockAllocationReleased` fact from inventory-storage then settles the saga to `CANCELLED` (ADR 0023: once settled the transfer holds no reservation) |
| `ApplyTransferAllocationReleased` | `TransferStockAllocationReleased` on `warehouse.inventory.events` (ADR 0022) | transfer id, line id, reservation id, origin, SKU, quantity, outcome | state is `RELEASING`; the fact matches this transfer's line, reservation, origin, SKU and quantity; outcome `RELEASED` or `ALREADY_RESOLVED` (a mismatch is refused and dead-lettered) | outbox: `TransferStateAdvanced` (`RELEASING→CANCELLED`) |

## Read side

| Use case | Trigger | Inputs | Invariants checked | Events raised |
| --- | --- | --- | --- | --- |
| `GetTransfer` | `GET /v1/transfers/{id}`; MCP `get_transfer` | id | id not blank; unknown id → `transfer-not-found` | none |
| `ListTransfers` | `GET /v1/transfers`; MCP `list_transfers` | `state`, `originSiteId`, `destinationSiteId`, `limit`, `cursor` (REST) or `state`, `site`, `limit`, `offset` (MCP) | state in the 12-state vocabulary of `transfer.AllStates()` (case-insensitive; `RELEASING` included, matching `apis/openapi.yaml`; an unknown state is 400 `invalid-query`); REST: keyset paging, `limit` 1–500 (default 100), opaque `cursor` from `nextCursor`, an undeclared query parameter is 400; MCP: `0 ≤ limit ≤ 200` (0 → 50), `offset ≥ 0` | none |
| `FindStuckTransfers` | MCP `find_stuck_transfers` | `older_than_minutes`, `state`, `limit` | threshold positive and at most ten years (`MaxOlderThanMinutes`); state must be non-terminal; ordered stalest first | none |
| `ListRebalanceRuns` | `GET /v1/rebalance-runs` | `limit`, `cursor` | REST: `limit` 1–500, default 100 (out-of-range is 400 `invalid-limit`), keyset `cursor` (undecodable is 400 `invalid-cursor`) | none |
| `ListRebalancePolicies` / `ListTransferLanes` | `GET /v1/rebalance-policies`, `GET /v1/transfer-lanes` | none | ordered by key | none |

## Catalogue management (ADR 0015)

| Use case | Trigger | Inputs | Invariants checked | Events raised |
| --- | --- | --- | --- | --- |
| `PutRebalancePolicy` | `PUT /v1/rebalance-policies` | `Policy` body, optional `If-Match` revision | `Policy.Validate` (key present, no negative value, `TargetStock ≥ SafetyStock`); `If-Match` equals the stored revision; the key never changes; an identical PUT writes nothing; the write is guarded by the revision read | none (the catalogue is NIP-internal) |
| `PutTransferLane` | `PUT /v1/transfer-lanes` | `Lane` body, optional `If-Match` revision | `Lane.Validate` (both sites, origin ≠ destination, no negative lead time or cost); same revision rules | none |

## Computed policy proposals (ADR 0028)

| Use case | Trigger | Inputs | Invariants checked | Events raised |
| --- | --- | --- | --- | --- |
| `ComputePolicyProposals` | `POST /v1/policy-proposal-runs` (off unless `NIP_POLICY_PROPOSALS_ENABLED`) | `siteId?`, `serviceTarget`, `reviewPeriodDays?`, `unitPriority`; ACTIVE demand by due day, enabled inbound lanes, current policies | supported service target; history ≥ 28 days, demand on ≥ 7, an enabled inbound lane (else a skip with its reason) | none; no policy changes |
| `GetPolicyProposalRun` | `GET /v1/policy-proposal-runs/{id}` | id, `limit`, `cursor` | run exists | none |
| `ApprovePolicyProposal` | `POST /v1/policy-proposals/{id}/approvals` | proposal id | not already approved; not older than 7 days; the policy revision is still the one the run saw | none (the catalogue is NIP-internal) |

## Scheduled (observe-only, ADR 0007)

| Use case | Trigger | Inputs | Invariants checked | Events raised |
| --- | --- | --- | --- | --- |
| `ReleaseWithheldDispatches` | `PeriodicRunner` every `DISPATCH_RELEASE_SWEEP_INTERVAL` (default 1m) | up to 100 `PICKED` transfers with `dispatch_withheld` | dispatch leg configured; per transfer: still `PICKED` and withheld (else skipped); a concurrent update is a counted conflict | per transfer, one transaction: flag cleared, audit `DispatchDemandReleased` (`PICKED→PICKED`), outbox: dispatch `WorkDemandReleased` (`<id>:dispatch`); no `TransferStateAdvanced` |
| `CheckStuckTransfers` | `PeriodicRunner` every `NIP_HEALTH_CHECK_INTERVAL` (default 5m) | up to 500 non-terminal transfers (id, state, `updated_at`) | age in state > the state's threshold (`NIP_STUCK_THRESHOLDS`); never mutates a transfer | outbox: one `TransferStuckDetected` per stuck transfer, every tick |
| `RunScheduledRebalance` | `PeriodicRunner` every `NIP_REBALANCE_SCHEDULE` (off by default) | the three read models, the policy and lane catalogues | same fail-closed snapshot as the simulation; plans with `Planner.PlanFromSnapshot` (a lane only when enabled and both ends are capable; need ≤ target; donor keeps safety stock; ADR 0015); a refusal or an unreadable catalogue is recorded as a `FAILED` run, not an error; never approves or allocates | `rebalance_runs` row; outbox: `RebalanceRunCompleted` (`run_id = rebal-<id>-<startedAt>`) after a completed run |

`PeriodicRunner` (`periodic.go`) is the ticker loop both run in: it logs a
failed tick and keeps going.

## Read-model ingestion (adapter level)

The three planning facts are not use cases: the inbound consumers in
`internal/adapters/inbound/kafka/consumers.go` validate each payload through
the `planning` domain constructors and upsert through the repository ports,
inside the same unit of work as the `processed_events` claim:

| Consumer | Fact | Rule |
| --- | --- | --- |
| site capability | `SiteCapability` | a strictly greater `capability_revision` supersedes |
| site SKU demand | `SiteSkuDemand` | the newest CloudEvents `time` wins per `(source_order_id, line_no)`; an equal time applies, an older event is a no-op (ADR 0014); `REMOVED` contributes no units |
| capacity plan | `PublishedCapacityPlan` | a newer `published_at` supersedes; a plan without `site_id` is excluded |

## Analytics projection (`nip-projector`)

`AnalyticsConsumer` folds the three `saga.*` events into the analytical
tables through `report.Projection` (`internal/adapters/outbound/analyticsstore`):
one row per event, idempotent on the CloudEvents id recorded in
`analytics_processed_events` in the same transaction. The reports binary reads
them through `report.Reader` and the pure rules in `internal/analytics/report`
(half-open ranges, 30-day default, 366-day cap, percentiles, rejection rate,
freshness).
