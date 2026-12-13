---
id: entity-relationship
title: Entity-relationship diagram
sidebar_label: Entity-relationship
description: The final OLTP and analytical schemas of network-inventory-planning after every migration.
---

# Entity-relationship diagram

The schemas after applying every migration in order. The service has **two**
Postgres databases:

- the **OLTP** database (`DATABASE_URL`), migrated by
  `cmd/network-inventory-planning` and `cmd/mcp` from
  `internal/adapters/outbound/postgres/migrations` `0001` to `0010`;
- the **analytical** database (`ANALYTICS_DATABASE_URL`), migrated and written
  only by `cmd/nip-projector` from `analytics/migrations/0001`
  ([ADR 0009](../adr/0009-analytics-read-side.md)).

Migrations run through golang-migrate. The OLTP step reads
`MIGRATIONS_DATABASE_URL` and falls back to `DATABASE_URL`, because a
transaction pooler cannot hold golang-migrate's session advisory lock
([ADR 0006](../adr/0006-migrations-over-a-direct-connection.md)).

## OLTP database

```mermaid
erDiagram
  inter_warehouse_transfer ||--o{ transfer_audit : "has, ON DELETE CASCADE"
  inter_warehouse_transfer {
    text transfer_id PK
    text idempotency_key "UNIQUE"
    text origin_site_id
    text destination_site_id "CHECK differs from origin"
    text sku
    integer quantity "CHECK above 0"
    text policy_version
    text operator_reason
    timestamptz proposal_as_of
    timestamptz expires_at
    text state "CHECK twelve states, 0009 adds RELEASING"
    text reservation_id "nullable, only ALLOCATED to RECEIVED, never CANCELLED"
    jsonb allocations
    timestamptz allocation_expires_at "nullable"
    text rejection_reason "nullable, closed vocabulary"
    integer picked_quantity "nullable, 0003"
    boolean dispatch_withheld "0010, ADR 0026"
    jsonb stow_allocations "0003"
    integer case_multiple "nullable, 0007, both-or-none with requested_qty_eaches"
    integer requested_qty_eaches "nullable, 0007"
    timestamptz created_at
    timestamptz updated_at
    bigint version "optimistic concurrency"
  }
  transfer_audit {
    text transfer_id PK,FK
    bigint seq PK
    text from_state
    text to_state
    text event
    text reason
    timestamptz occurred_at
  }
  outbox_events {
    bigserial id PK
    text topic
    text event_type
    bytea key
    bytea value "encoded CloudEvent"
    jsonb headers
    timestamptz created_at
    timestamptz published_at "nullable"
    integer attempts "relay excludes the row at OUTBOX_MAX_ATTEMPTS, ADR 0016"
    text last_error "nullable"
  }
  processed_events {
    text consumer PK
    text event_id PK
    timestamptz processed_at
  }
  idempotency_keys {
    text idempotency_key PK "global, not per route, 0008"
    text fingerprint "method + path + sha256 of the body"
    integer status "0 while the request is in flight"
    text content_type "stored answer"
    text location "stored answer"
    bytea body "stored answer"
    timestamptz created_at "indexed, retention at least 24 hours"
  }
  site_capability {
    text site_id PK
    boolean transfer_origin_enabled
    boolean transfer_destination_enabled
    bigint capability_revision
    timestamptz as_of
  }
  site_sku_demand {
    text source_order_id PK
    integer line_no PK
    text site_id
    text sku
    integer demanded_units
    timestamptz due_at
    text state "ACTIVE or REMOVED"
    text assignment_version
    timestamptz as_of
  }
  published_capacity_plan {
    text plan_id PK
    text site_id
    text location
    text path_id
    timestamptz window_start
    timestamptz window_end "CHECK after start"
    double_precision assigned_demand
    double_precision capacity_over_window
    double_precision shortage
    timestamptz published_at
  }
  rebalance_runs {
    bigserial id PK
    timestamptz started_at
    timestamptz snapshot_as_of "nullable"
    integer proposal_count
    integer rejected_count
    text outcome "COMPLETED or FAILED"
    text fail_closed_reason "nullable"
    timestamptz created_at
  }
  rebalance_policies {
    text site_id PK
    text sku PK
    text policy_version
    integer safety_stock "CHECK >= 0"
    integer target_stock "CHECK >= safety_stock"
    integer unit_priority "CHECK >= 0"
    bigint revision "optimistic-concurrency token"
    timestamptz updated_at
  }
  transfer_lanes {
    text origin_site_id PK
    text destination_site_id PK "CHECK <> origin"
    bigint lead_time_ns "CHECK >= 0"
    integer unit_handling_cost "CHECK >= 0"
    boolean enabled
    bigint revision "optimistic-concurrency token"
    timestamptz updated_at
  }
  pack_levels {
    text sku PK "no FK"
    text level PK "EACH INNER CASE PALLET"
    text gtin
    bigint units_per_pack "CHECK >= 1"
    timestamptz effective_from
    timestamptz effective_to "null while current"
    bigint version "product-master aggregate version, LWW"
    timestamptz updated_at
  }
```

Source: `internal/adapters/outbound/postgres/migrations/0001_planning_read_models.up.sql`, `0002_transfer_saga_and_outbox.up.sql`, `0003_work_demand_release.up.sql`, `0004_rebalance_runs.up.sql`, `0005_rebalance_catalogue.up.sql`, `0006_pack_levels.up.sql` (the local copy of product-master pack levels, its ADR 0017), `0007_transfer_case_rounding.up.sql` (two columns on `inter_warehouse_transfer`), `0008_idempotency_keys.up.sql`, `0009_transfer_release_state.up.sql` (widens two CHECKs on `inter_warehouse_transfer`) and `0010_dispatch_withheld.up.sql` (the `dispatch_withheld` column and its partial index, ADR 0026)

Only `transfer_audit` has a foreign key. The read models mirror sibling facts
and do not reference one another, `processed_events` is a guard keyed by
consumer and event id, and `outbox_events` is a queue.

What the columns do not show:

- Migration 0003 widened the state CHECK to eleven states and migration 0009 to twelve
  by adding `RELEASING` (ADR 0022); 0009 also admits `RELEASING` in the `reservation_id`
  CHECK, because a releasing transfer still carries the reservation it is releasing.
  CANCELLED stays outside that CHECK: the release settle clears the reservation id
  (ADR 0023), so a cancelled transfer persists with `reservation_id` NULL.
  0003 re-created the
  constraints under stable names (`inter_warehouse_transfer_state_check`,
  `_quantity_check`, `_origin_dest_check`, `_reservation_id_check`) and added
  `transfer_picked_quantity_check`: a picked quantity exists only from
  `PICKED` on and never exceeds `quantity`.
- Indexes: `idx_transfer_state`, `idx_transfer_origin (origin_site_id, sku)`,
  `idx_outbox_events_unpublished (id) WHERE published_at IS NULL`,
  `idx_site_sku_demand_site_due (site_id, due_at)`,
  `idx_published_capacity_plan_site_window (site_id, window_start)`,
  `rebalance_runs_started_at_idx (started_at DESC)`,
  `idempotency_keys_created_at_idx (created_at)`.
- Migration 0007 added `case_multiple` and `requested_qty_eaches`, both NULL for
  every earlier transfer and for a SKU without an active CASE level. Two CHECKs keep
  them consistent: both set or both null, and when set `case_multiple >= 2`,
  `requested_qty_eaches >= 1` and `quantity` a multiple of `case_multiple`.
- `idempotency_keys` (migration 0008, fleet REST guideline section 2) holds one row per
  `Idempotency-Key` of a `POST`. The key alone is the primary key, so it is global and
  not scoped to a route; `fingerprint` is the method, the escaped path and the SHA-256
  of the body. The store inserts the row with `ON CONFLICT DO NOTHING` (status 0) in the
  same transaction as the aggregate change and its outbox rows, then fills `status`,
  `content_type`, `location` and `body` with the answer. The same key and fingerprint
  replays that answer with `Idempotency-Replayed: true`; the same key with another
  fingerprint is 409 `idempotency-key-reused`. Answers 2xx and 4xx are stored; a 5xx or
  a panic rolls the transaction back, so no key is left behind. Retention is at least
  24 hours; no code in the repository deletes rows (ADR 0021 lists the sweep by
  `created_at` as future work), so the table grows until a sweep exists.
- `outbox_events.topic` is per row, so one approval writes rows for both the
  integration and the analytics topic.
- `site_sku_demand.as_of` is the applied event's CloudEvents `time` and is
  also the row's ordering watermark: the upsert only writes when the incoming
  event is not older (ADR 0014). `site_capability` orders on
  `capability_revision`, `published_capacity_plan` on `published_at`.

## Analytical database

```mermaid
erDiagram
  analytics_processed_events {
    text event_id PK
    text event_type
    timestamptz occurred_at
    timestamptz applied_at
  }
  transfer_state_advances {
    text event_id PK
    text transfer_id
    text from_state "empty for the creation entry"
    text to_state
    bigint age_seconds "since creation"
    timestamptz occurred_at
  }
  transfer_stuck_detections {
    text event_id PK
    text transfer_id
    text state
    bigint age_seconds "since the last transition"
    bigint threshold_seconds
    timestamptz occurred_at
  }
  rebalance_run_facts {
    text event_id PK
    text run_id
    integer proposal_count
    integer rejected_count
    integer stale_facts
    timestamptz occurred_at
  }
```

Source: `analytics/migrations/0001_saga_facts.up.sql`

Append-only: one row per CloudEvents `id`, written in the same transaction as
its `analytics_processed_events` mark. It is a derived copy that can be
rebuilt from the topic, so it has no foreign keys and no link to the OLTP
tables. `nip-reports` reads it through a read-only pool.

## Table is not aggregate

Only `inter_warehouse_transfer` with its `transfer_audit` rows maps to an
aggregate (see [Aggregate design canvas](./aggregate-design-canvas.md)). The
three planning tables are local copies of sibling facts, `rebalance_runs` is a
record of scheduled passes, `outbox_events`, `processed_events` and `idempotency_keys` are
infrastructure, and the analytical tables are projections.
