# ADR-0026: A withheld dispatch demand is released once the dispatch leg is configured

Status: Accepted (2026-12-13)

## Context

A `TransferPicked` fact moves a transfer from `ALLOCATED` to `PICKED` and, in
the same transaction, releases the dispatch-leg `WorkDemandReleased`
(demand id `<transfer_id>:dispatch`, work kind `TRANSFER_DISPATCH`, the picked
quantity; ADR 0005). When the dispatch leg is not configured
(`TRANSFER_DISPATCH_PATH_ID` unset or `TRANSFER_DISPATCH_CPT_OFFSET` not
positive), `ApplyTransferPick` still commits the transition (the pick
happened) but writes no dispatch demand. It returns
`ErrWorkReleaseNotConfigured` after the commit, so the fact consumer logs and
moves on instead of blocking the partition.

Nothing released that demand later. After the operator configured the
dispatch leg and restarted the service, every transfer picked in the
meantime stayed in `PICKED` with no dispatch work in WES until the stuck
check flagged it, and the demand had to be re-issued by hand.

## Decision

1. The aggregate remembers the owed demand. `InterWarehouseTransfer` gains
   `dispatchWithheld`. `WithholdDispatch()` sets it in the same write as
   `MarkPicked` when the dispatch leg fails `ValidateDispatch()`. It only has
   meaning in `PICKED`: any transition out of `PICKED` clears it.
   Migration `0010_dispatch_withheld` adds the column
   `inter_warehouse_transfer.dispatch_withheld BOOLEAN NOT NULL DEFAULT FALSE`
   and a partial index on the owed set (`dispatch_withheld AND state = 'PICKED'`).
2. A bounded sweep releases it. `usecases.ReleaseWithheldDispatches` runs on
   the existing `PeriodicRunner` every `DISPATCH_RELEASE_SWEEP_INTERVAL`
   (default `1m`; `0` turns it off). One pass reads at most 100 withheld
   `PICKED` transfer ids, in id order. Each transfer is handled in ONE unit of
   work:
   - the transfer is reloaded;
   - `ReleaseWithheldDispatch(now)` clears the flag and appends a
     `PICKED -> PICKED` audit entry, `DispatchDemandReleased`;
   - the transfer is saved;
   - the same `WorkDemandReleased` a pick-time release writes goes to the
     outbox.

   The CPT is `now + TRANSFER_DISPATCH_CPT_OFFSET`, counted from the release
   time, as a pick-time release does.
3. Conflicts are counted, not failed. Another writer can change the transfer
   between the read and the write (for example a `TransferDispatched` fact).
   `UpdateState` then refuses with `ports.ErrConcurrentUpdate`, and the pass
   counts a conflict and moves on to the next transfer. A transfer that has
   left `PICKED` is skipped. Any other failure is returned after the rest of
   the batch has been tried. The runner logs it at ERROR and retries on the
   next tick.
4. The sweep starts only when this process has both the outbox
   (`KAFKA_BROKERS`) and a configured dispatch leg. The configuration is read
   once at boot, so an unconfigured process could never release anything.
   In that case the sweep logs one INFO line and stays off.
5. No new event and no contract change. The released demand has the same
   event type and key as a pick-time release. wes-work-planning keys its work
   unit on `demand_id`
   (`internal/application/usecases/apply_work_demand_released.go`): the work
   unit id IS the demand id, and a duplicate is `ErrDuplicateEntry`, a benign
   no-op. A re-publish therefore cannot create a second dispatch unit.
   `TransferStateAdvanced` is not published for the release, because the
   state did not change.

## Consequences

- A transfer picked while the dispatch leg was unconfigured gets its dispatch
  work within one sweep interval after a restart with the leg configured.
- The audit trail shows when the owed demand was released
  (`DispatchDemandReleased`). `updated_at` moves too, so the `PICKED` stuck
  threshold counts from the release, not from the pick.
- A pass is bounded at 100 transfers. A released transfer leaves the set, so a
  backlog drains over successive ticks and no transfer is starved.
- Rejected: re-publishing from the stuck check. That check is observe-only
  (ADR 0007) and must not change a transfer.
- Rejected: an operator endpoint. The operator would have to find every
  affected transfer first.
