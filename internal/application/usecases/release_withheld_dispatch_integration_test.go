//go:build integration

package usecases_test

import (
	"context"
	"errors"
	"testing"
	"time"

	outboundkafka "github.com/claudioed/network-inventory-planning/internal/adapters/outbound/kafka"
	"github.com/claudioed/network-inventory-planning/internal/adapters/outbound/postgres"
	"github.com/claudioed/network-inventory-planning/internal/application/usecases"
	"github.com/claudioed/network-inventory-planning/internal/domain/transfer"
)

const workDemandType = "com.warehouse.wes.network-inventory-planning.workdemand.WorkDemandReleased"

// dispatchDemandRows counts the dispatch-leg WorkDemandReleased outbox rows
// of one transfer (demand id <transfer_id>:dispatch).
func dispatchDemandRows(t *testing.T, f *usecasesFixture, id transfer.TransferID) int {
	t.Helper()
	var n int
	if err := f.pool.QueryRow(context.Background(),
		`SELECT count(*) FROM outbox_events WHERE event_type = $1 AND convert_from(value, 'UTF8')::jsonb -> 'data' ->> 'demand_id' = $2`,
		workDemandType, string(id)+":dispatch").Scan(&n); err != nil {
		t.Fatalf("count dispatch demand rows: %v", err)
	}
	return n
}

// TestUsecases_WithheldDispatchIsReleasedOnceConfigured runs the real
// Postgres repository, unit of work and outbox writer: a pick with the
// dispatch leg unconfigured persists dispatch_withheld and writes no
// dispatch demand; the sweep with the leg configured writes exactly one,
// clears the column, and a second pass writes nothing.
func TestUsecases_WithheldDispatchIsReleasedOnceConfigured(t *testing.T) {
	f := newUsecasesFixture(t)
	ctx := context.Background()
	uow := postgres.NewUnitOfWork(f.pool)
	outbox := postgres.NewOutboxWriter(f.pool, outboundkafka.NewTransferEncoder(), outboundkafka.NewAnalyticsEncoder())
	f.approve.Events = outbox

	result, err := f.approve.Execute(ctx, usecasesApprovalInput("usecases-withheld-dispatch"))
	if err != nil {
		t.Fatalf("approve: %v", err)
	}
	id := result.TransferID
	at := usecasesNow.Add(time.Minute)
	if err := (usecases.ApplyTransferAllocation{Transfers: f.transfers, Events: outbox, UoW: uow, Release: usecasesReleaseConfig(), Now: func() time.Time { return at }}).
		Execute(ctx, usecases.ApplyAllocationInput{TransferID: id, OccurredAt: at, Allocation: transfer.StockAllocation{
			TransferLineID: id.LineID(), OriginSiteID: "WH1", SKU: "SKU-1", ReservationID: "res-withheld", Quantity: 5,
			Allocations: []transfer.Allocation{{StockUnitID: "su-1", BinID: "bin-1", Quantity: 5}}, ExpiresAt: at.Add(24 * time.Hour),
		}}); err != nil {
		t.Fatalf("allocate: %v", err)
	}

	unconfigured := usecasesReleaseConfig()
	unconfigured.DispatchPathID = ""
	err = usecases.ApplyTransferPick{Transfers: f.transfers, Events: outbox, UoW: uow, Release: unconfigured}.
		Execute(ctx, usecases.ApplyPickInput{TransferID: id, Picked: transfer.Picked{PickedQuantity: 5}, OccurredAt: at.Add(time.Minute)})
	if !errors.Is(err, usecases.ErrWorkReleaseNotConfigured) {
		t.Fatalf("pick: err = %v, want ErrWorkReleaseNotConfigured", err)
	}
	if got := dispatchDemandRows(t, f, id); got != 0 {
		t.Fatalf("dispatch demand rows after an unconfigured pick = %d, want 0", got)
	}
	ids, err := f.transfers.ListDispatchWithheld(ctx, 10)
	if err != nil || len(ids) != 1 || ids[0] != id {
		t.Fatalf("withheld = %v (err %v), want [%s]", ids, err, id)
	}

	sweep := usecases.ReleaseWithheldDispatches{
		Transfers: f.transfers, Withheld: f.transfers, Events: outbox, UoW: uow,
		Release: usecasesReleaseConfig(), Now: func() time.Time { return at.Add(time.Hour) },
	}
	res, err := sweep.Execute(ctx)
	if err != nil || res.Released != 1 {
		t.Fatalf("sweep: res=%+v err=%v, want 1 released", res, err)
	}
	assertReleasedOnce(t, f, id)

	res, err = sweep.Execute(ctx)
	if err != nil || res.Released != 0 || dispatchDemandRows(t, f, id) != 1 {
		t.Fatalf("second sweep: res=%+v err=%v", res, err)
	}

	// The audit/version invariant still holds: the next fact applies.
	if err := (usecases.ApplyTransferDispatched{Transfers: f.transfers, Events: outbox, UoW: uow}).
		Execute(ctx, usecases.FactInput{TransferID: id, OccurredAt: at.Add(2 * time.Hour)}); err != nil {
		t.Fatalf("dispatched after the release: %v", err)
	}
}

// assertReleasedOnce checks the state right after the releasing pass: one
// dispatch row, the column cleared, the release audited.
func assertReleasedOnce(t *testing.T, f *usecasesFixture, id transfer.TransferID) {
	t.Helper()
	ctx := context.Background()
	if got := dispatchDemandRows(t, f, id); got != 1 {
		t.Fatalf("dispatch demand rows after the sweep = %d, want 1", got)
	}
	var withheld bool
	if err := f.pool.QueryRow(ctx, `SELECT dispatch_withheld FROM inter_warehouse_transfer WHERE transfer_id = $1`, string(id)).Scan(&withheld); err != nil || withheld {
		t.Fatalf("dispatch_withheld = %v (err %v), want false", withheld, err)
	}
	loaded, err := f.transfers.Load(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if last := loaded.Audit()[len(loaded.Audit())-1]; last.Event != transfer.EventDispatchDemandReleased {
		t.Fatalf("last audit = %+v, want the release entry", last)
	}
}
