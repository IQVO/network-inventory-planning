package usecases

import (
	"context"
	"errors"
	"fmt"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/network-inventory-planning/internal/domain/transfer"
)

// Actions of the application-layer model test (service_model_prop_test.go).

// svcDrawRequest draws an approval: a request the read models accept (WH1 -> WH2 SKU-1, up to
// the origin's 460 units of headroom), or one documented refusal.
func svcDrawRequest(t *rapid.T) (svcRequest, string) {
	req := svcRequest{
		qty:    rapid.SampledFrom([]int{1, 2, 50, 460}).Draw(t, "qty"),
		policy: rapid.SampledFrom([]string{"pv-1", "pv-2"}).Draw(t, "policy"),
		asOf:   approveNow.Add(-time.Duration(rapid.IntRange(5, 6).Draw(t, "asOfMin")) * time.Minute),
		reason: rapid.SampledFrom([]string{"rebalance", "short at WH2"}).Draw(t, "reason"),
	}
	fault := ""
	if rapid.IntRange(0, 3).Draw(t, "requestFault") == 0 {
		fault = rapid.SampledFrom([]string{"noKey", "noAsOf", "zeroQty", "overHeadroom", "sameSites"}).Draw(t, "fault")
	}
	return req, fault
}

func (m *svcModel) approve(t *rapid.T) {
	key := rapid.SampledFrom([]string{"k-1", "k-2", "k-3", "k-4", "k-5", "k-6"}).Draw(t, "key")
	req, fault := svcDrawRequest(t)
	m.approveWith(t, key, req, fault)
}

// retry re-sends the previous approval with the same key and body.
func (m *svcModel) retry(t *rapid.T) {
	if m.last.key == "" {
		return
	}
	m.approveWith(t, m.last.key, m.last.req, "")
}

func svcApprovalInput(key string, req svcRequest, fault string) ApproveTransferInput {
	in := ApproveTransferInput{
		IdempotencyKey: key, OriginSiteID: "WH1", DestinationSiteID: "WH2", SKU: "SKU-1", Quantity: req.qty,
		PolicyVersion: req.policy, OperatorReason: req.reason, ProposalAsOf: req.asOf,
	}
	switch fault {
	case "noKey":
		in.IdempotencyKey = ""
	case "noAsOf":
		in.ProposalAsOf = time.Time{}
	case "zeroQty":
		in.Quantity = 0
	case "overHeadroom":
		in.Quantity = 461 // capacity 500 minus the origin's own in-window demand of 40
	case "sameSites":
		in.DestinationSiteID = "WH1"
	}
	return in
}

// svcApprovalVerdict predicts the refusal in the use case's order: request shape, then the
// fail-closed read models, then the proposal, then the idempotency key.
func (m *svcModel) svcApprovalVerdict(key string, req svcRequest, fault string) (error, bool) {
	switch fault {
	case "noKey", "noAsOf", "zeroQty", "sameSites":
		return ErrInvalidApproval, false
	case "overHeadroom":
		return transfer.ErrFactsIncomplete, false
	}
	stored, known := m.keys[key]
	if !known {
		return nil, false
	}
	same := stored.req.qty == req.qty && stored.req.policy == req.policy && stored.req.asOf.Equal(req.asOf)
	if !same {
		return ErrIdempotencyConflict, false
	}
	return nil, true // replay: the operator reason is not part of the comparison
}

func (m *svcModel) approveWith(t *rapid.T, key string, req svcRequest, fault string) {
	m.tick(t)
	if fault == "" {
		m.last = svcApproval{key: key, req: req}
	}
	wantErr, replay := m.svcApprovalVerdict(key, req, fault)
	uc := ApproveTransfer{
		Transfers: m.store, Events: m.pub, Snapshot: fakeApproveSnapshot{facts: approveFacts()}, UoW: passThroughUoW{},
		MaxStaleness: 6 * time.Hour, Release: m.release(), Now: m.now(),
	}
	var res ApproveTransferResult
	exec := func() error {
		var err error
		res, err = uc.Execute(context.Background(), svcApprovalInput(key, req, fault))
		return err
	}
	switch {
	case wantErr != nil:
		m.do(t, "approve:refused", svcExpect{err: wantErr}, exec)
		if errors.Is(wantErr, ErrIdempotencyConflict) {
			m.cov.ran("conflict")
		}
	case replay:
		m.do(t, "approve:replay", svcExpect{}, exec)
		if !res.Replayed || res.TransferID != m.keys[key].id || res.AllocationCommand != (transfer.AllocationRequested{}) {
			t.Fatalf("replay of %s answered %+v, want transfer %s replayed", key, res, m.keys[key].id)
		}
		m.cov.ran("replayed")
	default:
		m.approveNew(t, key, req, exec, &res)
	}
}

func (m *svcModel) approveNew(t *rapid.T, key string, req svcRequest, exec func() error, res *ApproveTransferResult) {
	before := len(m.pub.wire)
	if err := exec(); err != nil {
		t.Fatalf("approve %s: unexpected %v", key, err)
	}
	id := res.TransferID
	for _, w := range m.transfers {
		if w.id == id || id == "" {
			t.Fatalf("approve %s minted a transfer id %q that is not fresh", key, id)
		}
	}
	got := m.pub.wire[before:]
	want := []svcWire{{svcTypeApproved, string(id)}, {svcTypeAllocation, string(id) + ":1"},
		svcAdvanced(id), svcAdvanced(id), svcAdvanced(id), svcAdvanced(id)}
	wantCmd := transfer.AllocationRequested{TransferID: id, TransferLineID: string(id) + ":1", OriginSiteID: "WH1", SKU: "SKU-1",
		Quantity: req.qty, OccurredAt: m.clock}
	if fmt.Sprint(got) != fmt.Sprint(want) || res.Replayed || res.AllocationCommand != wantCmd || res.Transfer.State() != transfer.StateAllocating {
		t.Fatalf("approve %s answered %+v, published %+v; want %+v and %+v", key, *res, got, want, wantCmd)
	}
	m.keys[key] = svcKeyed{id: id, req: req}
	m.transfers = append(m.transfers, &svcTransfer{id: id, qty: req.qty, state: transfer.StateAllocating})
	m.cov.ran("ok:approve")
	m.compareStore(t, "approve")
}

func (m *svcModel) allocate(t *rapid.T) {
	m.allocateOne(t, m.target(t), rapid.Bool().Draw(t, "goodReply"))
}

func (m *svcModel) allocateOne(t *rapid.T, w *svcTransfer, good bool) {
	m.tick(t)
	res := fmt.Sprintf("res-%s", w.id)
	reply := transfer.StockAllocation{
		TransferLineID: string(w.id) + ":1", OriginSiteID: "WH1", SKU: "SKU-1", ReservationID: res, Quantity: w.qty,
		Allocations: []transfer.Allocation{{StockUnitID: "su-1", BinID: "BIN-A", Quantity: w.qty}}, ExpiresAt: m.clock.Add(12 * time.Hour),
	}
	var refuse error
	if !good {
		reply.Allocations[0].Quantity++
		refuse = transfer.ErrReplyRefused
	}
	exp := m.predict(w, transfer.StateAllocating, refuse, []svcWire{svcAdvanced(w.id), {svcTypeDemand, string(w.id) + ":pick"}},
		func() { w.state, w.reserved = transfer.StateAllocated, res })
	uc := ApplyTransferAllocation{Transfers: m.store, Events: m.pub, UoW: passThroughUoW{}, Release: m.release(), Now: m.now()}
	m.do(t, "allocate", exp, func() error {
		return uc.Execute(context.Background(), ApplyAllocationInput{TransferID: w.id, Allocation: reply, OccurredAt: m.clock})
	})
}

func (m *svcModel) reject(t *rapid.T) { m.rejectOne(t, m.target(t)) }

func (m *svcModel) rejectOne(t *rapid.T, w *svcTransfer) {
	m.tick(t)
	exp := m.predict(w, transfer.StateAllocating, nil, []svcWire{svcAdvanced(w.id)}, func() { w.state = transfer.StateUnfulfillable })
	uc := ApplyTransferRejection{Transfers: m.store, Events: m.pub, UoW: passThroughUoW{}}
	m.do(t, "reject", exp, func() error {
		return uc.Execute(context.Background(), ApplyRejectionInput{
			TransferID: w.id, LineID: string(w.id) + ":1", Reason: transfer.RejectionInsufficientUsable, OccurredAt: m.clock,
		})
	})
}

func (m *svcModel) pick(t *rapid.T) { m.pickOne(t, m.target(t), rapid.Bool().Draw(t, "goodPick")) }

// pickOne: with the dispatch leg configured the pick releases the dispatch demand; without it
// the PICKED transition still commits, the demand is recorded as withheld and the call answers
// ErrWorkReleaseNotConfigured after the commit (ADR 0026).
func (m *svcModel) pickOne(t *rapid.T, w *svcTransfer, good bool) {
	m.tick(t)
	picked := rapid.IntRange(1, max(w.qty, 1)).Draw(t, "picked")
	var refuse error
	if !good {
		picked, refuse = w.qty+1, transfer.ErrFactRefused
	}
	wire := []svcWire{svcAdvanced(w.id)}
	if m.dispatch {
		wire = append(wire, svcWire{svcTypeDemand, string(w.id) + ":dispatch"})
	}
	exp := m.predict(w, transfer.StateAllocated, refuse, wire, func() {
		w.state, w.picked, w.withheld = transfer.StatePicked, picked, !m.dispatch
		if w.withheld {
			m.cov.ran("withheld")
		}
	})
	if exp.apply != nil && !m.dispatch {
		exp.err = ErrWorkReleaseNotConfigured
	}
	uc := ApplyTransferPick{Transfers: m.store, Events: m.pub, UoW: passThroughUoW{}, Release: m.release()}
	m.do(t, "pick", exp, func() error {
		return uc.Execute(context.Background(), ApplyPickInput{TransferID: w.id, Picked: transfer.Picked{PickedQuantity: picked}, OccurredAt: m.clock})
	})
}

func (m *svcModel) dispatched(t *rapid.T) { m.dispatchOne(t, m.target(t)) }

func (m *svcModel) dispatchOne(t *rapid.T, w *svcTransfer) {
	m.tick(t)
	exp := m.predict(w, transfer.StatePicked, nil, []svcWire{svcAdvanced(w.id)}, func() { w.state, w.withheld = transfer.StateInTransit, false })
	uc := ApplyTransferDispatched{Transfers: m.store, Events: m.pub, UoW: passThroughUoW{}}
	m.do(t, "dispatch", exp, func() error {
		return uc.Execute(context.Background(), FactInput{TransferID: w.id, OccurredAt: m.clock})
	})
}

func (m *svcModel) arrive(t *rapid.T) { m.arriveOne(t, m.target(t), rapid.Bool().Draw(t, "staged")) }

// arriveOne applies either arrival trigger: the reserved TransferArrived fact or
// inventory-storage's TransferReceiptStaged.
func (m *svcModel) arriveOne(t *rapid.T, w *svcTransfer, staged bool) {
	m.tick(t)
	exp := m.predict(w, transfer.StateInTransit, nil, []svcWire{svcAdvanced(w.id)}, func() { w.state = transfer.StateArrived })
	exec := func() error {
		uc := ApplyTransferArrival{Transfers: m.store, Events: m.pub, UoW: passThroughUoW{}}
		return uc.Execute(context.Background(), FactInput{TransferID: w.id, OccurredAt: m.clock})
	}
	if staged {
		exec = func() error {
			uc := ApplyTransferReceiptStaged{Transfers: m.store, Events: m.pub, UoW: passThroughUoW{}}
			return uc.Execute(context.Background(), ApplyReceiptStagedInput{TransferID: w.id, LineID: string(w.id) + ":1", OccurredAt: m.clock})
		}
	}
	m.do(t, "arrive", exp, exec)
}

func (m *svcModel) stow(t *rapid.T) { m.stowOne(t, m.target(t), rapid.Bool().Draw(t, "goodStow")) }

func (m *svcModel) stowOne(t *rapid.T, w *svcTransfer, good bool) {
	m.tick(t)
	fact := transfer.Stowed{
		TransferLineID: string(w.id) + ":1", DestinationSite: "WH2", SKU: "SKU-1", ReceivedQuantity: w.picked, StowedQuantity: max(w.picked, 1),
		Allocations: []transfer.StowAllocation{{StockUnitID: "dsu-1", BinID: "DBIN-1", Quantity: max(w.picked, 1)}},
	}
	var refuse error
	if !good {
		fact.DestinationSite, refuse = "WH1", transfer.ErrFactRefused
	}
	exp := m.predict(w, transfer.StateArrived, refuse, []svcWire{svcAdvanced(w.id)}, func() { w.state = transfer.StateReceived })
	uc := ApplyTransferStow{Transfers: m.store, Events: m.pub, UoW: passThroughUoW{}}
	m.do(t, "stow", exp, func() error {
		return uc.Execute(context.Background(), ApplyStowInput{TransferID: w.id, Stowed: fact, OccurredAt: m.clock})
	})
}

func (m *svcModel) cancel(t *rapid.T) {
	m.cancelOne(t, m.target(t), rapid.SampledFrom([]string{"operator asked", " "}).Draw(t, "cancelReason"))
}

// cancelOne predicts the cancel use case's state table (ADR 0022).
func (m *svcModel) cancelOne(t *rapid.T, w *svcTransfer, reason string) {
	m.tick(t)
	name, exp := "cancel:refused", svcExpect{err: ErrCancelRefused}
	switch {
	case reason == " ":
		exp = svcExpect{err: ErrCancelInvalid}
	case w.state == "absent":
		exp = svcExpect{err: transfer.ErrTransferNotFound}
	case w.state == transfer.StateCancelled || w.state == transfer.StateReleasing:
		name, exp = "cancel:replay", svcExpect{}
	case w.state == transfer.StateAllocating:
		name, exp = "cancel", svcExpect{wire: []svcWire{svcAdvanced(w.id)}, apply: func() { w.state = transfer.StateCancelled }}
	case w.state == transfer.StateAllocated:
		name, exp = "release", svcExpect{wire: []svcWire{{svcTypeRelease, string(w.id) + ":1"}, svcAdvanced(w.id)},
			apply: func() { w.state = transfer.StateReleasing }}
	}
	wasReleasing := w.state == transfer.StateReleasing
	uc := CancelTransfer{Transfers: m.store, Events: m.pub, UoW: passThroughUoW{}, Now: m.now()}
	var res CancelTransferResult
	m.do(t, name, exp, func() error {
		var err error
		res, err = uc.Execute(context.Background(), CancelTransferInput{TransferID: w.id, Reason: reason})
		return err
	})
	wantAsync := name == "release" || (name == "cancel:replay" && wasReleasing)
	if exp.err == nil && (res.Async != wantAsync || res.Replayed != (name == "cancel:replay") || res.Transfer == nil || res.Transfer.State() != w.state) {
		t.Fatalf("%s of %s answered %+v (async %v replayed %v)", name, w.id, res, res.Async, res.Replayed)
	}
}

func (m *svcModel) released(t *rapid.T) {
	m.releasedOne(t, m.target(t), rapid.Bool().Draw(t, "goodReleased"))
}

func (m *svcModel) releasedOne(t *rapid.T, w *svcTransfer, good bool) {
	m.tick(t)
	fact := transfer.StockAllocationReleased{
		TransferLineID: string(w.id) + ":1", ReservationID: w.reserved, OriginSiteID: "WH1", SKU: "SKU-1", Quantity: w.qty,
		Outcome: transfer.ReleaseOutcomeReleased, Reason: "operator asked",
	}
	var refuse error
	if !good {
		fact.ReservationID, refuse = "res-foreign", transfer.ErrFactRefused
	}
	exp := m.predict(w, transfer.StateReleasing, refuse, []svcWire{svcAdvanced(w.id)}, func() { w.state, w.reserved = transfer.StateCancelled, "" })
	uc := ApplyTransferAllocationReleased{Transfers: m.store, Events: m.pub, UoW: passThroughUoW{}}
	m.do(t, "released", exp, func() error {
		return uc.Execute(context.Background(), ApplyReleasedInput{TransferID: w.id, Released: fact, OccurredAt: m.clock})
	})
}

// configure turns the dispatch work leg on (a redeploy with TRANSFER_DISPATCH_* set).
func (m *svcModel) configure(*rapid.T) { m.dispatch = true }

// sweep runs one withheld-dispatch pass: with the dispatch leg configured, every withheld
// transfer publishes exactly its dispatch demand and stays PICKED; without it nothing happens.
func (m *svcModel) sweep(t *rapid.T) {
	m.tick(t)
	var want []svcWire
	released := 0
	if m.dispatch {
		for _, id := range m.withheldIDs() {
			want = append(want, svcWire{svcTypeDemand, string(id) + ":dispatch"})
			released++
		}
	}
	uc := ReleaseWithheldDispatches{Transfers: m.store, Withheld: m.store, Events: m.pub, UoW: passThroughUoW{}, Release: m.release(), Now: m.now()}
	before := len(m.pub.wire)
	res, err := uc.Execute(context.Background())
	got := append([]svcWire(nil), m.pub.wire[before:]...)
	sortWire(got)
	if err != nil || res != (DispatchSweepResult{Released: released}) || fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("sweep answered %+v, %v and published %+v; model released %d: %+v", res, err, got, released, want)
	}
	if released > 0 {
		for _, w := range m.transfers {
			w.withheld = w.withheld && !m.dispatch
		}
		m.cov.ran("swept")
	}
	m.compareStore(t, "sweep")
}

func sortWire(w []svcWire) {
	for i := 1; i < len(w); i++ {
		for j := i; j > 0 && w[j].Subject < w[j-1].Subject; j-- {
			w[j], w[j-1] = w[j-1], w[j]
		}
	}
}
