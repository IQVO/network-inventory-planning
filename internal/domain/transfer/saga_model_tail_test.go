package transfer

import (
	"fmt"
	"time"

	"pgregory.net/rapid"
)

// The fact-driven tail and the release path of the saga model test.

func (m *smModel) markReleased(t *rapid.T) {
	now := m.now(t)
	outcome := rapid.SampledFrom([]ReleaseOutcome{ReleaseOutcomeReleased, ReleaseOutcomeAlreadyResolved}).Draw(t, "outcome")
	r := StockAllocationReleased{
		TransferLineID: m.line(), ReservationID: m.want.ReservationID, OriginSiteID: m.want.Origin, SKU: m.want.SKU,
		Quantity: m.want.Quantity, Outcome: outcome, Reason: rapid.SampledFrom([]string{"ok", "  ok \t"}).Draw(t, "releasedReason"),
	}
	refuse := ErrFactRefused
	switch m.fault(t, "releasedFault", "line", "res", "origin", "sku", "qtyUp", "qtyDown", "outcome", "blankOutcome") {
	case "":
		refuse = nil
	case "line":
		r.TransferLineID = "trf-other:1"
	case "res":
		r.ReservationID += "x"
	case "origin":
		r.OriginSiteID = m.want.Destination
	case "sku":
		r.SKU = "SKU-2"
	case "qtyUp":
		r.Quantity++
	case "qtyDown":
		r.Quantity--
	case "outcome":
		r.Outcome = "MAYBE"
	case "blankOutcome":
		r.Outcome = ""
	}
	v := m.verdict("mark released", []TransferState{StateReleasing}, refuse)
	err := m.trf.MarkReleased(r, now)
	m.run(t, "markReleased", v, err, func() {
		m.want.ReservationID, m.want.Allocations, m.want.AllocationExpiresAt = "", nil, time.Time{}
		m.accept(StateCancelled, "TransferStockAllocationReleased", fmt.Sprintf("%s (ok)", outcome), now)
	})
}

func (m *smModel) markDispatched(t *rapid.T) {
	now := m.now(t)
	v := m.verdict("mark dispatched", []TransferState{StatePicked}, nil)
	err := m.trf.MarkDispatched(now)
	m.run(t, "markDispatched", v, err, func() { m.accept(StateInTransit, "TransferDispatched", "transfer left the origin site", now) })
}

func (m *smModel) markArrived(t *rapid.T) {
	now := m.now(t)
	event := rapid.SampledFrom([]string{"TransferArrived", "TransferReceiptStaged"}).Draw(t, "arrivalEvent")
	v := m.verdict("mark arrived", []TransferState{StateInTransit}, nil)
	err := m.trf.MarkArrived(event, now)
	m.run(t, "markArrived", v, err, func() { m.accept(StateArrived, event, "transfer reached the destination site", now) })
}

func (m *smModel) stowFact(t *rapid.T) (Stowed, error) {
	stowed := rapid.IntRange(1, m.want.Dispatch).Draw(t, "stowedQty")
	s := Stowed{
		TransferLineID: m.line(), DestinationSite: m.want.Destination, SKU: m.want.SKU,
		ReceivedQuantity: m.want.Dispatch, StowedQuantity: stowed,
	}
	for i, q := range smSplit(t, stowed) {
		s.Allocations = append(s.Allocations, StowAllocation{StockUnitID: fmt.Sprintf("dsu-%d", i), BinID: fmt.Sprintf("dbin-%d", i), Quantity: q})
	}
	switch m.fault(t, "stowFault", "line", "dest", "sku", "zero", "negative", "noAllocs") {
	case "":
		return s, nil
	case "line":
		s.TransferLineID = string(m.want.ID) + ":2"
	case "dest":
		s.DestinationSite = m.want.Origin
	case "sku":
		s.SKU = "SKU-1 "
	case "zero":
		s.StowedQuantity = 0
	case "negative":
		s.StowedQuantity = -1
	case "noAllocs":
		s.Allocations = nil
	}
	return s, ErrFactRefused
}

func (m *smModel) markStowed(t *rapid.T) {
	now := m.now(t)
	s, refuse := m.stowFact(t)
	v := m.verdict("mark stowed", []TransferState{StateArrived}, refuse)
	err := m.trf.MarkStowed(s, now)
	stow := append([]StowAllocation(nil), s.Allocations...)
	if len(s.Allocations) > 0 {
		s.Allocations[0].Quantity += 1000 // the aggregate must have copied the slice
	}
	m.run(t, "markStowed", v, err, func() {
		m.want.Stow = stow
		m.accept(StateReceived, "TransferStockStowed", fmt.Sprintf("stowed %d at %s", s.StowedQuantity, s.DestinationSite), now)
	})
}

// withholdDispatch writes no audit entry and keeps the state: only the flag changes.
func (m *smModel) withholdDispatch(t *rapid.T) {
	v := m.verdict("withhold dispatch", []TransferState{StatePicked}, nil)
	err := m.trf.WithholdDispatch()
	m.run(t, "withholdDispatch", v, err, func() {
		m.want.Withheld = true
		m.cov.ran("withheld")
	})
}

func (m *smModel) releaseWithheld(t *rapid.T) {
	now := m.now(t)
	var refuse error
	if !m.want.Withheld {
		refuse = ErrDispatchNotWithheld
	}
	v := m.verdict("release withheld dispatch", []TransferState{StatePicked}, refuse)
	err := m.trf.ReleaseWithheldDispatch(now)
	m.run(t, "releaseWithheld", v, err, func() {
		m.accept(StatePicked, EventDispatchDemandReleased, "dispatch demand released after the dispatch leg was configured", now)
		m.want.Withheld = false
	})
}
