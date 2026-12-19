package transfer

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"pgregory.net/rapid"
)

// Actions of the saga model test (see saga_model_prop_test.go). Each one draws its
// arguments from the MODEL (never from the aggregate's getters), predicts the verdict, runs
// the command and hands the error to run, which compares everything.

// smProposalFaults are the proposal refusals ProposeTransfer documents; "expired" is
// ErrProposalExpired, every other one ErrInvalidProposal.
var smProposalFaults = []string{
	"id", "key", "origin", "destination", "sameSites", "sku", "zeroQty", "negativeQty", "rounding",
	"policy", "asOf", "clock", "expiry", "expired",
}

func smBreakProposal(in *ProposalInput, fault string) {
	switch fault {
	case "id":
		in.ID = " "
	case "key":
		in.IdempotencyKey = "\t"
	case "origin":
		in.OriginSiteID = ""
	case "destination":
		in.DestinationSiteID = " "
	case "sameSites":
		in.DestinationSiteID = in.OriginSiteID
	case "sku":
		in.SKU = ""
	case "zeroQty":
		in.Quantity, in.CaseRounding = 0, nil
	case "negativeQty":
		in.Quantity, in.CaseRounding = -1, nil
	case "rounding":
		in.CaseRounding = &CaseRounding{CaseMultiple: 2, Cases: 1, RequestedEaches: 2, RoundedEaches: 2, RemainderEaches: 0}
		in.Quantity = 3
	case "policy":
		in.PolicyVersion = " "
	case "asOf":
		in.ProposalAsOf = time.Time{}
	case "clock":
		in.Now = time.Time{}
	case "expiry":
		in.ExpiresAt = time.Time{}
	case "expired":
		in.ExpiresAt = in.Now
	}
}

// smProposal draws a valid proposal: plain eaches, or (half the time) a whole-case quantity
// with a consistent rounding report whose requested total differs by a signed remainder.
func (m *smModel) smProposal(t *rapid.T) (ProposalInput, int) {
	now := m.now(t)
	in := ProposalInput{
		ID: TransferID(fmt.Sprintf("trf-%d", m.n)), IdempotencyKey: fmt.Sprintf("key-%d", m.n),
		OriginSiteID: "WH1", DestinationSiteID: rapid.SampledFrom([]string{"WH2", "WH3"}).Draw(t, "dest"), SKU: "SKU-1",
		Quantity:      rapid.OneOf(rapid.Just(1), rapid.IntRange(1, 1000)).Draw(t, "qty"),
		PolicyVersion: "pv-1", OperatorReason: rapid.SampledFrom([]string{"rebalance", "", " spaced "}).Draw(t, "operatorReason"),
		ProposalAsOf: now.Add(-time.Duration(rapid.IntRange(0, 120).Draw(t, "asOfAgeMin")) * time.Minute),
		ExpiresAt:    now.Add(time.Duration(rapid.OneOf(rapid.IntRange(1, 900), rapid.IntRange(86_400, 172_800)).Draw(t, "ttlSec")) * time.Second),
		Now:          now,
	}
	requested := in.Quantity
	if rapid.Bool().Draw(t, "caseSKU") {
		units := rapid.IntRange(2, 12).Draw(t, "unitsPerPack")
		cases := rapid.IntRange(1, 50).Draw(t, "cases")
		in.Quantity = units * cases
		requested = max(1, in.Quantity+rapid.IntRange(-(units-1)/2, units/2).Draw(t, "remainder"))
		in.CaseRounding = &CaseRounding{
			CaseMultiple: units, Cases: cases, RequestedEaches: requested, RoundedEaches: in.Quantity, RemainderEaches: requested - in.Quantity,
		}
	}
	return in, requested
}

// propose starts a new transfer. Half the time a faulty proposal is tried first: it must be
// refused with its documented sentinel and return no aggregate.
func (m *smModel) propose(t *rapid.T) {
	m.n++
	in, requested := m.smProposal(t)
	if fault := m.fault(t, "proposalFault", smProposalFaults...); fault != "" {
		bad := in
		smBreakProposal(&bad, fault)
		want := ErrInvalidProposal
		if fault == "expired" {
			want = ErrProposalExpired
		}
		got, err := ProposeTransfer(bad)
		if got != nil || !errors.Is(err, want) || (fault == "expired") == errors.Is(err, ErrInvalidProposal) {
			t.Fatalf("proposal with fault %s: got %v, %v; want %v", fault, got, err, want)
		}
		m.cov.ran("proposal-refused")
	}
	trf, err := ProposeTransfer(in)
	if err != nil {
		t.Fatalf("valid proposal refused: %v", err)
	}
	m.trf = trf
	at := in.Now.UTC()
	m.want = smView{
		ID: in.ID, Key: in.IdempotencyKey, Origin: in.OriginSiteID, Destination: in.DestinationSiteID, SKU: in.SKU,
		Quantity: in.Quantity, Requested: requested, PolicyVersion: in.PolicyVersion, OperatorReason: in.OperatorReason,
		ProposalAsOf: in.ProposalAsOf.UTC(), ExpiresAt: in.ExpiresAt.UTC(), State: StateProposed, Dispatch: in.Quantity,
		Audit: []AuditEntry{
			{To: StateDraft, Event: "TransferDrafted", Reason: "drafted from advisory proposal snapshot", OccurredAt: at},
			{From: StateDraft, To: StateProposed, Event: "TransferProposed", Reason: in.OperatorReason, OccurredAt: at},
		},
		CreatedAt: at, UpdatedAt: at,
	}
	if in.CaseRounding != nil {
		r := *in.CaseRounding
		m.want.Rounding = &r
		in.CaseRounding.Cases += 100 // the aggregate must have copied the report
		m.cov.ran("rounded")
	}
	m.compare(t, "propose")
}

// approve draws the approval time: the model clock, or exactly at / just before expiry.
func (m *smModel) approve(t *rapid.T) {
	now := m.now(t)
	if !m.good && m.want.ExpiresAt.After(m.clock) {
		switch rapid.IntRange(0, 3).Draw(t, "approveAt") {
		case 1:
			now = m.want.ExpiresAt
		case 2:
			now = m.want.ExpiresAt.Add(-time.Nanosecond)
		}
		if now.After(m.clock) {
			m.clock = now.UTC()
		}
	}
	var refuse error
	if !m.want.ExpiresAt.After(now) {
		refuse = ErrProposalExpired
	}
	v := m.verdict("approve", []TransferState{StateProposed}, refuse)
	ev, err := m.trf.Approve(now)
	want := PlanApproved{}
	if v.accepted() {
		want = PlanApproved{
			TransferID: m.want.ID, OriginSiteID: m.want.Origin, DestinationSiteID: m.want.Destination, SKU: m.want.SKU,
			Quantity: m.want.Quantity, CaseRounding: m.want.Rounding, PolicyVersion: m.want.PolicyVersion,
			OperatorReason: m.want.OperatorReason, ProposalAsOf: m.want.ProposalAsOf, OccurredAt: now.UTC(),
		}
	}
	smEvent(t, "approve", ev, want)
	if ev.CaseRounding != nil {
		ev.CaseRounding.Cases += 100 // the event must carry a copy
	}
	m.run(t, "approve", v, err, func() { m.accept(StateApproved, "TransferPlanApproved", m.want.OperatorReason, now) })
}

func (m *smModel) requestAllocation(t *rapid.T) {
	now := m.now(t)
	v := m.verdict("request allocation", []TransferState{StateApproved}, nil)
	ev, err := m.trf.RequestAllocation(now)
	want := AllocationRequested{}
	if v.accepted() {
		want = AllocationRequested{
			TransferID: m.want.ID, TransferLineID: m.line(), OriginSiteID: m.want.Origin, SKU: m.want.SKU,
			Quantity: m.want.Quantity, OccurredAt: now.UTC(),
		}
	}
	smEvent(t, "requestAllocation", ev, want)
	m.run(t, "requestAllocation", v, err, func() {
		m.accept(StateAllocating, "TransferAllocationRequested", "origin allocation requested", now)
	})
}

// smSplit splits qty into one to three positive parts.
func smSplit(t *rapid.T, qty int) []int {
	parts := min(qty, rapid.IntRange(1, 3).Draw(t, "parts"))
	out := make([]int, parts)
	left := qty
	for i := range parts - 1 {
		out[i] = rapid.IntRange(1, left-(parts-1-i)).Draw(t, "part")
		left -= out[i]
	}
	out[parts-1] = left
	return out
}

func (m *smModel) allocationReply(t *rapid.T, now time.Time) (StockAllocation, error) {
	a := StockAllocation{
		TransferLineID: m.line(), OriginSiteID: m.want.Origin, SKU: m.want.SKU, ReservationID: fmt.Sprintf("res-%d", m.n),
		Quantity: m.want.Quantity, ExpiresAt: now.Add(time.Hour),
	}
	for i, q := range smSplit(t, m.want.Quantity) {
		a.Allocations = append(a.Allocations, Allocation{StockUnitID: fmt.Sprintf("su-%d", i), BinID: fmt.Sprintf("bin-%d", i), Quantity: q})
	}
	switch m.fault(t, "allocFault", "line", "origin", "sku", "blankRes", "noAllocs", "blankUnit", "blankBin", "zeroQty", "negQty", "total", "noExpiry") {
	case "":
		return a, nil
	case "line":
		a.TransferLineID = string(m.want.ID)
		return a, ErrReplyLineMismatch
	case "origin":
		a.OriginSiteID = m.want.Destination
	case "sku":
		a.SKU += "x"
	case "blankRes":
		a.ReservationID = " \t"
	case "noAllocs":
		a.Allocations = nil
	case "blankUnit":
		a.Allocations[0].StockUnitID = " "
	case "blankBin":
		a.Allocations[len(a.Allocations)-1].BinID = ""
	case "zeroQty":
		a.Allocations = append(a.Allocations, Allocation{StockUnitID: "su-z", BinID: "bin-z", Quantity: 0})
	case "negQty":
		a.Allocations[0].Quantity++
		a.Allocations = append(a.Allocations, Allocation{StockUnitID: "su-n", BinID: "bin-n", Quantity: -1})
	case "total":
		a.Allocations[0].Quantity++
	case "noExpiry":
		a.ExpiresAt = time.Time{}
	}
	return a, ErrReplyRefused
}

func (m *smModel) markAllocated(t *rapid.T) {
	now := m.now(t)
	a, refuse := m.allocationReply(t, now)
	v := m.verdict("mark allocated", []TransferState{StateAllocating}, refuse)
	err := m.trf.MarkAllocated(a, now)
	allocs := append([]Allocation(nil), a.Allocations...)
	if len(a.Allocations) > 0 {
		a.Allocations[0].Quantity += 1000 // the aggregate must have copied the slice
	}
	m.run(t, "markAllocated", v, err, func() {
		m.want.ReservationID, m.want.Allocations, m.want.AllocationExpiresAt = a.ReservationID, allocs, a.ExpiresAt.UTC()
		m.accept(StateAllocated, "TransferStockAllocated", "reservation "+a.ReservationID, now)
	})
}

func (m *smModel) markUnfulfillable(t *rapid.T) {
	now := m.now(t)
	reason := RejectionReason(rapid.SampledFrom([]string{"ORIGIN_SITE_UNKNOWN", "INSUFFICIENT_USABLE", "IDEMPOTENCY_CONFLICT"}).Draw(t, "reason"))
	line := m.line()
	switch m.fault(t, "rejectFault", "reason", "blankReason", "line", "bareLine", "both") {
	case "reason":
		reason = "insufficient_usable"
	case "blankReason":
		reason = ""
	case "line":
		line = "trf-other:1"
	case "bareLine":
		line = string(m.want.ID)
	case "both":
		reason, line = "BOGUS", "x"
	}
	var refuse error
	switch {
	case reason != "ORIGIN_SITE_UNKNOWN" && reason != "INSUFFICIENT_USABLE" && reason != "IDEMPOTENCY_CONFLICT":
		refuse = ErrUnknownRejectionReason
	case line != m.line():
		refuse = ErrReplyLineMismatch
	}
	v := m.verdict("mark unfulfillable", []TransferState{StateAllocating}, refuse)
	err := m.trf.MarkUnfulfillable(line, reason, now)
	m.run(t, "markUnfulfillable", v, err, func() {
		m.want.Rejection = reason
		m.accept(StateUnfulfillable, "TransferStockAllocationRejected", string(reason), now)
	})
}

// smReason draws a cancel reason: a good one (possibly padded, kept as given) or a blank one.
func (m *smModel) smReason(t *rapid.T, label string) string {
	if m.fault(t, label+"Fault", "blank") != "" {
		return rapid.SampledFrom([]string{"", " ", "\t\n"}).Draw(t, label+"Blank")
	}
	return rapid.SampledFrom([]string{"customer asked", " padded reason "}).Draw(t, label)
}

func (m *smModel) cancelAfterAllocation(t *rapid.T) {
	now := m.now(t)
	reason := m.smReason(t, "releaseReason")
	v := m.verdict("cancel after allocation", []TransferState{StateAllocated}, nil)
	v.anyErr = v.illegal == "" && strings.TrimSpace(reason) == ""
	ev, err := m.trf.CancelAfterAllocation(reason, now)
	want := ReleaseRequested{}
	if v.accepted() {
		want = ReleaseRequested{
			TransferID: m.want.ID, TransferLineID: m.line(), ReservationID: m.want.ReservationID, OriginSiteID: m.want.Origin,
			SKU: m.want.SKU, Quantity: m.want.Quantity, Reason: reason, OccurredAt: now.UTC(),
		}
	}
	smEvent(t, "cancelAfterAllocation", ev, want)
	m.run(t, "cancelAfterAllocation", v, err, func() { m.accept(StateReleasing, "TransferAllocationReleaseRequested", reason, now) })
}

func (m *smModel) cancel(t *rapid.T) {
	now := m.now(t)
	reason := m.smReason(t, "cancelReason")
	v := m.verdict("cancel", []TransferState{StateDraft, StateProposed, StateApproved, StateAllocating}, nil)
	v.anyErr = v.illegal == "" && strings.TrimSpace(reason) == ""
	err := m.trf.Cancel(reason, now)
	m.run(t, "cancel", v, err, func() { m.accept(StateCancelled, "TransferCancelled", reason, now) })
}

func (m *smModel) markPicked(t *rapid.T) {
	now := m.now(t)
	q := m.want.Quantity
	qty := rapid.IntRange(1, q).Draw(t, "pickedQty")
	if !m.good {
		qty = rapid.OneOf(rapid.SampledFrom([]int{-1, 0, 1, q - 1, q, q + 1}), rapid.IntRange(-2, q+2)).Draw(t, "anyPickedQty")
	}
	var refuse error
	if qty < 1 || qty > q {
		refuse = ErrFactRefused
	}
	v := m.verdict("mark picked", []TransferState{StateAllocated}, refuse)
	err := m.trf.MarkPicked(Picked{PickedQuantity: qty}, now)
	m.run(t, "markPicked", v, err, func() {
		m.want.Picked, m.want.Dispatch = qty, qty
		m.accept(StatePicked, "TransferPicked", fmt.Sprintf("picked %d of %d", qty, q), now)
	})
}
