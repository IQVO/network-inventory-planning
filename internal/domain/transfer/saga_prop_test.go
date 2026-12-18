package transfer

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"pgregory.net/rapid"
)

// pbtSaga is the oracle for one InterWarehouseTransfer: the state the saga says the aggregate must
// be in, the legal source states of every action, and the bookkeeping the aggregate promises
// (audit trail, reservation, picked quantity, withheld dispatch). It never reads the aggregate to
// decide what to expect; check() compares the two after every step.
type pbtSaga struct {
	trf       *InterWarehouseTransfer
	state     TransferState
	qty       int
	created   time.Time
	expiresAt time.Time
	clock     time.Time
	audit     int
	reserved  bool
	picked    int
	withheld  bool
	good      bool // advance mode: every payload is valid and in range
}

// pbtStep describes one action: where it is legal, where it lands, and how a payload refusal is
// classified (refusal == nil and anyRefusal == false means the payload is good).
type pbtStep struct {
	name       string
	from       []TransferState
	to         TransferState
	refusal    error
	anyRefusal bool
}

type pbtSnapshot struct {
	state    TransferState
	audit    int
	resID    string
	picked   int
	withheld bool
	allocs   int
	updated  time.Time
}

func pbtSnap(t *InterWarehouseTransfer) pbtSnapshot {
	return pbtSnapshot{t.State(), len(t.Audit()), t.ReservationID(), t.PickedQuantity(), t.DispatchWithheld(), len(t.Allocations()), t.UpdatedAt()}
}

// kind draws the payload flavour of an action; in advance mode it is always the first (good) one.
func (m *pbtSaga) kind(t *rapid.T, label string, kinds ...string) string {
	if m.good {
		return kinds[0]
	}
	return rapid.SampledFrom(kinds).Draw(t, label)
}

// advance performs the next happy-path step for the current state with a valid payload, so the
// run reaches the deep states (PICKED, IN_TRANSIT, ARRIVED, RECEIVED, RELEASING) that uniformly
// random actions would almost never get to.
func (m *pbtSaga) advance(t *rapid.T) {
	next := map[TransferState]func(*rapid.T){
		StateProposed: m.approve, StateApproved: m.requestAllocation, StateAllocating: m.markAllocated, StateAllocated: m.markPicked,
		StatePicked: m.markDispatched, StateInTransit: m.markArrived, StateArrived: m.markStowed, StateReleasing: m.markReleased,
	}
	step, ok := next[m.state]
	if !ok {
		return
	}
	m.good = true
	defer func() { m.good = false }()
	step(t)
}

func (m *pbtSaga) tick(t *rapid.T) time.Time {
	m.clock = m.clock.Add(time.Duration(rapid.IntRange(1, 600).Draw(t, "dtSec")) * time.Second)
	return m.clock
}

// run executes op and checks the verdict against the step: wrong source state is an
// IllegalTransitionError naming that state; a refused payload is the classified error; both leave
// the aggregate untouched. An accepted step lands in step.to with exactly one audit entry.
func (m *pbtSaga) run(t *rapid.T, s pbtStep, op func() error) {
	before := pbtSnap(m.trf)
	err := op()
	var illegal *IllegalTransitionError
	switch {
	case !slices.Contains(s.from, m.state):
		if !errors.As(err, &illegal) || illegal.From != m.state {
			t.Fatalf("%s from %s: got %v, want IllegalTransitionError from %s", s.name, m.state, err, m.state)
		}
		pbtUnchanged(t, s.name, before, m.trf)
	case s.refusal != nil || s.anyRefusal:
		if err == nil || errors.As(err, &illegal) || (s.refusal != nil && !errors.Is(err, s.refusal)) {
			t.Fatalf("%s from %s: got %v, want a payload refusal %v", s.name, m.state, err, s.refusal)
		}
		pbtUnchanged(t, s.name, before, m.trf)
	default:
		if err != nil {
			t.Fatalf("%s from %s: unexpected %v", s.name, m.state, err)
		}
		m.state = s.to
		m.audit++
		m.withheld = m.withheld && s.to == StatePicked // leaving PICKED drops a withheld dispatch
	}
}

func pbtUnchanged(t *rapid.T, name string, before pbtSnapshot, trf *InterWarehouseTransfer) {
	if after := pbtSnap(trf); after != before {
		t.Fatalf("%s was refused but changed the aggregate: %+v -> %+v", name, before, after)
	}
}

func (m *pbtSaga) accepted(s pbtStep) bool {
	return slices.Contains(s.from, m.state) && s.refusal == nil && !s.anyRefusal
}

func (m *pbtSaga) approve(t *rapid.T) {
	now := m.created.Add(time.Duration(rapid.IntRange(0, 7200).Draw(t, "approveAtSec")) * time.Second)
	if m.good || now.Before(m.clock) {
		now = m.clock
	}
	step := pbtStep{name: "approve", from: []TransferState{StateProposed}, to: StateApproved}
	if !m.expiresAt.After(now) {
		step.refusal = ErrProposalExpired
	}
	ok := m.accepted(step)
	m.run(t, step, func() error { _, err := m.trf.Approve(now); return err })
	if ok {
		m.clock = now
	}
}

func (m *pbtSaga) requestAllocation(t *rapid.T) {
	now := m.tick(t)
	m.run(t, pbtStep{name: "requestAllocation", from: []TransferState{StateApproved}, to: StateAllocating},
		func() error { _, err := m.trf.RequestAllocation(now); return err })
}

func (m *pbtSaga) allocationReply(t *rapid.T) (StockAllocation, pbtStep) {
	line := m.trf.ID().LineID()
	a := StockAllocation{
		TransferLineID: line, OriginSiteID: m.trf.OriginSiteID(), SKU: m.trf.SKU(), ReservationID: "res-1", Quantity: m.qty,
		Allocations: []Allocation{{StockUnitID: "su-1", BinID: "b1", Quantity: m.qty - 1}, {StockUnitID: "su-2", BinID: "b2", Quantity: 1}},
		ExpiresAt:   m.clock.Add(time.Hour),
	}
	step := pbtStep{name: "markAllocated", from: []TransferState{StateAllocating}, to: StateAllocated}
	mutations := map[string]func(*StockAllocation){
		"good":          func(*StockAllocation) {},
		"line":          func(a *StockAllocation) { a.TransferLineID += "x" },
		"origin":        func(a *StockAllocation) { a.OriginSiteID += "x" },
		"sku":           func(a *StockAllocation) { a.SKU += "x" },
		"blankRes":      func(a *StockAllocation) { a.ReservationID = " \t" },
		"noAllocations": func(a *StockAllocation) { a.Allocations = nil },
		"blankUnit":     func(a *StockAllocation) { a.Allocations[0].StockUnitID = "" },
		"blankBin":      func(a *StockAllocation) { a.Allocations[1].BinID = " " },
		"zeroQty":       func(a *StockAllocation) { a.Allocations[0].Quantity, a.Allocations[1].Quantity = 0, m.qty },
		"total":         func(a *StockAllocation) { a.Allocations[1].Quantity++ },
		"noExpiry":      func(a *StockAllocation) { a.ExpiresAt = time.Time{} },
	}
	kind := m.kind(t, "allocKind", "good", "good", "line", "origin", "sku", "blankRes", "noAllocations", "blankUnit", "blankBin", "zeroQty", "total", "noExpiry")
	mutations[kind](&a)
	if kind != "good" {
		step.refusal = ErrReplyRefused
	}
	return a, step
}

func (m *pbtSaga) markAllocated(t *rapid.T) {
	a, step := m.allocationReply(t)
	now := m.tick(t)
	ok := m.accepted(step)
	m.run(t, step, func() error { return m.trf.MarkAllocated(a, now) })
	if ok {
		m.reserved = true
	}
}

func (m *pbtSaga) markUnfulfillable(t *rapid.T) {
	reasons := []RejectionReason{RejectionOriginSiteUnknown, RejectionInsufficientUsable, RejectionIdempotencyConflict, "BOGUS", ""}
	reason := rapid.SampledFrom(reasons).Draw(t, "reason")
	line := rapid.SampledFrom([]string{m.trf.ID().LineID(), "other:1"}).Draw(t, "line")
	step := pbtStep{name: "markUnfulfillable", from: []TransferState{StateAllocating}, to: StateUnfulfillable}
	if !reason.Valid() || line != m.trf.ID().LineID() {
		step.refusal = ErrReplyRefused
	}
	now := m.tick(t)
	m.run(t, step, func() error { return m.trf.MarkUnfulfillable(line, reason, now) })
}

func (m *pbtSaga) cancelAfterAllocation(t *rapid.T) {
	reason := rapid.SampledFrom([]string{"customer asked", " ", ""}).Draw(t, "reason")
	step := pbtStep{name: "cancelAfterAllocation", from: []TransferState{StateAllocated}, to: StateReleasing, anyRefusal: strings.TrimSpace(reason) == ""}
	now := m.tick(t)
	m.run(t, step, func() error { _, err := m.trf.CancelAfterAllocation(reason, now); return err })
}

func (m *pbtSaga) cancel(t *rapid.T) {
	reason := rapid.SampledFrom([]string{"no longer needed", "\t", ""}).Draw(t, "reason")
	step := pbtStep{
		name: "cancel", from: []TransferState{StateDraft, StateProposed, StateApproved, StateAllocating}, to: StateCancelled,
		anyRefusal: strings.TrimSpace(reason) == "",
	}
	now := m.tick(t)
	m.run(t, step, func() error { return m.trf.Cancel(reason, now) })
}

func (m *pbtSaga) markPicked(t *rapid.T) {
	qty := rapid.OneOf(rapid.IntRange(-1, m.qty+2), rapid.SampledFrom([]int{0, 1, m.qty - 1, m.qty, m.qty + 1})).Draw(t, "pickedQty")
	if m.good {
		qty = rapid.IntRange(1, m.qty).Draw(t, "goodPickedQty")
	}
	step := pbtStep{name: "markPicked", from: []TransferState{StateAllocated}, to: StatePicked}
	if qty < 1 || qty > m.qty {
		step.refusal = ErrFactRefused
	}
	ok := m.accepted(step)
	now := m.tick(t)
	m.run(t, step, func() error { return m.trf.MarkPicked(Picked{PickedQuantity: qty}, now) })
	if ok {
		m.picked = qty
	}
}

func (m *pbtSaga) markReleased(t *rapid.T) {
	good := StockAllocationReleased{
		TransferLineID: m.trf.ID().LineID(), ReservationID: m.trf.ReservationID(), OriginSiteID: m.trf.OriginSiteID(),
		SKU: m.trf.SKU(), Quantity: m.qty, Outcome: ReleaseOutcomeReleased, Reason: "ok",
	}
	mutations := map[string]func(*StockAllocationReleased){
		"good":    func(*StockAllocationReleased) {},
		"already": func(r *StockAllocationReleased) { r.Outcome = ReleaseOutcomeAlreadyResolved },
		"line":    func(r *StockAllocationReleased) { r.TransferLineID += "x" },
		"res":     func(r *StockAllocationReleased) { r.ReservationID += "x" },
		"origin":  func(r *StockAllocationReleased) { r.OriginSiteID += "x" },
		"sku":     func(r *StockAllocationReleased) { r.SKU += "x" },
		"qty":     func(r *StockAllocationReleased) { r.Quantity++ },
		"outcome": func(r *StockAllocationReleased) { r.Outcome = "MAYBE" },
	}
	kind := m.kind(t, "releasedKind", "good", "already", "line", "res", "origin", "sku", "qty", "outcome")
	mutations[kind](&good)
	step := pbtStep{name: "markReleased", from: []TransferState{StateReleasing}, to: StateCancelled}
	if kind != "good" && kind != "already" {
		step.refusal = ErrFactRefused
	}
	ok := m.accepted(step)
	now := m.tick(t)
	m.run(t, step, func() error { return m.trf.MarkReleased(good, now) })
	if ok {
		m.reserved = false
	}
}

func (m *pbtSaga) markDispatched(t *rapid.T) {
	now := m.tick(t)
	m.run(t, pbtStep{name: "markDispatched", from: []TransferState{StatePicked}, to: StateInTransit},
		func() error { return m.trf.MarkDispatched(now) })
}

func (m *pbtSaga) markArrived(t *rapid.T) {
	now := m.tick(t)
	m.run(t, pbtStep{name: "markArrived", from: []TransferState{StateInTransit}, to: StateArrived},
		func() error { return m.trf.MarkArrived("TransferArrived", now) })
}

func (m *pbtSaga) markStowed(t *rapid.T) {
	good := Stowed{
		TransferLineID: m.trf.ID().LineID(), DestinationSite: m.trf.DestinationSiteID(), SKU: m.trf.SKU(),
		ReceivedQuantity: m.qty, StowedQuantity: m.qty, Allocations: []StowAllocation{{StockUnitID: "su-1", BinID: "d1", Quantity: m.qty}},
	}
	mutations := map[string]func(*Stowed){
		"good":     func(*Stowed) {},
		"line":     func(s *Stowed) { s.TransferLineID += "x" },
		"dest":     func(s *Stowed) { s.DestinationSite += "x" },
		"sku":      func(s *Stowed) { s.SKU += "x" },
		"zero":     func(s *Stowed) { s.StowedQuantity = 0 },
		"negative": func(s *Stowed) { s.StowedQuantity = -1 },
		"noAllocs": func(s *Stowed) { s.Allocations = nil },
	}
	kind := m.kind(t, "stowKind", "good", "good", "line", "dest", "sku", "zero", "negative", "noAllocs")
	mutations[kind](&good)
	step := pbtStep{name: "markStowed", from: []TransferState{StateArrived}, to: StateReceived}
	if kind != "good" {
		step.refusal = ErrFactRefused
	}
	now := m.tick(t)
	m.run(t, step, func() error { return m.trf.MarkStowed(good, now) })
}

func (m *pbtSaga) withholdDispatch(t *rapid.T) {
	before := pbtSnap(m.trf)
	err := m.trf.WithholdDispatch()
	if m.state != StatePicked {
		var illegal *IllegalTransitionError
		if !errors.As(err, &illegal) {
			t.Fatalf("withhold from %s: got %v, want IllegalTransitionError", m.state, err)
		}
		pbtUnchanged(t, "withholdDispatch", before, m.trf)
		return
	}
	if err != nil {
		t.Fatalf("withhold from PICKED: %v", err)
	}
	m.withheld = true
	if after := pbtSnap(m.trf); after.audit != before.audit || after.state != before.state {
		t.Fatalf("withholding dispatch must not write the audit trail or move the state: %+v -> %+v", before, after)
	}
}

func (m *pbtSaga) releaseWithheld(t *rapid.T) {
	now := m.tick(t)
	before := pbtSnap(m.trf)
	err := m.trf.ReleaseWithheldDispatch(now)
	var illegal *IllegalTransitionError
	switch {
	case m.state != StatePicked:
		if !errors.As(err, &illegal) {
			t.Fatalf("release withheld from %s: got %v, want IllegalTransitionError", m.state, err)
		}
		pbtUnchanged(t, "releaseWithheld", before, m.trf)
	case !m.withheld:
		if !errors.Is(err, ErrDispatchNotWithheld) {
			t.Fatalf("release without a withhold: got %v, want ErrDispatchNotWithheld", err)
		}
		pbtUnchanged(t, "releaseWithheld", before, m.trf)
	default:
		if err != nil {
			t.Fatalf("release withheld: %v", err)
		}
		m.withheld = false
		m.audit++
	}
}

// check compares the aggregate with the model after every step and holds the invariants that
// must hold in EVERY reachable state.
func (m *pbtSaga) check(t *rapid.T) {
	trf := m.trf
	if trf.State() != m.state {
		t.Fatalf("state %s, model %s", trf.State(), m.state)
	}
	m.checkAudit(t)
	if got := trf.ReservationID() != ""; got != m.reserved {
		t.Fatalf("reservation present = %v in %s, model says %v", got, m.state, m.reserved)
	}
	if !m.reserved && (len(trf.Allocations()) != 0 || !trf.AllocationExpiresAt().IsZero()) {
		t.Fatalf("no reservation but allocations %+v / expiry %s remain", trf.Allocations(), trf.AllocationExpiresAt())
	}
	if trf.PickedQuantity() != m.picked {
		t.Fatalf("picked %d, model %d", trf.PickedQuantity(), m.picked)
	}
	want := m.qty
	if m.picked > 0 {
		want = m.picked
	}
	if trf.DispatchQuantity() != want {
		t.Fatalf("dispatch quantity %d, want %d", trf.DispatchQuantity(), want)
	}
	if trf.DispatchWithheld() != m.withheld || (m.withheld && m.state != StatePicked) {
		t.Fatalf("dispatch withheld %v in %s, model %v", trf.DispatchWithheld(), m.state, m.withheld)
	}
	if (trf.State() == StateReceived) != (len(trf.StowAllocations()) > 0) {
		t.Fatalf("stow allocations %+v in state %s", trf.StowAllocations(), trf.State())
	}
	if trf.State() == StateUnfulfillable != (trf.RejectionReason() != "") {
		t.Fatalf("rejection reason %q in state %s", trf.RejectionReason(), trf.State())
	}
}

func (m *pbtSaga) checkAudit(t *rapid.T) {
	audit := m.trf.Audit()
	if len(audit) != m.audit {
		t.Fatalf("audit has %d entries, model %d", len(audit), m.audit)
	}
	for i := 1; i < len(audit); i++ {
		if audit[i].From != audit[i-1].To {
			t.Fatalf("audit chain broken at %d: %s -> %s after %s", i, audit[i].From, audit[i].To, audit[i-1].To)
		}
		if audit[i].OccurredAt.Before(audit[i-1].OccurredAt) {
			t.Fatalf("audit goes back in time at %d", i)
		}
	}
	if last := audit[len(audit)-1]; last.To != m.state || !m.trf.UpdatedAt().Equal(last.OccurredAt) {
		t.Fatalf("last audit entry %+v disagrees with state %s / updatedAt %s", last, m.state, m.trf.UpdatedAt())
	}
}

// TestTransferSagaProp drives one transfer through random saga actions with good and bad payloads
// and checks it against the model: an action is legal only from its documented source states, a
// refused action (illegal state, refused payload, expired proposal) changes nothing, the audit
// trail is a gap-free chain ending in the current state, the reservation lives exactly between
// ALLOCATED and settlement, and terminal states absorb everything.
func TestTransferSagaProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		created := time.Unix(rapid.Int64Range(1_000_000_000, 2_000_000_000).Draw(t, "created"), 0).UTC()
		qty := rapid.IntRange(2, 1000).Draw(t, "qty")
		ttl := time.Duration(rapid.IntRange(1, 7200).Draw(t, "ttlSec")) * time.Second
		trf, err := ProposeTransfer(ProposalInput{
			ID: "trf-p", IdempotencyKey: "k", OriginSiteID: "WH1", DestinationSiteID: "WH2", SKU: "SKU-1", Quantity: qty,
			PolicyVersion: "v1", OperatorReason: "rebalance", ProposalAsOf: created.Add(-time.Minute), ExpiresAt: created.Add(ttl), Now: created,
		})
		if err != nil {
			t.Fatalf("propose: %v", err)
		}
		m := &pbtSaga{trf: trf, state: StateProposed, qty: qty, created: created, expiresAt: created.Add(ttl), clock: created, audit: 2}
		t.Repeat(map[string]func(*rapid.T){
			"approve": m.approve, "requestAllocation": m.requestAllocation, "markAllocated": m.markAllocated,
			"markUnfulfillable": m.markUnfulfillable, "cancelAfterAllocation": m.cancelAfterAllocation, "cancel": m.cancel,
			"markPicked": m.markPicked, "markReleased": m.markReleased, "markDispatched": m.markDispatched,
			"markArrived": m.markArrived, "advance": m.advance, "markStowed": m.markStowed, "withholdDispatch": m.withholdDispatch,
			"releaseWithheld": m.releaseWithheld, "": m.check,
		})
	})
}
