package transfer

import (
	"errors"
	"reflect"
	"slices"
	"testing"
	"time"

	"pgregory.net/rapid"
)

// The saga model test (STANDARD section 2). smModel is the oracle for one
// InterWarehouseTransfer: a plain view struct (what every getter must return) that each
// accepted command updates by the documented rule, never by reading the aggregate. Every
// command has an action, illegal states and refused payloads included; after each one the
// returned event and error and the whole view are compared with the model. The invariant
// action also proves Rehydrate(snapshot(x)) == x, StateAdvancedSince and the reservation and
// withheld-dispatch invariants. A refused command must change nothing: the model is simply
// not updated, so any change shows up as a view mismatch.

// smView is everything observable on one transfer through its getters.
type smView struct {
	ID                  TransferID
	Key                 string
	Origin              string
	Destination         string
	SKU                 string
	Quantity            int
	Requested           int
	Rounding            *CaseRounding
	PolicyVersion       string
	OperatorReason      string
	ProposalAsOf        time.Time
	ExpiresAt           time.Time
	State               TransferState
	ReservationID       string
	Allocations         []Allocation
	AllocationExpiresAt time.Time
	Picked              int
	Dispatch            int
	Withheld            bool
	Stow                []StowAllocation
	Rejection           RejectionReason
	Audit               []AuditEntry
	CreatedAt           time.Time
	UpdatedAt           time.Time
	Version             int64
}

func smViewOf(t *InterWarehouseTransfer) smView {
	return smView{
		ID: t.ID(), Key: t.IdempotencyKey(), Origin: t.OriginSiteID(), Destination: t.DestinationSiteID(), SKU: t.SKU(),
		Quantity: t.Quantity(), Requested: t.RequestedQuantity(), Rounding: t.CaseRounding(),
		PolicyVersion: t.PolicyVersion(), OperatorReason: t.OperatorReason(), ProposalAsOf: t.ProposalAsOf(), ExpiresAt: t.ExpiresAt(),
		State: t.State(), ReservationID: t.ReservationID(), Allocations: t.Allocations(), AllocationExpiresAt: t.AllocationExpiresAt(),
		Picked: t.PickedQuantity(), Dispatch: t.DispatchQuantity(), Withheld: t.DispatchWithheld(), Stow: t.StowAllocations(),
		Rejection: t.RejectionReason(), Audit: t.Audit(), CreatedAt: t.CreatedAt(), UpdatedAt: t.UpdatedAt(), Version: t.Version(),
	}
}

// smSnapshotOf captures the persisted shape through the getters, as a repository does.
func smSnapshotOf(t *InterWarehouseTransfer) Snapshot {
	return Snapshot{
		ID: t.ID(), IdempotencyKey: t.IdempotencyKey(), OriginSiteID: t.OriginSiteID(), DestinationSiteID: t.DestinationSiteID(),
		SKU: t.SKU(), Quantity: t.Quantity(), CaseRounding: t.CaseRounding(), PolicyVersion: t.PolicyVersion(),
		OperatorReason: t.OperatorReason(), ProposalAsOf: t.ProposalAsOf(), ExpiresAt: t.ExpiresAt(), State: t.State(),
		ReservationID: t.ReservationID(), Allocations: t.Allocations(), AllocationExpiresAt: t.AllocationExpiresAt(),
		PickedQuantity: t.PickedQuantity(), DispatchWithheld: t.DispatchWithheld(), StowAllocations: t.StowAllocations(),
		RejectionReason: t.RejectionReason(), Audit: t.Audit(), CreatedAt: t.CreatedAt(), UpdatedAt: t.UpdatedAt(), Version: t.Version(),
	}
}

// smVerdict is the model's prediction for one command: illegal names the action of the
// IllegalTransitionError the state must raise ("" when the state allows the command), refuse
// is the sentinel a refused payload must match, anyErr is a refusal without a sentinel (a
// blank cancel reason). All empty means accepted.
type smVerdict struct {
	illegal string
	refuse  error
	anyErr  bool
}

func (v smVerdict) accepted() bool { return v.illegal == "" && v.refuse == nil && !v.anyErr }

type smModel struct {
	trf   *InterWarehouseTransfer
	want  smView
	clock time.Time // UTC, never goes back
	n     int       // transfers proposed so far (ids and reservation ids)
	good  bool      // advance mode: valid payloads only
	cov   *modelCoverage
}

var smZones = []*time.Location{time.UTC, time.FixedZone("BRT", -3*3600), time.FixedZone("JST", 9*3600)}

// smReservationStates are the states that hold an origin reservation (saga.go doc comment).
var smReservationStates = []TransferState{StateAllocated, StateReleasing, StatePicked, StateInTransit, StateArrived, StateReceived}

var smTerminal = []TransferState{StateReceived, StateUnfulfillable, StateCancelled}

// now advances the model clock by 0-600 s and returns it in a drawn zone, so every
// OccurredAt the aggregate records must be normalised to UTC.
//
// One draw in eight is a skewed time up to 15 minutes BEFORE the clock (a fact's CloudEvents
// time can lag the transfer's creation); the clock itself never goes back.
func (m *smModel) now(t *rapid.T) time.Time {
	zone := rapid.SampledFrom(smZones).Draw(t, "zone")
	if rapid.IntRange(0, 7).Draw(t, "skew") == 0 {
		return m.clock.Add(-time.Duration(rapid.IntRange(1, 900).Draw(t, "skewSec")) * time.Second).In(zone)
	}
	m.clock = m.clock.Add(time.Duration(rapid.IntRange(0, 600).Draw(t, "dtSec")) * time.Second)
	return m.clock.In(zone)
}

// fault draws "" (a valid payload) half the time, else one injected fault; always "" in
// advance mode.
func (m *smModel) fault(t *rapid.T, label string, faults ...string) string {
	if m.good || rapid.Bool().Draw(t, label+"Good") {
		return ""
	}
	return rapid.SampledFrom(faults).Draw(t, label)
}

func (m *smModel) line() string { return string(m.want.ID) + ":1" }

// verdict predicts the outcome from the legal source states and the payload's refusal.
func (m *smModel) verdict(action string, from []TransferState, refuse error) smVerdict {
	if !slices.Contains(from, m.want.State) {
		return smVerdict{illegal: action}
	}
	return smVerdict{refuse: refuse}
}

// accept appends the audit entry the model predicts and moves the state.
func (m *smModel) accept(to TransferState, event, reason string, at time.Time) {
	m.want.Audit = append(m.want.Audit, AuditEntry{From: m.want.State, To: to, Event: event, Reason: reason, OccurredAt: at.UTC()})
	m.want.State = to
	m.want.UpdatedAt = at.UTC()
	if to != StatePicked {
		m.want.Withheld = false
	}
}

// run checks err against the verdict, applies the model update when accepted, then compares
// the whole view.
func (m *smModel) run(t *rapid.T, name string, v smVerdict, err error, apply func()) {
	var illegal *IllegalTransitionError
	isIllegal := errors.As(err, &illegal)
	switch {
	case v.illegal != "":
		if !isIllegal || illegal.From != m.want.State || illegal.ID != m.want.ID || illegal.Action != v.illegal {
			t.Fatalf("%s from %s: got %v, want IllegalTransitionError{%s, %s, %q}", name, m.want.State, err, m.want.ID, m.want.State, v.illegal)
		}
	case v.refuse != nil:
		if isIllegal || !errors.Is(err, v.refuse) {
			t.Fatalf("%s from %s: got %v, want %v", name, m.want.State, err, v.refuse)
		}
	case v.anyErr:
		if err == nil || isIllegal {
			t.Fatalf("%s from %s: got %v, want a payload refusal", name, m.want.State, err)
		}
	default:
		if err != nil {
			t.Fatalf("%s from %s: unexpected %v", name, m.want.State, err)
		}
		apply()
		m.cov.ran("ok:" + name)
	}
	m.compare(t, name)
}

func (m *smModel) compare(t *rapid.T, after string) {
	if got := smViewOf(m.trf); !reflect.DeepEqual(got, m.want) {
		t.Fatalf("after %s the transfer is\n%+v\nthe model says\n%+v", after, got, m.want)
	}
}

func smEvent(t *rapid.T, name string, got, want any) {
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("%s returned %+v, model %+v", name, got, want)
	}
}

// check is the invariant action.
func (m *smModel) check(t *rapid.T) {
	m.compare(t, "check")
	if back := Rehydrate(smSnapshotOf(m.trf)); !reflect.DeepEqual(smViewOf(back), m.want) {
		t.Fatalf("Rehydrate(snapshot) is %+v, want %+v", smViewOf(back), m.want)
	}
	st := m.want.State
	if (m.want.ReservationID != "") != slices.Contains(smReservationStates, st) {
		t.Fatalf("reservation %q in state %s", m.want.ReservationID, st)
	}
	if m.want.Withheld && st != StatePicked {
		t.Fatalf("dispatch withheld outside PICKED (%s)", st)
	}
	if st.IsTerminal() != slices.Contains(smTerminal, st) || st.NonTerminal() == st.IsTerminal() || !st.Valid() {
		t.Fatalf("state %s: terminal=%v nonTerminal=%v valid=%v", st, st.IsTerminal(), st.NonTerminal(), st.Valid())
	}
	m.checkAuditChain(t)
	m.checkStateAdvanced(t)
}

func (m *smModel) checkAuditChain(t *rapid.T) {
	audit := m.want.Audit
	for i := 1; i < len(audit); i++ {
		if audit[i].From != audit[i-1].To {
			t.Fatalf("model audit chain broken at %d: %+v after %+v", i, audit[i], audit[i-1])
		}
	}
}

// checkStateAdvanced compares StateAdvancedSince(k) with one fact per model audit entry after k
// (age in whole seconds since creation, never negative), nil for k outside 0..len(audit).
func (m *smModel) checkStateAdvanced(t *rapid.T) {
	k := rapid.IntRange(-1, len(m.want.Audit)+1).Draw(t, "since")
	var want []StateAdvanced
	if k >= 0 && k <= len(m.want.Audit) {
		want = []StateAdvanced{}
		for _, e := range m.want.Audit[k:] {
			age := int64(e.OccurredAt.Sub(m.want.CreatedAt) / time.Second)
			want = append(want, StateAdvanced{TransferID: m.want.ID, From: e.From, To: e.To, AgeSeconds: max(age, 0), OccurredAt: e.OccurredAt})
		}
	}
	if got := m.trf.StateAdvancedSince(int64(k)); !reflect.DeepEqual(got, want) {
		t.Fatalf("StateAdvancedSince(%d) = %+v, want %+v", k, got, want)
	}
}

// advance runs the next legal happy-path command with valid payloads, so the run reaches the
// deep states (PICKED with a withheld dispatch, RECEIVED, RELEASING -> CANCELLED) that uniform
// random actions would rarely get to. Terminal states start a fresh transfer.
//
// Half the time it first probes the same state's command with a possibly faulty payload, so
// refusals in the deep states (a release fact for another reservation, a stow fact for the
// origin) are drawn as often as the happy path.
func (m *smModel) advance(t *rapid.T) {
	if rapid.Bool().Draw(t, "probe") {
		m.step(t)
	}
	m.good = true
	defer func() { m.good = false }()
	m.step(t)
}

func (m *smModel) step(t *rapid.T) {
	switch m.want.State {
	case StateProposed:
		if m.want.ExpiresAt.After(m.clock) {
			m.approve(t)
		} else {
			m.cancel(t)
		}
	case StateApproved:
		m.requestAllocation(t)
	case StateAllocating:
		smPick(t, "allocatingNext", m.markAllocated, m.markAllocated, m.markAllocated, m.markUnfulfillable)
	case StateAllocated:
		smPick(t, "allocatedNext", m.markPicked, m.markPicked, m.cancelAfterAllocation)
	case StatePicked:
		m.advancePicked(t)
	case StateInTransit:
		m.markArrived(t)
	case StateArrived:
		m.markStowed(t)
	case StateReleasing:
		m.markReleased(t)
	default:
		m.restart(t)
	}
}

func (m *smModel) advancePicked(t *rapid.T) {
	if m.want.Withheld {
		smPick(t, "withheldNext", m.releaseWithheld, m.markDispatched)
		return
	}
	smPick(t, "pickedNext", m.withholdDispatch, m.markDispatched, m.markDispatched)
}

func smPick(t *rapid.T, label string, steps ...func(*rapid.T)) {
	steps[rapid.IntRange(0, len(steps)-1).Draw(t, label)](t)
}

// restart proposes a fresh transfer once the current one is terminal (a no-op before).
func (m *smModel) restart(t *rapid.T) {
	if slices.Contains(smTerminal, m.want.State) {
		m.propose(t)
	}
}

// reload swaps the aggregate for Rehydrate(snapshot(x)), as every use case does between
// commands: the rest of the run then proves the restored aggregate behaves the same.
// The snapshot's slices and rounding report are scribbled on afterwards, as a repository
// reusing its row buffers would: the rehydrated aggregate must own copies.
func (m *smModel) reload(t *rapid.T) {
	snap := smSnapshotOf(m.trf)
	m.trf = Rehydrate(snap)
	if snap.CaseRounding != nil {
		snap.CaseRounding.Cases += 100
	}
	if len(snap.Allocations) > 0 {
		snap.Allocations[0].Quantity += 1000
	}
	if len(snap.StowAllocations) > 0 {
		snap.StowAllocations[0].BinID += "-moved"
	}
	snap.Audit[0].Reason += " (edited)"
	m.compare(t, "reload")
}

func (m *smModel) setVersion(t *rapid.T) {
	v := m.want.Version + rapid.Int64Range(1, 5).Draw(t, "versionStep")
	m.trf.SetVersion(v)
	m.want.Version = v
	m.compare(t, "setVersion")
}

func runSagaModel(t *rapid.T, cov *modelCoverage) {
	m := &smModel{cov: cov, clock: time.Unix(rapid.Int64Range(1_000_000_000, 2_000_000_000).Draw(t, "epoch"), 0).UTC()}
	m.propose(t)
	cov.repeat(t, map[string]func(*rapid.T){
		"approve": m.approve, "requestAllocation": m.requestAllocation, "markAllocated": m.markAllocated,
		"markUnfulfillable": m.markUnfulfillable, "cancelAfterAllocation": m.cancelAfterAllocation, "cancel": m.cancel,
		"markPicked": m.markPicked, "markReleased": m.markReleased, "markDispatched": m.markDispatched,
		"markArrived": m.markArrived, "markStowed": m.markStowed, "withholdDispatch": m.withholdDispatch,
		"releaseWithheld": m.releaseWithheld, "reload": m.reload, "setVersion": m.setVersion, "restart": m.restart,
		"advance": m.advance, "advance2": m.advance, "advance3": m.advance, "advance4": m.advance,
	}, m.check, func() string { return string(m.want.State) })
}

// TestTransferSagaModelProp: the transfer saga against its model. Every command is legal only
// from its documented source states (IllegalTransitionError naming state, id and action
// otherwise); a refused payload answers its documented sentinel; a refused command changes
// nothing; an accepted one returns exactly the predicted event, appends exactly the predicted
// audit entry (UTC), and updates exactly the predicted fields; snapshots round-trip.
func TestTransferSagaModelProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) { runSagaModel(t, nil) })
}

// TestTransferSagaModelPropCoverage: the generators reach every state and every command is
// accepted at least once, at rapid's default 100 checks (gremlins runs without -rapid.checks).
func TestTransferSagaModelPropCoverage(t *testing.T) {
	cov := newModelCoverage()
	rapid.Check(t, func(t *rapid.T) { runSagaModel(t, cov) })
	labels := []string{
		string(StateApproved), string(StateAllocating), string(StateAllocated), string(StateReleasing), string(StatePicked),
		string(StateInTransit), string(StateArrived), string(StateReceived), string(StateUnfulfillable), string(StateCancelled),
		"withheld", "proposal-refused", "rounded",
	}
	for _, c := range []string{"approve", "requestAllocation", "markAllocated", "markUnfulfillable", "cancelAfterAllocation", "cancel",
		"markPicked", "markReleased", "markDispatched", "markArrived", "markStowed", "withholdDispatch", "releaseWithheld"} {
		labels = append(labels, "ok:"+c)
	}
	cov.require(t, labels...)
}
