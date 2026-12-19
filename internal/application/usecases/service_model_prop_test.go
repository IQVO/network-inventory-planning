package usecases

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"sort"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/network-inventory-planning/internal/adapters/kafka/cloudevents"
	outboundkafka "github.com/claudioed/network-inventory-planning/internal/adapters/outbound/kafka"
	"github.com/claudioed/network-inventory-planning/internal/adapters/outbound/memory"
	"github.com/claudioed/network-inventory-planning/internal/domain/transfer"
)

// The application-layer model test (STANDARD section 2.8): the transfer saga's use cases
// (approve, the inventory-storage replies, the fulfilment facts, cancel, the withheld-dispatch
// sweep) run over the in-memory transfer store against a model that keeps, per transfer,
// only its state, quantity, picked quantity, withheld flag and whether it holds a
// reservation, plus the idempotency keys already used. Every published domain event goes
// through the REAL Kafka encoders and is decoded back as a CloudEvents 1.0 envelope, so the
// assertion is on the wire: type, subject and count, in publish order.

const (
	svcTypeApproved   = "com.warehouse.wes.network-inventory-planning.transfer.TransferPlanApproved"
	svcTypeAllocation = "com.warehouse.wes.network-inventory-planning.transfer.TransferAllocationRequested"
	svcTypeRelease    = "com.warehouse.wes.network-inventory-planning.transfer.TransferAllocationReleaseRequested"
	svcTypeDemand     = "com.warehouse.wes.network-inventory-planning.workdemand.WorkDemandReleased"
	svcTypeAdvanced   = "com.warehouse.wes.network-inventory-planning.saga.TransferStateAdvanced"
)

// svcWire is one published message as a consumer sees it.
type svcWire struct{ Type, Subject string }

// svcWirePublisher encodes every event with the production encoders and records the decoded
// CloudEvents envelope.
type svcWirePublisher struct {
	t        *rapid.T
	encoders []outboundkafka.Encoder
	wire     []svcWire
}

func (p *svcWirePublisher) Publish(ctx context.Context, events ...transfer.DomainEvent) error {
	for _, e := range events {
		var n int
		for _, enc := range p.encoders {
			msgs, err := enc.Encode(ctx, e)
			if err != nil {
				p.t.Fatalf("encode %s: %v", e.EventName(), err)
			}
			for _, msg := range msgs {
				ce, err := cloudevents.Decode(msg.Value)
				if err != nil {
					p.t.Fatalf("%s is not a CloudEvent: %v", e.EventName(), err)
				}
				p.wire = append(p.wire, svcWire{Type: ce.Type(), Subject: ce.Subject()})
				n++
			}
		}
		if n != 1 {
			p.t.Fatalf("%s encoded to %d messages, want exactly 1", e.EventName(), n)
		}
	}
	return nil
}

// svcTransfer is the model of one stored transfer.
type svcTransfer struct {
	id       transfer.TransferID
	qty      int
	state    transfer.TransferState
	picked   int
	withheld bool
	reserved string // reservation id, "" when none is held
}

// svcRequest is the part of an approval the idempotency check compares.
type svcRequest struct {
	qty    int
	policy string
	asOf   time.Time
	reason string
}

type svcModel struct {
	store     *memory.TransferStore
	pub       *svcWirePublisher
	clock     time.Time
	dispatch  bool // the dispatch work leg is configured
	transfers []*svcTransfer
	keys      map[string]svcKeyed
	last      svcApproval // the previous approval request, for retry
	cov       *modelCoverage
}

type svcKeyed struct {
	id  transfer.TransferID
	req svcRequest
}

type svcApproval struct {
	key string
	req svcRequest
}

func (m *svcModel) now() func() time.Time { return func() time.Time { return m.clock } }

func (m *svcModel) tick(t *rapid.T) {
	m.clock = m.clock.Add(time.Duration(rapid.IntRange(0, 30).Draw(t, "dtSec")) * time.Second)
}

func (m *svcModel) release() WorkReleaseConfig {
	cfg := testReleaseConfig()
	if !m.dispatch {
		cfg.DispatchPathID = ""
	}
	return cfg
}

// svcExpect is the model's prediction for one use-case call.
type svcExpect struct {
	err     error // sentinel the error must match; nil = success
	illegal bool  // a *transfer.IllegalTransitionError
	wire    []svcWire
	apply   func()
}

// do runs exec, checks its error and the messages it published against exp, applies the
// model update on success, and compares the whole store with the model.
func (m *svcModel) do(t *rapid.T, name string, exp svcExpect, exec func() error) {
	before := len(m.pub.wire)
	err := exec()
	var illegal *transfer.IllegalTransitionError
	switch {
	case exp.illegal && !errors.As(err, &illegal):
		t.Fatalf("%s: got %v, want an IllegalTransitionError", name, err)
	case exp.err != nil && !errors.Is(err, exp.err):
		t.Fatalf("%s: got %v, want %v", name, err, exp.err)
	case !exp.illegal && exp.err == nil && err != nil:
		t.Fatalf("%s: unexpected %v", name, err)
	}
	if got := m.pub.wire[before:]; !reflect.DeepEqual(got, exp.wire) && (len(got) > 0 || len(exp.wire) > 0) {
		t.Fatalf("%s published %+v, model %+v", name, got, exp.wire)
	}
	if exp.apply != nil {
		exp.apply()
		m.cov.ran("ok:" + name)
	}
	m.compareStore(t, name)
}

// compareStore loads every modelled transfer and compares it; the version always equals the
// audit length (the delta TransferStateAdvanced is derived from).
func (m *svcModel) compareStore(t *rapid.T, after string) {
	for _, w := range m.transfers {
		got, err := m.store.Load(context.Background(), w.id)
		if err != nil {
			t.Fatalf("after %s: load %s: %v", after, w.id, err)
		}
		view := svcTransfer{id: got.ID(), qty: got.Quantity(), state: got.State(), picked: got.PickedQuantity(),
			withheld: got.DispatchWithheld(), reserved: got.ReservationID()}
		if view != *w || got.Version() != int64(len(got.Audit())) {
			t.Fatalf("after %s: stored %+v (version %d, %d audit entries), model %+v", after, view, got.Version(), len(got.Audit()), *w)
		}
	}
}

// target draws a modelled transfer, or (one draw in eight, or when there is none) an unknown id.
func (m *svcModel) target(t *rapid.T) *svcTransfer {
	if len(m.transfers) == 0 || rapid.IntRange(0, 7).Draw(t, "unknown") == 0 {
		return &svcTransfer{id: "trf-unknown", state: "absent"}
	}
	return m.transfers[rapid.IntRange(0, len(m.transfers)-1).Draw(t, "transfer")]
}

// predict is the verdict of a fact use case: unknown transfer, illegal state, refused payload
// (refuse), or accepted with the given messages.
func (m *svcModel) predict(w *svcTransfer, from transfer.TransferState, refuse error, wire []svcWire, apply func()) svcExpect {
	switch {
	case w.state == "absent":
		return svcExpect{err: transfer.ErrTransferNotFound}
	case w.state != from:
		return svcExpect{illegal: true}
	case refuse != nil:
		return svcExpect{err: refuse}
	}
	return svcExpect{wire: wire, apply: apply}
}

func svcAdvanced(id transfer.TransferID) svcWire { return svcWire{svcTypeAdvanced, string(id)} }

func (m *svcModel) check(t *rapid.T) {
	m.compareStore(t, "check")
	ids := map[transfer.TransferID]bool{}
	for _, w := range m.transfers {
		if ids[w.id] {
			t.Fatalf("transfer id %s minted twice", w.id)
		}
		ids[w.id] = true
	}
	withheld, err := m.store.ListDispatchWithheld(context.Background(), 1000)
	if err != nil {
		t.Fatalf("list withheld: %v", err)
	}
	if want := m.withheldIDs(); !slices.Equal(svcSorted(withheld), want) {
		t.Fatalf("withheld transfers %v, model %v", withheld, want)
	}
}

func (m *svcModel) withheldIDs() []transfer.TransferID {
	var out []transfer.TransferID
	for _, w := range m.transfers {
		if w.withheld {
			out = append(out, w.id)
		}
	}
	return svcSorted(out)
}

func svcSorted(ids []transfer.TransferID) []transfer.TransferID {
	out := append([]transfer.TransferID(nil), ids...)
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	if len(out) == 0 {
		return nil
	}
	return out
}

func (m *svcModel) state() string {
	if len(m.transfers) == 0 {
		return "empty"
	}
	return string(m.transfers[len(m.transfers)-1].state)
}

// advance drives the newest transfer one legal step down the happy path (or approves a new
// one), so the deep states are reached at rapid's default 100 checks.
func (m *svcModel) advance(t *rapid.T) {
	if len(m.transfers) == 0 {
		m.approve(t)
		return
	}
	w := m.transfers[len(m.transfers)-1]
	switch w.state {
	case transfer.StateAllocating:
		svcPick(t, "allocatingNext", func() { m.allocateOne(t, w, true) }, func() { m.allocateOne(t, w, true) }, func() { m.rejectOne(t, w) })
	case transfer.StateAllocated:
		svcPick(t, "allocatedNext", func() { m.pickOne(t, w, true) }, func() { m.pickOne(t, w, true) }, func() { m.cancelOne(t, w, "operator asked") })
	case transfer.StatePicked:
		svcPick(t, "pickedNext", func() { m.dispatchOne(t, w) }, func() { m.sweep(t) }, func() { m.configure(t) })
	case transfer.StateInTransit:
		m.arriveOne(t, w, rapid.Bool().Draw(t, "staged"))
	case transfer.StateArrived:
		m.stowOne(t, w, true)
	case transfer.StateReleasing:
		svcPick(t, "releasingNext", func() { m.releasedOne(t, w, true) }, func() { m.cancelOne(t, w, "operator asked again") })
	default:
		m.approve(t)
	}
}

func svcPick(t *rapid.T, label string, steps ...func()) {
	steps[rapid.IntRange(0, len(steps)-1).Draw(t, label)]()
}

func runServiceModel(t *rapid.T, cov *modelCoverage) {
	m := &svcModel{
		store: memory.NewTransferStore(), clock: approveNow, dispatch: rapid.Bool().Draw(t, "dispatchConfigured"),
		keys: map[string]svcKeyed{}, cov: cov,
		pub: &svcWirePublisher{t: t, encoders: []outboundkafka.Encoder{outboundkafka.NewTransferEncoder(), outboundkafka.NewAnalyticsEncoder()}},
	}
	cov.repeat(t, map[string]func(*rapid.T){
		"approve": m.approve, "retry": m.retry, "allocate": m.allocate, "reject": m.reject, "pick": m.pick,
		"dispatch": m.dispatched, "arrive": m.arrive, "stow": m.stow, "cancel": m.cancel, "released": m.released,
		"sweep": m.sweep, "configure": m.configure, "advance": m.advance, "advance2": m.advance, "advance3": m.advance,
	}, m.check, m.state)
}

// TestTransferServiceModelProp: the saga use cases over the in-memory store against the model.
// An approval with a new Idempotency-Key mints a fresh transfer in ALLOCATING and publishes
// exactly TransferPlanApproved, TransferAllocationRequested and four TransferStateAdvanced; the
// same key with the same request answers the same transfer, Replayed, and publishes nothing;
// the same key with another request is ErrIdempotencyConflict and publishes nothing. Every
// fact moves exactly the transfer it names, publishes exactly the predicted messages (type and
// subject on the decoded CloudEvent), and a redelivered or out-of-order fact is an illegal
// transition that publishes nothing and changes nothing.
func TestTransferServiceModelProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) { runServiceModel(t, nil) })
}

// TestTransferServiceModelPropCoverage: every use case ran and was accepted at least once,
// replay and conflict both happened, and every state was reached (three pooled runs).
func TestTransferServiceModelPropCoverage(t *testing.T) {
	cov := newModelCoverage()
	for range 3 {
		rapid.Check(t, func(t *rapid.T) { runServiceModel(t, cov) })
	}
	labels := []string{"replayed", "conflict", "withheld", "swept"}
	for _, s := range []transfer.TransferState{transfer.StateAllocated, transfer.StateReleasing, transfer.StatePicked,
		transfer.StateInTransit, transfer.StateArrived, transfer.StateReceived, transfer.StateUnfulfillable, transfer.StateCancelled} {
		labels = append(labels, string(s))
	}
	for _, c := range []string{"approve", "allocate", "reject", "pick", "dispatch", "arrive", "stow", "cancel", "release", "released"} {
		labels = append(labels, "ok:"+c)
	}
	cov.require(t, labels...)
}
