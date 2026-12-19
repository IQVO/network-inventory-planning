package transfer

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"pgregory.net/rapid"
)

// The catalogue model test (STANDARD section 2): one Rebalance Policy entry and one Transfer
// Lane entry (ADR 0015) driven through New and Revise against a model that only remembers
// the stored value, its revision and its last change time. Every draw is a valid entry with
// at most ONE injected fault from the documented refusal list, so the model knows the verdict
// without re-implementing Validate. A refused or no-op Revise must hand back the stored entry
// untouched; an accepted one bumps the revision by exactly one and stamps the UTC time.

type cmModel struct {
	clock  time.Time
	policy *RebalancePolicy // nil until created; the store's copy
	wantP  RebalancePolicy  // the model's prediction
	lane   *TransferLane
	wantL  TransferLane
	good   bool
	cov    *modelCoverage
}

var cmPolicyFaults = []string{"version", "site", "sku", "negSafety", "negTarget", "targetBelowSafety", "negPriority"}

var cmLaneFaults = []string{"origin", "destination", "sameSites", "negLead", "negCost"}

func (m *cmModel) now(t *rapid.T) time.Time {
	m.clock = m.clock.Add(time.Duration(rapid.IntRange(0, 3600).Draw(t, "dtSec")) * time.Second)
	return m.clock.In(rapid.SampledFrom(smZones).Draw(t, "zone"))
}

func (m *cmModel) fault(t *rapid.T, label string, faults []string) string {
	if m.good || rapid.Bool().Draw(t, label+"Good") {
		return ""
	}
	return rapid.SampledFrom(faults).Draw(t, label)
}

// cmPolicy draws a valid policy for key (site, sku), boundaries included: zero safety stock,
// target equal to safety stock, zero priority.
func cmPolicy(t *rapid.T, site SiteID, sku SKU) Policy {
	safety := rapid.OneOf(rapid.Just(0), rapid.IntRange(0, 50)).Draw(t, "safety")
	return Policy{
		Version: rapid.SampledFrom([]string{"pv-1", "pv-2", " pv-3 "}).Draw(t, "version"), Site: site, SKU: sku,
		SafetyStock: safety, TargetStock: safety + rapid.OneOf(rapid.Just(0), rapid.IntRange(0, 50)).Draw(t, "headroom"),
		UnitPriority: rapid.IntRange(0, 3).Draw(t, "priority"),
	}
}

func cmBreakPolicy(p *Policy, fault string) {
	switch fault {
	case "version":
		p.Version = " "
	case "site":
		p.Site = "\t"
	case "sku":
		p.SKU = ""
	case "negSafety":
		p.SafetyStock = -1
	case "negTarget":
		p.SafetyStock, p.TargetStock = 0, -1
	case "targetBelowSafety":
		p.SafetyStock = p.TargetStock + 1
	case "negPriority":
		p.UnitPriority = -1
	}
}

func cmLane(t *rapid.T, origin, destination SiteID) Lane {
	return Lane{
		Origin: origin, Destination: destination,
		LeadTime:         time.Duration(rapid.OneOf(rapid.Just(0), rapid.IntRange(0, 72)).Draw(t, "leadHours")) * time.Hour,
		UnitHandlingCost: rapid.OneOf(rapid.Just(0), rapid.IntRange(0, 9)).Draw(t, "cost"),
		Enabled:          rapid.Bool().Draw(t, "enabled"),
	}
}

func cmBreakLane(l *Lane, fault string) {
	switch fault {
	case "origin":
		l.Origin = " "
	case "destination":
		l.Destination = ""
	case "sameSites":
		l.Destination = l.Origin
	case "negLead":
		l.LeadTime = -time.Nanosecond
	case "negCost":
		l.UnitHandlingCost = -1
	}
}

// cmVerdict checks err against the model's prediction: wantErr names an expected refusal.
func cmVerdict(t *rapid.T, name string, err error, wantErr bool) {
	switch {
	case wantErr && !errors.Is(err, ErrInvalidCatalogueEntry):
		t.Fatalf("%s: got %v, want ErrInvalidCatalogueEntry", name, err)
	case !wantErr && err != nil:
		t.Fatalf("%s: unexpected %v", name, err)
	}
}

func (m *cmModel) createPolicy(t *rapid.T) {
	now := m.now(t)
	p := cmPolicy(t, "WH2", "SKU-1")
	fault := m.fault(t, "policyFault", cmPolicyFaults)
	cmBreakPolicy(&p, fault)
	got, err := NewRebalancePolicy(p, now)
	cmVerdict(t, "NewRebalancePolicy", err, fault != "")
	want := RebalancePolicy{}
	if fault == "" {
		want = RebalancePolicy{Policy: p, Revision: 1, UpdatedAt: now.UTC()}
		if m.policy == nil {
			m.policy, m.wantP = &got, want
			m.cov.ran("ok:createPolicy")
		}
	}
	if got != want {
		t.Fatalf("NewRebalancePolicy(%+v) = %+v, want %+v", p, got, want)
	}
}

// revisePolicy sends an identical, changed, re-keyed or invalid next policy.
func (m *cmModel) revisePolicy(t *rapid.T) {
	if m.policy == nil {
		return
	}
	now := m.now(t)
	next := cmPolicy(t, "WH2", "SKU-1")
	kind := rapid.SampledFrom([]string{"same", "changed", "changed", "rekeySite", "rekeySKU", "invalid"}).Draw(t, "reviseKind")
	if m.good {
		kind = "changed"
	}
	switch kind {
	case "same":
		next = m.wantP.Policy
	case "rekeySite":
		next.Site = "WH3"
	case "rekeySKU":
		next.SKU = "SKU-2"
	case "invalid":
		cmBreakPolicy(&next, rapid.SampledFrom(cmPolicyFaults).Draw(t, "reviseFault"))
	}
	got, changed, err := m.policy.Revise(next, now)
	refused := kind != "same" && kind != "changed"
	cmVerdict(t, "RebalancePolicy.Revise "+kind, err, refused)
	wantChanged := !refused && next != m.wantP.Policy
	if wantChanged {
		m.wantP = RebalancePolicy{Policy: next, Revision: m.wantP.Revision + 1, UpdatedAt: now.UTC()}
		m.cov.ran("ok:revisePolicy:changed")
	} else if !refused {
		m.cov.ran("ok:revisePolicy:same")
	}
	if changed != wantChanged || got != m.wantP {
		t.Fatalf("Revise(%s %+v) = %+v changed=%v, want %+v changed=%v", kind, next, got, changed, m.wantP, wantChanged)
	}
	m.policy = &got
}

func (m *cmModel) createLane(t *rapid.T) {
	now := m.now(t)
	l := cmLane(t, "WH1", "WH2")
	fault := m.fault(t, "laneFault", cmLaneFaults)
	cmBreakLane(&l, fault)
	got, err := NewTransferLane(l, now)
	cmVerdict(t, "NewTransferLane", err, fault != "")
	want := TransferLane{}
	if fault == "" {
		want = TransferLane{Lane: l, Revision: 1, UpdatedAt: now.UTC()}
		if m.lane == nil {
			m.lane, m.wantL = &got, want
			m.cov.ran("ok:createLane")
		}
	}
	if got != want {
		t.Fatalf("NewTransferLane(%+v) = %+v, want %+v", l, got, want)
	}
}

// nextLane builds the revision a reviseLane kind sends: the stored lane, a fresh valid lane
// with the same key, a re-keyed or reversed lane, or an invalid one.
func (m *cmModel) nextLane(t *rapid.T, kind string) Lane {
	next := cmLane(t, "WH1", "WH2")
	switch kind {
	case "same":
		next = m.wantL.Lane
	case "rekeyOrigin":
		next.Origin = "WH3"
	case "rekeyDestination":
		next.Destination = "WH3"
	case "reverse":
		next.Origin, next.Destination = next.Destination, next.Origin
	case "invalid":
		cmBreakLane(&next, rapid.SampledFrom(cmLaneFaults).Draw(t, "reviseFault"))
	}
	return next
}

func (m *cmModel) reviseLane(t *rapid.T) {
	if m.lane == nil {
		return
	}
	now := m.now(t)
	kind := rapid.SampledFrom([]string{"same", "changed", "changed", "rekeyOrigin", "rekeyDestination", "reverse", "invalid"}).Draw(t, "reviseKind")
	if m.good {
		kind = "changed"
	}
	next := m.nextLane(t, kind)
	got, changed, err := m.lane.Revise(next, now)
	refused := kind != "same" && kind != "changed"
	cmVerdict(t, "TransferLane.Revise "+kind, err, refused)
	wantChanged := !refused && next != m.wantL.Lane
	if wantChanged {
		m.wantL = TransferLane{Lane: next, Revision: m.wantL.Revision + 1, UpdatedAt: now.UTC()}
		m.cov.ran("ok:reviseLane:changed")
	} else if !refused {
		m.cov.ran("ok:reviseLane:same")
	}
	if changed != wantChanged || got != m.wantL {
		t.Fatalf("Revise(%s %+v) = %+v changed=%v, want %+v changed=%v", kind, next, got, changed, m.wantL, wantChanged)
	}
	m.lane = &got
}

// check: the stored entries equal the model, are valid, and their revision counts the
// accepted changes (>= 1 once created).
func (m *cmModel) check(t *rapid.T) {
	if m.policy != nil && (*m.policy != m.wantP || m.policy.Policy.Validate() != nil || m.policy.Revision < 1) {
		t.Fatalf("stored policy %+v, model %+v", *m.policy, m.wantP)
	}
	if m.lane != nil && (*m.lane != m.wantL || m.lane.Lane.Validate() != nil || m.lane.Revision < 1) {
		t.Fatalf("stored lane %+v, model %+v", *m.lane, m.wantL)
	}
}

func (m *cmModel) advance(t *rapid.T) {
	m.good = true
	defer func() { m.good = false }()
	smPick(t, "catalogueNext", m.createPolicy, m.revisePolicy, m.createLane, m.reviseLane)
}

func (m *cmModel) state() string {
	return fmt.Sprintf("policy:%s lane:%s", cmStage(m.policy == nil, m.wantP.Revision), cmStage(m.lane == nil, m.wantL.Revision))
}

func cmStage(absent bool, revision int64) string {
	switch {
	case absent:
		return "none"
	case revision == 1:
		return "created"
	default:
		return "revised"
	}
}

func runCatalogueModel(t *rapid.T, cov *modelCoverage) {
	m := &cmModel{cov: cov, clock: time.Unix(rapid.Int64Range(1_000_000_000, 2_000_000_000).Draw(t, "epoch"), 0).UTC()}
	cov.repeat(t, map[string]func(*rapid.T){
		"createPolicy": m.createPolicy, "revisePolicy": m.revisePolicy, "createLane": m.createLane, "reviseLane": m.reviseLane,
		"advance": m.advance,
	}, m.check, m.state)
}

// TestCatalogueEntriesModelProp: Rebalance Policy and Transfer Lane entries against their
// model. New accepts exactly the valid entries (revision 1, UTC time); Revise refuses an
// invalid or re-keyed entry and returns the stored one untouched, treats an identical entry
// as a no-op, and otherwise bumps the revision by one with the new value and time.
func TestCatalogueEntriesModelProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) { runCatalogueModel(t, nil) })
}

// TestCatalogueEntriesModelPropCoverage: every action ran, both entries reached "revised",
// and every outcome (create, changed and identical revisions) happened.
func TestCatalogueEntriesModelPropCoverage(t *testing.T) {
	cov := newModelCoverage()
	rapid.Check(t, func(t *rapid.T) { runCatalogueModel(t, cov) })
	cov.require(t, "policy:revised lane:revised", "ok:createPolicy", "ok:createLane",
		"ok:revisePolicy:changed", "ok:revisePolicy:same", "ok:reviseLane:changed", "ok:reviseLane:same")
}
