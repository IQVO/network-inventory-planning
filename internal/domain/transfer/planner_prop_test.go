package transfer

import (
	"reflect"
	"slices"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/network-inventory-planning/internal/domain/planning"
)

var (
	pbtSites = []string{"A", "B", "C"}
	pbtSKUs  = []SKU{"s1", "s2"}
	pbtAsOf  = []time.Time{time.Date(2026, 10, 12, 8, 0, 0, 0, time.UTC), time.Date(2026, 10, 12, 8, 1, 0, 0, time.UTC)}
)

// TestRoundToCasesProp: the rounded quantity is a whole number of cases, never above what the
// origin can give, never below one case, and (among the multiples the origin can give) the one
// closest to the request; the remainder is request minus rounded; it fails exactly when the origin
// cannot give one case.
func TestRoundToCasesProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		requested := rapid.IntRange(1, 5000).Draw(t, "requested")
		units := rapid.IntRange(2, 120).Draw(t, "unitsPerPack")
		available := rapid.IntRange(-10, 6000).Draw(t, "available")
		r, ok := RoundToCases(requested, units, available)
		if want := available >= units; ok != want {
			t.Fatalf("ok = %v, want %v (available %d, units %d)", ok, want, available, units)
		}
		if !ok {
			return
		}
		if r.RoundedEaches != r.Cases*units || r.Cases < 1 || r.RoundedEaches > available {
			t.Fatalf("not a whole, available number of cases: %+v (available %d)", r, available)
		}
		if r.RequestedEaches != requested || r.RemainderEaches != requested-r.RoundedEaches || r.CaseMultiple != units {
			t.Fatalf("bookkeeping wrong: %+v", r)
		}
		for k := 1; k*units <= available; k++ {
			if abs(requested-k*units) < abs(requested-r.RoundedEaches) {
				t.Fatalf("%d eaches is closer to %d than the chosen %d", k*units, requested, r.RoundedEaches)
			}
		}
		if err := r.check(r.RoundedEaches); err != nil {
			t.Fatalf("rounding fails its own consistency check: %v", err)
		}
	})
}

func pbtPositions(t *rapid.T) []Position {
	var out []Position
	for _, site := range pbtSites {
		for _, sku := range pbtSKUs {
			if !rapid.Bool().Draw(t, "hasPosition") {
				continue
			}
			out = append(out, Position{
				Site: SiteID(site), SKU: sku, Available: rapid.IntRange(0, 300).Draw(t, "available"),
				CustomerReservations: rapid.IntRange(0, 60).Draw(t, "reserved"), ConfirmedInbound: rapid.IntRange(0, 60).Draw(t, "inbound"),
				CommittedOutbound: rapid.IntRange(0, 60).Draw(t, "outbound"), AsOf: rapid.SampledFrom(append(pbtAsOf, pbtAsOf[0], pbtAsOf[0])).Draw(t, "asOf"),
			})
		}
	}
	return out
}

func pbtPolicies(t *rapid.T) []Policy {
	var out []Policy
	for _, site := range pbtSites {
		for _, sku := range pbtSKUs {
			if !rapid.Bool().Draw(t, "hasPolicy") {
				continue
			}
			out = append(out, Policy{
				Version: "pv-" + site, Site: SiteID(site), SKU: sku, SafetyStock: rapid.IntRange(0, 50).Draw(t, "safety"),
				TargetStock: rapid.IntRange(0, 400).Draw(t, "target"), UnitPriority: rapid.IntRange(0, 20).Draw(t, "priority"),
			})
		}
	}
	return out
}

func pbtLanes(t *rapid.T) []Lane {
	var out []Lane
	for _, origin := range pbtSites {
		for _, dest := range pbtSites {
			if !rapid.Bool().Draw(t, "hasLane") {
				continue
			}
			out = append(out, Lane{
				Origin: SiteID(origin), Destination: SiteID(dest), LeadTime: time.Duration(rapid.IntRange(0, 5).Draw(t, "leadDays")) * 24 * time.Hour,
				UnitHandlingCost: rapid.IntRange(0, 6).Draw(t, "handling"), Enabled: rapid.Bool().Draw(t, "enabled"),
			})
		}
	}
	return out
}

func pbtPermute[T any](t *rapid.T, in []T, label string) []T {
	out := slices.Clone(in)
	for i := len(out) - 1; i > 0; i-- {
		j := rapid.IntRange(0, i).Draw(t, label)
		out[i], out[j] = out[j], out[i]
	}
	return out
}

// pbtExpected is an independent re-derivation of the advisory rule for one lane + destination
// policy without case multiples: quantity = min(origin usable - origin safety stock, deficit),
// proposed only when positive, the origin has a policy and a position, and both positions share the
// same watermark.
func pbtExpected(l Lane, dest Policy, positions []Position, policies []Policy) (int, bool) {
	find := func(site SiteID) (Position, bool) {
		for _, p := range positions {
			if p.Site == site && p.SKU == dest.SKU {
				return p, true
			}
		}
		return Position{}, false
	}
	op, hasOp := find(l.Origin)
	dp, hasDp := find(l.Destination)
	if !hasOp || !hasDp || !op.AsOf.Equal(dp.AsOf) {
		return 0, false
	}
	for _, pol := range policies {
		if pol.Site == l.Origin && pol.SKU == dest.SKU {
			q := min(op.Usable()-pol.SafetyStock, max(dest.TargetStock-(dp.Usable()+dp.ConfirmedInbound), 0))
			if q <= 0 {
				return 0, false
			}
			p := Proposal{Origin: l.Origin, Destination: l.Destination, SKU: dest.SKU, Quantity: q, PolicyVersion: dest.Version, PositionAsOf: op.AsOf,
				ScoreBreakdown: ScoreBreakdown{PriorityBenefit: q * dest.UnitPriority, HandlingPenalty: q * l.UnitHandlingCost, LeadTimePenalty: int(l.LeadTime.Hours() / 24)}}
			return q, p.Valid()
		}
	}
	return 0, false
}

type pbtKey struct {
	origin, dest SiteID
	sku          SKU
}

// pbtWantGenerated applies the rule above to every enabled lane and destination policy.
func pbtWantGenerated(positions []Position, policies []Policy, lanes []Lane) map[pbtKey]int {
	want := map[pbtKey]int{}
	for _, l := range lanes {
		for _, dest := range policies {
			if !l.Enabled || dest.Site != l.Destination {
				continue
			}
			if q, ok := pbtExpected(l, dest, positions, policies); ok {
				want[pbtKey{l.Origin, l.Destination, dest.SKU}] = q
			}
		}
	}
	return want
}

func pbtCheckGenerated(t *rapid.T, got []Proposal, want map[pbtKey]int) {
	if len(got) != len(want) {
		t.Fatalf("got %d proposals, rule admits %d", len(got), len(want))
	}
	for i, p := range got {
		if q, ok := want[pbtKey{p.Origin, p.Destination, p.SKU}]; !ok || q != p.Quantity {
			t.Fatalf("proposal %+v is not what the rule admits (want quantity %d, admitted %v)", p, q, ok)
		}
		if i > 0 && lessProposal(p, got[i-1]) {
			t.Fatalf("proposals out of order at %d: %+v before %+v", i, got[i-1], p)
		}
	}
}

// TestGenerateMatchesTheAdvisoryRuleProp: Generate proposes exactly the (lane, SKU) pairs the rule
// above admits, with exactly that quantity, over enabled lanes only, ordered by descending score
// then SKU, origin, destination; and the answer does not depend on the order of its inputs.
func TestGenerateMatchesTheAdvisoryRuleProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		positions, policies, lanes := pbtPositions(t), pbtPolicies(t), pbtLanes(t)
		got := Planner{}.Generate(positions, policies, lanes)
		pbtCheckGenerated(t, got, pbtWantGenerated(positions, policies, lanes))
		shuffled := Planner{}.Generate(pbtPermute(t, positions, "pos"), pbtPermute(t, policies, "pol"), pbtPermute(t, lanes, "lane"))
		if !reflect.DeepEqual(got, shuffled) {
			t.Fatalf("input order changed the answer:\n%+v\n%+v", got, shuffled)
		}
	})
}

// pbtOrigin returns what the origin of a proposal could give: usable stock minus its safety stock.
func pbtOrigin(p Proposal, positions []Position, policies []Policy) (usable, safety int) {
	for _, pos := range positions {
		if pos.Site == p.Origin && pos.SKU == p.SKU {
			usable = pos.Usable()
		}
	}
	for _, pol := range policies {
		if pol.Site == p.Origin && pol.SKU == p.SKU {
			safety = pol.SafetyStock
		}
	}
	return usable, safety
}

// TestGenerateWithCaseMultiplesStaysWithinTheOriginProp: with case multiples, every proposal is a
// whole number of cases the origin can give (never more than usable - safety stock), consistent
// with its own rounding record, and Valid.
func TestGenerateWithCaseMultiplesStaysWithinTheOriginProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		positions, policies, lanes := pbtPositions(t), pbtPolicies(t), pbtLanes(t)
		multiples := CaseMultiples{"s1": rapid.IntRange(0, 24).Draw(t, "m1"), "s2": rapid.IntRange(0, 24).Draw(t, "m2")}
		planner := Planner{}.WithCaseMultiples(multiples)
		for _, p := range planner.Generate(positions, policies, lanes) {
			usable, safety := pbtOrigin(p, positions, policies)
			units, ok := multiples.Of(p.SKU)
			switch {
			case !p.Valid():
				t.Fatalf("invalid proposal %+v", p)
			case p.Quantity > usable-safety:
				t.Fatalf("proposal %+v takes the origin below its safety stock (usable %d, safety %d)", p, usable, safety)
			case ok != (p.CaseRounding != nil) || (ok && p.Quantity%units != 0):
				t.Fatalf("proposal %+v disagrees with case multiple %d (%v)", p, units, ok)
			}
		}
	})
}

func pbtPlanSnapshot(t *rapid.T) planning.PlanningSnapshot {
	snap := planning.PlanningSnapshot{
		AsOf: pbtAsOf[0], Capabilities: map[string]planning.SiteCapability{}, DemandBySiteSKU: map[string]int{}, CapacityBySite: map[string]planning.PublishedCapacityPlan{},
	}
	for _, site := range pbtSites {
		if !rapid.Bool().Draw(t, "participates") {
			continue
		}
		snap.Capabilities[site] = planning.SiteCapability{
			Site: site, TransferOriginEnabled: rapid.Bool().Draw(t, "origin"), TransferDestinationEnabled: rapid.Bool().Draw(t, "destination"), Revision: 1, AsOf: pbtAsOf[0],
		}
		snap.CapacityBySite[site] = planning.PublishedCapacityPlan{SiteID: site, CapacityOverWindow: float64(rapid.IntRange(0, 600).Draw(t, "capacity"))}
		for _, sku := range pbtSKUs {
			snap.DemandBySiteSKU[site+"\x00"+string(sku)] = rapid.IntRange(0, 200).Draw(t, "demand")
		}
	}
	return snap
}

// pbtCheckPlan holds the scheduled planner's budgets: lanes permitted at both ends, proposals valid
// and ordered, no origin asked for more than its headroom, no (site, SKU) given more than its need.
func pbtCheckPlan(t *rapid.T, snap planning.PlanningSnapshot, policies []Policy, lanes []Lane, got []Proposal) {
	fromOrigin, intoSKU := map[SiteID]int{}, map[pbtKey]int{}
	for i, p := range got {
		oc, dc := snap.Capabilities[string(p.Origin)], snap.Capabilities[string(p.Destination)]
		switch {
		case !p.Valid():
			t.Fatalf("invalid proposal %+v", p)
		case !oc.OriginAllowed() || !dc.DestinationAllowed() || !slices.ContainsFunc(lanes, func(l Lane) bool { return l.Allows(p.Origin, p.Destination) }):
			t.Fatalf("proposal %+v uses a lane its ends do not permit", p)
		case i > 0 && lessProposal(p, got[i-1]):
			t.Fatalf("proposals out of order at %d", i)
		}
		fromOrigin[p.Origin] += p.Quantity
		intoSKU[pbtKey{dest: p.Destination, sku: p.SKU}] += p.Quantity
	}
	for origin, sum := range fromOrigin {
		if room, _ := OriginHeadroom(snap, string(origin)); sum > room {
			t.Fatalf("origin %s gives %d, headroom is %d", origin, sum, room)
		}
	}
	for k, sum := range intoSKU {
		var target int
		for _, pol := range policies {
			if pol.Site == k.dest && pol.SKU == k.sku {
				target = pol.TargetStock
			}
		}
		if limit := min(snap.DemandBySiteSKU[string(k.dest)+"\x00"+string(k.sku)], target); sum > limit {
			t.Fatalf("%s/%s receives %d, need is %d", k.dest, k.sku, sum, limit)
		}
	}
}

// TestPlanFromSnapshotRespectsItsBudgetsProp: without case multiples, the scheduled planner never
// asks an origin for more than its capacity headroom, never moves more into a (site, SKU) than its
// need (demand capped by target stock), only uses lanes whose ends both permit the direction, and
// the result does not depend on input order.
func TestPlanFromSnapshotRespectsItsBudgetsProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		snap, policies, lanes := pbtPlanSnapshot(t), pbtPolicies(t), pbtLanes(t)
		got, rejected := Planner{}.PlanFromSnapshot(snap, policies, lanes)
		if rejected < 0 {
			t.Fatalf("negative rejected count %d", rejected)
		}
		pbtCheckPlan(t, snap, policies, lanes, got)
		shuffled, _ := Planner{}.PlanFromSnapshot(snap, pbtPermute(t, policies, "pol"), pbtPermute(t, lanes, "lane"))
		if !reflect.DeepEqual(got, shuffled) {
			t.Fatalf("input order changed the plan:\n%+v\n%+v", got, shuffled)
		}
	})
}

// TestStuckEvaluateProp: a transfer is reported stuck exactly when its state is non-terminal and
// it has been there strictly longer than that state's threshold; the reported age and threshold
// are the ones that decided it.
func TestStuckEvaluateProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		now := time.Date(2026, 10, 12, 12, 0, 0, 0, time.UTC)
		thresholds := StuckThresholds{}
		for _, s := range AllStates() {
			if rapid.Bool().Draw(t, "hasThreshold") {
				thresholds[s] = time.Duration(rapid.IntRange(-5, 7200).Draw(t, "thresholdSec")) * time.Second
			}
		}
		var views []StuckView
		n := rapid.IntRange(0, 12).Draw(t, "n")
		for i := 0; i < n; i++ {
			views = append(views, StuckView{
				ID: TransferID(string(rune('a' + i))), State: rapid.SampledFrom(AllStates()).Draw(t, "state"),
				UpdatedAt: now.Add(-time.Duration(rapid.IntRange(-100, 400000).Draw(t, "ageSec")) * time.Second),
			})
		}
		got := StuckCheck{Thresholds: thresholds}.Evaluate(views, now)
		byID := map[TransferID]Stuck{}
		for _, s := range got {
			byID[s.TransferID] = s
		}
		for _, v := range views {
			age, threshold := now.Sub(v.UpdatedAt), thresholds.ThresholdFor(v.State)
			s, reported := byID[v.ID]
			if want := !v.State.IsTerminal() && age > threshold; reported != want {
				t.Fatalf("%s %s age %s threshold %s: reported %v, want %v", v.ID, v.State, age, threshold, reported, want)
			}
			if reported && (s.AgeSeconds != int64(age.Seconds()) || s.ThresholdSeconds != int64(threshold.Seconds()) || s.State != v.State) {
				t.Fatalf("report %+v does not carry the deciding age %s / threshold %s", s, age, threshold)
			}
		}
	})
}

// FuzzParseStuckThresholds: never panics; an accepted configuration names only real states with
// positive durations and keeps the defaults for states it does not mention.
func FuzzParseStuckThresholds(f *testing.F) {
	for _, s := range []string{"", "ALLOCATING=30m", "PICKED=1h, IN_TRANSIT=96h,", "BOGUS=1h", "PICKED=-1h", "PICKED", "PICKED=0", "=", ",,", "PICKED=1h=2h"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		got, err := ParseStuckThresholds(raw)
		if err != nil {
			return
		}
		for state, d := range got {
			if !state.Valid() || d <= 0 {
				t.Fatalf("accepted %q with entry %s=%s", raw, state, d)
			}
		}
		for state := range DefaultStuckThresholds() {
			if _, ok := got[state]; !ok {
				t.Fatalf("accepted %q but lost the default for %s", raw, state)
			}
		}
	})
}
