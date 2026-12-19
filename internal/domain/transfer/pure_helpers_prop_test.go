package transfer

import (
	"cmp"
	"errors"
	"slices"
	"testing"
	"time"

	"pgregory.net/rapid"
)

// Stateless properties (Hughes kinds) for the pure helpers of the transfer package that the
// model tests do not reach: the planner's total order (reference oracle), position and
// deficit arithmetic (metamorphic), the persisted case-rounding report (round trip), the
// stuck threshold lookup (postcondition) and the approval headroom boundary.

func bpProposal(t *rapid.T, label string) Proposal {
	return Proposal{
		Origin:      rapid.SampledFrom([]SiteID{"W1", "W2"}).Draw(t, label+"Origin"),
		Destination: rapid.SampledFrom([]SiteID{"W1", "W2", "W3"}).Draw(t, label+"Destination"),
		SKU:         rapid.SampledFrom([]SKU{"A", "B"}).Draw(t, label+"SKU"),
		ScoreBreakdown: ScoreBreakdown{
			PriorityBenefit: rapid.IntRange(0, 3).Draw(t, label+"Benefit"),
			HandlingPenalty: rapid.IntRange(0, 1).Draw(t, label+"Handling"),
		},
	}
}

// bpReferenceCompare is the documented order written as a plain tuple comparison: score
// descending, then SKU, origin and destination ascending.
func bpReferenceCompare(a, b Proposal) int {
	sa := a.ScoreBreakdown.PriorityBenefit - a.ScoreBreakdown.HandlingPenalty - a.ScoreBreakdown.LeadTimePenalty
	sb := b.ScoreBreakdown.PriorityBenefit - b.ScoreBreakdown.HandlingPenalty - b.ScoreBreakdown.LeadTimePenalty
	if c := cmp.Compare(sb, sa); c != 0 {
		return c
	}
	if c := cmp.Compare(a.SKU, b.SKU); c != 0 {
		return c
	}
	if c := cmp.Compare(a.Origin, b.Origin); c != 0 {
		return c
	}
	return cmp.Compare(a.Destination, b.Destination)
}

type bpKey struct {
	score               int
	sku                 SKU
	origin, destination SiteID
}

func bpKeys(ps []Proposal) []bpKey {
	out := make([]bpKey, len(ps))
	for i, p := range ps {
		out[i] = bpKey{p.Score(), p.SKU, p.Origin, p.Destination}
	}
	return out
}

// TestProposalOrderMatchesReferenceProp: lessProposal (scheduled planner) and sortProposals
// (advisory planner) both agree with the reference tuple order on every pair and every list,
// ties on any prefix of the key included.
func TestProposalOrderMatchesReferenceProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		a, b := bpProposal(t, "a"), bpProposal(t, "b")
		if got, want := lessProposal(a, b), bpReferenceCompare(a, b) < 0; got != want {
			t.Fatalf("lessProposal(%+v, %+v) = %v, reference %v", a, b, got, want)
		}
		ps := rapid.SliceOfN(rapid.Custom(func(t *rapid.T) Proposal { return bpProposal(t, "p") }), 0, 8).Draw(t, "proposals")
		want := slices.Clone(ps)
		slices.SortStableFunc(want, bpReferenceCompare)
		got := slices.Clone(ps)
		sortProposals(got)
		if !slices.Equal(bpKeys(got), bpKeys(want)) {
			t.Fatalf("sortProposals = %+v, reference %+v", bpKeys(got), bpKeys(want))
		}
	})
}

// TestPositionUsableAndDeficitProp: Usable moves one for one with available stock and against
// customer reservations and committed outbound; Deficit is never negative and is exactly
// the shortfall to target stock once usable stock and confirmed inbound are counted.
func TestPositionUsableAndDeficitProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		p := Position{
			Available: rapid.IntRange(0, 500).Draw(t, "available"), CustomerReservations: rapid.IntRange(0, 100).Draw(t, "reserved"),
			CommittedOutbound: rapid.IntRange(0, 100).Draw(t, "committed"), ConfirmedInbound: rapid.IntRange(0, 100).Draw(t, "inbound"),
		}
		k := rapid.IntRange(1, 50).Draw(t, "k")
		more, reserved, committed := p, p, p
		more.Available += k
		reserved.CustomerReservations += k
		committed.CommittedOutbound += k
		if more.Usable() != p.Usable()+k || reserved.Usable() != p.Usable()-k || committed.Usable() != p.Usable()-k {
			t.Fatalf("Usable not linear: base %d, +available %d, +reserved %d, +committed %d (k=%d)",
				p.Usable(), more.Usable(), reserved.Usable(), committed.Usable(), k)
		}
		if p.Usable() != p.Available-p.CustomerReservations-p.CommittedOutbound {
			t.Fatalf("Usable(%+v) = %d", p, p.Usable())
		}
		target := rapid.IntRange(0, 700).Draw(t, "target")
		want := max(0, target-p.Usable()-p.ConfirmedInbound)
		if got := (Policy{TargetStock: target}).Deficit(p); got != want {
			t.Fatalf("Deficit(target %d, %+v) = %d, want %d", target, p, got, want)
		}
	})
}

// TestRestoreCaseRoundingRoundTripProp: the report rebuilt from the two persisted values and
// the transfer quantity is exactly the report RoundToCases produced, and it is consistent.
func TestRestoreCaseRoundingRoundTripProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		units := rapid.IntRange(2, 24).Draw(t, "units")
		r, ok := RoundToCases(rapid.IntRange(1, 1000).Draw(t, "requested"), units, rapid.IntRange(units, 2000).Draw(t, "available"))
		if !ok {
			t.Fatalf("RoundToCases refused a source of at least one case")
		}
		got := RestoreCaseRounding(r.CaseMultiple, r.RequestedEaches, r.RoundedEaches)
		if got == nil || *got != r || got.check(r.RoundedEaches) != nil {
			t.Fatalf("RestoreCaseRounding(%d, %d, %d) = %+v, want %+v", r.CaseMultiple, r.RequestedEaches, r.RoundedEaches, got, r)
		}
	})
}

// TestStuckThresholdForProp: a positive per-state override wins; a missing, zero or negative
// one falls back to DefaultStuckThreshold.
func TestStuckThresholdForProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		state := rapid.SampledFrom(AllStates()).Draw(t, "state")
		override := time.Duration(rapid.IntRange(-2, 3).Draw(t, "overrideMin")) * time.Minute
		th := StuckThresholds{}
		if rapid.Bool().Draw(t, "hasOverride") {
			th[state] = override
		}
		want := DefaultStuckThreshold
		if d, ok := th[state]; ok && d >= time.Minute {
			want = d
		}
		if got := th.ThresholdFor(state); got != want {
			t.Fatalf("ThresholdFor(%s) with %v = %s, want %s", state, th, got, want)
		}
	})
}

// TestStuckEvaluateBoundaryProp: the stuck verdict at the exact threshold boundary, which the
// wide uniform draw of TestStuckEvaluateProp reaches only by chance: a non-terminal transfer one
// nanosecond short of its threshold, or exactly at it, is not stuck; one nanosecond past it is.
func TestStuckEvaluateBoundaryProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		now := time.Date(2026, 10, 12, 12, 0, 0, 0, time.UTC)
		state := rapid.SampledFrom(NonTerminalStates()).Draw(t, "state")
		th := StuckThresholds{}
		if rapid.Bool().Draw(t, "override") {
			th[state] = time.Duration(rapid.IntRange(1, 7200).Draw(t, "thresholdSec")) * time.Second
		}
		threshold := th.ThresholdFor(state)
		delta := time.Duration(rapid.IntRange(-1, 1).Draw(t, "deltaNs"))
		got := StuckCheck{Thresholds: th}.Evaluate([]StuckView{{ID: "trf-b", State: state, UpdatedAt: now.Add(-threshold - delta)}}, now)
		if (len(got) == 1) != (delta > 0) {
			t.Fatalf("%s at threshold %s %+dns: got %+v", state, threshold, delta, got)
		}
	})
}

// TestValidateApprovalHeadroomBoundaryProp: the origin (capacity 500, in-window demand 40)
// can send exactly up to its headroom of 460: a transfer of exactly 460 passes, 461 is
// refused as incomplete facts; any extra origin demand moves the boundary one for one.
func TestValidateApprovalHeadroomBoundaryProp(tt *testing.T) {
	rapid.Check(tt, func(t *rapid.T) {
		snap := approvalSnapshot(tt)
		extra := rapid.IntRange(0, 100).Draw(t, "extraOriginDemand")
		snap.DemandBySiteSKU["WH1\x00SKU-9"] = extra
		in := approvalInput()
		room := 500 - 40 - extra
		in.Quantity = room + rapid.IntRange(-2, 2).Draw(t, "offset")
		err := ValidateApproval(in, ApprovalFacts{Snapshot: snap, MaxStaleness: 10 * time.Minute})
		if refused := errors.Is(err, ErrFactsIncomplete); refused != (in.Quantity > room) || (err != nil && !refused) {
			t.Fatalf("quantity %d against headroom %d: %v", in.Quantity, room, err)
		}
		if got, ok := OriginHeadroom(snap, "WH1"); !ok || got != room {
			t.Fatalf("OriginHeadroom = %d, %v; want %d", got, ok, room)
		}
	})
}
