package planning

import (
	"strings"
	"testing"
	"time"

	"pgregory.net/rapid"
)

var pbtNow = time.Date(2026, 10, 12, 12, 0, 0, 0, time.UTC)

const pbtMaxStaleness = 30 * time.Minute

type pbtSiteFacts struct {
	capability *SiteCapability
	plan       *PublishedCapacityPlan
	demands    []SiteSkuDemand
}

func pbtAge(t *rapid.T, label string) time.Time {
	// ages straddle the freshness budget on purpose: below, exactly at, and above it
	secs := rapid.OneOf(rapid.IntRange(0, 3600), rapid.SampledFrom([]int{1799, 1800, 1801})).Draw(t, label)
	return pbtNow.Add(-time.Duration(secs) * time.Second)
}

func pbtDrawSite(t *rapid.T, site string) pbtSiteFacts {
	var f pbtSiteFacts
	if rapid.Bool().Draw(t, "hasCapability") {
		c := SiteCapability{Site: site, TransferOriginEnabled: rapid.Bool().Draw(t, "origin"), TransferDestinationEnabled: true, Revision: 1, AsOf: pbtAge(t, "capAge")}
		f.capability = &c
	}
	windowStart := pbtNow.Add(-time.Hour)
	if rapid.Bool().Draw(t, "hasPlan") {
		p := PublishedCapacityPlan{PlanID: "plan-" + site, SiteID: site, WindowStart: windowStart, WindowEnd: windowStart.Add(4 * time.Hour), PublishedAt: pbtAge(t, "planAge")}
		f.plan = &p
	}
	n := rapid.IntRange(0, 3).Draw(t, "demands")
	for i := 0; i < n; i++ {
		d := SiteSkuDemand{
			SourceOrderID: "o" + site, LineNo: i + 1, Site: site, SKU: rapid.SampledFrom([]string{"s1", "s2"}).Draw(t, "sku"),
			DemandedUnits: rapid.IntRange(0, 50).Draw(t, "units"), DueAt: windowStart.Add(time.Duration(rapid.IntRange(-60, 300).Draw(t, "dueMin")) * time.Minute),
			State: rapid.SampledFrom([]DemandState{DemandActive, DemandActive, DemandRemoved}).Draw(t, "state"), AssignmentVersion: "v1",
		}
		if rapid.Bool().Draw(t, "hasWatermark") {
			d.AsOf = pbtAge(t, "demandAge")
		}
		f.demands = append(f.demands, d)
	}
	return f
}

func (f pbtSiteFacts) fresh(at time.Time) bool { return pbtNow.Sub(at) <= pbtMaxStaleness }

// participates re-derives the fail-closed rule: all three facts, none stale.
func (f pbtSiteFacts) participates() bool {
	if f.capability == nil || f.plan == nil || len(f.demands) == 0 || !f.fresh(f.capability.AsOf) || !f.fresh(f.plan.PublishedAt) {
		return false
	}
	for _, d := range f.demands {
		if !d.AsOf.IsZero() && !f.fresh(d.AsOf) {
			return false
		}
	}
	return true
}

// pbtExpect re-derives, for the participating sites only, the snapshot the rules promise: the
// ACTIVE demand due inside each site's window summed per (site, SKU), and the oldest watermark of
// every fact that was included.
func pbtExpect(sites map[string]pbtSiteFacts, want map[string]bool) (demand map[string]int, oldest time.Time) {
	demand, oldest = map[string]int{}, pbtNow
	for site := range want {
		f := sites[site]
		oldest = pbtMin(pbtMin(oldest, f.capability.AsOf), f.plan.PublishedAt)
		for _, d := range f.demands {
			if d.State != DemandActive || d.DueAt.Before(f.plan.WindowStart) || !d.DueAt.Before(f.plan.WindowEnd) {
				continue
			}
			demand[site+"\x00"+d.SKU] += d.DemandedUnits
			if !d.AsOf.IsZero() {
				oldest = pbtMin(oldest, d.AsOf)
			}
		}
	}
	return demand, oldest
}

func pbtCheckSnapshot(t *rapid.T, snap PlanningSnapshot, sites map[string]pbtSiteFacts, want map[string]bool) {
	if len(snap.Capabilities) != len(want) || len(snap.CapacityBySite) != len(want) {
		t.Fatalf("snapshot sites %v / %v, want %v", snap.Capabilities, snap.CapacityBySite, want)
	}
	for site := range want {
		if _, ok := snap.Capabilities[site]; !ok {
			t.Fatalf("site %s missing from the snapshot", site)
		}
	}
	wantDemand, oldest := pbtExpect(sites, want)
	if len(snap.DemandBySiteSKU) != len(wantDemand) {
		t.Fatalf("demand %v, want %v", snap.DemandBySiteSKU, wantDemand)
	}
	for k, v := range wantDemand {
		if snap.DemandBySiteSKU[k] != v {
			t.Fatalf("demand %q = %d, want %d (all %v)", k, snap.DemandBySiteSKU[k], v, snap.DemandBySiteSKU)
		}
	}
	if !snap.AsOf.Equal(oldest) {
		t.Fatalf("AsOf %s, want the oldest included watermark %s", snap.AsOf, oldest)
	}
	for site, reason := range snap.StaleSites {
		if want[site] || !strings.Contains(reason, "stale") {
			t.Fatalf("site %s listed stale (%q) but participates=%v", site, reason, want[site])
		}
	}
}

func pbtDrawInput(t *rapid.T) (SnapshotInput, map[string]pbtSiteFacts) {
	sites := map[string]pbtSiteFacts{}
	in := SnapshotInput{MaxStaleness: pbtMaxStaleness, Now: func() time.Time { return pbtNow }}
	for _, site := range []string{"A", "B", "C"} {
		f := pbtDrawSite(t, site)
		sites[site] = f
		if f.capability != nil {
			in.Capabilities = append(in.Capabilities, *f.capability)
		}
		if f.plan != nil {
			in.Plans = append(in.Plans, *f.plan)
		}
		in.Demands = append(in.Demands, f.demands...)
	}
	return in, sites
}

// TestBuildSnapshotIsFailClosedProp: a site is in the snapshot exactly when it has a capability, a
// plan and demand facts and none of them is stale (exactly at the budget is fresh); the snapshot
// aggregates exactly the ACTIVE demand due inside the site's window; its AsOf is the oldest included
// watermark; and when no site qualifies it refuses rather than return an empty plan.
func TestBuildSnapshotIsFailClosedProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		in, sites := pbtDrawInput(t)
		snap, err := BuildSnapshot(in)
		want := map[string]bool{}
		for site, f := range sites {
			want[site] = f.participates()
			if !want[site] {
				delete(want, site)
			}
		}
		if len(want) == 0 || len(in.Capabilities) == 0 || len(in.Plans) == 0 || len(in.Demands) == 0 {
			if err == nil {
				t.Fatalf("no site qualifies but BuildSnapshot returned %+v", snap)
			}
			return
		}
		if err != nil {
			t.Fatalf("sites %v qualify but BuildSnapshot refused: %v", want, err)
		}
		pbtCheckSnapshot(t, snap, sites, want)
	})
}

func pbtMin(a, b time.Time) time.Time {
	if b.Before(a) {
		return b
	}
	return a
}
