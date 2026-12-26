package transfer_test

import (
	"errors"
	"math"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/network-inventory-planning/internal/domain/transfer"
)

var proposalNow = time.Date(2026, 10, 6, 15, 0, 0, 0, time.UTC)

func alternating(days, odd, even int) []int {
	out := make([]int, days)
	for i := range out {
		out[i] = odd
		if i%2 == 1 {
			out[i] = even
		}
	}
	return out
}

func params() transfer.ProposalParams {
	return transfer.ProposalParams{ServiceTarget: 0.95, ReviewPeriodDays: 1}
}

func TestComputePolicyWorkedExample(t *testing.T) {
	c, skip := transfer.ComputePolicy(alternating(28, 12, 8), 48*time.Hour, true, params())
	if skip != "" {
		t.Fatalf("skipped: %s", skip)
	}
	if c.Days != 28 || c.DemandDays != 28 || c.MeanDailyDemand != 10 || c.LeadTimeDays != 2 || c.ReviewPeriodDays != 1 || c.Z != 1.6449 {
		t.Fatalf("inputs: %+v", c)
	}
	if want := 2 * math.Sqrt(28.0/27.0); math.Abs(c.StdDevDaily-want) > 1e-12 {
		t.Errorf("sigma = %v, want the sample deviation %v", c.StdDevDaily, want)
	}
	if c.SafetyStock != 6 || c.TargetStock != 36 {
		t.Errorf("safety/target = %d/%d, want 6/36", c.SafetyStock, c.TargetStock)
	}
}

func TestComputePolicyServiceTargets(t *testing.T) {
	for target, z := range map[float64]float64{0.90: 1.2816, 0.95: 1.6449, 0.975: 1.9600, 0.99: 2.3263} {
		p := params()
		p.ServiceTarget = target
		if err := p.Validate(); err != nil {
			t.Errorf("%v: %v", target, err)
		}
		if c, _ := transfer.ComputePolicy(alternating(28, 12, 8), 0, true, p); c.Z != z {
			t.Errorf("z(%v) = %v, want %v", target, c.Z, z)
		}
	}
}

// An exact integer cover must not be rounded up by floating-point noise: a
// mean of 0.25 units a day over 8 days of cover is 2 units.
func TestComputePolicyRounding(t *testing.T) {
	daily := make([]int, 28)
	for i := range 7 {
		daily[i] = 1
	}
	p := params()
	p.ReviewPeriodDays = 8
	c, skip := transfer.ComputePolicy(daily, 0, true, p)
	if skip != "" || c.TargetStock-c.SafetyStock != 2 {
		t.Errorf("cycle stock = %d (skip %q), want 2", c.TargetStock-c.SafetyStock, skip)
	}
}

func TestComputePolicySaturates(t *testing.T) {
	c, _ := transfer.ComputePolicy(alternating(28, math.MaxInt32, 1), 1000*24*time.Hour, true, params())
	if c.SafetyStock != math.MaxInt32 || c.TargetStock != math.MaxInt32 {
		t.Errorf("safety/target = %d/%d, want both saturated", c.SafetyStock, c.TargetStock)
	}
}

func TestComputePolicySkips(t *testing.T) {
	sparse := func(demandDays int) []int {
		daily := make([]int, 28)
		for i := range demandDays {
			daily[i] = 5
		}
		return daily
	}
	cases := []struct {
		name    string
		daily   []int
		hasLane bool
		want    transfer.SkipReason
	}{
		{"27 days", alternating(27, 1, 1), true, transfer.SkipInsufficientHistory},
		{"28 days", alternating(28, 1, 1), true, ""},
		{"history before sparsity", make([]int, 27), false, transfer.SkipInsufficientHistory},
		{"6 demand days", sparse(6), true, transfer.SkipSparseDemand},
		{"7 demand days", sparse(7), true, ""},
		{"sparsity before lane", sparse(6), false, transfer.SkipSparseDemand},
		{"no lane", sparse(7), false, transfer.SkipNoInboundLane},
	}
	for _, tc := range cases {
		c, got := transfer.ComputePolicy(tc.daily, 0, tc.hasLane, params())
		if got != tc.want {
			t.Errorf("%s: skip = %q, want %q", tc.name, got, tc.want)
		}
		if got != "" && (c.SafetyStock != 0 || c.TargetStock != 0) {
			t.Errorf("%s: a skip carries results %+v", tc.name, c)
		}
	}
}

func TestProposalParamsValidate(t *testing.T) {
	ok := func(mutate func(*transfer.ProposalParams)) error {
		p := params()
		mutate(&p)
		return p.Validate()
	}
	for name, mutate := range map[string]func(*transfer.ProposalParams){
		"review 1":   func(p *transfer.ProposalParams) { p.ReviewPeriodDays = 1 },
		"review 365": func(p *transfer.ProposalParams) { p.ReviewPeriodDays = 365 },
		"priority 0": func(p *transfer.ProposalParams) { p.UnitPriority = 0 },
		"priority max": func(p *transfer.ProposalParams) {
			p.UnitPriority = math.MaxInt32
		},
	} {
		if err := ok(mutate); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
	for name, mutate := range map[string]func(*transfer.ProposalParams){
		"target":       func(p *transfer.ProposalParams) { p.ServiceTarget = 0.5 },
		"review 0":     func(p *transfer.ProposalParams) { p.ReviewPeriodDays = 0 },
		"review 366":   func(p *transfer.ProposalParams) { p.ReviewPeriodDays = 366 },
		"priority -1":  func(p *transfer.ProposalParams) { p.UnitPriority = -1 },
		"priority big": func(p *transfer.ProposalParams) { p.UnitPriority = math.MaxInt32 + 1 },
	} {
		if err := ok(mutate); !errors.Is(err, transfer.ErrInvalidPolicyProposalRequest) {
			t.Errorf("%s: err = %v", name, err)
		}
	}
}

func TestDailyDemandWindow(t *testing.T) {
	today := time.Date(2026, 10, 6, 0, 0, 0, 0, time.UTC)
	from, to := transfer.HistoryWindow(proposalNow)
	if !to.Equal(today) || !from.Equal(today.AddDate(0, 0, -56)) {
		t.Fatalf("window = %v..%v", from, to)
	}
	units := map[time.Time]int{today: 9, today.AddDate(0, 0, -1): 3, today.AddDate(0, 0, -56): 4, today.AddDate(0, 0, -57): 8}

	full := transfer.DailyDemand(units, today.AddDate(-1, 0, 0), proposalNow)
	if len(full) != 56 || full[0] != 4 || full[55] != 3 || full[1] != 0 {
		t.Errorf("full window = %d days, %v", len(full), full)
	}
	// The window does not start before the site's first demand day.
	short := transfer.DailyDemand(units, today.AddDate(0, 0, -2).Add(20*time.Hour), proposalNow)
	if len(short) != 2 || short[0] != 0 || short[1] != 3 {
		t.Errorf("short window = %v", short)
	}
	if future := transfer.DailyDemand(units, today.AddDate(0, 0, 3), proposalNow); len(future) != 0 {
		t.Errorf("future first demand = %v", future)
	}
}

func TestLargestInboundLeadTime(t *testing.T) {
	lanes := []transfer.Lane{
		{Origin: "A", Destination: "B", LeadTime: time.Hour, Enabled: true},
		{Origin: "C", Destination: "B", LeadTime: 3 * time.Hour, Enabled: true},
		{Origin: "D", Destination: "B", LeadTime: 9 * time.Hour},
		{Origin: "B", Destination: "A", LeadTime: 7 * time.Hour, Enabled: true},
		{Origin: "A", Destination: "Z", Enabled: true},
	}
	if got, found := transfer.LargestInboundLeadTime(lanes, "B"); !found || got != 3*time.Hour {
		t.Errorf("B = %v %v", got, found)
	}
	if got, found := transfer.LargestInboundLeadTime(lanes, "Z"); !found || got != 0 {
		t.Errorf("zero lead time lane = %v %v", got, found)
	}
	if _, found := transfer.LargestInboundLeadTime(lanes, "C"); found {
		t.Error("C has no inbound lane")
	}
}

func TestPolicyProposalApprovalRules(t *testing.T) {
	p := transfer.PolicyProposal{
		RunID: "ppr-1", Site: "WH2", SKU: "SKU-1", UnitPriority: 4, ExpiresAt: proposalNow,
		Computation: transfer.PolicyComputation{SafetyStock: 6, TargetStock: 36},
	}
	want := transfer.Policy{Version: "computed-ppr-1", Site: "WH2", SKU: "SKU-1", SafetyStock: 6, TargetStock: 36, UnitPriority: 4}
	if got := p.Policy(); got != want {
		t.Errorf("policy = %+v", got)
	}
	if err := p.CheckApprovable(proposalNow.Add(-time.Nanosecond)); err != nil {
		t.Errorf("before expiry: %v", err)
	}
	if err := p.CheckApprovable(proposalNow); !errors.Is(err, transfer.ErrPolicyProposalExpired) {
		t.Errorf("at expiry: %v", err)
	}
	p.ApprovedAt = proposalNow
	if err := p.CheckApprovable(proposalNow); !errors.Is(err, transfer.ErrPolicyProposalAlreadyApproved) {
		t.Errorf("approved: %v", err)
	}
}

func TestComputePolicyProperties(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		daily := rapid.SliceOfN(rapid.IntRange(0, 10_000), 28, 56).Draw(t, "daily")
		lead := time.Duration(rapid.IntRange(0, 24*60).Draw(t, "leadHours")) * time.Hour
		p := params()
		p.ReviewPeriodDays = rapid.IntRange(1, 60).Draw(t, "review")

		c, skip := transfer.ComputePolicy(daily, lead, true, p)
		if skip != "" {
			return
		}
		if c.SafetyStock < 0 || c.TargetStock < c.SafetyStock {
			t.Fatalf("not a valid catalogue policy: %+v", c)
		}
		longer, _ := transfer.ComputePolicy(daily, lead+24*time.Hour, true, p)
		if longer.SafetyStock < c.SafetyStock || longer.TargetStock < c.TargetStock {
			t.Fatalf("a longer lead time lowered stock: %+v then %+v", c, longer)
		}
		higher := p
		higher.ServiceTarget = 0.99
		if h, _ := transfer.ComputePolicy(daily, lead, true, higher); h.SafetyStock < c.SafetyStock {
			t.Fatalf("a higher service target lowered safety stock: %+v then %+v", c, h)
		}
	})
}
