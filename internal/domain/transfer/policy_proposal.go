package transfer

import (
	"errors"
	"fmt"
	"math"
	"time"
)

// Computed policy proposals (ADR 0028): a single-echelon, demand-variability-only
// computation of safety stock and target stock per site and SKU. Pure: the
// caller supplies the daily demand, the lead time and the request parameters.

const (
	// HistoryWindowDays is the number of complete UTC days read.
	HistoryWindowDays = 56
	// MinHistoryDays is the fewest observed days a computation accepts.
	MinHistoryDays = 28
	// MinDemandDays is the fewest days with demand a computation accepts.
	MinDemandDays = 7
	// ProposalTTL is how long a proposal can still be approved.
	ProposalTTL = 7 * 24 * time.Hour
	// MaxReviewPeriodDays bounds the review period of a run.
	MaxReviewPeriodDays = 365

	day = 24 * time.Hour
	// ceilTolerance absorbs binary floating-point noise, so that an exact
	// integer such as 0.1*30 is not rounded up to the next one.
	ceilTolerance = 1e-9
)

var (
	// ErrInvalidPolicyProposalRequest marks run parameters refused on their face.
	ErrInvalidPolicyProposalRequest = errors.New("transfer: invalid policy proposal request")
	// ErrPolicyProposalAlreadyApproved marks a second approval of one proposal.
	ErrPolicyProposalAlreadyApproved = errors.New("transfer: policy proposal is already approved")
	// ErrPolicyProposalExpired marks an approval at or after the expiry.
	ErrPolicyProposalExpired = errors.New("transfer: policy proposal has expired")
)

// SkipReason says why a site and SKU got no proposal.
type SkipReason string

// The skip reasons, checked in this order.
const (
	SkipInsufficientHistory SkipReason = "insufficient-history"
	SkipSparseDemand        SkipReason = "sparse-demand"
	SkipNoInboundLane       SkipReason = "no-inbound-lane"
)

// zValue returns the one-sided normal quantile of a supported service target.
func zValue(serviceTarget float64) (float64, bool) {
	switch serviceTarget {
	case 0.90:
		return 1.2816, true
	case 0.95:
		return 1.6449, true
	case 0.975:
		return 1.9600, true
	case 0.99:
		return 2.3263, true
	}
	return 0, false
}

// ProposalParams are the request parameters of one computation run.
type ProposalParams struct {
	ServiceTarget    float64
	ReviewPeriodDays int
	// UnitPriority is used only for a site and SKU that has no policy yet.
	UnitPriority int
}

// Validate refuses parameters outside the supported set.
func (p ProposalParams) Validate() error {
	if _, supported := zValue(p.ServiceTarget); !supported {
		return invalidProposalRequest("serviceTarget must be one of 0.90, 0.95, 0.975 or 0.99")
	}
	if p.ReviewPeriodDays < 1 || p.ReviewPeriodDays > MaxReviewPeriodDays {
		return invalidProposalRequest(fmt.Sprintf("reviewPeriodDays must be between 1 and %d", MaxReviewPeriodDays))
	}
	if p.UnitPriority < 0 || p.UnitPriority > math.MaxInt32 {
		return invalidProposalRequest(fmt.Sprintf("unitPriority must be between 0 and %d", math.MaxInt32))
	}
	return nil
}

func invalidProposalRequest(problem string) error {
	return fmt.Errorf("%w: %s", ErrInvalidPolicyProposalRequest, problem)
}

// DemandSeries is the demand of one site and SKU: units per UTC day (keyed
// by that day's midnight) inside the history window. A missing day is zero.
type DemandSeries struct {
	Site  SiteID
	SKU   SKU
	Units map[time.Time]int
}

// DemandHistory is the demand read model as the computation needs it.
type DemandHistory struct {
	// FirstDemand is the earliest demand instant of each site, over any SKU.
	FirstDemand map[SiteID]time.Time
	// Series holds one entry per site and SKU that has any demand.
	Series []DemandSeries
}

// HistoryWindow returns the half-open interval [from, to) of the last
// HistoryWindowDays complete UTC days before now.
func HistoryWindow(now time.Time) (from, to time.Time) {
	to = now.UTC().Truncate(day)
	return to.Add(-HistoryWindowDays * day), to
}

// DailyDemand returns one value per observed day, oldest first. The observed
// days are the history window, not starting before the site's first demand day.
func DailyDemand(units map[time.Time]int, firstDemand, now time.Time) []int {
	from, to := HistoryWindow(now)
	if first := firstDemand.UTC().Truncate(day); first.After(from) {
		from = first
	}
	var daily []int
	for d := from; d.Before(to); d = d.Add(day) {
		daily = append(daily, units[d])
	}
	return daily
}

// LargestInboundLeadTime returns the largest lead time of the enabled lanes
// into site; found is false when no enabled lane reaches it.
func LargestInboundLeadTime(lanes []Lane, site SiteID) (largest time.Duration, found bool) {
	for _, l := range lanes {
		if l.Enabled && l.Destination == site {
			largest, found = max(largest, l.LeadTime), true
		}
	}
	return largest, found
}

// PolicyComputation is the inputs and the result of one computation. When the
// site and SKU is skipped, the results not reached stay zero.
type PolicyComputation struct {
	Days             int
	DemandDays       int
	MeanDailyDemand  float64
	StdDevDaily      float64
	LeadTimeDays     float64
	ReviewPeriodDays int
	Z                float64
	SafetyStock      int
	TargetStock      int
}

// ComputePolicy computes safety and target stock from the observed daily
// demand (see ADR 0028). hasLane reports whether leadTime is known. The
// returned reason is empty when the computation produced a result.
func ComputePolicy(daily []int, leadTime time.Duration, hasLane bool, p ProposalParams) (PolicyComputation, SkipReason) {
	z, _ := zValue(p.ServiceTarget)
	c := PolicyComputation{Days: len(daily), ReviewPeriodDays: p.ReviewPeriodDays, Z: z}
	sum := 0.0
	for _, units := range daily {
		sum += float64(units)
		if units > 0 {
			c.DemandDays++
		}
	}
	// if chains, not a tagless switch: gremlins does not see case conditions.
	if c.Days < MinHistoryDays {
		return c, SkipInsufficientHistory
	}
	if c.DemandDays < MinDemandDays {
		return c, SkipSparseDemand
	}
	if !hasLane {
		return c, SkipNoInboundLane
	}
	c.MeanDailyDemand = sum / float64(c.Days)
	squares := 0.0
	for _, units := range daily {
		delta := float64(units) - c.MeanDailyDemand
		squares += delta * delta
	}
	c.StdDevDaily = math.Sqrt(squares / float64(c.Days-1))
	c.LeadTimeDays = float64(leadTime) / float64(day)
	cover := c.LeadTimeDays + float64(p.ReviewPeriodDays)
	c.SafetyStock = ceilUnits(c.Z * c.StdDevDaily * math.Sqrt(cover))
	c.TargetStock = min(ceilUnits(c.MeanDailyDemand*cover)+c.SafetyStock, math.MaxInt32)
	return c, ""
}

// ceilUnits rounds up to whole units, saturating at the largest storable stock.
func ceilUnits(v float64) int {
	return int(math.Min(math.Ceil(v-ceilTolerance), math.MaxInt32))
}
