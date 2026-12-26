package transfer

import "time"

// PolicyProposalRun is one on-request computation of draft policies (ADR 0028).
type PolicyProposalRun struct {
	ID string
	// Site restricts the run to one site; empty means every site.
	Site          SiteID
	Params        ProposalParams
	CreatedAt     time.Time
	ExpiresAt     time.Time
	ProposalCount int
	SkippedCount  int
}

// PolicyProposal is the result of a run for one site and SKU: either a draft
// policy (SkipReason empty) or the reason there is none. A draft changes
// nothing until it is approved.
type PolicyProposal struct {
	// ID is empty on a skipped entry: there is nothing to approve.
	ID          string
	RunID       string
	Site        SiteID
	SKU         SKU
	SkipReason  SkipReason
	Computation PolicyComputation
	// Current is the catalogue policy the run saw; nil when there was none.
	Current *Policy
	// CurrentRevision is Current's revision, 0 when there was none. It is the
	// precondition of the approval.
	CurrentRevision int64
	UnitPriority    int
	ExpiresAt       time.Time
	// ApprovedAt and ApprovedRevision are zero until the approval.
	ApprovedAt       time.Time
	ApprovedRevision int64
}

// Policy returns the draft as a catalogue policy, versioned by its run.
func (p PolicyProposal) Policy() Policy {
	return Policy{
		Version: "computed-" + p.RunID, Site: p.Site, SKU: p.SKU,
		SafetyStock: p.Computation.SafetyStock, TargetStock: p.Computation.TargetStock,
		UnitPriority: p.UnitPriority,
	}
}

// CheckApprovable refuses an already approved or an expired proposal.
func (p PolicyProposal) CheckApprovable(now time.Time) error {
	if !p.ApprovedAt.IsZero() {
		return ErrPolicyProposalAlreadyApproved
	}
	if !now.Before(p.ExpiresAt) {
		return ErrPolicyProposalExpired
	}
	return nil
}
