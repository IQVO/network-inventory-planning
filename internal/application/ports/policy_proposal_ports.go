package ports

import (
	"context"
	"time"

	"github.com/claudioed/network-inventory-planning/internal/domain/transfer"
)

// DemandHistoryReader reads the local site/SKU demand read model by day.
type DemandHistoryReader interface {
	// DemandHistory returns the ACTIVE demand per site, SKU and UTC due day
	// inside [from, to), and each site's earliest demand instant. A site and
	// SKU with ACTIVE demand only outside the interval is returned with no
	// units. An empty site means every site.
	DemandHistory(ctx context.Context, site transfer.SiteID, from, to time.Time) (transfer.DemandHistory, error)
}

// PolicyProposalRepository persists computation runs and their entries.
type PolicyProposalRepository interface {
	// SaveRun persists a run and every entry of it.
	SaveRun(ctx context.Context, run transfer.PolicyProposalRun, entries []transfer.PolicyProposal) error
	// GetRun returns a run; found is false when there is none.
	GetRun(ctx context.Context, id string) (run transfer.PolicyProposalRun, found bool, err error)
	// ListEntries returns up to limit entries of a run ordered by (site, SKU),
	// continuing after the keyset (Sort = site, ID = SKU); nil is page one.
	ListEntries(ctx context.Context, runID string, after *transfer.PageAfter, limit int) ([]transfer.PolicyProposal, error)
	// GetForApproval returns the proposal with this id, locked until the unit
	// of work ends; found is false when there is none.
	GetForApproval(ctx context.Context, id string) (proposal transfer.PolicyProposal, found bool, err error)
	// MarkApproved records the approval of a not yet approved proposal; a
	// lost race returns transfer.ErrCatalogueConcurrentModification.
	MarkApproved(ctx context.Context, id string, at time.Time, revision int64) error
}
