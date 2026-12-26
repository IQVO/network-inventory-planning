package usecases

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/claudioed/network-inventory-planning/internal/application/ports"
	"github.com/claudioed/network-inventory-planning/internal/domain/transfer"
)

// ErrPolicyProposalNotFound marks a proposal id the store does not know.
var ErrPolicyProposalNotFound = errors.New("policy proposals: proposal not found")

// ApprovePolicyProposal serves POST /v1/policy-proposals/{id}/approvals: an
// ordinary catalogue write whose precondition is the revision the run saw.
type ApprovePolicyProposal struct {
	Proposals ports.PolicyProposalRepository
	Policies  ports.RebalancePolicyRepository
	UoW       ports.UnitOfWork
	Now       func() time.Time
}

// Execute approves one proposal. A policy changed since the run is
// ErrCatalogueVersionMismatch and nothing is written.
func (u ApprovePolicyProposal) Execute(ctx context.Context, id string) (PolicyPutResult, error) {
	var result PolicyPutResult
	err := u.UoW.Do(ctx, func(ctx context.Context) error {
		proposal, found, err := u.Proposals.GetForApproval(ctx, id)
		if err != nil {
			return err
		}
		if !found {
			return ErrPolicyProposalNotFound
		}
		now := u.Now().UTC()
		if err := proposal.CheckApprovable(now); err != nil {
			return err
		}
		result, err = u.write(ctx, proposal, now)
		if err != nil {
			return err
		}
		return u.Proposals.MarkApproved(ctx, id, now, result.Entry.Revision)
	})
	if err != nil {
		return PolicyPutResult{}, fmt.Errorf("approve policy proposal: %w", err)
	}
	return result, nil
}

func (u ApprovePolicyProposal) write(ctx context.Context, p transfer.PolicyProposal, now time.Time) (PolicyPutResult, error) {
	stored, found, err := u.Policies.Get(ctx, p.Site, p.SKU)
	if err != nil {
		return PolicyPutResult{}, err
	}
	// A missing entry reads as revision 0, the revision of "no policy yet".
	if stored.Revision != p.CurrentRevision {
		return PolicyPutResult{}, ErrCatalogueVersionMismatch
	}
	var next transfer.RebalancePolicy
	outcome := CatalogueCreated
	if found {
		// The version names the run, so an approval always changes the entry.
		next, _, err = stored.Revise(p.Policy(), now)
		outcome = CatalogueUpdated
	} else {
		next, err = transfer.NewRebalancePolicy(p.Policy(), now)
	}
	if err != nil {
		return PolicyPutResult{}, err
	}
	if err := u.Policies.Save(ctx, next, p.CurrentRevision); err != nil {
		return PolicyPutResult{}, err
	}
	return PolicyPutResult{Entry: next, Outcome: outcome}, nil
}
