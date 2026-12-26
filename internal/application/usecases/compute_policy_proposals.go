package usecases

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/claudioed/network-inventory-planning/internal/application/ports"
	"github.com/claudioed/network-inventory-planning/internal/domain/transfer"
)

// ErrPolicyProposalRunNotFound marks a run id the store does not know.
var ErrPolicyProposalRunNotFound = errors.New("policy proposals: run not found")

// ComputePolicyProposals serves POST /v1/policy-proposal-runs (ADR 0028). It
// reads local read models only and writes draft proposals, never a policy.
type ComputePolicyProposals struct {
	Demand    ports.DemandHistoryReader
	Lanes     ports.TransferLaneRepository
	Policies  ports.RebalancePolicyRepository
	Proposals ports.PolicyProposalRepository
	UoW       ports.UnitOfWork
	Now       func() time.Time
}

// ComputeInput is one run request; an empty Site means every site.
type ComputeInput struct {
	Site   transfer.SiteID
	Params transfer.ProposalParams
}

// Execute computes and stores one run.
func (u ComputePolicyProposals) Execute(ctx context.Context, in ComputeInput) (transfer.PolicyProposalRun, error) {
	if err := in.Params.Validate(); err != nil {
		return transfer.PolicyProposalRun{}, err
	}
	now := u.Now().UTC()
	run := transfer.PolicyProposalRun{
		ID: newProposalID("ppr"), Site: in.Site, Params: in.Params,
		CreatedAt: now, ExpiresAt: now.Add(transfer.ProposalTTL),
	}
	err := u.UoW.Do(ctx, func(ctx context.Context) error {
		entries, err := u.entries(ctx, run)
		if err != nil {
			return err
		}
		run.ProposalCount, run.SkippedCount = countEntries(entries)
		return u.Proposals.SaveRun(ctx, run, entries)
	})
	if err != nil {
		return transfer.PolicyProposalRun{}, fmt.Errorf("compute policy proposals: %w", err)
	}
	return run, nil
}

func countEntries(entries []transfer.PolicyProposal) (proposals, skipped int) {
	for _, e := range entries {
		if e.SkipReason == "" {
			proposals++
		} else {
			skipped++
		}
	}
	return proposals, skipped
}

func (u ComputePolicyProposals) entries(ctx context.Context, run transfer.PolicyProposalRun) ([]transfer.PolicyProposal, error) {
	from, to := transfer.HistoryWindow(run.CreatedAt)
	history, err := u.Demand.DemandHistory(ctx, run.Site, from, to)
	if err != nil {
		return nil, fmt.Errorf("read demand history: %w", err)
	}
	lanes, err := u.lanes(ctx)
	if err != nil {
		return nil, err
	}
	current, err := u.currentPolicies(ctx)
	if err != nil {
		return nil, err
	}
	series := slices.Clone(history.Series)
	slices.SortFunc(series, func(a, b transfer.DemandSeries) int {
		return cmp.Or(cmp.Compare(a.Site, b.Site), cmp.Compare(a.SKU, b.SKU))
	})
	entries := make([]transfer.PolicyProposal, 0, len(series))
	for _, s := range series {
		entry := draftProposal(run, s, history.FirstDemand[s.Site], lanes)
		if stored, ok := current[policyID{s.Site, s.SKU}]; ok {
			policy := stored.Policy
			entry.Current, entry.CurrentRevision, entry.UnitPriority = &policy, stored.Revision, policy.UnitPriority
		}
		entries = append(entries, entry)
	}
	return entries, nil
}

func draftProposal(run transfer.PolicyProposalRun, s transfer.DemandSeries, firstDemand time.Time, lanes []transfer.Lane) transfer.PolicyProposal {
	leadTime, hasLane := transfer.LargestInboundLeadTime(lanes, s.Site)
	computation, skip := transfer.ComputePolicy(
		transfer.DailyDemand(s.Units, firstDemand, run.CreatedAt), leadTime, hasLane, run.Params)
	entry := transfer.PolicyProposal{
		RunID: run.ID, Site: s.Site, SKU: s.SKU, SkipReason: skip, Computation: computation,
		UnitPriority: run.Params.UnitPriority, ExpiresAt: run.ExpiresAt,
	}
	if skip == "" {
		entry.ID = newProposalID("pp")
	}
	return entry
}

func (u ComputePolicyProposals) lanes(ctx context.Context) ([]transfer.Lane, error) {
	stored, err := u.Lanes.List(ctx)
	if err != nil {
		return nil, fmt.Errorf("read transfer lanes: %w", err)
	}
	lanes := make([]transfer.Lane, 0, len(stored))
	for _, l := range stored {
		lanes = append(lanes, l.Lane)
	}
	return lanes, nil
}

type policyID struct {
	site transfer.SiteID
	sku  transfer.SKU
}

func (u ComputePolicyProposals) currentPolicies(ctx context.Context) (map[policyID]transfer.RebalancePolicy, error) {
	stored, err := u.Policies.List(ctx)
	if err != nil {
		return nil, fmt.Errorf("read rebalance policies: %w", err)
	}
	out := make(map[policyID]transfer.RebalancePolicy, len(stored))
	for _, p := range stored {
		out[policyID{p.Policy.Site, p.Policy.SKU}] = p
	}
	return out, nil
}

// newProposalID returns a random identifier with the given prefix.
func newProposalID(prefix string) string {
	raw := make([]byte, 16)
	// crypto/rand.Read never returns an error (Go 1.24+).
	_, _ = rand.Read(raw)
	return prefix + "-" + hex.EncodeToString(raw)
}

// GetPolicyProposalRun serves GET /v1/policy-proposal-runs/{id}.
type GetPolicyProposalRun struct {
	Proposals ports.PolicyProposalRepository
}

// Execute returns the run and up to limit of its entries after the keyset.
func (u GetPolicyProposalRun) Execute(ctx context.Context, id string, after *transfer.PageAfter, limit int) (transfer.PolicyProposalRun, []transfer.PolicyProposal, error) {
	run, found, err := u.Proposals.GetRun(ctx, id)
	if err != nil {
		return run, nil, fmt.Errorf("get policy proposal run: %w", err)
	}
	if !found {
		return run, nil, ErrPolicyProposalRunNotFound
	}
	entries, err := u.Proposals.ListEntries(ctx, id, after, limit)
	if err != nil {
		return run, nil, fmt.Errorf("list policy proposals: %w", err)
	}
	return run, entries, nil
}
