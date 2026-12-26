package memory

import (
	"cmp"
	"context"
	"slices"
	"sync"
	"time"

	"github.com/claudioed/network-inventory-planning/internal/application/ports"
	"github.com/claudioed/network-inventory-planning/internal/domain/transfer"
)

var (
	_ ports.DemandHistoryReader      = (*DemandHistory)(nil)
	_ ports.PolicyProposalRepository = (*PolicyProposals)(nil)
)

// Demand is one ACTIVE demand line held by DemandHistory.
type Demand struct {
	Site  transfer.SiteID
	SKU   transfer.SKU
	Units int
	DueAt time.Time
}

// DemandHistory is the in-memory daily view of the demand read model.
type DemandHistory struct {
	mu    sync.Mutex
	lines []Demand
}

// NewDemandHistory returns an empty history.
func NewDemandHistory() *DemandHistory { return &DemandHistory{} }

// Add appends demand lines.
func (h *DemandHistory) Add(lines ...Demand) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.lines = append(h.lines, lines...)
}

// DemandHistory implements ports.DemandHistoryReader.
func (h *DemandHistory) DemandHistory(_ context.Context, site transfer.SiteID, from, to time.Time) (transfer.DemandHistory, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := transfer.DemandHistory{FirstDemand: map[transfer.SiteID]time.Time{}}
	index := map[[2]string]int{}
	for _, l := range h.lines {
		if site != "" && l.Site != site {
			continue
		}
		if first, ok := out.FirstDemand[l.Site]; !ok || l.DueAt.Before(first) {
			out.FirstDemand[l.Site] = l.DueAt
		}
		key := [2]string{string(l.Site), string(l.SKU)}
		i, ok := index[key]
		if !ok {
			i = len(out.Series)
			index[key] = i
			out.Series = append(out.Series, transfer.DemandSeries{Site: l.Site, SKU: l.SKU, Units: map[time.Time]int{}})
		}
		if !l.DueAt.Before(from) && l.DueAt.Before(to) {
			out.Series[i].Units[l.DueAt.UTC().Truncate(24*time.Hour)] += l.Units
		}
	}
	return out, nil
}

// PolicyProposals is the in-memory proposal store.
type PolicyProposals struct {
	mu      sync.Mutex
	runs    map[string]transfer.PolicyProposalRun
	entries []transfer.PolicyProposal
}

// NewPolicyProposals returns an empty store.
func NewPolicyProposals() *PolicyProposals {
	return &PolicyProposals{runs: map[string]transfer.PolicyProposalRun{}}
}

// SaveRun implements ports.PolicyProposalRepository.
func (s *PolicyProposals) SaveRun(_ context.Context, run transfer.PolicyProposalRun, entries []transfer.PolicyProposal) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.runs[run.ID] = run
	s.entries = append(s.entries, entries...)
	return nil
}

// GetRun implements ports.PolicyProposalRepository.
func (s *PolicyProposals) GetRun(_ context.Context, id string) (transfer.PolicyProposalRun, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	run, ok := s.runs[id]
	return run, ok, nil
}

// ListEntries implements ports.PolicyProposalRepository.
func (s *PolicyProposals) ListEntries(_ context.Context, runID string, after *transfer.PageAfter, limit int) ([]transfer.PolicyProposal, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	compare := func(site, sku string, p transfer.PolicyProposal) int {
		return cmp.Or(cmp.Compare(site, string(p.Site)), cmp.Compare(sku, string(p.SKU)))
	}
	out := []transfer.PolicyProposal{}
	for _, p := range s.entries {
		if p.RunID == runID && (after == nil || compare(after.Sort, after.ID, p) < 0) {
			out = append(out, p)
		}
	}
	slices.SortFunc(out, func(a, b transfer.PolicyProposal) int { return compare(string(a.Site), string(a.SKU), b) })
	return out[:min(limit, len(out))], nil
}

// GetForApproval implements ports.PolicyProposalRepository.
func (s *PolicyProposals) GetForApproval(_ context.Context, id string) (transfer.PolicyProposal, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if i := s.indexOf(id); i >= 0 {
		return s.entries[i], true, nil
	}
	return transfer.PolicyProposal{}, false, nil
}

// MarkApproved implements ports.PolicyProposalRepository.
func (s *PolicyProposals) MarkApproved(_ context.Context, id string, at time.Time, revision int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	i := s.indexOf(id)
	if i < 0 || !s.entries[i].ApprovedAt.IsZero() {
		return transfer.ErrCatalogueConcurrentModification
	}
	s.entries[i].ApprovedAt, s.entries[i].ApprovedRevision = at, revision
	return nil
}

func (s *PolicyProposals) indexOf(id string) int {
	return slices.IndexFunc(s.entries, func(p transfer.PolicyProposal) bool { return id != "" && p.ID == id })
}
