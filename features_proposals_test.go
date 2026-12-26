package main_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/cucumber/godog"

	inboundhttp "github.com/claudioed/network-inventory-planning/internal/adapters/inbound/http"
	"github.com/claudioed/network-inventory-planning/internal/adapters/outbound/memory"
	"github.com/claudioed/network-inventory-planning/internal/application/usecases"
	"github.com/claudioed/network-inventory-planning/internal/domain/transfer"
)

// --------------------------------------- computed policy proposals (ADR 0028)

// proposalsState is the per-scenario state of the proposal steps.
type proposalsState struct {
	demand     *memory.DemandHistory
	runID      string
	proposalID string
}

// proposalsAPI is the feature as cmd wires it with the flag on.
func (w *world) proposalsAPI() *inboundhttp.PolicyProposalAPI {
	store := memory.NewPolicyProposals()
	return &inboundhttp.PolicyProposalAPI{
		Compute: &usecases.ComputePolicyProposals{
			Demand: w.proposals.demand, Lanes: w.lanes, Policies: w.policies,
			Proposals: store, UoW: memory.UnitOfWork{}, Now: w.clock.Now,
		},
		Get:     &usecases.GetPolicyProposalRun{Proposals: store},
		Approve: &usecases.ApprovePolicyProposal{Proposals: store, Policies: w.policies, UoW: memory.UnitOfWork{}, Now: w.clock.Now},
	}
}

func (w *world) policyProposalsEnabled() {
	handler := w.fullHandler()
	handler.PolicyProposals = w.proposalsAPI()
	w.routes = handler.Routes()
}

func (w *world) siteDemanded(site, sku string, days, odd, even int) {
	today := w.clock.Now().Truncate(24 * time.Hour)
	for i := 1; i <= days; i++ {
		units := odd
		if i%2 == 0 {
			units = even
		}
		w.proposals.demand.Add(memory.Demand{
			Site: transfer.SiteID(site), SKU: transfer.SKU(sku), Units: units,
			DueAt: today.AddDate(0, 0, -i).Add(12 * time.Hour),
		})
	}
}

func (w *world) computeProposals(ctx context.Context, target string) error {
	if err := w.record(ctx, request{
		server: w.oltp, method: http.MethodPost, path: "/v1/policy-proposal-runs",
		body: []byte(fmt.Sprintf(`{"serviceTarget":%s,"unitPriority":7}`, target)),
	}); err != nil {
		return err
	}
	var run struct {
		ID string `json:"id"`
	}
	if w.status == http.StatusCreated && json.Unmarshal(w.body, &run) == nil {
		w.proposals.runID = run.ID
	}
	return nil
}

func (w *world) readRun(ctx context.Context) error {
	if err := w.iRequestGET(ctx, "/v1/policy-proposal-runs/"+w.proposals.runID); err != nil {
		return err
	}
	var run struct {
		Items []struct {
			ProposalID string `json:"proposalId"`
		} `json:"items"`
	}
	if err := json.Unmarshal(w.body, &run); err != nil || len(run.Items) == 0 {
		return fmt.Errorf("no proposal entry in %s", string(w.body))
	}
	w.proposals.proposalID = run.Items[0].ProposalID
	return nil
}

func (w *world) approveFirstProposal(ctx context.Context) error {
	return w.record(ctx, request{server: w.oltp, method: http.MethodPost, path: "/v1/policy-proposals/" + w.proposals.proposalID + "/approvals"})
}

func (w *world) registerProposalSteps(sc *godog.ScenarioContext) {
	sc.Step(`^computed policy proposals are enabled$`, w.policyProposalsEnabled)
	sc.Step(`^site "([^"]*)" demanded SKU "([^"]*)" for the last (\d+) days, alternating (\d+) and (\d+) units$`, w.siteDemanded)
	sc.Step(`^I compute policy proposals at service target ([\d.]+)$`, w.computeProposals)
	sc.Step(`^I read the policy proposal run$`, w.readRun)
	sc.Step(`^I approve the first policy proposal$`, w.approveFirstProposal)
	sc.Step(`^I request the first (\d+) entry of the policy proposal run$`, func(ctx context.Context, limit int) error {
		return w.iRequestGET(ctx, fmt.Sprintf("/v1/policy-proposal-runs/%s?limit=%d", w.proposals.runID, limit))
	})
	sc.Step(`^I request the next page of the policy proposal run$`, func(ctx context.Context) error {
		return w.iRequestNextPage(ctx, "/v1/policy-proposal-runs/"+w.proposals.runID+"?limit=1")
	})
}
