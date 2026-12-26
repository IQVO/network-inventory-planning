package main

import (
	"fmt"
	"os"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	httpadapter "github.com/claudioed/network-inventory-planning/internal/adapters/inbound/http"
	"github.com/claudioed/network-inventory-planning/internal/adapters/outbound/postgres"
	"github.com/claudioed/network-inventory-planning/internal/application/usecases"
)

// envPolicyProposals switches on the computed policy proposal routes
// (ADR 0028). Unset means off.
const envPolicyProposals = "NIP_POLICY_PROPOSALS_ENABLED"

// policyProposalsFromEnv returns nil when the feature is off, else an API with
// no use cases yet (the routes then answer 503 until persistence is wired). An
// unparsable value is a boot failure.
func policyProposalsFromEnv() (*httpadapter.PolicyProposalAPI, error) {
	raw := os.Getenv(envPolicyProposals)
	if raw == "" {
		return nil, nil
	}
	enabled, err := strconv.ParseBool(raw)
	if err != nil {
		return nil, fmt.Errorf("%s must be true or false, got %q", envPolicyProposals, raw)
	}
	if !enabled {
		return nil, nil
	}
	return &httpadapter.PolicyProposalAPI{}, nil
}

// wirePolicyProposals fills an enabled API with its Postgres-backed use cases.
func wirePolicyProposals(api *httpadapter.PolicyProposalAPI, pool *pgxpool.Pool) {
	if api == nil {
		return
	}
	proposals := postgres.NewPolicyProposalRepo(pool)
	policies := postgres.NewRebalancePolicyRepo(pool)
	uow := postgres.NewUnitOfWork(pool)
	api.Compute = &usecases.ComputePolicyProposals{
		Demand: postgres.NewDemandHistoryRepo(pool), Lanes: postgres.NewTransferLaneRepo(pool),
		Policies: policies, Proposals: proposals, UoW: uow, Now: time.Now,
	}
	api.Get = &usecases.GetPolicyProposalRun{Proposals: proposals}
	api.Approve = &usecases.ApprovePolicyProposal{Proposals: proposals, Policies: policies, UoW: uow, Now: time.Now}
}
