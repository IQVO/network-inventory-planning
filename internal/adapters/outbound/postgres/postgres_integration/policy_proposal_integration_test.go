//go:build integration

package postgres_integration

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	inboundhttp "github.com/claudioed/network-inventory-planning/internal/adapters/inbound/http"
	"github.com/claudioed/network-inventory-planning/internal/adapters/outbound/postgres"
	"github.com/claudioed/network-inventory-planning/internal/application/usecases"
	"github.com/claudioed/network-inventory-planning/internal/domain/planning"
	"github.com/claudioed/network-inventory-planning/internal/domain/transfer"
)

// TestPolicyProposalsAgainstPostgres covers migration 0011 (ADR 0028): the
// daily demand query, the run and entry round trip with keyset paging, and two
// concurrent approvals of one proposal writing the policy exactly once.
func TestPolicyProposalsAgainstPostgres(t *testing.T) {
	databaseURL := startPostgres(t)
	if err := postgres.RunMigrations(databaseURL, rebalanceMigrationsDir(t)); err != nil {
		t.Fatalf("run migrations: %v", err)
	}
	ctx := context.Background()
	pool, err := postgres.NewPool(ctx, databaseURL)
	if err != nil {
		t.Fatalf("open pool: %v", err)
	}
	defer pool.Close()

	now := time.Date(2026, 10, 6, 15, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }
	today := now.Truncate(24 * time.Hour)
	demands := postgres.NewSiteSkuDemandRepo(pool)
	add := func(order, site, sku string, units int, due time.Time, state planning.DemandState) {
		t.Helper()
		d, err := planning.NewSiteSkuDemand(order, 1, site, sku, units, due, state, "v1")
		if err != nil {
			t.Fatal(err)
		}
		d.AsOf = now
		if _, err := demands.Upsert(ctx, d); err != nil {
			t.Fatal(err)
		}
	}
	for i := 1; i <= 28; i++ {
		units := 12
		if i%2 == 0 {
			units = 8
		}
		due := today.AddDate(0, 0, -i)
		// Two lines on one day, either side of it, are summed into that day.
		add("a-"+due.Format("0102"), "WH2", "SKU-1", units-1, due, planning.DemandActive)
		add("b-"+due.Format("0102"), "WH2", "SKU-1", 1, due.Add(24*time.Hour-time.Second), planning.DemandActive)
	}
	add("removed", "WH2", "SKU-1", 1000, today.AddDate(0, 0, -1), planning.DemandRemoved)
	add("future", "WH2", "SKU-2", 5, today.AddDate(0, 0, 3), planning.DemandActive)

	history, err := postgres.NewDemandHistoryRepo(pool).DemandHistory(ctx, "", today.AddDate(0, 0, -56), today)
	if err != nil {
		t.Fatalf("demand history: %v", err)
	}
	if len(history.Series) != 2 || len(history.Series[0].Units) != 28 || history.Series[0].Units[today.AddDate(0, 0, -1)] != 12 || len(history.Series[1].Units) != 0 {
		t.Fatalf("history = %+v", history.Series)
	}
	if !history.FirstDemand["WH2"].Equal(today.AddDate(0, 0, -28)) {
		t.Fatalf("first demand = %v", history.FirstDemand["WH2"])
	}
	if other, err := postgres.NewDemandHistoryRepo(pool).DemandHistory(ctx, "WH9", today.AddDate(0, 0, -56), today); err != nil || len(other.Series) != 0 {
		t.Fatalf("site filter: %+v err=%v", other, err)
	}

	lanes := postgres.NewTransferLaneRepo(pool)
	if _, err := (usecases.PutTransferLane{Lanes: lanes, Now: clock}).Execute(ctx,
		transfer.Lane{Origin: "WH1", Destination: "WH2", LeadTime: 48 * time.Hour, Enabled: true}, nil); err != nil {
		t.Fatal(err)
	}
	policies := postgres.NewRebalancePolicyRepo(pool)
	if _, err := (usecases.PutRebalancePolicy{Policies: policies, Now: clock}).Execute(ctx,
		transfer.Policy{Version: "typed", Site: "WH2", SKU: "SKU-1", TargetStock: 2, UnitPriority: 3}, nil); err != nil {
		t.Fatal(err)
	}
	proposals := postgres.NewPolicyProposalRepo(pool)
	uow := postgres.NewUnitOfWork(pool)
	run, err := usecases.ComputePolicyProposals{
		Demand: postgres.NewDemandHistoryRepo(pool), Lanes: lanes, Policies: policies,
		Proposals: proposals, UoW: uow, Now: clock,
	}.Execute(ctx, usecases.ComputeInput{Params: transfer.ProposalParams{ServiceTarget: 0.95, ReviewPeriodDays: 1, UnitPriority: 9}})
	if err != nil || run.ProposalCount != 1 || run.SkippedCount != 1 {
		t.Fatalf("run = %+v err=%v", run, err)
	}

	get := usecases.GetPolicyProposalRun{Proposals: proposals}
	stored, first, err := get.Execute(ctx, run.ID, nil, 1)
	if err != nil || stored != run || len(first) != 1 || first[0].SKU != "SKU-1" {
		t.Fatalf("page one = %+v %+v err=%v", stored, first, err)
	}
	draft := first[0]
	if draft.Policy().SafetyStock != 6 || draft.Policy().TargetStock != 36 || draft.UnitPriority != 3 ||
		draft.Current == nil || draft.Current.Version != "typed" || draft.CurrentRevision != 1 {
		t.Fatalf("draft = %+v", draft)
	}
	_, second, err := get.Execute(ctx, run.ID, &transfer.PageAfter{Sort: "WH2", ID: "SKU-1"}, 5)
	if err != nil || len(second) != 1 || second[0].SKU != "SKU-2" || second[0].ID != "" || second[0].SkipReason != transfer.SkipSparseDemand {
		t.Fatalf("page two = %+v err=%v", second, err)
	}

	// Through the REST adapter with the real Idempotency-Key store, as the
	// service runs it: the approval joins the key's transaction.
	handler := inboundhttp.Handler{
		Idempotency: postgres.NewIdempotencyStore(pool),
		PolicyProposals: &inboundhttp.PolicyProposalAPI{
			Approve: &usecases.ApprovePolicyProposal{Proposals: proposals, Policies: policies, UoW: uow, Now: clock},
		},
	}.Routes()
	approve := func(key string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/v1/policy-proposals/"+draft.ID+"/approvals", nil)
		req.Header.Set("Idempotency-Key", key)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		return rec
	}
	var wg sync.WaitGroup
	answers := make([]*httptest.ResponseRecorder, 2)
	keys := []string{"approve-a", "approve-b"}
	for i := range answers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			answers[i] = approve(keys[i])
		}()
	}
	wg.Wait()
	if answers[0].Code != http.StatusOK {
		answers[0], answers[1], keys[0], keys[1] = answers[1], answers[0], keys[1], keys[0]
	}
	if answers[0].Code != http.StatusOK || answers[1].Code != http.StatusConflict ||
		!strings.Contains(answers[1].Body.String(), "policy-proposal-already-approved") {
		t.Fatalf("concurrent approvals = %d %s / %d %s, want one 200 and one already approved",
			answers[0].Code, answers[0].Body, answers[1].Code, answers[1].Body)
	}
	if replay := approve(keys[0]); replay.Code != http.StatusOK || replay.Header().Get("Idempotency-Replayed") != "true" {
		t.Fatalf("replay = %d %s", replay.Code, replay.Body)
	}
	entry, _, err := policies.Get(ctx, "WH2", "SKU-1")
	if err != nil || entry.Revision != 2 || entry.Policy != draft.Policy() {
		t.Fatalf("policy = %+v err=%v", entry, err)
	}
	if _, found, err := proposals.GetForApproval(ctx, "pp-none"); err != nil || found {
		t.Fatalf("unknown proposal: found=%v err=%v", found, err)
	}
	if _, found, err := proposals.GetRun(ctx, "ppr-none"); err != nil || found {
		t.Fatalf("unknown run: found=%v err=%v", found, err)
	}
}
