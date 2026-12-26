package http_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	inboundhttp "github.com/claudioed/network-inventory-planning/internal/adapters/inbound/http"
	"github.com/claudioed/network-inventory-planning/internal/adapters/outbound/memory"
	"github.com/claudioed/network-inventory-planning/internal/application/usecases"
	"github.com/claudioed/network-inventory-planning/internal/domain/transfer"
)

type failingProposals struct{ *memory.PolicyProposals }

var errStore = errors.New("dsn=secret-host unreachable")

func (failingProposals) GetRun(context.Context, string) (transfer.PolicyProposalRun, bool, error) {
	return transfer.PolicyProposalRun{}, false, errStore
}

func proposalCall(t *testing.T, api *inboundhttp.PolicyProposalAPI, method, path, body string) (int, string) {
	t.Helper()
	handler := inboundhttp.Handler{PolicyProposals: api, Idempotency: memory.NewIdempotencyStore()}
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	if method == http.MethodPost {
		req.Header.Set("Idempotency-Key", "key-1")
	}
	rec := httptest.NewRecorder()
	handler.Routes().ServeHTTP(rec, req)
	return rec.Code, rec.Body.String()
}

func TestPolicyProposalRefusals(t *testing.T) {
	store := memory.NewPolicyProposals()
	enabled := &inboundhttp.PolicyProposalAPI{
		Compute: &usecases.ComputePolicyProposals{
			Demand: memory.NewDemandHistory(), Lanes: memory.NewTransferLanes(), Policies: memory.NewRebalancePolicies(),
			Proposals: store, UoW: memory.UnitOfWork{}, Now: time.Now,
		},
		Get: &usecases.GetPolicyProposalRun{Proposals: store},
		Approve: &usecases.ApprovePolicyProposal{
			Proposals: store, Policies: memory.NewRebalancePolicies(), UoW: memory.UnitOfWork{}, Now: time.Now,
		},
	}
	noStore := &inboundhttp.PolicyProposalAPI{}
	failing := &inboundhttp.PolicyProposalAPI{Get: &usecases.GetPolicyProposalRun{Proposals: failingProposals{store}}}

	const runs = "/v1/policy-proposal-runs"
	const approvals = "/v1/policy-proposals/pp-1/approvals"
	cases := []struct {
		name         string
		api          *inboundhttp.PolicyProposalAPI
		method, path string
		body         string
		status       int
		slug         string
	}{
		{"compute without persistence", noStore, http.MethodPost, runs, `{}`, 503, "policy-proposal-unavailable"},
		{"get without persistence", noStore, http.MethodGet, runs + "/x", "", 503, "policy-proposal-unavailable"},
		{"approve without persistence", noStore, http.MethodPost, approvals, "", 503, "policy-proposal-unavailable"},
		{"unknown field", enabled, http.MethodPost, runs, `{"serviceTarget":0.9,"unitPriority":1,"x":1}`, 400, "invalid-request"},
		{"no unit priority", enabled, http.MethodPost, runs, `{"serviceTarget":0.9}`, 422, "invalid-policy-proposal-request"},
		{"review period 0", enabled, http.MethodPost, runs, `{"serviceTarget":0.9,"unitPriority":1,"reviewPeriodDays":0}`, 422, "invalid-policy-proposal-request"},
		{"approval with a body", enabled, http.MethodPost, approvals, `{}`, 400, "invalid-request"},
		{"bad limit", enabled, http.MethodGet, runs + "/x?limit=0", "", 400, "invalid-limit"},
		{"store failure", failing, http.MethodGet, runs + "/x", "", 503, "policy-proposal-unavailable"},
	}
	for _, tc := range cases {
		status, body := proposalCall(t, tc.api, tc.method, tc.path, tc.body)
		if status != tc.status || !strings.Contains(body, "/problems/"+tc.slug+`"`) {
			t.Errorf("%s: got %d %s, want %d %s", tc.name, status, body, tc.status, tc.slug)
		}
		if strings.Contains(body, "secret-host") {
			t.Errorf("%s: the answer echoes infrastructure detail: %s", tc.name, body)
		}
	}
}
