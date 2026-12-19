package http

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/claudioed/network-inventory-planning/internal/application/usecases"
	"github.com/claudioed/network-inventory-planning/internal/domain/transfer"
)

// Every REST request body is ONE JSON document: data after it ({...} garbage,
// {...}}, {...} {...}) is a 400 invalid-request, as the A2A skill decoder
// answers it (PBT.md observation, fixed). The same body without the trailing
// data is accepted, so the 400 is the trailing data and nothing else.
func TestRESTBodiesRefuseTrailingData(t *testing.T) {
	lane := `{"Origin":"WH1","Destination":"WH2","LeadTime":86400000000000,"UnitHandlingCost":2,"Enabled":true}`
	facts := newHttpFakeTransfers()
	seedHttpTransfer(facts, "tr-strict", transfer.StateProposed, false)
	approve := httpApproveHandler(newHttpFakeTransfers(), &httpFakeEvents{}, httpApproveFacts())
	cancel := httpCancelHandler(facts, &httpFakeEvents{})
	catalogue := catalogueHandler()
	generate := Handler{Generate: usecases.GenerateTransferProposals{}, Idempotency: newFakeIdempotency()}

	n := 0
	post := func(h Handler, path, _ string, body string) *httptest.ResponseRecorder {
		n++ // a fresh Idempotency-Key per call: the middleware must not see a reuse
		key := "strict-" + strconv.Itoa(n)
		req := httptest.NewRequest(http.MethodPost, path, bytes.NewReader([]byte(body)))
		req.Header.Set("Idempotency-Key", key)
		rec := httptest.NewRecorder()
		h.Routes().ServeHTTP(rec, req)
		return rec
	}
	put := func(h Handler, path, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPut, path, strings.NewReader(body))
		rec := httptest.NewRecorder()
		h.Routes().ServeHTTP(rec, req)
		return rec
	}

	endpoints := []struct {
		name string
		do   func(body, key string) *httptest.ResponseRecorder
		body string
	}{
		{"generate", func(b, k string) *httptest.ResponseRecorder {
			return post(generate, "/v1/transfer-proposal-runs", k, b)
		}, `{"positions":[]}`},
		{"approve", func(b, k string) *httptest.ResponseRecorder { return post(approve, "/v1/transfer-approvals", k, b) }, string(httpApproveBody("pv-1"))},
		{"cancel", func(b, k string) *httptest.ResponseRecorder {
			return post(cancel, "/v1/transfers/tr-strict/cancellation", k, b)
		}, string(cancelBody("operator withdrew"))},
		{"PUT policy", func(b, _ string) *httptest.ResponseRecorder { return put(catalogue, "/v1/rebalance-policies", b) }, policyBody},
		{"PUT lane", func(b, _ string) *httptest.ResponseRecorder { return put(catalogue, "/v1/transfer-lanes", b) }, lane},
	}
	for _, ep := range endpoints {
		t.Run(ep.name, func(t *testing.T) {
			if rec := ep.do(ep.body, "strict-ok-"+ep.name); rec.Code == http.StatusBadRequest {
				t.Fatalf("the plain body is refused: %d %s", rec.Code, rec.Body.String())
			}
			for _, tail := range []string{" garbage", "}", " {}", "}} garbage", "\n[1]"} {
				rec := ep.do(ep.body+tail, "strict-bad-"+ep.name)
				if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "invalid-request") {
					t.Errorf("trailing %q: status %d %s, want 400 invalid-request", tail, rec.Code, rec.Body.String())
				}
			}
			// Trailing whitespace is not data.
			if rec := ep.do(ep.body+" \n\t", "strict-ws-"+ep.name); rec.Code == http.StatusBadRequest {
				t.Errorf("trailing whitespace refused: %d %s", rec.Code, rec.Body.String())
			}
		})
	}
}
