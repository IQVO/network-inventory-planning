package http

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/claudioed/network-inventory-planning/internal/application/usecases"
)

// fzCheckAnswer holds the contract every endpoint answers with, whatever the body was: never a
// 5xx (a panic would surface as the Recoverer's 500), a 2xx carries a JSON document, and a 4xx is
// an RFC 9457 problem+json.
func fzCheckAnswer(t *testing.T, what string, body []byte, rec *httptest.ResponseRecorder) {
	t.Helper()
	switch {
	case rec.Code >= 500:
		t.Fatalf("%s with body %q answered %d: %s", what, body, rec.Code, rec.Body.String())
	case rec.Code >= 400:
		if ct := rec.Header().Get("Content-Type"); ct != "application/problem+json" {
			t.Fatalf("%s with body %q answered %d with content type %q", what, body, rec.Code, ct)
		}
		fallthrough
	case rec.Code >= 200:
		if !json.Valid(rec.Body.Bytes()) {
			t.Fatalf("%s with body %q answered %d with a non-JSON body %q", what, body, rec.Code, rec.Body.String())
		}
	}
}

// FuzzGenerateRequestBody: any body to POST /v1/transfer-proposal-runs is answered with a JSON
// proposal list or a problem; never a 5xx.
func FuzzGenerateRequestBody(f *testing.F) {
	f.Add([]byte(`{"asOf":"2026-10-05T15:00:00Z","positions":[{"Site":"A","SKU":"S","Available":100,"AsOf":"2026-10-05T15:00:00Z"}],"policies":[{"Version":"v1","Site":"A","SKU":"S","SafetyStock":10}],"lanes":[{"Origin":"A","Destination":"B","Enabled":true}]}`))
	f.Add([]byte(`{"positions":[]}`))
	f.Add([]byte(`{}`))
	f.Add([]byte(`{"asOf":"nope"}`))
	f.Add([]byte(`{"positions":[null]}`))
	f.Add([]byte(``))
	f.Fuzz(func(t *testing.T, body []byte) {
		h := Handler{Generate: usecases.GenerateTransferProposals{}, Idempotency: newFakeIdempotency()}
		req := httptest.NewRequest(http.MethodPost, "/v1/transfer-proposal-runs", bytes.NewReader(body))
		req.Header.Set("Idempotency-Key", "fz-1")
		rec := httptest.NewRecorder()
		h.Routes().ServeHTTP(rec, req)
		fzCheckAnswer(t, "generate", body, rec)
	})
}

// FuzzCatalogueRequestBody: any body and If-Match to the policy and lane PUT endpoints is answered
// with the stored entry or a problem; never a 5xx.
func FuzzCatalogueRequestBody(f *testing.F) {
	f.Add(true, "", []byte(policyBody))
	f.Add(false, `"1"`, []byte(`{"Origin":"WH1","Destination":"WH2","LeadTime":86400000000000,"UnitHandlingCost":2,"Enabled":true}`))
	f.Add(true, "abc", []byte(`{}`))
	f.Add(false, "0", []byte(`{"Origin":""}`))
	f.Add(true, "", []byte(`{"Unknown":1}`))
	f.Add(false, "", []byte(`not json`))
	f.Add(true, "9223372036854775808", []byte(`{"Site":"A","SKU":"S","TargetStock":-1}`))
	f.Fuzz(func(t *testing.T, policy bool, ifMatch string, body []byte) {
		path := "/v1/transfer-lanes"
		if policy {
			path = "/v1/rebalance-policies"
		}
		req := httptest.NewRequest(http.MethodPut, path, bytes.NewReader(body))
		if ifMatch != "" && !strings.ContainsAny(ifMatch, "\r\n\x00") {
			req.Header.Set("If-Match", ifMatch)
		}
		rec := httptest.NewRecorder()
		catalogueHandler().Routes().ServeHTTP(rec, req)
		fzCheckAnswer(t, "PUT "+path, body, rec)
	})
}
