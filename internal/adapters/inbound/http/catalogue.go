package http

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/claudioed/network-inventory-planning/internal/adapters/inbound/http/page"
	"github.com/claudioed/network-inventory-planning/internal/application/usecases"
	"github.com/claudioed/network-inventory-planning/internal/domain/transfer"
)

// rebalancePolicyEntryDTO is the wire shape of one Rebalance Policy
// catalogue entry (ADR 0015): the EXISTING Policy schema (the same shape
// POST /v1/transfer-proposal-runs accepts) plus the catalogue's
// revision. Outcome is set only on a PUT response.
type rebalancePolicyEntryDTO struct {
	Policy    transfer.Policy `json:"policy"`
	Revision  int64           `json:"revision"`
	UpdatedAt time.Time       `json:"updatedAt"`
	Outcome   string          `json:"outcome,omitempty"`
}

// transferLaneEntryDTO is the wire shape of one Transfer Lane catalogue
// entry: the EXISTING Lane schema plus the revision.
type transferLaneEntryDTO struct {
	Lane      transfer.Lane `json:"lane"`
	Revision  int64         `json:"revision"`
	UpdatedAt time.Time     `json:"updatedAt"`
	Outcome   string        `json:"outcome,omitempty"`
}

func policyDTO(e transfer.RebalancePolicy, outcome usecases.CatalogueOutcome) rebalancePolicyEntryDTO {
	return rebalancePolicyEntryDTO{Policy: e.Policy, Revision: e.Revision, UpdatedAt: e.UpdatedAt, Outcome: string(outcome)}
}

func laneDTO(e transfer.TransferLane, outcome usecases.CatalogueOutcome) transferLaneEntryDTO {
	return transferLaneEntryDTO{Lane: e.Lane, Revision: e.Revision, UpdatedAt: e.UpdatedAt, Outcome: string(outcome)}
}

func catalogueUnavailable(w http.ResponseWriter, r *http.Request) {
	writeProblem(w, r, ptCatalogueUnavailable,
		"Rebalance catalogue is not configured", "this instance runs without the persistence the policy and lane catalogues require")
}

// listCatalogue is the shared GET flow of both catalogue listings: parse
// the cursor params, fetch one page, then answer with the DTOs and each
// entry's keyset position. failed names the listing in the 503 problem.
func listCatalogue[E any, D any](w http.ResponseWriter, r *http.Request,
	list func(context.Context, *transfer.PageAfter, int) ([]E, error),
	failed string,
	toDTO func(E) D,
	position func(D) page.Position,
) {
	limit, after, ok := pageParams(w, r)
	if !ok {
		return
	}
	entries, err := list(r.Context(), after, page.FetchSize(limit))
	if isInvalidCursor(err) {
		writeInvalidCursor(w, r, err)
		return
	}
	if err != nil {
		writeProblem(w, r, ptCatalogueUnavailable, failed, err.Error())
		return
	}
	out := make([]D, 0, len(entries))
	for _, e := range entries {
		out = append(out, toDTO(e))
	}
	writeJSON(w, http.StatusOK, "", page.Of(out, limit, position))
}

// listPolicies serves GET /v1/rebalance-policies.
func (h Handler) listPolicies(w http.ResponseWriter, r *http.Request) {
	if h.ListPolicies == nil {
		catalogueUnavailable(w, r)
		return
	}
	listCatalogue(w, r, h.ListPolicies.Execute, "Rebalance policies could not be listed",
		func(e transfer.RebalancePolicy) rebalancePolicyEntryDTO { return policyDTO(e, "") },
		func(e rebalancePolicyEntryDTO) page.Position {
			return page.Position{Sort: string(e.Policy.Site), ID: string(e.Policy.SKU)}
		})
}

// putPolicy serves PUT /v1/rebalance-policies: an idempotent upsert of
// the Policy in the body (keyed by its Site + SKU) with optional If-Match
// optimistic concurrency.
func (h Handler) putPolicy(w http.ResponseWriter, r *http.Request) {
	if h.PutPolicy == nil {
		catalogueUnavailable(w, r)
		return
	}
	ifMatch, ok := parseIfMatch(w, r)
	if !ok {
		return
	}
	var policy transfer.Policy
	if !decodeStrict(w, r, &policy) {
		return
	}
	result, err := h.PutPolicy.Execute(r.Context(), policy, ifMatch)
	if err != nil {
		writeCatalogueProblem(w, r, err)
		return
	}
	writeJSON(w, putStatus(result.Outcome), etag(result.Entry.Revision), policyDTO(result.Entry, result.Outcome))
}

// listLanes serves GET /v1/transfer-lanes.
func (h Handler) listLanes(w http.ResponseWriter, r *http.Request) {
	if h.ListLanes == nil {
		catalogueUnavailable(w, r)
		return
	}
	listCatalogue(w, r, h.ListLanes.Execute, "Transfer lanes could not be listed",
		func(e transfer.TransferLane) transferLaneEntryDTO { return laneDTO(e, "") },
		func(e transferLaneEntryDTO) page.Position {
			return page.Position{Sort: string(e.Lane.Origin), ID: string(e.Lane.Destination)}
		})
}

// putLane serves PUT /v1/transfer-lanes: an idempotent upsert of the Lane
// in the body (keyed by its directed Origin → Destination).
func (h Handler) putLane(w http.ResponseWriter, r *http.Request) {
	if h.PutLane == nil {
		catalogueUnavailable(w, r)
		return
	}
	ifMatch, ok := parseIfMatch(w, r)
	if !ok {
		return
	}
	var lane transfer.Lane
	if !decodeStrict(w, r, &lane) {
		return
	}
	result, err := h.PutLane.Execute(r.Context(), lane, ifMatch)
	if err != nil {
		writeCatalogueProblem(w, r, err)
		return
	}
	writeJSON(w, putStatus(result.Outcome), etag(result.Entry.Revision), laneDTO(result.Entry, result.Outcome))
}

// parseIfMatch reads the optional If-Match header: a revision as a
// strong ETag ("3") or bare (3). Anything else is a 400.
func parseIfMatch(w http.ResponseWriter, r *http.Request) (*int64, bool) {
	raw := strings.TrimSpace(r.Header.Get("If-Match"))
	if raw == "" {
		return nil, true
	}
	revision, err := strconv.ParseInt(strings.Trim(raw, `"`), 10, 64)
	if err != nil || revision < 1 {
		writeProblem(w, r, ptInvalidIfMatch,
			"If-Match must carry a catalogue revision", fmt.Sprintf(`got %q; send the ETag of the entry (for example "3")`, raw))
		return nil, false
	}
	return &revision, true
}

// decodeStrict reads exactly one JSON document into into and answers 400
// invalid-request otherwise: an unknown field, a malformed document and any
// data after the first value ({...} garbage, {...}}) are refused, as the A2A
// skill decoder refuses them. After the value the next token must be io.EOF
// (dec.More() is false before a closing bracket and would let {...}} through).
func decodeStrict(w http.ResponseWriter, r *http.Request, into any) bool {
	defer func() { _ = r.Body.Close() }()
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(into); err != nil {
		writeProblem(w, r, ptInvalidRequest, "Invalid request", err.Error())
		return false
	}
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		writeProblem(w, r, ptInvalidRequest, "Invalid request", "unexpected data after the JSON document")
		return false
	}
	return true
}

func putStatus(outcome usecases.CatalogueOutcome) int {
	if outcome == usecases.CatalogueCreated {
		return http.StatusCreated
	}
	return http.StatusOK
}

func etag(revision int64) string { return strconv.Quote(strconv.FormatInt(revision, 10)) }

func writeJSON(w http.ResponseWriter, status int, entityTag string, body any) {
	w.Header().Set("Content-Type", "application/json")
	if entityTag != "" {
		w.Header().Set("ETag", entityTag)
	}
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

// writeCatalogueProblem maps catalogue use-case errors onto RFC 7807.
func writeCatalogueProblem(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, transfer.ErrInvalidCatalogueEntry):
		writeProblem(w, r, ptInvalidCatalogueEntry, "Invalid catalogue entry", err.Error())
	case errors.Is(err, usecases.ErrCatalogueVersionMismatch):
		writeProblem(w, r, ptVersionMismatch,
			"If-Match does not match the current revision", "re-fetch the entry and retry with its current ETag")
	case errors.Is(err, transfer.ErrCatalogueConcurrentModification):
		writeProblem(w, r, ptConcurrentModification,
			"The entry was modified concurrently", "another writer changed this entry; re-fetch and retry")
	default:
		writeProblem(w, r, ptCatalogueUnavailable, "Catalogue write could not be completed", err.Error())
	}
}
