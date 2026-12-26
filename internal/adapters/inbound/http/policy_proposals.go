package http

import (
	"errors"
	"io"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/claudioed/network-inventory-planning/internal/adapters/inbound/http/page"
	"github.com/claudioed/network-inventory-planning/internal/application/usecases"
	"github.com/claudioed/network-inventory-planning/internal/domain/transfer"
)

// PolicyProposalAPI holds the computed policy proposal use cases (ADR 0028).
// A nil Handler.PolicyProposals means the feature is off; a nil use case
// means it is on but the instance has no persistence.
type PolicyProposalAPI struct {
	Compute *usecases.ComputePolicyProposals
	Get     *usecases.GetPolicyProposalRun
	Approve *usecases.ApprovePolicyProposal
}

const noProposalStore = "this instance runs without the persistence proposals require"

func (h Handler) policyProposalRoutes(r chi.Router, keyed func(http.Handler) http.Handler) {
	gated := r.With(h.policyProposalsGate)
	gated.With(keyed).Post("/v1/policy-proposal-runs", h.computePolicyProposals)
	gated.Get("/v1/policy-proposal-runs/{id}", h.getPolicyProposalRun)
	gated.With(keyed).Post("/v1/policy-proposals/{id}/approvals", h.approvePolicyProposal)
}

// policyProposalsGate answers for a switched-off feature before anything else,
// so no key is claimed and nothing is read.
func (h Handler) policyProposalsGate(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if h.PolicyProposals == nil {
			writeProblem(w, r, ptPolicyProposalsDisabled,
				"Computed policy proposals are disabled", "set NIP_POLICY_PROPOSALS_ENABLED=true to enable them")
			return
		}
		next.ServeHTTP(w, r)
	})
}

type policyProposalRunRequest struct {
	SiteID           string  `json:"siteId"`
	ServiceTarget    float64 `json:"serviceTarget"`
	ReviewPeriodDays *int    `json:"reviewPeriodDays"`
	UnitPriority     *int    `json:"unitPriority"`
}

type policyProposalRunDTO struct {
	ID               string    `json:"id"`
	SiteID           string    `json:"siteId,omitempty"`
	ServiceTarget    float64   `json:"serviceTarget"`
	ReviewPeriodDays int       `json:"reviewPeriodDays"`
	UnitPriority     int       `json:"unitPriority"`
	CreatedAt        time.Time `json:"createdAt"`
	ExpiresAt        time.Time `json:"expiresAt"`
	ProposalCount    int       `json:"proposalCount"`
	SkippedCount     int       `json:"skippedCount"`
}

type policyProposalInputsDTO struct {
	Days              int     `json:"days"`
	DemandDays        int     `json:"demandDays"`
	MeanDailyDemand   float64 `json:"meanDailyDemand"`
	StdDevDailyDemand float64 `json:"stdDevDailyDemand"`
	LeadTimeDays      float64 `json:"leadTimeDays"`
	ReviewPeriodDays  int     `json:"reviewPeriodDays"`
	Z                 float64 `json:"z"`
}

type policyProposalDTO struct {
	SiteID           string                  `json:"siteId"`
	SKU              string                  `json:"sku"`
	ProposalID       string                  `json:"proposalId,omitempty"`
	SkipReason       string                  `json:"skipReason,omitempty"`
	Inputs           policyProposalInputsDTO `json:"inputs"`
	Policy           *transfer.Policy        `json:"policy,omitempty"`
	CurrentPolicy    *transfer.Policy        `json:"currentPolicy,omitempty"`
	CurrentRevision  int64                   `json:"currentRevision"`
	ApprovedAt       *time.Time              `json:"approvedAt,omitempty"`
	ApprovedRevision int64                   `json:"approvedRevision,omitempty"`
}

type policyProposalRunPageDTO struct {
	policyProposalRunDTO
	page.Page[policyProposalDTO]
}

func runDTO(run transfer.PolicyProposalRun) policyProposalRunDTO {
	return policyProposalRunDTO{
		ID: run.ID, SiteID: string(run.Site), ServiceTarget: run.Params.ServiceTarget,
		ReviewPeriodDays: run.Params.ReviewPeriodDays, UnitPriority: run.Params.UnitPriority,
		CreatedAt: run.CreatedAt, ExpiresAt: run.ExpiresAt,
		ProposalCount: run.ProposalCount, SkippedCount: run.SkippedCount,
	}
}

func proposalDTO(p transfer.PolicyProposal) policyProposalDTO {
	c := p.Computation
	dto := policyProposalDTO{
		SiteID: string(p.Site), SKU: string(p.SKU), ProposalID: p.ID, SkipReason: string(p.SkipReason),
		Inputs: policyProposalInputsDTO{
			Days: c.Days, DemandDays: c.DemandDays, MeanDailyDemand: c.MeanDailyDemand,
			StdDevDailyDemand: c.StdDevDaily, LeadTimeDays: c.LeadTimeDays,
			ReviewPeriodDays: c.ReviewPeriodDays, Z: c.Z,
		},
		CurrentPolicy: p.Current, CurrentRevision: p.CurrentRevision, ApprovedRevision: p.ApprovedRevision,
	}
	if p.SkipReason == "" {
		policy := p.Policy()
		dto.Policy = &policy
	}
	if !p.ApprovedAt.IsZero() {
		dto.ApprovedAt = &p.ApprovedAt
	}
	return dto
}

func (h Handler) computePolicyProposals(w http.ResponseWriter, r *http.Request) {
	if h.PolicyProposals.Compute == nil {
		policyProposalsUnavailable(w, r, noProposalStore)
		return
	}
	var req policyProposalRunRequest
	if !decodeStrict(w, r, &req) {
		return
	}
	if req.UnitPriority == nil {
		writeProblem(w, r, ptInvalidPolicyProposalRequest, "Invalid policy proposal request", "unitPriority is required")
		return
	}
	params := transfer.ProposalParams{ServiceTarget: req.ServiceTarget, ReviewPeriodDays: 1, UnitPriority: *req.UnitPriority}
	if req.ReviewPeriodDays != nil {
		params.ReviewPeriodDays = *req.ReviewPeriodDays
	}
	run, err := h.PolicyProposals.Compute.Execute(r.Context(), usecases.ComputeInput{Site: transfer.SiteID(req.SiteID), Params: params})
	if err != nil {
		writePolicyProposalProblem(w, r, err)
		return
	}
	w.Header().Set("Location", "/v1/policy-proposal-runs/"+run.ID)
	writeJSON(w, http.StatusCreated, "", runDTO(run))
}

func (h Handler) getPolicyProposalRun(w http.ResponseWriter, r *http.Request) {
	if h.PolicyProposals.Get == nil {
		policyProposalsUnavailable(w, r, noProposalStore)
		return
	}
	limit, after, ok := pageParams(w, r)
	if !ok {
		return
	}
	run, entries, err := h.PolicyProposals.Get.Execute(r.Context(), chi.URLParam(r, "id"), after, page.FetchSize(limit))
	if err != nil {
		writePolicyProposalProblem(w, r, err)
		return
	}
	dtos := make([]policyProposalDTO, 0, len(entries))
	for _, e := range entries {
		dtos = append(dtos, proposalDTO(e))
	}
	writeJSON(w, http.StatusOK, "", policyProposalRunPageDTO{
		policyProposalRunDTO: runDTO(run),
		Page: page.Of(dtos, limit, func(d policyProposalDTO) page.Position {
			return page.Position{Sort: d.SiteID, ID: d.SKU}
		}),
	})
}

func (h Handler) approvePolicyProposal(w http.ResponseWriter, r *http.Request) {
	if h.PolicyProposals.Approve == nil {
		policyProposalsUnavailable(w, r, noProposalStore)
		return
	}
	// The approval takes no body: the proposal is the whole input.
	if body, err := io.ReadAll(io.LimitReader(r.Body, 1)); err != nil || len(body) > 0 {
		writeProblem(w, r, ptInvalidRequest, "Invalid request", "an approval takes no request body")
		return
	}
	result, err := h.PolicyProposals.Approve.Execute(r.Context(), chi.URLParam(r, "id"))
	if err != nil {
		writePolicyProposalProblem(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, etag(result.Entry.Revision), policyDTO(result.Entry, result.Outcome))
}

func policyProposalsUnavailable(w http.ResponseWriter, r *http.Request, detail string) {
	writeProblem(w, r, ptPolicyProposalUnavailable, "Policy proposals are unavailable", detail)
}

// policyProposalProblem maps a refusal to its problem type and title; ok is
// false for an infrastructure failure.
func policyProposalProblem(err error) (kind problemType, title string, ok bool) {
	switch {
	case errors.Is(err, transfer.ErrInvalidPolicyProposalRequest):
		return ptInvalidPolicyProposalRequest, "Invalid policy proposal request", true
	case errors.Is(err, usecases.ErrPolicyProposalRunNotFound):
		return ptPolicyProposalRunNotFound, "Policy proposal run not found", true
	case errors.Is(err, usecases.ErrPolicyProposalNotFound):
		return ptPolicyProposalNotFound, "Policy proposal not found", true
	case errors.Is(err, transfer.ErrPolicyProposalAlreadyApproved):
		return ptPolicyProposalAlreadyApproved, "Policy proposal is already approved", true
	case errors.Is(err, transfer.ErrPolicyProposalExpired):
		return ptProposalExpired, "Policy proposal has expired", true
	case errors.Is(err, usecases.ErrCatalogueVersionMismatch):
		return ptVersionMismatch, "The policy changed since the run", true
	case errors.Is(err, transfer.ErrCatalogueConcurrentModification):
		return ptConcurrentModification, "The policy was modified concurrently", true
	}
	return kind, "", false
}

func writePolicyProposalProblem(w http.ResponseWriter, r *http.Request, err error) {
	if isInvalidCursor(err) {
		writeInvalidCursor(w, r, err)
		return
	}
	if kind, title, ok := policyProposalProblem(err); ok {
		writeProblem(w, r, kind, title, err.Error())
		return
	}
	// Never echo infrastructure error detail.
	policyProposalsUnavailable(w, r, "the request could not be completed")
}
