package usecases

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/google/uuid"

	"github.com/claudioed/network-inventory-planning/internal/application/ports"
	"github.com/claudioed/network-inventory-planning/internal/domain/planning"
	"github.com/claudioed/network-inventory-planning/internal/domain/transfer"
)

// ErrIdempotencyConflict marks an Idempotency-Key reuse with a DIFFERENT
// payload: the operator must see the mismatch, not a silent replay.
var ErrIdempotencyConflict = fmt.Errorf("approve transfer: idempotency key reuse with a different request")

// ErrInvalidApproval marks a request the domain refuses on its face
// (missing/invalid fields, non-positive staleness): the HTTP layer maps it
// to 422.
var ErrInvalidApproval = fmt.Errorf("approve transfer: invalid request")

// ApproveTransferInput is the approval request's domain-typed boundary: a
// proposal snapshot plus the operator context. IdempotencyKey is required
// (comes from the Idempotency-Key header).
type ApproveTransferInput struct {
	IdempotencyKey    string
	OriginSiteID      string
	DestinationSiteID string
	SKU               string
	Quantity          int
	PolicyVersion     string
	OperatorReason    string
	ProposalAsOf      time.Time
}

// ApproveTransferResult is the persisted outcome.
type ApproveTransferResult struct {
	Transfer          *transfer.InterWarehouseTransfer
	TransferID        transfer.TransferID
	Replayed          bool // true when the idempotency key already existed
	AllocationCommand transfer.AllocationRequested
}

// ApproveTransfer is the Phase-2 saga approval use case: it takes a
// proposal snapshot, validates it against the CURRENT fail-closed read
// models, persists the InterWarehouseTransfer through PROPOSED→APPROVED→
// ALLOCATING and emits TransferPlanApproved + TransferAllocationRequested
// through the transactional outbox — all in ONE UnitOfWork. The relay
// drains the events to Kafka after commit; inventory-storage's reply then
// drives the aggregate to ALLOCATED or UNFULFILLABLE via the reply
// consumer, which also releases the pick work demand (ADR 0005).
type ApproveTransfer struct {
	Transfers    ports.TransferRepository
	Events       ports.TransferEventPublisher
	Snapshot     ports.PlanningSnapshotRepository
	UoW          ports.UnitOfWork
	MaxStaleness time.Duration
	// Packs is the local pack-level view (ADR 0017). With it, a SKU that has
	// an active CASE level is approved in whole cases: the quantity becomes
	// the rounded eaches and the plan carries the case-rounding report.
	// Nil (or a SKU without an active CASE level) leaves the approval
	// exactly as before.
	Packs ports.PackLevelView
	// Release is the work-release configuration (ADR 0005). Validate()
	// MUST pass before any approval is accepted: an approval without a
	// configured pick path would mint a transfer whose allocation reply
	// has no pick demand to release — fail-closed 503 instead.
	Release WorkReleaseConfig
	// Now supplies the approval clock (never time.Now directly).
	Now func() time.Time
	// Metrics counts each attempt; nil counts nothing.
	Metrics ports.ApprovalMetrics
}

// defaultApprovalExpiry is how long an approved-but-unallocated transfer
// may age before the saga refuses to keep allocating it (v1: a flat 24h
// horizon; per-lane policy expiry is a later refinement).
const defaultApprovalExpiry = 24 * time.Hour

// Execute runs the approval. Error mapping (the HTTP layer):
//
//   - missing/invalid fields, fail-closed validation refusal → 422
//     (stale/missing facts refuse, never approve);
//   - read models unusable (load error) → 503;
//   - ErrIdempotencyConflict → 409;
//   - replay of the SAME key+payload → 200 with Replayed: true.
func (u ApproveTransfer) Execute(ctx context.Context, in ApproveTransferInput) (ApproveTransferResult, error) {
	result, err := u.approve(ctx, in)
	if u.Metrics != nil {
		outcome, reason := approvalOutcome(result, err)
		u.Metrics.TransferApproval(ctx, outcome, reason)
	}
	return result, err
}

// approvalOutcome classifies an attempt into the counter's closed sets.
func approvalOutcome(result ApproveTransferResult, err error) (outcome, reason string) {
	if err == nil {
		if result.Replayed {
			return "replayed", "none"
		}
		return "approved", "none"
	}
	for _, c := range []struct {
		target error
		reason string
	}{
		{ErrIdempotencyConflict, "idempotency_conflict"},
		{ErrWorkReleaseNotConfigured, "not_configured"},
		{transfer.ErrBelowOneCase, "below_one_case"},
		{ErrInvalidApproval, "invalid_request"},
		{transfer.ErrFactsIncomplete, "facts_incomplete"},
		{transfer.ErrProposalExpired, "proposal_expired"},
	} {
		if errors.Is(err, c.target) {
			return "rejected", c.reason
		}
	}
	return "failed", "unavailable"
}

func (u ApproveTransfer) approve(ctx context.Context, in ApproveTransferInput) (ApproveTransferResult, error) {
	if err := u.validate(in); err != nil {
		return ApproveTransferResult{}, err
	}
	now := u.Now().UTC()

	snap, err := u.loadSnapshot(ctx, now)
	if err != nil {
		return ApproveTransferResult{}, err
	}

	quantity, rounding, err := u.roundToCases(ctx, in, snap, now)
	if err != nil {
		return ApproveTransferResult{}, err
	}

	proposal := transfer.ProposalInput{
		ID:                transfer.TransferID("trf-" + uuid.NewString()),
		IdempotencyKey:    in.IdempotencyKey,
		OriginSiteID:      in.OriginSiteID,
		DestinationSiteID: in.DestinationSiteID,
		SKU:               in.SKU,
		Quantity:          quantity,
		CaseRounding:      rounding,
		PolicyVersion:     in.PolicyVersion,
		OperatorReason:    in.OperatorReason,
		ProposalAsOf:      in.ProposalAsOf,
		ExpiresAt:         now.Add(defaultApprovalExpiry),
		Now:               now,
	}
	if err := transfer.ValidateApproval(proposal, transfer.ApprovalFacts{Snapshot: snap, MaxStaleness: u.MaxStaleness}); err != nil {
		return ApproveTransferResult{}, err
	}

	var (
		result ApproveTransferResult
	)
	ierr := u.UoW.Do(ctx, func(ctx context.Context) error {
		trf, err := transfer.ProposeTransfer(proposal)
		if err != nil {
			return classifyProposalError(err)
		}
		approved, err := trf.Approve(now)
		if err != nil {
			return err
		}
		command, err := trf.RequestAllocation(now)
		if err != nil {
			return err
		}
		existing, err := u.Transfers.Create(ctx, trf, in.IdempotencyKey)
		if err != nil {
			return err
		}
		if existing != nil {
			if !sameApproval(existing, in) {
				return ErrIdempotencyConflict
			}
			result = ApproveTransferResult{
				Transfer:   existing,
				TransferID: existing.ID(),
				Replayed:   true,
			}
			return nil
		}
		// TransferStateAdvanced for the creation transitions (drafted,
		// proposed, approved, allocation-requested), same transaction
		// (ADR 0007). A version of 0 covers the full trail. Published in
		// ONE call with the two integration events.
		if err := u.Events.Publish(ctx, approvalEvents(trf, approved, command)...); err != nil {
			return err
		}
		result = ApproveTransferResult{Transfer: trf, TransferID: trf.ID(), AllocationCommand: command}
		return nil
	})
	if ierr != nil {
		return ApproveTransferResult{}, ierr
	}
	return result, nil
}

// roundToCases applies the case rule (ADR 0017) to the requested quantity: a
// SKU with an active CASE level moves a whole number of cases, never more
// than the origin can send (the headroom ValidateApproval enforces), and the
// report keeps the requested total and the remainder. A SKU without one is
// returned untouched with a nil report. A source that cannot send even one
// case is transfer.ErrBelowOneCase (422), never a silently shrunk partial
// case. An unreadable pack view is ErrPackLevelsUnavailable (503).
func (u ApproveTransfer) roundToCases(ctx context.Context, in ApproveTransferInput, snap planning.PlanningSnapshot, at time.Time) (int, *transfer.CaseRounding, error) {
	multiples, err := ActiveCaseMultiples(ctx, u.Packs, []string{in.SKU}, at)
	if err != nil {
		return 0, nil, fmt.Errorf("approve transfer: %w: %w", ErrPackLevelsUnavailable, err)
	}
	units, ok := multiples.Of(transfer.SKU(in.SKU))
	if !ok || in.Quantity <= 0 {
		// No active CASE level, or a request ProposeTransfer refuses on its
		// face (quantity must be positive): hand it on unchanged.
		return in.Quantity, nil, nil
	}
	available, known := transfer.OriginHeadroom(snap, in.OriginSiteID)
	if !known {
		// No published capacity plan: ValidateApproval reports that precise
		// fact error next, so do not cap (and do not mask it) here.
		available = math.MaxInt
	}
	rounding, ok := transfer.RoundToCases(in.Quantity, units, available)
	if !ok {
		return 0, nil, fmt.Errorf("%w: SKU %s moves in whole cases of %d and origin site %s can send only %d",
			transfer.ErrBelowOneCase, in.SKU, units, in.OriginSiteID, available)
	}
	return rounding.RoundedEaches, &rounding, nil
}

func (u ApproveTransfer) validate(in ApproveTransferInput) error {
	if u.Now == nil {
		return fmt.Errorf("%w: clock is required", ErrInvalidApproval)
	}
	if u.MaxStaleness <= 0 {
		return fmt.Errorf("%w: max staleness must be positive", ErrInvalidApproval)
	}
	// Fail-closed work-release gate (ADR 0005): without a configured pick
	// path the allocation reply would have no pick demand to release, so
	// no transfer may even be approved. 503, not 422: deployment
	// configuration is missing, the request was fine.
	if err := u.Release.Validate(); err != nil {
		return err
	}
	if in.IdempotencyKey == "" {
		return fmt.Errorf("%w: idempotency key is required", ErrInvalidApproval)
	}
	if in.ProposalAsOf.IsZero() {
		return fmt.Errorf("%w: proposal as-of is required", ErrInvalidApproval)
	}
	return nil
}

// sameApproval reports whether a replayed idempotency key carries the same
// logical request as the persisted transfer.
func sameApproval(t *transfer.InterWarehouseTransfer, in ApproveTransferInput) bool {
	return t.OriginSiteID() == in.OriginSiteID &&
		t.DestinationSiteID() == in.DestinationSiteID &&
		t.SKU() == in.SKU &&
		t.RequestedQuantity() == in.Quantity &&
		t.PolicyVersion() == in.PolicyVersion &&
		t.ProposalAsOf().Equal(in.ProposalAsOf)
}

// ApplyAllocationInput is one inventory-storage reply, already decoded by
// the inbound consumer.
type ApplyAllocationInput struct {
	TransferID transfer.TransferID
	Allocation transfer.StockAllocation
	OccurredAt time.Time
}

// ApplyRejectionInput is one TransferStockAllocationRejected reply.
type ApplyRejectionInput struct {
	TransferID transfer.TransferID
	LineID     string
	Reason     transfer.RejectionReason
	OccurredAt time.Time
}

// ApplyTransferRejection applies a TransferStockAllocationRejected reply:
// the saga moves ALLOCATING → UNFULFILLABLE with the closed reason.
type ApplyTransferRejection struct {
	Transfers ports.TransferRepository
	UoW       ports.UnitOfWork
	// Events publishes the TransferStateAdvanced analytics occurrence for the
	// ALLOCATING→UNFULFILLABLE transition (ADR 0007). OPTIONAL: nil skips
	// analytics (never fails a fact).
	Events ports.TransferEventPublisher
}

// Execute applies the rejection.
func (u ApplyTransferRejection) Execute(ctx context.Context, in ApplyRejectionInput) error {
	ierr := u.UoW.Do(ctx, func(ctx context.Context) error {
		trf, err := u.Transfers.Load(ctx, in.TransferID)
		if err != nil {
			return err
		}
		loadedVersion := trf.Version()
		if err := trf.MarkUnfulfillable(in.LineID, in.Reason, in.OccurredAt); err != nil {
			return err
		}
		if err := u.Transfers.UpdateState(ctx, trf); err != nil {
			return err
		}
		return publishStateAdvanced(ctx, u.Events, trf, loadedVersion)
	})
	return ierr
}

// IsDeterministic reports whether err must be skipped by the reply
// consumer rather than retried: an unknown transfer, an illegal transition
// (a replay or an out-of-order reply), or a reply the aggregate refuses
// (transfer.ErrReplyRefused — line-id mismatch, unknown rejection reason,
// any other allocation-reply mismatch; transfer.ErrFactRefused for the
// destination facts). The same bytes always fail the same way, so a retry
// only wedges the partition. IsRefusedReply singles out the subset that
// must also be dead-lettered.
func IsDeterministic(err error) bool {
	var illegal *transfer.IllegalTransitionError
	return errors.Is(err, transfer.ErrTransferNotFound) || errors.As(err, &illegal) || IsRefusedReply(err)
}

// IsRefusedReply reports whether err is a POISON reply or fact: one whose
// payload fails the aggregate's validation (transfer.ErrReplyRefused,
// transfer.ErrFactRefused). The consumers dead-letter these to
// "<topic>.dlq" and commit past them (ADR 0013); a replay or an unknown
// transfer is a plain skip, never dead-lettered.
func IsRefusedReply(err error) bool {
	return errors.Is(err, transfer.ErrReplyRefused) || errors.Is(err, transfer.ErrFactRefused)
}

// classifyProposalError marks a proposal the domain refuses on its face as the
// caller's input (ErrInvalidApproval, which the HTTP adapter answers with 422
// invalid-approval) instead of letting it surface unclassified as a 503 outage.
// Any other error is returned unchanged.
func classifyProposalError(err error) error {
	if errors.Is(err, transfer.ErrInvalidProposal) {
		return fmt.Errorf("%w: %w", ErrInvalidApproval, err)
	}
	return err
}

// loadSnapshot reads the current read models and builds the planning
// snapshot approval validates against: unusable models are a load error (503),
// incomplete or stale facts are ErrFactsIncomplete (422).
func (u ApproveTransfer) loadSnapshot(ctx context.Context, now time.Time) (planning.PlanningSnapshot, error) {
	facts, err := u.Snapshot.Load(ctx)
	if err != nil {
		return planning.PlanningSnapshot{}, fmt.Errorf("approve transfer: load read models: %w", err)
	}
	snap, err := planning.BuildSnapshot(planning.SnapshotInput{
		Capabilities: facts.Capabilities,
		Demands:      facts.Demands,
		Plans:        facts.Plans,
		MaxStaleness: u.MaxStaleness,
		Now:          func() time.Time { return now },
	})
	if err != nil {
		return planning.PlanningSnapshot{}, fmt.Errorf("%w: %w", transfer.ErrFactsIncomplete, err)
	}
	return snap, nil
}
