package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/claudioed/network-inventory-planning/internal/application/ports"
	"github.com/claudioed/network-inventory-planning/internal/domain/transfer"
)

var _ ports.PolicyProposalRepository = (*PolicyProposalRepo)(nil)

// PolicyProposalRepo stores computed policy proposals (migration 0011).
type PolicyProposalRepo struct {
	pool *pgxpool.Pool
}

// NewPolicyProposalRepo constructs a PolicyProposalRepo over pool.
func NewPolicyProposalRepo(pool *pgxpool.Pool) *PolicyProposalRepo {
	return &PolicyProposalRepo{pool: pool}
}

const proposalColumns = `run_id, site_id, sku, proposal_id, skip_reason, days, demand_days,
	mean_daily_demand, stddev_daily_demand, lead_time_days, review_period_days, z,
	safety_stock, target_stock, current_policy, current_revision, unit_priority,
	expires_at, approved_at, approved_revision`

// SaveRun implements ports.PolicyProposalRepository. The caller's unit of
// work makes the run and its entries one write.
func (r *PolicyProposalRepo) SaveRun(ctx context.Context, run transfer.PolicyProposalRun, entries []transfer.PolicyProposal) error {
	q := queryFor(ctx, r.pool)
	if _, err := q.Exec(ctx, `INSERT INTO policy_proposal_runs
		(id, site_id, service_target, review_period_days, unit_priority, created_at, expires_at, proposal_count, skipped_count)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)`,
		run.ID, string(run.Site), run.Params.ServiceTarget, run.Params.ReviewPeriodDays, run.Params.UnitPriority,
		run.CreatedAt, run.ExpiresAt, run.ProposalCount, run.SkippedCount); err != nil {
		return fmt.Errorf("save policy proposal run: %w", err)
	}
	for _, e := range entries {
		if err := insertProposal(ctx, q, e); err != nil {
			return fmt.Errorf("save policy proposal: %w", err)
		}
	}
	return nil
}

func insertProposal(ctx context.Context, q querier, e transfer.PolicyProposal) error {
	var current []byte
	if e.Current != nil {
		var err error
		if current, err = json.Marshal(e.Current); err != nil {
			return err
		}
	}
	c := e.Computation
	_, err := q.Exec(ctx, `INSERT INTO policy_proposals (`+proposalColumns+`)
		VALUES ($1, $2, $3, NULLIF($4, ''), $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, NULL, NULL)`,
		e.RunID, string(e.Site), string(e.SKU), e.ID, string(e.SkipReason), c.Days, c.DemandDays,
		c.MeanDailyDemand, c.StdDevDaily, c.LeadTimeDays, c.ReviewPeriodDays, c.Z,
		c.SafetyStock, c.TargetStock, current, e.CurrentRevision, e.UnitPriority, e.ExpiresAt)
	return err
}

// GetRun implements ports.PolicyProposalRepository.
func (r *PolicyProposalRepo) GetRun(ctx context.Context, id string) (transfer.PolicyProposalRun, bool, error) {
	var (
		run  transfer.PolicyProposalRun
		site string
	)
	err := queryFor(ctx, r.pool).QueryRow(ctx, `SELECT id, site_id, service_target, review_period_days,
		unit_priority, created_at, expires_at, proposal_count, skipped_count
		FROM policy_proposal_runs WHERE id = $1`, id).Scan(&run.ID, &site, &run.Params.ServiceTarget,
		&run.Params.ReviewPeriodDays, &run.Params.UnitPriority, &run.CreatedAt, &run.ExpiresAt,
		&run.ProposalCount, &run.SkippedCount)
	if errors.Is(err, pgx.ErrNoRows) {
		return transfer.PolicyProposalRun{}, false, nil
	}
	if err != nil {
		return transfer.PolicyProposalRun{}, false, fmt.Errorf("get policy proposal run: %w", err)
	}
	run.Site = transfer.SiteID(site)
	run.CreatedAt, run.ExpiresAt = run.CreatedAt.UTC(), run.ExpiresAt.UTC()
	return run, true, nil
}

// ListEntries implements ports.PolicyProposalRepository.
func (r *PolicyProposalRepo) ListEntries(ctx context.Context, runID string, after *transfer.PageAfter, limit int) ([]transfer.PolicyProposal, error) {
	var siteAfter, skuAfter any
	if after != nil {
		siteAfter, skuAfter = after.Sort, after.ID
	}
	rows, err := queryFor(ctx, r.pool).Query(ctx, `SELECT `+proposalColumns+` FROM policy_proposals
		WHERE run_id = $1 AND ($2::text IS NULL OR (site_id, sku) > ($2::text, $3::text))
		ORDER BY site_id, sku LIMIT $4`, runID, siteAfter, skuAfter, limit)
	if err != nil {
		return nil, fmt.Errorf("list policy proposals: %w", err)
	}
	defer rows.Close()
	out := []transfer.PolicyProposal{}
	for rows.Next() {
		p, err := scanProposal(rows)
		if err != nil {
			return nil, fmt.Errorf("list policy proposals: %w", err)
		}
		out = append(out, p)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list policy proposals: %w", err)
	}
	return out, nil
}

// GetForApproval implements ports.PolicyProposalRepository: FOR UPDATE makes a
// concurrent approval wait and then see the proposal approved.
func (r *PolicyProposalRepo) GetForApproval(ctx context.Context, id string) (transfer.PolicyProposal, bool, error) {
	p, err := scanProposal(queryFor(ctx, r.pool).QueryRow(ctx,
		`SELECT `+proposalColumns+` FROM policy_proposals WHERE proposal_id = $1 FOR UPDATE`, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return transfer.PolicyProposal{}, false, nil
	}
	if err != nil {
		return transfer.PolicyProposal{}, false, fmt.Errorf("get policy proposal: %w", err)
	}
	return p, true, nil
}

// MarkApproved implements ports.PolicyProposalRepository.
func (r *PolicyProposalRepo) MarkApproved(ctx context.Context, id string, at time.Time, revision int64) error {
	return guardedWrite(ctx, queryFor(ctx, r.pool), "approve policy proposal",
		`UPDATE policy_proposals SET approved_at = $2, approved_revision = $3
		 WHERE proposal_id = $1 AND approved_at IS NULL`, id, at, revision)
}

func scanProposal(row pgx.Row) (transfer.PolicyProposal, error) {
	var (
		p                transfer.PolicyProposal
		site, sku, skip  string
		id               *string
		current          []byte
		approvedAt       *time.Time
		approvedRevision *int64
	)
	c := &p.Computation
	if err := row.Scan(&p.RunID, &site, &sku, &id, &skip, &c.Days, &c.DemandDays,
		&c.MeanDailyDemand, &c.StdDevDaily, &c.LeadTimeDays, &c.ReviewPeriodDays, &c.Z,
		&c.SafetyStock, &c.TargetStock, &current, &p.CurrentRevision, &p.UnitPriority,
		&p.ExpiresAt, &approvedAt, &approvedRevision); err != nil {
		return p, err
	}
	p.Site, p.SKU, p.SkipReason = transfer.SiteID(site), transfer.SKU(sku), transfer.SkipReason(skip)
	p.ExpiresAt = p.ExpiresAt.UTC()
	if id != nil {
		p.ID = *id
	}
	if approvedAt != nil && approvedRevision != nil {
		p.ApprovedAt, p.ApprovedRevision = approvedAt.UTC(), *approvedRevision
	}
	if current != nil {
		p.Current = &transfer.Policy{}
		if err := json.Unmarshal(current, p.Current); err != nil {
			return p, err
		}
	}
	return p, nil
}
