package postgres

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/claudioed/network-inventory-planning/internal/application/ports"
	"github.com/claudioed/network-inventory-planning/internal/domain/transfer"
)

var _ ports.DemandHistoryReader = (*DemandHistoryRepo)(nil)

// DemandHistoryRepo reads site_sku_demand by day (ADR 0028).
type DemandHistoryRepo struct {
	pool *pgxpool.Pool
}

// NewDemandHistoryRepo constructs a DemandHistoryRepo over pool.
func NewDemandHistoryRepo(pool *pgxpool.Pool) *DemandHistoryRepo {
	return &DemandHistoryRepo{pool: pool}
}

// DemandHistory implements ports.DemandHistoryReader.
func (r *DemandHistoryRepo) DemandHistory(ctx context.Context, site transfer.SiteID, from, to time.Time) (transfer.DemandHistory, error) {
	history := transfer.DemandHistory{FirstDemand: map[transfer.SiteID]time.Time{}}
	// due_day is NULL outside the interval, so the pair is still listed.
	rows, err := queryFor(ctx, r.pool).Query(ctx, `
		SELECT site_id, sku,
		       CASE WHEN due_at >= $2 AND due_at < $3 THEN date_trunc('day', due_at, 'UTC') END AS due_day,
		       LEAST(SUM(demanded_units), 2147483647), MIN(due_at)
		FROM site_sku_demand
		WHERE state = 'ACTIVE' AND ($1 = '' OR site_id = $1)
		GROUP BY site_id, sku, due_day
		ORDER BY site_id, sku
	`, string(site), from, to)
	if err != nil {
		return history, fmt.Errorf("read demand history: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var (
			siteID, sku string
			dueDay      *time.Time
			units       int64
			earliest    time.Time
		)
		if err := rows.Scan(&siteID, &sku, &dueDay, &units, &earliest); err != nil {
			return history, fmt.Errorf("read demand history: %w", err)
		}
		addDemand(&history, transfer.SiteID(siteID), transfer.SKU(sku), dueDay, int(units), earliest.UTC())
	}
	if err := rows.Err(); err != nil {
		return history, fmt.Errorf("read demand history: %w", err)
	}
	return history, nil
}

// addDemand folds one grouped row into the history; rows arrive ordered by
// site and SKU.
func addDemand(h *transfer.DemandHistory, site transfer.SiteID, sku transfer.SKU, dueDay *time.Time, units int, earliest time.Time) {
	if first, ok := h.FirstDemand[site]; !ok || earliest.Before(first) {
		h.FirstDemand[site] = earliest
	}
	if n := len(h.Series); n == 0 || h.Series[n-1].Site != site || h.Series[n-1].SKU != sku {
		h.Series = append(h.Series, transfer.DemandSeries{Site: site, SKU: sku, Units: map[time.Time]int{}})
	}
	if dueDay != nil {
		h.Series[len(h.Series)-1].Units[dueDay.UTC()] = units
	}
}
