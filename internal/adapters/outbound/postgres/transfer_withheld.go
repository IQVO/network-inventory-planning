package postgres

import (
	"context"
	"fmt"

	"github.com/claudioed/network-inventory-planning/internal/application/ports"
	"github.com/claudioed/network-inventory-planning/internal/domain/transfer"
)

var _ ports.WithheldDispatchReader = (*TransferRepo)(nil)

// ListDispatchWithheld implements ports.WithheldDispatchReader (ADR 0026):
// the ids of PICKED transfers whose dispatch demand is withheld, id order,
// at most limit. A released transfer leaves the set, so a bounded pass
// never starves the rest. The partial index of migration 0010 serves it.
func (r *TransferRepo) ListDispatchWithheld(ctx context.Context, limit int) ([]transfer.TransferID, error) {
	if limit <= 0 {
		limit = 100
	}
	q := queryFor(ctx, r.pool)
	rows, err := q.Query(ctx, `
		SELECT transfer_id
		FROM inter_warehouse_transfer
		WHERE dispatch_withheld AND state = 'PICKED'
		ORDER BY transfer_id
		LIMIT $1
	`, limit)
	if err != nil {
		return nil, fmt.Errorf("list dispatch-withheld transfers: %w", err)
	}
	defer rows.Close()
	ids := []transfer.TransferID{}
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("list dispatch-withheld transfers: %w", err)
		}
		ids = append(ids, transfer.TransferID(id))
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list dispatch-withheld transfers: %w", err)
	}
	return ids, nil
}
