package usecases

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/claudioed/network-inventory-planning/internal/application/ports"
	"github.com/claudioed/network-inventory-planning/internal/domain/transfer"
)

// DefaultDispatchSweepLimit bounds one sweep pass when Limit is unset.
const DefaultDispatchSweepLimit = 100

// DispatchSweepResult counts one pass of ReleaseWithheldDispatches.
type DispatchSweepResult struct {
	// Released is the number of dispatch demands published this pass.
	Released int
	// Conflicts is the number of transfers another writer changed between
	// the read and the write; the next pass picks them up again if they
	// are still withheld.
	Conflicts int
	// Skipped is the number of listed transfers that were no longer a
	// withheld PICKED transfer when loaded.
	Skipped int
}

// ReleaseWithheldDispatches releases the dispatch demand of every PICKED
// transfer whose pick arrived while the dispatch leg was not configured
// (ADR 0026). Each transfer is released in its own unit of work: the same
// WorkDemandReleased a pick-time release publishes (demand id
// <transfer_id>:dispatch, the picked quantity) goes to the outbox and the
// withheld flag is cleared together. While the dispatch leg is still not
// configured a pass does nothing. A pass reads at most Limit transfers.
type ReleaseWithheldDispatches struct {
	Transfers ports.TransferRepository
	Withheld  ports.WithheldDispatchReader
	Events    ports.TransferEventPublisher
	UoW       ports.UnitOfWork
	Release   WorkReleaseConfig
	// Limit bounds a pass; zero means DefaultDispatchSweepLimit.
	Limit int
	Now   func() time.Time
}

// Execute runs one bounded pass. A concurrency conflict is counted, not
// returned; any other failure is joined into the returned error after the
// rest of the batch has been tried.
func (u ReleaseWithheldDispatches) Execute(ctx context.Context) (DispatchSweepResult, error) {
	var res DispatchSweepResult
	if u.Release.ValidateDispatch() != nil {
		return res, nil
	}
	limit := u.Limit
	if limit <= 0 {
		limit = DefaultDispatchSweepLimit
	}
	ids, err := u.Withheld.ListDispatchWithheld(ctx, limit)
	if err != nil {
		return res, fmt.Errorf("release withheld dispatches: %w", err)
	}
	var errs []error
	for _, id := range ids {
		released, err := u.releaseOne(ctx, id)
		switch {
		case errors.Is(err, ports.ErrConcurrentUpdate):
			res.Conflicts++
		case err != nil:
			errs = append(errs, fmt.Errorf("release withheld dispatch %s: %w", id, err))
		case released:
			res.Released++
		default:
			res.Skipped++
		}
	}
	return res, errors.Join(errs...)
}

// releaseOne releases one transfer's withheld dispatch demand in its own
// unit of work. released is false when the transfer is no longer withheld.
func (u ReleaseWithheldDispatches) releaseOne(ctx context.Context, id transfer.TransferID) (released bool, err error) {
	err = u.UoW.Do(ctx, func(ctx context.Context) error {
		trf, err := u.Transfers.Load(ctx, id)
		if err != nil {
			return err
		}
		if !trf.DispatchWithheld() {
			return nil
		}
		now := u.Now().UTC()
		if err := trf.ReleaseWithheldDispatch(now); err != nil {
			return err
		}
		if err := u.Transfers.UpdateState(ctx, trf); err != nil {
			return err
		}
		if err := u.Events.Publish(ctx, dispatchDemand(trf, u.Release, now)); err != nil {
			return err
		}
		released = true
		return nil
	})
	return released && err == nil, err
}
