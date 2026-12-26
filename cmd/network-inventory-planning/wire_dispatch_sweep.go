package main

import (
	"context"
	"log/slog"
	"time"

	"github.com/claudioed/network-inventory-planning/internal/application/errdesc"

	"github.com/claudioed/network-inventory-planning/internal/application/ports"
	"github.com/claudioed/network-inventory-planning/internal/application/usecases"
)

// dispatchSweepDeps are the ports the withheld-dispatch sweep runs over.
type dispatchSweepDeps struct {
	transfers ports.TransferRepository
	withheld  ports.WithheldDispatchReader
	uow       ports.UnitOfWork
	events    ports.TransferEventPublisher
	release   usecases.WorkReleaseConfig
}

// wireDispatchReleaseSweep starts the withheld-dispatch release sweep (ADR
// 0026): every DISPATCH_RELEASE_SWEEP_INTERVAL (default 1m, 0=off) it
// publishes the dispatch demand of PICKED transfers whose pick arrived while
// the dispatch leg was not configured. It only runs when this process has
// both the outbox and a configured dispatch leg (the configuration is read
// once at boot, so an unconfigured process could never release anything).
func wireDispatchReleaseSweep(ctx context.Context, logger *slog.Logger, deps dispatchSweepDeps, out *sagaWiring) {
	interval, ok, err := optionalIntervalFromEnv(envDispatchSweep, defaultDispatchSweepInterval)
	if err != nil {
		logger.Error("invalid dispatch release sweep interval; sweep disabled", "error", errdesc.Safe(err))
		return
	}
	if !ok {
		logger.Info("dispatch release sweep disabled", "env", envDispatchSweep)
		return
	}
	if deps.events == nil {
		logger.Info("dispatch release sweep idle: no outbox publisher configured", "enable_with", envKafkaBrokers)
		return
	}
	if err := deps.release.ValidateDispatch(); err != nil {
		logger.Info("dispatch release sweep idle: dispatch leg not configured", "reason", err.Error())
		return
	}
	sweep := &usecases.ReleaseWithheldDispatches{
		Transfers: deps.transfers,
		Withheld:  deps.withheld,
		Events:    deps.events,
		UoW:       deps.uow,
		Release:   deps.release,
		Limit:     usecases.DefaultDispatchSweepLimit,
		Now:       time.Now,
	}
	runner := usecases.PeriodicRunner{
		Name:     "dispatch release sweep",
		Interval: interval,
		Tick: func(ctx context.Context) error {
			res, err := sweep.Execute(ctx)
			if res.Released > 0 || res.Conflicts > 0 {
				logger.Info("withheld dispatch demands released",
					"released", res.Released, "conflicts", res.Conflicts, "skipped", res.Skipped)
			}
			return err
		},
		Logger: logger,
	}
	// Derived from run()'s root signal context (ADR 0019 clean-stop).
	swCtx, swStop := context.WithCancel(ctx)
	out.runners = append(out.runners, func() error { defer swStop(); return runner.Run(swCtx) })
	out.dispatchSweep = sweep
	logger.Info("dispatch release sweep running", "interval", interval.String(), "limit", sweep.Limit)
}
