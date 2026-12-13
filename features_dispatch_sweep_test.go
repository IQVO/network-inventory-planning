package main_test

import (
	"context"
	"fmt"

	"github.com/claudioed/network-inventory-planning/internal/adapters/outbound/memory"
	"github.com/claudioed/network-inventory-planning/internal/application/usecases"
	"github.com/claudioed/network-inventory-planning/internal/domain/transfer"
	"github.com/cucumber/godog"
)

// registerDispatchSweepSteps wires the withheld-dispatch release sweep
// (ADR 0026) over the scenario's memory store and event bus.
func (w *world) registerDispatchSweepSteps(sc *godog.ScenarioContext) {
	sc.Step(`^the dispatch work release is configured again$`, w.dispatchReleaseConfiguredAgain)
	sc.Step(`^the withheld-dispatch sweep runs$`, w.theWithheldDispatchSweepRuns)
	sc.Step(`^the work demand "([^"]*)" was released (\d+) times?$`, w.theWorkDemandWasReleasedTimes)
}

func (w *world) dispatchReleaseConfiguredAgain() error {
	w.release.DispatchPathID = "transfer-dispatch-path"
	return nil
}

func (w *world) theWithheldDispatchSweepRuns() error {
	_, err := usecases.ReleaseWithheldDispatches{
		Transfers: w.transfers, Withheld: w.transfers, Events: w.bus, UoW: memory.UnitOfWork{},
		Release: w.release, Now: w.clock.Now,
	}.Execute(context.Background())
	return err
}

func (w *world) theWorkDemandWasReleasedTimes(demand string, times int) error {
	events, _ := w.bus.snapshot()
	demand = w.expand(demand)
	n := 0
	for _, e := range events {
		if released, ok := e.(transfer.DemandReleased); ok && released.DemandID == demand {
			n++
		}
	}
	if n != times {
		return fmt.Errorf("work demand %q released %d times, want %d", demand, n, times)
	}
	return nil
}
