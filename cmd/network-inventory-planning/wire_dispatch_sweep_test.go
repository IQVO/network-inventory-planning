package main

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/claudioed/network-inventory-planning/internal/application/usecases"
	"github.com/claudioed/network-inventory-planning/internal/domain/transfer"
	"github.com/jackc/pgx/v5/pgxpool"
)

type nopPublisher struct{}

func (nopPublisher) Publish(context.Context, ...transfer.DomainEvent) error { return nil }

type nopUoW struct{}

func (nopUoW) Do(ctx context.Context, fn func(context.Context) error) error { return fn(ctx) }

type emptyWithheld struct{ calls atomic.Int32 }

func (e *emptyWithheld) ListDispatchWithheld(context.Context, int) ([]transfer.TransferID, error) {
	e.calls.Add(1)
	return nil, nil
}

func configuredRelease() usecases.WorkReleaseConfig {
	return usecases.WorkReleaseConfig{PickPathID: "p", PickCPTOffset: time.Hour, DispatchPathID: "d", DispatchCPTOffset: time.Hour}
}

func TestDispatchSweepDefaultIntervalIsOneMinute(t *testing.T) {
	if defaultDispatchSweepInterval != time.Minute {
		t.Fatalf("default = %s, want 1m (the chart renders this default)", defaultDispatchSweepInterval)
	}
}

func TestWireDispatchReleaseSweep(t *testing.T) {
	unconfigured := configuredRelease()
	unconfigured.DispatchPathID = ""
	cases := []struct {
		name    string
		env     string
		events  bool
		release usecases.WorkReleaseConfig
		want    bool
	}{
		{"default on", "", true, configuredRelease(), true},
		{"explicit interval", "30s", true, configuredRelease(), true},
		{"zero disables", "0", true, configuredRelease(), false},
		{"unparsable disables", "soon", true, configuredRelease(), false},
		{"no outbox", "", false, configuredRelease(), false},
		{"dispatch leg unconfigured", "", true, unconfigured, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Setenv(envDispatchSweep, c.env)
			deps := dispatchSweepDeps{withheld: &emptyWithheld{}, uow: nopUoW{}, release: c.release}
			if c.events {
				deps.events = nopPublisher{}
			}
			var out sagaWiring
			wireDispatchReleaseSweep(context.Background(), quietLogger(), deps, &out)
			if got := out.dispatchSweep != nil; got != c.want {
				t.Fatalf("sweep wired = %v, want %v", got, c.want)
			}
			if want := map[bool]int{true: 1, false: 0}[c.want]; len(out.runners) != want {
				t.Fatalf("runners = %d, want %d", len(out.runners), want)
			}
		})
	}
}

func TestTheDispatchSweepRunnerTicksAndStopsCleanly(t *testing.T) {
	t.Setenv(envDispatchSweep, "1h")
	reader := &emptyWithheld{}
	ctx, cancel := context.WithCancel(context.Background())
	var out sagaWiring
	wireDispatchReleaseSweep(ctx, quietLogger(), dispatchSweepDeps{withheld: reader, uow: nopUoW{}, events: nopPublisher{}, release: configuredRelease()}, &out)
	if len(out.runners) != 1 {
		t.Fatalf("runners = %d, want 1", len(out.runners))
	}
	done := make(chan error, 1)
	go func() { done <- out.runners[0]() }()
	deadline := time.Now().Add(5 * time.Second)
	for reader.calls.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("runner: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the sweep runner did not stop on cancel")
	}
	if reader.calls.Load() == 0 {
		t.Fatal("the runner never ran a pass")
	}
}

// TestWireSagasWiresTheDispatchSweep is the composition-root guard: with
// the outbox and the dispatch leg configured, wireSagas must start the
// sweep. The pool is lazy (nothing here touches the database).
func TestWireSagasWiresTheDispatchSweep(t *testing.T) {
	for _, k := range []string{envCapabilityGroup, envDemandGroup, envCapacityGroup, envTransferGroup, envTransferFactGrp, envPackLevelGroup, envOutboxRelay, envHealthInterval, envRebalSchedule, envDispatchSweep} {
		t.Setenv(k, "")
	}
	t.Setenv(envHealthInterval, "0")
	t.Setenv(envKafkaBrokers, "127.0.0.1:1")
	t.Setenv(envPackLevelGroup, "nip-composition-root-test") // required with brokers; never started here
	t.Setenv(envPickPathID, "pick-path")
	t.Setenv(envDispatchPathID, "dispatch-path")
	pool, err := pgxpool.New(context.Background(), "postgres://nip:nip@127.0.0.1:1/nip?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	out, err := wireSagas(context.Background(), quietLogger(), pool, time.Minute)
	if err != nil {
		t.Fatalf("wireSagas: %v", err)
	}
	for _, c := range out.closers {
		_ = c()
	}
	if out.dispatchSweep == nil {
		t.Fatal("wireSagas did not wire the withheld-dispatch release sweep")
	}
}
