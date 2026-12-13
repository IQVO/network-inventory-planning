package usecases

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"testing"
	"time"

	"github.com/claudioed/network-inventory-planning/internal/application/ports"
	"github.com/claudioed/network-inventory-planning/internal/domain/transfer"
)

// withheldReader lists the fake repo's withheld PICKED transfers, the way
// the Postgres query does (id order, bounded).
type withheldReader struct {
	repo      *fakeTransferRepo
	lastLimit int
	err       error
}

func (w *withheldReader) ListDispatchWithheld(_ context.Context, limit int) ([]transfer.TransferID, error) {
	w.lastLimit = limit
	if w.err != nil {
		return nil, w.err
	}
	w.repo.mu.Lock()
	defer w.repo.mu.Unlock()
	ids := []transfer.TransferID{}
	for _, t := range w.repo.rows {
		if t.State() == transfer.StatePicked && t.DispatchWithheld() {
			ids = append(ids, t.ID())
		}
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	if len(ids) > limit {
		ids = ids[:limit]
	}
	return ids, nil
}

// conflictRepo fails UpdateState with the concurrency sentinel for one id.
type conflictRepo struct {
	*fakeTransferRepo
	conflictOn transfer.TransferID
}

func (c conflictRepo) UpdateState(ctx context.Context, t *transfer.InterWarehouseTransfer) error {
	if t.ID() == c.conflictOn {
		return fmt.Errorf("update transfer %s: %w", t.ID(), ports.ErrConcurrentUpdate)
	}
	return c.fakeTransferRepo.UpdateState(ctx, t)
}

var sweepNow = approveNow.Add(2 * time.Hour)

// seedWithheldTransfer drives a transfer to PICKED while the dispatch leg
// is unconfigured, so its dispatch demand is withheld.
func seedWithheldTransfer(t *testing.T, repo *fakeTransferRepo, pub *fakeEventPublisher) transfer.TransferID {
	t.Helper()
	// Seed in a private repo (the approval fixture reuses one idempotency
	// key), then move the row over so a test can hold several transfers.
	own := newFakeTransferRepo()
	id := seedAllocatedTransfer(t, own)
	defer func() { repo.rows[string(id)] = own.rows[string(id)] }()
	release := testReleaseConfig()
	release.DispatchPathID = ""
	pick := ApplyTransferPick{Transfers: own, Events: pub, UoW: passThroughUoW{}, Release: release}
	if err := pick.Execute(context.Background(), ApplyPickInput{
		TransferID: id, Picked: transfer.Picked{PickedQuantity: 4}, OccurredAt: approveNow.Add(10 * time.Minute),
	}); !errors.Is(err, ErrWorkReleaseNotConfigured) {
		t.Fatalf("seed pick: err = %v, want ErrWorkReleaseNotConfigured", err)
	}
	return id
}

func dispatchDemands(events []transfer.DomainEvent) []transfer.DemandReleased {
	var out []transfer.DemandReleased
	for _, e := range events {
		if d, ok := e.(transfer.DemandReleased); ok && d.WorkKind == transfer.WorkKindTransferDispatch {
			out = append(out, d)
		}
	}
	return out
}

func sweepFor(repo ports.TransferRepository, reader *withheldReader, pub *fakeEventPublisher, release WorkReleaseConfig) ReleaseWithheldDispatches {
	return ReleaseWithheldDispatches{
		Transfers: repo, Withheld: reader, Events: pub, UoW: passThroughUoW{},
		Release: release, Now: func() time.Time { return sweepNow },
	}
}

func TestAPickWithAnUnconfiguredDispatchLegIsRecordedAsWithheld(t *testing.T) {
	repo := newFakeTransferRepo()
	id := seedWithheldTransfer(t, repo, &fakeEventPublisher{})
	trf, err := repo.Load(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	if !trf.DispatchWithheld() {
		t.Fatal("PICKED without a dispatch demand must be recorded as withheld")
	}
}

func TestAConfiguredPickIsNotWithheld(t *testing.T) {
	repo := newFakeTransferRepo()
	id := seedPickedTransfer(t, repo)
	trf, _ := repo.Load(context.Background(), id)
	if trf.DispatchWithheld() {
		t.Fatal("a pick that released its dispatch demand must not be withheld")
	}
}

func TestSweepReleasesAWithheldDispatchOnceConfigured(t *testing.T) {
	repo := newFakeTransferRepo()
	id := seedWithheldTransfer(t, repo, &fakeEventPublisher{})
	reader := &withheldReader{repo: repo}

	// Still unconfigured: the sweep publishes nothing and keeps the flag.
	unconfigured := testReleaseConfig()
	unconfigured.DispatchPathID = ""
	pub := &fakeEventPublisher{}
	res, err := sweepFor(repo, reader, pub, unconfigured).Execute(context.Background())
	if err != nil || res != (DispatchSweepResult{}) || len(pub.events) != 0 {
		t.Fatalf("unconfigured sweep: res=%+v err=%v events=%+v", res, err, pub.events)
	}

	// Configured: exactly one dispatch demand, same id and quantity as a
	// pick-time release, and the flag is cleared.
	sweep := sweepFor(repo, reader, pub, testReleaseConfig())
	res, err = sweep.Execute(context.Background())
	if err != nil {
		t.Fatalf("sweep: %v", err)
	}
	if res.Released != 1 || res.Conflicts != 0 {
		t.Fatalf("res = %+v, want 1 released", res)
	}
	demands := dispatchDemands(pub.events)
	if len(demands) != 1 {
		t.Fatalf("dispatch demands = %+v, want exactly one", demands)
	}
	assertReleasedDemand(t, demands[0], id, pub.events)
	trf, _ := repo.Load(context.Background(), id)
	if trf.DispatchWithheld() || trf.State() != transfer.StatePicked {
		t.Fatalf("after sweep: withheld=%v state=%s", trf.DispatchWithheld(), trf.State())
	}

	// A second pass finds nothing: one publish per withheld transfer.
	res, err = sweep.Execute(context.Background())
	if err != nil || res.Released != 0 || len(dispatchDemands(pub.events)) != 1 {
		t.Fatalf("second sweep: res=%+v err=%v demands=%d", res, err, len(dispatchDemands(pub.events)))
	}
}

func assertReleasedDemand(t *testing.T, d transfer.DemandReleased, id transfer.TransferID, events []transfer.DomainEvent) {
	t.Helper()
	if d.DemandID != string(id)+":dispatch" || d.TransferRef != id || d.Quantity != 4 ||
		d.PathID != "transfer-dispatch-path" || !d.CPT.Equal(sweepNow.Add(3*time.Hour)) || !d.OccurredAt.Equal(sweepNow) {
		t.Fatalf("demand = %+v", d)
	}
	for _, e := range events {
		if _, ok := e.(transfer.StateAdvanced); ok {
			t.Fatalf("releasing a withheld demand is not a state change, got %+v", e)
		}
	}
}

func TestSweepIsBoundedByItsLimit(t *testing.T) {
	repo := newFakeTransferRepo()
	for i := 0; i < 3; i++ {
		seedWithheldTransfer(t, repo, &fakeEventPublisher{})
	}
	reader := &withheldReader{repo: repo}
	pub := &fakeEventPublisher{}
	sweep := sweepFor(repo, reader, pub, testReleaseConfig())
	sweep.Limit = 2

	res, err := sweep.Execute(context.Background())
	if err != nil || res.Released != 2 || reader.lastLimit != 2 {
		t.Fatalf("res=%+v err=%v limit=%d, want 2 released under limit 2", res, err, reader.lastLimit)
	}
	res, err = sweep.Execute(context.Background())
	if err != nil || res.Released != 1 {
		t.Fatalf("second pass: res=%+v err=%v, want the remaining 1", res, err)
	}
}

func TestSweepDefaultLimit(t *testing.T) {
	repo := newFakeTransferRepo()
	reader := &withheldReader{repo: repo}
	if _, err := sweepFor(repo, reader, &fakeEventPublisher{}, testReleaseConfig()).Execute(context.Background()); err != nil {
		t.Fatal(err)
	}
	if reader.lastLimit != DefaultDispatchSweepLimit {
		t.Fatalf("limit = %d, want %d", reader.lastLimit, DefaultDispatchSweepLimit)
	}
}

func TestSweepCountsAConflictAndContinues(t *testing.T) {
	repo := newFakeTransferRepo()
	first := seedWithheldTransfer(t, repo, &fakeEventPublisher{})
	second := seedWithheldTransfer(t, repo, &fakeEventPublisher{})
	reader := &withheldReader{repo: repo}
	pub := &fakeEventPublisher{}
	sweep := sweepFor(conflictRepo{fakeTransferRepo: repo, conflictOn: first}, reader, pub, testReleaseConfig())

	res, err := sweep.Execute(context.Background())
	if err != nil {
		t.Fatalf("a conflict is not a failure: %v", err)
	}
	if res.Released != 1 || res.Conflicts != 1 {
		t.Fatalf("res = %+v, want 1 released + 1 conflict", res)
	}
	demands := dispatchDemands(pub.events)
	if len(demands) != 1 || demands[0].TransferRef != second {
		t.Fatalf("demands = %+v, want only %s", demands, second)
	}
}

func TestSweepSkipsATransferThatLeftPickedMeanwhile(t *testing.T) {
	repo := newFakeTransferRepo()
	id := seedWithheldTransfer(t, repo, &fakeEventPublisher{})
	// The reader saw it withheld, but a dispatched fact won the race.
	stale := &staleReader{ids: []transfer.TransferID{id}}
	dispatched := ApplyTransferDispatched{Transfers: repo, UoW: passThroughUoW{}}
	if err := dispatched.Execute(context.Background(), FactInput{TransferID: id, OccurredAt: sweepNow}); err != nil {
		t.Fatal(err)
	}
	pub := &fakeEventPublisher{}
	sweep := ReleaseWithheldDispatches{
		Transfers: repo, Withheld: stale, Events: pub, UoW: passThroughUoW{},
		Release: testReleaseConfig(), Now: func() time.Time { return sweepNow },
	}
	res, err := sweep.Execute(context.Background())
	if err != nil || res.Released != 0 || res.Skipped != 1 || len(pub.events) != 0 {
		t.Fatalf("res=%+v err=%v events=%+v", res, err, pub.events)
	}
}

type staleReader struct{ ids []transfer.TransferID }

func (s *staleReader) ListDispatchWithheld(context.Context, int) ([]transfer.TransferID, error) {
	return s.ids, nil
}

func TestSweepReturnsAReadFailure(t *testing.T) {
	repo := newFakeTransferRepo()
	reader := &withheldReader{repo: repo, err: errors.New("db down")}
	if _, err := sweepFor(repo, reader, &fakeEventPublisher{}, testReleaseConfig()).Execute(context.Background()); err == nil {
		t.Fatal("a failed read must surface so the runner logs it")
	}
}
