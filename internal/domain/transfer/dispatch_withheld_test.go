package transfer

import (
	"errors"
	"testing"
	"time"
)

func TestWithholdDispatchMarksAPickedTransfer(t *testing.T) {
	trf := allocatedForTest(t)
	pickedForTest(t, trf, 10)

	if trf.DispatchWithheld() {
		t.Fatal("a fresh PICKED transfer must not be withheld")
	}
	before := len(trf.Audit())
	if err := trf.WithholdDispatch(); err != nil {
		t.Fatalf("withhold: %v", err)
	}
	if !trf.DispatchWithheld() {
		t.Fatal("DispatchWithheld() = false after WithholdDispatch")
	}
	// Withholding adds no audit entry: it rides the pick's own write.
	if got := len(trf.Audit()); got != before {
		t.Fatalf("audit entries = %d, want %d", got, before)
	}
}

func TestWithholdDispatchRefusedOutsidePicked(t *testing.T) {
	trf := allocatedForTest(t)
	err := trf.WithholdDispatch()
	var illegal *IllegalTransitionError
	if !errors.As(err, &illegal) {
		t.Fatalf("withhold on ALLOCATED: err = %v, want IllegalTransitionError", err)
	}
	if trf.DispatchWithheld() {
		t.Fatal("a refused withhold must leave the flag clear")
	}
}

func TestReleaseWithheldDispatchClearsTheFlagAndAudits(t *testing.T) {
	trf := allocatedForTest(t)
	pickedForTest(t, trf, 10)
	if err := trf.WithholdDispatch(); err != nil {
		t.Fatalf("withhold: %v", err)
	}
	before := len(trf.Audit())
	at := factNow.Add(30 * time.Minute)

	if err := trf.ReleaseWithheldDispatch(at); err != nil {
		t.Fatalf("release: %v", err)
	}
	if trf.DispatchWithheld() {
		t.Fatal("flag still set after release")
	}
	if trf.State() != StatePicked {
		t.Fatalf("state = %s, want PICKED (releasing the demand is not a transition)", trf.State())
	}
	audit := trf.Audit()
	if len(audit) != before+1 {
		t.Fatalf("audit entries = %d, want %d", len(audit), before+1)
	}
	last := audit[len(audit)-1]
	if last.From != StatePicked || last.To != StatePicked || last.Event != EventDispatchDemandReleased || !last.OccurredAt.Equal(at) {
		t.Fatalf("last audit = %+v", last)
	}
	if !trf.UpdatedAt().Equal(at) {
		t.Fatalf("updatedAt = %s, want %s", trf.UpdatedAt(), at)
	}
}

func TestReleaseWithheldDispatchRefusedWhenNotWithheld(t *testing.T) {
	trf := allocatedForTest(t)
	pickedForTest(t, trf, 10)
	before := len(trf.Audit())
	if err := trf.ReleaseWithheldDispatch(factNow); !errors.Is(err, ErrDispatchNotWithheld) {
		t.Fatalf("err = %v, want ErrDispatchNotWithheld", err)
	}
	if len(trf.Audit()) != before {
		t.Fatal("a refused release must not append audit")
	}
}

func TestLeavingPickedClearsTheWithheldFlag(t *testing.T) {
	trf := allocatedForTest(t)
	pickedForTest(t, trf, 10)
	if err := trf.WithholdDispatch(); err != nil {
		t.Fatalf("withhold: %v", err)
	}
	if err := trf.MarkDispatched(factNow.Add(time.Minute)); err != nil {
		t.Fatalf("dispatched: %v", err)
	}
	if trf.DispatchWithheld() {
		t.Fatal("an IN_TRANSIT transfer must not stay withheld")
	}
	if err := trf.ReleaseWithheldDispatch(factNow.Add(2 * time.Minute)); err == nil {
		t.Fatal("release after dispatch must be refused")
	}
}

func TestRehydrateRestoresTheWithheldFlag(t *testing.T) {
	back := Rehydrate(Snapshot{ID: "t-1", State: StatePicked, DispatchWithheld: true})
	if !back.DispatchWithheld() {
		t.Fatal("rehydrated transfer lost the withheld flag")
	}
}
