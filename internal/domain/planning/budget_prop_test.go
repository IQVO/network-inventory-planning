package planning

import (
	"testing"
	"time"

	"pgregory.net/rapid"
)

// TestBuildSnapshotRefusesNonPositiveBudgetProp: a freshness budget of zero or less is refused
// for any input (a zero budget would make every fact stale and silently plan nothing), while
// the same input with the smallest positive budget is never refused for that reason.
func TestBuildSnapshotRefusesNonPositiveBudgetProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		in, _ := pbtDrawInput(t)
		if len(in.Capabilities) == 0 || len(in.Demands) == 0 || len(in.Plans) == 0 {
			t.Skip("an empty read model is refused before the budget is checked")
		}
		in.MaxStaleness = -time.Duration(rapid.IntRange(0, 3600).Draw(t, "negSec")) * time.Second
		if _, err := BuildSnapshot(in); err == nil || err.Error() != "planning snapshot: max staleness must be positive" {
			t.Fatalf("budget %s: got %v, want the non-positive budget refusal", in.MaxStaleness, err)
		}
		in.MaxStaleness = time.Nanosecond
		if _, err := BuildSnapshot(in); err != nil && err.Error() == "planning snapshot: max staleness must be positive" {
			t.Fatalf("a positive budget was refused as non-positive")
		}
	})
}
