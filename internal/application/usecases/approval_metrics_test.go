package usecases

import (
	"context"
	"testing"
)

type approvalCounts []string

func (c *approvalCounts) TransferApproval(_ context.Context, outcome, reason string) {
	*c = append(*c, outcome+"/"+reason)
}

func TestApproveTransferCountsEveryAttempt(t *testing.T) {
	var counts approvalCounts
	uc := approveUseCase(newFakeTransferRepo(), &fakeEventPublisher{}, approveFacts(), nil)
	uc.Metrics = &counts

	in := baseApprovalInput()
	_, _ = uc.Execute(context.Background(), in)
	_, _ = uc.Execute(context.Background(), in)
	conflicting := in
	conflicting.Quantity++
	_, _ = uc.Execute(context.Background(), conflicting)
	invalid := in
	invalid.IdempotencyKey = ""
	_, _ = uc.Execute(context.Background(), invalid)

	want := []string{"approved/none", "replayed/none", "rejected/idempotency_conflict", "rejected/invalid_request"}
	if len(counts) != len(want) {
		t.Fatalf("counts = %v, want %v", counts, want)
	}
	for i := range want {
		if counts[i] != want[i] {
			t.Fatalf("counts = %v, want %v", counts, want)
		}
	}
}
