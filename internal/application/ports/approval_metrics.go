package ports

import "context"

// ApprovalMetrics counts transfer approval attempts. outcome and reason are
// closed sets chosen by the use case, never request values.
type ApprovalMetrics interface {
	TransferApproval(ctx context.Context, outcome, reason string)
}
