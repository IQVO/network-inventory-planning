package telemetry

import (
	"context"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

const meterName = "github.com/claudioed/network-inventory-planning"

// ApprovalMetrics implements ports.ApprovalMetrics with the counter
// network_inventory_planning.transfer.approved.
type ApprovalMetrics struct {
	approved metric.Int64Counter
}

// NewApprovalMetrics registers the counter on the global MeterProvider, so
// call it after Setup.
func NewApprovalMetrics() (*ApprovalMetrics, error) {
	c, err := otel.Meter(meterName).Int64Counter("network_inventory_planning.transfer.approved",
		metric.WithDescription("Transfer approval attempts by outcome and reason."))
	if err != nil {
		return nil, err
	}
	return &ApprovalMetrics{approved: c}, nil
}

// TransferApproval counts one attempt.
func (m *ApprovalMetrics) TransferApproval(ctx context.Context, outcome, reason string) {
	m.approved.Add(ctx, 1, metric.WithAttributes(
		attribute.String("outcome", outcome), attribute.String("reason", reason)))
}
