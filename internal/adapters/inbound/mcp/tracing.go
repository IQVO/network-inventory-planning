package mcp

import (
	"context"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
)

const tracerName = "github.com/claudioed/network-inventory-planning/internal/adapters/inbound/mcp"

// toolSpans opens one span per tools/call, including calls the SDK refuses.
// Tool names are client-chosen, so only registered ones reach the span; error
// texts quote arguments, so the status is a fixed reason.
func toolSpans(next mcp.MethodHandler) mcp.MethodHandler {
	return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
		if method != "tools/call" {
			return next(ctx, method, req)
		}
		name := "unknown"
		if params, ok := req.GetParams().(*mcp.CallToolParamsRaw); ok {
			switch params.Name {
			case "get_transfer", "list_transfers", "find_stuck_transfers", "simulate_transfer_options":
				name = params.Name
			}
		}
		ctx, span := otel.Tracer(tracerName).Start(ctx, "mcp.tool "+name)
		defer span.End()
		span.SetAttributes(attribute.String("mcp.tool.name", name))

		result, err := next(ctx, method, req)
		if res, ok := result.(*mcp.CallToolResult); err != nil || (ok && res != nil && res.IsError) {
			span.SetStatus(codes.Error, "tool call failed")
		}
		return result, err
	}
}
