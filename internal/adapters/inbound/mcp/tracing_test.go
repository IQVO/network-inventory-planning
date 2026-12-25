package mcp_test

import (
	"context"
	"testing"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace/noop"

	inboundmcp "github.com/claudioed/network-inventory-planning/internal/adapters/inbound/mcp"
)

func TestToolCallsOpenOneSpanWithBoundedNames(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	t.Cleanup(func() { otel.SetTracerProvider(noop.NewTracerProvider()) })

	session := connectSession(t, inboundmcp.Deps{})
	for _, name := range []string{"list_transfers", "client-chosen-name"} {
		// Both fail: the read side is not wired, and the second tool does not exist.
		_, _ = session.CallTool(context.Background(), &sdk.CallToolParams{Name: name, Arguments: map[string]any{}})
	}

	spans := rec.Ended()
	if len(spans) != 2 || spans[0].Name() != "mcp.tool list_transfers" || spans[1].Name() != "mcp.tool unknown" {
		t.Fatalf("spans = %v", spans)
	}
	for _, s := range spans {
		if s.Status().Code != codes.Error || s.Status().Description != "tool call failed" {
			t.Errorf("%s status = %+v", s.Name(), s.Status())
		}
	}
}
