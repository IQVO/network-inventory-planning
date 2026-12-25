package kafka

import (
	"context"
	"strings"
	"testing"

	kafkago "github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
)

func TestRelaySinkSendOpensProducerSpanUnderTheStoredTrace(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() {
		otel.SetTracerProvider(noop.NewTracerProvider())
		otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator())
	})

	var sent kafkago.Message
	sink := &RelaySink{send: func(_ context.Context, m kafkago.Message) error { sent = m; return nil }}
	stored := []kafkago.Header{{Key: "traceparent", Value: []byte("00-0123456789abcdef0123456789abcdef-0123456789abcdef-01")}}
	if err := sink.Send(context.Background(), Encoded{Topic: TransferTopic, Headers: stored}); err != nil {
		t.Fatal(err)
	}

	spans := rec.Ended()
	if len(spans) != 1 || spans[0].SpanKind() != trace.SpanKindProducer {
		t.Fatalf("spans = %v, want one producer span", spans)
	}
	if spans[0].Parent().SpanID().String() != "0123456789abcdef" {
		t.Fatal("producer span is not a child of the stored trace context")
	}
	if len(sent.Headers) != 1 || !strings.Contains(string(sent.Headers[0].Value), spans[0].SpanContext().SpanID().String()) {
		t.Fatalf("sent headers = %v, want the producer span context", sent.Headers)
	}
	if !strings.HasSuffix(string(stored[0].Value), "-0123456789abcdef-01") {
		t.Fatal("the stored headers were modified")
	}
}
