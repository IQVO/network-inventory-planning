package kafka

import (
	"context"

	kafkago "github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
	"go.opentelemetry.io/otel/trace"
)

// headerCarrier adapts a kafka-go header slice to
// propagation.TextMapCarrier, so the W3C traceparent/tracestate the
// propagator emits rides along with the message — the same shape as
// inventory-storage's outbound carrier (ADR 0007): a downstream consumer
// that Extracts from the same headers gets a span parented to the publish
// span in this process. kafka-go has no built-in OTel instrumentation;
// this small adapter is what makes a trace span the broker.
//
// It holds a *pointer* to the slice because Set has to append when a key
// is not already present.
type headerCarrier struct {
	headers *[]kafkago.Header
}

var _ propagation.TextMapCarrier = headerCarrier{}

// Get returns the value of the first header with the given key, or "".
func (c headerCarrier) Get(key string) string {
	for _, h := range *c.headers {
		if h.Key == key {
			return string(h.Value)
		}
	}
	return ""
}

// Set replaces the first header with the given key, or appends one.
// Replacing rather than appending keeps a re-published message from
// carrying two conflicting traceparents.
func (c headerCarrier) Set(key, value string) {
	for i := range *c.headers {
		if (*c.headers)[i].Key == key {
			(*c.headers)[i].Value = []byte(value)
			return
		}
	}
	*c.headers = append(*c.headers, kafkago.Header{Key: key, Value: []byte(value)})
}

// Keys lists every header key present.
func (c headerCarrier) Keys() []string {
	keys := make([]string, 0, len(*c.headers))
	for _, h := range *c.headers {
		keys = append(keys, h.Key)
	}
	return keys
}

const tracerName = "github.com/claudioed/network-inventory-planning/internal/adapters/outbound/kafka"

// startProducerSpan opens the producer span of one outbox row, child of the
// trace stored in its headers at write time, and returns a copy of the
// message carrying that span's context.
func startProducerSpan(ctx context.Context, msg kafkago.Message) (context.Context, kafkago.Message, trace.Span) {
	headers := append([]kafkago.Header{}, msg.Headers...)
	carrier := headerCarrier{headers: &headers}
	ctx, span := otel.Tracer(tracerName).Start(otel.GetTextMapPropagator().Extract(ctx, carrier),
		"kafka.publish "+msg.Topic,
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(
			semconv.MessagingSystemKafka,
			semconv.MessagingDestinationName(msg.Topic),
			semconv.MessagingOperationName("publish"),
		))
	otel.GetTextMapPropagator().Inject(ctx, carrier)
	msg.Headers = headers
	return ctx, msg, span
}
