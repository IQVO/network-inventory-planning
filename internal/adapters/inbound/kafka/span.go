package kafka

import (
	"context"

	kafkago "github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
	"go.opentelemetry.io/otel/trace"
)

const tracerName = "github.com/claudioed/network-inventory-planning/internal/adapters/inbound/kafka"

// startConsumeSpan opens the consumer span of msg, child of the producer
// context carried in its headers.
func startConsumeSpan(ctx context.Context, msg kafkago.Message) (context.Context, trace.Span) {
	ctx = otel.GetTextMapPropagator().Extract(ctx, headerCarrier{headers: &msg.Headers})
	return otel.Tracer(tracerName).Start(ctx, "kafka.consume "+msg.Topic,
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(messagingAttributes(msg.Topic, "process")...))
}

// markFailed records a fixed or payload-free reason on ctx's span.
func markFailed(ctx context.Context, reason string) {
	trace.SpanFromContext(ctx).SetStatus(codes.Error, reason)
}

// publishDeadLetter wraps one dead-letter publish in a producer span, child
// of the failed consume span, and replaces the message's traceparent.
func publishDeadLetter(ctx context.Context, w DeadLetterWriter, msg kafkago.Message) error {
	topic := ""
	if fixed, ok := w.(*kafkago.Writer); ok {
		topic = fixed.Topic
	}
	ctx, span := otel.Tracer(tracerName).Start(ctx, "kafka.publish dlq",
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(messagingAttributes(topic, "publish")...))
	defer span.End()
	msg.Headers = append([]kafkago.Header{}, msg.Headers...)
	otel.GetTextMapPropagator().Inject(ctx, headerCarrier{headers: &msg.Headers})
	err := w.WriteMessages(ctx, msg)
	if err != nil {
		span.SetStatus(codes.Error, "dead-letter publish failed")
	}
	return err
}

func messagingAttributes(topic, operation string) []attribute.KeyValue {
	return []attribute.KeyValue{
		semconv.MessagingSystemKafka,
		semconv.MessagingDestinationName(topic),
		semconv.MessagingOperationName(operation),
	}
}
