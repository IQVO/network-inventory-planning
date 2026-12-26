package kafka

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	kafkago "github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/claudioed/network-inventory-planning/internal/adapters/kafka/cloudevents"
	"github.com/claudioed/network-inventory-planning/internal/domain/planning"
	"github.com/claudioed/network-inventory-planning/internal/domain/transfer"
)

const secretValue = "operator-secret-42"

func recordSpans(t *testing.T) *tracetest.SpanRecorder {
	t.Helper()
	rec := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() {
		otel.SetTracerProvider(noop.NewTracerProvider())
		otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator())
	})
	return rec
}

// A reply whose payload has the wrong type is dead-lettered inside a consumer
// span, under a producer span, and no payload value reaches the span status or
// the x-dlq-error header.
func TestDeadLetterIsTracedAndNeverQuotesThePayload(t *testing.T) {
	rec := recordSpans(t)
	value := []byte(`{"specversion":"1.0","id":"e-1","source":"/x","type":"` + typeTransferStockAllocated +
		`","datacontenttype":"application/json","data":{"quantity":"` + secretValue + `"}}`)
	dlq := &anFakeDLQ{}
	claims := newFakeClaims()
	c := dlqReplyConsumer(&refusingReplyApplier{}, claims, dlq)

	ctx, span := startConsumeSpan(context.Background(), kafkago.Message{
		Topic:   InventoryTopic,
		Headers: []kafkago.Header{{Key: "traceparent", Value: []byte("00-0123456789abcdef0123456789abcdef-0123456789abcdef-01")}},
	})
	if err := c.HandleKafkaMessage(ctx, kafkago.Message{Topic: InventoryTopic, Value: value}); err != nil {
		t.Fatalf("HandleKafkaMessage: %v", err)
	}
	span.End()

	got := dlq.written()
	if len(got) != 1 {
		t.Fatalf("dead-lettered %d messages, want 1", len(got))
	}
	header := dlqHeader(got[0], "x-dlq-error")
	if !strings.Contains(header, `"quantity"`) || strings.Contains(header, secretValue) {
		t.Fatalf("x-dlq-error = %q, want the field name without its value", header)
	}

	spans := rec.Ended()
	if len(spans) != 2 {
		t.Fatalf("got %d spans, want producer and consumer", len(spans))
	}
	producer, consumer := spans[0], spans[1]
	if producer.SpanKind() != trace.SpanKindProducer || consumer.SpanKind() != trace.SpanKindConsumer {
		t.Fatalf("span kinds = %v, %v", producer.SpanKind(), consumer.SpanKind())
	}
	if consumer.SpanContext().TraceID().String() != "0123456789abcdef0123456789abcdef" {
		t.Fatal("consumer span did not join the producer trace")
	}
	if producer.Parent().SpanID() != consumer.SpanContext().SpanID() {
		t.Fatal("producer span is not a child of the consume span")
	}
	if !strings.Contains(dlqHeader(got[0], "traceparent"), producer.SpanContext().SpanID().String()) {
		t.Fatal("dead letter does not carry the producer span context")
	}
	if consumer.Status().Code != codes.Error || strings.Contains(consumer.Status().Description, secretValue) {
		t.Fatalf("consumer status = %+v", consumer.Status())
	}
}

func TestDescribeErrNeverQuotesPayloadValues(t *testing.T) {
	_, decodeErr := cloudevents.Decode([]byte(`{"specversion":"` + secretValue + `"}`))
	for name, err := range map[string]error{
		"cloudevents":  decodeErr,
		"data syntax":  dataError([]byte(`{"a":`+secretValue), &struct{}{}),
		"data other":   dataError([]byte(`{}`), &struct{}{}),
		"demand state": demandStateErr(),
		"reply line":   fmt.Errorf("%w: want %q, got %q", transfer.ErrReplyLineMismatch, "l", secretValue),
	} {
		if got := describeErr(err); got == "" || strings.Contains(got, secretValue) {
			t.Errorf("%s: describeErr = %q", name, got)
		}
	}
	if got := describeErr(errors.New("a\r\nb")); got != "ab" {
		t.Errorf("describeErr = %q, want line breaks stripped", got)
	}
}

func demandStateErr() error {
	_, err := planning.NewSiteSkuDemand("ord-1", 1, "WH1", "SKU-1", 1, time.Now(), planning.DemandState(secretValue), "v1")
	return err
}
