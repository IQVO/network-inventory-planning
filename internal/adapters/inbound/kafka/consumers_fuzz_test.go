package kafka

import (
	"context"
	"encoding/json"
	"testing"

	kafkago "github.com/segmentio/kafka-go"

	"github.com/claudioed/network-inventory-planning/internal/analytics/report"
	"github.com/claudioed/network-inventory-planning/internal/application/usecases"
)

// Never-failing fakes: with them EVERY outcome of a consumer is a deterministic one (not a
// CloudEvent, unknown type, malformed payload, domain-refused payload, dead-lettered poison),
// and the consumer contract is that those are logged / dead-lettered and returned as nil. A
// non-nil error would make the run loop retry a poison message forever; a panic would kill the
// process. The claim fake always grants the claim (the shared fakeClaims dedupes by id, which
// would turn every repeated fuzz id into the "already processed" early return).
type (
	fzClaims     struct{}
	fzUoW        struct{}
	fzDLQ        struct{}
	fzPackLevels struct{}
	fzReplies    struct{}
	fzFacts      struct{}
	fzProjection struct{}
)

func (fzClaims) Claim(context.Context, string, string) (bool, error) { return true, nil }

func (fzUoW) Do(ctx context.Context, fn func(context.Context) error) error { return fn(ctx) }

func (fzDLQ) WriteMessages(context.Context, ...kafkago.Message) error { return nil }
func (fzDLQ) Close() error                                            { return nil }

func (fzPackLevels) Declared(context.Context, usecases.PackLevelDeclaredChange) (usecases.PackLevelOutcome, error) {
	return usecases.PackLevelApplied, nil
}

func (fzPackLevels) Retired(context.Context, usecases.PackLevelRetiredChange) (usecases.PackLevelOutcome, error) {
	return usecases.PackLevelApplied, nil
}

func (fzReplies) ApplyAllocation(context.Context, usecases.ApplyAllocationInput) error { return nil }
func (fzReplies) ApplyRejection(context.Context, usecases.ApplyRejectionInput) error   { return nil }
func (fzReplies) ApplyReceiptStaged(context.Context, usecases.ApplyReceiptStagedInput) error {
	return nil
}
func (fzReplies) ApplyStowed(context.Context, usecases.ApplyStowInput) error       { return nil }
func (fzReplies) ApplyReleased(context.Context, usecases.ApplyReleasedInput) error { return nil }

func (fzFacts) ApplyPick(context.Context, usecases.ApplyPickInput) error  { return nil }
func (fzFacts) ApplyDispatched(context.Context, usecases.FactInput) error { return nil }
func (fzFacts) ApplyArrival(context.Context, usecases.FactInput) error    { return nil }
func (fzProjection) Apply(context.Context, report.Event) (bool, error)    { return true, nil }

// fzEventTypes are the CloudEvents types the consumers dispatch on, plus one they must ignore.
// The fuzzer picks one by index so a mutated payload reaches every decode path, not just the
// "unknown type" early return.
var fzEventTypes = []string{
	typeSiteCapabilityChanged,
	typeSiteSkuDemandChanged,
	typeCapacityPlanPublished,
	typePackLevelDeclared,
	typePackLevelRetired,
	typeTransferPicked,
	typeTransferDispatched,
	typeTransferArrived,
	typeTransferStockAllocated,
	typeTransferStockAllocationRejected,
	typeTransferStockAllocationReleased,
	typeTransferReceiptStaged,
	typeTransferStockStowed,
	"com.warehouse.wes.network-inventory-planning.saga.StateAdvanced",
	"com.warehouse.wes.network-inventory-planning.saga.StuckDetected",
	"com.warehouse.wes.network-inventory-planning.saga.RebalanceRunCompleted",
	"com.warehouse.wms.somebody.else.Unrelated",
}

type fzConsumer struct {
	name   string
	handle func(context.Context, kafkago.Message) error
}

func fzConsumers() []fzConsumer {
	lg := quietLogger()
	bytesOnly := func(h func(context.Context, []byte) error) func(context.Context, kafkago.Message) error {
		return func(ctx context.Context, m kafkago.Message) error { return h(ctx, m.Value) }
	}
	return []fzConsumer{
		{"site-capability", bytesOnly((&SiteCapabilityConsumer{Capabilities: newFakeCapabilities(), ProcessedEvents: fzClaims{}, UoW: fzUoW{}, Logger: lg}).HandleMessage)},
		{"site-sku-demand", bytesOnly((&SiteSkuDemandConsumer{Demands: newFakeDemands(), ProcessedEvents: fzClaims{}, UoW: fzUoW{}, Logger: lg}).HandleMessage)},
		{"capacity-plan", bytesOnly((&CapacityPlanConsumer{Plans: newFakePlans(), ProcessedEvents: fzClaims{}, UoW: fzUoW{}, Logger: lg}).HandleMessage)},
		{"pack-level", (&PackLevelConsumer{Applier: fzPackLevels{}, ProcessedEvents: fzClaims{}, UoW: fzUoW{}, Logger: lg, DLQ: fzDLQ{}}).HandleKafkaMessage},
		{"transfer-reply", (&TransferReplyConsumer{Applier: fzReplies{}, ProcessedEvents: fzClaims{}, UoW: fzUoW{}, Logger: lg, DLQ: fzDLQ{}}).HandleKafkaMessage},
		{"transfer-fact", (&TransferFactConsumer{Applier: fzFacts{}, ProcessedEvents: fzClaims{}, UoW: fzUoW{}, Logger: lg, DLQ: fzDLQ{}}).HandleKafkaMessage},
		{"analytics", (&AnalyticsConsumer{Projection: fzProjection{}, DLQ: fzDLQ{}, Logger: lg}).HandleMessage},
	}
}

func fzCloudEvent(id, typ, subject string, data []byte) []byte {
	env := map[string]any{
		"specversion": "1.0", "id": id, "source": "/fuzz", "type": typ, "subject": subject,
		"time": "2026-10-08T14:00:00Z", "datacontenttype": "application/json",
	}
	if json.Valid(data) {
		env["data"] = json.RawMessage(data)
	} else {
		env["data"] = string(data)
	}
	b, err := json.Marshal(env)
	if err != nil {
		return nil
	}
	return b
}

// FuzzConsumersHandleEventData: a well-formed CloudEvents 1.0 envelope around ANY data payload
// never panics a consumer and never makes it return an error (deterministic problems are
// logged or dead-lettered, never retried).
func FuzzConsumersHandleEventData(f *testing.F) {
	f.Add(uint8(0), "ev-1", "SITE-1", []byte(`{"site_code":"S1","transfer_origin_enabled":true,"transfer_destination_enabled":false,"capability_revision":3}`))
	f.Add(uint8(1), "ev-2", "o1", []byte(`{"source_order_id":"o1","line_no":1,"site_id":"S1","sku":"SKU-1","demanded_units":5,"due_at":"2026-10-09T00:00:00Z","state":"OPEN","assignment_version":"v1"}`))
	f.Add(uint8(2), "ev-3", "p1", []byte(`{"plan_id":"p1","site_id":"S1","window_start":"2026-10-08T00:00:00Z","window_end":"2026-10-09T00:00:00Z","assigned_demand":1.5}`))
	f.Add(uint8(3), "ev-4", "SKU-1", []byte(`{"sku":"SKU-1","level":"CASE","gtin":"00012345678905","units_per_pack":12,"effective_from":"2026-10-08T00:00:00Z","version":1}`))
	f.Add(uint8(5), "ev-5", "t1", []byte(`{"transfer_ref":"t1","quantity":-3}`))
	f.Add(uint8(8), "ev-6", "t1", []byte(`{"transfer_id":"t1","allocations":[{"quantity":"x"}],"expires_at":"nope"}`))
	f.Add(uint8(9), "ev-7", "t1", []byte(`{"transfer_id":"t1","reason":"BOGUS"}`))
	f.Add(uint8(13), "ev-8", "t1", []byte(`{"transfer_id":"t1","to":"ALLOCATED","age_seconds":-1}`))
	f.Add(uint8(14), "ev-9", "t1", []byte(`null`))
	f.Add(uint8(15), "", "", []byte(`[]`))
	consumers := fzConsumers()
	f.Fuzz(func(t *testing.T, typeIdx uint8, id, subject string, data []byte) {
		typ := fzEventTypes[int(typeIdx)%len(fzEventTypes)]
		raw := fzCloudEvent(id, typ, subject, data)
		if raw == nil {
			t.Skip()
		}
		for _, c := range consumers {
			if err := c.handle(context.Background(), kafkago.Message{Topic: "t", Value: raw}); err != nil {
				t.Fatalf("%s consumer returned %v for a never-failing dependency (type %s, data %q)", c.name, err, typ, data)
			}
		}
	})
}

// FuzzConsumersHandleRawMessage: any bytes at all on the topic never panic a consumer and never
// make it return an error (a non-CloudEvent is logged and skipped).
func FuzzConsumersHandleRawMessage(f *testing.F) {
	f.Add([]byte(`{}`))
	f.Add([]byte(`not json`))
	f.Add([]byte(`{"specversion":"1.0","id":"1","source":"/s","type":"` + typeTransferPicked + `"}`))
	f.Add([]byte(`{"specversion":"0.3","id":"1","source":"/s","type":"x"}`))
	f.Add([]byte{0x00, 0xff, '{'})
	consumers := fzConsumers()
	f.Fuzz(func(t *testing.T, raw []byte) {
		for _, c := range consumers {
			if err := c.handle(context.Background(), kafkago.Message{Topic: "t", Value: raw}); err != nil {
				t.Fatalf("%s consumer returned %v for raw %q", c.name, err, raw)
			}
		}
	})
}
