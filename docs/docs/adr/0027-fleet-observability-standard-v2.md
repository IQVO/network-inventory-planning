# ADR-0027: Fleet observability standard v2

Status: Accepted

## Context

ADR 0012 added OTLP export and ADR 0013 one HTTP middleware order. Left open:
logs carried no trace ids, Postgres queries, Kafka publishes and consumes and
MCP tool calls had no spans, the chart set the OpenTelemetry env only on the
API, there was no business counter, and decode errors put message payloads into
logs and the `x-dlq-error` header.

## Decision

1. Every binary logs JSON to stdout through `telemetry.WithTraceContext`.
2. All HTTP servers use `adapters/httpobs`: one chain, `/healthz` and
   `/readyz` excluded.
3. Both pgx pools use `otelpgx` (statement text, never bound values) and report
   pool statistics. SQLSTATE class 22 errors are not recorded on query spans,
   because their message quotes the value.
4. The outbox relay and the dead-letter writers open producer spans; the
   consume loop opens one consumer span per message.
5. MCP tool calls and A2A skills open one span each. Client-chosen names never
   reach a span.
6. `network_inventory_planning.transfer.approved` counts approval attempts by
   `outcome` and `reason`, behind `ports.ApprovalMetrics`.
7. The chart renders `ENVIRONMENT`, `SERVICE_VERSION`,
   `OTEL_EXPORTER_OTLP_ENDPOINT` and `OTEL_SERVICE_NAME` on every Go component.
8. Decode, parse, validation and Postgres errors are described by class, field
   and offset. Their own text is never logged, put on a span or written to
   `x-dlq-error`.

## Consequences

- The API's log format changes from text on stderr to JSON on stdout.
- `x-dlq-error` is less detailed; the dead letter still carries the raw message.
- The console remote (static nginx) has no browser telemetry.
