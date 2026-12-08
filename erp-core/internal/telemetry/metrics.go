package telemetry

import (
	"context"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

const instrumentationName = "github.com/paper-company/erp-core"

// Tracer is erp-core's tracer for spans not covered by otelhttp/otelpgx.
// Global-delegating, so it is valid before Setup runs.
var Tracer trace.Tracer = otel.Tracer(instrumentationName)

// Business instruments. Created against the global (delegating) meter
// provider, so they pick up the SDK provider once Setup installs it.
var (
	ordersCreated       metric.Int64Counter
	outboxEventsWritten metric.Int64Counter
	batchRuns           metric.Int64Counter
)

func init() {
	m := otel.Meter(instrumentationName)
	ordersCreated, _ = m.Int64Counter("erp.orders.created",
		metric.WithDescription("Orders committed, from any channel (REST or IDoc import)."),
		metric.WithUnit("{order}"))
	outboxEventsWritten, _ = m.Int64Counter("erp.outbox.events.written",
		metric.WithDescription("outbox_events rows committed together with their business write."),
		metric.WithUnit("{event}"))
	batchRuns, _ = m.Int64Counter("erp.batch.runs",
		metric.WithDescription("Batch window job runs by outcome."),
		metric.WithUnit("{run}"))
}

// Batch run outcomes for erp.batch.runs.
const (
	OutcomeOK     = "ok"
	OutcomeLocked = "locked"
	OutcomeError  = "error"
)

// OrderCreated records one committed order.
func OrderCreated(ctx context.Context) {
	ordersCreated.Add(ctx, 1)
}

// OutboxEventWritten records one committed outbox row.
func OutboxEventWritten(ctx context.Context, eventType string) {
	outboxEventsWritten.Add(ctx, 1, metric.WithAttributes(attribute.String("event_type", eventType)))
}

// BatchRun records one batch job run. The attribute is batch.job, not job:
// Prometheus reserves `job` for the scrape/service identity and would overwrite it.
func BatchRun(ctx context.Context, job, outcome string) {
	batchRuns.Add(ctx, 1, metric.WithAttributes(
		attribute.String("batch.job", job), attribute.String("outcome", outcome)))
}
