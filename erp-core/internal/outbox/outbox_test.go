package outbox

import (
	"context"
	"testing"

	"go.opentelemetry.io/otel/trace"

	"github.com/paper-company/erp-core/internal/dbtest"
)

// writeAndReadTraceparent writes one outbox row under ctx and returns the
// stored traceparent column (nil for NULL). The row is read back inside the
// same transaction, so a concurrent TRUNCATE from another package's tests
// cannot remove it in between.
func writeAndReadTraceparent(t *testing.T, ctx context.Context, aggregateID string) *string {
	t.Helper()
	pool := dbtest.OpenPool(t)

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck
	if err := Write(ctx, tx, "order", aggregateID, "order.created", map[string]any{"order_id": aggregateID}); err != nil {
		t.Fatalf("Write: %v", err)
	}

	var got *string
	if err := tx.QueryRow(ctx,
		`SELECT traceparent FROM outbox_events WHERE aggregate_id = $1`, aggregateID,
	).Scan(&got); err != nil {
		t.Fatalf("select traceparent: %v", err)
	}
	return got
}

func TestWrite_StoresTraceparentOfActiveSpan(t *testing.T) {
	traceID, _ := trace.TraceIDFromHex("4bf92f3577b34da6a3ce929d0e0e4736")
	spanID, _ := trace.SpanIDFromHex("00f067aa0ba902b7")
	sc := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    traceID,
		SpanID:     spanID,
		TraceFlags: trace.FlagsSampled,
	})
	ctx := trace.ContextWithSpanContext(context.Background(), sc)

	got := writeAndReadTraceparent(t, ctx, "ord-traced")

	want := "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	if got == nil || *got != want {
		t.Fatalf("traceparent = %v, want %q", deref(got), want)
	}
}

func TestWrite_StoresNullWithoutSpan(t *testing.T) {
	got := writeAndReadTraceparent(t, context.Background(), "ord-untraced")
	if got != nil {
		t.Fatalf("traceparent = %q, want NULL", *got)
	}
}

func deref(s *string) string {
	if s == nil {
		return "<NULL>"
	}
	return *s
}
