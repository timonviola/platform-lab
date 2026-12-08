// Package batch simulates the "midnight batch window": on a short interval
// (default 2 minutes, see BATCH_INTERVAL_SECONDS), order and invoice-issuing
// writes are rejected with 423 Locked while the IDoc outbound queue is
// drained. The short cadence keeps the lock window observable in tests and
// demos instead of once a night.
package batch

import (
	"context"
	"log/slog"
	"os"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/paper-company/erp-core/internal/idoc"
	"github.com/paper-company/erp-core/internal/telemetry"
)

// jobIDocExport is the erp.batch.runs job label for the window's IDoc drain.
const jobIDocExport = "idoc_export"

// Window owns the write-lock flag and runs the periodic batch job.
type Window struct {
	locked atomic.Bool
	pool   *pgxpool.Pool
	dirs   idoc.Dirs
}

func New(pool *pgxpool.Pool, dirs idoc.Dirs) *Window {
	return &Window{pool: pool, dirs: dirs}
}

// Locked reports whether business writes are currently locked.
func (w *Window) Locked() bool {
	return w.locked.Load()
}

// intervalFromEnv reads BATCH_INTERVAL_SECONDS (default 120s).
func intervalFromEnv() time.Duration {
	seconds := 120
	if v := os.Getenv("BATCH_INTERVAL_SECONDS"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			seconds = n
		}
	}
	return time.Duration(seconds) * time.Second
}

// Run starts the ticker loop; blocks until ctx is cancelled. Intended to run
// in its own goroutine.
func (w *Window) Run(ctx context.Context) {
	interval := intervalFromEnv()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			w.runOnce(ctx)
		}
	}
}

// runOnce opens the window, drains the IDoc queue and closes it. Each run is
// a root span (no inbound request to parent it), so its DB queries group
// under one trace.
func (w *Window) runOnce(ctx context.Context) {
	ctx, span := telemetry.Tracer.Start(ctx, "batch "+jobIDocExport, trace.WithSpanKind(trace.SpanKindInternal))
	defer span.End()

	if !w.locked.CompareAndSwap(false, true) {
		slog.Warn("batch window already open; skipping run")
		telemetry.BatchRun(ctx, jobIDocExport, telemetry.OutcomeLocked)
		return
	}
	slog.Info("midnight batch window (simulated) opening - locking writes")
	defer func() {
		w.locked.Store(false)
		slog.Info("midnight batch window (simulated) closed - writes unlocked")
	}()

	written, err := idoc.ProcessOutboundQueue(ctx, w.pool, w.dirs)
	if err != nil {
		slog.Error("batch window IDoc export failed", "error", err)
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		telemetry.BatchRun(ctx, jobIDocExport, telemetry.OutcomeError)
		return
	}
	slog.Info("batch window processed IDoc file(s)", "count", len(written))
	telemetry.BatchRun(ctx, jobIDocExport, telemetry.OutcomeOK)
}
