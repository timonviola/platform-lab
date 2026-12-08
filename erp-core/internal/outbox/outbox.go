// Package outbox writes the transactional outbox row (contract in README.md
// and docs/contracts.md) and emits the best-effort webhook notification.
package outbox

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel/propagation"
)

// Write inserts an outbox_events row within the given transaction/connection
// — caller is responsible for committing in the SAME transaction as the
// related business-entity write (per docs/contracts.md).
//
// The W3C traceparent of the span active in ctx is stored with the row, so
// event-backbone can parent its publish span on the request that caused the
// event even though the relay runs asynchronously. Callers must pass the
// request context, not context.Background().
func Write(ctx context.Context, tx pgx.Tx, aggregateType, aggregateID, eventType string, payload any) error {
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx,
		`INSERT INTO outbox_events (id, aggregate_type, aggregate_id, event_type, payload_json, created_at, traceparent)
		 VALUES ($1, $2, $3, $4, $5, now(), $6)`,
		uuid.NewString(), aggregateType, aggregateID, eventType, string(body), traceparent(ctx),
	)
	return err
}

// traceparent returns the W3C traceparent header value for the span in ctx,
// or nil (stored as NULL) when ctx carries no valid span context. The
// TraceContext propagator is used directly so the value does not depend on
// the globally configured propagator.
func traceparent(ctx context.Context) *string {
	carrier := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, carrier)
	v := carrier.Get("traceparent")
	if v == "" {
		return nil
	}
	return &v
}

// Envelope is the webhook envelope: the canonical envelope from
// docs/contracts.md without trace_id. Cross-service correlation travels via
// outbox_events.traceparent and the Kafka record headers event-backbone sets.
type Envelope struct {
	EventID    string    `json:"event_id"`
	EventType  string    `json:"event_type"`
	Version    int       `json:"version"`
	OccurredAt time.Time `json:"occurred_at"`
	Source     string    `json:"source"`
	Payload    any       `json:"payload"`
}

// EmitWebhook fire-and-forget POSTs the canonical envelope to WEBHOOK_URL, or
// just logs it if unset, so erp-core runs standalone without a consumer.
func EmitWebhook(eventType string, payload any) {
	envelope := Envelope{
		EventID:    uuid.NewString(),
		EventType:  eventType,
		Version:    1,
		OccurredAt: time.Now().UTC(),
		Source:     "erp-core",
		Payload:    payload,
	}
	body, err := json.Marshal(envelope)
	if err != nil {
		slog.Warn("webhook envelope marshal failed", "error", err)
		return
	}

	url := os.Getenv("WEBHOOK_URL")
	if url == "" {
		slog.Info("WEBHOOK_URL unset; would have POSTed", "envelope", string(body))
		return
	}

	go func() {
		req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(body))
		if err != nil {
			slog.Warn("webhook request build failed", "url", url, "error", err)
			return
		}
		req.Header.Set("Content-Type", "application/json")
		client := &http.Client{Timeout: 3 * time.Second}
		resp, err := client.Do(req)
		if err != nil {
			slog.Warn("webhook POST failed", "url", url, "error", err)
			return
		}
		defer resp.Body.Close()
	}()
}
