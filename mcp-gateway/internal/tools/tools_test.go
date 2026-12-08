package tools

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/paper-company/mcp-gateway/internal/audit"
	"github.com/paper-company/mcp-gateway/internal/auth"
	"github.com/paper-company/mcp-gateway/internal/config"
	"github.com/paper-company/mcp-gateway/internal/erpclient"
	"github.com/paper-company/mcp-gateway/internal/ratelimit"
	"github.com/paper-company/mcp-gateway/internal/telemetry"
	"github.com/paper-company/mcp-gateway/internal/trino"
)

// newTestDispatcher wires a Dispatcher against httptest mock servers for
// erp-core and Trino, and a temp-file SQLite audit log — no live services.
func newTestDispatcher(t *testing.T, erpSrv, trinoSrv *httptest.Server) (*Dispatcher, *audit.Log) {
	t.Helper()
	cfg := config.Config{
		LakehouseMaxRows:      500,
		LakehouseQueryTimeout: 0, // falls back to trino.DefaultTimeout
		SchemasDir:            filepath.Join(t.TempDir(), "schemas"),
	}

	erpURL := "http://unused.invalid"
	if erpSrv != nil {
		erpURL = erpSrv.URL
	}
	trinoURL := "http://unused.invalid"
	if trinoSrv != nil {
		trinoURL = trinoSrv.URL
	}

	erp := erpclient.NewClient(erpURL, http.DefaultClient)
	trinoClient := trino.NewClient(trinoURL, "test", http.DefaultClient)
	limiter := ratelimit.New(config.RateLimitsPerMinute)

	auditLog, err := audit.Open(filepath.Join(t.TempDir(), "audit.db"))
	if err != nil {
		t.Fatalf("open audit log: %v", err)
	}
	t.Cleanup(func() { auditLog.Close() })

	d, err := NewDispatcher(cfg, erp, trinoClient, limiter, auditLog)
	if err != nil {
		t.Fatalf("NewDispatcher: %v", err)
	}
	return d, auditLog
}

func claimsWithScopes(subject string, scopes ...string) *auth.Claims {
	c := &auth.Claims{Scopes: scopes}
	c.Subject = subject
	return c
}

func TestExecuteDeniesInsufficientScope(t *testing.T) {
	d, _ := newTestDispatcher(t, nil, nil)
	claims := claimsWithScopes("alice", "read:lakehouse")

	res := d.Execute(context.Background(), "alice", claims, ToolReplayEvent, json.RawMessage(`{"event_id":"evt-1"}`))
	if res.Status != audit.StatusDeniedScope {
		t.Fatalf("expected denied_scope, got %+v", res)
	}
}

func TestExecuteDeniedScopeIncrementsAuthzDenied(t *testing.T) {
	d, _ := newTestDispatcher(t, nil, nil)
	reader := sdkmetric.NewManualReader()
	d.Metrics = telemetry.NewMetrics(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))

	claims := claimsWithScopes("alice", "read:lakehouse")
	d.Execute(context.Background(), "alice", claims, ToolReplayEvent, json.RawMessage(`{"event_id":"evt-1"}`))

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatalf("collect: %v", err)
	}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != "gateway.authz.denied" {
				continue
			}
			sum, ok := m.Data.(metricdata.Sum[int64])
			if !ok || len(sum.DataPoints) != 1 {
				t.Fatalf("unexpected data for %s: %+v", m.Name, m.Data)
			}
			dp := sum.DataPoints[0]
			if dp.Value != 1 {
				t.Errorf("value = %d, want 1", dp.Value)
			}
			want := attribute.NewSet(
				attribute.String("gen_ai.tool.name", ToolReplayEvent),
				attribute.String("scope", config.ScopeAdminReplay),
			)
			if !dp.Attributes.Equals(&want) {
				t.Errorf("attributes = %v, want %v (subject must not be a label)", dp.Attributes.ToSlice(), want.ToSlice())
			}
			return
		}
	}
	t.Fatal("gateway.authz.denied not recorded")
}

func TestExecuteAllowsWithCorrectScope(t *testing.T) {
	erpSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"value":[{"id":"1001","status":"shipped"}]}`))
	}))
	defer erpSrv.Close()

	d, _ := newTestDispatcher(t, erpSrv, nil)
	claims := claimsWithScopes("alice", "read:erp")

	res := d.Execute(context.Background(), "alice", claims, ToolGetERPOrder, json.RawMessage(`{"order_id":"1001"}`))
	if res.Status != audit.StatusOK {
		t.Fatalf("expected ok, got %+v", res)
	}
}

func TestExecuteRejectsInvalidInput(t *testing.T) {
	d, _ := newTestDispatcher(t, nil, nil)
	claims := claimsWithScopes("alice", "read:erp")

	// missing required "order_id" field
	res := d.Execute(context.Background(), "alice", claims, ToolGetERPOrder, json.RawMessage(`{}`))
	if res.Status != audit.StatusInvalidInput {
		t.Fatalf("expected invalid_input, got %+v", res)
	}
}

func TestExecuteRateLimitsAfterCapacity(t *testing.T) {
	trinoSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"columns":[{"name":"x"}],"data":[[1]]}`))
	}))
	defer trinoSrv.Close()

	d, _ := newTestDispatcher(t, nil, trinoSrv)
	// admin:replay has the tightest default limit (5/min); reuse read:lakehouse
	// here via list_batch_failures but override the limiter to a small cap for
	// a fast, deterministic test.
	d.Limiter = ratelimit.New(map[string]int{"read:lakehouse": 2})
	claims := claimsWithScopes("alice", "read:lakehouse")

	ok1 := d.Execute(context.Background(), "alice", claims, ToolListBatchFailures, json.RawMessage(`{}`))
	ok2 := d.Execute(context.Background(), "alice", claims, ToolListBatchFailures, json.RawMessage(`{}`))
	blocked := d.Execute(context.Background(), "alice", claims, ToolListBatchFailures, json.RawMessage(`{}`))

	if ok1.Status != audit.StatusOK || ok2.Status != audit.StatusOK {
		t.Fatalf("expected first two calls to succeed, got %+v, %+v", ok1, ok2)
	}
	if blocked.Status != audit.StatusRateLimited {
		t.Fatalf("expected 3rd call rate_limited, got %+v", blocked)
	}
}

func TestExecuteQueryLakehouseRejectsNonSelect(t *testing.T) {
	d, _ := newTestDispatcher(t, nil, nil)
	claims := claimsWithScopes("alice", "read:lakehouse")

	res := d.Execute(context.Background(), "alice", claims, ToolQueryLakehouse, json.RawMessage(`{"sql":"DROP TABLE gold.batch_failures"}`))
	if res.Status != audit.StatusInvalidInput {
		t.Fatalf("expected invalid_input for non-SELECT, got %+v", res)
	}
}

func TestExecuteQueryLakehouseInjectsLimitAgainstMockTrino(t *testing.T) {
	var gotBody string
	trinoSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b := make([]byte, r.ContentLength)
		r.Body.Read(b)
		gotBody = string(b)
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"columns":[{"name":"x"}],"data":[[1],[2]]}`))
	}))
	defer trinoSrv.Close()

	d, _ := newTestDispatcher(t, nil, trinoSrv)
	claims := claimsWithScopes("alice", "read:lakehouse")

	res := d.Execute(context.Background(), "alice", claims, ToolQueryLakehouse, json.RawMessage(`{"sql":"SELECT * FROM gold.order_invoice_reconciliation"}`))
	if res.Status != audit.StatusOK {
		t.Fatalf("expected ok, got %+v", res)
	}
	if !strings.Contains(gotBody, "LIMIT 500") {
		t.Errorf("expected LIMIT 500 injected into SQL sent to Trino, got: %q", gotBody)
	}
}

func TestExecuteWritesAuditLogEntry(t *testing.T) {
	d, auditLog := newTestDispatcher(t, nil, nil)
	claims := claimsWithScopes("alice", "read:erp")

	d.Execute(context.Background(), "alice", claims, ToolGetERPOrder, json.RawMessage(`{}`))

	rows, err := auditLog.Tail(1)
	if err != nil {
		t.Fatalf("Tail: %v", err)
	}
	if len(rows) != 1 {
		t.Fatalf("expected 1 audit row, got %d", len(rows))
	}
	if rows[0].Subject != "alice" || rows[0].Tool != ToolGetERPOrder {
		t.Errorf("unexpected audit row: %+v", rows[0])
	}
}

func TestGetSchemaReturnsStubWhenFileMissing(t *testing.T) {
	d, _ := newTestDispatcher(t, nil, nil)
	claims := claimsWithScopes("alice", "read:lakehouse")

	res := d.Execute(context.Background(), "alice", claims, ToolGetSchema, json.RawMessage(`{"topic":"erp.orders.v1"}`))
	if res.Status != audit.StatusOK {
		t.Fatalf("expected ok, got %+v", res)
	}
	data, ok := res.Data.(map[string]any)
	if !ok || data["status"] != "stub" {
		t.Errorf("expected documented stub response, got %+v", res.Data)
	}
}
