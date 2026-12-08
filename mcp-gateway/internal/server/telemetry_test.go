package server

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/paper-company/mcp-gateway/internal/audit"
	"github.com/paper-company/mcp-gateway/internal/auth"
	"github.com/paper-company/mcp-gateway/internal/config"
	"github.com/paper-company/mcp-gateway/internal/erpclient"
	"github.com/paper-company/mcp-gateway/internal/ratelimit"
	"github.com/paper-company/mcp-gateway/internal/tools"
	"github.com/paper-company/mcp-gateway/internal/trino"
)

// headerTransport sets fixed headers on every request the MCP client sends.
type headerTransport struct {
	headers map[string]string
}

func (h headerTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	for k, v := range h.headers {
		r.Header.Set(k, v)
	}
	return http.DefaultTransport.RoundTrip(r)
}

// TestToolCallSpanParentedOnMetaTraceparent checks that a tools/call carrying
// params._meta.traceparent yields a "tools/call <tool>" server span in that
// trace, parented on that span, even when the HTTP request carries a
// different traceparent header.
func TestToolCallSpanParentedOnMetaTraceparent(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	prevTP, prevProp := otel.GetTracerProvider(), otel.GetTextMapPropagator()
	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() {
		otel.SetTracerProvider(prevTP)
		otel.SetTextMapPropagator(prevProp)
	})

	auditLog, err := audit.Open(filepath.Join(t.TempDir(), "audit.db"))
	if err != nil {
		t.Fatalf("open audit log: %v", err)
	}
	t.Cleanup(func() { auditLog.Close() })
	cfg := config.Config{LakehouseMaxRows: 500, SchemasDir: t.TempDir()}
	d, err := tools.NewDispatcher(cfg,
		erpclient.NewClient("http://unused.invalid", nil),
		trino.NewClient("http://unused.invalid", "test", nil),
		ratelimit.New(config.RateLimitsPerMinute), auditLog)
	if err != nil {
		t.Fatalf("NewDispatcher: %v", err)
	}
	issuer := auth.NewIssuer("test-secret")
	ts := httptest.NewServer(New(d, issuer))
	defer ts.Close()

	token, err := issuer.Issue("alice", []string{config.ScopeReadLakehouse}, time.Hour)
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	const (
		metaTraceID   = "4bf92f3577b34da6a3ce929d0e0e4736"
		metaSpanID    = "00f067aa0ba902b7"
		headerTraceID = "11111111111111111111111111111111"
	)
	httpClient := &http.Client{Transport: headerTransport{headers: map[string]string{
		"Authorization": "Bearer " + token,
		"traceparent":   "00-" + headerTraceID + "-2222222222222222-01",
	}}}

	ctx := context.Background()
	client := mcp.NewClient(&mcp.Implementation{Name: "test-client", Version: "0.0.1"}, nil)
	session, err := client.Connect(ctx, &mcp.StreamableClientTransport{
		Endpoint: ts.URL + "/mcp", HTTPClient: httpClient, DisableStandaloneSSE: true,
	}, nil)
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer session.Close()

	res, err := session.CallTool(ctx, &mcp.CallToolParams{
		Meta:      mcp.Meta{"traceparent": "00-" + metaTraceID + "-" + metaSpanID + "-01"},
		Name:      tools.ToolGetSchema,
		Arguments: map[string]any{"topic": "erp.orders.v1"},
	})
	if err != nil {
		t.Fatalf("CallTool: %v", err)
	}
	if res.IsError {
		t.Fatalf("unexpected tool error: %+v", res.Content)
	}

	var span sdktrace.ReadOnlySpan
	for _, s := range recorder.Ended() {
		if s.Name() == "tools/call "+tools.ToolGetSchema {
			span = s
		}
	}
	if span == nil {
		t.Fatalf("no tools/call span recorded; got %d spans", len(recorder.Ended()))
	}
	if got := span.SpanContext().TraceID().String(); got != metaTraceID {
		t.Errorf("trace id = %s, want %s (from _meta.traceparent)", got, metaTraceID)
	}
	if got := span.Parent().SpanID().String(); got != metaSpanID {
		t.Errorf("parent span id = %s, want %s", got, metaSpanID)
	}
	if !span.Parent().IsRemote() {
		t.Error("parent should be the remote caller span")
	}
	if span.SpanKind() != trace.SpanKindServer {
		t.Errorf("span kind = %v, want server", span.SpanKind())
	}
	want := map[attribute.Key]string{
		"mcp.method.name":       "tools/call",
		"gen_ai.tool.name":      tools.ToolGetSchema,
		"gen_ai.operation.name": "execute_tool",
		"enduser.id":            "alice",
	}
	got := map[attribute.Key]string{}
	for _, kv := range span.Attributes() {
		got[kv.Key] = kv.Value.Emit()
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("attribute %s = %q, want %q", k, got[k], v)
		}
	}
	if _, ok := got["error.type"]; ok {
		t.Errorf("unexpected error.type on successful call: %q", got["error.type"])
	}
}
