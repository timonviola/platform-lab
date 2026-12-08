package telemetry

import (
	"go.opentelemetry.io/otel/metric"
)

// InstrumentationName scopes the gateway's tracer and meter.
const InstrumentationName = "github.com/paper-company/mcp-gateway"

// Attribute keys shared by spans and metrics (MCP / GenAI semconv).
const (
	AttrMCPMethodName    = "mcp.method.name"
	AttrMCPSessionID     = "mcp.session.id"
	AttrJSONRPCRequestID = "jsonrpc.request.id"
	AttrGenAIToolName    = "gen_ai.tool.name"
	AttrGenAIOperation   = "gen_ai.operation.name"
	AttrErrorType        = "error.type"
	AttrEndUserID        = "enduser.id"
)

// Metrics holds the gateway's instruments. Subject is absent
// from every metric attribute set: it is unbounded, so it goes on spans
// (enduser.id) only.
type Metrics struct {
	// OperationDuration is mcp.server.operation.duration {mcp.method.name,
	// gen_ai.tool.name, error.type}.
	OperationDuration metric.Float64Histogram
	// AuthzDenied is gateway.authz.denied {gen_ai.tool.name, scope}.
	AuthzDenied metric.Int64Counter
	// RateLimitRejected is gateway.ratelimit.rejected {scope}.
	RateLimitRejected metric.Int64Counter
	// GuardrailRejected is gateway.guardrail.rejected {reason}.
	GuardrailRejected metric.Int64Counter
}

// NewMetrics creates the instruments on mp. Pass otel.GetMeterProvider() in
// production; tests pass an SDK provider with a manual reader.
func NewMetrics(mp metric.MeterProvider) *Metrics {
	m := mp.Meter(InstrumentationName)
	var out Metrics
	// Errors only occur for invalid names/units, which are constants here.
	out.OperationDuration, _ = m.Float64Histogram("mcp.server.operation.duration",
		metric.WithDescription("Duration of MCP requests handled by the gateway."),
		metric.WithUnit("s"),
		// Bucket boundaries recommended by the MCP semantic conventions.
		metric.WithExplicitBucketBoundaries(0.01, 0.02, 0.05, 0.1, 0.2, 0.5, 1, 2, 5, 10, 30, 60, 120, 300))
	out.AuthzDenied, _ = m.Int64Counter("gateway.authz.denied",
		metric.WithDescription("Tool calls rejected because the token lacks the required scope."),
		metric.WithUnit("{call}"))
	out.RateLimitRejected, _ = m.Int64Counter("gateway.ratelimit.rejected",
		metric.WithDescription("Tool calls rejected by the per-subject, per-scope rate limiter."),
		metric.WithUnit("{call}"))
	out.GuardrailRejected, _ = m.Int64Counter("gateway.guardrail.rejected",
		metric.WithDescription("query_lakehouse statements rejected by the SQL guardrails."),
		metric.WithUnit("{call}"))
	return &out
}
