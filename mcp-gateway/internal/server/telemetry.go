package server

import (
	"context"
	"fmt"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/paper-company/mcp-gateway/internal/audit"
	"github.com/paper-company/mcp-gateway/internal/telemetry"
)

const methodToolsCall = "tools/call"

// toolCallOp is one in-flight tools/call: its server span and start time.
type toolCallOp struct {
	s     *Server
	span  trace.Span
	tool  string
	start time.Time
}

// startToolCall starts the MCP server span "tools/call <tool>" (MCP semconv)
// parented on the caller's trace context; see toolCallParent.
func (s *Server) startToolCall(ctx context.Context, req *mcp.CallToolRequest) (context.Context, *toolCallOp) {
	tool := req.Params.Name
	attrs := []attribute.KeyValue{
		attribute.String(telemetry.AttrMCPMethodName, methodToolsCall),
		attribute.String(telemetry.AttrGenAIToolName, tool),
		attribute.String(telemetry.AttrGenAIOperation, "execute_tool"),
	}
	if req.Session != nil {
		if id := req.Session.ID(); id != "" {
			attrs = append(attrs, attribute.String(telemetry.AttrMCPSessionID, id))
		}
	}
	if req.ID.IsValid() {
		attrs = append(attrs, attribute.String(telemetry.AttrJSONRPCRequestID, fmt.Sprint(req.ID.Raw())))
	}
	ctx, span := s.tracer.Start(toolCallParent(ctx, req), methodToolsCall+" "+tool,
		trace.WithSpanKind(trace.SpanKindServer),
		trace.WithAttributes(attrs...),
	)
	return ctx, &toolCallOp{s: s, span: span, tool: tool, start: time.Now()}
}

// end finishes the span and records mcp.server.operation.duration. Any
// status other than "ok" is a tool error; the status itself (denied_scope,
// rate_limited, invalid_input, error, unauthorized) is the bounded error.type.
func (op *toolCallOp) end(ctx context.Context, status string) {
	attrs := []attribute.KeyValue{
		attribute.String(telemetry.AttrMCPMethodName, methodToolsCall),
		attribute.String(telemetry.AttrGenAIToolName, op.tool),
	}
	if status != audit.StatusOK {
		errType := attribute.String(telemetry.AttrErrorType, status)
		attrs = append(attrs, errType)
		op.span.SetAttributes(errType)
		op.span.SetStatus(codes.Error, status)
	}
	op.s.Dispatcher.Metrics.OperationDuration.Record(ctx, time.Since(op.start).Seconds(), metric.WithAttributes(attrs...))
	op.span.End()
}

// toolCallParent returns ctx re-parented on the caller's trace context.
//
// params._meta.traceparent wins (MCP semconv): it identifies the agent's
// span for this specific call. The HTTP headers of the POST carrying the
// call are the fallback for clients that only instrument their transport.
//
// The handler ctx derives from the session's connection context, which can
// carry the span of whichever HTTP request opened the session. That span is
// cleared first so an untraced call starts a new trace instead of joining an
// unrelated one.
func toolCallParent(ctx context.Context, req *mcp.CallToolRequest) context.Context {
	ctx = trace.ContextWithSpanContext(ctx, trace.SpanContext{})
	prop := otel.GetTextMapPropagator()

	if carrier := metaCarrier(req.Params.Meta); carrier.Get("traceparent") != "" {
		return prop.Extract(ctx, carrier)
	}
	if req.Extra != nil && req.Extra.Header != nil {
		return prop.Extract(ctx, propagation.HeaderCarrier(req.Extra.Header))
	}
	return ctx
}

// metaCarrier exposes the string-valued entries of params._meta
// (traceparent, tracestate, baggage) as a propagation carrier.
func metaCarrier(meta mcp.Meta) propagation.MapCarrier {
	carrier := propagation.MapCarrier{}
	for k, v := range meta {
		if s, ok := v.(string); ok {
			carrier[k] = s
		}
	}
	return carrier
}
