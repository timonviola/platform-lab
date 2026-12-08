// Package tools implements the 5 MCP tools from docs/contracts.md
// (get_erp_order, list_batch_failures, query_lakehouse, replay_event,
// get_schema), plus a shared Dispatcher that enforces JSON-schema input
// validation, JWT scope checks, per-scope rate limiting, and append-only
// audit logging around every call. Both the MCP transport and the debug HTTP
// convenience routes go through this one dispatcher, so they cannot drift.
package tools

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/google/jsonschema-go/jsonschema"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"github.com/paper-company/mcp-gateway/internal/audit"
	"github.com/paper-company/mcp-gateway/internal/auth"
	"github.com/paper-company/mcp-gateway/internal/config"
	"github.com/paper-company/mcp-gateway/internal/erpclient"
	"github.com/paper-company/mcp-gateway/internal/guardrails"
	"github.com/paper-company/mcp-gateway/internal/ratelimit"
	"github.com/paper-company/mcp-gateway/internal/telemetry"
	"github.com/paper-company/mcp-gateway/internal/trino"
)

// Name constants for the 5 tools, matching docs/contracts.md exactly.
const (
	ToolGetERPOrder       = "get_erp_order"
	ToolListBatchFailures = "list_batch_failures"
	ToolQueryLakehouse    = "query_lakehouse"
	ToolReplayEvent       = "replay_event"
	ToolGetSchema         = "get_schema"
)

// Definition describes one tool: its required scope, raw JSON schema (handed
// to MCP clients as inputSchema), and its handler function.
type Definition struct {
	Name          string
	RequiredScope string
	InputSchema   json.RawMessage
	resolved      *jsonschema.Resolved
	Handler       func(ctx context.Context, d *Dispatcher, rawArgs json.RawMessage) (any, error)
}

// rawSchemas are the JSON Schemas for each tool's arguments. All reject
// additional properties so unexpected arguments fail validation.
var rawSchemas = map[string]json.RawMessage{
	ToolGetERPOrder: json.RawMessage(`{
		"type":"object",
		"properties":{"order_id":{"type":"string","minLength":1}},
		"required":["order_id"],
		"additionalProperties":false
	}`),
	ToolListBatchFailures: json.RawMessage(`{
		"type":"object",
		"properties":{},
		"additionalProperties":false
	}`),
	ToolQueryLakehouse: json.RawMessage(`{
		"type":"object",
		"properties":{"sql":{"type":"string","minLength":1}},
		"required":["sql"],
		"additionalProperties":false
	}`),
	ToolReplayEvent: json.RawMessage(`{
		"type":"object",
		"properties":{"event_id":{"type":"string","minLength":1}},
		"required":["event_id"],
		"additionalProperties":false
	}`),
	ToolGetSchema: json.RawMessage(`{
		"type":"object",
		"properties":{"topic":{"type":"string","minLength":1}},
		"required":["topic"],
		"additionalProperties":false
	}`),
}

// Dispatcher owns all shared infrastructure (clients, rate limiter, audit
// log, config) and the registry of tool definitions.
type Dispatcher struct {
	Cfg         config.Config
	ERP         *erpclient.Client
	Trino       *trino.Client
	Limiter     *ratelimit.Limiter
	Audit       *audit.Log
	Metrics     *telemetry.Metrics
	definitions map[string]*Definition
}

// NewDispatcher wires up a Dispatcher with its tool registry.
func NewDispatcher(cfg config.Config, erp *erpclient.Client, trinoClient *trino.Client, limiter *ratelimit.Limiter, auditLog *audit.Log) (*Dispatcher, error) {
	d := &Dispatcher{
		Cfg:         cfg,
		ERP:         erp,
		Trino:       trinoClient,
		Limiter:     limiter,
		Audit:       auditLog,
		Metrics:     telemetry.NewMetrics(otel.GetMeterProvider()),
		definitions: make(map[string]*Definition),
	}

	defs := []*Definition{
		{Name: ToolGetERPOrder, RequiredScope: config.ScopeReadERP, InputSchema: rawSchemas[ToolGetERPOrder], Handler: handleGetERPOrder},
		{Name: ToolListBatchFailures, RequiredScope: config.ScopeReadLakehouse, InputSchema: rawSchemas[ToolListBatchFailures], Handler: handleListBatchFailures},
		{Name: ToolQueryLakehouse, RequiredScope: config.ScopeReadLakehouse, InputSchema: rawSchemas[ToolQueryLakehouse], Handler: handleQueryLakehouse},
		{Name: ToolReplayEvent, RequiredScope: config.ScopeAdminReplay, InputSchema: rawSchemas[ToolReplayEvent], Handler: handleReplayEvent},
		{Name: ToolGetSchema, RequiredScope: config.ScopeReadLakehouse, InputSchema: rawSchemas[ToolGetSchema], Handler: handleGetSchema},
	}
	for _, def := range defs {
		var raw map[string]interface{}
		if err := json.Unmarshal(def.InputSchema, &raw); err != nil {
			return nil, fmt.Errorf("tool %s: parse schema: %w", def.Name, err)
		}
		var schema jsonschema.Schema
		if err := json.Unmarshal(def.InputSchema, &schema); err != nil {
			return nil, fmt.Errorf("tool %s: decode schema: %w", def.Name, err)
		}
		resolved, err := schema.Resolve(nil)
		if err != nil {
			return nil, fmt.Errorf("tool %s: resolve schema: %w", def.Name, err)
		}
		def.resolved = resolved
		d.definitions[def.Name] = def
	}
	return d, nil
}

// Definitions returns the registered tool definitions, for registering with
// the MCP server.
func (d *Dispatcher) Definitions() []*Definition {
	out := make([]*Definition, 0, len(d.definitions))
	for _, def := range d.definitions {
		out = append(out, def)
	}
	return out
}

// Result carries both the outcome status (for the HTTP status / audit log)
// and the JSON-serializable payload returned to the caller.
type Result struct {
	Status string `json:"status"`
	Data   any    `json:"data,omitempty"`
	Error  string `json:"error,omitempty"`
}

// Execute runs tool `name` for `claims` with the given raw JSON arguments,
// enforcing (in order) scope, rate limit, input-schema validation, then the
// handler itself — writing exactly one audit-log row regardless of outcome.
// This is the single dispatcher shared by both the MCP tool calls and
// the debug HTTP convenience routes.
func (d *Dispatcher) Execute(ctx context.Context, subject string, claims *auth.Claims, name string, rawArgs json.RawMessage) Result {
	start := time.Now()
	trace.SpanFromContext(ctx).SetAttributes(attribute.String(telemetry.AttrEndUserID, subject))
	def, ok := d.definitions[name]
	if !ok {
		res := Result{Status: audit.StatusInvalidInput, Error: fmt.Sprintf("unknown tool %q", name)}
		d.recordAudit(subject, name, rawArgs, res, start, nil)
		return res
	}

	if err := auth.RequireScope(claims, def.RequiredScope); err != nil {
		d.Metrics.AuthzDenied.Add(ctx, 1, metric.WithAttributes(
			attribute.String(telemetry.AttrGenAIToolName, name),
			attribute.String("scope", def.RequiredScope)))
		res := Result{Status: audit.StatusDeniedScope, Error: err.Error()}
		d.recordAudit(subject, name, rawArgs, res, start, err)
		return res
	}

	if !d.Limiter.Allow(subject, def.RequiredScope) {
		d.Metrics.RateLimitRejected.Add(ctx, 1, metric.WithAttributes(attribute.String("scope", def.RequiredScope)))
		err := fmt.Errorf("rate limit exceeded for scope %q", def.RequiredScope)
		res := Result{Status: audit.StatusRateLimited, Error: err.Error()}
		d.recordAudit(subject, name, rawArgs, res, start, err)
		return res
	}

	var instance any
	if len(rawArgs) == 0 {
		instance = map[string]any{}
	} else if err := json.Unmarshal(rawArgs, &instance); err != nil {
		res := Result{Status: audit.StatusInvalidInput, Error: fmt.Sprintf("invalid JSON input: %v", err)}
		d.recordAudit(subject, name, rawArgs, res, start, err)
		return res
	}
	if err := def.resolved.Validate(instance); err != nil {
		res := Result{Status: audit.StatusInvalidInput, Error: fmt.Sprintf("input failed schema validation: %v", err)}
		d.recordAudit(subject, name, rawArgs, res, start, err)
		return res
	}

	data, err := def.Handler(ctx, d, rawArgs)
	if err != nil {
		var invalid *InvalidInputError
		status := audit.StatusError
		if errors.As(err, &invalid) {
			status = audit.StatusInvalidInput
		}
		res := Result{Status: status, Error: err.Error()}
		d.recordAudit(subject, name, rawArgs, res, start, err)
		return res
	}

	res := Result{Status: audit.StatusOK, Data: data}
	d.recordAudit(subject, name, rawArgs, res, start, nil)
	return res
}

func (d *Dispatcher) recordAudit(subject, tool string, rawArgs json.RawMessage, res Result, start time.Time, err error) {
	resultSize := 0
	if res.Data != nil {
		if b, mErr := json.Marshal(res.Data); mErr == nil {
			resultSize = len(b)
		}
	}
	var argsVal any
	_ = json.Unmarshal(rawArgs, &argsVal)
	entry := audit.Entry{
		Subject:    subject,
		Tool:       tool,
		Args:       argsVal,
		Status:     res.Status,
		ResultSize: resultSize,
		Latency:    time.Since(start),
		Err:        err,
	}
	if auditErr := d.Audit.Record(entry); auditErr != nil {
		// Audit-log failure must never mask the real tool result; just log it.
		fmt.Fprintf(os.Stderr, "audit log write failed: %v\n", auditErr)
	}
}

// InvalidInputError marks handler-level errors that should be classified as
// invalid_input in the audit log and surfaced as structured (non-500) errors.
type InvalidInputError struct{ msg string }

func (e *InvalidInputError) Error() string { return e.msg }

func newInvalidInput(format string, args ...any) error {
	return &InvalidInputError{msg: fmt.Sprintf(format, args...)}
}

// --- handlers ---

type getERPOrderArgs struct {
	OrderID string `json:"order_id"`
}

func handleGetERPOrder(ctx context.Context, d *Dispatcher, rawArgs json.RawMessage) (any, error) {
	var args getERPOrderArgs
	if err := json.Unmarshal(rawArgs, &args); err != nil {
		return nil, newInvalidInput("invalid args: %v", err)
	}
	order, err := d.ERP.GetOrder(ctx, args.OrderID)
	if err != nil {
		return nil, err
	}
	return order, nil
}

func handleListBatchFailures(ctx context.Context, d *Dispatcher, _ json.RawMessage) (any, error) {
	sql := fmt.Sprintf("SELECT * FROM gold.batch_failures LIMIT %d", d.Cfg.LakehouseMaxRows)
	return runLakehouseQuery(ctx, d, sql)
}

type queryLakehouseArgs struct {
	SQL string `json:"sql"`
}

func handleQueryLakehouse(ctx context.Context, d *Dispatcher, rawArgs json.RawMessage) (any, error) {
	var args queryLakehouseArgs
	if err := json.Unmarshal(rawArgs, &args); err != nil {
		return nil, newInvalidInput("invalid args: %v", err)
	}
	safeSQL, err := guardrails.Validate(args.SQL, d.Cfg.LakehouseMaxRows)
	if err != nil {
		reason := "other"
		var rejection *guardrails.RejectionError
		if errors.As(err, &rejection) {
			reason = rejection.Reason
		}
		d.Metrics.GuardrailRejected.Add(ctx, 1, metric.WithAttributes(attribute.String("reason", reason)))
		return nil, newInvalidInput("%v", err)
	}
	return runLakehouseQuery(ctx, d, safeSQL)
}

func runLakehouseQuery(ctx context.Context, d *Dispatcher, sql string) (any, error) {
	timeout := d.Cfg.LakehouseQueryTimeout
	if timeout <= 0 {
		timeout = trino.DefaultTimeout
	}
	qctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	result, err := d.Trino.Query(qctx, sql)
	if err != nil {
		return nil, fmt.Errorf("lakehouse query failed: %w", err)
	}
	return map[string]any{
		"columns": result.Columns,
		"rows":    result.Rows,
		"sql":     sql,
	}, nil
}

type replayEventArgs struct {
	EventID string `json:"event_id"`
}

func handleReplayEvent(ctx context.Context, d *Dispatcher, rawArgs json.RawMessage) (any, error) {
	var args replayEventArgs
	if err := json.Unmarshal(rawArgs, &args); err != nil {
		return nil, newInvalidInput("invalid args: %v", err)
	}
	// No replay API is defined upstream yet; ReplayEvent degrades to
	// logged-intent-only (see erpclient.ReplayEvent).
	result, err := d.ERP.ReplayEvent(ctx, args.EventID)
	if err != nil {
		return nil, err
	}
	return result, nil
}

type getSchemaArgs struct {
	Topic string `json:"topic"`
}

func handleGetSchema(_ context.Context, d *Dispatcher, rawArgs json.RawMessage) (any, error) {
	var args getSchemaArgs
	if err := json.Unmarshal(rawArgs, &args); err != nil {
		return nil, newInvalidInput("invalid args: %v", err)
	}

	// Filesystem convention: schemas live in event-backbone/schemas/.
	// Reject path traversal before touching disk.
	if filepath.Base(args.Topic) != args.Topic {
		return nil, newInvalidInput("invalid topic name %q", args.Topic)
	}
	path := filepath.Join(d.Cfg.SchemasDir, args.Topic+".json")
	b, err := os.ReadFile(path)
	if err != nil {
		return map[string]any{
			"topic":  args.Topic,
			"status": "stub",
			"note":   "schemas directory not mounted/available; this is a documented stub (see README.md)",
		}, nil
	}
	var schema any
	if err := json.Unmarshal(b, &schema); err != nil {
		return nil, fmt.Errorf("schema file %q is not valid JSON: %w", path, err)
	}
	return map[string]any{
		"topic":  args.Topic,
		"status": "found",
		"schema": schema,
	}, nil
}
