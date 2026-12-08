// Package server wires the internal/tools Dispatcher into both an MCP
// Streamable HTTP transport (via the official modelcontextprotocol/go-sdk)
// and a convenience plain-HTTP debug layer.
package server

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"strconv"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"

	"github.com/paper-company/mcp-gateway/internal/auth"
	"github.com/paper-company/mcp-gateway/internal/telemetry"
	"github.com/paper-company/mcp-gateway/internal/tools"
)

// Server bundles the MCP streamable-HTTP handler, the debug HTTP routes, and
// the shared dispatcher behind one http.Handler, listening on a single port
// (":7331" by default).
type Server struct {
	Dispatcher *tools.Dispatcher
	Issuer     *auth.Issuer
	mux        *http.ServeMux
	tracer     trace.Tracer
}

// New builds the combined handler: MCP Streamable HTTP at /mcp, debug routes
// at /debug/*, and an unauthenticated /healthz.
func New(d *tools.Dispatcher, issuer *auth.Issuer) *Server {
	s := &Server{Dispatcher: d, Issuer: issuer, mux: http.NewServeMux(), tracer: otel.Tracer(telemetry.InstrumentationName)}

	mcpHandler := mcp.NewStreamableHTTPHandler(func(req *http.Request) *mcp.Server {
		subject, claims, err := s.authenticate(req)
		impl := &mcp.Implementation{Name: "mcp-gateway", Version: "1.0.0"}
		srv := mcp.NewServer(impl, &mcp.ServerOptions{Logger: slog.Default()})
		for _, def := range d.Definitions() {
			def := def
			srv.AddTool(&mcp.Tool{
				Name:        def.Name,
				Description: toolDescription(def.Name),
				InputSchema: def.InputSchema,
			}, func(ctx context.Context, callReq *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
				ctx, op := s.startToolCall(ctx, callReq)
				if err != nil {
					op.end(ctx, statusUnauthorized)
					return deniedResult(err.Error()), nil
				}
				res := d.Execute(ctx, subject, claims, def.Name, callReq.Params.Arguments)
				op.end(ctx, res.Status)
				return toCallToolResult(res), nil
			})
		}
		return srv
	}, nil)

	s.mux.Handle("/mcp", mcpHandler)
	s.mux.HandleFunc("/healthz", s.handleHealthz)
	s.mux.HandleFunc("/debug/tools/", s.handleDebugTool)
	s.mux.HandleFunc("/debug/audit/tail", s.handleDebugAuditTail)

	return s
}

// ServeHTTP makes Server itself an http.Handler.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mux.ServeHTTP(w, r)
}

func (s *Server) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	w.WriteHeader(http.StatusOK)
	w.Write([]byte("ok"))
}

// authenticate extracts and verifies the Bearer JWT from the Authorization
// header, returning the subject and parsed claims.
func (s *Server) authenticate(r *http.Request) (string, *auth.Claims, error) {
	h := r.Header.Get("Authorization")
	const prefix = "Bearer "
	if !strings.HasPrefix(h, prefix) {
		return "", nil, errMissingBearer
	}
	tokenString := strings.TrimPrefix(h, prefix)
	claims, err := s.Issuer.Verify(tokenString)
	if err != nil {
		return "", nil, err
	}
	return claims.Subject, claims, nil
}

var errMissingBearer = jsonError("missing Bearer token in Authorization header")

type jsonError string

func (e jsonError) Error() string { return string(e) }

// handleDebugTool implements POST /debug/tools/<tool_name>, calling the
// same dispatcher as the MCP tools (same schema validation,
// scope check, rate limiter, audit log) — a curl-friendly convenience layer,
// not a second implementation of the logic.
func (s *Server) handleDebugTool(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	toolName := strings.TrimPrefix(r.URL.Path, "/debug/tools/")
	if toolName == "" {
		http.Error(w, "missing tool name", http.StatusBadRequest)
		return
	}

	subject, claims, err := s.authenticate(r)
	if err != nil {
		writeJSON(w, http.StatusUnauthorized, tools.Result{Status: "unauthorized", Error: err.Error()})
		return
	}

	var rawArgs json.RawMessage
	if r.Body != nil {
		dec := json.NewDecoder(r.Body)
		if derr := dec.Decode(&rawArgs); derr != nil && derr.Error() != "EOF" {
			rawArgs = json.RawMessage(`{}`)
		}
	}
	if len(rawArgs) == 0 {
		rawArgs = json.RawMessage(`{}`)
	}

	res := s.Dispatcher.Execute(r.Context(), subject, claims, toolName, rawArgs)
	writeJSON(w, statusCodeFor(res.Status), res)
}

func (s *Server) handleDebugAuditTail(w http.ResponseWriter, r *http.Request) {
	n := 20
	if v := r.URL.Query().Get("n"); v != "" {
		if parsed, err := strconv.Atoi(v); err == nil && parsed > 0 {
			n = parsed
		}
	}
	rows, err := s.Dispatcher.Audit.Tail(n)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, http.StatusOK, rows)
}

func statusCodeFor(status string) int {
	switch status {
	case "ok":
		return http.StatusOK
	case "denied_scope":
		return http.StatusForbidden
	case "rate_limited":
		return http.StatusTooManyRequests
	case "invalid_input":
		return http.StatusBadRequest
	default:
		return http.StatusInternalServerError
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func toCallToolResult(res tools.Result) *mcp.CallToolResult {
	b, _ := json.Marshal(res)
	isError := res.Status != "ok"
	return &mcp.CallToolResult{
		IsError: isError,
		Content: []mcp.Content{&mcp.TextContent{Text: string(b)}},
	}
}

// statusUnauthorized is the result status for calls without a valid token.
const statusUnauthorized = "unauthorized"

func deniedResult(msg string) *mcp.CallToolResult {
	b, _ := json.Marshal(tools.Result{Status: statusUnauthorized, Error: msg})
	return &mcp.CallToolResult{IsError: true, Content: []mcp.Content{&mcp.TextContent{Text: string(b)}}}
}

func toolDescription(name string) string {
	switch name {
	case tools.ToolGetERPOrder:
		return "Fetch a single ERP order by id (scope: read:erp)."
	case tools.ToolListBatchFailures:
		return "List rows from gold.batch_failures via Trino (scope: read:lakehouse)."
	case tools.ToolQueryLakehouse:
		return "Run a guardrailed read-only SQL query against the lakehouse via Trino (scope: read:lakehouse)."
	case tools.ToolReplayEvent:
		return "Request replay of an event by id; logs intent (scope: admin:replay)."
	case tools.ToolGetSchema:
		return "Fetch the JSON schema for a Kafka topic from the shared schemas convention (scope: read:lakehouse)."
	default:
		return ""
	}
}
