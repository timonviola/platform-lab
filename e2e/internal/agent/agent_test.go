package agent

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/paper-company/e2e/internal/llm"
)

// fakeModel is an OpenAI-compatible server that requests two tool calls on
// the first turn and answers on the second.
type fakeModel struct {
	mu       sync.Mutex
	requests []llm.Request
	// leadingEmpty is the number of initial turns answered with an empty stop.
	leadingEmpty int
}

func (f *fakeModel) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/v1/chat/completions" || r.Header.Get("Authorization") != "Bearer test-key" {
		http.Error(w, "unexpected request", http.StatusBadRequest)
		return
	}
	var req llm.Request
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	f.mu.Lock()
	f.requests = append(f.requests, req)
	turn := len(f.requests) - f.leadingEmpty
	f.mu.Unlock()

	resp := llm.Response{ID: "chatcmpl-" + string(rune('0'+turn)), Model: "fake-model-0001"}
	if turn <= 0 {
		resp.Choices = []llm.Choice{{FinishReason: "stop", Message: llm.Message{Role: llm.RoleAssistant}}}
		resp.Usage = &llm.Usage{PromptTokens: 100, CompletionTokens: 5}
	} else if turn == 1 {
		resp.Choices = []llm.Choice{{FinishReason: "tool_calls", Message: llm.Message{
			Role: llm.RoleAssistant,
			ToolCalls: []llm.ToolCall{
				{ID: "call_1", Type: "function", Function: llm.FunctionCall{Name: "get_erp_order", Arguments: `{"order_id":"o-1"}`}},
				{ID: "call_2", Type: "function", Function: llm.FunctionCall{Name: "replay_event", Arguments: `{"event_id":"e-1"}`}},
			},
		}}}
		resp.Usage = &llm.Usage{PromptTokens: 100, CompletionTokens: 20}
	} else {
		resp.Choices = []llm.Choice{{FinishReason: "stop", Message: llm.Message{Role: llm.RoleAssistant, Content: "Order o-1 is NEW; replay was denied."}}}
		resp.Usage = &llm.Usage{PromptTokens: 300, CompletionTokens: 30}
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(resp)
}

// fakeGateway is an in-memory MCP server with the gateway's result envelope:
// get_erp_order succeeds, replay_event is refused as a missing scope.
type fakeGateway struct {
	mu    sync.Mutex
	metas map[string]mcp.Meta
}

func (g *fakeGateway) connect(t *testing.T) *mcp.ClientSession {
	t.Helper()
	g.metas = map[string]mcp.Meta{}
	srv := mcp.NewServer(&mcp.Implementation{Name: "fake-gateway", Version: "0"}, nil)
	schema := func(prop string) json.RawMessage {
		return json.RawMessage(`{"type":"object","properties":{"` + prop + `":{"type":"string"}},"required":["` + prop + `"],"additionalProperties":false}`)
	}
	handler := func(result string, isError bool) mcp.ToolHandler {
		return func(_ context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			g.mu.Lock()
			g.metas[req.Params.Name] = req.Params.Meta
			g.mu.Unlock()
			return &mcp.CallToolResult{IsError: isError, Content: []mcp.Content{&mcp.TextContent{Text: result}}}, nil
		}
	}
	srv.AddTool(&mcp.Tool{Name: "get_erp_order", Description: "Fetch an ERP order.", InputSchema: schema("order_id")},
		handler(`{"status":"ok","data":{"id":"o-1","status":"NEW"}}`, false))
	srv.AddTool(&mcp.Tool{Name: "replay_event", Description: "Replay an event.", InputSchema: schema("event_id")},
		handler(`{"status":"denied_scope","error":"missing scope \"admin:replay\""}`, true))

	serverT, clientT := mcp.NewInMemoryTransports()
	ctx := context.Background()
	ss, err := srv.Connect(ctx, serverT, nil)
	if err != nil {
		t.Fatalf("server connect: %v", err)
	}
	t.Cleanup(func() { _ = ss.Close() })
	cs, err := mcp.NewClient(&mcp.Implementation{Name: "paper-agent", Version: "test"}, nil).Connect(ctx, clientT, nil)
	if err != nil {
		t.Fatalf("client connect: %v", err)
	}
	t.Cleanup(func() { _ = cs.Close() })
	return cs
}

type harness struct {
	agent   *Agent
	model   *fakeModel
	gateway *fakeGateway
	spans   *tracetest.SpanRecorder
	metrics *sdkmetric.ManualReader
	out     *strings.Builder
}

func newHarness(t *testing.T, capture bool) *harness {
	t.Helper()
	h := &harness{
		model:   &fakeModel{},
		gateway: &fakeGateway{},
		spans:   tracetest.NewSpanRecorder(),
		metrics: sdkmetric.NewManualReader(),
		out:     &strings.Builder{},
	}
	srv := httptest.NewServer(h.model)
	t.Cleanup(srv.Close)
	baseURL := srv.URL + "/v1"
	host, port := llm.Endpoint(baseURL)

	a, err := New(Config{
		Model:          "fake-model",
		Provider:       "ollama",
		ServerAddress:  host,
		ServerPort:     port,
		MaxSteps:       4,
		CaptureContent: capture,
	}, Deps{
		Chat:           &llm.Client{BaseURL: baseURL, APIKey: "test-key", HTTP: srv.Client()},
		Session:        h.gateway.connect(t),
		Out:            h.out,
		TracerProvider: sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(h.spans)),
		MeterProvider:  sdkmetric.NewMeterProvider(sdkmetric.WithReader(h.metrics)),
		Propagator:     propagation.TraceContext{},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	h.agent = a
	return h
}

func attrs(s sdktrace.ReadOnlySpan) map[attribute.Key]attribute.Value {
	m := map[attribute.Key]attribute.Value{}
	for _, kv := range s.Attributes() {
		m[kv.Key] = kv.Value
	}
	return m
}

func spansByName(spans []sdktrace.ReadOnlySpan) map[string][]sdktrace.ReadOnlySpan {
	m := map[string][]sdktrace.ReadOnlySpan{}
	for _, s := range spans {
		m[s.Name()] = append(m[s.Name()], s)
	}
	return m
}

func TestRunLoopFeedsToolResultsBackToModel(t *testing.T) {
	h := newHarness(t, false)
	res, err := h.agent.Run(context.Background(), "check order o-1")
	if err != nil {
		t.Fatalf("Run: %v\n%s", err, h.out)
	}
	if res.Answer != "Order o-1 is NEW; replay was denied." || res.Steps != 2 || res.ToolCalls != 2 {
		t.Fatalf("result = %+v", res)
	}
	if res.InputTokens != 400 || res.OutputTokens != 50 {
		t.Fatalf("tokens = %d/%d, want 400/50", res.InputTokens, res.OutputTokens)
	}

	if len(h.model.requests) != 2 {
		t.Fatalf("model saw %d requests, want 2", len(h.model.requests))
	}
	first := h.model.requests[0]
	if len(first.Tools) != 2 {
		t.Fatalf("first request offered %d tools, want 2", len(first.Tools))
	}
	var params map[string]any
	if err := json.Unmarshal(first.Tools[0].Function.Parameters, &params); err != nil || params["type"] != "object" {
		t.Fatalf("tool parameters = %s (%v)", first.Tools[0].Function.Parameters, err)
	}

	second := h.model.requests[1].Messages
	if len(second) != 5 {
		t.Fatalf("second request has %d messages, want system+user+assistant+2 tool", len(second))
	}
	if got := second[2]; got.Role != llm.RoleAssistant || len(got.ToolCalls) != 2 {
		t.Fatalf("message 2 = %+v, want the assistant tool-call turn", got)
	}
	wantTool := map[string]string{"call_1": `"status":"ok"`, "call_2": `"status":"denied_scope"`}
	for _, m := range second[3:] {
		if m.Role != llm.RoleTool || !strings.Contains(m.Content, wantTool[m.ToolCallID]) {
			t.Errorf("tool message %+v, want content containing %s", m, wantTool[m.ToolCallID])
		}
	}
	if !strings.Contains(h.out.String(), "<- tool_error") {
		t.Errorf("transcript does not show the refusal:\n%s", h.out)
	}
}

func TestRunEmitsGenAISpanTree(t *testing.T) {
	h := newHarness(t, false)
	res, err := h.agent.Run(context.Background(), "check order o-1")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	by := spansByName(h.spans.Ended())

	roots := by["invoke_agent paper-agent"]
	if len(roots) != 1 {
		t.Fatalf("invoke_agent spans = %d, want 1; got %v", len(roots), keys(by))
	}
	root := roots[0]
	if root.Parent().IsValid() {
		t.Errorf("invoke_agent has a parent")
	}
	ra := attrs(root)
	for k, want := range map[attribute.Key]string{
		"gen_ai.operation.name":  "invoke_agent",
		"gen_ai.agent.name":      "paper-agent",
		"gen_ai.provider.name":   "ollama",
		"gen_ai.request.model":   "fake-model",
		"gen_ai.conversation.id": res.ConversationID,
	} {
		if got := ra[k].AsString(); got != want {
			t.Errorf("invoke_agent %s = %q, want %q", k, got, want)
		}
	}
	if ra["gen_ai.usage.input_tokens"].AsInt64() != 400 || ra["gen_ai.usage.output_tokens"].AsInt64() != 50 {
		t.Errorf("invoke_agent usage = %v/%v", ra["gen_ai.usage.input_tokens"], ra["gen_ai.usage.output_tokens"])
	}
	if res.TraceID != root.SpanContext().TraceID().String() {
		t.Errorf("Result.TraceID = %s, want %s", res.TraceID, root.SpanContext().TraceID())
	}

	chats := by["chat fake-model"]
	if len(chats) != 2 {
		t.Fatalf("chat spans = %d, want 2", len(chats))
	}
	for i, s := range chats {
		if s.SpanKind() != trace.SpanKindClient || s.Parent().SpanID() != root.SpanContext().SpanID() {
			t.Errorf("chat[%d] kind=%v parent=%v, want client child of invoke_agent", i, s.SpanKind(), s.Parent().SpanID())
		}
		a := attrs(s)
		if a["gen_ai.operation.name"].AsString() != "chat" ||
			a["gen_ai.response.model"].AsString() != "fake-model-0001" ||
			a["gen_ai.provider.name"].AsString() != "ollama" ||
			a["server.address"].AsString() != "127.0.0.1" {
			t.Errorf("chat[%d] attrs = %v", i, a)
		}
		if _, ok := a["gen_ai.input.messages"]; ok {
			t.Errorf("chat[%d] recorded message content with capture disabled", i)
		}
	}
	if got := attrs(chats[0])["gen_ai.response.finish_reasons"].AsStringSlice(); len(got) != 1 || got[0] != "tool_calls" {
		t.Errorf("chat[0] finish_reasons = %v", got)
	}
	if a := attrs(chats[1]); a["gen_ai.usage.input_tokens"].AsInt64() != 300 || a["gen_ai.usage.output_tokens"].AsInt64() != 30 {
		t.Errorf("chat[1] usage = %v", a)
	}

	for tool, wantErr := range map[string]string{"get_erp_order": "", "replay_event": "tool_error"} {
		execs := by["execute_tool "+tool]
		if len(execs) != 1 {
			t.Fatalf("execute_tool %s spans = %d, want 1", tool, len(execs))
		}
		ex := execs[0]
		if ex.Parent().SpanID() != root.SpanContext().SpanID() {
			t.Errorf("execute_tool %s is not a child of invoke_agent", tool)
		}
		a := attrs(ex)
		if a["gen_ai.operation.name"].AsString() != "execute_tool" || a["gen_ai.tool.name"].AsString() != tool || a["gen_ai.tool.call.id"].AsString() == "" {
			t.Errorf("execute_tool %s attrs = %v", tool, a)
		}
		if got := a["error.type"].AsString(); got != wantErr {
			t.Errorf("execute_tool %s error.type = %q, want %q", tool, got, wantErr)
		}

		calls := by["tools/call "+tool]
		if len(calls) != 1 || calls[0].Parent().SpanID() != ex.SpanContext().SpanID() || calls[0].SpanKind() != trace.SpanKindClient {
			t.Fatalf("tools/call %s must be one client span under execute_tool", tool)
		}
		if got := attrs(calls[0])["mcp.method.name"].AsString(); got != "tools/call" {
			t.Errorf("tools/call %s mcp.method.name = %q", tool, got)
		}

		// The gateway parents its server span on _meta.traceparent, so it
		// must carry the tools/call client span, not the agent root.
		sc := calls[0].SpanContext()
		want := "00-" + sc.TraceID().String() + "-" + sc.SpanID().String() + "-01"
		if got, _ := h.gateway.metas[tool]["traceparent"].(string); got != want {
			t.Errorf("%s _meta.traceparent = %q, want %q", tool, got, want)
		}
	}
}

func TestRunRecordsGenAIMetrics(t *testing.T) {
	h := newHarness(t, false)
	if _, err := h.agent.Run(context.Background(), "check order o-1"); err != nil {
		t.Fatalf("Run: %v", err)
	}
	var rm metricdata.ResourceMetrics
	if err := h.metrics.Collect(context.Background(), &rm); err != nil {
		t.Fatal(err)
	}
	found := map[string]metricdata.Aggregation{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			found[m.Name] = m.Data
		}
	}

	tokens, ok := found["gen_ai.client.token.usage"].(metricdata.Histogram[int64])
	if !ok {
		t.Fatalf("gen_ai.client.token.usage missing; have %v", keys(found))
	}
	sums := map[string]int64{}
	for _, dp := range tokens.DataPoints {
		tt, _ := dp.Attributes.Value("gen_ai.token.type")
		for _, k := range []attribute.Key{"gen_ai.operation.name", "gen_ai.provider.name", "gen_ai.request.model", "gen_ai.response.model"} {
			if !dp.Attributes.HasValue(k) {
				t.Errorf("token.usage %s point lacks %s", tt.AsString(), k)
			}
		}
		sums[tt.AsString()] += dp.Sum
	}
	if sums["input"] != 400 || sums["output"] != 50 {
		t.Errorf("token usage sums = %v, want input=400 output=50", sums)
	}

	if d, ok := found["gen_ai.client.operation.duration"].(metricdata.Histogram[float64]); !ok || d.DataPoints[0].Count != 2 {
		t.Errorf("gen_ai.client.operation.duration = %+v, want 2 chat observations", found["gen_ai.client.operation.duration"])
	}

	mcpDur, ok := found["mcp.client.operation.duration"].(metricdata.Histogram[float64])
	if !ok {
		t.Fatalf("mcp.client.operation.duration missing")
	}
	seen := map[string]string{}
	for _, dp := range mcpDur.DataPoints {
		method, _ := dp.Attributes.Value("mcp.method.name")
		tool, _ := dp.Attributes.Value("gen_ai.tool.name")
		et, _ := dp.Attributes.Value("error.type")
		seen[method.AsString()+" "+tool.AsString()] = et.AsString()
	}
	want := map[string]string{"tools/list ": "", "tools/call get_erp_order": "", "tools/call replay_event": "tool_error"}
	for k, v := range want {
		if got, ok := seen[k]; !ok || got != v {
			t.Errorf("mcp.client.operation.duration{%s} error.type=%q present=%v, want %q", k, got, ok, v)
		}
	}
}

func TestContentCaptureIsOptIn(t *testing.T) {
	h := newHarness(t, true)
	if _, err := h.agent.Run(context.Background(), "check order o-1"); err != nil {
		t.Fatalf("Run: %v", err)
	}
	by := spansByName(h.spans.Ended())
	chat := attrs(by["chat fake-model"][1])

	var input []semconvMessage
	if err := json.Unmarshal([]byte(chat["gen_ai.input.messages"].AsString()), &input); err != nil {
		t.Fatalf("gen_ai.input.messages: %v", err)
	}
	// user, assistant tool calls, two tool responses; the system prompt is
	// recorded separately.
	if len(input) != 4 || input[0].Role != "user" || input[1].Parts[0].Type != "tool_call" || input[2].Parts[0].Type != "tool_call_response" {
		t.Errorf("gen_ai.input.messages = %s", chat["gen_ai.input.messages"].AsString())
	}
	if !strings.Contains(chat["gen_ai.system_instructions"].AsString(), "paper-agent") {
		t.Errorf("gen_ai.system_instructions = %q", chat["gen_ai.system_instructions"].AsString())
	}
	var output []semconvMessage
	if err := json.Unmarshal([]byte(chat["gen_ai.output.messages"].AsString()), &output); err != nil || len(output) != 1 || output[0].FinishReason != "stop" {
		t.Errorf("gen_ai.output.messages = %s (%v)", chat["gen_ai.output.messages"].AsString(), err)
	}

	ex := attrs(by["execute_tool get_erp_order"][0])
	if ex["gen_ai.tool.call.arguments"].AsString() != `{"order_id":"o-1"}` || !strings.Contains(ex["gen_ai.tool.call.result"].AsString(), `"NEW"`) {
		t.Errorf("execute_tool content attrs = %v", ex)
	}
}

func TestStepBudgetEndsRun(t *testing.T) {
	h := newHarness(t, false)
	h.agent.cfg.MaxSteps = 1
	_, err := h.agent.Run(context.Background(), "check order o-1")
	if err != ErrMaxSteps {
		t.Fatalf("Run error = %v, want ErrMaxSteps", err)
	}
	root := spansByName(h.spans.Ended())["invoke_agent paper-agent"][0]
	if got := attrs(root)["error.type"].AsString(); got != "max_steps" {
		t.Errorf("invoke_agent error.type = %q, want max_steps", got)
	}
}

func TestEmptyReplyIsRepromptedOnce(t *testing.T) {
	h := newHarness(t, false)
	h.model.leadingEmpty = 1
	res, err := h.agent.Run(context.Background(), "check order o-1")
	if err != nil {
		t.Fatalf("Run: %v\n%s", err, h.out)
	}
	if res.Answer == "" || res.EmptyReplies != 1 || res.Steps != 3 {
		t.Fatalf("result = %+v", res)
	}
	retry := h.model.requests[1].Messages
	if last := retry[len(retry)-1]; last.Role != llm.RoleUser || last.Content != emptyReplyNudge {
		t.Fatalf("retry request ends with %+v, want the nudge", last)
	}

	h = newHarness(t, false)
	h.model.leadingEmpty = 2
	res, err = h.agent.Run(context.Background(), "check order o-1")
	if err != nil || res.Answer != "" || res.Steps != 2 {
		t.Fatalf("second empty reply should end the run: res=%+v err=%v", res, err)
	}
}

func keys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}
