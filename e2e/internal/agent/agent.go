// Package agent runs a bounded tool-calling loop: an OpenAI-compatible chat
// model decides, mcp-gateway executes. Every step is traced and measured with
// the OpenTelemetry GenAI conventions, and the W3C trace context travels in
// each tools/call request's _meta so the gateway's spans join the same trace.
package agent

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/paper-company/e2e/internal/llm"
)

const instrumentationName = "github.com/paper-company/e2e/internal/agent"

// DefaultSystemPrompt orients a small model on the tool surface and the
// lakehouse layout so it does not spend steps discovering table names.
const DefaultSystemPrompt = `You are paper-agent, an operations analyst for a paper wholesaler.
You reach company data only through the provided tools. Rules:
- Use tools to look facts up; never invent ids, amounts, statuses or column names.
- If a call needs a value from an earlier result, wait for that result. Never pass a column
  name or placeholder as an argument.
- query_lakehouse accepts one read-only Trino SELECT. Use fully qualified tables:
  iceberg.bronze.orders(event_id, event_type, occurred_at, entity_id, payload_json, ingested_at)
    entity_id is the ERP order id accepted by get_erp_order.
  iceberg.silver.orders(order_id, customer_id, status, total_amount, currency, occurred_at)
  iceberg.gold.risk_flags(invoice_id, order_id, customer_id, invoice_amount, invoice_occurred_at,
    risk_score, is_anomalous, rolling_mean, rolling_stddev)
  For any other table, call get_schema first.
- Keep queries small: select only the columns you need and add ORDER BY ... LIMIT.
- A tool result with status other than "ok" is a refusal (missing scope, guardrail, rate limit)
  or an error. Report refusals; do not retry the same call. Fix and retry a query error once.
- Finish with a short plain-text summary of findings and any refusals.`

const emptyReplyNudge = "Your last reply was empty. Continue the task: call a tool or give the final answer."

// ErrMaxSteps is returned when the model is still requesting tools after
// Config.MaxSteps chat turns.
var ErrMaxSteps = errors.New("agent: step budget exhausted before a final answer")

// ChatClient is the model side of the loop; *llm.Client implements it.
type ChatClient interface {
	Chat(ctx context.Context, req llm.Request) (*llm.Response, error)
}

// Config controls one agent.
type Config struct {
	// Name is gen_ai.agent.name and the suffix of the invoke_agent span.
	Name string
	// Model is the requested model (gen_ai.request.model).
	Model string
	// Provider is gen_ai.provider.name, e.g. "ollama" or "openai".
	Provider string
	// ServerAddress and ServerPort identify the model endpoint
	// (server.address, server.port). Optional.
	ServerAddress string
	ServerPort    int
	SystemPrompt  string
	Temperature   *float64
	// MaxSteps bounds chat turns per run, which bounds tool calls as well.
	MaxSteps int
	// ChatTimeout and ToolTimeout bound each model and each MCP call.
	ChatTimeout time.Duration
	ToolTimeout time.Duration
	// MaxToolResultBytes truncates tool output before it is fed back to the
	// model, so one wide query cannot exhaust a small context window.
	MaxToolResultBytes int
	// CaptureContent records prompts, completions, tool arguments and tool
	// results on spans. Off by default: they can carry business data.
	CaptureContent bool
}

func (c *Config) defaults() {
	if c.Name == "" {
		c.Name = "paper-agent"
	}
	if c.SystemPrompt == "" {
		c.SystemPrompt = DefaultSystemPrompt
	}
	if c.MaxSteps <= 0 {
		c.MaxSteps = 8
	}
	if c.ChatTimeout <= 0 {
		c.ChatTimeout = 120 * time.Second
	}
	if c.ToolTimeout <= 0 {
		c.ToolTimeout = 30 * time.Second
	}
	if c.MaxToolResultBytes <= 0 {
		c.MaxToolResultBytes = 16 << 10
	}
}

// Deps are the agent's collaborators. Nil telemetry fields fall back to the
// global OpenTelemetry providers and propagator.
type Deps struct {
	Chat           ChatClient
	Session        *mcp.ClientSession
	Out            io.Writer
	TracerProvider trace.TracerProvider
	MeterProvider  metric.MeterProvider
	Propagator     propagation.TextMapPropagator
}

// Agent is safe for sequential Runs only.
type Agent struct {
	cfg     Config
	chat    ChatClient
	session *mcp.ClientSession
	out     io.Writer
	tracer  trace.Tracer
	prop    propagation.TextMapPropagator
	ins     instruments
}

// New validates cfg and builds an Agent.
func New(cfg Config, deps Deps) (*Agent, error) {
	cfg.defaults()
	if cfg.Model == "" {
		return nil, errors.New("agent: model is required")
	}
	if deps.Chat == nil || deps.Session == nil {
		return nil, errors.New("agent: chat client and MCP session are required")
	}
	tp, mp, prop := deps.TracerProvider, deps.MeterProvider, deps.Propagator
	if tp == nil {
		tp = otel.GetTracerProvider()
	}
	if mp == nil {
		mp = otel.GetMeterProvider()
	}
	if prop == nil {
		prop = otel.GetTextMapPropagator()
	}
	ins, err := newInstruments(mp.Meter(instrumentationName))
	if err != nil {
		return nil, err
	}
	out := deps.Out
	if out == nil {
		out = io.Discard
	}
	return &Agent{
		cfg:     cfg,
		chat:    deps.Chat,
		session: deps.Session,
		out:     out,
		tracer:  tp.Tracer(instrumentationName),
		prop:    prop,
		ins:     ins,
	}, nil
}

// Result summarises one run.
type Result struct {
	Answer         string
	Steps          int
	ToolCalls      int
	InputTokens    int
	OutputTokens   int
	ConversationID string
	TraceID        string
	// EmptyReplies counts model turns with neither content nor tool calls.
	EmptyReplies int
}

// Run executes task until the model answers without tool calls or MaxSteps
// chat turns have passed. Tool failures are fed back to the model; only
// model, transport and budget failures end the run with an error.
func (a *Agent) Run(ctx context.Context, task string) (res Result, err error) {
	res.ConversationID = newID()
	ctx, span := a.tracer.Start(ctx, opInvokeAgent+" "+a.cfg.Name,
		trace.WithSpanKind(trace.SpanKindInternal),
		trace.WithAttributes(
			attrOperationName.String(opInvokeAgent),
			attrProviderName.String(a.cfg.Provider),
			attrAgentName.String(a.cfg.Name),
			attrConversationID.String(res.ConversationID),
			attrRequestModel.String(a.cfg.Model),
		))
	if sc := span.SpanContext(); sc.HasTraceID() {
		res.TraceID = sc.TraceID().String()
	}
	defer func() {
		span.SetAttributes(attrInputTokens.Int(res.InputTokens), attrOutputTokens.Int(res.OutputTokens))
		if err != nil {
			span.SetAttributes(attrErrorType.String(agentErrorType(err)))
			span.SetStatus(codes.Error, err.Error())
		}
		span.End()
	}()

	tools, err := a.listTools(ctx)
	if err != nil {
		return res, err
	}
	names := make([]string, len(tools))
	for i, t := range tools {
		names[i] = t.Function.Name
	}
	fmt.Fprintf(a.out, "task   %s\ntools  %s\n", task, strings.Join(names, ", "))

	msgs := []llm.Message{
		{Role: llm.RoleSystem, Content: a.cfg.SystemPrompt},
		{Role: llm.RoleUser, Content: task},
	}
	nudged := false
	for res.Steps < a.cfg.MaxSteps {
		res.Steps++
		start := time.Now()
		resp, err := a.chatStep(ctx, res.ConversationID, msgs, tools)
		if err != nil {
			fmt.Fprintf(a.out, "\n[%d] chat %s  error: %v\n", res.Steps, a.cfg.Model, err)
			return res, err
		}
		choice := resp.Choices[0]
		in, out := usage(resp)
		res.InputTokens += in
		res.OutputTokens += out
		fmt.Fprintf(a.out, "\n[%d] chat %s  finish=%s  tokens in=%d out=%d  %s\n",
			res.Steps, a.cfg.Model, choice.FinishReason, in, out, time.Since(start).Round(time.Millisecond))

		msg := choice.Message
		msg.Role = llm.RoleAssistant
		msgs = append(msgs, msg)
		if len(msg.ToolCalls) == 0 && strings.TrimSpace(msg.Content) == "" && !nudged {
			// Small local models occasionally emit a malformed tool call that the
			// server drops, leaving an empty stop. Re-prompt once instead of
			// returning an empty answer; the retry still counts against MaxSteps.
			nudged = true
			res.EmptyReplies++
			fmt.Fprintf(a.out, "    empty reply, re-prompting once\n")
			msgs = append(msgs, llm.Message{Role: llm.RoleUser, Content: emptyReplyNudge})
			continue
		}
		if len(msg.ToolCalls) == 0 {
			res.Answer = strings.TrimSpace(msg.Content)
			fmt.Fprintf(a.out, "\nanswer\n%s\n", indent(res.Answer))
			return res, nil
		}
		if text := strings.TrimSpace(msg.Content); text != "" {
			fmt.Fprintf(a.out, "    %s\n", oneLine(text, 200))
		}
		for _, call := range msg.ToolCalls {
			res.ToolCalls++
			content := a.executeTool(ctx, res.ConversationID, call)
			msgs = append(msgs, llm.Message{Role: llm.RoleTool, ToolCallID: call.ID, Content: content})
		}
	}
	fmt.Fprintf(a.out, "\nstopped after %d steps without a final answer\n", res.Steps)
	return res, ErrMaxSteps
}

func agentErrorType(err error) string {
	if errors.Is(err, ErrMaxSteps) {
		return "max_steps"
	}
	return errorType(err)
}

func usage(resp *llm.Response) (in, out int) {
	if resp.Usage == nil {
		return 0, 0
	}
	return resp.Usage.PromptTokens, resp.Usage.CompletionTokens
}

// listTools fetches the gateway's tool catalogue and converts each MCP input
// schema into an OpenAI function definition.
func (a *Agent) listTools(ctx context.Context) ([]llm.Tool, error) {
	ctx, span := a.tracer.Start(ctx, mcpToolsList,
		trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(attrMCPMethodName.String(mcpToolsList)))
	defer span.End()
	if id := a.session.ID(); id != "" {
		span.SetAttributes(attrMCPSessionID.String(id))
	}
	start := time.Now()
	var tools []llm.Tool
	var err error
	for t, iterErr := range a.session.Tools(ctx, nil) {
		if iterErr != nil {
			err = iterErr
			break
		}
		tools = append(tools, llm.Tool{Type: "function", Function: llm.Function{
			Name:        t.Name,
			Description: t.Description,
			Parameters:  functionParameters(t.InputSchema),
		}})
	}
	attrs := []attribute.KeyValue{attrMCPMethodName.String(mcpToolsList)}
	if err != nil {
		et := errorType(err)
		attrs = append(attrs, attrErrorType.String(et))
		span.SetAttributes(attrErrorType.String(et))
		span.SetStatus(codes.Error, err.Error())
		err = fmt.Errorf("mcp tools/list: %w", err)
	}
	a.ins.mcpDuration.Record(ctx, time.Since(start).Seconds(), metric.WithAttributes(attrs...))
	return tools, err
}

// functionParameters normalises an MCP inputSchema into the JSON Schema
// object OpenAI-style function calling expects. Some backends reject
// "$schema"/"$id" or a schema without "properties", so those are fixed up.
func functionParameters(schema any) json.RawMessage {
	m := map[string]any{}
	if raw, err := json.Marshal(schema); err == nil {
		_ = json.Unmarshal(raw, &m)
	}
	if m == nil {
		m = map[string]any{}
	}
	delete(m, "$schema")
	delete(m, "$id")
	if _, ok := m["type"]; !ok {
		m["type"] = "object"
	}
	if _, ok := m["properties"]; !ok {
		m["properties"] = map[string]any{}
	}
	raw, _ := json.Marshal(m)
	return raw
}

func (a *Agent) chatStep(ctx context.Context, conversationID string, msgs []llm.Message, tools []llm.Tool) (*llm.Response, error) {
	common := []attribute.KeyValue{
		attrOperationName.String(opChat),
		attrProviderName.String(a.cfg.Provider),
		attrRequestModel.String(a.cfg.Model),
	}
	if a.cfg.ServerAddress != "" {
		common = append(common, attrServerAddress.String(a.cfg.ServerAddress))
		if a.cfg.ServerPort > 0 {
			common = append(common, attrServerPort.Int(a.cfg.ServerPort))
		}
	}
	ctx, span := a.tracer.Start(ctx, opChat+" "+a.cfg.Model,
		trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(common...),
		trace.WithAttributes(attrConversationID.String(conversationID)))
	defer span.End()
	if a.cfg.Temperature != nil {
		span.SetAttributes(attrRequestTemperature.Float64(*a.cfg.Temperature))
	}
	if a.cfg.CaptureContent {
		span.SetAttributes(inputMessagesAttrs(msgs)...)
	}

	callCtx, cancel := context.WithTimeout(ctx, a.cfg.ChatTimeout)
	defer cancel()
	start := time.Now()
	resp, err := a.chat.Chat(callCtx, llm.Request{
		Model:       a.cfg.Model,
		Messages:    msgs,
		Tools:       tools,
		Temperature: a.cfg.Temperature,
	})
	elapsed := time.Since(start).Seconds()
	if err != nil {
		et := errorType(err)
		span.SetAttributes(attrErrorType.String(et))
		span.SetStatus(codes.Error, err.Error())
		a.ins.opDuration.Record(ctx, elapsed, metric.WithAttributes(common...), metric.WithAttributes(attrErrorType.String(et)))
		return nil, err
	}

	reasons := make([]string, len(resp.Choices))
	for i, c := range resp.Choices {
		reasons[i] = c.FinishReason
	}
	span.SetAttributes(attrFinishReasons.StringSlice(reasons))
	if resp.ID != "" {
		span.SetAttributes(attrResponseID.String(resp.ID))
	}
	metricAttrs := slices.Clip(common)
	if resp.Model != "" {
		span.SetAttributes(attrResponseModel.String(resp.Model))
		metricAttrs = slices.Concat(metricAttrs, []attribute.KeyValue{attrResponseModel.String(resp.Model)})
	}
	a.ins.opDuration.Record(ctx, elapsed, metric.WithAttributes(metricAttrs...))
	if resp.Usage != nil {
		in, out := usage(resp)
		span.SetAttributes(attrInputTokens.Int(in), attrOutputTokens.Int(out))
		a.ins.tokenUsage.Record(ctx, int64(in), metric.WithAttributes(metricAttrs...), metric.WithAttributes(attrTokenType.String("input")))
		a.ins.tokenUsage.Record(ctx, int64(out), metric.WithAttributes(metricAttrs...), metric.WithAttributes(attrTokenType.String("output")))
	}
	if a.cfg.CaptureContent {
		span.SetAttributes(outputMessagesAttr(resp.Choices))
	}
	return resp, nil
}

// executeTool runs one model-requested call through MCP and returns the text
// fed back to the model. It never fails: malformed arguments, transport
// errors and tool refusals all become tool results the model can react to.
func (a *Agent) executeTool(ctx context.Context, conversationID string, call llm.ToolCall) string {
	name := call.Function.Name
	ctx, span := a.tracer.Start(ctx, opExecuteTool+" "+name,
		trace.WithSpanKind(trace.SpanKindInternal),
		trace.WithAttributes(
			attrOperationName.String(opExecuteTool),
			attrProviderName.String(a.cfg.Provider),
			attrToolName.String(name),
			attrToolCallID.String(call.ID),
			attrToolType.String("extension"),
			attrConversationID.String(conversationID),
		))
	defer span.End()
	if a.cfg.CaptureContent {
		span.SetAttributes(attrToolCallArguments.String(call.Function.Arguments))
	}
	fmt.Fprintf(a.out, "    -> %s %s\n", name, oneLine(call.Function.Arguments, 300))

	content, errType := a.callTool(ctx, name, call.Function.Arguments)
	if len(content) > a.cfg.MaxToolResultBytes {
		content = content[:a.cfg.MaxToolResultBytes] + "\n[truncated]"
	}
	if errType != "" {
		span.SetAttributes(attrErrorType.String(errType))
		span.SetStatus(codes.Error, oneLine(content, 200))
		fmt.Fprintf(a.out, "    <- %s  %s\n", errType, oneLine(content, 300))
	} else {
		fmt.Fprintf(a.out, "    <- ok  %d bytes\n", len(content))
	}
	if a.cfg.CaptureContent {
		span.SetAttributes(attrToolCallResult.String(content))
	}
	return content
}

// callTool issues tools/call under its own CLIENT span, whose context is
// injected into params._meta (MCP semconv) so the gateway's server span
// becomes its child. It returns the tool's text and an error.type, empty on
// success.
func (a *Agent) callTool(ctx context.Context, name, rawArgs string) (string, string) {
	var args map[string]any
	if strings.TrimSpace(rawArgs) == "" {
		args = map[string]any{}
	} else if err := json.Unmarshal([]byte(rawArgs), &args); err != nil {
		return fmt.Sprintf(`{"status":"invalid_input","error":"arguments are not a JSON object: %v"}`, err), "invalid_arguments"
	}

	attrs := []attribute.KeyValue{
		attrMCPMethodName.String(mcpToolsCall),
		attrToolName.String(name),
	}
	ctx, span := a.tracer.Start(ctx, mcpToolsCall+" "+name,
		trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(attrs...),
		trace.WithAttributes(attrOperationName.String(opExecuteTool)))
	defer span.End()
	if id := a.session.ID(); id != "" {
		span.SetAttributes(attrMCPSessionID.String(id))
	}

	carrier := propagation.MapCarrier{}
	a.prop.Inject(ctx, carrier)
	meta := mcp.Meta{}
	for k, v := range carrier {
		meta[k] = v
	}

	callCtx, cancel := context.WithTimeout(ctx, a.cfg.ToolTimeout)
	defer cancel()
	start := time.Now()
	res, err := a.session.CallTool(callCtx, &mcp.CallToolParams{Meta: meta, Name: name, Arguments: args})
	elapsed := time.Since(start).Seconds()

	var content, errType string
	switch {
	case err != nil:
		errType = errorType(err)
		content = marshalString(map[string]string{"status": "error", "error": err.Error()})
	case res.IsError:
		errType = errorTypeTool
		content = resultText(res)
	default:
		content = resultText(res)
	}
	if errType != "" {
		attrs = append(attrs, attrErrorType.String(errType))
		span.SetAttributes(attrErrorType.String(errType))
		span.SetStatus(codes.Error, oneLine(content, 200))
	}
	a.ins.mcpDuration.Record(ctx, elapsed, metric.WithAttributes(attrs...))
	return content, errType
}

// resultText flattens a CallToolResult into one string: text parts joined,
// falling back to the structured content as JSON.
func resultText(res *mcp.CallToolResult) string {
	var parts []string
	for _, c := range res.Content {
		if t, ok := c.(*mcp.TextContent); ok {
			parts = append(parts, t.Text)
		}
	}
	if len(parts) == 0 && res.StructuredContent != nil {
		return marshalString(res.StructuredContent)
	}
	return strings.Join(parts, "\n")
}

func newID() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func oneLine(s string, max int) string {
	s = strings.Join(strings.Fields(s), " ")
	if len(s) > max {
		return s[:max] + "..."
	}
	return s
}

func indent(s string) string {
	return "  " + strings.ReplaceAll(s, "\n", "\n  ")
}
