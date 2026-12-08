package agent

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/paper-company/e2e/internal/llm"
)

// Attribute keys from the OpenTelemetry GenAI and MCP semantic conventions.
// They are spelled out rather than imported from a semconv package because
// both conventions are still in development and the generated Go constants
// lag the spec.
const (
	attrOperationName      = attribute.Key("gen_ai.operation.name")
	attrProviderName       = attribute.Key("gen_ai.provider.name")
	attrRequestModel       = attribute.Key("gen_ai.request.model")
	attrRequestTemperature = attribute.Key("gen_ai.request.temperature")
	attrResponseModel      = attribute.Key("gen_ai.response.model")
	attrResponseID         = attribute.Key("gen_ai.response.id")
	attrFinishReasons      = attribute.Key("gen_ai.response.finish_reasons")
	attrInputTokens        = attribute.Key("gen_ai.usage.input_tokens")
	attrOutputTokens       = attribute.Key("gen_ai.usage.output_tokens")
	attrTokenType          = attribute.Key("gen_ai.token.type")
	attrAgentName          = attribute.Key("gen_ai.agent.name")
	attrConversationID     = attribute.Key("gen_ai.conversation.id")
	attrToolName           = attribute.Key("gen_ai.tool.name")
	attrToolCallID         = attribute.Key("gen_ai.tool.call.id")
	attrToolType           = attribute.Key("gen_ai.tool.type")
	attrToolCallArguments  = attribute.Key("gen_ai.tool.call.arguments")
	attrToolCallResult     = attribute.Key("gen_ai.tool.call.result")
	attrInputMessages      = attribute.Key("gen_ai.input.messages")
	attrOutputMessages     = attribute.Key("gen_ai.output.messages")
	attrSystemInstructions = attribute.Key("gen_ai.system_instructions")
	attrMCPMethodName      = attribute.Key("mcp.method.name")
	attrMCPSessionID       = attribute.Key("mcp.session.id")
	attrServerAddress      = attribute.Key("server.address")
	attrServerPort         = attribute.Key("server.port")
	attrErrorType          = attribute.Key("error.type")
)

const (
	opChat        = "chat"
	opExecuteTool = "execute_tool"
	opInvokeAgent = "invoke_agent"

	mcpToolsCall = "tools/call"
	mcpToolsList = "tools/list"

	// errorTypeTool is the MCP semconv value for a CallToolResult with
	// isError=true: the call succeeded at the protocol level but the tool
	// refused or failed (scope denial, guardrail, upstream error).
	errorTypeTool  = "tool_error"
	errorTypeOther = "_OTHER"
)

// Advisory bucket boundaries from the GenAI and MCP metric conventions.
var (
	tokenBuckets = []float64{1, 4, 16, 64, 256, 1024, 4096, 16384, 65536, 262144, 1048576, 4194304, 16777216, 67108864}
	genAIBuckets = []float64{0.01, 0.02, 0.04, 0.08, 0.16, 0.32, 0.64, 1.28, 2.56, 5.12, 10.24, 20.48, 40.96, 81.92}
	mcpBuckets   = []float64{0.01, 0.02, 0.05, 0.1, 0.2, 0.5, 1, 2, 5, 10, 30, 60, 120, 300}
)

type instruments struct {
	tokenUsage  metric.Int64Histogram
	opDuration  metric.Float64Histogram
	mcpDuration metric.Float64Histogram
}

func newInstruments(m metric.Meter) (instruments, error) {
	var ins instruments
	var err, e error
	ins.tokenUsage, e = m.Int64Histogram("gen_ai.client.token.usage",
		metric.WithUnit("{token}"),
		metric.WithDescription("Number of input and output tokens used."),
		metric.WithExplicitBucketBoundaries(tokenBuckets...))
	err = errors.Join(err, e)
	ins.opDuration, e = m.Float64Histogram("gen_ai.client.operation.duration",
		metric.WithUnit("s"),
		metric.WithDescription("GenAI operation duration."),
		metric.WithExplicitBucketBoundaries(genAIBuckets...))
	err = errors.Join(err, e)
	ins.mcpDuration, e = m.Float64Histogram("mcp.client.operation.duration",
		metric.WithUnit("s"),
		metric.WithDescription("Duration of the MCP request as observed by the client."),
		metric.WithExplicitBucketBoundaries(mcpBuckets...))
	err = errors.Join(err, e)
	return ins, err
}

// errorType maps an error to a low-cardinality error.type value: "timeout"
// for deadline expiry, the HTTP status code for API errors, "_OTHER" otherwise.
func errorType(err error) string {
	var apiErr *llm.APIError
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.As(err, &apiErr):
		return strconv.Itoa(apiErr.StatusCode)
	default:
		return errorTypeOther
	}
}

// The structures below follow the JSON schema the GenAI conventions define
// for gen_ai.input.messages and gen_ai.output.messages: a role plus typed
// parts, independent of any one provider's wire format.

type semconvPart struct {
	Type      string `json:"type"`
	Content   string `json:"content,omitempty"`
	ID        string `json:"id,omitempty"`
	Name      string `json:"name,omitempty"`
	Arguments any    `json:"arguments,omitempty"`
	Response  any    `json:"response,omitempty"`
}

type semconvMessage struct {
	Role         string        `json:"role"`
	Parts        []semconvPart `json:"parts"`
	FinishReason string        `json:"finish_reason,omitempty"`
}

func toSemconvMessage(m llm.Message) semconvMessage {
	out := semconvMessage{Role: m.Role, Parts: []semconvPart{}}
	if m.Role == llm.RoleTool {
		out.Parts = append(out.Parts, semconvPart{Type: "tool_call_response", ID: m.ToolCallID, Response: m.Content})
		return out
	}
	if m.Content != "" {
		out.Parts = append(out.Parts, semconvPart{Type: "text", Content: m.Content})
	}
	for _, tc := range m.ToolCalls {
		var args any = tc.Function.Arguments
		var parsed map[string]any
		if json.Unmarshal([]byte(tc.Function.Arguments), &parsed) == nil {
			args = parsed
		}
		out.Parts = append(out.Parts, semconvPart{Type: "tool_call", ID: tc.ID, Name: tc.Function.Name, Arguments: args})
	}
	return out
}

func marshalString(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		return ""
	}
	return string(b)
}

// inputMessagesAttrs splits the request into gen_ai.system_instructions and
// gen_ai.input.messages, as the conventions keep system prompts separate.
func inputMessagesAttrs(msgs []llm.Message) []attribute.KeyValue {
	var system []semconvPart
	input := make([]semconvMessage, 0, len(msgs))
	for _, m := range msgs {
		if m.Role == llm.RoleSystem {
			system = append(system, semconvPart{Type: "text", Content: m.Content})
			continue
		}
		input = append(input, toSemconvMessage(m))
	}
	attrs := []attribute.KeyValue{attrInputMessages.String(marshalString(input))}
	if len(system) > 0 {
		attrs = append(attrs, attrSystemInstructions.String(marshalString(system)))
	}
	return attrs
}

func outputMessagesAttr(choices []llm.Choice) attribute.KeyValue {
	out := make([]semconvMessage, 0, len(choices))
	for _, c := range choices {
		m := toSemconvMessage(c.Message)
		m.FinishReason = c.FinishReason
		out = append(out, m)
	}
	return attrOutputMessages.String(marshalString(out))
}
