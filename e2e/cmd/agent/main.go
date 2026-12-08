// Command agent is paper-agent: an LLM that answers operational questions by
// calling mcp-gateway tools, instrumented with the OpenTelemetry GenAI
// conventions.
//
//	go run ./cmd/agent                         # default task
//	go run ./cmd/agent -task "..."             # custom task
//	go run ./cmd/agent -list-tools             # MCP side only, no model needed
//
// The model is any OpenAI-compatible Chat Completions endpoint (LLM_BASE_URL,
// default a local Ollama). The gateway token is minted locally with the scopes
// in -scopes; replay_event's admin:replay is not granted unless asked for.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"

	"github.com/paper-company/e2e/internal/agent"
	"github.com/paper-company/e2e/internal/llm"
	"github.com/paper-company/e2e/internal/stack"
	"github.com/paper-company/e2e/internal/telemetry"
)

const (
	serviceName = "paper-agent"
	// qwen2.5:7b is the smallest widely available Ollama model whose tool
	// calling is reliable enough for multi-step SQL work; 3B-class models
	// tend to answer without calling tools.
	defaultModel   = "qwen2.5:7b"
	defaultBaseURL = "http://localhost:11434/v1"
	defaultScopes  = stack.ScopeReadERP + "," + stack.ScopeReadLakehouse
	defaultTask    = "First find the most recently ingested order in iceberg.bronze.orders and, once you " +
		"have its entity_id, fetch it from the ERP with get_erp_order. Then list the five customers " +
		"with the most anomalous invoices (is_anomalous = true) in iceberg.gold.risk_flags, with their " +
		"highest risk_score. Summarise the latest order and the customer risk picture."
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "agent: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	var (
		task        = flag.String("task", defaultTask, "instruction for the agent")
		listTools   = flag.Bool("list-tools", false, "list the gateway's tools and exit; needs no model")
		scopes      = flag.String("scopes", envOr("AGENT_SCOPES", defaultScopes), "comma-separated scopes for the minted gateway token")
		maxSteps    = flag.Int("max-steps", 8, "maximum chat turns per run")
		chatTimeout = flag.Duration("chat-timeout", 120*time.Second, "timeout per model call")
		toolTimeout = flag.Duration("tool-timeout", 30*time.Second, "timeout per MCP tool call")
	)
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	shutdown, err := telemetry.Setup(ctx, serviceName)
	if err != nil {
		return fmt.Errorf("telemetry: %w", err)
	}
	defer func() {
		// The run context may already be cancelled; flushing gets its own.
		flushCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := shutdown(flushCtx); err != nil {
			fmt.Fprintf(os.Stderr, "agent: telemetry flush: %v\n", err)
		}
	}()

	cfg := stack.ConfigFromEnv()
	token, err := stack.MintToken(cfg.JWTSecret, serviceName, splitScopes(*scopes), time.Hour)
	if err != nil {
		return err
	}
	session, err := connect(ctx, cfg.MCPGatewayURL+"/mcp", token)
	if err != nil {
		return fmt.Errorf("connect to mcp-gateway at %s: %w", cfg.MCPGatewayURL, err)
	}
	defer session.Close()

	if *listTools {
		for t, err := range session.Tools(ctx, nil) {
			if err != nil {
				return err
			}
			fmt.Printf("%-20s %s\n", t.Name, t.Description)
		}
		return nil
	}

	baseURL := envOr("LLM_BASE_URL", defaultBaseURL)
	host, port := llm.Endpoint(baseURL)
	a, err := agent.New(agent.Config{
		Name:           serviceName,
		Model:          envOr("LLM_MODEL", defaultModel),
		Provider:       envOr("LLM_PROVIDER", llm.ProviderName(baseURL)),
		ServerAddress:  host,
		ServerPort:     port,
		Temperature:    temperature(),
		MaxSteps:       *maxSteps,
		ChatTimeout:    *chatTimeout,
		ToolTimeout:    *toolTimeout,
		CaptureContent: strings.EqualFold(os.Getenv("OTEL_INSTRUMENTATION_GENAI_CAPTURE_MESSAGE_CONTENT"), "true"),
	}, agent.Deps{
		Chat: &llm.Client{
			BaseURL: baseURL,
			APIKey:  os.Getenv("LLM_API_KEY"),
			HTTP:    &http.Client{Transport: otelhttp.NewTransport(http.DefaultTransport)},
		},
		Session: session,
		Out:     os.Stdout,
	})
	if err != nil {
		return err
	}

	res, err := a.Run(ctx, *task)
	fmt.Printf("\nsteps=%d tool_calls=%d tokens in=%d out=%d conversation=%s\n",
		res.Steps, res.ToolCalls, res.InputTokens, res.OutputTokens, res.ConversationID)
	if telemetry.Enabled() && res.TraceID != "" {
		fmt.Printf("trace %s\n", res.TraceID)
	}
	if err != nil {
		var apiErr *llm.APIError
		if !errors.As(err, &apiErr) && !errors.Is(err, agent.ErrMaxSteps) && ctx.Err() == nil {
			err = fmt.Errorf("%w\n(is an OpenAI-compatible endpoint serving %s at %s?)", err, envOr("LLM_MODEL", defaultModel), baseURL)
		}
		return err
	}
	return nil
}

// connect opens a Streamable HTTP MCP session. The bearer token is verified
// by the gateway when the session is created.
func connect(ctx context.Context, endpoint, token string) (*mcp.ClientSession, error) {
	client := mcp.NewClient(&mcp.Implementation{Name: serviceName, Version: "0.1.0"}, nil)
	transport := &mcp.StreamableClientTransport{
		Endpoint: endpoint,
		HTTPClient: &http.Client{Transport: bearer{
			token: token,
			next:  otelhttp.NewTransport(http.DefaultTransport),
		}},
		// The agent never handles server-initiated messages, so the
		// long-lived GET stream would only hold a connection open.
		DisableStandaloneSSE: true,
	}
	return client.Connect(ctx, transport, nil)
}

type bearer struct {
	token string
	next  http.RoundTripper
}

func (b bearer) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	r.Header.Set("Authorization", "Bearer "+b.token)
	return b.next.RoundTrip(r)
}

func splitScopes(s string) []string {
	var out []string
	for _, f := range strings.FieldsFunc(s, func(r rune) bool { return r == ',' || r == ' ' }) {
		out = append(out, f)
	}
	return out
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

// temperature is unset unless LLM_TEMPERATURE is given, leaving the
// model's own default. Greedy decoding (0) makes small local models loop.
func temperature() *float64 {
	v, err := strconv.ParseFloat(os.Getenv("LLM_TEMPERATURE"), 64)
	if err != nil {
		return nil
	}
	return &v
}
