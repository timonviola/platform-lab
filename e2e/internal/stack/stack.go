// Package stack is the client side of the live kind stack: endpoint
// configuration, liveness fingerprints, and thin wrappers over the erp-core
// REST surface and mcp-gateway's /debug/tools endpoint.
//
// erp-core has no NodePort; it is reached through
// `kubectl -n erp port-forward svc/erp-core 28081:8080`. mcp-gateway is
// exposed on NodePort 27331 and is the only path to Trino.
package stack

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
)

const (
	defaultERPCoreURL    = "http://localhost:28081"
	defaultMCPGatewayURL = "http://localhost:27331"
	// Matches the dev value of the gateway/mcp-jwt-secret Secret
	// (k8s/base/mcp-gateway/secret.yaml). Override with MCP_JWT_SECRET when
	// the cluster uses a rotated secret.
	defaultJWTSecret = "CHANGE-ME-dev-only-not-for-production"
)

// Config holds the stack endpoints and the gateway's HS256 signing secret.
type Config struct {
	ERPCoreURL    string
	MCPGatewayURL string
	JWTSecret     string
}

// ConfigFromEnv reads ERP_CORE_URL, MCP_GATEWAY_URL and MCP_JWT_SECRET,
// falling back to the kind defaults.
func ConfigFromEnv() Config {
	return Config{
		ERPCoreURL:    envOr("ERP_CORE_URL", defaultERPCoreURL),
		MCPGatewayURL: envOr("MCP_GATEWAY_URL", defaultMCPGatewayURL),
		JWTSecret:     envOr("MCP_JWT_SECRET", defaultJWTSecret),
	}
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

// Client talks to erp-core and mcp-gateway.
type Client struct {
	Config
	HTTP *http.Client
}

// New returns a Client configured from the environment. Its transport
// propagates the caller's trace context, so a traced run (cmd/demo) shows up
// as the parent of erp-core and mcp-gateway server spans. With no SDK
// installed the wrapper is a no-op.
func New() *Client {
	return &Client{
		Config: ConfigFromEnv(),
		HTTP:   &http.Client{Timeout: 15 * time.Second, Transport: otelhttp.NewTransport(http.DefaultTransport)},
	}
}

// Response is a fully-read HTTP response.
type Response struct {
	Status int
	Body   []byte
}

// Decode unmarshals the body as JSON into v.
func (r Response) Decode(v any) error {
	if err := json.Unmarshal(r.Body, v); err != nil {
		return fmt.Errorf("decode HTTP %d body %q: %w", r.Status, truncate(r.Body), err)
	}
	return nil
}

func (r Response) String() string {
	return fmt.Sprintf("HTTP %d: %s", r.Status, truncate(r.Body))
}

func truncate(b []byte) string {
	const max = 512
	if len(b) > max {
		return string(b[:max]) + "..."
	}
	return string(b)
}

// Do sends a request with an optional JSON body and bearer token. Non-2xx
// statuses are returned as a Response, not an error.
func (c *Client) Do(ctx context.Context, method, url string, body any, token string) (Response, error) {
	var reader io.Reader
	if body != nil {
		buf, err := json.Marshal(body)
		if err != nil {
			return Response{}, err
		}
		reader = bytes.NewReader(buf)
	}
	req, err := http.NewRequestWithContext(ctx, method, url, reader)
	if err != nil {
		return Response{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return Response{}, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return Response{}, err
	}
	return Response{Status: resp.StatusCode, Body: raw}, nil
}

// ERPCoreReady fingerprints erp-core by its OData customer collection rather
// than trusting any HTTP 200 on the port.
func (c *Client) ERPCoreReady(ctx context.Context) error {
	_, err := c.FirstCustomerID(ctx)
	return err
}

// GatewayReady fingerprints mcp-gateway by its exact /healthz body.
func (c *Client) GatewayReady(ctx context.Context) error {
	resp, err := c.Do(ctx, http.MethodGet, c.MCPGatewayURL+"/healthz", nil, "")
	if err != nil {
		return err
	}
	if resp.Status != http.StatusOK || string(bytes.TrimSpace(resp.Body)) != "ok" {
		return fmt.Errorf("unexpected /healthz response: %s", resp)
	}
	return nil
}

// FirstCustomerID returns the id of the first customer in erp-core's OData feed.
func (c *Client) FirstCustomerID(ctx context.Context) (string, error) {
	resp, err := c.Do(ctx, http.MethodGet, c.ERPCoreURL+"/odata/Customers?$format=json&$top=1", nil, "")
	if err != nil {
		return "", err
	}
	if resp.Status != http.StatusOK {
		return "", fmt.Errorf("OData Customers: %s", resp)
	}
	var feed struct {
		Value []struct {
			ID string `json:"id"`
		} `json:"value"`
	}
	if err := resp.Decode(&feed); err != nil {
		return "", err
	}
	if len(feed.Value) == 0 || feed.Value[0].ID == "" {
		return "", fmt.Errorf("OData Customers returned no customers: %s", resp)
	}
	return feed.Value[0].ID, nil
}

// NewOrder is the erp-core POST /orders request body.
type NewOrder struct {
	Vbeln      string  `json:"vbeln"`
	CustomerID string  `json:"customer_id"`
	Material   string  `json:"material"`
	Quantity   int     `json:"quantity"`
	UnitPrice  float64 `json:"unit_price"`
	Currency   string  `json:"currency"`
}

// Order is the subset of erp-core's order representation the suite asserts on.
type Order struct {
	ID         string  `json:"id"`
	Vbeln      string  `json:"vbeln"`
	CustomerID string  `json:"customer_id"`
	Status     string  `json:"status"`
	Material   string  `json:"material"`
	Quantity   int     `json:"quantity"`
	UnitPrice  float64 `json:"unit_price"`
	Currency   string  `json:"currency"`
}

// CreateOrder posts an order to erp-core. The write commits the order row and
// its outbox row in one transaction.
func (c *Client) CreateOrder(ctx context.Context, o NewOrder) (Order, error) {
	resp, err := c.Do(ctx, http.MethodPost, c.ERPCoreURL+"/orders", o, "")
	if err != nil {
		return Order{}, err
	}
	if resp.Status != http.StatusOK && resp.Status != http.StatusCreated {
		return Order{}, fmt.Errorf("create order: %s", resp)
	}
	var out Order
	if err := resp.Decode(&out); err != nil {
		return Order{}, err
	}
	return out, nil
}

// ToolResult is mcp-gateway's tool envelope.
type ToolResult struct {
	Status string          `json:"status"`
	Data   json.RawMessage `json:"data,omitempty"`
	Error  string          `json:"error,omitempty"`
}

// ToolCall is one /debug/tools invocation: the HTTP response plus the decoded
// envelope (zero if the body was not JSON).
type ToolCall struct {
	Response
	Result ToolResult
}

// CallTool invokes a gateway tool through POST /debug/tools/<name>, which
// runs the same dispatcher (scope check, rate limit, schema, audit) as MCP.
func (c *Client) CallTool(ctx context.Context, token, name string, args any) (ToolCall, error) {
	resp, err := c.Do(ctx, http.MethodPost, c.MCPGatewayURL+"/debug/tools/"+name, args, token)
	if err != nil {
		return ToolCall{}, err
	}
	call := ToolCall{Response: resp}
	_ = json.Unmarshal(resp.Body, &call.Result)
	return call, nil
}

// QueryResult is the data payload of query_lakehouse.
type QueryResult struct {
	Columns []string `json:"columns"`
	Rows    [][]any  `json:"rows"`
	SQL     string   `json:"sql"`
}

// QueryLakehouse runs a read-only SQL statement against Trino via the
// gateway's query_lakehouse tool. Rows is populated only on HTTP 200.
func (c *Client) QueryLakehouse(ctx context.Context, token, sql string) (ToolCall, QueryResult, error) {
	call, err := c.CallTool(ctx, token, "query_lakehouse", map[string]string{"sql": sql})
	if err != nil {
		return call, QueryResult{}, err
	}
	var qr QueryResult
	if call.Status == http.StatusOK && len(call.Result.Data) > 0 {
		if err := json.Unmarshal(call.Result.Data, &qr); err != nil {
			return call, QueryResult{}, fmt.Errorf("decode query_lakehouse data: %w", err)
		}
	}
	return call, qr, nil
}

// ErrTimeout is returned by Poll when the deadline passes without success.
var ErrTimeout = errors.New("poll timed out")

// Poll calls fn every interval until it reports done, ctx is cancelled, or
// timeout elapses. Transient errors from fn are retried; the last one is
// wrapped into the timeout error.
func Poll(ctx context.Context, timeout, interval time.Duration, fn func(context.Context) (bool, error)) error {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	var last error
	for {
		done, err := fn(ctx)
		if done {
			return nil
		}
		last = err
		select {
		case <-ctx.Done():
			if last != nil {
				return fmt.Errorf("%w after %s: %w", ErrTimeout, timeout, last)
			}
			return fmt.Errorf("%w after %s", ErrTimeout, timeout)
		case <-ticker.C:
		}
	}
}
