// Package trino implements a minimal client for Trino's documented client
// REST protocol: POST /v1/statement with the SQL as the body, then poll
// nextUri (GET) until the response has no nextUri, collecting `data` rows
// and `columns` along the way. See:
// https://trino.io/docs/current/develop/client-protocol.html
package trino

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"
)

// Client talks to a Trino coordinator's REST API.
type Client struct {
	BaseURL string
	User    string
	HTTP    *http.Client
}

// NewClient builds a Client. user is sent via the X-Trino-User header
// (Trino's documented client identification header).
func NewClient(baseURL, user string, httpClient *http.Client) *Client {
	if httpClient == nil {
		httpClient = &http.Client{}
	}
	return &Client{BaseURL: baseURL, User: user, HTTP: httpClient}
}

// Column describes one result column (name only; type info is not needed here).
type Column struct {
	Name string `json:"name"`
}

// statementResponse is the subset of Trino's QueryResults JSON we need.
type statementResponse struct {
	ID      string          `json:"id"`
	NextURI string          `json:"nextUri"`
	Columns []Column        `json:"columns"`
	Data    [][]interface{} `json:"data"`
	Error   *trinoError     `json:"error"`
	Stats   struct {
		State string `json:"state"`
	} `json:"stats"`
}

type trinoError struct {
	Message string `json:"message"`
}

// Result aggregates all rows/columns collected across the nextUri chain.
type Result struct {
	Columns []string
	Rows    [][]interface{}
}

// Query runs sql against Trino, following nextUri until the query completes,
// and returns the full aggregated result set. ctx's deadline bounds the
// entire poll loop (the gateway's own timeout, independent of Trino's).
func (c *Client) Query(ctx context.Context, sql string) (*Result, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.BaseURL+"/v1/statement", bytes.NewBufferString(sql))
	if err != nil {
		return nil, fmt.Errorf("build trino statement request: %w", err)
	}
	req.Header.Set("Content-Type", "text/plain; charset=utf-8")
	if c.User != "" {
		req.Header.Set("X-Trino-User", c.User)
	}

	resp, err := c.do(req)
	if err != nil {
		return nil, err
	}

	result := &Result{}
	nextURI := resp.NextURI
	if len(resp.Columns) > 0 {
		result.Columns = columnNames(resp.Columns)
	}
	result.Rows = append(result.Rows, resp.Data...)
	if resp.Error != nil {
		return nil, fmt.Errorf("trino query error: %s", resp.Error.Message)
	}

	for nextURI != "" {
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("trino query timed out: %w", ctx.Err())
		default:
		}

		req, err := http.NewRequestWithContext(ctx, http.MethodGet, nextURI, nil)
		if err != nil {
			return nil, fmt.Errorf("build trino nextUri request: %w", err)
		}
		resp, err = c.do(req)
		if err != nil {
			return nil, err
		}
		if resp.Error != nil {
			return nil, fmt.Errorf("trino query error: %s", resp.Error.Message)
		}
		if len(result.Columns) == 0 && len(resp.Columns) > 0 {
			result.Columns = columnNames(resp.Columns)
		}
		result.Rows = append(result.Rows, resp.Data...)
		nextURI = resp.NextURI
	}

	return result, nil
}

func (c *Client) do(req *http.Request) (*statementResponse, error) {
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return nil, fmt.Errorf("trino request failed: %w", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("read trino response: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("trino returned status %d: %s", resp.StatusCode, string(body))
	}

	var sr statementResponse
	if err := json.Unmarshal(body, &sr); err != nil {
		return nil, fmt.Errorf("decode trino response: %w", err)
	}
	return &sr, nil
}

func columnNames(cols []Column) []string {
	names := make([]string, len(cols))
	for i, c := range cols {
		names[i] = c.Name
	}
	return names
}

// DefaultTimeout is the gateway's own query-timeout guardrail, independent
// of whatever Trino enforces server-side.
const DefaultTimeout = 10 * time.Second
