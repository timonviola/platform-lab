// Package erpclient is a thin HTTP client for erp-core's OData-ish REST API,
// used by the get_erp_order and replay_event tools.
package erpclient

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
)

// Client talks to erp-core's OData collection endpoints.
type Client struct {
	BaseURL string
	HTTP    *http.Client
}

// NewClient builds a Client.
func NewClient(baseURL string, httpClient *http.Client) *Client {
	if httpClient == nil {
		httpClient = &http.Client{}
	}
	return &Client{BaseURL: baseURL, HTTP: httpClient}
}

type odataResponse struct {
	Value []map[string]interface{} `json:"value"`
}

// GetOrder fetches a single order by id. erp-core's OData implementation only
// supports collection GETs (no per-entity-key route), so this uses
// `$filter=id eq '<order_id>'` against the collection endpoint and unwraps
// value[0].
func (c *Client) GetOrder(ctx context.Context, orderID string) (map[string]interface{}, error) {
	q := url.Values{}
	q.Set("$format", "json")
	q.Set("$filter", fmt.Sprintf("id eq '%s'", orderID))

	reqURL := fmt.Sprintf("%s/odata/Orders?%s", c.BaseURL, q.Encode())
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, reqURL, nil)
	if err != nil {
		return nil, fmt.Errorf("build erp-core request: %w", err)
	}

	resp, err := c.HTTP.Do(req)
	if err != nil {
		return nil, fmt.Errorf("erp-core request failed: %w", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("read erp-core response: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("erp-core returned status %d: %s", resp.StatusCode, string(body))
	}

	var or odataResponse
	if err := json.Unmarshal(body, &or); err != nil {
		return nil, fmt.Errorf("decode erp-core response: %w", err)
	}
	if len(or.Value) == 0 {
		return nil, fmt.Errorf("order %q not found", orderID)
	}
	return or.Value[0], nil
}

// ReplayResult is what ReplayEvent returns: "replay_requested" on success, or
// "logged_intent_only" when no upstream replay endpoint is available.
type ReplayResult struct {
	Status string `json:"status"`
	Detail string `json:"detail,omitempty"`
}

// ReplayEvent posts a best-effort replay request to erp-core. No replay API
// is defined in docs/contracts.md yet; if the endpoint 404s/405s or is
// unreachable, this returns "logged_intent_only" rather than failing, and the
// caller's audit log entry carries the "who tried to replay what" record.
func (c *Client) ReplayEvent(ctx context.Context, eventID string) (*ReplayResult, error) {
	reqURL := fmt.Sprintf("%s/events/%s/replay", c.BaseURL, url.PathEscape(eventID))
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, reqURL, nil)
	if err != nil {
		return nil, fmt.Errorf("build replay request: %w", err)
	}

	resp, err := c.HTTP.Do(req)
	if err != nil {
		// Host unreachable: degrade to logged-intent-only.
		return &ReplayResult{Status: "logged_intent_only", Detail: err.Error()}, nil
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNotFound || resp.StatusCode == http.StatusMethodNotAllowed {
		return &ReplayResult{Status: "logged_intent_only", Detail: fmt.Sprintf("upstream returned %d", resp.StatusCode)}, nil
	}
	if resp.StatusCode >= 300 {
		body, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("erp-core replay returned status %d: %s", resp.StatusCode, string(body))
	}

	return &ReplayResult{Status: "replay_requested"}, nil
}
