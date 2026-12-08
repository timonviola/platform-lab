package e2e

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/paper-company/e2e/internal/stack"
)

// Readiness is probed once per test binary; a missing service skips every
// test that depends on it so `go test ./...` is safe on any cluster state.
var (
	client = stack.New()

	erpCoreErr = sync.OnceValue(func() error {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		return client.ERPCoreReady(ctx)
	})
	gatewayErr = sync.OnceValue(func() error {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		return client.GatewayReady(ctx)
	})
)

func requireERPCore(t *testing.T) {
	t.Helper()
	if err := erpCoreErr(); err != nil {
		t.Skipf("erp-core not reachable at %s (%v); is `kubectl -n erp port-forward svc/erp-core 28081:8080` running?",
			client.ERPCoreURL, err)
	}
}

func requireGateway(t *testing.T) {
	t.Helper()
	if err := gatewayErr(); err != nil {
		t.Skipf("mcp-gateway not reachable at %s (%v); is the kind cluster up and `make deploy`'d?",
			client.MCPGatewayURL, err)
	}
}

func requireFullStack(t *testing.T) {
	t.Helper()
	requireERPCore(t)
	requireGateway(t)
}

func mintToken(t *testing.T, subject string, scopes ...string) string {
	t.Helper()
	tok, err := client.MintToken(subject, scopes, time.Hour)
	if err != nil {
		t.Fatalf("mint token: %v", err)
	}
	return tok
}

func agentToken(t *testing.T) string {
	t.Helper()
	return mintToken(t, "e2e-agent", stack.ScopeReadERP, stack.ScopeReadLakehouse)
}

func createOrder(t *testing.T, o stack.NewOrder) stack.Order {
	t.Helper()
	ctx := t.Context()
	customerID, err := client.FirstCustomerID(ctx)
	if err != nil {
		t.Fatalf("pick customer: %v", err)
	}
	o.CustomerID = customerID
	order, err := client.CreateOrder(ctx, o)
	if err != nil {
		t.Fatalf("create order: %v", err)
	}
	return order
}

// waitForBronzeRows polls iceberg.bronze.orders through query_lakehouse until
// sql returns at least one row or timeout elapses.
func waitForBronzeRows(t *testing.T, token, sql string, timeout, interval time.Duration) (stack.ToolCall, stack.QueryResult) {
	t.Helper()
	var (
		call stack.ToolCall
		qr   stack.QueryResult
	)
	err := stack.Poll(t.Context(), timeout, interval, func(ctx context.Context) (bool, error) {
		var err error
		call, qr, err = client.QueryLakehouse(ctx, token, sql)
		return err == nil && call.Status == 200 && len(qr.Rows) > 0, err
	})
	if err != nil {
		t.Fatalf("%v; last response: %s", err, call.Response)
	}
	return call, qr
}
