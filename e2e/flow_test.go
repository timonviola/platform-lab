// Package e2e exercises the live kind stack end to end over the network:
// erp-core -> outbox -> event-backbone -> Redpanda -> bronze-ingest (Spark)
// -> Iceberg -> Trino, read back through mcp-gateway. Nothing is mocked.
package e2e

import (
	"encoding/json"
	"fmt"
	"net/http"
	"regexp"
	"testing"
	"time"

	"github.com/paper-company/e2e/internal/stack"
)

var uuidPattern = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)

func flowOrder() stack.NewOrder {
	return stack.NewOrder{
		Vbeln:     "999999998",
		Material:  "A4-80G-WHT",
		Quantity:  3,
		UnitPrice: 12.5,
		Currency:  "EUR",
	}
}

// erp-core accepts an order and returns it in status NEW with a UUID id.
func TestOrderCreationReturnsNewOrder(t *testing.T) {
	requireERPCore(t)

	order := createOrder(t, flowOrder())
	if order.Status != "NEW" {
		t.Errorf("status = %q, want NEW", order.Status)
	}
	if !uuidPattern.MatchString(order.ID) {
		t.Errorf("id = %q, want a UUID", order.ID)
	}
}

// An erp-core write crosses every hop (outbox, event-backbone, Redpanda,
// bronze-ingest, Iceberg) and is visible in Trino through query_lakehouse.
func TestOrderReachesIcebergBronze(t *testing.T) {
	requireFullStack(t)
	token := agentToken(t)

	order := createOrder(t, flowOrder())
	sql := fmt.Sprintf("SELECT entity_id, event_type FROM iceberg.bronze.orders WHERE entity_id = '%s'", order.ID)
	_, qr := waitForBronzeRows(t, token, sql, 90*time.Second, 3*time.Second)

	row := qr.Rows[0]
	if len(row) < 2 {
		t.Fatalf("row = %v, want [entity_id event_type]", row)
	}
	if row[0] != order.ID {
		t.Errorf("entity_id = %v, want %s", row[0], order.ID)
	}
	if row[1] != "order.created" {
		t.Errorf("event_type = %v, want order.created", row[1])
	}
}

// get_erp_order returns the same order erp-core holds, through the gateway's
// auth, scope and audit path.
func TestGetERPOrderToolMatchesERPCore(t *testing.T) {
	requireFullStack(t)
	token := agentToken(t)

	order := createOrder(t, flowOrder())
	call, err := client.CallTool(t.Context(), token, "get_erp_order", map[string]string{"order_id": order.ID})
	if err != nil {
		t.Fatalf("get_erp_order: %v", err)
	}
	if call.Status != http.StatusOK {
		t.Fatalf("get_erp_order: %s", call.Response)
	}
	var got stack.Order
	if err := json.Unmarshal(call.Result.Data, &got); err != nil {
		t.Fatalf("decode get_erp_order data: %v", err)
	}
	if got.ID != order.ID {
		t.Errorf("id = %q, want %q", got.ID, order.ID)
	}
	if got.Vbeln != order.Vbeln {
		t.Errorf("vbeln = %q, want %q", got.Vbeln, order.Vbeln)
	}
	if got.Quantity != 3 {
		t.Errorf("quantity = %d, want 3", got.Quantity)
	}
}

// The risk-analytics batch SparkApplication has completed and written its
// fixed-size output (500,000 rows) to gold.risk_flags.
func TestRiskAnalyticsGoldTablePopulated(t *testing.T) {
	requireFullStack(t)
	token := agentToken(t)

	call, qr, err := client.QueryLakehouse(t.Context(), token, "SELECT count(*) AS n FROM iceberg.gold.risk_flags")
	if err != nil {
		t.Fatalf("query_lakehouse: %v", err)
	}
	if call.Status != http.StatusOK {
		t.Fatalf("query_lakehouse: %s", call.Response)
	}
	if len(qr.Rows) == 0 || len(qr.Rows[0]) == 0 {
		t.Fatalf("no rows returned: %s", call.Response)
	}
	if n, ok := qr.Rows[0][0].(float64); !ok || n != 500000 {
		t.Errorf("count = %v, want 500000", qr.Rows[0][0])
	}
}

// query_lakehouse refuses mutating SQL even for a token holding read:lakehouse.
func TestQueryLakehouseRejectsNonSelect(t *testing.T) {
	requireFullStack(t)
	token := agentToken(t)

	call, _, err := client.QueryLakehouse(t.Context(), token, "DELETE FROM iceberg.bronze.orders")
	if err != nil {
		t.Fatalf("query_lakehouse: %v", err)
	}
	if call.Status == http.StatusOK {
		t.Errorf("DELETE was accepted: %s", call.Response)
	}
}

// A token without read:lakehouse cannot call query_lakehouse.
func TestMissingScopeIsDenied(t *testing.T) {
	requireFullStack(t)
	token := mintToken(t, "scopeless-agent", stack.ScopeReadERP)

	call, _, err := client.QueryLakehouse(t.Context(), token, "SELECT 1")
	if err != nil {
		t.Fatalf("query_lakehouse: %v", err)
	}
	if call.Status != http.StatusUnauthorized && call.Status != http.StatusForbidden {
		t.Errorf("status = %d, want 401 or 403: %s", call.Status, call.Response)
	}
}
