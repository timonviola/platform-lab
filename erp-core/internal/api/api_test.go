package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/paper-company/erp-core/internal/batch"
	"github.com/paper-company/erp-core/internal/dbtest"
	"github.com/paper-company/erp-core/internal/idoc"
)

func newTestServer(t *testing.T) (*Server, *http.ServeMux) {
	pool := dbtest.OpenPool(t)
	s := &Server{Pool: pool, Window: batch.New(pool, idoc.Dirs{}), Dirs: idoc.Dirs{}}
	mux := http.NewServeMux()
	s.Routes(mux)
	return s, mux
}

// TestCreateOrder_WritesOutboxInSameTransaction verifies the outbox-write-on-
// business-write contract: POST /orders must insert both the orders row and
// a matching outbox_events row with the documented order.created payload
// shape, and both rows must be visible together (same transaction).
func TestCreateOrder_WritesOutboxInSameTransaction(t *testing.T) {
	s, mux := newTestServer(t)
	ctx := context.Background()

	_, err := s.Pool.Exec(ctx, `INSERT INTO customers (id, kunnr, name) VALUES ('cust-1','K1','Test GmbH')`)
	if err != nil {
		t.Fatalf("insert fixture customer: %v", err)
	}

	body := strings.NewReader(`{"customer_id":"cust-1","material":"A4-80G-WHT","quantity":100,"unit_price":3.5}`)
	req := httptest.NewRequest(http.MethodPost, "/orders", body)
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, req)

	if w.Code != http.StatusCreated {
		t.Fatalf("expected 201, got %d body=%s", w.Code, w.Body.String())
	}
	var created struct {
		ID     string `json:"id"`
		Vbeln  string `json:"vbeln"`
		Status string `json:"status"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &created); err != nil {
		t.Fatalf("decode response: %v", err)
	}

	var eventType, payloadJSON string
	err = s.Pool.QueryRow(ctx,
		`SELECT event_type, payload_json FROM outbox_events WHERE aggregate_type='order' AND aggregate_id=$1`,
		created.ID,
	).Scan(&eventType, &payloadJSON)
	if err != nil {
		t.Fatalf("expected an outbox_events row for the new order, got error: %v", err)
	}
	if eventType != "order.created" {
		t.Fatalf("expected event_type=order.created, got %q", eventType)
	}

	var payload map[string]any
	if err := json.Unmarshal([]byte(payloadJSON), &payload); err != nil {
		t.Fatalf("decode payload_json: %v", err)
	}
	for _, field := range []string{"order_id", "vbeln", "customer_id", "status", "material", "quantity", "unit_price", "currency"} {
		if _, ok := payload[field]; !ok {
			t.Errorf("payload_json missing documented field %q: %v", field, payload)
		}
	}
	if payload["vbeln"] != created.Vbeln {
		t.Errorf("payload vbeln %v != response vbeln %v", payload["vbeln"], created.Vbeln)
	}
}

// TestCreateOrder_UnknownCustomer verifies the 404 path doesn't leave a
// dangling outbox row (nothing should be written on a failed business write).
func TestCreateOrder_UnknownCustomer(t *testing.T) {
	s, mux := newTestServer(t)

	body := strings.NewReader(`{"customer_id":"does-not-exist","material":"A4-80G-WHT","quantity":1,"unit_price":1}`)
	req := httptest.NewRequest(http.MethodPost, "/orders", body)
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, req)

	if w.Code != http.StatusNotFound {
		t.Fatalf("expected 404, got %d body=%s", w.Code, w.Body.String())
	}

	var count int
	if err := s.Pool.QueryRow(context.Background(), `SELECT count(*) FROM outbox_events`).Scan(&count); err != nil {
		t.Fatalf("count outbox_events: %v", err)
	}
	if count != 0 {
		t.Fatalf("expected no outbox rows after a failed write, got %d", count)
	}
}

// TestPayInvoice_WritesInvoicePaidOutboxEvent exercises the invoice.paid
// payload shape (the one entity event with an extra paid_at field).
func TestPayInvoice_WritesInvoicePaidOutboxEvent(t *testing.T) {
	s, mux := newTestServer(t)
	ctx := context.Background()

	_, err := s.Pool.Exec(ctx, `INSERT INTO customers (id, kunnr, name) VALUES ('cust-1','K1','Test GmbH')`)
	if err != nil {
		t.Fatalf("insert fixture customer: %v", err)
	}
	_, err = s.Pool.Exec(ctx,
		`INSERT INTO orders (id, vbeln, customer_id, status, material, quantity, unit_price, currency)
		 VALUES ('ord-1','V1','cust-1','NEW','A4-80G-WHT',1,10.0,'EUR')`)
	if err != nil {
		t.Fatalf("insert fixture order: %v", err)
	}
	_, err = s.Pool.Exec(ctx,
		`INSERT INTO invoices (id, belnr, order_id, amount, currency, status) VALUES ('inv-1','B1','ord-1',10.0,'EUR','ISSUED')`)
	if err != nil {
		t.Fatalf("insert fixture invoice: %v", err)
	}

	req := httptest.NewRequest(http.MethodPost, "/invoices/inv-1/pay", nil)
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d body=%s", w.Code, w.Body.String())
	}

	var payloadJSON string
	err = s.Pool.QueryRow(ctx,
		`SELECT payload_json FROM outbox_events WHERE event_type='invoice.paid' AND aggregate_id='inv-1'`,
	).Scan(&payloadJSON)
	if err != nil {
		t.Fatalf("expected invoice.paid outbox row: %v", err)
	}
	var payload map[string]any
	if err := json.Unmarshal([]byte(payloadJSON), &payload); err != nil {
		t.Fatalf("decode payload_json: %v", err)
	}
	for _, field := range []string{"invoice_id", "belnr", "order_id", "amount", "currency", "status", "paid_at"} {
		if _, ok := payload[field]; !ok {
			t.Errorf("payload_json missing documented field %q: %v", field, payload)
		}
	}
	if payload["status"] != "PAID" {
		t.Errorf("expected status=PAID, got %v", payload["status"])
	}
}
