// Package api implements erp-core's business write endpoints (orders,
// invoices, shipments, IDoc export/import triggers, health) — each business
// write happens in the same DB transaction as its outbox_events row, then
// fires a best-effort webhook.
package api

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/paper-company/erp-core/internal/batch"
	"github.com/paper-company/erp-core/internal/idoc"
	"github.com/paper-company/erp-core/internal/outbox"
	"github.com/paper-company/erp-core/internal/telemetry"
)

type Server struct {
	Pool   *pgxpool.Pool
	Window *batch.Window
	Dirs   idoc.Dirs
}

// Routes registers erp-core's non-OData/SOAP routes on mux.
func (s *Server) Routes(mux *http.ServeMux) {
	mux.HandleFunc("GET /health", s.health)
	mux.HandleFunc("POST /orders", s.createOrder)
	mux.HandleFunc("PATCH /orders/{id}", s.updateOrderStatus)
	mux.HandleFunc("POST /invoices", s.issueInvoice)
	mux.HandleFunc("POST /invoices/{id}/pay", s.payInvoice)
	mux.HandleFunc("POST /shipments", s.dispatchShipment)
	mux.HandleFunc("POST /shipments/{id}/deliver", s.deliverShipment)
	mux.HandleFunc("POST /idoc/export", s.triggerIDocExport)
	mux.HandleFunc("POST /idoc/import", s.triggerIDocImport)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, detail string) {
	writeJSON(w, status, map[string]string{"detail": detail})
}

func (s *Server) health(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"status":              "ok",
		"batch_window_locked": s.Window.Locked(),
	})
}

const lockedMessage = "System locked: midnight batch window in progress"

// --- Orders ---

type orderCreate struct {
	CustomerID string  `json:"customer_id"`
	Material   string  `json:"material"`
	Quantity   int     `json:"quantity"`
	UnitPrice  float64 `json:"unit_price"`
	Currency   string  `json:"currency"`
}

func (s *Server) createOrder(w http.ResponseWriter, r *http.Request) {
	if s.Window.Locked() {
		writeError(w, http.StatusLocked, lockedMessage)
		return
	}
	var body orderCreate
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	if body.Quantity == 0 {
		body.Quantity = 1
	}
	if body.Currency == "" {
		body.Currency = "EUR"
	}

	ctx := r.Context()
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	var exists bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM customers WHERE id = $1)`, body.CustomerID).Scan(&exists); err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if !exists {
		writeError(w, http.StatusNotFound, "Unknown customer_id")
		return
	}

	var count int
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM orders`).Scan(&count); err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	id := uuid.NewString()
	vbeln := fmt.Sprintf("45%d", 2000000+count)
	status := "NEW"
	_, err = tx.Exec(ctx,
		`INSERT INTO orders (id, vbeln, customer_id, status, material, quantity, unit_price, currency, created_at, updated_at)
		 VALUES ($1,$2,$3,$4,$5,$6,$7,$8, now(), now())`,
		id, vbeln, body.CustomerID, status, body.Material, body.Quantity, body.UnitPrice, body.Currency)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	payload := map[string]any{
		"order_id": id, "vbeln": vbeln, "customer_id": body.CustomerID, "status": status,
		"material": body.Material, "quantity": body.Quantity, "unit_price": body.UnitPrice, "currency": body.Currency,
	}
	if err := commitWithOutbox(ctx, tx, "order", id, "order.created", payload); err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	telemetry.OrderCreated(ctx)
	writeJSON(w, http.StatusCreated, map[string]any{"id": id, "vbeln": vbeln, "status": status})
}

type orderStatusUpdate struct {
	Status string `json:"status"`
}

func (s *Server) updateOrderStatus(w http.ResponseWriter, r *http.Request) {
	if s.Window.Locked() {
		writeError(w, http.StatusLocked, lockedMessage)
		return
	}
	id := r.PathValue("id")
	var body orderStatusUpdate
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}

	ctx := r.Context()
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	var vbeln string
	err = tx.QueryRow(ctx, `UPDATE orders SET status = $1, updated_at = now() WHERE id = $2 RETURNING vbeln`, body.Status, id).Scan(&vbeln)
	if err == pgx.ErrNoRows {
		writeError(w, http.StatusNotFound, "Order not found")
		return
	} else if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	payload := map[string]any{"order_id": id, "vbeln": vbeln, "status": body.Status}
	if err := commitWithOutbox(ctx, tx, "order", id, "order.updated", payload); err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"id": id, "status": body.Status})
}

// --- Invoices ---

type invoiceIssue struct {
	OrderID  string  `json:"order_id"`
	Amount   float64 `json:"amount"`
	Currency string  `json:"currency"`
}

func (s *Server) issueInvoice(w http.ResponseWriter, r *http.Request) {
	if s.Window.Locked() {
		writeError(w, http.StatusLocked, lockedMessage)
		return
	}
	var body invoiceIssue
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	if body.Currency == "" {
		body.Currency = "EUR"
	}

	ctx := r.Context()
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	var exists bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM orders WHERE id = $1)`, body.OrderID).Scan(&exists); err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if !exists {
		writeError(w, http.StatusNotFound, "Unknown order_id")
		return
	}

	var count int
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM invoices`).Scan(&count); err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	id := uuid.NewString()
	belnr := fmt.Sprintf("90%d", 3000000+count)
	status := "ISSUED"
	_, err = tx.Exec(ctx,
		`INSERT INTO invoices (id, belnr, order_id, amount, currency, status, issued_at)
		 VALUES ($1,$2,$3,$4,$5,$6, now())`,
		id, belnr, body.OrderID, body.Amount, body.Currency, status)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	payload := map[string]any{
		"invoice_id": id, "belnr": belnr, "order_id": body.OrderID,
		"amount": body.Amount, "currency": body.Currency, "status": status,
	}
	if err := commitWithOutbox(ctx, tx, "invoice", id, "invoice.issued", payload); err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{"id": id, "belnr": belnr, "status": status})
}

func (s *Server) payInvoice(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	ctx := r.Context()
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	var belnr, orderID, currency string
	var amount float64
	var paidAt time.Time
	err = tx.QueryRow(ctx,
		`UPDATE invoices SET status = 'PAID', paid_at = now() WHERE id = $1
		 RETURNING belnr, order_id, amount, currency, paid_at`,
		id,
	).Scan(&belnr, &orderID, &amount, &currency, &paidAt)
	if err == pgx.ErrNoRows {
		writeError(w, http.StatusNotFound, "Invoice not found")
		return
	} else if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	payload := map[string]any{
		"invoice_id": id, "belnr": belnr, "order_id": orderID,
		"amount": amount, "currency": currency, "status": "PAID", "paid_at": paidAt.Format(time.RFC3339),
	}
	if err := commitWithOutbox(ctx, tx, "invoice", id, "invoice.paid", payload); err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"id": id, "status": "PAID"})
}

// --- Shipments ---

type shipmentDispatch struct {
	OrderID string `json:"order_id"`
	Carrier string `json:"carrier"`
}

func (s *Server) dispatchShipment(w http.ResponseWriter, r *http.Request) {
	var body shipmentDispatch
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	if body.Carrier == "" {
		body.Carrier = "PaperExpress Logistics"
	}

	ctx := r.Context()
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	var exists bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM orders WHERE id = $1)`, body.OrderID).Scan(&exists); err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if !exists {
		writeError(w, http.StatusNotFound, "Unknown order_id")
		return
	}

	var count int
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM shipments`).Scan(&count); err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	id := uuid.NewString()
	trackingNo := fmt.Sprintf("TRK%d", 400000+count)
	status := "DISPATCHED"
	var dispatchedAt time.Time
	err = tx.QueryRow(ctx,
		`INSERT INTO shipments (id, tracking_no, order_id, carrier, status, dispatched_at)
		 VALUES ($1,$2,$3,$4,$5, now()) RETURNING dispatched_at`,
		id, trackingNo, body.OrderID, body.Carrier, status,
	).Scan(&dispatchedAt)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	payload := map[string]any{
		"shipment_id": id, "tracking_no": trackingNo, "order_id": body.OrderID,
		"carrier": body.Carrier, "status": status, "dispatched_at": dispatchedAt.Format(time.RFC3339),
	}
	if err := commitWithOutbox(ctx, tx, "shipment", id, "shipment.dispatched", payload); err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{"id": id, "tracking_no": trackingNo, "status": status})
}

func (s *Server) deliverShipment(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	ctx := r.Context()
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	var trackingNo, orderID string
	var deliveredAt time.Time
	err = tx.QueryRow(ctx,
		`UPDATE shipments SET status = 'DELIVERED', delivered_at = now() WHERE id = $1
		 RETURNING tracking_no, order_id, delivered_at`,
		id,
	).Scan(&trackingNo, &orderID, &deliveredAt)
	if err == pgx.ErrNoRows {
		writeError(w, http.StatusNotFound, "Shipment not found")
		return
	} else if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	payload := map[string]any{
		"shipment_id": id, "tracking_no": trackingNo, "order_id": orderID,
		"status": "DELIVERED", "delivered_at": deliveredAt.Format(time.RFC3339),
	}
	if err := commitWithOutbox(ctx, tx, "shipment", id, "shipment.delivered", payload); err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"id": id, "status": "DELIVERED"})
}

// --- IDoc triggers ---

func (s *Server) triggerIDocExport(w http.ResponseWriter, r *http.Request) {
	written, err := idoc.ProcessOutboundQueue(r.Context(), s.Pool, s.Dirs)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"files_written": written})
}

func (s *Server) triggerIDocImport(w http.ResponseWriter, r *http.Request) {
	processed, err := idoc.ImportInboundFiles(r.Context(), s.Pool, s.Dirs)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"files_processed": processed})
}

// commitWithOutbox writes the outbox row, commits the transaction, then
// fires the webhook — the write and its outbox row land in the SAME DB
// transaction per docs/contracts.md. ctx must be the request context: its
// span becomes the outbox row's traceparent.
func commitWithOutbox(ctx context.Context, tx pgx.Tx, aggregateType, aggregateID, eventType string, payload any) error {
	if err := outbox.Write(ctx, tx, aggregateType, aggregateID, eventType, payload); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return err
	}
	telemetry.OutboxEventWritten(ctx, eventType)
	outbox.EmitWebhook(eventType, payload)
	return nil
}
