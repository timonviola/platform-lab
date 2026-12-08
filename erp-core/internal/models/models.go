// Package models defines the paper-company domain types shared across
// erp-core's OData, SOAP, IDoc, and business-write surfaces.
//
// Field names follow SAP-style mnemonics (Vbeln = sales document number,
// Belnr = accounting document number, Kunnr = customer number) to reproduce a
// realistic legacy schema that downstream consumers must map to clean names.
package models

import "time"

type Customer struct {
	ID          string    `json:"id"`
	Kunnr       string    `json:"kunnr"`
	Name        string    `json:"name"`
	City        *string   `json:"city"`
	Country     string    `json:"country"`
	CreditLimit float64   `json:"credit_limit"`
	Notes       string    `json:"notes"`
	CreatedAt   time.Time `json:"created_at"`
}

type Order struct {
	ID         string    `json:"id"`
	Vbeln      string    `json:"vbeln"`
	CustomerID string    `json:"customer_id"`
	Status     string    `json:"status"`
	Material   string    `json:"material"`
	Quantity   int       `json:"quantity"`
	UnitPrice  float64   `json:"unit_price"`
	Currency   string    `json:"currency"`
	CreatedAt  time.Time `json:"created_at"`
	UpdatedAt  time.Time `json:"updated_at"`
}

type Invoice struct {
	ID       string     `json:"id"`
	Belnr    string     `json:"belnr"`
	OrderID  string     `json:"order_id"`
	Amount   float64    `json:"amount"`
	Currency string     `json:"currency"`
	Status   string     `json:"status"`
	IssuedAt time.Time  `json:"issued_at"`
	PaidAt   *time.Time `json:"paid_at"`
}

type Shipment struct {
	ID           string     `json:"id"`
	TrackingNo   string     `json:"tracking_no"`
	OrderID      string     `json:"order_id"`
	Carrier      string     `json:"carrier"`
	Status       string     `json:"status"`
	DispatchedAt *time.Time `json:"dispatched_at"`
	DeliveredAt  *time.Time `json:"delivered_at"`
}

// OutboxEvent is one row of the transactional outbox table event-backbone polls.
// See README.md for the event_type -> payload_json contract.
type OutboxEvent struct {
	ID            string
	AggregateType string
	AggregateID   string
	EventType     string
	PayloadJSON   string
	CreatedAt     time.Time
	PublishedAt   *time.Time
}
