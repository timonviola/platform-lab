// Package db wires up the Postgres connection pool and owns schema
// migration. erp-core is Postgres-only: one code path for dev, test and
// cluster, and the outbox relies on Postgres transaction semantics.
package db

import (
	"context"
	"fmt"
	"os"

	"github.com/exaring/otelpgx"
	"github.com/jackc/pgx/v5/pgxpool"
)

// DefaultURL is used when DATABASE_URL is unset: a local/dockerized
// Postgres for standalone dev.
const DefaultURL = "postgres://erp:erp@localhost:5432/erp_core?sslmode=disable"

// Open connects to Postgres using DATABASE_URL (falling back to
// DefaultURL) and runs the schema migration.
func Open(ctx context.Context) (*pgxpool.Pool, error) {
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		url = DefaultURL
	}
	return OpenURL(ctx, url)
}

// OpenURL connects to the given Postgres URL and migrates the schema.
func OpenURL(ctx context.Context, url string) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, fmt.Errorf("parse postgres url: %w", err)
	}
	// Query spans become children of the caller's span (HTTP request or
	// batch run). Pool-acquire spans are skipped: they add noise, not signal.
	cfg.ConnConfig.Tracer = otelpgx.NewTracer(otelpgx.WithDisableAcquireTracer(), otelpgx.WithTrimSQLInSpanName())
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("connect postgres: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping postgres: %w", err)
	}
	if err := Migrate(ctx, pool); err != nil {
		pool.Close()
		return nil, fmt.Errorf("migrate: %w", err)
	}
	return pool, nil
}

// schema holds the four business-entity tables plus outbox_events (id,
// aggregate_type, aggregate_id, event_type, payload_json, created_at,
// published_at, traceparent), the table event-backbone polls. Column names follow
// SAP-style mnemonics (VBELN, BELNR, KUNNR) to reproduce a legacy schema.
const schema = `
CREATE TABLE IF NOT EXISTS customers (
	id            TEXT PRIMARY KEY,
	kunnr         TEXT UNIQUE,
	name          TEXT NOT NULL,
	city          TEXT,
	country       TEXT DEFAULT 'DE',
	credit_limit  DOUBLE PRECISION DEFAULT 0,
	notes         TEXT DEFAULT '',
	created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS orders (
	id            TEXT PRIMARY KEY,
	vbeln         TEXT UNIQUE,
	customer_id   TEXT REFERENCES customers(id),
	status        TEXT NOT NULL DEFAULT 'NEW',
	material      TEXT,
	quantity      INTEGER NOT NULL DEFAULT 1,
	unit_price    DOUBLE PRECISION NOT NULL DEFAULT 0,
	currency      TEXT NOT NULL DEFAULT 'EUR',
	created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
	updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS invoices (
	id            TEXT PRIMARY KEY,
	belnr         TEXT UNIQUE,
	order_id      TEXT REFERENCES orders(id),
	amount        DOUBLE PRECISION NOT NULL DEFAULT 0,
	currency      TEXT NOT NULL DEFAULT 'EUR',
	status        TEXT NOT NULL DEFAULT 'ISSUED',
	issued_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
	paid_at       TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS shipments (
	id             TEXT PRIMARY KEY,
	tracking_no    TEXT UNIQUE,
	order_id       TEXT REFERENCES orders(id),
	carrier        TEXT NOT NULL DEFAULT 'PaperExpress Logistics',
	status         TEXT NOT NULL DEFAULT 'PENDING',
	dispatched_at  TIMESTAMPTZ,
	delivered_at   TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS outbox_events (
	id              TEXT PRIMARY KEY,
	aggregate_type  TEXT NOT NULL,
	aggregate_id    TEXT NOT NULL,
	event_type      TEXT NOT NULL,
	payload_json    TEXT NOT NULL,
	created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
	published_at    TIMESTAMPTZ
);

-- W3C traceparent of the request that wrote the row (NULL when untraced).
-- Added with ALTER so databases created before the column existed upgrade in place.
ALTER TABLE outbox_events ADD COLUMN IF NOT EXISTS traceparent TEXT;
`

// Migrate applies the schema. Idempotent (CREATE TABLE / ADD COLUMN IF NOT
// EXISTS), so safe to call on every startup.
func Migrate(ctx context.Context, pool *pgxpool.Pool) error {
	_, err := pool.Exec(ctx, schema)
	return err
}
