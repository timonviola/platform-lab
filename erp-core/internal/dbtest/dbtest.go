// Package dbtest provides a shared test Postgres pool for tests that need
// real DB behavior (outbox-in-same-transaction, OData filtering). Tests
// skip (not fail) when no reachable Postgres is configured, so `go test
// ./...` still passes in environments without Docker/Postgres available —
// see README.md "Tests" section.
package dbtest

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/paper-company/erp-core/internal/db"
)

// OpenPool connects to TEST_DATABASE_URL (or DATABASE_URL, or a sane local
// default) and migrates the schema, truncating business tables first so
// each test starts from a clean slate. Skips the test if Postgres isn't
// reachable within a short timeout.
func OpenPool(t *testing.T) *pgxpool.Pool {
	t.Helper()

	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		url = os.Getenv("DATABASE_URL")
	}
	if url == "" {
		url = "postgres://erp:erp@localhost:55432/erp_core?sslmode=disable"
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	pool, err := db.OpenURL(ctx, url)
	if err != nil {
		t.Skipf("skipping: no reachable test Postgres at %s: %v", url, err)
	}
	t.Cleanup(pool.Close)

	if _, err := pool.Exec(context.Background(),
		`TRUNCATE outbox_events, invoices, shipments, orders, customers RESTART IDENTITY CASCADE`,
	); err != nil {
		t.Fatalf("truncate fixture tables: %v", err)
	}
	return pool
}
