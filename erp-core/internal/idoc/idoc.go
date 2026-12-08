// Package idoc implements segment-style IDoc flat-file export/import. Records
// use SAP segment names (EDI_DC40, E2EDK01, E2EDK02, E2EDP01) but are
// pipe-delimited key=value pairs rather than fixed-width, which keeps them
// human-readable and trivially parseable (see README.md).
package idoc

import (
	"bufio"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/paper-company/erp-core/internal/outbox"
	"github.com/paper-company/erp-core/internal/telemetry"
)

// Dirs holds the resolved outbound/inbound directories (from
// IDOC_OUTBOUND_DIR / IDOC_INBOUND_DIR, defaulting to ./idoc_outbound and
// ./idoc_inbound).
type Dirs struct {
	Outbound string
	Inbound  string
}

func EnvDirs() Dirs {
	out := os.Getenv("IDOC_OUTBOUND_DIR")
	if out == "" {
		out = "./idoc_outbound"
	}
	in := os.Getenv("IDOC_INBOUND_DIR")
	if in == "" {
		in = "./idoc_inbound"
	}
	_ = os.MkdirAll(out, 0o755)
	_ = os.MkdirAll(in, 0o755)
	return Dirs{Outbound: out, Inbound: in}
}

type orderForExport struct {
	ID        string
	Vbeln     string
	Status    string
	Material  string
	Quantity  int
	UnitPrice float64
	Currency  string
}

func controlRecord(idocNumber, idocType string) string {
	now := time.Now().UTC()
	return fmt.Sprintf("EDI_DC40|IDOCTYP=%s|MESTYP=ORDERS|DOCNUM=%s|CREDAT=%s|CRETIM=%s|SNDPOR=ERPCORE|RCVPOR=LEGACYBATCH",
		idocType, idocNumber, now.Format("20060102"), now.Format("150405"))
}

// writeOrderIDoc writes one ORDERS05-style IDoc flat file for an order and
// returns the file path.
func writeOrderIDoc(dirs Dirs, o orderForExport) (string, error) {
	idocNumber := strconv.FormatInt(time.Now().UnixMilli(), 10)
	lines := []string{
		controlRecord(idocNumber, "ORDERS05"),
		fmt.Sprintf("E2EDK01|VBELN=%s|CURCY=%s|BSART=OR", o.Vbeln, o.Currency),
		fmt.Sprintf("E2EDK02|QUALF=001|VBELN=%s|STATUS=%s", o.Vbeln, o.Status),
		fmt.Sprintf("E2EDP01|POSEX=000010|MATNR=%s|MENGE=%d|NETPR=%g", o.Material, o.Quantity, o.UnitPrice),
	}
	filename := fmt.Sprintf("ORDERS_%s_%s.idoc", o.Vbeln, idocNumber)
	path := filepath.Join(dirs.Outbound, filename)
	if err := os.WriteFile(path, []byte(strings.Join(lines, "\n")+"\n"), 0o644); err != nil {
		return "", err
	}
	return path, nil
}

// ProcessOutboundQueue simulates the midnight batch job: writes an IDoc file
// for every order that doesn't have one yet. Export state is tracked with a
// sentinel .exported_<VBELN> marker file per order, so status changes after
// the first export are not re-exported.
func ProcessOutboundQueue(ctx context.Context, pool *pgxpool.Pool, dirs Dirs) ([]string, error) {
	rows, err := pool.Query(ctx, `SELECT id, vbeln, status, material, quantity, unit_price, currency FROM orders`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var orders []orderForExport
	for rows.Next() {
		var o orderForExport
		if err := rows.Scan(&o.ID, &o.Vbeln, &o.Status, &o.Material, &o.Quantity, &o.UnitPrice, &o.Currency); err != nil {
			return nil, err
		}
		orders = append(orders, o)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	written := []string{}
	for _, o := range orders {
		marker := filepath.Join(dirs.Outbound, ".exported_"+o.Vbeln)
		if _, err := os.Stat(marker); err == nil {
			continue
		}
		path, err := writeOrderIDoc(dirs, o)
		if err != nil {
			return written, err
		}
		if err := os.WriteFile(marker, []byte(path), 0o644); err != nil {
			return written, err
		}
		written = append(written, path)
	}
	return written, nil
}

// parseSegments parses the pipe-delimited segment lines into a flat
// field=value map (last writer wins across segments).
func parseSegments(text string) map[string]string {
	fields := map[string]string{}
	scanner := bufio.NewScanner(strings.NewReader(text))
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		parts := strings.Split(line, "|")
		for _, part := range parts[1:] {
			if k, v, ok := strings.Cut(part, "="); ok {
				fields[k] = v
			}
		}
	}
	return fields
}

// ImportInboundFiles parses every *.idoc file in dirs.Inbound, upserts the
// referenced Order by VBELN, writes an outbox event + webhook for each, then
// renames the file to *.processed (or *.rejected if unparseable).
func ImportInboundFiles(ctx context.Context, pool *pgxpool.Pool, dirs Dirs) ([]string, error) {
	matches, err := filepath.Glob(filepath.Join(dirs.Inbound, "*.idoc"))
	if err != nil {
		return nil, err
	}
	sort.Strings(matches)

	processed := []string{}
	for _, path := range matches {
		raw, err := os.ReadFile(path)
		if err != nil {
			return processed, err
		}
		fields := parseSegments(string(raw))
		vbeln := fields["VBELN"]
		if vbeln == "" {
			_ = os.Rename(path, path+".rejected")
			continue
		}

		if err := importOne(ctx, pool, vbeln, fields); err != nil {
			return processed, err
		}

		if err := os.Rename(path, path+".processed"); err != nil {
			return processed, err
		}
		processed = append(processed, path)
	}
	return processed, nil
}

func importOne(ctx context.Context, pool *pgxpool.Pool, vbeln string, fields map[string]string) error {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	var orderID, status, material string
	var quantity int
	err = tx.QueryRow(ctx, `SELECT id, status, material, quantity FROM orders WHERE vbeln = $1`, vbeln).
		Scan(&orderID, &status, &material, &quantity)

	isNew := err == pgx.ErrNoRows
	if err != nil && !isNew {
		return err
	}

	if isNew {
		orderID = uuid.NewString()
		material = fields["MATNR"]
		if material == "" {
			material = "UNKNOWN"
		}
		quantity = atoiOr(fields["MENGE"], 1)
		unitPrice := atofOr(fields["NETPR"], 0)
		currency := fields["CURCY"]
		if currency == "" {
			currency = "EUR"
		}
		status = fields["STATUS"]
		if status == "" {
			status = "NEW"
		}
		_, err = tx.Exec(ctx,
			`INSERT INTO orders (id, vbeln, status, material, quantity, unit_price, currency, created_at, updated_at)
			 VALUES ($1,$2,$3,$4,$5,$6,$7, now(), now())`,
			orderID, vbeln, status, material, quantity, unitPrice, currency)
		if err != nil {
			return err
		}
	} else {
		if s := fields["STATUS"]; s != "" {
			status = s
		}
		_, err = tx.Exec(ctx, `UPDATE orders SET status = $1, updated_at = now() WHERE id = $2`, status, orderID)
		if err != nil {
			return err
		}
	}

	eventType := "order.updated"
	if isNew {
		eventType = "order.created"
	}
	payload := map[string]any{
		"order_id": orderID,
		"vbeln":    vbeln,
		"status":   status,
		"material": material,
		"quantity": quantity,
	}
	if err := outbox.Write(ctx, tx, "order", orderID, eventType, payload); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return err
	}
	telemetry.OutboxEventWritten(ctx, eventType)
	if isNew {
		telemetry.OrderCreated(ctx)
	}
	outbox.EmitWebhook(eventType, payload)
	return nil
}

func atoiOr(s string, def int) int {
	n, err := strconv.Atoi(s)
	if err != nil {
		return def
	}
	return n
}

func atofOr(s string, def float64) float64 {
	f, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return def
	}
	return f
}
