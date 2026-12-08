// Package odata implements the quirky OData-ish REST surface: believable but
// not spec-compliant. Requires $format=json (else a hand-rolled XML error),
// supports $top/$skip and a single $filter=<field> eq '<value>' expression,
// with no boolean operators or functions. Clients must work within these
// limits, as they would against a real legacy gateway.
package odata

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// entity describes one OData entity set: its backing table and the ordered,
// whitelisted set of selectable/filterable columns.
type entity struct {
	table   string
	columns []string
}

var registry = map[string]entity{
	"Customers": {"customers", []string{"id", "kunnr", "name", "city", "country", "credit_limit", "notes", "created_at"}},
	"Orders":    {"orders", []string{"id", "vbeln", "customer_id", "status", "material", "quantity", "unit_price", "currency", "created_at", "updated_at"}},
	"Invoices":  {"invoices", []string{"id", "belnr", "order_id", "amount", "currency", "status", "issued_at", "paid_at"}},
	"Shipments": {"shipments", []string{"id", "tracking_no", "order_id", "carrier", "status", "dispatched_at", "delivered_at"}},
}

var filterRe = regexp.MustCompile(`^\s*(\w+)\s+eq\s+'?([^']*)'?\s*$`)

func uglyXMLError(w http.ResponseWriter, status int, code, message string) {
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(status)
	fmt.Fprintf(w, "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n"+
		"<error xmlns=\"http://schemas.paper-company.fake/erp-core/odata\">\n"+
		"  <code>%s</code>\n"+
		"  <message lang=\"en-US\">%s</message>\n"+
		"  <innererror><mumbo>jumbo</mumbo></innererror>\n"+
		"</error>\n", code, message)
}

// Handler returns the GET /odata/{entity} handler.
func Handler(pool *pgxpool.Pool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		name := r.PathValue("entity")
		ent, ok := registry[name]
		if !ok {
			uglyXMLError(w, http.StatusNotFound, "E4040", fmt.Sprintf("No entity set named '%s'", name))
			return
		}

		q := r.URL.Query()
		if q.Get("$format") != "json" {
			// Legacy-gateway quirk: refuses to speak JSON
			// unless asked *just so*.
			uglyXMLError(w, http.StatusNotAcceptable, "E0001", "Unsupported representation. Retry with $format=json.")
			return
		}

		var top *int
		skip := 0
		if v := q.Get("$top"); v != "" {
			n, err := strconv.Atoi(v)
			if err != nil {
				uglyXMLError(w, http.StatusBadRequest, "E0002", "$top/$skip must be integers")
				return
			}
			top = &n
		}
		if v := q.Get("$skip"); v != "" {
			n, err := strconv.Atoi(v)
			if err != nil {
				uglyXMLError(w, http.StatusBadRequest, "E0002", "$top/$skip must be integers")
				return
			}
			skip = n
		}

		sql := fmt.Sprintf("SELECT %s FROM %s", strings.Join(ent.columns, ", "), ent.table)
		args := []any{}

		if filterExpr := q.Get("$filter"); filterExpr != "" {
			m := filterRe.FindStringSubmatch(filterExpr)
			if m == nil {
				uglyXMLError(w, http.StatusBadRequest, "E0003", "Only '$filter=<field> eq <value>' is supported by this legacy stub")
				return
			}
			field, value := m[1], m[2]
			if !hasColumn(ent.columns, field) {
				uglyXMLError(w, http.StatusBadRequest, "E0004", fmt.Sprintf("Unknown field '%s'", field))
				return
			}
			sql += fmt.Sprintf(" WHERE %s = $1", field)
			args = append(args, value)
		}

		sql += " ORDER BY id"
		if skip > 0 {
			sql += fmt.Sprintf(" OFFSET %d", skip)
		}
		if top != nil {
			sql += fmt.Sprintf(" LIMIT %d", *top)
		}

		results, err := query(r.Context(), pool, sql, args, ent.columns)
		if err != nil {
			uglyXMLError(w, http.StatusInternalServerError, "E5000", "internal error: "+err.Error())
			return
		}

		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"@odata.context": "$metadata#" + name,
			"value":          results,
		})
	}
}

func hasColumn(columns []string, field string) bool {
	for _, c := range columns {
		if c == field {
			return true
		}
	}
	return false
}

func query(ctx context.Context, pool *pgxpool.Pool, sql string, args []any, columns []string) ([]map[string]any, error) {
	rows, err := pool.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	results := []map[string]any{}
	for rows.Next() {
		values, err := rows.Values()
		if err != nil {
			return nil, err
		}
		row := make(map[string]any, len(columns))
		for i, col := range columns {
			row[col] = serializeValue(values[i])
		}
		results = append(results, row)
	}
	return results, rows.Err()
}

// serializeValue renders timestamps as RFC 3339 strings; everything else
// passes through as-is.
func serializeValue(v any) any {
	if t, ok := v.(time.Time); ok {
		return t.Format(time.RFC3339)
	}
	return v
}
