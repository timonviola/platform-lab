package odata

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/paper-company/erp-core/internal/dbtest"
)

// newRequest builds a request with {entity} pre-bound, matching how
// http.ServeMux's "/odata/{entity}" pattern would populate PathValue.
func newRequest(t *testing.T, entity, rawQuery string) *http.Request {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, "/odata/"+entity+"?"+rawQuery, nil)
	req.SetPathValue("entity", entity)
	return req
}

func TestOData_RequiresFormatJSON(t *testing.T) {
	// Error paths never touch the DB, so a nil pool is fine here.
	w := httptest.NewRecorder()
	Handler(nil).ServeHTTP(w, newRequest(t, "Orders", ""))

	if w.Code != http.StatusNotAcceptable {
		t.Fatalf("expected 406, got %d", w.Code)
	}
	if ct := w.Header().Get("Content-Type"); ct != "application/xml" {
		t.Fatalf("expected ugly XML error, got content-type %q", ct)
	}
	if !strings.Contains(w.Body.String(), "E0001") {
		t.Fatalf("expected E0001 error code in body, got %s", w.Body.String())
	}
}

func TestOData_UnknownEntity(t *testing.T) {
	w := httptest.NewRecorder()
	Handler(nil).ServeHTTP(w, newRequest(t, "Bogus", "$format=json"))

	if w.Code != http.StatusNotFound || !strings.Contains(w.Body.String(), "E4040") {
		t.Fatalf("expected 404/E4040, got %d body=%s", w.Code, w.Body.String())
	}
}

func TestOData_BadTopSkip(t *testing.T) {
	w := httptest.NewRecorder()
	Handler(nil).ServeHTTP(w, newRequest(t, "Orders", "$format=json&$top=notanumber"))

	if w.Code != http.StatusBadRequest || !strings.Contains(w.Body.String(), "E0002") {
		t.Fatalf("expected 400/E0002, got %d body=%s", w.Code, w.Body.String())
	}
}

func TestOData_FilterSyntaxUnsupported(t *testing.T) {
	w := httptest.NewRecorder()
	Handler(nil).ServeHTTP(w, newRequest(t, "Orders", "$format=json&$filter=status+NE+'x'"))

	if w.Code != http.StatusBadRequest || !strings.Contains(w.Body.String(), "E0003") {
		t.Fatalf("expected 400/E0003, got %d body=%s", w.Code, w.Body.String())
	}
}

func TestOData_FilterUnknownField(t *testing.T) {
	w := httptest.NewRecorder()
	Handler(nil).ServeHTTP(w, newRequest(t, "Orders", "$format=json&$filter=bogus_field+eq+'x'"))

	if w.Code != http.StatusBadRequest || !strings.Contains(w.Body.String(), "E0004") {
		t.Fatalf("expected 400/E0004, got %d body=%s", w.Code, w.Body.String())
	}
}

func TestOData_FilterAndPaginate(t *testing.T) {
	pool := dbtest.OpenPool(t)
	ctx := context.Background()

	_, err := pool.Exec(ctx,
		`INSERT INTO customers (id, kunnr, name) VALUES ('c1','K1','Test GmbH')`)
	if err != nil {
		t.Fatalf("insert fixture customer: %v", err)
	}
	for i, status := range []string{"NEW", "NEW", "SHIPPED"} {
		_, err := pool.Exec(ctx,
			`INSERT INTO orders (id, vbeln, customer_id, status, material, quantity, unit_price, currency)
			 VALUES ($1,$2,'c1',$3,'A4-80G-WHT',1,1.0,'EUR')`,
			idFor(i), "V"+idFor(i), status)
		if err != nil {
			t.Fatalf("insert fixture order: %v", err)
		}
	}

	w := httptest.NewRecorder()
	Handler(pool).ServeHTTP(w, newRequest(t, "Orders", "$format=json&$filter=status+eq+'NEW'"))
	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d body=%s", w.Code, w.Body.String())
	}
	if strings.Count(w.Body.String(), `"status":"NEW"`) != 2 {
		t.Fatalf("expected 2 NEW orders in filtered result, got body=%s", w.Body.String())
	}
	if strings.Contains(w.Body.String(), "SHIPPED") {
		t.Fatalf("filter leaked a SHIPPED order: %s", w.Body.String())
	}

	w2 := httptest.NewRecorder()
	Handler(pool).ServeHTTP(w2, newRequest(t, "Orders", "$format=json&$top=1&$skip=1"))
	if w2.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", w2.Code)
	}
	if strings.Count(w2.Body.String(), `"vbeln"`) != 1 {
		t.Fatalf("expected exactly 1 row with $top=1, got body=%s", w2.Body.String())
	}
}

func idFor(i int) string {
	return string(rune('a' + i))
}
