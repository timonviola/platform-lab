package trino

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestQueryFollowsNextURIAndAggregatesRows(t *testing.T) {
	callCount := 0
	var mux *http.ServeMux
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mux.ServeHTTP(w, r)
	}))
	defer srv.Close()

	mux = http.NewServeMux()
	mux.HandleFunc("/v1/statement", func(w http.ResponseWriter, r *http.Request) {
		callCount++
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"id":"q1","nextUri":"` + srv.URL + `/v1/statement/q1/1","columns":[{"name":"a"}],"data":[[1]]}`))
	})
	mux.HandleFunc("/v1/statement/q1/1", func(w http.ResponseWriter, r *http.Request) {
		callCount++
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"id":"q1","data":[[2]]}`))
	})

	c := NewClient(srv.URL, "test", srv.Client())
	result, err := c.Query(context.Background(), "SELECT * FROM gold.t LIMIT 500")
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if callCount != 2 {
		t.Errorf("expected 2 HTTP calls (initial + 1 nextUri), got %d", callCount)
	}
	if len(result.Rows) != 2 {
		t.Fatalf("expected 2 aggregated rows, got %d: %v", len(result.Rows), result.Rows)
	}
	if len(result.Columns) != 1 || result.Columns[0] != "a" {
		t.Errorf("expected columns [a], got %v", result.Columns)
	}
}

func TestQueryReturnsErrorOnTrinoError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"id":"q1","error":{"message":"syntax error"}}`))
	}))
	defer srv.Close()

	c := NewClient(srv.URL, "test", srv.Client())
	_, err := c.Query(context.Background(), "SELECT 1")
	if err == nil {
		t.Fatal("expected error from Trino error response")
	}
}
