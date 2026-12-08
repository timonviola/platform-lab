// Command demo walks one sales order through every hop of the platform on the
// live kind stack:
//
//	erp-core        business write + outbox row, one transaction
//	event-backbone  outbox poller publishes to Redpanda (erp.orders.v1)
//	bronze-ingest   Spark Structured Streaming, Kafka -> Iceberg bronze.orders
//	mcp-gateway     scoped, rate-limited, audited agent read path to ERP and Trino
//
// Requires the cluster deployed (`make deploy`) and
// `kubectl -n erp port-forward svc/erp-core 28081:8080` running.
//
// With OTEL_EXPORTER_OTLP_ENDPOINT set, the run is one trace rooted at a
// `demo` span; every HTTP call below it carries traceparent into erp-core
// and mcp-gateway.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/paper-company/e2e/internal/stack"
	"github.com/paper-company/e2e/internal/telemetry"
)

const (
	pollTimeout  = 90 * time.Second
	pollInterval = 3 * time.Second
)

func main() {
	ctx := context.Background()
	shutdown, err := telemetry.Setup(ctx, "e2e-demo")
	if err != nil {
		fmt.Fprintf(os.Stderr, "telemetry: %v\n", err)
		os.Exit(1)
	}
	ctx, span := otel.Tracer("github.com/paper-company/e2e/cmd/demo").Start(ctx, "demo")
	err = run(ctx)
	if err != nil {
		span.SetStatus(codes.Error, err.Error())
	}
	span.End()
	if sc := span.SpanContext(); telemetry.Enabled() && sc.HasTraceID() {
		fmt.Printf("\n  trace %s\n", sc.TraceID())
	}
	flushCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	if ferr := shutdown(flushCtx); ferr != nil {
		fmt.Fprintf(os.Stderr, "telemetry flush: %v\n", ferr)
	}
	cancel()
	if err != nil {
		fmt.Fprintf(os.Stderr, "\nFAIL  %v\n", err)
		os.Exit(1)
	}
}

func run(ctx context.Context) error {
	c := stack.New()

	section("Preflight")
	if err := c.ERPCoreReady(ctx); err != nil {
		return fmt.Errorf("erp-core not reachable at %s: %w\n      start `kubectl -n erp port-forward svc/erp-core 28081:8080`", c.ERPCoreURL, err)
	}
	step("erp-core", c.ERPCoreURL)
	if err := c.GatewayReady(ctx); err != nil {
		return fmt.Errorf("mcp-gateway not reachable at %s: %w\n      is the kind cluster up and `make deploy`'d?", c.MCPGatewayURL, err)
	}
	step("mcp-gateway", c.MCPGatewayURL)

	section("Hop 1/3  erp-core write")
	customerID, err := c.FirstCustomerID(ctx)
	if err != nil {
		return err
	}
	order, err := c.CreateOrder(ctx, stack.NewOrder{
		Vbeln:      "999999999",
		CustomerID: customerID,
		Material:   "DEMO-PAPER-A4",
		Quantity:   10,
		UnitPrice:  4.5,
		Currency:   "EUR",
	})
	if err != nil {
		return err
	}
	trace.SpanFromContext(ctx).SetAttributes(attribute.String("erp.order.id", order.ID))
	step("customer", customerID)
	step("order", order.ID)
	step("vbeln", order.Vbeln)
	step("status", order.Status)

	section("Hop 2/3  outbox -> Redpanda -> Spark -> Iceberg")
	token, err := c.MintToken("demo-agent", []string{stack.ScopeReadERP, stack.ScopeReadLakehouse}, time.Hour)
	if err != nil {
		return err
	}
	sql := fmt.Sprintf("SELECT entity_id, event_type FROM iceberg.bronze.orders WHERE entity_id = '%s'", order.ID)
	start := time.Now()
	attempts := 0
	var row []any
	err = stack.Poll(ctx, pollTimeout, pollInterval, func(ctx context.Context) (bool, error) {
		attempts++
		fmt.Printf("\r  polling iceberg.bronze.orders via query_lakehouse (attempt %d, timeout %s)", attempts, pollTimeout)
		_, qr, err := c.QueryLakehouse(ctx, token, sql)
		if err != nil || len(qr.Rows) == 0 {
			return false, err
		}
		row = qr.Rows[0]
		return true, nil
	})
	fmt.Println()
	if err != nil {
		return fmt.Errorf("order not in iceberg.bronze.orders: %w\n      check event-backbone and bronze-ingest pod logs", err)
	}
	step("landed after", time.Since(start).Round(100*time.Millisecond).String())
	step("row", fmt.Sprint(row))

	section("Hop 3/3  agent read path (mcp-gateway)")
	erp, err := c.CallTool(ctx, token, "get_erp_order", map[string]string{"order_id": order.ID})
	if err != nil {
		return err
	}
	step("get_erp_order", fmt.Sprintf("HTTP %d  %s", erp.Status, compact(erp.Result.Data)))
	risk, qr, err := c.QueryLakehouse(ctx, token, "SELECT count(*) AS n FROM iceberg.gold.risk_flags")
	if err != nil {
		return err
	}
	step("gold.risk_flags", fmt.Sprintf("HTTP %d  rows=%v", risk.Status, qr.Rows))

	section("Result")
	fmt.Println("  erp-core -> outbox -> event-backbone -> Redpanda -> bronze-ingest (Spark)")
	fmt.Println("  -> Iceberg -> Trino -> mcp-gateway: all hops verified.")
	return nil
}

func section(title string) {
	fmt.Printf("\n== %s\n", title)
}

func step(label, value string) {
	fmt.Printf("  %-16s %s\n", label, value)
}

func compact(raw json.RawMessage) string {
	if len(raw) == 0 {
		return "-"
	}
	var v map[string]any
	if json.Unmarshal(raw, &v) != nil {
		return string(raw)
	}
	keys := []string{"id", "vbeln", "status", "material", "quantity", "unit_price", "currency"}
	var parts []string
	for _, k := range keys {
		if val, ok := v[k]; ok {
			parts = append(parts, fmt.Sprintf("%s=%v", k, val))
		}
	}
	if len(parts) == 0 {
		return string(raw)
	}
	return strings.Join(parts, " ")
}
