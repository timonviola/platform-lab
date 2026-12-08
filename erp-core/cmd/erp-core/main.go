// Command erp-core runs the paper-company ERP simulator: a fully functional
// system of record that exposes a legacy integration surface (OData-ish REST,
// a hand-rolled SOAP endpoint, IDoc flat files, a periodic batch lock window)
// for the rest of the platform to absorb. See README.md.
package main

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"

	"github.com/paper-company/erp-core/internal/api"
	"github.com/paper-company/erp-core/internal/batch"
	"github.com/paper-company/erp-core/internal/db"
	"github.com/paper-company/erp-core/internal/idoc"
	"github.com/paper-company/erp-core/internal/odata"
	"github.com/paper-company/erp-core/internal/seed"
	"github.com/paper-company/erp-core/internal/soap"
	"github.com/paper-company/erp-core/internal/telemetry"
)

func main() {
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stdout, nil)))

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// Before db.Open so the pgx tracer and the business instruments bind to
	// the SDK providers.
	shutdownTelemetry, err := telemetry.Setup(ctx)
	if err != nil {
		slog.Error("telemetry setup failed", "error", err)
		os.Exit(1)
	}

	pool, err := db.Open(ctx)
	if err != nil {
		slog.Error("failed to connect to postgres", "error", err)
		os.Exit(1)
	}
	defer pool.Close()

	if seeded, err := seed.SeedIfEmpty(ctx, pool); err != nil {
		slog.Error("seed failed", "error", err)
		os.Exit(1)
	} else if seeded {
		slog.Info("seed data generated")
	}

	dirs := idoc.EnvDirs()
	window := batch.New(pool, dirs)
	go window.Run(ctx)

	server := &api.Server{Pool: pool, Window: window, Dirs: dirs}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /odata/{entity}", odata.Handler(pool))
	mux.HandleFunc("POST /soap/OrderService", soap.Handler(pool))
	server.Routes(mux)

	addr := ":8080"
	if p := os.Getenv("PORT"); p != "" {
		addr = ":" + p
	}
	// ServeMux sets Request.Pattern, which otelhttp uses for the span name and
	// http.route ("PATCH /orders/{id}"), keeping cardinality bounded.
	httpServer := &http.Server{
		Addr:         addr,
		Handler:      otelhttp.NewHandler(mux, "erp-core"),
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 10 * time.Second,
	}

	go func() {
		slog.Info("erp-core listening", "addr", addr)
		if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			slog.Error("http server error", "error", err)
			os.Exit(1)
		}
	}()

	<-ctx.Done()
	slog.Info("shutting down")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = httpServer.Shutdown(shutdownCtx)
	if err := shutdownTelemetry(shutdownCtx); err != nil {
		slog.Warn("telemetry shutdown failed", "error", err)
	}
}
