// Command mcp-gateway runs the MCP tool server: HMAC-JWT-scoped,
// rate-limited, audit-logged access to erp-core and Trino, on :7331.
package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os/signal"
	"syscall"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"

	"github.com/paper-company/mcp-gateway/internal/audit"
	"github.com/paper-company/mcp-gateway/internal/auth"
	"github.com/paper-company/mcp-gateway/internal/config"
	"github.com/paper-company/mcp-gateway/internal/erpclient"
	"github.com/paper-company/mcp-gateway/internal/ratelimit"
	"github.com/paper-company/mcp-gateway/internal/server"
	"github.com/paper-company/mcp-gateway/internal/telemetry"
	"github.com/paper-company/mcp-gateway/internal/tools"
	"github.com/paper-company/mcp-gateway/internal/trino"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	shutdownTelemetry, err := telemetry.Setup(ctx)
	if err != nil {
		log.Fatalf("telemetry setup: %v", err)
	}

	cfg := config.Load()
	if cfg.JWTSecretIsDevFallback {
		log.Printf("WARNING: using dev-only JWT secret fallback (no mounted k8s Secret found at /etc/mcp-gateway/secret/jwt-secret) — never use this in production")
	}

	auditLog, err := audit.Open(cfg.AuditDBPath)
	if err != nil {
		log.Fatalf("open audit log: %v", err)
	}
	defer auditLog.Close()

	// otelhttp transport: client spans for erp-core and Trino calls, and
	// traceparent injection so those services join the tool call's trace.
	httpClient := &http.Client{Timeout: 30 * time.Second, Transport: otelhttp.NewTransport(http.DefaultTransport)}
	erp := erpclient.NewClient(cfg.ERPCoreURL, httpClient)
	trinoClient := trino.NewClient(cfg.TrinoURL, "mcp-gateway", httpClient)
	limiter := ratelimit.New(config.RateLimitsPerMinute)

	dispatcher, err := tools.NewDispatcher(cfg, erp, trinoClient, limiter, auditLog)
	if err != nil {
		log.Fatalf("build tool dispatcher: %v", err)
	}

	issuer := auth.NewIssuer(cfg.JWTSecret)
	srv := server.New(dispatcher, issuer)

	// Span names and http.route come from the ServeMux pattern ("/mcp",
	// "/debug/tools/"), never the raw path.
	httpServer := &http.Server{Addr: cfg.ListenAddr, Handler: otelhttp.NewHandler(srv, "mcp-gateway")}
	go func() {
		log.Printf("mcp-gateway listening on %s (MCP Streamable HTTP at /mcp, debug routes at /debug/*)", cfg.ListenAddr)
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("server error: %v", err)
		}
	}()

	<-ctx.Done()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = httpServer.Shutdown(shutdownCtx)
	if err := shutdownTelemetry(shutdownCtx); err != nil {
		log.Printf("telemetry shutdown: %v", err)
	}
}
